package uploader

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"gdrive-s3/internal/config"
	"gdrive-s3/internal/gdrive"
	"gdrive-s3/internal/store"
)

var (
	ErrUploadNotFound     = errors.New("multipart upload not found")
	ErrInvalidPart        = errors.New("invalid multipart part")
	ErrPartETagMismatch   = errors.New("part etag mismatch")
	ErrAlreadyFlushedDiff = errors.New("part already flushed with different content")
)

// CompletePartInput represents one part requested in CompleteMultipartUpload.
type CompletePartInput struct {
	PartNumber int
	ETag       string
}

type uploadCoord struct {
	mu      sync.Mutex // serializes flushing/completing for this uploadId
	ctx     context.Context
	cancel  context.CancelFunc
	flushCh chan struct{}
}

// Manager orchestrates S3 Multipart Uploads using a bounded sliding-window disk spool
// that continuously streams contiguous parts to Google Drive Resumable Uploads and frees disk immediately.
type Manager struct {
	cfg      *config.Config
	store    *store.Store
	quota    *store.DiskQuota
	resolver *gdrive.PathResolver
	logger   *slog.Logger

	flushSem chan struct{}

	mu     sync.Mutex
	coords map[string]*uploadCoord

	bgCtx    context.Context
	bgCancel context.CancelFunc
}

func NewManager(cfg *config.Config, st *store.Store, quota *store.DiskQuota, resolver *gdrive.PathResolver, logger *slog.Logger) (*Manager, error) {
	if err := os.MkdirAll(cfg.TempDir, 0o755); err != nil {
		return nil, fmt.Errorf("create temp dir: %w", err)
	}
	used, _ := quota.InitFromDir(cfg.TempDir)
	logger.Info("initialized temp spool quota",
		"temp_dir", cfg.TempDir,
		"used_bytes", used,
		"soft_limit_bytes", quota.SoftLimit(),
		"hard_limit_bytes", quota.HardLimit(),
	)

	bgCtx, bgCancel := context.WithCancel(context.Background())
	m := &Manager{
		cfg:      cfg,
		store:    st,
		quota:    quota,
		resolver: resolver,
		logger:   logger,
		flushSem: make(chan struct{}, cfg.FlushConcurrency),
		coords:   make(map[string]*uploadCoord),
		bgCtx:    bgCtx,
		bgCancel: bgCancel,
	}

	// Resume flushing any active uploads recovered from SQLite after a restart.
	m.recoverActiveUploads()
	go m.gcLoop()
	return m, nil
}

func (m *Manager) Close() {
	m.bgCancel()
}

func (m *Manager) getOrCreateCoord(uploadID string) *uploadCoord {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.coords[uploadID]
	if !ok {
		ctx, cancel := context.WithCancel(m.bgCtx)
		c = &uploadCoord{
			ctx:     ctx,
			cancel:  cancel,
			flushCh: make(chan struct{}, 1),
		}
		m.coords[uploadID] = c
		go m.flushWorker(uploadID, c)
	}
	return c
}

func (m *Manager) removeCoord(uploadID string) {
	m.mu.Lock()
	c, ok := m.coords[uploadID]
	if ok {
		delete(m.coords, uploadID)
	}
	m.mu.Unlock()
	if ok {
		c.cancel()
	}
}

func (m *Manager) signalFlush(uploadID string) {
	c := m.getOrCreateCoord(uploadID)
	select {
	case c.flushCh <- struct{}{}:
	default:
	}
}

func (m *Manager) uploadDir(uploadID string) string {
	return filepath.Join(m.cfg.TempDir, uploadID)
}

func (m *Manager) partPath(uploadID string, partNumber int) string {
	return filepath.Join(m.uploadDir(uploadID), fmt.Sprintf("part-%05d.part", partNumber))
}

func (m *Manager) remainderPath(uploadID string) string {
	return filepath.Join(m.uploadDir(uploadID), "remainder.bin")
}

// CreateMultipartUpload initiates a new multipart upload session persisted in SQLite.
func (m *Manager) CreateMultipartUpload(ctx context.Context, bucket, key, contentType string) (string, error) {
	// Ensure bucket exists (or auto-create if configured)
	if _, err := m.resolver.ResolveBucket(ctx, bucket, m.cfg.AutoCreateBucket); err != nil {
		return "", err
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	uploadID := uuid.NewString()
	if err := os.MkdirAll(m.uploadDir(uploadID), 0o755); err != nil {
		return "", fmt.Errorf("create upload dir: %w", err)
	}

	rec := &store.UploadRecord{
		UploadID:        uploadID,
		Bucket:          bucket,
		ObjectKey:       strings.TrimPrefix(key, "/"),
		ContentType:     contentType,
		NextPartToFlush: 1,
		Status:          "active",
	}
	if err := m.store.CreateUpload(ctx, rec); err != nil {
		_ = os.RemoveAll(m.uploadDir(uploadID))
		return "", err
	}
	return uploadID, nil
}

// UploadPart writes an incoming S3 multipart part to bounded local temp disk, computes its MD5 ETag,
// and triggers the background sliding-window flusher.
func (m *Manager) UploadPart(ctx context.Context, uploadID string, partNumber int, body io.Reader, contentLength int64) (string, error) {
	if partNumber < 1 || partNumber > 10000 {
		return "", ErrInvalidPart
	}
	u, err := m.store.GetUpload(ctx, uploadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", ErrUploadNotFound
		}
		return "", err
	}
	if u.Status != "active" {
		return "", ErrUploadNotFound
	}

	// Reserve estimated temp disk space (enforcing soft backpressure & 18GB hard cap).
	reserveBytes := contentLength
	if reserveBytes < 0 {
		reserveBytes = 8 * config.MiB // fallback estimate for chunked transfers without decoded length
	}
	if err := m.quota.Reserve(ctx, reserveBytes, 30*time.Second); err != nil {
		return "", err
	}

	if err := os.MkdirAll(m.uploadDir(uploadID), 0o755); err != nil {
		m.quota.Release(reserveBytes)
		return "", err
	}

	tmpFile := filepath.Join(m.uploadDir(uploadID), fmt.Sprintf("part-%05d.%s.tmp", partNumber, uuid.NewString()[:8]))
	f, err := os.Create(tmpFile)
	if err != nil {
		m.quota.Release(reserveBytes)
		return "", err
	}

	hasher := md5.New()
	written, copyErr := io.Copy(io.MultiWriter(f, hasher), body)
	closeErr := f.Close()
	if copyErr != nil || closeErr != nil {
		_ = os.Remove(tmpFile)
		m.quota.Release(reserveBytes)
		if copyErr != nil {
			return "", copyErr
		}
		return "", closeErr
	}

	// Adjust disk quota from estimate to exact written size.
	m.quota.Adjust(written - reserveBytes)
	etag := hex.EncodeToString(hasher.Sum(nil))

	// Check if this part was already flushed to Google Drive (idempotent client retry).
	existingPart, getPartErr := m.store.GetPart(ctx, uploadID, partNumber)
	if getPartErr == nil && existingPart.State == "flushed" {
		_ = os.Remove(tmpFile)
		m.quota.Release(written)
		if existingPart.ETag == etag && existingPart.Size == written {
			return etag, nil
		}
		return "", ErrAlreadyFlushedDiff
	}

	finalPath := m.partPath(uploadID, partNumber)
	// If overwriting an unflushed part on disk, release its previous size.
	var oldSize int64
	if getPartErr == nil && existingPart.State == "received" {
		oldSize = existingPart.Size
	}

	if err := os.Rename(tmpFile, finalPath); err != nil {
		_ = os.Remove(tmpFile)
		m.quota.Release(written)
		return "", err
	}
	if oldSize > 0 {
		m.quota.Release(oldSize)
	}

	if err := m.store.UpsertPart(ctx, &store.PartRecord{
		UploadID:   uploadID,
		PartNumber: partNumber,
		Size:       written,
		ETag:       etag,
		State:      "received",
		TempPath:   finalPath,
	}); err != nil {
		return "", err
	}

	// Wake background sliding-window flusher!
	m.signalFlush(uploadID)
	return etag, nil
}

// ListParts returns all parts recorded in SQLite (both flushed and still on disk).
func (m *Manager) ListParts(ctx context.Context, uploadID string) (*store.UploadRecord, []*store.PartRecord, error) {
	u, err := m.store.GetUpload(ctx, uploadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil, ErrUploadNotFound
		}
		return nil, nil, err
	}
	parts, err := m.store.ListParts(ctx, uploadID)
	if err != nil {
		return nil, nil, err
	}
	return u, parts, nil
}

// ListUploads lists active multipart uploads in a bucket.
func (m *Manager) ListUploads(ctx context.Context, bucket, prefix string) ([]*store.UploadRecord, error) {
	return m.store.ListActiveUploads(ctx, bucket, prefix)
}

// AbortMultipartUpload cancels background flushing, aborts Google Drive session, and deletes all local temp files.
func (m *Manager) AbortMultipartUpload(ctx context.Context, uploadID string) error {
	u, err := m.store.GetUpload(ctx, uploadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return ErrUploadNotFound
		}
		return err
	}

	m.removeCoord(uploadID)
	if u.GDriveSessionURI != "" {
		_ = m.resolver.Client().CancelResumableUpload(ctx, u.GDriveSessionURI)
	}
	m.cleanupUploadFiles(uploadID)
	return m.store.DeleteUpload(ctx, uploadID)
}

// CompleteMultipartUpload flushes all remaining parts + remainder to Google Drive and returns the completed S3 ETag.
func (m *Manager) CompleteMultipartUpload(ctx context.Context, uploadID string, reqParts []CompletePartInput) (string, *gdrive.FileMeta, error) {
	if len(reqParts) == 0 {
		return "", nil, ErrInvalidPart
	}

	coord := m.getOrCreateCoord(uploadID)
	coord.mu.Lock()
	defer coord.mu.Unlock()

	u, err := m.store.GetUpload(ctx, uploadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", nil, ErrUploadNotFound
		}
		return "", nil, err
	}
	if u.Status != "active" && u.Status != "completing" {
		return "", nil, ErrUploadNotFound
	}
	_ = m.store.UpdateUploadStatus(ctx, uploadID, "completing")

	dbParts, err := m.store.ListParts(ctx, uploadID)
	if err != nil {
		return "", nil, err
	}
	partMap := make(map[int]*store.PartRecord, len(dbParts))
	for _, p := range dbParts {
		partMap[p.PartNumber] = p
	}

	// Validate requested parts ordering, existence, and ETags.
	var orderedParts []*store.PartRecord
	var totalSize int64
	prevNum := 0
	for _, rp := range reqParts {
		if rp.PartNumber <= prevNum {
			return "", nil, fmt.Errorf("%w: parts must be in ascending order", ErrInvalidPart)
		}
		prevNum = rp.PartNumber
		p, ok := partMap[rp.PartNumber]
		if !ok {
			return "", nil, fmt.Errorf("%w: missing part %d", ErrInvalidPart, rp.PartNumber)
		}
		wantETag := strings.Trim(strings.TrimSpace(rp.ETag), `"`)
		if wantETag != "" && !strings.EqualFold(wantETag, p.ETag) {
			return "", nil, fmt.Errorf("%w: part %d expected %s got %s", ErrPartETagMismatch, rp.PartNumber, p.ETag, wantETag)
		}
		orderedParts = append(orderedParts, p)
		totalSize += p.Size
	}

	parentID, fileName, err := m.resolver.EnsureParentFolder(ctx, u.Bucket, u.ObjectKey)
	if err != nil {
		return "", nil, err
	}

	// Special case: 0-byte multipart object
	if totalSize == 0 {
		var existingID string
		if existing, err := m.resolver.ResolveObject(ctx, u.Bucket, u.ObjectKey); err == nil {
			existingID = existing.FileID
		}
		meta, err := m.resolver.Client().UploadMultipartSmall(ctx, parentID, existingID, fileName, u.ContentType, nil)
		if err != nil {
			return "", nil, err
		}
		m.resolver.RecordUploadedFile(ctx, u.Bucket, u.ObjectKey, parentID, meta)
		m.finalizeCleanup(ctx, uploadID)
		return computeMultipartETag(orderedParts), meta, nil
	}

	// Ensure GDrive Resumable Upload session exists.
	if err := m.ensureGDriveSessionLocked(ctx, u, parentID, fileName); err != nil {
		return "", nil, err
	}

	// Verify all already-flushed parts are a prefix of orderedParts, then collect remaining unflushed parts.
	var remainingParts []*store.PartRecord
	for _, p := range orderedParts {
		if p.State == "flushed" {
			continue
		}
		remainingParts = append(remainingParts, p)
	}

	// Flush all remaining parts cleanly using the sliding-window helper, leaving final bytes in remainder.bin.
	for _, p := range remainingParts {
		if err := m.flushSinglePartLocked(ctx, u, p); err != nil {
			return "", nil, err
		}
	}

	// Now flush the final remainder.bin with the exact totalSize to complete the Google Drive upload!
	remBytes, err := m.readRemainder(uploadID)
	if err != nil {
		return "", nil, err
	}

	// Resync with GDrive in case a previous attempt already committed some or all bytes.
	startOffset := u.FlushedBytes
	if synced, doneMeta, qErr := m.resolver.Client().QueryResumableStatus(ctx, u.GDriveSessionURI); qErr == nil {
		if doneMeta != nil {
			m.resolver.RecordUploadedFile(ctx, u.Bucket, u.ObjectKey, parentID, doneMeta)
			m.finalizeCleanup(ctx, uploadID)
			return computeMultipartETag(orderedParts), doneMeta, nil
		}
		if synced > startOffset && synced <= startOffset+int64(len(remBytes)) {
			remBytes = remBytes[synced-startOffset:]
			startOffset = synced
		}
	}

	finalMeta, _, err := m.resolver.Client().UploadResumableChunk(ctx, u.GDriveSessionURI, startOffset, remBytes, totalSize)
	if err != nil {
		return "", nil, fmt.Errorf("finalize gdrive upload: %w", err)
	}
	if finalMeta == nil {
		return "", nil, errors.New("gdrive final chunk did not return completed file metadata")
	}

	m.resolver.RecordUploadedFile(ctx, u.Bucket, u.ObjectKey, parentID, finalMeta)
	m.finalizeCleanup(ctx, uploadID)
	return computeMultipartETag(orderedParts), finalMeta, nil
}

// flushWorker runs in the background for a single uploadId, pushing contiguous parts as they arrive.
func (m *Manager) flushWorker(uploadID string, coord *uploadCoord) {
	for {
		select {
		case <-coord.ctx.Done():
			return
		case <-coord.flushCh:
			m.flushAvailableContiguous(coord.ctx, uploadID, coord)
		}
	}
}

func (m *Manager) flushAvailableContiguous(ctx context.Context, uploadID string, coord *uploadCoord) {
	// Acquire global flush concurrency slot
	select {
	case m.flushSem <- struct{}{}:
		defer func() { <-m.flushSem }()
	case <-ctx.Done():
		return
	}

	coord.mu.Lock()
	defer coord.mu.Unlock()

	u, err := m.store.GetUpload(ctx, uploadID)
	if err != nil || u.Status != "active" {
		return
	}

	for {
		if ctx.Err() != nil {
			return
		}
		part, err := m.store.GetPart(ctx, uploadID, u.NextPartToFlush)
		if err != nil || part.State != "received" {
			return // Next contiguous part has not arrived yet
		}

		parentID, fileName, err := m.resolver.EnsureParentFolder(ctx, u.Bucket, u.ObjectKey)
		if err != nil {
			m.logger.Warn("background flush: ensure parent folder failed", "upload_id", uploadID, "err", err)
			return
		}
		if err := m.ensureGDriveSessionLocked(ctx, u, parentID, fileName); err != nil {
			m.logger.Warn("background flush: start gdrive session failed", "upload_id", uploadID, "err", err)
			return
		}
		if err := m.flushSinglePartLocked(ctx, u, part); err != nil {
			m.logger.Warn("background flush: flush part failed", "upload_id", uploadID, "part", part.PartNumber, "err", err)
			return
		}
	}
}

func (m *Manager) ensureGDriveSessionLocked(ctx context.Context, u *store.UploadRecord, parentID, fileName string) error {
	if u.GDriveSessionURI != "" {
		return nil
	}
	var existingID string
	if existing, err := m.resolver.ResolveObject(ctx, u.Bucket, u.ObjectKey); err == nil {
		existingID = existing.FileID
	}
	sessionURI, err := m.resolver.Client().StartResumableUpload(ctx, parentID, existingID, fileName, u.ContentType)
	if err != nil {
		return err
	}
	u.GDriveSessionURI = sessionURI
	u.GDriveExistingFileID = existingID
	return m.store.UpdateUploadSession(ctx, u.UploadID, sessionURI, existingID)
}

// flushSinglePartLocked combines remainder.bin + part file, pushes the largest 256KiB-aligned prefix
// (keeping 1..262144 bytes in remainder.bin for finalization), updates SQLite, and deletes the temp part file.
func (m *Manager) flushSinglePartLocked(ctx context.Context, u *store.UploadRecord, part *store.PartRecord) error {
	remBytes, err := m.readRemainder(u.UploadID)
	if err != nil {
		return err
	}
	oldRemSize := int64(len(remBytes))

	partFile, err := os.Open(part.TempPath)
	if err != nil {
		return fmt.Errorf("open part %d temp file: %w", part.PartNumber, err)
	}
	defer partFile.Close()

	totalAvail := oldRemSize + part.Size
	if totalAvail == 0 {
		// Empty part: just mark flushed and delete
		_ = partFile.Close()
		_ = os.Remove(part.TempPath)
		u.NextPartToFlush = part.PartNumber + 1
		if err := m.store.MarkPartFlushed(ctx, u.UploadID, part.PartNumber); err != nil {
			return err
		}
		return m.store.UpdateUploadProgress(ctx, u.UploadID, u.NextPartToFlush, u.FlushedBytes, oldRemSize)
	}

	// Keep at least 1 byte (up to 256 KiB) in remainder.bin so CompleteMultipartUpload always has a clean final chunk.
	var toFlush int64
	if totalAvail > config.GDriveChunkGranularity {
		toFlush = ((totalAvail - 1) / config.GDriveChunkGranularity) * config.GDriveChunkGranularity
	}
	newRemSize := totalAvail - toFlush

	combined := io.MultiReader(bytes.NewReader(remBytes), partFile)

	// If we are resuming after a crash mid-part, check Google Drive's committed offset first.
	var skipBytes int64
	if toFlush > 0 && u.GDriveSessionURI != "" {
		if synced, _, qErr := m.resolver.Client().QueryResumableStatus(ctx, u.GDriveSessionURI); qErr == nil {
			if synced > u.FlushedBytes && synced <= u.FlushedBytes+toFlush {
				skipBytes = synced - u.FlushedBytes
			}
		}
	}

	// Stream `toFlush` bytes to Google Drive in ChunkFlushSizeBytes (e.g. 8 MiB) chunks.
	if toFlush > 0 {
		if skipBytes > 0 {
			if _, err := io.CopyN(io.Discard, combined, skipBytes); err != nil {
				return err
			}
		}
		offset := u.FlushedBytes + skipBytes
		remainingToSend := toFlush - skipBytes
		buf := make([]byte, m.cfg.ChunkFlushSizeBytes)

		for remainingToSend > 0 {
			chunkLen := int64(len(buf))
			if chunkLen > remainingToSend {
				chunkLen = remainingToSend
			}
			if _, err := io.ReadFull(combined, buf[:chunkLen]); err != nil {
				return fmt.Errorf("read spool stream for part %d: %w", part.PartNumber, err)
			}
			_, committed, err := m.resolver.Client().UploadResumableChunk(ctx, u.GDriveSessionURI, offset, buf[:chunkLen], -1)
			if err != nil {
				return fmt.Errorf("push part %d chunk to gdrive: %w", part.PartNumber, err)
			}
			offset = committed
			remainingToSend -= chunkLen
		}
	}

	// Read remaining tail (1..262144 bytes) and atomically persist as remainder.bin.
	newRemBytes := make([]byte, newRemSize)
	if newRemSize > 0 {
		if _, err := io.ReadFull(combined, newRemBytes); err != nil {
			return fmt.Errorf("read new remainder for part %d: %w", part.PartNumber, err)
		}
	}
	if err := m.writeRemainder(u.UploadID, newRemBytes); err != nil {
		return err
	}

	u.FlushedBytes += toFlush
	u.RemainderSize = newRemSize
	if part.PartNumber >= u.NextPartToFlush {
		u.NextPartToFlush = part.PartNumber + 1
	}

	if err := m.store.MarkPartFlushed(ctx, u.UploadID, part.PartNumber); err != nil {
		return err
	}
	if err := m.store.UpdateUploadProgress(ctx, u.UploadID, u.NextPartToFlush, u.FlushedBytes, u.RemainderSize); err != nil {
		return err
	}

	// Delete the temp part file immediately and release disk quota!
	_ = partFile.Close()
	if err := os.Remove(part.TempPath); err == nil || os.IsNotExist(err) {
		freed := part.Size + oldRemSize - newRemSize
		m.quota.Release(freed)
	}
	return nil
}

func (m *Manager) readRemainder(uploadID string) ([]byte, error) {
	data, err := os.ReadFile(m.remainderPath(uploadID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return data, err
}

func (m *Manager) writeRemainder(uploadID string, data []byte) error {
	p := m.remainderPath(uploadID)
	if len(data) == 0 {
		_ = os.Remove(p)
		return nil
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func (m *Manager) finalizeCleanup(ctx context.Context, uploadID string) {
	m.removeCoord(uploadID)
	m.cleanupUploadFiles(uploadID)
	_ = m.store.DeleteUpload(ctx, uploadID)
}

func (m *Manager) cleanupUploadFiles(uploadID string) {
	dir := m.uploadDir(uploadID)
	var freed int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			freed += info.Size()
		}
		return nil
	})
	_ = os.RemoveAll(dir)
	m.quota.Release(freed)
}

func (m *Manager) recoverActiveUploads() {
	uploads, err := m.store.ListActiveUploads(context.Background(), "", "")
	if err != nil {
		m.logger.Warn("failed to recover active uploads", "err", err)
		return
	}
	for _, u := range uploads {
		m.logger.Info("recovering multipart upload from sqlite", "upload_id", u.UploadID, "bucket", u.Bucket, "key", u.ObjectKey, "flushed_bytes", u.FlushedBytes)
		m.signalFlush(u.UploadID)
	}
}

func (m *Manager) gcLoop() {
	ticker := time.NewTicker(15 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-m.bgCtx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-m.cfg.UploadPartTTL)
			expired, err := m.store.ListExpiredUploads(m.bgCtx, cutoff)
			if err != nil {
				continue
			}
			for _, u := range expired {
				m.logger.Info("cleaning up expired multipart upload", "upload_id", u.UploadID, "key", u.ObjectKey)
				_ = m.AbortMultipartUpload(m.bgCtx, u.UploadID)
			}
		}
	}
}

// computeMultipartETag computes the AWS S3 multipart ETag: hex(md5(concat(binary_md5_of_parts))) + "-" + count.
func computeMultipartETag(parts []*store.PartRecord) string {
	h := md5.New()
	for _, p := range parts {
		raw, err := hex.DecodeString(strings.Trim(p.ETag, `"`))
		if err == nil && len(raw) == md5.Size {
			h.Write(raw)
		} else {
			h.Write([]byte(p.ETag))
		}
	}
	return fmt.Sprintf("%s-%d", hex.EncodeToString(h.Sum(nil)), len(parts))
}

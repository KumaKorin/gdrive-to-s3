package main_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"gdrive-s3/internal/config"
	"gdrive-s3/internal/gdrive"
	"gdrive-s3/internal/s3api"
	"gdrive-s3/internal/store"
	"gdrive-s3/internal/uploader"
)

// mockGDrive simulates Google Drive v3 API including strict 256 KiB resumable upload validation.
type mockGDrive struct {
	mu       sync.Mutex
	nextID   int
	files    map[string]*mockFile
	sessions map[string]*mockSession
	srv      *httptest.Server
}

type mockFile struct {
	ID           string
	Name         string
	MimeType     string
	Parents      []string
	Data         []byte
	ModifiedTime time.Time
}

type mockSession struct {
	ID             string
	ParentID       string
	ExistingFileID string
	Name           string
	MimeType       string
	Buf            bytes.Buffer
	CompletedFile  *mockFile
}

func newMockGDrive() *mockGDrive {
	m := &mockGDrive{
		files:    make(map[string]*mockFile),
		sessions: make(map[string]*mockSession),
	}
	m.files["root"] = &mockFile{
		ID:           "root",
		Name:         "My Drive",
		MimeType:     gdrive.FolderMimeType,
		ModifiedTime: time.Now().UTC(),
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handle))
	return m
}

func (m *mockGDrive) close() { m.srv.Close() }

func (m *mockGDrive) newID() string {
	m.nextID++
	return fmt.Sprintf("gdfile-%d", m.nextID)
}

func (m *mockGDrive) fileJSON(f *mockFile) map[string]any {
	sum := md5.Sum(f.Data)
	sum256 := sha256.Sum256(f.Data)
	res := map[string]any{
		"id":           f.ID,
		"name":         f.Name,
		"mimeType":     f.MimeType,
		"modifiedTime": f.ModifiedTime.UTC().Format(time.RFC3339Nano),
		"parents":      f.Parents,
		"trashed":      false,
	}
	if f.MimeType != gdrive.FolderMimeType {
		res["size"] = strconv.Itoa(len(f.Data))
		res["md5Checksum"] = hex.EncodeToString(sum[:])
		res["sha256Checksum"] = hex.EncodeToString(sum256[:])
	}
	return res
}

func (m *mockGDrive) handle(w http.ResponseWriter, r *http.Request) {
	// Resumable upload chunk PUT /upload/sessions/{sid}
	if strings.HasPrefix(r.URL.Path, "/upload/sessions/") {
		sid := strings.TrimPrefix(r.URL.Path, "/upload/sessions/")
		m.handleResumableSession(w, r, sid)
		return
	}

	// Upload endpoints: /upload/drive/v3/files or /upload/drive/v3/files/{id}
	if strings.HasPrefix(r.URL.Path, "/upload/drive/v3/files") {
		m.handleUploadStart(w, r)
		return
	}

	// API endpoints: /drive/v3/files...
	if strings.HasPrefix(r.URL.Path, "/drive/v3/files") {
		m.handleDriveFiles(w, r)
		return
	}

	http.NotFound(w, r)
}

func (m *mockGDrive) handleDriveFiles(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/drive/v3/files")
	rest = strings.TrimPrefix(rest, "/")

	// Copy: POST /drive/v3/files/{id}/copy
	if strings.HasSuffix(rest, "/copy") && r.Method == http.MethodPost {
		srcID := strings.TrimSuffix(rest, "/copy")
		var body struct {
			Name    string   `json:"name"`
			Parents []string `json:"parents"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		src, ok := m.files[srcID]
		if !ok {
			m.mu.Unlock()
			http.NotFound(w, r)
			return
		}
		cpData := append([]byte(nil), src.Data...)
		nf := &mockFile{
			ID:           m.newID(),
			Name:         body.Name,
			MimeType:     src.MimeType,
			Parents:      body.Parents,
			Data:         cpData,
			ModifiedTime: time.Now().UTC(),
		}
		m.files[nf.ID] = nf
		out := m.fileJSON(nf)
		m.mu.Unlock()
		_ = json.NewEncoder(w).Encode(out)
		return
	}

	// Specific file operations: /drive/v3/files/{id}
	if rest != "" {
		fileID := rest
		switch r.Method {
		case http.MethodGet:
			if r.URL.Query().Get("alt") == "media" {
				m.mu.Lock()
				f, ok := m.files[fileID]
				if !ok {
					m.mu.Unlock()
					http.NotFound(w, r)
					return
				}
				data := append([]byte(nil), f.Data...)
				mt := f.MimeType
				mod := f.ModifiedTime
				m.mu.Unlock()
				w.Header().Set("Content-Type", mt)
				http.ServeContent(w, r, f.Name, mod, bytes.NewReader(data))
				return
			}
		case http.MethodDelete:
			m.mu.Lock()
			delete(m.files, fileID)
			m.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
		return
	}

	// Collection operations: /drive/v3/files
	switch r.Method {
	case http.MethodGet:
		q := r.URL.Query().Get("q")
		parentID, nameFilter := parseSimpleDriveQuery(q)
		m.mu.Lock()
		var list []map[string]any
		for _, f := range m.files {
			if f.ID == "root" {
				continue
			}
			hasParent := false
			for _, p := range f.Parents {
				if p == parentID {
					hasParent = true
					break
				}
			}
			if !hasParent {
				continue
			}
			if nameFilter != "" && f.Name != nameFilter {
				continue
			}
			list = append(list, m.fileJSON(f))
		}
		m.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"files": list})
	case http.MethodPost:
		var body struct {
			Name     string   `json:"name"`
			MimeType string   `json:"mimeType"`
			Parents  []string `json:"parents"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		nf := &mockFile{
			ID:           m.newID(),
			Name:         body.Name,
			MimeType:     body.MimeType,
			Parents:      body.Parents,
			ModifiedTime: time.Now().UTC(),
		}
		m.files[nf.ID] = nf
		out := m.fileJSON(nf)
		m.mu.Unlock()
		_ = json.NewEncoder(w).Encode(out)
	}
}

func (m *mockGDrive) handleUploadStart(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/upload/drive/v3/files")
	existingID := strings.TrimPrefix(rest, "/")
	uploadType := r.URL.Query().Get("uploadType")

	if uploadType == "multipart" {
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		metaPart, err := mr.NextPart()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var meta struct {
			Name     string   `json:"name"`
			Parents  []string `json:"parents"`
			MimeType string   `json:"mimeType"`
		}
		_ = json.NewDecoder(metaPart).Decode(&meta)

		mediaPart, err := mr.NextPart()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data, _ := io.ReadAll(mediaPart)

		m.mu.Lock()
		var f *mockFile
		if existingID != "" && m.files[existingID] != nil {
			f = m.files[existingID]
			f.Data = data
			f.MimeType = meta.MimeType
			f.ModifiedTime = time.Now().UTC()
		} else {
			f = &mockFile{
				ID:           m.newID(),
				Name:         meta.Name,
				MimeType:     meta.MimeType,
				Parents:      meta.Parents,
				Data:         data,
				ModifiedTime: time.Now().UTC(),
			}
			m.files[f.ID] = f
		}
		out := m.fileJSON(f)
		m.mu.Unlock()
		_ = json.NewEncoder(w).Encode(out)
		return
	}

	if uploadType == "resumable" {
		var meta struct {
			Name     string   `json:"name"`
			Parents  []string `json:"parents"`
			MimeType string   `json:"mimeType"`
		}
		_ = json.NewDecoder(r.Body).Decode(&meta)
		m.mu.Lock()
		sid := fmt.Sprintf("sess-%d", len(m.sessions)+1)
		parent := "root"
		if len(meta.Parents) > 0 {
			parent = meta.Parents[0]
		}
		m.sessions[sid] = &mockSession{
			ID:             sid,
			ParentID:       parent,
			ExistingFileID: existingID,
			Name:           meta.Name,
			MimeType:       meta.MimeType,
		}
		m.mu.Unlock()
		w.Header().Set("Location", m.srv.URL+"/upload/sessions/"+sid)
		w.WriteHeader(http.StatusOK)
		return
	}

	http.Error(w, "unsupported uploadType", http.StatusBadRequest)
}

func (m *mockGDrive) handleResumableSession(w http.ResponseWriter, r *http.Request, sid string) {
	m.mu.Lock()
	sess, ok := m.sessions[sid]
	m.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}

	if r.Method == http.MethodDelete {
		m.mu.Lock()
		delete(m.sessions, sid)
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}

	cr := r.Header.Get("Content-Range")
	if cr == "bytes */*" {
		m.mu.Lock()
		defer m.mu.Unlock()
		if sess.CompletedFile != nil {
			_ = json.NewEncoder(w).Encode(m.fileJSON(sess.CompletedFile))
			return
		}
		if sess.Buf.Len() > 0 {
			w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", sess.Buf.Len()-1))
		}
		w.WriteHeader(http.StatusPermanentRedirect)
		return
	}

	data, _ := io.ReadAll(r.Body)

	// Parse "bytes start-end/total" or "bytes start-end/*"
	if !strings.HasPrefix(cr, "bytes ") {
		http.Error(w, "missing Content-Range", http.StatusBadRequest)
		return
	}
	parts := strings.Split(strings.TrimPrefix(cr, "bytes "), "/")
	if len(parts) != 2 {
		http.Error(w, "bad Content-Range", http.StatusBadRequest)
		return
	}
	totalStr := parts[1]
	isFinal := totalStr != "*"

	// Enforce Google Drive's strict 256 KiB multiple rule for non-final chunks!
	if !isFinal && len(data)%config.GDriveChunkGranularity != 0 {
		http.Error(w, fmt.Sprintf("non-final chunk %d is not a multiple of 256 KiB", len(data)), http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if parts[0] != "*" {
		rangeBounds := strings.Split(parts[0], "-")
		start, _ := strconv.Atoi(rangeBounds[0])
		if start != sess.Buf.Len() {
			http.Error(w, fmt.Sprintf("offset mismatch: got %d want %d", start, sess.Buf.Len()), http.StatusBadRequest)
			return
		}
		sess.Buf.Write(data)
	}

	if !isFinal {
		w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", sess.Buf.Len()-1))
		w.WriteHeader(http.StatusPermanentRedirect)
		return
	}

	expectedTotal, _ := strconv.Atoi(totalStr)
	if sess.Buf.Len() != expectedTotal {
		http.Error(w, fmt.Sprintf("final size mismatch: got %d want %d", sess.Buf.Len(), expectedTotal), http.StatusBadRequest)
		return
	}

	var f *mockFile
	if sess.ExistingFileID != "" && m.files[sess.ExistingFileID] != nil {
		f = m.files[sess.ExistingFileID]
		f.Data = append([]byte(nil), sess.Buf.Bytes()...)
		f.MimeType = sess.MimeType
		f.ModifiedTime = time.Now().UTC()
	} else {
		f = &mockFile{
			ID:           m.newID(),
			Name:         sess.Name,
			MimeType:     sess.MimeType,
			Parents:      []string{sess.ParentID},
			Data:         append([]byte(nil), sess.Buf.Bytes()...),
			ModifiedTime: time.Now().UTC(),
		}
		m.files[f.ID] = f
	}
	sess.CompletedFile = f
	_ = json.NewEncoder(w).Encode(m.fileJSON(f))
}

func parseSimpleDriveQuery(q string) (parentID, name string) {
	// Parses: '<parent>' in parents and name = '<name>' and trashed = false
	if idx := strings.Index(q, "' in parents"); idx > 0 {
		start := strings.LastIndex(q[:idx], "'")
		if start >= 0 {
			parentID = q[start+1 : idx]
		}
	}
	if idx := strings.Index(q, "name = '"); idx >= 0 {
		rest := q[idx+len("name = '"):]
		if end := strings.Index(rest, "'"); end >= 0 {
			name = rest[:end]
		}
	}
	return parentID, name
}

type testEnv struct {
	mockGD   *mockGDrive
	cfg      *config.Config
	st       *store.Store
	quota    *store.DiskQuota
	upMgr    *uploader.Manager
	s3Srv    *httptest.Server
	s3Client *s3.Client
	presign  *s3.PresignClient
}

func startTestEnv(t *testing.T, mockGD *mockGDrive, dataDir, tempDir string, softLimit, hardLimit int64) *testEnv {
	t.Helper()
	cfg := &config.Config{
		S3AccessKey:         "test-ak",
		S3SecretKey:         "test-sk-super-secret",
		S3Region:            "us-east-1",
		AutoCreateBucket:    true,
		CORSOrigins:         []string{"*"},
		GDriveRootFolderID:  "root",
		GDriveAPIBaseURL:    mockGD.srv.URL + "/drive/v3",
		GDriveUploadBase:    mockGD.srv.URL + "/upload/drive/v3",
		DataDir:             dataDir,
		TempDir:             tempDir,
		TempSoftLimitBytes:  softLimit,
		TempHardLimitBytes:  hardLimit,
		UploadPartTTL:       time.Hour,
		PathCacheTTL:        time.Minute,
		FlushConcurrency:    2,
		ChunkFlushSizeBytes: 512 * config.KiB,
		LogLevel:            "error",
	}

	st, err := store.Open(cfg.DBPath())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	quota := store.NewDiskQuota(cfg.TempSoftLimitBytes, cfg.TempHardLimitBytes)
	gdClient := gdrive.NewClient(cfg, nil, mockGD.srv.Client())
	resolver := gdrive.NewPathResolver(gdClient, st, cfg)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	upMgr, err := uploader.NewManager(cfg, st, quota, resolver, logger)
	if err != nil {
		t.Fatalf("new uploader: %v", err)
	}
	apiSrv := s3api.NewServer(cfg, st, resolver, upMgr, logger)
	httpSrv := httptest.NewServer(apiSrv)

	s3Client := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(httpSrv.URL),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(cfg.S3AccessKey, cfg.S3SecretKey, ""),
	})

	return &testEnv{
		mockGD:   mockGD,
		cfg:      cfg,
		st:       st,
		quota:    quota,
		upMgr:    upMgr,
		s3Srv:    httpSrv,
		s3Client: s3Client,
		presign:  s3.NewPresignClient(s3Client),
	}
}

func (e *testEnv) close() {
	e.s3Srv.Close()
	e.upMgr.Close()
	_ = e.st.Close()
}

func TestCloudreveV4EndToEnd(t *testing.T) {
	ctx := context.Background()
	mockGD := newMockGDrive()
	defer mockGD.close()

	baseDir := t.TempDir()
	dataDir := filepath.Join(baseDir, "data")
	tempDir := filepath.Join(baseDir, "tmp")

	env := startTestEnv(t, mockGD, dataDir, tempDir, 16*config.MiB, 20*config.MiB)
	defer env.close()

	bucket := "anime"

	// 1. CreateBucket & HeadBucket & ListBuckets
	if _, err := env.s3Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket failed: %v", err)
	}
	if _, err := env.s3Client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("HeadBucket failed: %v", err)
	}
	lb, err := env.s3Client.ListBuckets(ctx, &s3.ListBucketsInput{})
	if err != nil || len(lb.Buckets) != 1 || *lb.Buckets[0].Name != bucket {
		t.Fatalf("ListBuckets unexpected: %+v, err=%v", lb, err)
	}

	// 2. Cloudreve CORS setup (PutBucketCors + OPTIONS preflight)
	_, err = env.s3Client.PutBucketCors(ctx, &s3.PutBucketCorsInput{
		Bucket: aws.String(bucket),
		CORSConfiguration: &types.CORSConfiguration{
			CORSRules: []types.CORSRule{{
				AllowedOrigins: []string{"https://pan.example.com"},
				AllowedMethods: []string{"GET", "PUT", "POST", "DELETE", "HEAD"},
				AllowedHeaders: []string{"*"},
				ExposeHeaders:  []string{"ETag"},
				MaxAgeSeconds:  aws.Int32(3600),
			}},
		},
	})
	if err != nil {
		t.Fatalf("PutBucketCors failed: %v", err)
	}
	optReq, _ := http.NewRequest(http.MethodOptions, env.s3Srv.URL+"/"+bucket+"/test.mkv", nil)
	optReq.Header.Set("Origin", "https://pan.example.com")
	optReq.Header.Set("Access-Control-Request-Method", "PUT")
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil || optResp.StatusCode != http.StatusOK {
		t.Fatalf("CORS OPTIONS failed: status=%v err=%v", optResp, err)
	}
	if !strings.Contains(optResp.Header.Get("Access-Control-Expose-Headers"), "ETag") {
		t.Fatalf("CORS missing ETag in Expose-Headers: %q", optResp.Header.Get("Access-Control-Expose-Headers"))
	}
	_ = optResp.Body.Close()

	// 3. PutObject (Unicode anime path) + HeadObject + Range GetObject + Presigned Download with filename override
	animeKey := "番剧/葬送的芙莉莲/01 [1080p].mkv"
	payload := make([]byte, 128*1024)
	_, _ = rand.Read(payload)

	if _, err := env.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(animeKey),
		Body:        bytes.NewReader(payload),
		ContentType: aws.String("video/x-matroska"),
	}); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	headOut, err := env.s3Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:       aws.String(bucket),
		Key:          aws.String(animeKey),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil || *headOut.ContentLength != int64(len(payload)) {
		t.Fatalf("HeadObject mismatch: out=%+v err=%v", headOut, err)
	}
	wantSHA256 := sha256.Sum256(payload)
	if headOut.Metadata["gdrive-sha256"] != hex.EncodeToString(wantSHA256[:]) {
		t.Fatalf("expected x-amz-meta-gdrive-sha256=%s, got %q", hex.EncodeToString(wantSHA256[:]), headOut.Metadata["gdrive-sha256"])
	}
	if headOut.ChecksumSHA256 == nil || *headOut.ChecksumSHA256 != base64.StdEncoding.EncodeToString(wantSHA256[:]) {
		t.Fatalf("expected x-amz-checksum-sha256=%s, got %v", base64.StdEncoding.EncodeToString(wantSHA256[:]), headOut.ChecksumSHA256)
	}

	// Range download (video seeking)
	rangeOut, err := env.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(animeKey),
		Range:  aws.String("bytes=1000-2999"),
	})
	if err != nil {
		t.Fatalf("Range GetObject failed: %v", err)
	}
	rangeBytes, _ := io.ReadAll(rangeOut.Body)
	_ = rangeOut.Body.Close()
	if !bytes.Equal(rangeBytes, payload[1000:3000]) {
		t.Fatalf("Range bytes mismatch: got %d bytes", len(rangeBytes))
	}

	// Presigned GET URL with response-content-disposition (Cloudreve v4 direct download link)
	presignedGet, err := env.presign.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket:                     aws.String(bucket),
		Key:                        aws.String(animeKey),
		ResponseContentDisposition: aws.String(`attachment; filename="Frieren_01.mkv"`),
		ResponseContentType:        aws.String("video/x-matroska"),
	})
	if err != nil {
		t.Fatalf("PresignGetObject failed: %v", err)
	}
	dlResp, err := http.Get(presignedGet.URL)
	if err != nil || dlResp.StatusCode != http.StatusOK {
		t.Fatalf("Presigned GET failed: resp=%+v err=%v", dlResp, err)
	}
	if cd := dlResp.Header.Get("Content-Disposition"); !strings.Contains(cd, "Frieren_01.mkv") {
		t.Fatalf("Content-Disposition override missing: got %q", cd)
	}
	dlBytes, _ := io.ReadAll(dlResp.Body)
	_ = dlResp.Body.Close()
	if !bytes.Equal(dlBytes, payload) {
		t.Fatalf("Presigned GET payload mismatch")
	}

	// 4. Sliding-Window Multipart Upload with OUT-OF-ORDER parts, non-256KiB sizes, AND simulated server restart!
	mpKey := "番剧/葬送的芙莉莲/BD_Remux.mkv"
	createOut, err := env.s3Client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(mpKey),
		ContentType: aws.String("video/x-matroska"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}
	uploadID := *createOut.UploadId

	// Awkward part sizes (not multiples of 256 KiB!) to prove alignment + remainder.bin works!
	partSizes := []int{600 * 1024, 513 * 1024, 700 * 1024, 123 * 1024}
	partData := make([][]byte, len(partSizes))
	var expectedFull bytes.Buffer
	for i, sz := range partSizes {
		buf := make([]byte, sz)
		_, _ = rand.Read(buf)
		partData[i] = buf
		expectedFull.Write(buf)
	}

	completedParts := make([]types.CompletedPart, len(partSizes))
	uploadPartViaPresigned := func(e *testEnv, partNum int, data []byte) string {
		pre, err := e.presign.PresignUploadPart(ctx, &s3.UploadPartInput{
			Bucket:     aws.String(bucket),
			Key:        aws.String(mpKey),
			UploadId:   aws.String(uploadID),
			PartNumber: aws.Int32(int32(partNum)),
		})
		if err != nil {
			t.Fatalf("PresignUploadPart %d failed: %v", partNum, err)
		}
		req, _ := http.NewRequest(http.MethodPut, pre.URL, bytes.NewReader(data))
		req.Header.Set("Origin", "https://pan.example.com")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("UploadPart %d failed: status=%v err=%v", partNum, resp, err)
		}
		etag := resp.Header.Get("ETag")
		_ = resp.Body.Close()
		if etag == "" {
			t.Fatalf("UploadPart %d returned empty ETag", partNum)
		}
		return etag
	}

	// Upload Part 2 FIRST (out of order), then Part 1, then Part 3!
	e2 := uploadPartViaPresigned(env, 2, partData[1])
	completedParts[1] = types.CompletedPart{PartNumber: aws.Int32(2), ETag: aws.String(e2)}
	e1 := uploadPartViaPresigned(env, 1, partData[0])
	completedParts[0] = types.CompletedPart{PartNumber: aws.Int32(1), ETag: aws.String(e1)}
	e3 := uploadPartViaPresigned(env, 3, partData[2])
	completedParts[2] = types.CompletedPart{PartNumber: aws.Int32(3), ETag: aws.String(e3)}

	// Wait briefly for sliding-window flusher to push Parts 1, 2, 3 and delete their temp files!
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if env.quota.Used() <= config.GDriveChunkGranularity {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if env.quota.Used() > config.GDriveChunkGranularity {
		t.Fatalf("expected temp disk to be freed after flushing parts 1..3, still using %d bytes", env.quota.Used())
	}

	// Simulate server CRASH & RESTART before Part 4 is uploaded!
	env.close()
	env = startTestEnv(t, mockGD, dataDir, tempDir, 16*config.MiB, 20*config.MiB)
	defer env.close()

	// Verify ListParts still sees Parts 1, 2, 3 after restart (cross-restart resumable upload!)
	lpOut, err := env.s3Client.ListParts(ctx, &s3.ListPartsInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(mpKey),
		UploadId: aws.String(uploadID),
	})
	if err != nil || len(lpOut.Parts) != 3 {
		t.Fatalf("ListParts after restart expected 3 parts, got %+v err=%v", lpOut, err)
	}

	// Upload final Part 4 after restart and CompleteMultipartUpload!
	e4 := uploadPartViaPresigned(env, 4, partData[3])
	completedParts[3] = types.CompletedPart{PartNumber: aws.Int32(4), ETag: aws.String(e4)}

	compOut, err := env.s3Client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(bucket),
		Key:             aws.String(mpKey),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completedParts},
	})
	if err != nil {
		t.Fatalf("CompleteMultipartUpload failed: %v", err)
	}
	if !strings.HasSuffix(strings.Trim(*compOut.ETag, `"`), "-4") {
		t.Fatalf("expected standard multipart ETag ending with -4, got %s", *compOut.ETag)
	}

	// Download completed multipart file and verify byte-for-byte equality!
	gotMP, err := env.s3Client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(mpKey)})
	if err != nil {
		t.Fatalf("GetObject on completed multipart failed: %v", err)
	}
	gotMPBytes, _ := io.ReadAll(gotMP.Body)
	_ = gotMP.Body.Close()
	if !bytes.Equal(gotMPBytes, expectedFull.Bytes()) {
		t.Fatalf("completed multipart bytes mismatch: got %d want %d", len(gotMPBytes), expectedFull.Len())
	}

	// 5. Server-Side CopyObject (Rename) + ListObjectsV2 + Batch DeleteObjects
	renamedKey := "番剧/葬送的芙莉莲/BD_Remux_Renamed.mkv"
	if _, err := env.s3Client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String(renamedKey),
		CopySource: aws.String(bucket + "/" + mpKey),
	}); err != nil {
		t.Fatalf("CopyObject failed: %v", err)
	}

	listOut, err := env.s3Client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:    aws.String(bucket),
		Prefix:    aws.String("番剧/"),
		Delimiter: aws.String("/"),
	})
	if err != nil || len(listOut.CommonPrefixes) != 1 || *listOut.CommonPrefixes[0].Prefix != "番剧/葬送的芙莉莲/" {
		t.Fatalf("ListObjectsV2 delimiter mismatch: %+v err=%v", listOut, err)
	}

	delOut, err := env.s3Client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: aws.String(bucket),
		Delete: &types.Delete{
			Objects: []types.ObjectIdentifier{
				{Key: aws.String(mpKey)},
				{Key: aws.String(renamedKey)},
			},
		},
	})
	if err != nil || len(delOut.Deleted) != 2 || len(delOut.Errors) != 0 {
		t.Fatalf("DeleteObjects failed: out=%+v err=%v", delOut, err)
	}
}

func TestTempDiskHardQuotaProtection(t *testing.T) {
	ctx := context.Background()
	mockGD := newMockGDrive()
	defer mockGD.close()

	baseDir := t.TempDir()
	// Hard limit = 512 KiB
	env := startTestEnv(t, mockGD, filepath.Join(baseDir, "data"), filepath.Join(baseDir, "tmp"), 256*config.KiB, 512*config.KiB)
	defer env.close()

	createOut, err := env.s3Client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String("anime"),
		Key:    aws.String("too-big.mkv"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload failed: %v", err)
	}

	// Attempt to upload a 1 MiB part when hard disk quota is 512 KiB -> must fail cleanly with SlowDown (503)
	bigPart := make([]byte, 1024*1024)
	_, err = env.s3Client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:     aws.String("anime"),
		Key:        aws.String("too-big.mkv"),
		UploadId:   createOut.UploadId,
		PartNumber: aws.Int32(2), // Out-of-order so it stays on disk
		Body:       bytes.NewReader(bigPart),
	})
	if err == nil {
		t.Fatalf("expected error when part exceeds hard temp disk quota, got nil")
	}

	// AbortMultipartUpload cleans up the upload cleanly
	if _, err := env.s3Client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String("anime"),
		Key:      aws.String("too-big.mkv"),
		UploadId: createOut.UploadId,
	}); err != nil {
		t.Fatalf("AbortMultipartUpload failed: %v", err)
	}
	if env.quota.Used() != 0 {
		t.Fatalf("expected 0 temp bytes after abort, got %d", env.quota.Used())
	}
}

func TestLargeStreamingPutObject(t *testing.T) {
	ctx := context.Background()
	mockGD := newMockGDrive()
	defer mockGD.close()

	baseDir := t.TempDir()
	env := startTestEnv(t, mockGD, filepath.Join(baseDir, "data"), filepath.Join(baseDir, "tmp"), 16*config.MiB, 20*config.MiB)
	defer env.close()

	// 5.2 MiB single PUT (> 4 MiB threshold -> exercises Resumable Upload streaming path with 0 temp disk!)
	largeData := make([]byte, 5*config.MiB+200*config.KiB+13)
	_, _ = rand.Read(largeData)

	if _, err := env.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String("anime"),
		Key:         aws.String("OVA/single-put-large.mkv"),
		Body:        bytes.NewReader(largeData),
		ContentType: aws.String("video/x-matroska"),
	}); err != nil {
		t.Fatalf("large PutObject failed: %v", err)
	}
	if env.quota.Used() != 0 {
		t.Fatalf("single streaming PutObject should use 0 temp disk, used %d", env.quota.Used())
	}

	got, err := env.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String("anime"),
		Key:    aws.String("OVA/single-put-large.mkv"),
	})
	if err != nil {
		t.Fatalf("GetObject on large PutObject failed: %v", err)
	}
	gotBytes, _ := io.ReadAll(got.Body)
	_ = got.Body.Close()
	if !bytes.Equal(gotBytes, largeData) {
		t.Fatalf("large PutObject byte mismatch: got %d want %d", len(gotBytes), len(largeData))
	}
}

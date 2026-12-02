package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

var ErrNotFound = errors.New("not found")

// CachedEntry represents a cached Google Drive file or folder metadata record.
type CachedEntry struct {
	FullPath   string
	FileID     string
	ParentID   string
	Name       string
	IsFolder   bool
	Size       int64
	MD5        string
	SHA256     string
	MimeType   string
	ModifiedAt time.Time
	CachedAt   time.Time
}

// UploadRecord represents a multipart upload session persisted in SQLite.
type UploadRecord struct {
	UploadID             string
	Bucket               string
	ObjectKey            string
	ContentType          string
	GDriveSessionURI     string
	GDriveExistingFileID string
	NextPartToFlush      int
	FlushedBytes         int64
	RemainderSize        int64
	Status               string // active, completing, aborted, completed
	CreatedAt            time.Time
	UpdatedAt            time.Time
}

// PartRecord represents a single uploaded S3 multipart part.
type PartRecord struct {
	UploadID   string
	PartNumber int
	Size       int64
	ETag       string // bare hex MD5 without quotes
	State      string // received, flushed
	TempPath   string
	UpdatedAt  time.Time
}

// Store wraps SQLite persistence for path cache, multipart uploads, and bucket CORS.
type Store struct {
	db *sql.DB
}

func Open(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}

	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)", filepath.ToSlash(dbPath))
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// Single connection eliminates SQLITE_BUSY under concurrent goroutines in modernc.org/sqlite.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) migrate() error {
	schema := `
CREATE TABLE IF NOT EXISTS path_cache (
	full_path   TEXT PRIMARY KEY,
	file_id     TEXT NOT NULL,
	parent_id   TEXT NOT NULL,
	name        TEXT NOT NULL,
	is_folder   INTEGER NOT NULL,
	size        INTEGER NOT NULL,
	md5         TEXT NOT NULL,
	sha256      TEXT NOT NULL DEFAULT '',
	mime_type   TEXT NOT NULL,
	modified_at INTEGER NOT NULL,
	cached_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_path_cache_parent ON path_cache(parent_id);
CREATE INDEX IF NOT EXISTS idx_path_cache_file_id ON path_cache(file_id);

CREATE TABLE IF NOT EXISTS uploads (
	upload_id               TEXT PRIMARY KEY,
	bucket                  TEXT NOT NULL,
	object_key              TEXT NOT NULL,
	content_type            TEXT NOT NULL,
	gdrive_session_uri      TEXT NOT NULL DEFAULT '',
	gdrive_existing_file_id TEXT NOT NULL DEFAULT '',
	next_part_to_flush      INTEGER NOT NULL DEFAULT 1,
	flushed_bytes           INTEGER NOT NULL DEFAULT 0,
	remainder_size          INTEGER NOT NULL DEFAULT 0,
	status                  TEXT NOT NULL DEFAULT 'active',
	created_at              INTEGER NOT NULL,
	updated_at              INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_uploads_bucket_key ON uploads(bucket, object_key);
CREATE INDEX IF NOT EXISTS idx_uploads_status ON uploads(status);

CREATE TABLE IF NOT EXISTS upload_parts (
	upload_id   TEXT NOT NULL,
	part_number INTEGER NOT NULL,
	size        INTEGER NOT NULL,
	etag        TEXT NOT NULL,
	state       TEXT NOT NULL,
	temp_path   TEXT NOT NULL,
	updated_at  INTEGER NOT NULL,
	PRIMARY KEY (upload_id, part_number),
	FOREIGN KEY (upload_id) REFERENCES uploads(upload_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS bucket_cors (
	bucket     TEXT PRIMARY KEY,
	cors_xml   TEXT NOT NULL,
	updated_at INTEGER NOT NULL
);
`
	_, err := s.db.Exec(schema)
	if err != nil {
		return fmt.Errorf("migrate sqlite schema: %w", err)
	}
	// Idempotent migration for older databases lacking sha256 column
	_, _ = s.db.Exec(`ALTER TABLE path_cache ADD COLUMN sha256 TEXT NOT NULL DEFAULT ''`)
	return nil
}

// --- Path Cache ---

func (s *Store) GetPathCache(ctx context.Context, fullPath string, ttl time.Duration) (*CachedEntry, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT full_path, file_id, parent_id, name, is_folder, size, md5, sha256, mime_type, modified_at, cached_at
		FROM path_cache WHERE full_path = ?`, fullPath)

	var e CachedEntry
	var isFolder int
	var modUnix, cachedUnix int64
	if err := row.Scan(&e.FullPath, &e.FileID, &e.ParentID, &e.Name, &isFolder, &e.Size, &e.MD5, &e.SHA256, &e.MimeType, &modUnix, &cachedUnix); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	e.IsFolder = isFolder != 0
	e.ModifiedAt = time.Unix(0, modUnix).UTC()
	e.CachedAt = time.Unix(cachedUnix, 0).UTC()

	if ttl > 0 && time.Since(e.CachedAt) > ttl {
		return nil, ErrNotFound
	}
	return &e, nil
}

func (s *Store) PutPathCache(ctx context.Context, e *CachedEntry) error {
	isFolder := 0
	if e.IsFolder {
		isFolder = 1
	}
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO path_cache (full_path, file_id, parent_id, name, is_folder, size, md5, sha256, mime_type, modified_at, cached_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(full_path) DO UPDATE SET
			file_id = excluded.file_id,
			parent_id = excluded.parent_id,
			name = excluded.name,
			is_folder = excluded.is_folder,
			size = excluded.size,
			md5 = excluded.md5,
			sha256 = excluded.sha256,
			mime_type = excluded.mime_type,
			modified_at = excluded.modified_at,
			cached_at = excluded.cached_at`,
		e.FullPath, e.FileID, e.ParentID, e.Name, isFolder, e.Size, e.MD5, e.SHA256, e.MimeType, e.ModifiedAt.UnixNano(), now)
	return err
}

func (s *Store) DeletePathCache(ctx context.Context, fullPath string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM path_cache WHERE full_path = ? OR full_path LIKE ?`, fullPath, fullPath+"/%")
	return err
}

// --- Multipart Uploads ---

func (s *Store) CreateUpload(ctx context.Context, u *UploadRecord) error {
	now := time.Now().Unix()
	if u.NextPartToFlush == 0 {
		u.NextPartToFlush = 1
	}
	if u.Status == "" {
		u.Status = "active"
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO uploads (
			upload_id, bucket, object_key, content_type,
			gdrive_session_uri, gdrive_existing_file_id,
			next_part_to_flush, flushed_bytes, remainder_size,
			status, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		u.UploadID, u.Bucket, u.ObjectKey, u.ContentType,
		u.GDriveSessionURI, u.GDriveExistingFileID,
		u.NextPartToFlush, u.FlushedBytes, u.RemainderSize,
		u.Status, now, now)
	return err
}

func (s *Store) GetUpload(ctx context.Context, uploadID string) (*UploadRecord, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT upload_id, bucket, object_key, content_type,
			gdrive_session_uri, gdrive_existing_file_id,
			next_part_to_flush, flushed_bytes, remainder_size,
			status, created_at, updated_at
		FROM uploads WHERE upload_id = ?`, uploadID)
	return scanUpload(row)
}

func (s *Store) UpdateUploadSession(ctx context.Context, uploadID, sessionURI, existingFileID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE uploads SET gdrive_session_uri = ?, gdrive_existing_file_id = ?, updated_at = ?
		WHERE upload_id = ?`, sessionURI, existingFileID, time.Now().Unix(), uploadID)
	return err
}

func (s *Store) UpdateUploadProgress(ctx context.Context, uploadID string, nextPart int, flushedBytes, remainderSize int64) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE uploads SET next_part_to_flush = ?, flushed_bytes = ?, remainder_size = ?, updated_at = ?
		WHERE upload_id = ?`, nextPart, flushedBytes, remainderSize, time.Now().Unix(), uploadID)
	return err
}

func (s *Store) UpdateUploadStatus(ctx context.Context, uploadID, status string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE uploads SET status = ?, updated_at = ? WHERE upload_id = ?`, status, time.Now().Unix(), uploadID)
	return err
}

func (s *Store) DeleteUpload(ctx context.Context, uploadID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM uploads WHERE upload_id = ?`, uploadID)
	return err
}

func (s *Store) ListActiveUploads(ctx context.Context, bucket, prefix string) ([]*UploadRecord, error) {
	query := `
		SELECT upload_id, bucket, object_key, content_type,
			gdrive_session_uri, gdrive_existing_file_id,
			next_part_to_flush, flushed_bytes, remainder_size,
			status, created_at, updated_at
		FROM uploads WHERE status = 'active'`
	var args []any
	if bucket != "" {
		query += ` AND bucket = ?`
		args = append(args, bucket)
	}
	if prefix != "" {
		query += ` AND object_key LIKE ?`
		args = append(args, prefix+"%")
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []*UploadRecord
	for rows.Next() {
		u, err := scanUpload(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, u)
	}
	return result, rows.Err()
}

func (s *Store) ListExpiredUploads(ctx context.Context, cutoff time.Time) ([]*UploadRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT upload_id, bucket, object_key, content_type,
			gdrive_session_uri, gdrive_existing_file_id,
			next_part_to_flush, flushed_bytes, remainder_size,
			status, created_at, updated_at
		FROM uploads WHERE updated_at < ?`, cutoff.Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []*UploadRecord
	for rows.Next() {
		u, err := scanUpload(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, u)
	}
	return result, rows.Err()
}

// --- Upload Parts ---

func (s *Store) UpsertPart(ctx context.Context, p *PartRecord) error {
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO upload_parts (upload_id, part_number, size, etag, state, temp_path, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(upload_id, part_number) DO UPDATE SET
			size = excluded.size,
			etag = excluded.etag,
			state = excluded.state,
			temp_path = excluded.temp_path,
			updated_at = excluded.updated_at`,
		p.UploadID, p.PartNumber, p.Size, p.ETag, p.State, p.TempPath, now)
	if err != nil {
		return err
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE uploads SET updated_at = ? WHERE upload_id = ?`, now, p.UploadID)
	return nil
}

func (s *Store) MarkPartFlushed(ctx context.Context, uploadID string, partNumber int) error {
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
		UPDATE upload_parts SET state = 'flushed', temp_path = '', updated_at = ?
		WHERE upload_id = ? AND part_number = ?`, now, uploadID, partNumber)
	return err
}

func (s *Store) GetPart(ctx context.Context, uploadID string, partNumber int) (*PartRecord, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT upload_id, part_number, size, etag, state, temp_path, updated_at
		FROM upload_parts WHERE upload_id = ? AND part_number = ?`, uploadID, partNumber)
	var p PartRecord
	var updatedUnix int64
	if err := row.Scan(&p.UploadID, &p.PartNumber, &p.Size, &p.ETag, &p.State, &p.TempPath, &updatedUnix); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	p.UpdatedAt = time.Unix(updatedUnix, 0).UTC()
	return &p, nil
}

func (s *Store) ListParts(ctx context.Context, uploadID string) ([]*PartRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT upload_id, part_number, size, etag, state, temp_path, updated_at
		FROM upload_parts WHERE upload_id = ? ORDER BY part_number ASC`, uploadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var parts []*PartRecord
	for rows.Next() {
		var p PartRecord
		var updatedUnix int64
		if err := rows.Scan(&p.UploadID, &p.PartNumber, &p.Size, &p.ETag, &p.State, &p.TempPath, &updatedUnix); err != nil {
			return nil, err
		}
		p.UpdatedAt = time.Unix(updatedUnix, 0).UTC()
		parts = append(parts, &p)
	}
	return parts, rows.Err()
}

// --- Bucket CORS ---

func (s *Store) GetBucketCORS(ctx context.Context, bucket string) (string, error) {
	var xmlStr string
	err := s.db.QueryRowContext(ctx, `SELECT cors_xml FROM bucket_cors WHERE bucket = ?`, bucket).Scan(&xmlStr)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return xmlStr, err
}

func (s *Store) PutBucketCORS(ctx context.Context, bucket, corsXML string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO bucket_cors (bucket, cors_xml, updated_at)
		VALUES (?, ?, ?)
		ON CONFLICT(bucket) DO UPDATE SET cors_xml = excluded.cors_xml, updated_at = excluded.updated_at`,
		bucket, corsXML, time.Now().Unix())
	return err
}

func (s *Store) DeleteBucketCORS(ctx context.Context, bucket string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM bucket_cors WHERE bucket = ?`, bucket)
	return err
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanUpload(row rowScanner) (*UploadRecord, error) {
	var u UploadRecord
	var createdUnix, updatedUnix int64
	if err := row.Scan(
		&u.UploadID, &u.Bucket, &u.ObjectKey, &u.ContentType,
		&u.GDriveSessionURI, &u.GDriveExistingFileID,
		&u.NextPartToFlush, &u.FlushedBytes, &u.RemainderSize,
		&u.Status, &createdUnix, &updatedUnix,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	u.CreatedAt = time.Unix(createdUnix, 0).UTC()
	u.UpdatedAt = time.Unix(updatedUnix, 0).UTC()
	return &u, nil
}

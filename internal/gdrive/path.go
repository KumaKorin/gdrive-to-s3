package gdrive

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"gdrive-s3/internal/config"
	"gdrive-s3/internal/store"
)

// ObjectInfo represents an S3 object mapped to a Google Drive file.
type ObjectInfo struct {
	Key          string
	FileID       string
	Size         int64
	ETag         string // bare hex MD5 without quotes
	SHA256       string // bare hex SHA-256 from Google Drive
	ContentType  string
	LastModified time.Time
}

// BucketInfo represents an S3 bucket mapped to a Google Drive folder.
type BucketInfo struct {
	Name         string
	FolderID     string
	CreationDate time.Time
}

// PathResolver bridges hierarchical S3 bucket/key paths to Google Drive file IDs,
// backed by SQLite caching and per-folder creation locks to prevent duplicate folders.
type PathResolver struct {
	client *Client
	store  *store.Store
	cfg    *config.Config

	folderMu sync.Mutex
	locks    map[string]*sync.Mutex
}

func NewPathResolver(client *Client, st *store.Store, cfg *config.Config) *PathResolver {
	return &PathResolver{
		client: client,
		store:  st,
		cfg:    cfg,
		locks:  make(map[string]*sync.Mutex),
	}
}

func (r *PathResolver) lockPath(p string) func() {
	r.folderMu.Lock()
	mu, ok := r.locks[p]
	if !ok {
		mu = &sync.Mutex{}
		r.locks[p] = mu
	}
	r.folderMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

func (r *PathResolver) Client() *Client { return r.client }

// ListBuckets returns all available buckets.
func (r *PathResolver) ListBuckets(ctx context.Context) ([]BucketInfo, error) {
	if r.cfg.S3Bucket != "" {
		return []BucketInfo{{
			Name:         r.cfg.S3Bucket,
			FolderID:     r.cfg.GDriveRootFolderID,
			CreationDate: time.Now().UTC(),
		}}, nil
	}

	children, err := r.client.ListChildren(ctx, r.cfg.GDriveRootFolderID)
	if err != nil {
		return nil, err
	}
	var buckets []BucketInfo
	for _, f := range children {
		if f.IsFolder() {
			buckets = append(buckets, BucketInfo{
				Name:         f.Name,
				FolderID:     f.ID,
				CreationDate: f.ModifiedTime,
			})
			_ = r.cacheMeta(ctx, f.Name, r.cfg.GDriveRootFolderID, f)
		}
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].Name < buckets[j].Name })
	return buckets, nil
}

// ResolveBucket returns the Google Drive folder ID for a bucket.
func (r *PathResolver) ResolveBucket(ctx context.Context, bucket string, autoCreate bool) (string, error) {
	if r.cfg.S3Bucket != "" {
		if bucket != r.cfg.S3Bucket {
			return "", ErrNotFound
		}
		return r.cfg.GDriveRootFolderID, nil
	}

	if cached, err := r.store.GetPathCache(ctx, bucket, r.cfg.PathCacheTTL); err == nil && cached.IsFolder {
		return cached.FileID, nil
	}

	unlock := r.lockPath("bucket:" + bucket)
	defer unlock()

	// Double-check cache after acquiring lock.
	if cached, err := r.store.GetPathCache(ctx, bucket, r.cfg.PathCacheTTL); err == nil && cached.IsFolder {
		return cached.FileID, nil
	}

	meta, err := r.client.FindChild(ctx, r.cfg.GDriveRootFolderID, bucket)
	if err == nil {
		if !meta.IsFolder() {
			return "", fmt.Errorf("bucket path %q is a file, not a folder", bucket)
		}
		_ = r.cacheMeta(ctx, bucket, r.cfg.GDriveRootFolderID, meta)
		return meta.ID, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return "", err
	}
	if !autoCreate {
		return "", ErrNotFound
	}

	created, err := r.client.CreateFolder(ctx, r.cfg.GDriveRootFolderID, bucket)
	if err != nil {
		return "", err
	}
	_ = r.cacheMeta(ctx, bucket, r.cfg.GDriveRootFolderID, created)
	return created.ID, nil
}

// DeleteBucket removes a bucket folder (in multi-bucket mode).
func (r *PathResolver) DeleteBucket(ctx context.Context, bucket string) error {
	if r.cfg.S3Bucket != "" {
		return fmt.Errorf("cannot delete static bucket %q", bucket)
	}
	folderID, err := r.ResolveBucket(ctx, bucket, false)
	if err != nil {
		return err
	}
	if err := r.client.DeleteFile(ctx, folderID); err != nil {
		return err
	}
	_ = r.store.DeletePathCache(ctx, bucket)
	return nil
}

// ResolveObject looks up an object's metadata in Google Drive (with SQLite path caching).
func (r *PathResolver) ResolveObject(ctx context.Context, bucket, key string) (*ObjectInfo, error) {
	cleanKey := normalizeKey(key)
	if cleanKey == "" {
		return nil, ErrNotFound
	}
	fullPath := bucket + "/" + cleanKey

	if cached, err := r.store.GetPathCache(ctx, fullPath, r.cfg.PathCacheTTL); err == nil {
		if cached.IsFolder {
			return nil, ErrNotFound
		}
		return &ObjectInfo{
			Key:          cleanKey,
			FileID:       cached.FileID,
			Size:         cached.Size,
			ETag:         cached.MD5,
			SHA256:       cached.SHA256,
			ContentType:  cached.MimeType,
			LastModified: cached.ModifiedAt,
		}, nil
	}

	bucketFolderID, err := r.ResolveBucket(ctx, bucket, false)
	if err != nil {
		return nil, err
	}

	parts := strings.Split(cleanKey, "/")
	parentID := bucketFolderID
	curPath := bucket

	for i, seg := range parts {
		isLast := i == len(parts)-1
		curPath = curPath + "/" + seg

		if !isLast {
			if cached, err := r.store.GetPathCache(ctx, curPath, r.cfg.PathCacheTTL); err == nil && cached.IsFolder {
				parentID = cached.FileID
				continue
			}
		}

		meta, err := r.client.FindChild(ctx, parentID, seg)
		if err != nil {
			return nil, err
		}
		_ = r.cacheMeta(ctx, curPath, parentID, meta)

		if isLast {
			if meta.IsFolder() {
				return nil, ErrNotFound
			}
			return &ObjectInfo{
				Key:          cleanKey,
				FileID:       meta.ID,
				Size:         meta.Size,
				ETag:         meta.MD5Checksum,
				SHA256:       meta.SHA256Checksum,
				ContentType:  meta.MimeType,
				LastModified: meta.ModifiedTime,
			}, nil
		}
		if !meta.IsFolder() {
			return nil, ErrNotFound
		}
		parentID = meta.ID
	}
	return nil, ErrNotFound
}

// EnsureParentFolder creates all intermediate folders for `bucket/key` and returns the immediate parent folder ID and file name.
func (r *PathResolver) EnsureParentFolder(ctx context.Context, bucket, key string) (string, string, error) {
	cleanKey := normalizeKey(key)
	if cleanKey == "" {
		return "", "", errors.New("empty object key")
	}
	bucketFolderID, err := r.ResolveBucket(ctx, bucket, r.cfg.AutoCreateBucket)
	if err != nil {
		return "", "", err
	}

	parts := strings.Split(cleanKey, "/")
	fileName := parts[len(parts)-1]
	dirParts := parts[:len(parts)-1]

	parentID := bucketFolderID
	curPath := bucket

	for _, dir := range dirParts {
		nextPath := curPath + "/" + dir
		if cached, err := r.store.GetPathCache(ctx, nextPath, r.cfg.PathCacheTTL); err == nil && cached.IsFolder {
			parentID = cached.FileID
			curPath = nextPath
			continue
		}

		unlock := r.lockPath("dir:" + nextPath)
		// Re-check cache after lock to prevent duplicate folders under concurrent uploads.
		if cached, err := r.store.GetPathCache(ctx, nextPath, r.cfg.PathCacheTTL); err == nil && cached.IsFolder {
			unlock()
			parentID = cached.FileID
			curPath = nextPath
			continue
		}

		meta, err := r.client.FindChild(ctx, parentID, dir)
		if errors.Is(err, ErrNotFound) {
			meta, err = r.client.CreateFolder(ctx, parentID, dir)
		}
		if err != nil {
			unlock()
			return "", "", fmt.Errorf("ensure folder %q: %w", nextPath, err)
		}
		if !meta.IsFolder() {
			unlock()
			return "", "", fmt.Errorf("path segment %q exists as a file", nextPath)
		}
		_ = r.cacheMeta(ctx, nextPath, parentID, meta)
		unlock()

		parentID = meta.ID
		curPath = nextPath
	}

	return parentID, fileName, nil
}

// RecordUploadedFile updates the SQLite cache after a file has been created or overwritten.
func (r *PathResolver) RecordUploadedFile(ctx context.Context, bucket, key, parentID string, meta *FileMeta) {
	cleanKey := normalizeKey(key)
	if cleanKey == "" || meta == nil {
		return
	}
	_ = r.cacheMeta(ctx, bucket+"/"+cleanKey, parentID, meta)
}

// InvalidateObject removes an object from the local path cache.
func (r *PathResolver) InvalidateObject(ctx context.Context, bucket, key string) {
	cleanKey := normalizeKey(key)
	if cleanKey == "" {
		return
	}
	_ = r.store.DeletePathCache(ctx, bucket+"/"+cleanKey)
}

// ListObjects lists objects in `bucket` matching `prefix` and optional `delimiter` (typically "/").
// Optimizes traversal by jumping straight to the deepest folder component in `prefix`.
func (r *PathResolver) ListObjects(ctx context.Context, bucket, prefix, delimiter string) ([]ObjectInfo, []string, error) {
	bucketFolderID, err := r.ResolveBucket(ctx, bucket, false)
	if err != nil {
		return nil, nil, err
	}

	normPrefix := strings.TrimPrefix(prefix, "/")
	startFolderID := bucketFolderID
	baseRelPath := ""

	// Descend straight into the deepest directory portion of prefix to avoid scanning the entire 5TB Drive!
	if idx := strings.LastIndex(normPrefix, "/"); idx >= 0 {
		dirPrefix := normPrefix[:idx]
		segs := strings.Split(dirPrefix, "/")
		curPath := bucket
		for _, seg := range segs {
			if seg == "" {
				continue
			}
			curPath = curPath + "/" + seg
			if cached, err := r.store.GetPathCache(ctx, curPath, r.cfg.PathCacheTTL); err == nil && cached.IsFolder {
				startFolderID = cached.FileID
				continue
			}
			meta, err := r.client.FindChild(ctx, startFolderID, seg)
			if errors.Is(err, ErrNotFound) || (err == nil && !meta.IsFolder()) {
				return nil, nil, nil // No objects match this prefix
			}
			if err != nil {
				return nil, nil, err
			}
			_ = r.cacheMeta(ctx, curPath, startFolderID, meta)
			startFolderID = meta.ID
		}
		baseRelPath = dirPrefix
	}

	var objects []ObjectInfo
	commonPrefixSet := make(map[string]struct{})

	var walk func(folderID, relDir string) error
	walk = func(folderID, relDir string) error {
		children, err := r.client.ListChildren(ctx, folderID)
		if err != nil {
			return err
		}
		for _, f := range children {
			relPath := f.Name
			if relDir != "" {
				relPath = relDir + "/" + f.Name
			}
			_ = r.cacheMeta(ctx, bucket+"/"+relPath, folderID, f)

			if f.IsFolder() {
				dirKey := relPath + "/"
				if delimiter == "/" {
					if strings.HasPrefix(dirKey, normPrefix) {
						// Direct subfolder becomes a CommonPrefix without descending!
						rest := strings.TrimPrefix(dirKey, normPrefix)
						if slashIdx := strings.Index(rest, "/"); slashIdx >= 0 {
							cp := normPrefix + rest[:slashIdx+1]
							commonPrefixSet[cp] = struct{}{}
							continue
						}
					}
					// If normPrefix starts with dirKey, we already descended past it, or continue descending if needed.
					if strings.HasPrefix(normPrefix, dirKey) {
						if err := walk(f.ID, relPath); err != nil {
							return err
						}
					}
					continue
				}
				// No delimiter: recurse if this folder can contain matching keys.
				if strings.HasPrefix(dirKey, normPrefix) || strings.HasPrefix(normPrefix, dirKey) {
					if err := walk(f.ID, relPath); err != nil {
						return err
					}
				}
				continue
			}

			// Regular file
			if !strings.HasPrefix(relPath, normPrefix) {
				continue
			}
			if delimiter != "" {
				rest := strings.TrimPrefix(relPath, normPrefix)
				if idx := strings.Index(rest, delimiter); idx >= 0 {
					cp := normPrefix + rest[:idx+len(delimiter)]
					commonPrefixSet[cp] = struct{}{}
					continue
				}
			}
			objects = append(objects, ObjectInfo{
				Key:          relPath,
				FileID:       f.ID,
				Size:         f.Size,
				ETag:         f.MD5Checksum,
				SHA256:       f.SHA256Checksum,
				ContentType:  f.MimeType,
				LastModified: f.ModifiedTime,
			})
		}
		return nil
	}

	if err := walk(startFolderID, baseRelPath); err != nil {
		return nil, nil, err
	}

	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	commonPrefixes := make([]string, 0, len(commonPrefixSet))
	for cp := range commonPrefixSet {
		commonPrefixes = append(commonPrefixes, cp)
	}
	sort.Strings(commonPrefixes)
	return objects, commonPrefixes, nil
}

func (r *PathResolver) cacheMeta(ctx context.Context, fullPath, parentID string, meta *FileMeta) error {
	return r.store.PutPathCache(ctx, &store.CachedEntry{
		FullPath:   fullPath,
		FileID:     meta.ID,
		ParentID:   parentID,
		Name:       meta.Name,
		IsFolder:   meta.IsFolder(),
		Size:       meta.Size,
		MD5:        meta.MD5Checksum,
		SHA256:     meta.SHA256Checksum,
		MimeType:   meta.MimeType,
		ModifiedAt: meta.ModifiedTime,
	})
}

func normalizeKey(key string) string {
	key = strings.TrimPrefix(key, "/")
	key = strings.TrimSuffix(key, "/")
	return key
}

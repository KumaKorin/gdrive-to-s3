package s3api

import (
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"gdrive-s3/internal/config"
	"gdrive-s3/internal/gdrive"
	"gdrive-s3/internal/sigv4"
)

func (s *Server) handleHeadObject(w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	obj, err := s.resolver.ResolveObject(r.Context(), bucket, key)
	if err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		s.logger.Error("HeadObject failed", "bucket", bucket, "key", key, "err", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	ct := obj.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
	w.Header().Set("ETag", quoteETag(obj.ETag))
	w.Header().Set("Last-Modified", obj.LastModified.UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	applyChecksumHeaders(w, r, obj)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleGetObject(w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	obj, err := s.resolver.ResolveObject(r.Context(), bucket, key)
	if err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", r.URL.Path, reqID)
			return
		}
		s.logger.Error("GetObject resolve failed", "bucket", bucket, "key", key, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	rangeHdr := r.Header.Get("Range")
	resp, err := s.resolver.Client().Download(r.Context(), obj.FileID, rangeHdr)
	if err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			s.resolver.InvalidateObject(r.Context(), bucket, key)
			s.writeError(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", r.URL.Path, reqID)
			return
		}
		s.logger.Error("GetObject download failed", "bucket", bucket, "key", key, "err", err)
		s.writeError(w, http.StatusBadGateway, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", obj.Size))
		s.writeError(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable", r.URL.Path, reqID)
		return
	}

	q := r.URL.Query()
	ct := obj.ContentType
	if ct == "" {
		ct = resp.Header.Get("Content-Type")
	}
	if ct == "" {
		ct = "application/octet-stream"
	}
	if override := q.Get("response-content-type"); override != "" {
		ct = override
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("ETag", quoteETag(obj.ETag))
	w.Header().Set("Last-Modified", obj.LastModified.UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	applyChecksumHeaders(w, r, obj)

	// Apply S3 response-* query overrides (critical for Cloudreve v4 download filenames!).
	if v := q.Get("response-content-disposition"); v != "" {
		w.Header().Set("Content-Disposition", v)
	}
	if v := q.Get("response-cache-control"); v != "" {
		w.Header().Set("Cache-Control", v)
	}
	if v := q.Get("response-content-encoding"); v != "" {
		w.Header().Set("Content-Encoding", v)
	}
	if v := q.Get("response-content-language"); v != "" {
		w.Header().Set("Content-Language", v)
	}
	if v := q.Get("response-expires"); v != "" {
		w.Header().Set("Expires", v)
	}

	if cr := resp.Header.Get("Content-Range"); cr != "" {
		w.Header().Set("Content-Range", cr)
	}
	if resp.ContentLength >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(resp.ContentLength, 10))
	} else if resp.StatusCode == http.StatusOK {
		w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
	}

	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (s *Server) handlePutObject(w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	// Handle S3 directory placeholder objects (keys ending with "/") cleanly.
	if strings.HasSuffix(key, "/") {
		if _, _, err := s.resolver.EnsureParentFolder(r.Context(), bucket, key+"placeholder"); err != nil {
			s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
			return
		}
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
		w.WriteHeader(http.StatusOK)
		return
	}

	parentID, fileName, err := s.resolver.EnsureParentFolder(r.Context(), bucket, key)
	if err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchBucket", "bucket does not exist", r.URL.Path, reqID)
			return
		}
		s.logger.Error("PutObject EnsureParentFolder failed", "bucket", bucket, "key", key, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	var existingID string
	if existing, err := s.resolver.ResolveObject(r.Context(), bucket, key); err == nil {
		existingID = existing.FileID
	}

	ct := r.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/octet-stream"
	}

	decodedLen := sigv4.DecodedContentLength(r)
	bodyReader := sigv4.WrapBody(r)

	// Small or 0-byte objects: single multipart/related request (fast & zero temp disk).
	if decodedLen >= 0 && decodedLen <= 4*config.MiB {
		data, err := io.ReadAll(bodyReader)
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "IncompleteBody", err.Error(), r.URL.Path, reqID)
			return
		}
		meta, err := s.resolver.Client().UploadMultipartSmall(r.Context(), parentID, existingID, fileName, ct, data)
		if err != nil {
			s.logger.Error("PutObject small upload failed", "bucket", bucket, "key", key, "err", err)
			s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
			return
		}
		etag := meta.MD5Checksum
		if etag == "" {
			sum := md5.Sum(data)
			etag = hex.EncodeToString(sum[:])
			meta.MD5Checksum = etag
		}
		s.resolver.RecordUploadedFile(r.Context(), bucket, key, parentID, meta)
		w.Header().Set("ETag", quoteETag(etag))
		w.WriteHeader(http.StatusOK)
		return
	}

	// Larger or unknown-length single PUT: stream directly to Google Drive via Resumable Upload in bounded chunks.
	sessionURI, err := s.resolver.Client().StartResumableUpload(r.Context(), parentID, existingID, fileName, ct)
	if err != nil {
		s.logger.Error("PutObject StartResumableUpload failed", "bucket", bucket, "key", key, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	hasher := md5.New()
	tr := io.TeeReader(bodyReader, hasher)
	chunkSize := int(s.cfg.ChunkFlushSizeBytes)
	buf := make([]byte, chunkSize+1) // +1 peek byte so we know whether EOF has been reached
	var offset int64
	var carry int
	var finalMeta *gdrive.FileMeta

	for {
		n, readErr := io.ReadFull(tr, buf[carry:])
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			_ = s.resolver.Client().CancelResumableUpload(r.Context(), sessionURI)
			s.writeError(w, http.StatusBadRequest, "IncompleteBody", readErr.Error(), r.URL.Path, reqID)
			return
		}
		buffered := carry + n

		if buffered <= chunkSize {
			// EOF reached: finalize upload
			totalSize := offset + int64(buffered)
			if totalSize == 0 {
				_ = s.resolver.Client().CancelResumableUpload(r.Context(), sessionURI)
				finalMeta, err = s.resolver.Client().UploadMultipartSmall(r.Context(), parentID, existingID, fileName, ct, nil)
			} else {
				finalMeta, _, err = s.resolver.Client().UploadResumableChunk(r.Context(), sessionURI, offset, buf[:buffered], totalSize)
			}
			if err != nil {
				s.logger.Error("PutObject final chunk failed", "bucket", bucket, "key", key, "err", err)
				s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
				return
			}
			break
		}

		// More data exists after chunkSize: flush exact chunkSize (multiple of 256 KiB) and keep 1 peek byte.
		_, committed, err := s.resolver.Client().UploadResumableChunk(r.Context(), sessionURI, offset, buf[:chunkSize], -1)
		if err != nil {
			_ = s.resolver.Client().CancelResumableUpload(r.Context(), sessionURI)
			s.logger.Error("PutObject stream chunk failed", "bucket", bucket, "key", key, "err", err)
			s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
			return
		}
		offset = committed
		buf[0] = buf[chunkSize]
		carry = 1
	}

	etag := hex.EncodeToString(hasher.Sum(nil))
	if finalMeta != nil {
		if finalMeta.MD5Checksum != "" {
			etag = finalMeta.MD5Checksum
		} else {
			finalMeta.MD5Checksum = etag
		}
		s.resolver.RecordUploadedFile(r.Context(), bucket, key, parentID, finalMeta)
	}
	w.Header().Set("ETag", quoteETag(etag))
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleCopyObject(w http.ResponseWriter, r *http.Request, dstBucket, dstKey, reqID string) {
	srcRaw := r.Header.Get("X-Amz-Copy-Source")
	srcBucket, srcKey, err := parseCopySource(srcRaw)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "InvalidArgument", err.Error(), r.URL.Path, reqID)
		return
	}

	srcObj, err := s.resolver.ResolveObject(r.Context(), srcBucket, srcKey)
	if err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchKey", "source object not found", r.URL.Path, reqID)
			return
		}
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	// Self-copy is a no-op metadata refresh
	if srcBucket == dstBucket && strings.TrimPrefix(srcKey, "/") == strings.TrimPrefix(dstKey, "/") {
		s.writeXML(w, http.StatusOK, CopyObjectResult{
			Xmlns:        s3XMLNS,
			ETag:         quoteETag(srcObj.ETag),
			LastModified: srcObj.LastModified.UTC().Format(s3TimeFormat),
		})
		return
	}

	dstParentID, dstName, err := s.resolver.EnsureParentFolder(r.Context(), dstBucket, dstKey)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	// Avoid duplicate filename in GDrive by deleting existing destination first if present.
	if existing, err := s.resolver.ResolveObject(r.Context(), dstBucket, dstKey); err == nil {
		_ = s.resolver.Client().DeleteFile(r.Context(), existing.FileID)
		s.resolver.InvalidateObject(r.Context(), dstBucket, dstKey)
	}

	copied, err := s.resolver.Client().CopyFile(r.Context(), srcObj.FileID, dstParentID, dstName)
	if err != nil {
		s.logger.Error("CopyObject failed", "src", srcRaw, "dst", dstBucket+"/"+dstKey, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	s.resolver.RecordUploadedFile(r.Context(), dstBucket, dstKey, dstParentID, copied)
	s.writeXML(w, http.StatusOK, CopyObjectResult{
		Xmlns:        s3XMLNS,
		ETag:         quoteETag(copied.MD5Checksum),
		LastModified: copied.ModifiedTime.UTC().Format(s3TimeFormat),
	})
}

func (s *Server) handleDeleteObject(w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	obj, err := s.resolver.ResolveObject(r.Context(), bucket, key)
	if errors.Is(err, gdrive.ErrNotFound) {
		// S3 DeleteObject is idempotent even if the key does not exist.
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err != nil {
		s.logger.Error("DeleteObject resolve failed", "bucket", bucket, "key", key, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	if err := s.resolver.Client().DeleteFile(r.Context(), obj.FileID); err != nil {
		s.logger.Error("DeleteObject failed", "bucket", bucket, "key", key, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	s.resolver.InvalidateObject(r.Context(), bucket, key)
	w.WriteHeader(http.StatusNoContent)
}

func applyChecksumHeaders(w http.ResponseWriter, r *http.Request, obj *gdrive.ObjectInfo) {
	if obj.SHA256 == "" {
		return
	}
	w.Header().Set("x-amz-meta-gdrive-sha256", obj.SHA256)
	if strings.EqualFold(r.Header.Get("x-amz-checksum-mode"), "ENABLED") {
		if raw, err := hex.DecodeString(obj.SHA256); err == nil {
			w.Header().Set("x-amz-checksum-sha256", base64.StdEncoding.EncodeToString(raw))
		}
	}
}

func parseCopySource(raw string) (bucket, key string, err error) {
	// Strip optional ?versionId=...
	if qIdx := strings.IndexByte(raw, '?'); qIdx >= 0 {
		raw = raw[:qIdx]
	}
	decoded, err := url.PathUnescape(raw)
	if err != nil {
		decoded = raw
	}
	b, k := parseBucketAndKey(decoded)
	if b == "" || k == "" {
		return "", "", fmt.Errorf("invalid x-amz-copy-source %q", raw)
	}
	return b, k, nil
}

package s3api

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"gdrive-s3/internal/gdrive"
	"gdrive-s3/internal/sigv4"
	"gdrive-s3/internal/store"
	"gdrive-s3/internal/uploader"
)

func (s *Server) handleCreateMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	ct := r.Header.Get("Content-Type")
	uploadID, err := s.uploader.CreateMultipartUpload(r.Context(), bucket, key, ct)
	if err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchBucket", "bucket does not exist", r.URL.Path, reqID)
			return
		}
		s.logger.Error("CreateMultipartUpload failed", "bucket", bucket, "key", key, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	s.writeXML(w, http.StatusOK, InitiateMultipartUploadResult{
		Xmlns:    s3XMLNS,
		Bucket:   bucket,
		Key:      key,
		UploadID: uploadID,
	})
}

func (s *Server) handleUploadPart(w http.ResponseWriter, r *http.Request, bucket, key, uploadID, reqID string) {
	partNumStr := r.URL.Query().Get("partNumber")
	partNumber, err := strconv.Atoi(partNumStr)
	if err != nil || partNumber < 1 || partNumber > 10000 {
		s.writeError(w, http.StatusBadRequest, "InvalidArgument", "invalid partNumber", r.URL.Path, reqID)
		return
	}

	// Optional UploadPartCopy support (for multipart copy of large files)
	if srcRaw := r.Header.Get("X-Amz-Copy-Source"); srcRaw != "" {
		s.handleUploadPartCopy(w, r, uploadID, partNumber, srcRaw, reqID)
		return
	}

	decodedLen := sigv4.DecodedContentLength(r)
	bodyReader := sigv4.WrapBody(r)

	etag, err := s.uploader.UploadPart(r.Context(), uploadID, partNumber, bodyReader, decodedLen)
	if err != nil {
		switch {
		case errors.Is(err, uploader.ErrUploadNotFound):
			s.writeError(w, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist.", r.URL.Path, reqID)
		case errors.Is(err, store.ErrTempDiskFull):
			s.writeError(w, http.StatusServiceUnavailable, "SlowDown", "Temporary spool disk quota reached; please retry shortly.", r.URL.Path, reqID)
		case errors.Is(err, uploader.ErrInvalidPart):
			s.writeError(w, http.StatusBadRequest, "InvalidArgument", err.Error(), r.URL.Path, reqID)
		case errors.Is(err, uploader.ErrAlreadyFlushedDiff):
			s.writeError(w, http.StatusConflict, "InvalidPart", err.Error(), r.URL.Path, reqID)
		default:
			s.logger.Error("UploadPart failed", "upload_id", uploadID, "part", partNumber, "err", err)
			s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		}
		return
	}

	w.Header().Set("ETag", quoteETag(etag))
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleUploadPartCopy(w http.ResponseWriter, r *http.Request, uploadID string, partNumber int, srcRaw, reqID string) {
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
	rangeHdr := r.Header.Get("X-Amz-Copy-Source-Range")
	resp, err := s.resolver.Client().Download(r.Context(), srcObj.FileID, rangeHdr)
	if err != nil {
		s.writeError(w, http.StatusBadGateway, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	defer resp.Body.Close()

	etag, err := s.uploader.UploadPart(r.Context(), uploadID, partNumber, resp.Body, resp.ContentLength)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	s.writeXML(w, http.StatusOK, struct {
		XMLName      xml.Name `xml:"CopyPartResult"`
		Xmlns        string   `xml:"xmlns,attr"`
		ETag         string   `xml:"ETag"`
		LastModified string   `xml:"LastModified"`
	}{
		Xmlns:        s3XMLNS,
		ETag:         quoteETag(etag),
		LastModified: srcObj.LastModified.UTC().Format(s3TimeFormat),
	})
}

func (s *Server) handleCompleteMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, key, uploadID, reqID string) {
	body, err := io.ReadAll(io.LimitReader(sigv4.WrapBody(r), 8*1024*1024))
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "MalformedXML", err.Error(), r.URL.Path, reqID)
		return
	}
	var req CompleteMultipartUploadRequest
	if err := xml.Unmarshal(body, &req); err != nil {
		s.writeError(w, http.StatusBadRequest, "MalformedXML", "invalid CompleteMultipartUpload XML: "+err.Error(), r.URL.Path, reqID)
		return
	}

	parts := make([]uploader.CompletePartInput, 0, len(req.Parts))
	for _, p := range req.Parts {
		parts = append(parts, uploader.CompletePartInput{
			PartNumber: p.PartNumber,
			ETag:       p.ETag,
		})
	}

	etag, _, err := s.uploader.CompleteMultipartUpload(r.Context(), uploadID, parts)
	if err != nil {
		switch {
		case errors.Is(err, uploader.ErrUploadNotFound):
			s.writeError(w, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist.", r.URL.Path, reqID)
		case errors.Is(err, uploader.ErrInvalidPart), errors.Is(err, uploader.ErrPartETagMismatch):
			s.writeError(w, http.StatusBadRequest, "InvalidPart", err.Error(), r.URL.Path, reqID)
		default:
			s.logger.Error("CompleteMultipartUpload failed", "upload_id", uploadID, "key", key, "err", err)
			s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		}
		return
	}

	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	location := fmt.Sprintf("%s://%s/%s/%s", scheme, r.Host, bucket, key)

	s.writeXML(w, http.StatusOK, CompleteMultipartUploadResult{
		Xmlns:    s3XMLNS,
		Location: location,
		Bucket:   bucket,
		Key:      key,
		ETag:     quoteETag(etag),
	})
}

func (s *Server) handleAbortMultipartUpload(w http.ResponseWriter, r *http.Request, bucket, key, uploadID, reqID string) {
	if err := s.uploader.AbortMultipartUpload(r.Context(), uploadID); err != nil {
		if errors.Is(err, uploader.ErrUploadNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist.", r.URL.Path, reqID)
			return
		}
		s.logger.Error("AbortMultipartUpload failed", "upload_id", uploadID, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListParts(w http.ResponseWriter, r *http.Request, bucket, key, uploadID, reqID string) {
	u, parts, err := s.uploader.ListParts(r.Context(), uploadID)
	if err != nil {
		if errors.Is(err, uploader.ErrUploadNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchUpload", "The specified upload does not exist.", r.URL.Path, reqID)
			return
		}
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	q := r.URL.Query()
	marker, _ := strconv.Atoi(q.Get("part-number-marker"))
	maxParts := 1000
	if mp, err := strconv.Atoi(q.Get("max-parts")); err == nil && mp > 0 && mp <= 1000 {
		maxParts = mp
	}

	var out []PartXML
	for _, p := range parts {
		if p.PartNumber <= marker {
			continue
		}
		out = append(out, PartXML{
			PartNumber:   p.PartNumber,
			LastModified: p.UpdatedAt.UTC().Format(s3TimeFormat),
			ETag:         quoteETag(p.ETag),
			Size:         p.Size,
		})
	}

	isTruncated := false
	nextMarker := 0
	if len(out) > maxParts {
		isTruncated = true
		out = out[:maxParts]
		nextMarker = out[len(out)-1].PartNumber
	}

	s.writeXML(w, http.StatusOK, ListPartsResult{
		Xmlns:                s3XMLNS,
		Bucket:               u.Bucket,
		Key:                  u.ObjectKey,
		UploadID:             u.UploadID,
		StorageClass:         "STANDARD",
		PartNumberMarker:     marker,
		NextPartNumberMarker: nextMarker,
		MaxParts:             maxParts,
		IsTruncated:          isTruncated,
		Parts:                out,
	})
}

func (s *Server) handleListMultipartUploads(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	prefix := r.URL.Query().Get("prefix")
	uploads, err := s.uploader.ListUploads(r.Context(), bucket, prefix)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	res := ListMultipartUploadsResult{
		Xmlns:      s3XMLNS,
		Bucket:     bucket,
		Prefix:     prefix,
		MaxUploads: 1000,
	}
	for _, u := range uploads {
		res.Uploads = append(res.Uploads, UploadItemXML{
			Key:          u.ObjectKey,
			UploadID:     u.UploadID,
			StorageClass: "STANDARD",
			Initiated:    u.CreatedAt.UTC().Format(s3TimeFormat),
		})
	}
	s.writeXML(w, http.StatusOK, res)
}

package s3api

import (
	"encoding/base64"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"gdrive-s3/internal/gdrive"
	"gdrive-s3/internal/sigv4"
	"gdrive-s3/internal/store"
)

func (s *Server) handleListBuckets(w http.ResponseWriter, r *http.Request, reqID string) {
	buckets, err := s.resolver.ListBuckets(r.Context())
	if err != nil {
		s.logger.Error("ListBuckets failed", "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	res := ListAllMyBucketsResult{
		Xmlns: s3XMLNS,
		Owner: Owner{ID: "gdrive-s3", DisplayName: "gdrive-s3"},
	}
	for _, b := range buckets {
		res.Buckets.Bucket = append(res.Buckets.Bucket, BucketXML{
			Name:         b.Name,
			CreationDate: b.CreationDate.UTC().Format(s3TimeFormat),
		})
	}
	s.writeXML(w, http.StatusOK, res)
}

func (s *Server) handleHeadBucket(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	if _, err := s.resolver.ResolveBucket(r.Context(), bucket, false); err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("x-amz-bucket-region", s.cfg.S3Region)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleCreateBucket(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	if _, err := s.resolver.ResolveBucket(r.Context(), bucket, true); err != nil {
		s.logger.Error("CreateBucket failed", "bucket", bucket, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	w.Header().Set("Location", "/"+bucket)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleDeleteBucket(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	if err := s.resolver.DeleteBucket(r.Context(), bucket); err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchBucket", "bucket does not exist", r.URL.Path, reqID)
			return
		}
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleGetBucketLocation(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	region := s.cfg.S3Region
	if region == "us-east-1" {
		region = ""
	}
	s.writeXML(w, http.StatusOK, LocationConstraint{
		Xmlns:  s3XMLNS,
		Region: region,
	})
}

func (s *Server) handleGetBucketCORS(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	corsXML, err := s.store.GetBucketCORS(r.Context(), bucket)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchCORSConfiguration", "The CORS configuration does not exist", r.URL.Path, reqID)
			return
		}
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(corsXML))
}

func (s *Server) handlePutBucketCORS(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	body, err := io.ReadAll(io.LimitReader(sigv4.WrapBody(r), 1024*1024))
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "MalformedXML", err.Error(), r.URL.Path, reqID)
		return
	}
	var cfg CORSConfiguration
	if err := xml.Unmarshal(body, &cfg); err != nil {
		s.writeError(w, http.StatusBadRequest, "MalformedXML", "invalid CORS XML: "+err.Error(), r.URL.Path, reqID)
		return
	}
	if err := s.store.PutBucketCORS(r.Context(), bucket, string(body)); err != nil {
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleDeleteBucketCORS(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	_ = s.store.DeleteBucketCORS(r.Context(), bucket)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListObjects(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	q := r.URL.Query()
	isV2 := q.Get("list-type") == "2"
	prefix := q.Get("prefix")
	delimiter := q.Get("delimiter")
	maxKeys := 1000
	if mk := q.Get("max-keys"); mk != "" {
		if n, err := strconv.Atoi(mk); err == nil && n >= 0 && n <= 1000 {
			maxKeys = n
		}
	}

	objects, commonPrefixes, err := s.resolver.ListObjects(r.Context(), bucket, prefix, delimiter)
	if err != nil {
		if errors.Is(err, gdrive.ErrNotFound) {
			s.writeError(w, http.StatusNotFound, "NoSuchBucket", "bucket does not exist", r.URL.Path, reqID)
			return
		}
		s.logger.Error("ListObjects failed", "bucket", bucket, "prefix", prefix, "err", err)
		s.writeError(w, http.StatusInternalServerError, "InternalError", err.Error(), r.URL.Path, reqID)
		return
	}

	// Determine pagination cutoff key
	afterKey := ""
	if isV2 {
		if tok := q.Get("continuation-token"); tok != "" {
			if decoded, err := base64.StdEncoding.DecodeString(tok); err == nil {
				afterKey = string(decoded)
			}
		} else if sa := q.Get("start-after"); sa != "" {
			afterKey = sa
		}
	} else {
		afterKey = q.Get("marker")
	}

	var filteredObjs []ObjectXML
	for _, o := range objects {
		if afterKey != "" && o.Key <= afterKey {
			continue
		}
		filteredObjs = append(filteredObjs, ObjectXML{
			Key:          o.Key,
			LastModified: o.LastModified.UTC().Format(s3TimeFormat),
			ETag:         quoteETag(o.ETag),
			Size:         o.Size,
			StorageClass: "STANDARD",
		})
	}

	var filteredCP []CommonPrefix
	for _, cp := range commonPrefixes {
		if afterKey != "" && cp <= afterKey {
			continue
		}
		filteredCP = append(filteredCP, CommonPrefix{Prefix: cp})
	}

	isTruncated := false
	nextMarker := ""
	if maxKeys == 0 {
		filteredObjs = nil
		filteredCP = nil
	} else if len(filteredObjs)+len(filteredCP) > maxKeys {
		isTruncated = true
		if len(filteredObjs) >= maxKeys {
			filteredObjs = filteredObjs[:maxKeys]
			filteredCP = nil
			nextMarker = filteredObjs[len(filteredObjs)-1].Key
		} else {
			rem := maxKeys - len(filteredObjs)
			filteredCP = filteredCP[:rem]
			nextMarker = filteredCP[len(filteredCP)-1].Prefix
		}
	}

	if isV2 {
		res := ListBucketResultV2{
			Xmlns:             s3XMLNS,
			Name:              bucket,
			Prefix:            prefix,
			Delimiter:         delimiter,
			KeyCount:          len(filteredObjs) + len(filteredCP),
			MaxKeys:           maxKeys,
			IsTruncated:       isTruncated,
			ContinuationToken: q.Get("continuation-token"),
			StartAfter:        q.Get("start-after"),
			Contents:          filteredObjs,
			CommonPrefixes:    filteredCP,
		}
		if isTruncated && nextMarker != "" {
			res.NextContinuationToken = base64.StdEncoding.EncodeToString([]byte(nextMarker))
		}
		s.writeXML(w, http.StatusOK, res)
		return
	}

	res := ListBucketResultV1{
		Xmlns:          s3XMLNS,
		Name:           bucket,
		Prefix:         prefix,
		Marker:         q.Get("marker"),
		Delimiter:      delimiter,
		MaxKeys:        maxKeys,
		IsTruncated:    isTruncated,
		Contents:       filteredObjs,
		CommonPrefixes: filteredCP,
	}
	if isTruncated {
		res.NextMarker = nextMarker
	}
	s.writeXML(w, http.StatusOK, res)
}

func (s *Server) handleDeleteObjects(w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	body, err := io.ReadAll(io.LimitReader(sigv4.WrapBody(r), 4*1024*1024))
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "MalformedXML", err.Error(), r.URL.Path, reqID)
		return
	}
	var req DeleteObjectsRequest
	if err := xml.Unmarshal(body, &req); err != nil {
		s.writeError(w, http.StatusBadRequest, "MalformedXML", "invalid Delete XML: "+err.Error(), r.URL.Path, reqID)
		return
	}

	res := DeleteObjectsResult{Xmlns: s3XMLNS}
	for _, item := range req.Objects {
		key := strings.TrimPrefix(item.Key, "/")
		if key == "" {
			continue
		}
		obj, err := s.resolver.ResolveObject(r.Context(), bucket, key)
		if errors.Is(err, gdrive.ErrNotFound) {
			if !req.Quiet {
				res.Deleted = append(res.Deleted, DeletedObject{Key: item.Key})
			}
			continue
		}
		if err != nil {
			res.Errors = append(res.Errors, DeleteError{Key: item.Key, Code: "InternalError", Message: err.Error()})
			continue
		}
		if err := s.resolver.Client().DeleteFile(r.Context(), obj.FileID); err != nil {
			res.Errors = append(res.Errors, DeleteError{Key: item.Key, Code: "InternalError", Message: err.Error()})
			continue
		}
		s.resolver.InvalidateObject(r.Context(), bucket, key)
		if !req.Quiet {
			res.Deleted = append(res.Deleted, DeletedObject{Key: item.Key})
		}
	}
	s.writeXML(w, http.StatusOK, res)
}

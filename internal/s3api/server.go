package s3api

import (
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"gdrive-s3/internal/config"
	"gdrive-s3/internal/gdrive"
	"gdrive-s3/internal/sigv4"
	"gdrive-s3/internal/store"
	"gdrive-s3/internal/uploader"
)

const s3TimeFormat = "2006-01-02T15:04:05.000Z"

// Server implements the S3-compatible HTTP gateway backed by Google Drive.
type Server struct {
	cfg      *config.Config
	store    *store.Store
	resolver *gdrive.PathResolver
	uploader *uploader.Manager
	verifier *sigv4.Verifier
	logger   *slog.Logger
}

func NewServer(cfg *config.Config, st *store.Store, resolver *gdrive.PathResolver, up *uploader.Manager, logger *slog.Logger) *Server {
	return &Server{
		cfg:      cfg,
		store:    st,
		resolver: resolver,
		uploader: up,
		verifier: &sigv4.Verifier{
			AccessKey: cfg.S3AccessKey,
			SecretKey: cfg.S3SecretKey,
			Region:    cfg.S3Region,
		},
		logger: logger,
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reqID := uuid.NewString()
	w.Header().Set("x-amz-request-id", reqID)
	w.Header().Set("Server", "gdrive-s3")

	// Health check endpoint (unauthenticated)
	if r.Method == http.MethodGet && r.URL.Path == "/healthz" && r.Header.Get("Authorization") == "" && r.URL.Query().Get("X-Amz-Algorithm") == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}

	bucket, key := parseBucketAndKey(r.URL.Path)

	// Apply CORS headers for browser direct uploads (Cloudreve v4) and answer OPTIONS preflight without SigV4.
	s.applyCORSHeaders(w, r, bucket)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusOK)
		return
	}

	// Authenticate request via AWS SigV4 (Header or Presigned URL).
	if err := s.verifier.Verify(r); err != nil {
		s.logger.Debug("sigv4 auth failed", "method", r.Method, "path", r.URL.Path, "err", err)
		code := "SignatureDoesNotMatch"
		if errors.Is(err, sigv4.ErrMissingAuth) {
			code = "AccessDenied"
		} else if errors.Is(err, sigv4.ErrInvalidAccessKey) {
			code = "InvalidAccessKeyId"
		} else if errors.Is(err, sigv4.ErrRequestExpired) {
			code = "RequestTimeTooSkewed"
		}
		s.writeError(w, http.StatusForbidden, code, err.Error(), r.URL.Path, reqID)
		return
	}

	q := r.URL.Query()

	// Route: Service-level
	if bucket == "" {
		if r.Method == http.MethodGet {
			s.handleListBuckets(w, r, reqID)
			return
		}
		s.writeError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "method not allowed on service root", r.URL.Path, reqID)
		return
	}

	// Route: Bucket-level
	if key == "" {
		switch {
		case q.Has("cors"):
			switch r.Method {
			case http.MethodGet:
				s.handleGetBucketCORS(w, r, bucket, reqID)
			case http.MethodPut:
				s.handlePutBucketCORS(w, r, bucket, reqID)
			case http.MethodDelete:
				s.handleDeleteBucketCORS(w, r, bucket, reqID)
			default:
				s.writeError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "unsupported CORS method", r.URL.Path, reqID)
			}
			return
		case q.Has("location") && r.Method == http.MethodGet:
			s.handleGetBucketLocation(w, r, bucket, reqID)
			return
		case q.Has("uploads") && r.Method == http.MethodGet:
			s.handleListMultipartUploads(w, r, bucket, reqID)
			return
		case q.Has("delete") && r.Method == http.MethodPost:
			s.handleDeleteObjects(w, r, bucket, reqID)
			return
		}

		switch r.Method {
		case http.MethodHead:
			s.handleHeadBucket(w, r, bucket, reqID)
		case http.MethodPut:
			s.handleCreateBucket(w, r, bucket, reqID)
		case http.MethodDelete:
			s.handleDeleteBucket(w, r, bucket, reqID)
		case http.MethodGet:
			s.handleListObjects(w, r, bucket, reqID)
		default:
			s.writeError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "method not allowed on bucket", r.URL.Path, reqID)
		}
		return
	}

	// Route: Object-level (Multipart & Regular)
	switch {
	case q.Has("uploads") && r.Method == http.MethodPost:
		s.handleCreateMultipartUpload(w, r, bucket, key, reqID)
	case q.Has("uploadId"):
		uploadID := q.Get("uploadId")
		switch r.Method {
		case http.MethodPut:
			s.handleUploadPart(w, r, bucket, key, uploadID, reqID)
		case http.MethodPost:
			s.handleCompleteMultipartUpload(w, r, bucket, key, uploadID, reqID)
		case http.MethodDelete:
			s.handleAbortMultipartUpload(w, r, bucket, key, uploadID, reqID)
		case http.MethodGet:
			s.handleListParts(w, r, bucket, key, uploadID, reqID)
		default:
			s.writeError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "unsupported multipart method", r.URL.Path, reqID)
		}
	case r.Method == http.MethodHead:
		s.handleHeadObject(w, r, bucket, key, reqID)
	case r.Method == http.MethodGet:
		s.handleGetObject(w, r, bucket, key, reqID)
	case r.Method == http.MethodPut:
		if r.Header.Get("X-Amz-Copy-Source") != "" {
			s.handleCopyObject(w, r, bucket, key, reqID)
		} else {
			s.handlePutObject(w, r, bucket, key, reqID)
		}
	case r.Method == http.MethodDelete:
		s.handleDeleteObject(w, r, bucket, key, reqID)
	default:
		s.writeError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "method not allowed on object", r.URL.Path, reqID)
	}
}

func parseBucketAndKey(rawPath string) (bucket, key string) {
	trimmed := strings.TrimPrefix(rawPath, "/")
	if trimmed == "" {
		return "", ""
	}
	idx := strings.IndexByte(trimmed, '/')
	if idx < 0 {
		return trimmed, ""
	}
	return trimmed[:idx], trimmed[idx+1:]
}

func (s *Server) applyCORSHeaders(w http.ResponseWriter, r *http.Request, bucket string) {
	origin := r.Header.Get("Origin")
	if origin == "" && r.Method != http.MethodOptions {
		return
	}

	allowedOrigin := "*"
	allowedMethods := "GET, PUT, POST, DELETE, HEAD, OPTIONS"
	allowedHeaders := "*"
	exposeHeaders := "ETag, Content-Length, Content-Range, Accept-Ranges, Content-Type, x-amz-request-id"
	maxAge := "3600"

	// Check stored bucket CORS rules first (set by Cloudreve v4 "自动配置跨域").
	matched := false
	if bucket != "" {
		if corsXML, err := s.store.GetBucketCORS(r.Context(), bucket); err == nil && corsXML != "" {
			var cfg CORSConfiguration
			if xml.Unmarshal([]byte(corsXML), &cfg) == nil && len(cfg.CORSRules) > 0 {
				for _, rule := range cfg.CORSRules {
					if originAllowed(origin, rule.AllowedOrigins) {
						matched = true
						if origin != "" {
							allowedOrigin = origin
						}
						if len(rule.AllowedMethods) > 0 {
							methods := append([]string{}, rule.AllowedMethods...)
							allowedMethods = strings.Join(methods, ", ")
						}
						if len(rule.AllowedHeaders) > 0 {
							hasWildcard := false
							for _, h := range rule.AllowedHeaders {
								if strings.TrimSpace(h) == "*" {
									hasWildcard = true
									break
								}
							}
							if hasWildcard {
								allowedHeaders = "*"
							} else {
								ah := mergeExposeHeaders(rule.AllowedHeaders, []string{"Range", "If-Range"})
								allowedHeaders = strings.Join(ah, ", ")
							}
						}
						// Always ensure ETag is exposed so Cloudreve multipart completion succeeds.
						exp := mergeExposeHeaders(rule.ExposeHeaders, []string{"ETag", "Content-Length", "Content-Range", "Accept-Ranges"})
						exposeHeaders = strings.Join(exp, ", ")
						if rule.MaxAgeSeconds > 0 {
							maxAge = fmt.Sprintf("%d", rule.MaxAgeSeconds)
						}
						break
					}
				}
			}
		}
	}

	if !matched {
		if len(s.cfg.CORSOrigins) > 0 && !originAllowed(origin, s.cfg.CORSOrigins) {
			return
		}
		if origin != "" {
			allowedOrigin = origin
		}
	}

	if reqHeaders := r.Header.Get("Access-Control-Request-Headers"); reqHeaders != "" && allowedHeaders == "*" {
		allowedHeaders = reqHeaders
	}

	w.Header().Set("Access-Control-Allow-Origin", allowedOrigin)
	w.Header().Set("Access-Control-Allow-Methods", allowedMethods)
	w.Header().Set("Access-Control-Allow-Headers", allowedHeaders)
	w.Header().Set("Access-Control-Expose-Headers", exposeHeaders)
	w.Header().Set("Access-Control-Max-Age", maxAge)
	w.Header().Add("Vary", "Origin")
}

func originAllowed(origin string, allowed []string) bool {
	if origin == "" {
		return true
	}
	for _, a := range allowed {
		if a == "*" || strings.EqualFold(a, origin) {
			return true
		}
	}
	return false
}

func mergeExposeHeaders(base, required []string) []string {
	seen := make(map[string]struct{}, len(base)+len(required))
	var out []string
	for _, h := range append(base, required...) {
		lh := strings.ToLower(strings.TrimSpace(h))
		if lh == "" {
			continue
		}
		if _, ok := seen[lh]; !ok {
			seen[lh] = struct{}{}
			out = append(out, strings.TrimSpace(h))
		}
	}
	return out
}

func (s *Server) writeXML(w http.ResponseWriter, status int, v any) {
	data, err := xml.Marshal(v)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(data)
}

func (s *Server) writeError(w http.ResponseWriter, status int, code, msg, resource, reqID string) {
	s.writeXML(w, status, ErrorResponse{
		Code:      code,
		Message:   msg,
		Resource:  resource,
		RequestID: reqID,
	})
}

func quoteETag(etag string) string {
	etag = strings.Trim(etag, `"`)
	if etag == "" {
		return `""`
	}
	return `"` + etag + `"`
}

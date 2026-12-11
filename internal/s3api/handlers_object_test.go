package s3api

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gdrive-s3/internal/config"
	"gdrive-s3/internal/gdrive"
	"gdrive-s3/internal/store"
)

func TestContentLengthFromRange(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		ok   bool
	}{
		{"bytes 0-99/1000", 100, true},
		{"bytes 100-199/*", 100, true},
		{"BYTES 0-0/1", 1, true},
		{"bytes */1000", 0, false},
		{"bytes 200-100/1000", 0, false},
		{"", 0, false},
		{"items 0-10/100", 0, false},
	}
	for _, tc := range cases {
		got, ok := contentLengthFromRange(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Errorf("contentLengthFromRange(%q) = (%d, %v), want (%d, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestHandleGetObject_RangeHeadersAndChunked206(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789"), 100) // 1000 bytes
	chunkedUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("acknowledgeAbuse") != "true" {
			t.Errorf("expected acknowledgeAbuse=true, got query %q", r.URL.RawQuery)
		}
		rng := r.Header.Get("Range")
		switch rng {
		case "bytes=100-199":
			// Simulate chunked 206 (no Content-Length from upstream)
			w.Header().Set("Content-Type", "video/mp4")
			w.Header().Set("Content-Range", "bytes 100-199/1000")
			w.WriteHeader(http.StatusPartialContent)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			_, _ = w.Write(payload[100:200])
		case "bytes=0-":
			w.Header().Set("Content-Type", "video/mp4")
			w.Header().Set("Content-Range", "bytes 0-999/1000")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload)
		case "bytes=-100":
			w.Header().Set("Content-Type", "video/mp4")
			w.Header().Set("Content-Range", "bytes 900-999/1000")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[900:1000])
		default:
			w.Header().Set("Content-Type", "video/mp4")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}
	}))
	defer chunkedUpstream.Close()

	tmpDir := t.TempDir()
	st, err := store.Open(filepath.Join(tmpDir, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	cfg := &config.Config{
		S3AccessKey:        "ak",
		S3SecretKey:        "sk",
		S3Region:           "us-east-1",
		S3Bucket:           "anime",
		GDriveRootFolderID: "root",
		GDriveAPIBaseURL:   chunkedUpstream.URL,
		GDriveUploadBase:   chunkedUpstream.URL,
		PathCacheTTL:       time.Hour,
		CORSOrigins:        []string{"*"},
	}

	// Pre-populate path cache so ResolveObject succeeds without calling FindChild
	err = st.PutPathCache(context.Background(), &store.CachedEntry{
		FullPath:   "anime/ep01.mp4",
		FileID:     "file-123",
		ParentID:   "root",
		Name:       "ep01.mp4",
		IsFolder:   false,
		Size:       int64(len(payload)),
		MD5:        "0123456789abcdef0123456789abcdef",
		MimeType:   "video/mp4",
		ModifiedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("seed path cache: %v", err)
	}

	gdClient := gdrive.NewClient(cfg, nil, chunkedUpstream.Client())
	resolver := gdrive.NewPathResolver(gdClient, st, cfg)
	srv := NewServer(cfg, st, resolver, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	// 1. Chunked 206 Partial Content: must derive Content-Length=100 and set X-Accel-Buffering: no
	req := httptest.NewRequest(http.MethodGet, "/anime/ep01.mp4", nil)
	req.Header.Set("Range", "bytes=100-199")
	rec := httptest.NewRecorder()
	srv.handleGetObject(rec, req, "anime", "ep01.mp4", "req-1")

	res := rec.Result()
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206", res.StatusCode)
	}
	if got := res.Header.Get("X-Accel-Buffering"); got != "no" {
		t.Errorf("X-Accel-Buffering = %q, want %q", got, "no")
	}
	if got := res.Header.Get("Accept-Ranges"); got != "bytes" {
		t.Errorf("Accept-Ranges = %q, want %q", got, "bytes")
	}
	if got := res.Header.Get("Content-Range"); got != "bytes 100-199/1000" {
		t.Errorf("Content-Range = %q, want %q", got, "bytes 100-199/1000")
	}
	if got := res.Header.Get("Content-Length"); got != "100" {
		t.Errorf("Content-Length = %q, want %q", got, "100")
	}
	if !bytes.Equal(body, payload[100:200]) {
		t.Errorf("body mismatch: got %d bytes", len(body))
	}

	// 2. Open-ended Range: bytes=0-
	req2 := httptest.NewRequest(http.MethodGet, "/anime/ep01.mp4", nil)
	req2.Header.Set("Range", "bytes=0-")
	rec2 := httptest.NewRecorder()
	srv.handleGetObject(rec2, req2, "anime", "ep01.mp4", "req-2")
	if rec2.Code != http.StatusPartialContent {
		t.Fatalf("open-ended status = %d, want 206", rec2.Code)
	}
	if got := rec2.Header().Get("Content-Length"); got != "1000" {
		t.Errorf("open-ended Content-Length = %q, want 1000", got)
	}

	// 3. Suffix Range: bytes=-100
	req3 := httptest.NewRequest(http.MethodGet, "/anime/ep01.mp4", nil)
	req3.Header.Set("Range", "bytes=-100")
	rec3 := httptest.NewRecorder()
	srv.handleGetObject(rec3, req3, "anime", "ep01.mp4", "req-3")
	if rec3.Code != http.StatusPartialContent {
		t.Fatalf("suffix status = %d, want 206", rec3.Code)
	}
	if !bytes.Equal(rec3.Body.Bytes(), payload[900:1000]) {
		t.Errorf("suffix body mismatch")
	}

	// 4. CORS preflight ensures Range is allowed even when stored CORS rule only allows Content-Type
	corsXML := `<CORSConfiguration><CORSRule><AllowedOrigin>https://cloud.example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedHeader>Content-Type</AllowedHeader></CORSRule></CORSConfiguration>`
	if err := st.PutBucketCORS(context.Background(), "anime", corsXML); err != nil {
		t.Fatalf("PutBucketCORS: %v", err)
	}
	reqCORS := httptest.NewRequest(http.MethodOptions, "/anime/ep01.mp4", nil)
	reqCORS.Header.Set("Origin", "https://cloud.example.com")
	reqCORS.Header.Set("Access-Control-Request-Method", "GET")
	reqCORS.Header.Set("Access-Control-Request-Headers", "range")
	recCORS := httptest.NewRecorder()
	srv.ServeHTTP(recCORS, reqCORS)
	if recCORS.Code != http.StatusOK {
		t.Fatalf("CORS OPTIONS status = %d, want 200", recCORS.Code)
	}
	allowHdrs := strings.ToLower(recCORS.Header().Get("Access-Control-Allow-Headers"))
	if !strings.Contains(allowHdrs, "range") {
		t.Errorf("Access-Control-Allow-Headers = %q, expected to contain range", allowHdrs)
	}
}

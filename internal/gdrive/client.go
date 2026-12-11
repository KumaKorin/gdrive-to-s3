package gdrive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2"

	"gdrive-s3/internal/config"
)

const (
	FolderMimeType = "application/vnd.google-apps.folder"
	fileFields     = "id,name,mimeType,size,md5Checksum,sha1Checksum,sha256Checksum,modifiedTime,parents,trashed"
)

var (
	ErrNotFound       = errors.New("gdrive file not found")
	ErrSessionExpired = errors.New("gdrive resumable upload session expired")
)

// FileMeta holds essential Google Drive file/folder metadata.
type FileMeta struct {
	ID             string    `json:"id"`
	Name           string    `json:"name"`
	MimeType       string    `json:"mimeType"`
	Size           int64     `json:"size,string"`
	MD5Checksum    string    `json:"md5Checksum"`
	SHA1Checksum   string    `json:"sha1Checksum"`
	SHA256Checksum string    `json:"sha256Checksum"`
	ModifiedTime   time.Time `json:"modifiedTime"`
	Parents        []string  `json:"parents"`
	Trashed        bool      `json:"trashed"`
}

func (f *FileMeta) IsFolder() bool {
	return f.MimeType == FolderMimeType
}

// IsGoogleNativeDoc returns true for virtual Google Docs/Sheets/Slides files that have no fixed binary size.
func (f *FileMeta) IsGoogleNativeDoc() bool {
	return strings.HasPrefix(f.MimeType, "application/vnd.google-apps.") && f.MimeType != FolderMimeType
}

// Client is a lightweight Drive v3 REST API client with retry/backoff and Resumable Upload support.
type Client struct {
	httpClient *http.Client
	tokenSrc   oauth2.TokenSource
	apiBase    string
	uploadBase string
	useTrash   bool
}

func NewClient(cfg *config.Config, tokenSrc oauth2.TokenSource, httpClient *http.Client) *Client {
	if httpClient == nil {
		transport := &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DisableCompression:    true,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
		}
		httpClient = &http.Client{
			Transport: transport,
		}
	}
	return &Client{
		httpClient: httpClient,
		tokenSrc:   tokenSrc,
		apiBase:    cfg.GDriveAPIBaseURL,
		uploadBase: cfg.GDriveUploadBase,
		useTrash:   cfg.GDriveUseTrash,
	}
}

func (c *Client) doRequest(ctx context.Context, req *http.Request) (*http.Response, error) {
	if c.tokenSrc != nil {
		tok, err := c.tokenSrc.Token()
		if err != nil {
			return nil, fmt.Errorf("oauth token: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	}
	return c.httpClient.Do(req.WithContext(ctx))
}

// doWithRetry executes a repeatable HTTP request with exponential backoff on 429, 5xx, and GDrive rate-limit 403s.
func (c *Client) doWithRetry(ctx context.Context, makeReq func() (*http.Request, error)) (*http.Response, error) {
	const maxAttempts = 6
	backoff := 300 * time.Millisecond

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		req, err := makeReq()
		if err != nil {
			return nil, err
		}
		resp, err := c.doRequest(ctx, req)
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			sleepWithJitter(ctx, backoff)
			backoff *= 2
			continue
		}

		if shouldRetryStatus(resp.StatusCode) {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusForbidden && !isRateLimitBody(body) {
				return nil, fmt.Errorf("gdrive API 403: %s", strings.TrimSpace(string(body)))
			}
			lastErr = fmt.Errorf("gdrive API status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			sleepWithJitter(ctx, backoff)
			backoff *= 2
			continue
		}
		return resp, nil
	}
	return nil, fmt.Errorf("gdrive API request failed after retries: %w", lastErr)
}

func shouldRetryStatus(code int) bool {
	return code == http.StatusTooManyRequests ||
		code == http.StatusForbidden ||
		(code >= 500 && code <= 599)
}

func isRateLimitBody(body []byte) bool {
	s := string(body)
	return strings.Contains(s, "rateLimitExceeded") ||
		strings.Contains(s, "userRateLimitExceeded") ||
		strings.Contains(s, "backendError")
}

func sleepWithJitter(ctx context.Context, base time.Duration) {
	if base > 10*time.Second {
		base = 10 * time.Second
	}
	jitter := time.Duration(rand.Int63n(int64(base/2 + 1)))
	timer := time.NewTimer(base + jitter)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func escapeDriveQuery(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	return s
}

func (c *Client) FindChild(ctx context.Context, parentID, name string) (*FileMeta, error) {
	q := fmt.Sprintf("'%s' in parents and name = '%s' and trashed = false", escapeDriveQuery(parentID), escapeDriveQuery(name))
	params := url.Values{
		"q":                         {q},
		"fields":                    {"files(" + fileFields + ")"},
		"pageSize":                  {"10"},
		"supportsAllDrives":         {"true"},
		"includeItemsFromAllDrives": {"true"},
	}
	endpoint := c.apiBase + "/files?" + params.Encode()

	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		return http.NewRequest(http.MethodGet, endpoint, nil)
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("gdrive FindChild status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		Files []FileMeta `json:"files"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, err
	}
	for i := range parsed.Files {
		if !parsed.Files[i].IsGoogleNativeDoc() {
			return &parsed.Files[i], nil
		}
	}
	return nil, ErrNotFound
}

func (c *Client) ListChildren(ctx context.Context, parentID string) ([]*FileMeta, error) {
	q := fmt.Sprintf("'%s' in parents and trashed = false", escapeDriveQuery(parentID))
	var results []*FileMeta
	pageToken := ""

	for {
		params := url.Values{
			"q":                         {q},
			"fields":                    {"nextPageToken,files(" + fileFields + ")"},
			"pageSize":                  {"1000"},
			"supportsAllDrives":         {"true"},
			"includeItemsFromAllDrives": {"true"},
		}
		if pageToken != "" {
			params.Set("pageToken", pageToken)
		}
		endpoint := c.apiBase + "/files?" + params.Encode()

		resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
			return http.NewRequest(http.MethodGet, endpoint, nil)
		})
		if err != nil {
			return nil, err
		}

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			return nil, fmt.Errorf("gdrive ListChildren status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}

		var parsed struct {
			NextPageToken string     `json:"nextPageToken"`
			Files         []FileMeta `json:"files"`
		}
		err = json.NewDecoder(resp.Body).Decode(&parsed)
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}

		for i := range parsed.Files {
			f := parsed.Files[i]
			if !f.IsGoogleNativeDoc() {
				results = append(results, &f)
			}
		}
		if parsed.NextPageToken == "" {
			break
		}
		pageToken = parsed.NextPageToken
	}
	return results, nil
}

func (c *Client) CreateFolder(ctx context.Context, parentID, name string) (*FileMeta, error) {
	payload, _ := json.Marshal(map[string]any{
		"name":     name,
		"mimeType": FolderMimeType,
		"parents":  []string{parentID},
	})
	endpoint := c.apiBase + "/files?supportsAllDrives=true&fields=" + url.QueryEscape(fileFields)

	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json; charset=UTF-8")
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("gdrive CreateFolder status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var meta FileMeta
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

// Download opens a streaming download for fileID, optionally passing an HTTP Range header.
func (c *Client) Download(ctx context.Context, fileID, rangeHeader string) (*http.Response, error) {
	endpoint := fmt.Sprintf("%s/files/%s?alt=media&supportsAllDrives=true&acknowledgeAbuse=true", c.apiBase, url.PathEscape(fileID))
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequest(http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		if rangeHeader != "" {
			req.Header.Set("Range", rangeHeader)
		}
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		_ = resp.Body.Close()
		return nil, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("gdrive Download status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return resp, nil
}

// UploadMultipartSmall uploads a small (<= 8 MiB) or 0-byte file in a single multipart/related request.
func (c *Client) UploadMultipartSmall(ctx context.Context, parentID, existingFileID, name, contentType string, data []byte) (*FileMeta, error) {
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	var metaMap map[string]any
	var method, endpoint string
	if existingFileID != "" {
		metaMap = map[string]any{"mimeType": contentType}
		method = http.MethodPatch
		endpoint = fmt.Sprintf("%s/files/%s?uploadType=multipart&supportsAllDrives=true&fields=%s",
			c.uploadBase, url.PathEscape(existingFileID), url.QueryEscape(fileFields))
	} else {
		metaMap = map[string]any{
			"name":     name,
			"parents":  []string{parentID},
			"mimeType": contentType,
		}
		method = http.MethodPost
		endpoint = fmt.Sprintf("%s/files?uploadType=multipart&supportsAllDrives=true&fields=%s",
			c.uploadBase, url.QueryEscape(fileFields))
	}
	metaJSON, _ := json.Marshal(metaMap)

	var bodyBuf bytes.Buffer
	mw := multipart.NewWriter(&bodyBuf)

	metaHeader := make(textproto.MIMEHeader)
	metaHeader.Set("Content-Type", "application/json; charset=UTF-8")
	pw, err := mw.CreatePart(metaHeader)
	if err != nil {
		return nil, err
	}
	if _, err := pw.Write(metaJSON); err != nil {
		return nil, err
	}

	mediaHeader := make(textproto.MIMEHeader)
	mediaHeader.Set("Content-Type", contentType)
	mwPart, err := mw.CreatePart(mediaHeader)
	if err != nil {
		return nil, err
	}
	if len(data) > 0 {
		if _, err := mwPart.Write(data); err != nil {
			return nil, err
		}
	}
	if err := mw.Close(); err != nil {
		return nil, err
	}

	bodyBytes := bodyBuf.Bytes()
	multipartContentType := "multipart/related; boundary=" + mw.Boundary()

	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequest(method, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", multipartContentType)
		req.ContentLength = int64(len(bodyBytes))
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("gdrive UploadMultipartSmall status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}
	var meta FileMeta
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

// StartResumableUpload initiates a Google Drive Resumable Upload session and returns the session URI.
func (c *Client) StartResumableUpload(ctx context.Context, parentID, existingFileID, name, contentType string) (string, error) {
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	var metaMap map[string]any
	var method, endpoint string
	if existingFileID != "" {
		metaMap = map[string]any{"mimeType": contentType}
		method = http.MethodPatch
		endpoint = fmt.Sprintf("%s/files/%s?uploadType=resumable&supportsAllDrives=true&fields=%s",
			c.uploadBase, url.PathEscape(existingFileID), url.QueryEscape(fileFields))
	} else {
		metaMap = map[string]any{
			"name":     name,
			"parents":  []string{parentID},
			"mimeType": contentType,
		}
		method = http.MethodPost
		endpoint = fmt.Sprintf("%s/files?uploadType=resumable&supportsAllDrives=true&fields=%s",
			c.uploadBase, url.QueryEscape(fileFields))
	}
	metaJSON, _ := json.Marshal(metaMap)

	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequest(method, endpoint, bytes.NewReader(metaJSON))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json; charset=UTF-8")
		req.Header.Set("X-Upload-Content-Type", contentType)
		return req, nil
	})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("gdrive StartResumableUpload status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		return "", errors.New("gdrive StartResumableUpload returned empty Location header")
	}
	return loc, nil
}

// UploadResumableChunk uploads a contiguous byte slice to a Google Drive Resumable Upload URI.
// - If totalSize < 0 (intermediate chunk), len(chunk) MUST be a positive multiple of 256 KiB.
// - If totalSize >= 0 (finalizing chunk), finalizes the upload and returns FileMeta.
func (c *Client) UploadResumableChunk(ctx context.Context, sessionURI string, startOffset int64, chunk []byte, totalSize int64) (*FileMeta, int64, error) {
	if totalSize < 0 && (len(chunk) == 0 || len(chunk)%config.GDriveChunkGranularity != 0) {
		return nil, 0, fmt.Errorf("intermediate gdrive chunk size %d must be a multiple of %d", len(chunk), config.GDriveChunkGranularity)
	}

	const maxAttempts = 6
	backoff := 500 * time.Millisecond
	curOffset := startOffset
	data := chunk

	for attempt := 0; attempt < maxAttempts; attempt++ {
		var contentRange string
		if len(data) == 0 {
			if totalSize >= 0 {
				contentRange = fmt.Sprintf("bytes */%d", totalSize)
			} else {
				return nil, curOffset, nil
			}
		} else {
			end := curOffset + int64(len(data)) - 1
			if totalSize >= 0 {
				contentRange = fmt.Sprintf("bytes %d-%d/%d", curOffset, end, totalSize)
			} else {
				contentRange = fmt.Sprintf("bytes %d-%d/*", curOffset, end)
			}
		}

		req, err := http.NewRequest(http.MethodPut, sessionURI, bytes.NewReader(data))
		if err != nil {
			return nil, 0, err
		}
		req.ContentLength = int64(len(data))
		req.Header.Set("Content-Range", contentRange)

		resp, err := c.doRequest(ctx, req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, 0, ctx.Err()
			}
			sleepWithJitter(ctx, backoff)
			backoff *= 2
			// Re-sync committed offset from GDrive before retrying
			if synced, doneMeta, qErr := c.QueryResumableStatus(ctx, sessionURI); qErr == nil {
				if doneMeta != nil {
					return doneMeta, synced, nil
				}
				if synced >= startOffset && synced <= startOffset+int64(len(chunk)) {
					skip := synced - startOffset
					curOffset = synced
					data = chunk[skip:]
					if len(data) == 0 && totalSize < 0 {
						return nil, curOffset, nil
					}
				}
			}
			continue
		}

		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
		_ = resp.Body.Close()

		switch resp.StatusCode {
		case http.StatusOK, http.StatusCreated:
			var meta FileMeta
			if err := json.Unmarshal(respBody, &meta); err != nil {
				return nil, 0, fmt.Errorf("decode gdrive final upload response: %w", err)
			}
			return &meta, curOffset + int64(len(data)), nil

		case http.StatusPermanentRedirect: // 308 Resume Incomplete
			committed := parseGDriveRangeHeader(resp.Header.Get("Range"))
			if committed < 0 {
				committed = curOffset + int64(len(data))
			}
			return nil, committed, nil

		case http.StatusNotFound, http.StatusGone:
			return nil, 0, ErrSessionExpired

		default:
			if shouldRetryStatus(resp.StatusCode) {
				if resp.StatusCode == http.StatusForbidden && !isRateLimitBody(respBody) {
					return nil, 0, fmt.Errorf("gdrive upload chunk 403: %s", strings.TrimSpace(string(respBody)))
				}
				sleepWithJitter(ctx, backoff)
				backoff *= 2
				if synced, doneMeta, qErr := c.QueryResumableStatus(ctx, sessionURI); qErr == nil {
					if doneMeta != nil {
						return doneMeta, synced, nil
					}
					if synced >= startOffset && synced <= startOffset+int64(len(chunk)) {
						skip := synced - startOffset
						curOffset = synced
						data = chunk[skip:]
						if len(data) == 0 && totalSize < 0 {
							return nil, curOffset, nil
						}
					}
				}
				continue
			}
			return nil, 0, fmt.Errorf("gdrive upload chunk status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
		}
	}
	return nil, 0, fmt.Errorf("gdrive upload chunk failed after %d retries", maxAttempts)
}

// QueryResumableStatus asks Google Drive how many bytes have been committed so far for a sessionURI.
func (c *Client) QueryResumableStatus(ctx context.Context, sessionURI string) (int64, *FileMeta, error) {
	req, err := http.NewRequest(http.MethodPut, sessionURI, nil)
	if err != nil {
		return 0, nil, err
	}
	req.ContentLength = 0
	req.Header.Set("Content-Range", "bytes */*")

	resp, err := c.doRequest(ctx, req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusPermanentRedirect: // 308
		committed := parseGDriveRangeHeader(resp.Header.Get("Range"))
		if committed < 0 {
			return 0, nil, nil
		}
		return committed, nil, nil
	case http.StatusOK, http.StatusCreated:
		var meta FileMeta
		if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
			return 0, nil, err
		}
		return meta.Size, &meta, nil
	case http.StatusNotFound, http.StatusGone:
		return 0, nil, ErrSessionExpired
	default:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return 0, nil, fmt.Errorf("gdrive QueryResumableStatus status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
}

func (c *Client) CancelResumableUpload(ctx context.Context, sessionURI string) error {
	if sessionURI == "" {
		return nil
	}
	req, err := http.NewRequest(http.MethodDelete, sessionURI, nil)
	if err != nil {
		return err
	}
	resp, err := c.doRequest(ctx, req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

// CopyFile performs a 100% server-side copy on Google Drive.
func (c *Client) CopyFile(ctx context.Context, srcFileID, dstParentID, dstName string) (*FileMeta, error) {
	payload, _ := json.Marshal(map[string]any{
		"name":    dstName,
		"parents": []string{dstParentID},
	})
	endpoint := fmt.Sprintf("%s/files/%s/copy?supportsAllDrives=true&fields=%s",
		c.apiBase, url.PathEscape(srcFileID), url.QueryEscape(fileFields))

	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json; charset=UTF-8")
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("gdrive CopyFile status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var meta FileMeta
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

// DeleteFile permanently deletes (or trashes if configured) a Google Drive file.
func (c *Client) DeleteFile(ctx context.Context, fileID string) error {
	if c.useTrash {
		payload := []byte(`{"trashed":true}`)
		endpoint := fmt.Sprintf("%s/files/%s?supportsAllDrives=true", c.apiBase, url.PathEscape(fileID))
		resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
			req, err := http.NewRequest(http.MethodPatch, endpoint, bytes.NewReader(payload))
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/json; charset=UTF-8")
			return req, nil
		})
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent {
			return nil
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("gdrive trash status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	endpoint := fmt.Sprintf("%s/files/%s?supportsAllDrives=true", c.apiBase, url.PathEscape(fileID))
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		return http.NewRequest(http.MethodDelete, endpoint, nil)
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("gdrive delete status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
}

// parseGDriveRangeHeader parses "bytes=0-1048575" and returns committed byte count (1048576), or -1 if absent.
func parseGDriveRangeHeader(hdr string) int64 {
	if hdr == "" {
		return -1
	}
	hdr = strings.TrimPrefix(strings.TrimSpace(hdr), "bytes=")
	parts := strings.Split(hdr, "-")
	if len(parts) != 2 {
		return -1
	}
	end, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return -1
	}
	return end + 1
}

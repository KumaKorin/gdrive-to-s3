package sigv4

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// IsAWSChunked returns true if the request body uses AWS SigV4 streaming chunk encoding
// (e.g., AWS SDK Go v2 / Cloudreve v4 sending STREAMING-AWS4-HMAC-SHA256-PAYLOAD or STREAMING-UNSIGNED-PAYLOAD-TRAILER).
func IsAWSChunked(r *http.Request) bool {
	sha := r.Header.Get("X-Amz-Content-Sha256")
	if strings.HasPrefix(sha, "STREAMING-") {
		return true
	}
	ce := strings.ToLower(r.Header.Get("Content-Encoding"))
	return strings.Contains(ce, "aws-chunked")
}

// DecodedContentLength returns the real decoded payload length (or -1 if unknown).
func DecodedContentLength(r *http.Request) int64 {
	if IsAWSChunked(r) {
		if raw := r.Header.Get("X-Amz-Decoded-Content-Length"); raw != "" {
			if n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil {
				return n
			}
		}
		return -1
	}
	return r.ContentLength
}

// WrapBody wraps r.Body with an aws-chunked decoder if needed; otherwise returns r.Body as-is.
func WrapBody(r *http.Request) io.Reader {
	if !IsAWSChunked(r) {
		return r.Body
	}
	return NewAWSChunkedReader(r.Body)
}

// awsChunkedReader decodes AWS S3 `aws-chunked` transfer bodies:
//   <hex-size>[;chunk-signature=<hex>]\r\n
//   <data bytes>\r\n
//   ...
//   0[;chunk-signature=<hex>]\r\n
//   [optional trailing headers]\r\n
//   \r\n
type awsChunkedReader struct {
	br        *bufio.Reader
	remaining int64
	eof       bool
}

func NewAWSChunkedReader(r io.Reader) io.Reader {
	return &awsChunkedReader{
		br: bufio.NewReaderSize(r, 64*1024),
	}
}

func (c *awsChunkedReader) Read(p []byte) (int, error) {
	if c.eof {
		return 0, io.EOF
	}
	if c.remaining == 0 {
		line, err := c.br.ReadString('\n')
		if err != nil {
			if err == io.EOF && strings.TrimSpace(line) == "" {
				c.eof = true
				return 0, io.EOF
			}
			return 0, fmt.Errorf("read aws-chunked header: %w", err)
		}
		line = strings.TrimRight(line, "\r\n")
		if semi := strings.IndexByte(line, ';'); semi >= 0 {
			line = line[:semi]
		}
		chunkSize, err := strconv.ParseInt(strings.TrimSpace(line), 16, 64)
		if err != nil || chunkSize < 0 {
			return 0, fmt.Errorf("invalid aws-chunked size %q: %w", line, err)
		}
		if chunkSize == 0 {
			// Consume optional trailers until blank line or EOF
			for {
				tline, terr := c.br.ReadString('\n')
				if terr != nil || strings.TrimRight(tline, "\r\n") == "" {
					break
				}
			}
			c.eof = true
			return 0, io.EOF
		}
		c.remaining = chunkSize
	}

	toRead := int64(len(p))
	if toRead > c.remaining {
		toRead = c.remaining
	}
	n, err := c.br.Read(p[:toRead])
	c.remaining -= int64(n)
	if c.remaining == 0 && err == nil {
		// Consume trailing \r\n after chunk data
		if cr, rerr := c.br.ReadByte(); rerr == nil && cr == '\r' {
			_, _ = c.br.ReadByte() // '\n'
		}
	}
	return n, err
}

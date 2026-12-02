package sigv4

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	Algorithm        = "AWS4-HMAC-SHA256"
	UnsignedPayload  = "UNSIGNED-PAYLOAD"
	MaxClockSkew     = 15 * time.Minute
	TimeFormatISO8601 = "20060102T150405Z"
)

var (
	ErrMissingAuth        = errors.New("missing authentication")
	ErrInvalidAccessKey   = errors.New("invalid access key")
	ErrSignatureMismatch  = errors.New("signature does not match")
	ErrRequestExpired     = errors.New("request has expired")
	ErrMalformedAuth      = errors.New("malformed authorization header")
)

type Verifier struct {
	AccessKey string
	SecretKey string
	Region    string // Optional; if empty, any region in credential scope is accepted
}

// Verify checks either AWS SigV4 Presigned URL query parameters or the Authorization header.
func (v *Verifier) Verify(r *http.Request) error {
	q := r.URL.Query()
	if q.Get("X-Amz-Algorithm") != "" || q.Get("X-Amz-Signature") != "" {
		return v.verifyPresigned(r, q)
	}
	if auth := r.Header.Get("Authorization"); auth != "" {
		return v.verifyHeader(r, auth)
	}
	return ErrMissingAuth
}

func (v *Verifier) verifyHeader(r *http.Request, authHeader string) error {
	if !strings.HasPrefix(authHeader, Algorithm+" ") {
		return ErrMalformedAuth
	}
	rest := strings.TrimSpace(strings.TrimPrefix(authHeader, Algorithm))
	parts := strings.Split(rest, ",")

	var credential, signedHeadersRaw, signature string
	for _, p := range parts {
		kv := strings.SplitN(strings.TrimSpace(p), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "Credential":
			credential = kv[1]
		case "SignedHeaders":
			signedHeadersRaw = kv[1]
		case "Signature":
			signature = kv[1]
		}
	}
	if credential == "" || signedHeadersRaw == "" || signature == "" {
		return ErrMalformedAuth
	}

	credParts := strings.Split(credential, "/")
	if len(credParts) != 5 || credParts[3] != "s3" || credParts[4] != "aws4_request" {
		return ErrMalformedAuth
	}
	accessKey, dateStamp, region := credParts[0], credParts[1], credParts[2]
	if accessKey != v.AccessKey {
		return ErrInvalidAccessKey
	}

	amzDate := r.Header.Get("X-Amz-Date")
	if amzDate == "" {
		if dateHdr := r.Header.Get("Date"); dateHdr != "" {
			if t, err := http.ParseTime(dateHdr); err == nil {
				amzDate = t.UTC().Format(TimeFormatISO8601)
			}
		}
	}
	if amzDate == "" {
		return ErrMalformedAuth
	}
	reqTime, err := time.Parse(TimeFormatISO8601, amzDate)
	if err != nil {
		return ErrMalformedAuth
	}
	if diff := time.Since(reqTime); diff > MaxClockSkew || diff < -MaxClockSkew {
		return ErrRequestExpired
	}

	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		payloadHash = UnsignedPayload
	}

	signedHeaders := strings.Split(strings.ToLower(signedHeadersRaw), ";")
	canonicalReq := buildCanonicalRequest(r, r.URL.Query(), signedHeaders, payloadHash, false)
	expected := computeSignature(v.SecretKey, dateStamp, region, "s3", amzDate, canonicalReq)

	if !hmac.Equal([]byte(strings.ToLower(signature)), []byte(expected)) {
		return ErrSignatureMismatch
	}
	return nil
}

func (v *Verifier) verifyPresigned(r *http.Request, q url.Values) error {
	if q.Get("X-Amz-Algorithm") != Algorithm {
		return ErrMalformedAuth
	}
	credential := q.Get("X-Amz-Credential")
	amzDate := q.Get("X-Amz-Date")
	expiresStr := q.Get("X-Amz-Expires")
	signedHeadersRaw := q.Get("X-Amz-SignedHeaders")
	signature := q.Get("X-Amz-Signature")

	if credential == "" || amzDate == "" || expiresStr == "" || signedHeadersRaw == "" || signature == "" {
		return ErrMalformedAuth
	}

	credParts := strings.Split(credential, "/")
	if len(credParts) != 5 || credParts[3] != "s3" || credParts[4] != "aws4_request" {
		return ErrMalformedAuth
	}
	accessKey, dateStamp, region := credParts[0], credParts[1], credParts[2]
	if accessKey != v.AccessKey {
		return ErrInvalidAccessKey
	}

	reqTime, err := time.Parse(TimeFormatISO8601, amzDate)
	if err != nil {
		return ErrMalformedAuth
	}
	expiresSec, err := strconv.ParseInt(expiresStr, 10, 64)
	if err != nil || expiresSec < 0 || expiresSec > 7*24*3600 {
		return ErrMalformedAuth
	}
	now := time.Now().UTC()
	if now.After(reqTime.Add(time.Duration(expiresSec)*time.Second + MaxClockSkew)) {
		return ErrRequestExpired
	}
	if now.Add(MaxClockSkew).Before(reqTime) {
		return ErrRequestExpired
	}

	// Clone query without X-Amz-Signature
	filteredQuery := make(url.Values, len(q))
	for k, vals := range q {
		if k == "X-Amz-Signature" {
			continue
		}
		filteredQuery[k] = vals
	}

	payloadHash := q.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		payloadHash = UnsignedPayload
	}

	signedHeaders := strings.Split(strings.ToLower(signedHeadersRaw), ";")
	canonicalReq := buildCanonicalRequest(r, filteredQuery, signedHeaders, payloadHash, true)
	expected := computeSignature(v.SecretKey, dateStamp, region, "s3", amzDate, canonicalReq)

	if !hmac.Equal([]byte(strings.ToLower(signature)), []byte(expected)) {
		return ErrSignatureMismatch
	}
	return nil
}

func buildCanonicalRequest(r *http.Request, query url.Values, signedHeaders []string, payloadHash string, _ bool) string {
	canonicalURI := buildCanonicalURI(r.URL)
	canonicalQuery := buildCanonicalQuery(query)

	// Build canonical headers
	var headerLines strings.Builder
	for _, h := range signedHeaders {
		h = strings.TrimSpace(strings.ToLower(h))
		if h == "" {
			continue
		}
		var vals []string
		switch h {
		case "host":
			vals = []string{r.Host}
		case "content-length":
			vals = r.Header.Values(h)
			if len(vals) == 0 && r.ContentLength >= 0 {
				vals = []string{strconv.FormatInt(r.ContentLength, 10)}
			}
		default:
			vals = r.Header.Values(h)
		}
		normVals := make([]string, 0, len(vals))
		for _, val := range vals {
			normVals = append(normVals, collapseSpaces(strings.TrimSpace(val)))
		}
		headerLines.WriteString(h)
		headerLines.WriteByte(':')
		headerLines.WriteString(strings.Join(normVals, ","))
		headerLines.WriteByte('\n')
	}

	return strings.Join([]string{
		r.Method,
		canonicalURI,
		canonicalQuery,
		headerLines.String(),
		strings.Join(signedHeaders, ";"),
		payloadHash,
	}, "\n")
}

func buildCanonicalURI(u *url.URL) string {
	path := u.EscapedPath()
	if path == "" {
		return "/"
	}
	// Re-encode each segment using strict AWS S3 URI encoding (RFC 3986 unreserved characters only).
	// Unescape first if valid, otherwise encode raw path.
	rawPath := u.Path
	if rawPath == "" {
		rawPath = "/"
	}
	segments := strings.Split(rawPath, "/")
	for i, seg := range segments {
		segments[i] = awsURIEncode(seg, false)
	}
	res := strings.Join(segments, "/")
	if !strings.HasPrefix(res, "/") {
		res = "/" + res
	}
	return res
}

func buildCanonicalQuery(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	type pair struct{ k, v string }
	var pairs []pair
	for k, vals := range q {
		ek := awsURIEncode(k, true)
		if len(vals) == 0 {
			pairs = append(pairs, pair{ek, ""})
			continue
		}
		for _, v := range vals {
			pairs = append(pairs, pair{ek, awsURIEncode(v, true)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k == pairs[j].k {
			return pairs[i].v < pairs[j].v
		}
		return pairs[i].k < pairs[j].k
	})
	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func computeSignature(secretKey, dateStamp, region, service, amzDate, canonicalReq string) string {
	hash := sha256.Sum256([]byte(canonicalReq))
	scope := fmt.Sprintf("%s/%s/%s/aws4_request", dateStamp, region, service)
	stringToSign := strings.Join([]string{
		Algorithm,
		amzDate,
		scope,
		hex.EncodeToString(hash[:]),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	kSigning := hmacSHA256(kService, "aws4_request")
	return hex.EncodeToString(hmacSHA256(kSigning, stringToSign))
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func collapseSpaces(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	inSpace := false
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || s[i] == '\t' {
			if !inSpace {
				b.WriteByte(' ')
				inSpace = true
			}
			continue
		}
		inSpace = false
		b.WriteByte(s[i])
	}
	return b.String()
}

// awsURIEncode follows AWS SigV4 UriEncode rules (RFC 3986 unreserved: A-Z a-z 0-9 - _ . ~).
func awsURIEncode(s string, encodeSlash bool) string {
	const hexChars = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if (ch >= 'A' && ch <= 'Z') ||
			(ch >= 'a' && ch <= 'z') ||
			(ch >= '0' && ch <= '9') ||
			ch == '-' || ch == '_' || ch == '.' || ch == '~' ||
			(!encodeSlash && ch == '/') {
			b.WriteByte(ch)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexChars[ch>>4])
			b.WriteByte(hexChars[ch&0x0F])
		}
	}
	return b.String()
}

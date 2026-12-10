// Package hmacauth authenticates instruction requests over the exact HTTP request bytes.
package hmacauth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"time"
)

var (
	signaturePattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	timestampPattern = regexp.MustCompile(`^[0-9]+$`)
)

// Headers names the request headers that carry the key ID, timestamp and signature.
type Headers struct {
	KeyID, Timestamp, Signature string
}

// DefaultHeaders are the Jammy signing headers.
var DefaultHeaders = Headers{KeyID: "X-Jammy-Key-Id", Timestamp: "X-Jammy-Timestamp", Signature: "X-Jammy-Signature"}

// Replay contract: a replayed batch is signed with SignReplay under the key ID
// ReplayKeyID, in ReplayHeaders, and carries its original receive time in
// ReplayReceivedAtHeader.
var ReplayHeaders = Headers{
	KeyID: "X-Jammy-Replay-Key-Id", Timestamp: "X-Jammy-Replay-Timestamp", Signature: "X-Jammy-Replay-Signature",
}

const (
	ReplayReceivedAtHeader = "X-Jammy-Replay-Received-At-Ms"
	ReplayKeyID            = "replay"
)

// Auth holds the signing keys, the allowed clock skew in seconds and the header names.
type Auth struct {
	keys    map[string][]byte
	maxSkew int64
	headers Headers
	now     func() time.Time
}

// Signed carries validated headers until the body is available for verification.
// KeyID is the validated key ID header value.
type Signed struct {
	KeyID     string
	secret    []byte
	timestamp int64
	signature string
}

// New builds an Auth from in-memory keys.
func New(keys map[string][]byte, maxSkew int64) *Auth {
	return &Auth{keys: keys, maxSkew: maxSkew, headers: DefaultHeaders, now: time.Now}
}

// WithHeaders returns a copy of a that reads the signing values from headers.
func (a *Auth) WithHeaders(headers Headers) *Auth {
	copied := *a
	copied.headers = headers
	return &copied
}

// Load reads a JSON object that maps key IDs to nonempty secrets.
func Load(path string, maxSkew int64) (*Auth, error) {
	invalid := errors.New("invalid HMAC_KEYS_FILE")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, invalid
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil || len(raw) == 0 {
		return nil, invalid
	}
	keys := make(map[string][]byte, len(raw))
	for id, value := range raw {
		var secret string
		if id == "" || json.Unmarshal(value, &secret) != nil || secret == "" {
			return nil, invalid
		}
		keys[id] = []byte(secret)
	}
	return New(keys, maxSkew), nil
}

// Sign returns the lowercase hex HMAC-SHA256 over "ts\nmethod\npath\nsha256(body)".
func Sign(secret []byte, ts int64, method, path string, body []byte) string {
	return sign(secret, ts, method, path, body, "")
}

// SignReplay returns the lowercase hex HMAC-SHA256 over
// "ts\nmethod\npath\nsha256(body)\nreceived_at_ms". It binds the original
// receive time of a replayed batch to the signature.
func SignReplay(secret []byte, ts int64, method, path string, body []byte, receivedAtMs int64) string {
	return sign(secret, ts, method, path, body, "\n"+strconv.FormatInt(receivedAtMs, 10))
}

func sign(secret []byte, ts int64, method, path string, body []byte, suffix string) string {
	digest := sha256.Sum256(body)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(strconv.FormatInt(ts, 10) + "\n" + method + "\n" + path + "\n" + hex.EncodeToString(digest[:]) + suffix))
	return hex.EncodeToString(mac.Sum(nil))
}

// ValidateHeaders checks the HMAC headers without reading the body.
// On failure it returns a problem code: bad_signature, unknown_key or stale_timestamp.
func (a *Auth) ValidateHeaders(h http.Header) (Signed, string) {
	return a.validate(h.Get(a.headers.KeyID), h.Get(a.headers.Timestamp), h.Get(a.headers.Signature), a.maxSkew)
}

// ValidateQueued checks signing values carried outside an HTTP request, such as queue
// message attributes. The timestamp may be up to maxAge seconds plus the allowed skew
// in the past and up to the allowed skew in the future. It returns the same problem
// codes as ValidateHeaders.
func (a *Auth) ValidateQueued(keyID, timestamp, signature string, maxAge int64) (Signed, string) {
	return a.validate(keyID, timestamp, signature, maxAge+a.maxSkew)
}

// Headers returns the names that carry the key ID, timestamp and signature.
func (a *Auth) Headers() Headers { return a.headers }

func (a *Auth) validate(keyID, timestamp, signature string, maxPast int64) (Signed, string) {
	if keyID == "" || !timestampPattern.MatchString(timestamp) || !signaturePattern.MatchString(signature) {
		return Signed{}, "bad_signature"
	}
	secret, ok := a.keys[keyID]
	if !ok {
		return Signed{}, "unknown_key"
	}
	ts, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return Signed{}, "bad_signature"
	}
	age := a.now().Unix() - ts
	if age > maxPast || -age > a.maxSkew {
		return Signed{}, "stale_timestamp"
	}
	return Signed{KeyID: keyID, secret: secret, timestamp: ts, signature: signature}, ""
}

// Verify compares the signature against the method, raw path and body in constant time.
func (s Signed) Verify(method, rawPath string, body []byte) bool {
	expected := Sign(s.secret, s.timestamp, method, rawPath, body)
	return hmac.Equal([]byte(s.signature), []byte(expected))
}

// VerifyReplay is Verify for a SignReplay signature.
func (s Signed) VerifyReplay(method, rawPath string, body []byte, receivedAtMs int64) bool {
	expected := SignReplay(s.secret, s.timestamp, method, rawPath, body, receivedAtMs)
	return hmac.Equal([]byte(s.signature), []byte(expected))
}

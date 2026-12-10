package hmacauth

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestSignMatchesCases(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "contracts", "testdata", "hmac_cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Secret, Method, Path, Body string
		Timestamp                  int64
		ExpectedSignature          string `json:"expected_signature"`
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no cases")
	}
	for i, c := range cases {
		if got := Sign([]byte(c.Secret), c.Timestamp, c.Method, c.Path, []byte(c.Body)); got != c.ExpectedSignature {
			t.Errorf("case %d: got %s, want %s", i, got, c.ExpectedSignature)
		}
	}
}

func TestValidateHeaders(t *testing.T) {
	now := time.Unix(1_795_392_000, 0)
	auth := New(map[string][]byte{"k": []byte("secret")}, 300)
	auth.now = func() time.Time { return now }
	ts := strconv.FormatInt(now.Unix(), 10)
	valid := Sign([]byte("secret"), now.Unix(), "POST", "/v1/instructions", []byte("{}"))
	cases := []struct {
		name, key, timestamp, signature, want string
	}{
		{"valid", "k", ts, valid, ""},
		{"missing key", "", ts, valid, "bad_signature"},
		{"unknown key", "other", ts, valid, "unknown_key"},
		{"missing timestamp", "k", "", valid, "bad_signature"},
		{"non-numeric timestamp", "k", "abc", valid, "bad_signature"},
		{"negative timestamp", "k", "-1", valid, "bad_signature"},
		{"overflow timestamp", "k", "99999999999999999999", valid, "bad_signature"},
		{"past skew", "k", strconv.FormatInt(now.Unix()-301, 10), valid, "stale_timestamp"},
		{"future skew", "k", strconv.FormatInt(now.Unix()+301, 10), valid, "stale_timestamp"},
		{"edge skew", "k", strconv.FormatInt(now.Unix()-300, 10), valid, ""},
		{"max int timestamp", "k", "9223372036854775807", valid, "stale_timestamp"},
		{"uppercase signature", "k", ts, "A" + valid[1:], "bad_signature"},
		{"short signature", "k", ts, valid[1:], "bad_signature"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := http.Header{}
			for name, value := range map[string]string{"X-Jammy-Key-Id": c.key, "X-Jammy-Timestamp": c.timestamp, "X-Jammy-Signature": c.signature} {
				if value != "" {
					h.Set(name, value)
				}
			}
			signed, code := auth.ValidateHeaders(h)
			if code != c.want {
				t.Fatalf("code = %q, want %q", code, c.want)
			}
			if c.name == "valid" {
				if !signed.Verify("POST", "/v1/instructions", []byte("{}")) {
					t.Fatal("valid signature rejected")
				}
				if signed.Verify("POST", "/v1/instructions", []byte("{} ")) || signed.Verify("GET", "/v1/instructions", []byte("{}")) {
					t.Fatal("signature accepted for different request")
				}
			}
		})
	}
}

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	write := func(content string) string {
		path := filepath.Join(dir, strconv.Itoa(len(content))+".json")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	if auth, err := Load(write(`{"a":"secret-a","b":"secret-b"}`), 300); err != nil || string(auth.keys["b"]) != "secret-b" {
		t.Fatalf("valid file: %v", err)
	}
	for _, content := range []string{`{}`, `[]`, `{"a":""}`, `{"":"x"}`, `{"a":1}`, `not json`, `"x"`} {
		if _, err := Load(write(content), 300); err == nil || err.Error() != "invalid HMAC_KEYS_FILE" {
			t.Errorf("%s: err = %v", content, err)
		}
	}
	if _, err := Load(filepath.Join(dir, "missing"), 300); err == nil || err.Error() != "invalid HMAC_KEYS_FILE" {
		t.Errorf("missing file: err = %v", err)
	}
}

func TestValidateQueued(t *testing.T) {
	now := time.Unix(1_795_392_000, 0)
	auth := New(map[string][]byte{"k": []byte("secret")}, 300)
	auth.now = func() time.Time { return now }
	valid := Sign([]byte("secret"), now.Unix(), "POST", "/v1/instructions", []byte("{}"))
	at := func(offset int64) string { return strconv.FormatInt(now.Unix()+offset, 10) }
	cases := []struct {
		name, key, timestamp, want string
	}{
		{"queued ten minutes", "k", at(-600), ""},
		{"edge max age", "k", at(-1200), ""},
		{"past max age", "k", at(-1201), "stale_timestamp"},
		{"edge future skew", "k", at(300), ""},
		{"future skew", "k", at(301), "stale_timestamp"},
		{"max int timestamp", "k", "9223372036854775807", "stale_timestamp"},
		{"unknown key", "other", at(0), "unknown_key"},
		{"missing key", "", at(0), "bad_signature"},
		{"missing timestamp", "k", "", "bad_signature"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, code := auth.ValidateQueued(c.key, c.timestamp, valid, 900); code != c.want {
				t.Fatalf("code = %q, want %q", code, c.want)
			}
		})
	}
	if _, code := auth.ValidateQueued("k", at(0), "", 900); code != "bad_signature" {
		t.Fatalf("missing signature: %q", code)
	}
	signed, code := auth.ValidateQueued("k", at(0), valid, 900)
	if code != "" || !signed.Verify("POST", "/v1/instructions", []byte("{}")) || signed.Verify("POST", "/v1/instructions", []byte("{} ")) {
		t.Fatalf("verify: code %q", code)
	}
	if auth.WithHeaders(Headers{KeyID: "a", Timestamp: "b", Signature: "c"}).Headers().Timestamp != "b" {
		t.Fatal("headers not returned")
	}
}

func TestVerifyReplayBindsReceivedAt(t *testing.T) {
	now := time.Unix(1_795_392_000, 0)
	auth := New(map[string][]byte{"replay": []byte("secret")}, 300)
	auth.now = func() time.Time { return now }
	body := []byte("batch")
	sig := SignReplay([]byte("secret"), now.Unix(), "POST", "/v1/batches", body, 1_795_391_000_000)
	if sig == Sign([]byte("secret"), now.Unix(), "POST", "/v1/batches", body) {
		t.Fatal("replay signature equals the plain signature")
	}
	h := http.Header{}
	h.Set("X-Jammy-Key-Id", "replay")
	h.Set("X-Jammy-Timestamp", strconv.FormatInt(now.Unix(), 10))
	h.Set("X-Jammy-Signature", sig)
	signed, code := auth.ValidateHeaders(h)
	if code != "" {
		t.Fatalf("validate: %s", code)
	}
	if !signed.VerifyReplay("POST", "/v1/batches", body, 1_795_391_000_000) {
		t.Fatal("valid replay signature rejected")
	}
	if signed.VerifyReplay("POST", "/v1/batches", body, 1_795_391_000_001) {
		t.Fatal("changed received_at_ms accepted")
	}
	if signed.Verify("POST", "/v1/batches", body) {
		t.Fatal("replay signature accepted as a plain signature")
	}
}

package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
)

const draft = `{ "instruction_id": "draft/one", "target_reduction_kw": "12.500", "valid_from": "2026-11-30T04:00:00Z", "valid_until": "2026-11-30T04:10:00Z" }` + "\n"
const receipt = `{ "status": "fixture", "instruction_id": "draft/one" }` + "\n"

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func post(transport transportFunc, body, contentType, origin string, auth bool) *httptest.ResponseRecorder {
	h := newApp(nil, testSettings(), &http.Client{Transport: transport})
	r := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", strings.NewReader(body))
	r.Header.Set("Content-Type", contentType)
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	if auth {
		r.SetBasicAuth("operator", "password")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func upstreamReply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)),
		Header: http.Header{"X-Jammy-Internal": {"private"}, "Access-Control-Allow-Origin": {"*"}}}
}

func TestHMACVectors(t *testing.T) {
	data, err := os.ReadFile("../../contracts/testdata/hmac_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Secret, Method, Path, Body string
		Timestamp                  int64
		Expected                   string `json:"expected_signature"`
	}
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors {
		if got := hmacauth.Sign([]byte(v.Secret), v.Timestamp, v.Method, v.Path, []byte(v.Body)); got != v.Expected {
			t.Errorf("signature for %s %s: got %s, want %s", v.Method, v.Path, got, v.Expected)
		}
	}
}

func TestSignedProxyMatchesPythonGolden(t *testing.T) {
	// operator_dashboard.submit.sign on the baseline Python image, using draft verbatim.
	const timestamp = 1796011200
	const golden = "bad9666e90edb0428f60bd6171219e428c00d48f8282d76d6c9d9efa73f7e52e"
	cfg := testSettings()
	transport := transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Jammy-Timestamp") != strconv.Itoa(timestamp) ||
			r.Header.Get("X-Jammy-Signature") != golden {
			t.Fatalf("signed request differs from Python golden: %v", r.Header)
		}
		return upstreamReply(202, receipt), nil
	})
	p := submitProxy{cfg.upstream, cfg.secret, &http.Client{Transport: transport}, func() time.Time {
		return time.Unix(timestamp, 0)
	}}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", strings.NewReader(draft))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "http://dashboard")
	p.serveHTTP(w, r)
	assertStatus(t, w, 202)
}

func TestSignedProxyForwardsUntouchedBodyAndStatus(t *testing.T) {
	for _, status := range []int{202, 200, 409, 422} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			w := post(func(r *http.Request) (*http.Response, error) {
				data, err := io.ReadAll(r.Body)
				ts, tsErr := strconv.ParseInt(r.Header.Get("X-Jammy-Timestamp"), 10, 64)
				if err != nil || tsErr != nil || string(data) != draft || r.Method != "POST" ||
					r.URL.RequestURI() != "/v1/instructions" || r.Header.Get("X-Jammy-Key-Id") != "dashboard" ||
					time.Since(time.Unix(ts, 0)).Abs() >= 5*time.Second ||
					r.Header.Get("X-Jammy-Signature") != hmacauth.Sign(testSettings().secret, ts, "POST", "/v1/instructions", data) ||
					r.Header.Get("Authorization") != "" || r.Header.Get("Content-Type") != "application/json" {
					t.Fatalf("unexpected upstream request: %s %s %v %q", r.Method, r.URL, r.Header, data)
				}
				return upstreamReply(status, receipt), nil
			}, draft, "application/json; charset=utf-8", "http://dashboard", true)
			assertStatus(t, w, status)
			wantType := "application/json"
			if status >= 400 {
				wantType = "application/problem+json"
			}
			if w.Body.String() != receipt || w.Header().Get("X-Jammy-Internal") != "" ||
				w.Header().Get("Access-Control-Allow-Origin") != "" || w.Header().Get("Cache-Control") != "no-store" ||
				w.Header().Get("Content-Type") != wantType {
				t.Fatalf("unexpected forwarding %v %q", w.Header(), w.Body)
			}
		})
	}
}

func TestInvalidRequestsDoNotCallUpstream(t *testing.T) {
	tests := []struct {
		name, body, contentType, origin string
		auth                            bool
		status                          int
	}{
		{"empty", "{}", "application/json", "http://dashboard", true, 422},
		{"nul ID", strings.Replace(draft, "draft/one", `bad\u0000id`, 1), "application/json", "http://dashboard", true, 422},
		{"media type", draft, "text/plain", "http://dashboard", true, 415},
		{"origin host", draft, "application/json", "http://other", true, 403},
		{"origin null", draft, "application/json", "null", true, 403},
		{"origin port", draft, "application/json", "http://dashboard:444", true, 403},
		{"origin missing", draft, "application/json", "", true, 403},
		{"unauthenticated", draft, "application/json", "http://dashboard", false, 401},
		{"over limit", draft + strings.Repeat(" ", 65537-len(draft)), "application/json", "http://dashboard", true, 413},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := post(func(*http.Request) (*http.Response, error) {
				t.Fatal("invalid request reached instruction-api")
				return nil, nil
			}, tc.body, tc.contentType, tc.origin, tc.auth)
			assertStatus(t, w, tc.status)
		})
	}
}

func TestMaximumSizeBodyIsAccepted(t *testing.T) {
	body := draft + strings.Repeat(" ", 65536-len(draft))
	w := post(func(r *http.Request) (*http.Response, error) {
		data, err := io.ReadAll(r.Body)
		if err != nil || string(data) != body {
			t.Fatalf("upstream body differs: %v", err)
		}
		return upstreamReply(202, receipt), nil
	}, body, "application/json", "http://dashboard", true)
	assertStatus(t, w, 202)
}

func TestUpstreamFailuresAreGenericProblems(t *testing.T) {
	secret := string(testSettings().secret)
	for name, transport := range map[string]transportFunc{
		"connect error": func(*http.Request) (*http.Response, error) { return nil, errors.New(secret) },
		"read timeout":  func(*http.Request) (*http.Response, error) { return nil, timeoutError{secret} },
		"non-JSON":      func(*http.Request) (*http.Response, error) { return upstreamReply(200, "<html>unexpected</html>"), nil },
	} {
		t.Run(name, func(t *testing.T) {
			w := post(transport, draft, "application/json", "http://dashboard", true)
			body := decodeResponse[map[string]any](t, w, 502)
			if w.Header().Get("Content-Type") != "application/problem+json" || strings.Contains(w.Body.String(), secret) ||
				body["status"] != float64(502) || body["type"] != "https://jammy.dev/problems/upstream_unavailable" {
				t.Fatalf("expected generic problem, got %v %s", w.Header(), w.Body)
			}
		})
	}
}

type timeoutError struct{ message string }

func (e timeoutError) Error() string { return e.message }
func (e timeoutError) Timeout() bool { return true }

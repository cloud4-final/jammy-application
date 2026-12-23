package main

import (
	"bytes"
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

var submitNow = time.Date(2026, 11, 30, 4, 0, 0, 0, time.UTC)
var freshDraft = strings.Replace(draft, `"valid_until"`, `"basis_as_of": "2026-11-30T04:00:00Z", "valid_until"`, 1)

const receipt = `{ "status": "fixture", "instruction_id": "draft/one" }` + "\n"

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func post(transport transportFunc, body, contentType, origin string, auth bool) *httptest.ResponseRecorder {
	h := newApp(nil, testSettings(), &http.Client{Transport: transport}).(*app)
	h.post.now = func() time.Time { return submitNow }
	h.post.basis = func(*http.Request, []string) (time.Time, error) { return submitNow, nil }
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
	p := submitProxy{upstream: cfg.upstream, secret: cfg.secret, client: &http.Client{Transport: transport}, now: func() time.Time {
		return time.Unix(timestamp, 0)
	}}
	r := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", strings.NewReader(draft))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "http://dashboard")
	status, _, err := p.forward(r.Context(), []byte(draft))
	if err != nil || status != 202 {
		t.Fatalf("forward returned %d, %v", status, err)
	}
}

func TestSignedProxyForwardsUntouchedBodyAndStatus(t *testing.T) {
	for _, status := range []int{202, 200, 409, 422} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			w := post(func(r *http.Request) (*http.Response, error) {
				data, err := io.ReadAll(r.Body)
				ts, tsErr := strconv.ParseInt(r.Header.Get("X-Jammy-Timestamp"), 10, 64)
				if err != nil || tsErr != nil || string(data) != freshDraft || r.Method != "POST" ||
					r.URL.RequestURI() != "/v1/instructions" || r.Header.Get("X-Jammy-Key-Id") != "dashboard" ||
					ts != submitNow.Unix() ||
					r.Header.Get("X-Jammy-Signature") != hmacauth.Sign(testSettings().secret, ts, "POST", "/v1/instructions", data) ||
					r.Header.Get("Authorization") != "" || r.Header.Get("Content-Type") != "application/json" {
					t.Fatalf("unexpected upstream request: %s %s %v %q", r.Method, r.URL, r.Header, data)
				}
				return upstreamReply(status, receipt), nil
			}, freshDraft, "application/json; charset=utf-8", "http://dashboard", true)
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
	body := freshDraft + strings.Repeat(" ", 65536-len(freshDraft))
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
			w := post(transport, freshDraft, "application/json", "http://dashboard", true)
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

func TestSubmissionRejectsMissingBasisAndOutOfWindowValidity(t *testing.T) {
	for _, tc := range []struct {
		name string
		now  time.Time
	}{
		{"missing basis", time.Date(2026, 11, 30, 4, 0, 0, 0, time.UTC)},
		{"expired", time.Date(2026, 11, 30, 4, 10, 0, 0, time.UTC)},
		{"too far", time.Date(2026, 11, 30, 3, 54, 59, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			body := freshDraft
			if tc.name == "missing basis" {
				body = draft
			}
			r := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", strings.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Origin", "http://dashboard")
			p := newApp(nil, testSettings(), &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
				t.Error("invalid submission reached instruction API")
				return upstreamReply(202, receipt), nil
			})}).(*app).post
			p.now = func() time.Time { return tc.now }
			p.serveHTTP(w, r)
			assertStatus(t, w, 422)
		})
	}
}

func TestSubmissionUsesExactContractFieldsAndCapsBasisAt900Seconds(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       int
	}{
		{"shadow validity", strings.Replace(freshDraft, `"valid_until": "2026-11-30T04:10:00Z"`, `"valid_until":"2026-11-30T04:30:00Z","VALID_UNTIL":"2026-11-30T04:10:00Z"`, 1), 422},
		{"shadow routing", strings.Replace(freshDraft, `"valid_until"`, `"routing_keys":["solar-a"],"ROUTING_KEYS":["solar-b"],"valid_until"`, 1), 202},
		{"900 seconds", strings.Replace(freshDraft, `"basis_as_of": "2026-11-30T04:00:00Z"`, `"basis_as_of":"2026-11-30T03:45:00Z"`, 1), 202},
		{"older than 900 seconds", strings.Replace(freshDraft, `"basis_as_of": "2026-11-30T04:00:00Z"`, `"basis_as_of":"2026-11-30T03:44:59Z"`, 1), 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newApp(nil, testSettings(), &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(r.Body)
				if err != nil || string(body) != tc.body {
					t.Fatalf("forwarded body = %q, %v", body, err)
				}
				return upstreamReply(202, receipt), nil
			})}).(*app).post
			p.now = func() time.Time { return submitNow }
			p.maxAge = 1800 * time.Second
			p.basis = func(_ *http.Request, keys []string) (time.Time, error) {
				if tc.name == "shadow routing" && (len(keys) != 1 || keys[0] != "solar-a") {
					t.Fatalf("incorrect routing scope: %v", keys)
				}
				return submitNow, nil
			}
			r := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", strings.NewReader(tc.body))
			r.Header.Set("Origin", "http://dashboard")
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			p.serveHTTP(w, r)
			assertStatus(t, w, tc.want)
		})
	}
}

func TestSubmissionTimeBoundsAreIndependent(t *testing.T) {
	for _, tc := range []struct {
		name, field, value string
		want               int
	}{
		{"validity at 900 seconds", "valid_until", "2026-11-30T04:15:00Z", 202},
		{"validity past 900 seconds", "valid_until", "2026-11-30T04:15:01Z", 422},
		{"basis 300 seconds ahead", "basis_as_of", "2026-11-30T04:05:00Z", 202},
		{"basis past 300 seconds ahead", "basis_as_of", "2026-11-30T04:05:01Z", 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fields map[string]any
			if err := json.Unmarshal([]byte(freshDraft), &fields); err != nil {
				t.Fatal(err)
			}
			fields[tc.field] = tc.value
			body, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			p := newApp(nil, testSettings(), &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
				return upstreamReply(202, receipt), nil
			})}).(*app).post
			p.now = func() time.Time { return submitNow }
			p.basis = func(*http.Request, []string) (time.Time, error) { return submitNow.Add(300 * time.Second), nil }
			r := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", bytes.NewReader(body))
			r.Header.Set("Origin", "http://dashboard")
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			p.serveHTTP(w, r)
			assertStatus(t, w, tc.want)
			if tc.want == 422 && !strings.Contains(w.Body.String(), "invalid_submission_time") {
				t.Fatalf("unexpected rejection: %s", w.Body)
			}
		})
	}
}

func TestSubmissionRechecksValidityAfterBasisLookup(t *testing.T) {
	p := newApp(nil, testSettings(), &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
		t.Error("expired submission reached instruction API")
		return upstreamReply(202, receipt), nil
	})}).(*app).post
	now := submitNow
	p.now = func() time.Time { return now }
	p.basis = func(*http.Request, []string) (time.Time, error) {
		now = submitNow.Add(10 * time.Minute)
		return submitNow, nil
	}
	r := httptest.NewRequest(http.MethodPost, "http://dashboard/api/instructions", strings.NewReader(freshDraft))
	r.Header.Set("Origin", "http://dashboard")
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	p.serveHTTP(w, r)
	assertStatus(t, w, 422)
}

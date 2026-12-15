package server

import (
	"bytes"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

var update = flag.Bool("update", false, "")

func TestProblemBodiesUnchanged(t *testing.T) {
	cases := []struct {
		name string
		call func(w http.ResponseWriter) int
	}{
		{"busy", busy},
		{"unavailable", unavailable},
		{"too_large_decoded", func(w http.ResponseWriter) int { return tooLarge(w, "decoded body exceeds size limit") }},
		{"too_large_request", func(w http.ResponseWriter) int { return tooLarge(w, "request body exceeds size limit") }},
		{"bad_request_invalid_batch", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "invalid event batch", "")
		}},
		{"bad_request_html_chars", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", `syntax error: unexpected token <html> & "quote"`, "")
		}},
		{"bad_request_unicode", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "잘못된 본문 ", "")
		}},
		{"bad_request_interrupted", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "Request body was interrupted", "")
		}},
		{"bad_request_replay_header", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "Invalid X-Jammy-Replay-Received-At-Ms", "")
		}},
		{"unauthorized_replay_disabled", func(w http.ResponseWriter) int {
			return problem(w, http.StatusUnauthorized, "unauthorized", "Unauthorized", "Replay is not enabled", "")
		}},
		{"unauthorized_replay_failed", func(w http.ResponseWriter) int {
			return problem(w, http.StatusUnauthorized, "stale_timestamp", "Unauthorized", "Replay authentication failed", "")
		}},
		{"bad_signature", func(w http.ResponseWriter) int {
			return problem(w, http.StatusUnauthorized, "bad_signature", "Unauthorized", "Replay authentication failed", "")
		}},
		{"empty_detail", func(w http.ResponseWriter) int {
			return problem(w, http.StatusBadRequest, "bad_request", "Bad Request", "", "")
		}},
	}
	var got bytes.Buffer
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		status := tc.call(rec)
		fmt.Fprintf(&got, "== %s\nreturn=%d\nstatus=%d\nContent-Type=%s\nRetry-After=%s\nbody=%q\n",
			tc.name, status, rec.Code, rec.Header().Get("Content-Type"), rec.Header().Get("Retry-After"), rec.Body.String())
	}
	const path = "testdata/problem_bodies.golden"
	if *update {
		if err := os.WriteFile(path, got.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("problem bodies changed:\n%s", got.String())
	}
}

package problem_test

import (
	"net/http/httptest"
	"testing"

	"github.com/cloud4-final/jammy-application/libs/go/problem"
)

func TestProblemJSONEmptyDetailIsSerialized(t *testing.T) {
	got := string(problem.JSON("bad_request", "Bad Request", 400, ""))
	want := `{"type":"https://jammy.dev/problems/bad_request","title":"Bad Request","status":400,"detail":""}`
	if got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestProblemJSONKeyOrderWithDetail(t *testing.T) {
	got := string(problem.JSON("unavailable", "Unavailable", 503, "retry"))
	want := `{"type":"https://jammy.dev/problems/unavailable","title":"Unavailable","status":503,"detail":"retry"}`
	if got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestProblemWriteSetsContentType(t *testing.T) {
	rec := httptest.NewRecorder()
	problem.Write(rec, 429, "too_many_requests", "Too Many Requests", "Ingest is busy")
	if rec.Code != 429 {
		t.Fatalf("status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type = %q", ct)
	}
	want := `{"type":"https://jammy.dev/problems/too_many_requests","title":"Too Many Requests","status":429,"detail":"Ingest is busy"}` + "\n"
	if rec.Body.String() != want {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

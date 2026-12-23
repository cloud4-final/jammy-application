package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

const errorBodiesGolden = "testdata/error_bodies_golden.json"

type errorCase struct {
	Name            string `json:"name"`
	Status          int    `json:"status"`
	ContentType     string `json:"content_type"`
	Allow           string `json:"allow"`
	WWWAuthenticate string `json:"www_authenticate"`
	Body            string `json:"body"`
}

func observe(name string, w *httptest.ResponseRecorder) errorCase {
	return errorCase{name, w.Code, w.Header().Get("Content-Type"), w.Header().Get("Allow"),
		w.Header().Get("WWW-Authenticate"), w.Body.String()}
}

func collectErrorCases() []errorCase {
	h := newApp(nil, testSettings(), nil)
	var cases []errorCase
	add := func(name string, w *httptest.ResponseRecorder) { cases = append(cases, observe(name, w)) }

	add("401 no credentials", request(h, http.MethodGet, "/api/overview", strings.NewReader(""), "", ""))
	add("401 wrong password", request(h, http.MethodGet, "/api/overview", strings.NewReader(""), "operator", "wrong"))
	add("404 unknown route", get(h, "/nope"))
	add("404 missing static", get(h, "/static/missing.js"))
	add("404 NUL instruction id", get(h, "/api/instructions/a%00b"))
	add("404 NUL plant id", get(h, "/api/plants/a%00b"))
	add("405 api method", request(h, http.MethodPost, "/api/overview", strings.NewReader(""), "operator", "password"))
	add("405 static method", request(h, http.MethodPost, "/static/app.js", strings.NewReader(""), "operator", "password"))
	add("307 trailing slash", get(h, "/api/overview/"))
	add("422 invalid limit", get(h, "/api/instructions?limit=x"))

	w := httptest.NewRecorder()
	queryResponse(w, "/api/overview", nil, errors.New("connection refused"))
	add("503 database unavailable", w)
	w = httptest.NewRecorder()
	queryResponse(w, "/api/instructions/", nil, nil)
	add("404 resource not found", w)
	w = httptest.NewRecorder()
	queryResponse(w, "/api/plants/", nil, errStoredInstruction)
	add("500 stored instruction", w)

	probe := adminProbe(0, nil)
	adminRequest := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		probe.ServeHTTP(w, httptest.NewRequest(method, "http://dashboard"+path, nil))
		return w
	}
	add("admin 404", adminRequest(http.MethodGet, "/nope"))
	add("admin 405", adminRequest(http.MethodPost, "/livez"))

	submit := func(transport transportFunc, body, contentType, origin string) *httptest.ResponseRecorder {
		return post(transport, body, contentType, origin, true)
	}
	never := func(*http.Request) (*http.Response, error) { return nil, errors.New("upstream down") }
	add("submit 415", submit(never, draft, "text/plain", "http://dashboard"))
	add("submit 403", submit(never, draft, "application/json", "http://other"))
	add("submit 413", submit(never, draft+strings.Repeat(" ", 65537-len(draft)), "application/json", "http://dashboard"))
	add("submit 422", submit(never, "{}", "application/json", "http://dashboard"))
	add("submit 502", submit(never, freshDraft, "application/json", "http://dashboard"))
	add("submit upstream 409", submit(func(*http.Request) (*http.Response, error) {
		return upstreamReply(409, `{"type":"https://jammy.dev/problems/conflict","title":"Conflict","status":409}`+"\n"), nil
	}, freshDraft, "application/json", "http://dashboard"))
	return cases
}

func TestErrorBodiesGolden(t *testing.T) {
	got, err := json.MarshalIndent(collectErrorCases(), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(errorBodiesGolden, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(errorBodiesGolden)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("error bodies differ from %s:\n%s", errorBodiesGolden, got)
	}
}

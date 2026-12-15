package api

import (
	"bytes"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sort"
	"testing"
)

var update = flag.Bool("update", false, "")

func TestProblemBodiesUnchanged(t *testing.T) {
	var got bytes.Buffer
	dump := func(name string, r response) {
		fmt.Fprintf(&got, "== %s\nstatus=%d\nContent-Type=%s\nheaders=%d\nlabel=%q\nbody=%q\n",
			name, r.status, r.header.Get("Content-Type"), len(r.header), r.label, r.body)
	}
	codes := make([]string, 0, len(problems))
	for code := range problems {
		codes = append(codes, code)
	}
	sort.Strings(codes)
	for _, code := range codes {
		dump(code, problem(code))
	}
	dump("unavailable_500", problemWithStatus("unavailable", http.StatusInternalServerError))
	dump("bad_request_405", problemWithStatus("bad_request", http.StatusMethodNotAllowed))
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

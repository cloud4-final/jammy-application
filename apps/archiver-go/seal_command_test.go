package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseSealArgs(t *testing.T) {
	write := func(body string) string {
		path := filepath.Join(t.TempDir(), "evidence.json")
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	args := []string{"-profile", "solar", "-owner", "ing-b", "-hour", "2026-12-19T12:00:00+09:00", "-evidence"}
	request, err := parseSealArgs(append(args, write(`{"failback_id":"fb-1","final_seq":704}`)))
	if err != nil || request.Profile != "solar" || request.Owner != "ing-b" || request.Evidence.FinalSeq != 704 ||
		!request.Hour.Equal(time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)) || request.Hour.Location() != time.UTC {
		t.Fatalf("parseSealArgs = %+v, %v", request, err)
	}
	for name, bad := range map[string][]string{
		"unknown evidence field": append(args, write(`{"finalseq":704}`)),
		"missing evidence":       args[:6],
		"bad hour":               {"-profile", "solar", "-owner", "ing-b", "-hour", "12", "-evidence", write(`{}`)},
		"extra argument":         append(args, write(`{}`), "extra"),
	} {
		if _, err := parseSealArgs(bad); err == nil {
			t.Fatalf("%s: no error", name)
		}
	}
}

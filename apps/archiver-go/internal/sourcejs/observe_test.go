package sourcejs

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/nats-io/nats.go/jetstream"
)

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

func findLog(t *testing.T, buf *bytes.Buffer, msg string) map[string]any {
	t.Helper()
	for _, line := range strings.Split(buf.String(), "\n") {
		var record map[string]any
		if json.Unmarshal([]byte(line), &record) == nil && record["msg"] == msg {
			return record
		}
	}
	return nil
}

func TestFlushPoisonLogsStreamSeqAndError(t *testing.T) {
	message := batchMessage(t, "batch-1", "batch-1", 4, time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC))
	message.body = []byte{0xff}
	buf := captureLogs(t)
	archiver := Archiver{Archive: pq.Archive{Objects: newMemoryObjects(), Dir: t.TempDir(), Level: 1}, Poison: func(context.Context) {}}
	if err := archiver.Flush(t.Context(), []jetstream.Msg{message}); err != nil {
		t.Fatal(err)
	}
	record := findLog(t, buf, "JetStream archive message terminated as invalid")
	if record == nil {
		t.Fatalf("no poison log; output: %s", buf)
	}
	if record["level"] != "WARN" || record["stream"] != "raw-test" || record["stream_seq"] != float64(4) || record["error"] == nil || record["error"] == "" {
		t.Fatalf("poison log = %v, want WARN with stream, stream_seq and error", record)
	}
}

func TestFlushReportsCommittedMessagesRowsAndSeal(t *testing.T) {
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	first := batchMessage(t, "b1", "b1", 1, hour, hour)
	second := batchMessage(t, "b2", "b2", 2, hour, hour, hour)
	late := batchMessage(t, "b3", "b3", 3, hour.Add(2*time.Hour))
	type commit struct {
		stream         string
		messages, rows int
	}
	var commits []commit
	var seals []string
	archiver := Archiver{Archive: pq.Archive{Objects: newMemoryObjects(), Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute,
		Committed: func(_ context.Context, stream string, messages, rows int) {
			commits = append(commits, commit{stream, messages, rows})
		},
		SealResult: func(_ context.Context, result string) { seals = append(seals, result) },
	}
	buf := captureLogs(t)
	if err := archiver.Flush(t.Context(), []jetstream.Msg{first, second, late}); err != nil {
		t.Fatal(err)
	}
	if len(commits) != 1 || commits[0] != (commit{"raw-test", 3, 6}) {
		t.Fatalf("commits = %v, want [{raw-test 3 6}]", commits)
	}
	if len(seals) != 1 || seals[0] != "ok" {
		t.Fatalf("seals = %v, want [ok]", seals)
	}
	record := findLog(t, buf, "Archive batch committed")
	if record == nil || record["level"] != "DEBUG" || record["stream"] != "raw-test" ||
		record["messages"] != float64(3) || record["rows"] != float64(6) || record["first_seq"] != float64(1) || record["last_seq"] != float64(3) {
		t.Fatalf("commit log = %v; output: %s", record, buf)
	}
}

func TestNoSuchKeyIsTransient(t *testing.T) {
	err := s3ResponseError(http.StatusNotFound, "NoSuchKey")
	if permanentFlushError(err) {
		t.Fatal("404 NoSuchKey is permanent, want transient")
	}
}

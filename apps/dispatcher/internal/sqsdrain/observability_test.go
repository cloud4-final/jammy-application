package sqsdrain

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// captureLogs routes the default slog logger to JSON records for the test.
func captureLogs(t *testing.T) func() []map[string]any {
	t.Helper()
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return func() []map[string]any {
		var records []map[string]any
		for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
			if line == "" {
				continue
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("log line %q: %v", line, err)
			}
			records = append(records, record)
		}
		return records
	}
}

func findLog(records []map[string]any, msg string) map[string]any {
	for _, r := range records {
		if r["msg"] == msg {
			return r
		}
	}
	return nil
}

func withID(msg types.Message, id string) types.Message {
	msg.MessageId = aws.String(id)
	return msg
}

func TestInvalidMessageLogsWarnWithMessageIDAndReason(t *testing.T) {
	logs := captureLogs(t)
	trace := []string{}
	q := &fakeQueue{batches: [][]types.Message{{withID(message(payload(t, map[string]any{"instruction_id": "bad\x00id"}), "rh"), "msg-1")}}}
	d, _ := newDrain(t, q)
	if !d.DrainOnce(context.Background(), &fakeLeader{trace: &trace}, activeSeq(true)) {
		t.Fatal("drain failed")
	}
	rec := findLog(logs(), "SQS instruction rejected")
	if rec == nil || rec["level"] != "WARN" || rec["message_id"] != "msg-1" || rec["reason"] != "invalid" {
		t.Fatalf("log %v", rec)
	}
	if len(q.deleted) != 0 {
		t.Fatalf("invalid message deleted: %v", q.deleted)
	}
}

func TestConflictMessageLogsWarnWithMessageIDAndReason(t *testing.T) {
	logs := captureLogs(t)
	_, ld := leading(t)
	body := payload(t, nil)
	conflicting := payload(t, map[string]any{"target_reduction_kw": "1.000"})
	q := &fakeQueue{batches: [][]types.Message{{
		withID(message(body, "r1"), "m1"), withID(message(conflicting, "r2"), "m2"),
	}}}
	d, _ := newDrain(t, q)
	if !d.DrainOnce(context.Background(), ld, activeSeq(true)) {
		t.Fatal("drain failed")
	}
	rec := findLog(logs(), "SQS instruction rejected")
	if rec == nil || rec["message_id"] != "m2" || rec["reason"] != "conflict" || rec["instruction_id"] != "queued" {
		t.Fatalf("log %v", rec)
	}
}

func TestDrainFailureLogsErrorMessage(t *testing.T) {
	logs := captureLogs(t)
	d, _ := newDrain(t, &fakeQueue{err: errors.New("endpoint unavailable")})
	d.DrainOnce(context.Background(), &fakeLeader{trace: &[]string{}}, activeSeq(true))
	rec := findLog(logs(), "SQS drain failed")
	if rec == nil || rec["error"] != "endpoint unavailable" {
		t.Fatalf("log %v", rec)
	}
}

func TestVisibilityResetFailureLogsErrorMessage(t *testing.T) {
	logs := captureLogs(t)
	q := &fakeQueue{batches: [][]types.Message{{message(futurePayload(t, "i-1"), "rh-1")}}, releaseErr: errors.New("InternalError")}
	d, _ := newDrain(t, q)
	d.DrainOnce(context.Background(), &failLeader{}, activeSeq(true))
	rec := findLog(logs(), "SQS visibility reset failed")
	if rec == nil || rec["error"] != "InternalError" {
		t.Fatalf("log %v", rec)
	}
}

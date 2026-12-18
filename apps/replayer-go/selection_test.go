package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric/noop"
)

func selectedFixtureBatch(f *fixture, seq uint64) selectedBatch {
	f.t.Helper()
	msg, err := f.raw.GetMsg(f.t.Context(), seq)
	check(f.t, err)
	return selectedBatch{Sequence: seq, BatchID: msg.Header.Get("Nats-Msg-Id"),
		SHA256: fmt.Sprintf("%x", sha256.Sum256(msg.Data)), Events: 1}
}

func selectedFixtureSettings(f *fixture, batches ...selectedBatch) settings {
	cfg := f.settings(f.a2.URL)
	cfg.bucket = "replay-receipts-selected-test"
	cfg.expectedEpoch = 7
	cfg.selection = batches
	return cfg
}

func TestSelectedReplayStagesAndReusesReceipts(t *testing.T) {
	f := newFixture(t)
	for _, id := range []string{"skip-before", "first", "skip-between", "remaining", "skip-after"} {
		f.publish(id, time.Now(), false, id+"-event")
	}
	run := func(seq uint64) {
		r, err := newReplayer(t.Context(), f.js, selectedFixtureSettings(f, selectedFixtureBatch(f, seq)), f.lease, noop.NewMeterProvider().Meter("test"))
		check(t, err)
		check(t, r.Run(t.Context()))
	}
	run(2)
	if got := f.a2.Posts(); !slices.Equal(got, []string{"first"}) {
		t.Fatalf("pilot POSTs: %v", got)
	}
	run(2)
	run(4)
	if got := f.a2.Posts(); !slices.Equal(got, []string{"first", "remaining"}) {
		t.Fatalf("POSTs after retry and remaining: %v", got)
	}
	info, err := f.raw.Info(t.Context())
	check(t, err)
	if info.State.Msgs != 5 || info.State.Consumers != 0 {
		t.Fatalf("selected replay changed raw stream counts: %+v", info.State)
	}
}

func TestSelectedReplayStopsBeforeAnyPostOnSourceMismatch(t *testing.T) {
	f := newFixture(t)
	f.publish("first", time.Now(), false, "event-1")
	f.publish("later", time.Now(), false, "event-2")
	bad := selectedFixtureBatch(f, 2)
	bad.SHA256 = strings.Repeat("0", 64)
	r, err := newReplayer(t.Context(), f.js, selectedFixtureSettings(f, selectedFixtureBatch(f, 1), bad), f.lease, noop.NewMeterProvider().Meter("test"))
	check(t, err)
	if err := r.Run(t.Context()); err == nil || len(f.a2.Posts()) != 0 {
		t.Fatalf("source mismatch: err=%v POSTs=%v", err, f.a2.Posts())
	}
}

func TestSelectedReplayRejectsWrongEpochAndIncompleteReceipt(t *testing.T) {
	f := newFixture(t)
	f.publish("first", time.Now(), false, "event-1")
	f.publish("later", time.Now(), false, "event-2")
	cfg := selectedFixtureSettings(f, selectedFixtureBatch(f, 1), selectedFixtureBatch(f, 2))
	before := cfg
	before.expectedEpoch--
	if _, err := newReplayer(t.Context(), f.js, before, f.lease, noop.NewMeterProvider().Meter("test")); !errors.Is(err, ErrLease) {
		t.Fatalf("wrong epoch: %v", err)
	}
	f.a2.reject["first"] = 1
	r, err := newReplayer(t.Context(), f.js, cfg, f.lease, noop.NewMeterProvider().Meter("test"))
	check(t, err)
	if err := r.Run(t.Context()); err == nil || !slices.Equal(f.a2.Posts(), []string{"first"}) {
		t.Fatalf("partial accept: err=%v POSTs=%v", err, f.a2.Posts())
	}
	if _, err := r.receipts.Get(t.Context(), "1"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("partial acceptance recorded as receipt: %v", err)
	}
}

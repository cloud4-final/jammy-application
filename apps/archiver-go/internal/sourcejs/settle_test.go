package sourcejs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
)

// recordingMessage records how a delivery is settled.
type recordingMessage struct {
	jetstream.Msg
	body      []byte
	headers   nats.Header
	seq       uint64
	delivered uint64

	mu         sync.Mutex
	acked      int
	terms      int
	termReason string
	naks       int
	nakDelay   time.Duration
}

func (m *recordingMessage) Data() []byte         { return m.body }
func (m *recordingMessage) Headers() nats.Header { return m.headers }
func (m *recordingMessage) InProgress() error    { return nil }
func (m *recordingMessage) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Stream: "raw-test", NumDelivered: m.delivered,
		Sequence: jetstream.SequencePair{Stream: m.seq}}, nil
}
func (m *recordingMessage) Ack() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acked++
	return nil
}
func (m *recordingMessage) Term() error { return m.TermWithReason("") }
func (m *recordingMessage) TermWithReason(reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.terms > 0 {
		return jetstream.ErrMsgAlreadyAckd
	}
	m.terms++
	m.termReason = reason
	return nil
}
func (m *recordingMessage) Nak() error { return m.NakWithDelay(0) }
func (m *recordingMessage) NakWithDelay(delay time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.naks++
	m.nakDelay = delay
	return nil
}

// onceConsumer delivers one message, then empty batches, and reports each pull.
type onceConsumer struct {
	jetstream.Consumer
	message  jetstream.Msg
	requests int
	onFetch  func(requests int)
}

func (c *onceConsumer) Fetch(_ int, _ ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	c.requests++
	if c.onFetch != nil {
		c.onFetch(c.requests)
	}
	messages := make(chan jetstream.Msg, 1)
	if c.requests == 1 {
		messages <- c.message
	}
	close(messages)
	return fixtureBatch{messages}, nil
}

func runAlwaysFailing(t *testing.T, delivered uint64) (*recordingMessage, int, int, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	message := &recordingMessage{body: []byte("abc"), headers: nats.Header{"Nats-Msg-Id": {"batch-1"}}, seq: 7, delivered: delivered}
	flushes := 0
	consumer := &onceConsumer{message: message}
	consumer.onFetch = func(requests int) {
		if requests > 1 {
			cancel()
		}
	}
	deadLetters := 0
	err := Run(ctx, consumer, 1, time.Hour, time.Second, 0, 10, func(_ context.Context, messages []jetstream.Msg) error {
		if len(messages) != 1 {
			t.Fatalf("got %d messages, want 1", len(messages))
		}
		flushes++
		return errors.New("s3 unavailable")
	}, func(int) {}, func(context.Context) { deadLetters++ })
	if consumer.requests < 2 {
		t.Fatalf("Run did not fetch again after settling the batch")
	}
	return message, flushes, deadLetters, err
}

func TestRunNaksAfterFlushAttempts(t *testing.T) {
	started := time.Now()
	message, flushes, deadLetters, err := runAlwaysFailing(t, 2)
	if err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	if flushes != flushAttempts {
		t.Fatalf("flush called %d times, want %d", flushes, flushAttempts)
	}
	if elapsed := time.Since(started); elapsed < 3*RetryWait {
		t.Fatalf("in-process retries took %s, want at least 1s + 2s backoff", elapsed)
	}
	if message.naks != 1 || message.nakDelay < 8*time.Second || message.nakDelay > 12*time.Second {
		t.Fatalf("naks=%d delay=%s, want one NAK of 10s +/-20%%", message.naks, message.nakDelay)
	}
	if message.terms != 0 || deadLetters != 0 || message.acked != 0 {
		t.Fatalf("terms=%d deadLetters=%d acked=%d, want none", message.terms, deadLetters, message.acked)
	}
}

func TestRunTerminatesOnLastDelivery(t *testing.T) {
	message, flushes, deadLetters, err := runAlwaysFailing(t, 10)
	if err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	if flushes != flushAttempts {
		t.Fatalf("flush called %d times, want %d", flushes, flushAttempts)
	}
	if message.terms != 1 || message.termReason != "max_deliver" || deadLetters != 1 {
		t.Fatalf("terms=%d reason=%q deadLetters=%d, want one max_deliver termination", message.terms, message.termReason, deadLetters)
	}
	if message.naks != 0 {
		t.Fatalf("naks=%d, want none on last delivery", message.naks)
	}
}

func TestArchiveNakDelay(t *testing.T) {
	for delivered, want := range map[uint64]time.Duration{
		1: 5 * time.Second, 2: 10 * time.Second, 3: 20 * time.Second, 4: 40 * time.Second, 5: 60 * time.Second, 9: 60 * time.Second,
	} {
		for range 50 {
			got := archiveNakDelay(delivered)
			if got < want*8/10 || got > want*12/10 {
				t.Fatalf("archiveNakDelay(%d) = %s, want %s +/-20%%", delivered, got, want)
			}
		}
	}
}

type memoryObjects struct {
	mu   sync.Mutex
	data map[string][]byte
	puts map[string]int
	fail func(key string) error
}

func newMemoryObjects() *memoryObjects {
	return &memoryObjects{data: make(map[string][]byte), puts: make(map[string]int)}
}

func (m *memoryObjects) Put(_ context.Context, key string, body io.ReadSeeker, _ int64, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		if err := m.fail(key); err != nil {
			return err
		}
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	m.data[key] = raw
	m.puts[key]++
	return nil
}

func (m *memoryObjects) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, ok := m.data[key]
	if !ok {
		return nil, fmt.Errorf("missing object %s", key)
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

func (m *memoryObjects) Exists(_ context.Context, key string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.data[key]
	return ok, nil
}

func (m *memoryObjects) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for key := range m.data {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	return out, nil
}

func batchMessage(t *testing.T, msgID, batchID string, seq uint64, times ...time.Time) *recordingMessage {
	t.Helper()
	batch := &pb.EventBatch{BatchId: batchID}
	for i, at := range times {
		batch.Events = append(batch.Events, &pb.Event{
			EventId: fmt.Sprintf("%s-%d", batchID, i), RoutingKey: "fixture", Profile: "synth-small",
			SchemaVersion: 1, EventTimeUnixMs: at.UnixMilli(),
		})
	}
	data, err := proto.Marshal(batch)
	if err != nil {
		t.Fatal(err)
	}
	headers := nats.Header{}
	headers.Set("Nats-Msg-Id", msgID)
	headers.Set("Content-Type", "application/x-protobuf")
	headers.Set("Jammy-Ingest-Id", "a1")
	headers.Set("Jammy-Received-At-Ms", "0")
	return &recordingMessage{body: data, headers: headers, seq: seq, delivered: 1}
}

func TestFlushTerminatesBatchIDMismatch(t *testing.T) {
	store := newMemoryObjects()
	poison := 0
	archiver := Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1},
		Lateness: 10 * time.Minute, Poison: func(context.Context) { poison++ }}
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	mismatch := batchMessage(t, "other-id", "batch-1", 1, hour)
	valid := batchMessage(t, "batch-2", "batch-2", 2, hour)
	if err := archiver.Flush(t.Context(), []jetstream.Msg{mismatch, valid}); err != nil {
		t.Fatalf("Flush returned %v, want nil", err)
	}
	if mismatch.terms != 1 || poison != 1 || mismatch.acked != 0 {
		t.Fatalf("mismatch terms=%d poison=%d acked=%d, want terminated as poison", mismatch.terms, poison, mismatch.acked)
	}
	if valid.acked != 1 || valid.terms != 0 {
		t.Fatalf("valid acked=%d terms=%d, want acked after upload", valid.acked, valid.terms)
	}
	if store.puts["raw/profile=synth-small/dt=2026-11-23/hour=12/a1-2-2.parquet"] != 1 {
		t.Fatalf("valid message was not uploaded: %v", store.puts)
	}
}

func TestRedeliveryAfterPartialFailureNoDuplicate(t *testing.T) {
	store := newMemoryObjects()
	failed := false
	store.fail = func(key string) error {
		if !failed && strings.Contains(key, "/hour=13/") && strings.HasSuffix(key, ".parquet") {
			failed = true
			return errors.New("s3 unavailable")
		}
		return nil
	}
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	message := batchMessage(t, "batch-1", "batch-1", 5, hour, hour.Add(time.Hour))
	first := Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute}
	if err := first.Flush(t.Context(), []jetstream.Msg{message}); err == nil {
		t.Fatal("first flush succeeded, want the second group upload to fail")
	}
	if message.acked != 0 {
		t.Fatal("partially archived message was acked")
	}
	// Redelivery after NAK may reach a fresh process: the index reloads from S3.
	message.delivered = 2
	second := Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute}
	if err := second.Flush(t.Context(), []jetstream.Msg{message}); err != nil {
		t.Fatalf("redelivery flush returned %v", err)
	}
	if message.acked != 1 {
		t.Fatalf("acked=%d, want 1 after redelivery", message.acked)
	}
	firstKey := "raw/profile=synth-small/dt=2026-11-23/hour=12/a1-5-5.parquet"
	secondKey := "raw/profile=synth-small/dt=2026-11-23/hour=13/a1-5-5.parquet"
	if store.puts[firstKey] != 1 || store.puts[secondKey] != 1 {
		t.Fatalf("puts first=%d second=%d, want each uploaded once", store.puts[firstKey], store.puts[secondKey])
	}
}

// sealHour12 archives message seq 1 in hour 12 and a message past 13:10,
// so hour 12 is sealed for ingest a1.
func sealHour12(t *testing.T, store *memoryObjects, archiver *Archiver) time.Time {
	t.Helper()
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	m := batchMessage(t, "batch-1", "batch-1", 1, hour)
	advance := batchMessage(t, "batch-2", "batch-2", 2, hour.Add(time.Hour+11*time.Minute))
	if err := archiver.Flush(t.Context(), []jetstream.Msg{m, advance}); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.data["raw/profile=synth-small/dt=2026-11-23/hour=12/_SEALED-a1.json"]; !ok {
		t.Fatal("hour 12 was not sealed")
	}
	return hour
}

func lateKeys(store *memoryObjects) []string {
	store.mu.Lock()
	defer store.mu.Unlock()
	var keys []string
	for key := range store.puts {
		if strings.HasPrefix(key, "raw-late/") {
			keys = append(keys, key)
		}
	}
	return keys
}

func TestRedeliveryAfterSealNoDuplicate(t *testing.T) {
	store := newMemoryObjects()
	first := &Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute}
	hour := sealHour12(t, store, first)
	restarted := &Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute}
	for name, archiver := range map[string]*Archiver{"restart": restarted, "evicted": first} {
		// The crash came after the seal and before the ack: M is redelivered.
		m := batchMessage(t, "batch-1", "batch-1", 1, hour)
		m.delivered = 2
		if err := archiver.Flush(t.Context(), []jetstream.Msg{m}); err != nil {
			t.Fatalf("%s: redelivery flush returned %v", name, err)
		}
		if m.acked != 1 {
			t.Fatalf("%s: acked=%d, want 1", name, m.acked)
		}
		if keys := lateKeys(store); len(keys) != 0 {
			t.Fatalf("%s: redelivery wrote duplicate rows to %v", name, keys)
		}
	}
}

func TestLateEventAfterSealUsesRawLate(t *testing.T) {
	store := newMemoryObjects()
	archiver := &Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute}
	hour := sealHour12(t, store, archiver)
	for range 2 {
		late := batchMessage(t, "batch-3", "batch-3", 3, hour.Add(5*time.Minute))
		if err := archiver.Flush(t.Context(), []jetstream.Msg{late}); err != nil {
			t.Fatal(err)
		}
		if late.acked != 1 {
			t.Fatalf("acked=%d, want 1", late.acked)
		}
	}
	key := "raw-late/profile=synth-small/dt=2026-11-23/hour=12/a1-3-3.parquet"
	if keys := lateKeys(store); len(keys) != 2 || store.puts[key] != 1 {
		t.Fatalf("late puts = %v, want %s and its manifest once", keys, key)
	}
}

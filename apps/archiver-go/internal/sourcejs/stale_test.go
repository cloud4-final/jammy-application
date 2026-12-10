package sourcejs

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/seal"
	"github.com/nats-io/nats.go/jetstream"
)

var staleHour = time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)

const staleSeal = "raw/profile=synth-small/dt=2026-11-23/hour=12/_SEALED-a1.json"

func newStaleArchiver(t *testing.T, store *memoryObjects, results *[]string) *Archiver {
	t.Helper()
	return &Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute,
		SealResult: func(_ context.Context, result string) {
			if results != nil {
				*results = append(*results, result)
			}
		}}
}

// archive flushes one event of ingest, received when the event happened.
func archive(t *testing.T, archiver *Archiver, ingest string, seq uint64, at time.Time) {
	t.Helper()
	id := fmt.Sprintf("batch-%d", seq)
	message := batchMessage(t, id, id, seq, at)
	message.headers.Set("Jammy-Ingest-Id", ingest)
	message.headers.Set("Jammy-Received-At-Ms", strconv.FormatInt(at.UnixMilli(), 10))
	if err := archiver.Flush(t.Context(), []jetstream.Msg{message}); err != nil {
		t.Fatal(err)
	}
}

// checkStale archives like archive and makes the stale owner check due.
func checkStale(t *testing.T, archiver *Archiver, ingest string, seq uint64, at time.Time) {
	t.Helper()
	archiver.nextStale = time.Time{}
	archive(t, archiver, ingest, seq, at)
}

func readSeal(t *testing.T, store *memoryObjects, key string) seal.Document {
	t.Helper()
	var doc seal.Document
	if err := json.Unmarshal(store.data[key], &doc); err != nil {
		t.Fatalf("missing seal %s (have %v): %v", key, slices.Sorted(maps.Keys(store.data)), err)
	}
	return doc
}

func TestStaleOwnerHourWithRecoveredOrphanIsSealed(t *testing.T) {
	store := newMemoryObjects()
	first := newStaleArchiver(t, store, nil)
	archive(t, first, "a1", 1, staleHour)
	archive(t, first, "a1", 2, staleHour.Add(time.Minute))
	prefix := "raw/profile=synth-small/dt=2026-11-23/hour=12/"
	// The earlier process died before it wrote the second manifest.
	delete(store.data, pq.ManifestKey(prefix+"a1-2-2.parquet"))

	var results []string
	restarted := newStaleArchiver(t, store, &results)
	// a2 replaces a1 on the same stream. The first batch after the restart is
	// an old redelivery: it must not shorten the grace of unseen owners.
	checkStale(t, restarted, "a2", 3, staleHour.Add(30*time.Minute))
	checkStale(t, restarted, "a2", 4, staleHour.Add(75*time.Minute))
	checkStale(t, restarted, "a2", 40, staleHour.Add(85*time.Minute))
	checkStale(t, restarted, "a2", 41, staleHour.Add(85*time.Minute))
	if _, ok := store.data[staleSeal]; ok {
		t.Fatal("sealed within the grace that follows a restart")
	}
	checkStale(t, restarted, "a2", 42, staleHour.Add(97*time.Minute))
	checkStale(t, restarted, "a2", 43, staleHour.Add(97*time.Minute))

	doc := readSeal(t, store, staleSeal)
	want := []string{prefix + "a1-1-1.parquet", prefix + "a1-2-2.parquet"}
	if !slices.Equal(doc.Files, want) || doc.Rows != 2 || doc.Watermark != staleHour.Add(time.Minute).Format(pq.Stamp) {
		t.Fatalf("seal = %+v, want files %v, 2 rows, the owner's own watermark", doc, want)
	}
	// a2 seals its own hour 12 through Flush; a1 is the stale seal.
	if !slices.Equal(results, []string{"ok", "ok"}) {
		t.Fatalf("seal results = %v, want [ok ok]", results)
	}

	// The owner resumes: its later row for the sealed hour goes to raw-late/.
	checkStale(t, restarted, "a1", 5, staleHour.Add(2*time.Minute))
	checkStale(t, restarted, "a1", 6, staleHour.Add(3*time.Minute))
	if len(readSeal(t, store, staleSeal).Files) != 2 || store.puts[staleSeal] != 1 {
		t.Fatalf("seal was written again: %d puts", store.puts[staleSeal])
	}
	if store.puts["raw-late/profile=synth-small/dt=2026-11-23/hour=12/a1-5-5.parquet"] != 1 {
		t.Fatalf("resumed data was not routed to raw-late/: %v", lateKeys(store))
	}
}

func TestLiveOwnerIsNotForceSealed(t *testing.T) {
	for name, test := range map[string]struct {
		hourOwner string
		advance   time.Duration
	}{
		// The other owner is far ahead, but a1's hour is not over by lateness.
		"hour still open": {"a1", 69 * time.Minute},
		// a1 sends old event times (a replay) and is still receiving.
		"owner still sending": {"a1", 75 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			store := newMemoryObjects()
			archiver := newStaleArchiver(t, store, nil)
			archive(t, archiver, test.hourOwner, 1, staleHour)
			if name == "owner still sending" {
				message := batchMessage(t, "batch-2", "batch-2", 2, staleHour)
				message.headers.Set("Jammy-Received-At-Ms", strconv.FormatInt(staleHour.Add(test.advance).UnixMilli(), 10))
				if err := archiver.Flush(t.Context(), []jetstream.Msg{message}); err != nil {
					t.Fatal(err)
				}
			}
			checkStale(t, archiver, "a2", 3, staleHour.Add(test.advance))
			checkStale(t, archiver, "a2", 4, staleHour.Add(test.advance))
			if _, ok := store.data[staleSeal]; ok {
				t.Fatal("live owner's hour was sealed")
			}
		})
	}
}

// Another archiver consumes the owner's stream, so this process never sees the
// owner's batches and cannot tell whether it is alive.
func TestOwnerOfUnconsumedStreamIsNotForceSealed(t *testing.T) {
	store := newMemoryObjects()
	other := "raw-a2"
	seq := uint64(1)
	prefix := "raw/profile=synth-small/dt=2026-11-23/hour=12/"
	manifest := pq.Manifest{Version: 1, Source: "jetstream", Stream: &other, FirstSeq: &seq, LastSeq: &seq, Rows: 1,
		SchemaVersion: 1, SHA256: "abc", MinTime: staleHour.Format(pq.Stamp), MaxTime: staleHour.Format(pq.Stamp)}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	store.data[prefix+"a1-1-1.parquet"] = []byte("pq")
	store.data[pq.ManifestKey(prefix+"a1-1-1.parquet")] = raw
	archiver := newStaleArchiver(t, store, nil)
	checkStale(t, archiver, "a2", 2, staleHour.Add(2*time.Hour))
	checkStale(t, archiver, "a2", 3, staleHour.Add(2*time.Hour))
	if _, ok := store.data[staleSeal]; ok {
		t.Fatal("owner of an unconsumed stream was sealed")
	}
}

func TestStaleSealKeepsExistingSeal(t *testing.T) {
	store := newMemoryObjects()
	var results []string
	archiver := newStaleArchiver(t, store, &results)
	var conflicts []string
	archiver.SealConflict = func(_ context.Context, owner string) { conflicts = append(conflicts, owner) }
	archive(t, archiver, "a1", 1, staleHour)
	// Another writer sealed the hour first with a different file list.
	existing := []byte(`{"files":["elsewhere.parquet"],"rows":7}`)
	store.data[staleSeal] = existing
	checkStale(t, archiver, "a2", 2, staleHour.Add(75*time.Minute))
	checkStale(t, archiver, "a2", 3, staleHour.Add(76*time.Minute))
	checkStale(t, archiver, "a2", 4, staleHour.Add(88*time.Minute))
	checkStale(t, archiver, "a2", 5, staleHour.Add(89*time.Minute))
	if !slices.Equal(store.data[staleSeal], existing) {
		t.Fatal("existing seal was overwritten")
	}
	if !slices.Equal(conflicts, []string{"a1"}) || !slices.Equal(results, []string{"conflict"}) {
		t.Fatalf("conflicts=%v results=%v", conflicts, results)
	}
}

// A rollout replaces the ingest pod and the archiver just after hour H ends:
// the old owner has data in H and a few files in H+1.
func TestOwnerReplacedAtRolloutHasBothHoursSealed(t *testing.T) {
	store := newMemoryObjects()
	first := newStaleArchiver(t, store, nil)
	archive(t, first, "a1", 1, staleHour.Add(30*time.Minute))
	archive(t, first, "a1", 2, staleHour.Add(59*time.Minute))
	archive(t, first, "a1", 3, staleHour.Add(61*time.Minute))
	archive(t, first, "a1", 4, staleHour.Add(62*time.Minute))
	if _, ok := store.data[staleSeal]; ok {
		t.Fatal("hour sealed before the rollout")
	}
	next := "raw/profile=synth-small/dt=2026-11-23/hour=13/_SEALED-a1.json"

	rolled := newStaleArchiver(t, store, nil)
	checkStale(t, rolled, "a2", 5, staleHour.Add(75*time.Minute))
	checkStale(t, rolled, "a2", 6, staleHour.Add(76*time.Minute))
	checkStale(t, rolled, "a2", 60, staleHour.Add(88*time.Minute))
	checkStale(t, rolled, "a2", 61, staleHour.Add(89*time.Minute))
	if doc := readSeal(t, store, staleSeal); len(doc.Files) != 2 || doc.Rows != 2 {
		t.Fatalf("hour H seal = %+v, want 2 files and 2 rows", doc)
	}
	if _, ok := store.data[next]; ok {
		t.Fatal("hour H+1 sealed before it ended")
	}
	checkStale(t, rolled, "a2", 7, staleHour.Add(135*time.Minute))
	checkStale(t, rolled, "a2", 8, staleHour.Add(136*time.Minute))
	if doc := readSeal(t, store, next); len(doc.Files) != 2 || doc.Rows != 2 {
		t.Fatalf("hour H+1 seal = %+v, want 2 files and 2 rows", doc)
	}
}

// The process a rollout replaces writes a file after the new one has loaded
// its index; the new one never receives that owner's batches.
func TestStaleSealIncludesFilesWrittenByAnotherProcess(t *testing.T) {
	store := newMemoryObjects()
	old := newStaleArchiver(t, store, nil)
	archive(t, old, "a1", 1, staleHour)
	current := newStaleArchiver(t, store, nil)
	archive(t, current, "a2", 2, staleHour.Add(time.Minute))
	archive(t, old, "a1", 3, staleHour.Add(2*time.Minute))
	checkStale(t, current, "a2", 4, staleHour.Add(75*time.Minute))
	checkStale(t, current, "a2", 5, staleHour.Add(76*time.Minute))
	checkStale(t, current, "a2", 6, staleHour.Add(88*time.Minute))
	checkStale(t, current, "a2", 7, staleHour.Add(89*time.Minute))
	if doc := readSeal(t, store, staleSeal); len(doc.Files) != 2 || doc.Rows != 2 {
		t.Fatalf("seal = %+v, want both files of a1", doc)
	}
}

// After a restart the owner itself is redelivered with an old receive time.
func TestOldRedeliveryOfOwnerKeepsRestartGrace(t *testing.T) {
	store := newMemoryObjects()
	restarted := newStaleArchiver(t, store, nil)
	checkStale(t, restarted, "a1", 1, staleHour)
	checkStale(t, restarted, "a2", 2, staleHour.Add(75*time.Minute))
	checkStale(t, restarted, "a2", 3, staleHour.Add(76*time.Minute))
	if _, ok := store.data[staleSeal]; ok {
		t.Fatal("sealed within the grace that follows a restart")
	}
}

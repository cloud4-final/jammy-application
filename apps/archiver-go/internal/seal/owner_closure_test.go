package seal

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
)

func TestStaleSiteASealRecordsProgressAndPreservesWatermark(t *testing.T) {
	hour := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	latest := hour.Add(47 * time.Minute)
	stream := "raw-a2"
	owner := "ingest-a2-previous"
	archivedThrough := hour.Add(90 * time.Minute)
	lateness, grace := 10*time.Minute, 15*time.Minute
	store := &memoryObjects{data: make(map[string][]byte)}
	prefix := PrefixWith("jammy-a/", "solar", hour)
	file := prefix + owner + "-1-1.parquet"
	seq := uint64(1)
	manifest := pq.Manifest{Version: 1, Source: "jetstream", Stream: &stream, FirstSeq: &seq, LastSeq: &seq,
		Rows: 1, SchemaVersion: 1, SHA256: "fixture", MinTime: latest.Format(pq.Stamp), MaxTime: latest.Format(pq.Stamp)}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	store.data[file] = []byte("fixture")
	store.data[pq.ManifestKey(file)] = encoded
	index, err := LoadWithPrefix(t.Context(), store, "jammy-a/", nil)
	if err != nil {
		t.Fatal(err)
	}
	err = index.SealStale(t.Context(), map[string]time.Time{stream: archivedThrough},
		map[string]time.Time{owner: latest}, hour, lateness, grace)
	if err != nil {
		t.Fatal(err)
	}
	key := prefix + "_SEALED-" + owner + ".json"
	var doc Document
	if err := json.Unmarshal(store.data[key], &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Watermark != latest.Format(pq.Stamp) || len(doc.Files) != 1 || doc.Files[0] != file {
		t.Fatalf("unexpected content or event-time watermark: %+v", doc)
	}
	closure := doc.OwnerClosure
	if closure == nil || closure.Version != 1 || closure.Owner != owner ||
		closure.ReceiveGraceFloor != latest.Format(pq.Stamp) || closure.LatenessMs != lateness.Milliseconds() ||
		closure.GraceMs != grace.Milliseconds() || closure.ArchivedThroughByStream[stream] != archivedThrough.Format(pq.Stamp) {
		t.Fatalf("unexpected owner evidence: %+v", closure)
	}
	t.Logf("owner closure document: %s", store.data[key])
}

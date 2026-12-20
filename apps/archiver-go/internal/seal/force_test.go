package seal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
)

type conditionalObjects struct{ *memoryObjects }

func (c conditionalObjects) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if _, ok := c.data[key]; ok {
		return false, nil
	}
	return true, c.Put(ctx, key, bytes.NewReader(data), int64(len(data)), "application/json")
}

var forceHour = time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)

const forceFolder = "raw/profile=solar/dt=2026-12-19/hour=03/"

// addFile stores a Parquet object and its manifest, as the archiver does.
func addFile(t *testing.T, store conditionalObjects, first, last uint64, ids ...string) string {
	t.Helper()
	rows := make([]pq.Row, len(ids))
	for n, id := range ids {
		rows[n] = pq.Row{EventID: id, Profile: "solar", IngestID: "ing-b", SchemaVersion: 1,
			EventTime: forceHour.Add(time.Duration(n+1) * time.Minute).UnixMilli()}
	}
	path, file, err := pq.Stage(t.TempDir(), rows, 1)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stream := "raw-b"
	key := forceFolder + "ing-b-" + itoa(first) + "-" + itoa(last) + ".parquet"
	manifest, _ := json.Marshal(pq.Manifest{Version: 1, Source: "jetstream", Stream: &stream, FirstSeq: &first, LastSeq: &last,
		Rows: file.Rows, SHA256: file.SHA256, SchemaVersion: 1,
		MinTime: file.MinTime.Format(pq.Stamp), MaxTime: file.MaxTime.Format(pq.Stamp)})
	store.data[key], store.data[pq.ManifestKey(key)] = data, manifest
	return key
}

func forceFixture(t *testing.T) (conditionalObjects, ForceRequest) {
	t.Helper()
	store := conditionalObjects{&memoryObjects{data: make(map[string][]byte)}}
	addFile(t, store, 502, 600, "e1", "e2")
	addFile(t, store, 601, 704, "e3")
	digest := sha256.Sum256([]byte("e1\ne2\ne3\n"))
	return store, ForceRequest{Profile: "solar", Owner: "ing-b", Hour: forceHour, Evidence: Evidence{
		FailbackID: "fb-1", LeaseEpoch: 7, IngestGoneAt: "2026-12-19T03:20:00.000Z",
		Stream: "raw-b", StreamLastSeq: 704, FirstSeq: 502, FinalSeq: 704, Rows: 3,
		EventIDsSHA256: hex.EncodeToString(digest[:]),
	}}
}

const forceSealKey = forceFolder + "_SEALED-ing-b.json"

func TestForceSealKeepsWatermarkAndIsIdempotent(t *testing.T) {
	store, request := forceFixture(t)
	result, err := Force(context.Background(), store, request)
	if err != nil || !result.Created || result.Key != forceSealKey {
		t.Fatalf("Force = %+v, %v", result, err)
	}
	var doc Document
	if err := json.Unmarshal(store.data[forceSealKey], &doc); err != nil {
		t.Fatal(err)
	}
	// The newest event time, not the hour end.
	if doc.Watermark != "2026-12-19T03:02:00.000Z" || doc.Rows != 3 || len(doc.Files) != 2 {
		t.Fatalf("seal = %+v", doc)
	}
	if doc.Closure == nil || doc.Closure.Reason != "ingest_stopped" || doc.Closure.FinalSeq != 704 || len(doc.Closure.Verified) != 2 {
		t.Fatalf("closure = %+v", doc.Closure)
	}
	stored, puts := string(store.data[forceSealKey]), store.puts
	again, err := Force(context.Background(), store, request)
	if err != nil || again.Created || store.puts != puts || string(store.data[forceSealKey]) != stored {
		t.Fatalf("rerun = %+v, %v, puts %d -> %d", again, err, puts, store.puts)
	}
}

func TestForceSealRejectsDifferentSeal(t *testing.T) {
	store, request := forceFixture(t)
	other := []byte(`{"files":[],"rows":0,"watermark":"2026-12-19T03:02:00.000Z","sealed_at":"2026-12-19T04:00:00.000Z"}`)
	store.data[forceSealKey] = other
	if _, err := Force(context.Background(), store, request); err == nil {
		t.Fatal("a different seal must fail")
	}
	if !bytes.Equal(store.data[forceSealKey], other) {
		t.Fatal("existing seal was replaced")
	}
}

func TestForceSealRejectsMismatch(t *testing.T) {
	first := forceFolder + "ing-b-502-600.parquet"
	for name, tc := range map[string]struct {
		change func(*testing.T, conditionalObjects, *ForceRequest)
		want   string
	}{
		"rows":      {func(_ *testing.T, _ conditionalObjects, r *ForceRequest) { r.Evidence.Rows = 4 }, "rows"},
		"event IDs": {func(_ *testing.T, _ conditionalObjects, r *ForceRequest) { r.Evidence.EventIDsSHA256 = "00" }, "event ID"},
		"first seq": {func(_ *testing.T, _ conditionalObjects, r *ForceRequest) { r.Evidence.FirstSeq = 501 }, "sequence"},
		"final seq": {func(_ *testing.T, _ conditionalObjects, r *ForceRequest) {
			r.Evidence.FinalSeq, r.Evidence.StreamLastSeq = 705, 705
		}, "sequence"},
		"beyond stream": {func(_ *testing.T, _ conditionalObjects, r *ForceRequest) { r.Evidence.StreamLastSeq = 703 }, "evidence"},
		"no epoch":      {func(_ *testing.T, _ conditionalObjects, r *ForceRequest) { r.Evidence.LeaseEpoch = 0 }, "evidence"},
		"stream":        {func(_ *testing.T, _ conditionalObjects, r *ForceRequest) { r.Evidence.Stream = "raw-a" }, "stream"},
		"hash":          {func(_ *testing.T, s conditionalObjects, _ *ForceRequest) { s.data[first] = append(s.data[first], 0) }, "hash"},
		"no parquet":    {func(_ *testing.T, s conditionalObjects, _ *ForceRequest) { delete(s.data, first) }, "without Parquet"},
		"no manifest":   {func(_ *testing.T, s conditionalObjects, _ *ForceRequest) { delete(s.data, pq.ManifestKey(first)) }, "without manifest"},
		"late file": {func(_ *testing.T, s conditionalObjects, _ *ForceRequest) {
			s.data[LatePrefix("", forceFolder)+"ing-b-705-705.parquet"] = nil
		}, "raw-late"},
		"no files": {func(_ *testing.T, s conditionalObjects, r *ForceRequest) { r.Owner = "other" }, "no files"},
	} {
		t.Run(name, func(t *testing.T) {
			store, request := forceFixture(t)
			tc.change(t, store, &request)
			_, err := Force(context.Background(), store, request)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
			for key := range store.data {
				if strings.Contains(key, "_SEALED-") {
					t.Fatalf("seal written: %s", key)
				}
			}
		})
	}
}

func itoa(n uint64) string { b, _ := json.Marshal(n); return string(b) }

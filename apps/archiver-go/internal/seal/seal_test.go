package seal

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
)

type memoryObjects struct {
	data map[string][]byte
	gets map[string]int
	puts int
}

func (m *memoryObjects) Put(_ context.Context, key string, body io.ReadSeeker, _ int64, _ string) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	m.data[key] = raw
	m.puts++
	return nil
}

func (m *memoryObjects) Get(_ context.Context, key string) (io.ReadCloser, error) {
	if m.gets == nil {
		m.gets = make(map[string]int)
	}
	m.gets[key]++
	return io.NopCloser(bytes.NewReader(m.data[key])), nil
}

func (m *memoryObjects) Exists(_ context.Context, key string) (bool, error) {
	_, ok := m.data[key]
	return ok, nil
}

func (m *memoryObjects) List(_ context.Context, prefix string) ([]string, error) {
	var out []string
	for key := range m.data {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	return out, nil
}

func TestSealWrittenAfterWatermark(t *testing.T) {
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	end := hour.Add(time.Hour + 10*time.Minute)
	if Eligible(hour, end, 10*time.Minute, false) || !Eligible(hour, end.Add(time.Millisecond), 10*time.Minute, false) {
		t.Fatal("JetStream seals only after the watermark exceeds hour end plus lateness")
	}
	if Eligible(hour, hour.Add(time.Hour), 10*time.Minute, true) || !Eligible(hour, hour.Add(2*time.Hour), 10*time.Minute, true) {
		t.Fatal("direct DB seals only through the last received hour allowed by the lateness window")
	}
}

func TestLoadTargetAndSealWithS3Prefix(t *testing.T) {
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	for _, keyPrefix := range []string{"site-a/", "raw/"} {
		store := &memoryObjects{data: make(map[string][]byte)}
		prefix := PrefixWith(keyPrefix, "solar", hour)
		wantPrefix := keyPrefix + "raw/profile=solar/dt=2026-11-23/hour=12/"
		if prefix != wantPrefix {
			t.Fatalf("PrefixWith = %q, want %q", prefix, wantPrefix)
		}
		parquetKey := prefix + "ing-1-1.parquet"
		seq := uint64(1)
		manifest := pq.Manifest{
			Version:       1,
			Source:        "jetstream",
			FirstSeq:      &seq,
			LastSeq:       &seq,
			Rows:          3,
			SchemaVersion: 1,
			SHA256:        "abc",
			MinTime:       hour.Format(pq.Stamp),
			MaxTime:       hour.Add(2 * time.Hour).Format(pq.Stamp),
		}
		rawManifest, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		store.data[parquetKey] = []byte("pq")
		store.data[pq.ManifestKey(parquetKey)] = rawManifest

		index, err := LoadWithPrefix(t.Context(), store, keyPrefix, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := index.Flush(t.Context(), "ing", time.Time{}, 10*time.Minute, false); err != nil {
			t.Fatal(err)
		}
		sealKey := prefix + "_SEALED-ing.json"
		var doc Document
		if err := json.Unmarshal(store.data[sealKey], &doc); err != nil {
			t.Fatalf("missing seal at %s: %v", sealKey, err)
		}
		if len(doc.Files) != 1 || doc.Files[0] != parquetKey {
			t.Fatalf("seal files = %v, want [%s]", doc.Files, parquetKey)
		}
		late := index.TargetPrefix(prefix, "ing")
		wantLate := keyPrefix + "raw-late/profile=solar/dt=2026-11-23/hour=12/"
		if late != wantLate {
			t.Fatalf("TargetPrefix = %q, want %q", late, wantLate)
		}
	}
}

func TestFlushManifestConflictKeepsExistingSeal(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	conflicted := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	other := conflicted.Add(time.Hour)
	seq := uint64(1)
	put := func(at time.Time, name string) {
		t.Helper()
		key := Prefix("solar", at) + name
		manifest := pq.Manifest{Version: 1, Source: "jetstream", FirstSeq: &seq, LastSeq: &seq, Rows: 1,
			SchemaVersion: 1, SHA256: "abc", MinTime: at.Format(pq.Stamp), MaxTime: at.Add(3 * time.Hour).Format(pq.Stamp)}
		raw, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		store.data[key] = []byte("pq")
		store.data[pq.ManifestKey(key)] = raw
	}
	put(conflicted, "a1-1-1.parquet")
	put(other, "a1-1-1.parquet")
	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	// Another writer sealed the hour first with a different file list.
	existing, err := json.Marshal(Document{Files: []string{"elsewhere.parquet"}, Rows: 7})
	if err != nil {
		t.Fatal(err)
	}
	sealKey := Prefix("solar", conflicted) + "_SEALED-a1.json"
	store.data[sealKey] = existing
	var conflicts []string
	index.OnConflict = func(_ context.Context, owner string) { conflicts = append(conflicts, owner) }

	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatalf("Flush returned %v, want nil", err)
	}
	if !bytes.Equal(store.data[sealKey], existing) {
		t.Fatal("existing seal was overwritten")
	}
	if h := index.Hours[hourKey{Prefix("solar", conflicted), "a1"}]; h == nil || !h.sealed {
		t.Fatal("conflicted hour is not marked sealed")
	}
	if len(conflicts) != 1 || conflicts[0] != "a1" {
		t.Fatalf("OnConflict calls = %v, want [a1]", conflicts)
	}
	var sealed Document
	if err := json.Unmarshal(store.data[Prefix("solar", other)+"_SEALED-a1.json"], &sealed); err != nil {
		t.Fatalf("other eligible hour was not sealed: %v", err)
	}
	if want := LatePrefix("", Prefix("solar", conflicted)); index.TargetPrefix(Prefix("solar", conflicted), "a1") != want {
		t.Fatalf("TargetPrefix after conflict = %q, want %q", index.TargetPrefix(Prefix("solar", conflicted), "a1"), want)
	}
	if h := index.Hours[hourKey{Prefix("solar", conflicted), "a1"}]; !h.cold || len(h.files) != 0 {
		t.Fatalf("conflicted hour cold=%v files=%d, want evicted", h.cold, len(h.files))
	}
	if _, ok := index.Refs[Prefix("solar", conflicted)+"a1-1-1.parquet"]; ok || len(index.Manifests[Prefix("solar", conflicted)]) != 0 {
		t.Fatal("conflicted hour refs or manifests were not evicted")
	}
}

func jsManifest(seq uint64, maxTime time.Time) pq.Manifest {
	return pq.Manifest{Version: 1, Source: "jetstream", FirstSeq: &seq, LastSeq: &seq, Rows: 1, SchemaVersion: 1,
		SHA256: "abc", MinTime: maxTime.Format(pq.Stamp), MaxTime: maxTime.Format(pq.Stamp)}
}

func putFile(t *testing.T, store *memoryObjects, key string, manifest pq.Manifest) {
	t.Helper()
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	store.data[key] = []byte("pq")
	store.data[pq.ManifestKey(key)] = raw
}

func putSeal(t *testing.T, store *memoryObjects, prefix, owner string, watermark time.Time) {
	t.Helper()
	raw, err := json.Marshal(Document{Rows: 1, Watermark: watermark.Format(pq.Stamp)})
	if err != nil {
		t.Fatal(err)
	}
	store.data[prefix+"_SEALED-"+owner+".json"] = raw
}

func TestLoadSkipsManifestsOfSealedHours(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	sealed := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	open := sealed.Add(2 * time.Hour)
	h, h2 := Prefix("solar", sealed), Prefix("solar", open)
	for seq := range uint64(3) {
		putFile(t, store, h+fmt.Sprintf("a1-%d-%d.parquet", seq+1, seq+1), jsManifest(seq+1, sealed.Add(30*time.Minute)))
	}
	putFile(t, store, h2+"a1-4-4.parquet", jsManifest(4, open.Add(5*time.Minute)))
	sealWatermark := open.Add(20 * time.Minute)
	putSeal(t, store, h, "a1", sealWatermark)

	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	for key, n := range store.gets {
		if strings.HasPrefix(key, h) && strings.HasSuffix(key, ".manifest.json") {
			t.Fatalf("sealed hour manifest %s read %d times, want 0", key, n)
		}
	}
	if store.gets[h2+"a1-4-4.manifest.json"] != 1 {
		t.Fatal("open hour manifest was not read")
	}
	if got, want := index.TargetPrefix(h, "a1"), LatePrefix("", h); got != want {
		t.Fatalf("TargetPrefix = %q, want %q", got, want)
	}
	if !index.watermark["a1"].Equal(sealWatermark) {
		t.Fatalf("watermark = %s, want seal watermark %s", index.watermark["a1"], sealWatermark)
	}
}

func TestLoadSealedOwnerIsolation(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	at := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	h := Prefix("solar", at)
	putFile(t, store, h+"a1-1-1.parquet", jsManifest(1, at.Add(3*time.Hour)))
	putFile(t, store, h+"a2-1-1.parquet", jsManifest(1, at.Add(3*time.Hour)))
	putSeal(t, store, h, "a1", at.Add(3*time.Hour))

	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if store.gets[h+"a1-1-1.manifest.json"] != 0 || store.gets[h+"a2-1-1.manifest.json"] != 1 {
		t.Fatalf("manifest gets = %v, want only a2 read", store.gets)
	}
	if err := index.Flush(t.Context(), "a2", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	var doc Document
	if err := json.Unmarshal(store.data[h+"_SEALED-a2.json"], &doc); err != nil || len(doc.Files) != 1 || doc.Files[0] != h+"a2-1-1.parquet" {
		t.Fatalf("a2 seal = %+v (%v), want [%sa2-1-1.parquet]", doc, err, h)
	}
}

func TestLoadSkipsLateManifestsOfSealedHour(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	at := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	h := Prefix("solar", at)
	late := LatePrefix("", h) + "a1-5-5.parquet"
	putFile(t, store, late, jsManifest(5, at.Add(30*time.Minute)))
	putSeal(t, store, h, "a1", at.Add(2*time.Hour))

	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := store.gets[pq.ManifestKey(late)]; n != 0 {
		t.Fatalf("late manifest of a sealed hour read %d times, want 0", n)
	}
	if len(index.Manifests) != 0 || len(index.Refs) != 0 {
		t.Fatalf("manifests=%v refs=%v, want none loaded", index.Manifests, index.Refs)
	}
}

func TestFlushEvictsSealedHour(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	at := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	h := Prefix("solar", at)
	putFile(t, store, h+"a1-1-1.parquet", jsManifest(1, at.Add(3*time.Hour)))
	putFile(t, store, LatePrefix("", h)+"a1-2-2.parquet", jsManifest(2, at.Add(30*time.Minute)))
	putFile(t, store, h+"a2-1-1.parquet", jsManifest(1, at.Add(30*time.Minute)))
	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.data[h+"_SEALED-a1.json"]; !ok {
		t.Fatal("hour was not sealed")
	}
	if a1 := index.Hours[hourKey{h, "a1"}]; !a1.cold || len(a1.files) != 0 {
		t.Fatalf("sealed hour cold=%v files=%d, want evicted", a1.cold, len(a1.files))
	}
	for _, key := range []string{h + "a1-1-1.parquet", LatePrefix("", h) + "a1-2-2.parquet"} {
		folder, _, _ := split(key)
		if _, ok := index.Refs[key]; ok {
			t.Fatalf("ref %s was not evicted", key)
		}
		if _, ok := index.Manifests[folder][key]; ok {
			t.Fatalf("manifest %s was not evicted", key)
		}
	}
	if _, ok := index.Manifests[h][h+"a2-1-1.parquet"]; !ok || len(index.Hours[hourKey{h, "a2"}].files) != 1 {
		t.Fatal("other owner's open hour was changed")
	}
	if _, ok := index.Refs[h+"a2-1-1.parquet"]; !ok {
		t.Fatal("other owner's ref was evicted")
	}
	puts := store.puts
	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if store.puts != puts {
		t.Fatalf("second Flush made %d puts, want 0", store.puts-puts)
	}
}

func TestWarmRestoresManifests(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	at := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	h := Prefix("solar", at)
	raw, late := h+"a1-1-1.parquet", LatePrefix("", h)+"a1-2-2.parquet"
	putFile(t, store, raw, jsManifest(1, at.Add(30*time.Minute)))
	putFile(t, store, late, jsManifest(2, at.Add(40*time.Minute)))
	putFile(t, store, h+"a2-1-1.parquet", jsManifest(1, at.Add(30*time.Minute)))
	putSeal(t, store, h, "a1", at.Add(2*time.Hour))
	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := index.Warm(t.Context(), h, "a1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := index.Manifests[h][raw]; !ok {
		t.Fatal("Warm did not restore the raw manifest")
	}
	if _, ok := index.Manifests[LatePrefix("", h)][late]; !ok {
		t.Fatal("Warm did not restore the late manifest")
	}
	if store.gets[h+"a2-1-1.manifest.json"] != 1 {
		t.Fatal("Warm read another owner's manifest")
	}
	gets := maps.Clone(store.gets)
	if err := index.Warm(t.Context(), h, "a1"); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(gets, store.gets) {
		t.Fatalf("second Warm made GETs: %v, before %v", store.gets, gets)
	}
	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if index.Hours[hourKey{h, "a1"}].cold {
		t.Fatal("recently warmed hour was evicted before evictIdle")
	}
	index.Hours[hourKey{h, "a1"}].used = time.Now().Add(-evictIdle - time.Second)
	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if !index.Hours[hourKey{h, "a1"}].cold || len(index.Manifests[h]) != 1 || index.Manifests[LatePrefix("", h)] != nil {
		t.Fatalf("idle hour not evicted: manifests=%v", index.Manifests)
	}
}

func TestRecordIntoSealedHourKeepsFilesEmpty(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	at := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	h := Prefix("solar", at)
	putFile(t, store, h+"a1-1-1.parquet", jsManifest(1, at.Add(3*time.Hour)))
	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := index.Flush(t.Context(), "a1", time.Time{}, 10*time.Minute, false); err != nil {
		t.Fatal(err)
	}
	if err := index.Record(pq.Ref{Key: h + "a1-2-2.parquet", Rows: 1}, jsManifest(2, at.Add(time.Minute)), "a1"); err != nil {
		t.Fatal(err)
	}
	if n := len(index.Hours[hourKey{h, "a1"}].files); n != 0 {
		t.Fatalf("sealed hour files = %d, want 0", n)
	}
}

func TestLoadDirectDBSealedHour(t *testing.T) {
	store := &memoryObjects{data: make(map[string][]byte)}
	at := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	h := Prefix("solar", at)
	partition := "raw_events_2026112312"
	file := h + "db-" + partition + ".parquet"
	putFile(t, store, file, pq.Manifest{Version: 1, Source: "direct-db", Partition: &partition, Rows: 1,
		SHA256: "abc", MinTime: at.Format(pq.Stamp), MaxTime: at.Add(time.Minute).Format(pq.Stamp)})
	putSeal(t, store, h, "db", at.Add(2*time.Hour))
	index, err := LoadWithPrefix(t.Context(), store, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := store.gets[pq.ManifestKey(file)]; n != 0 {
		t.Fatalf("direct-db manifest of a sealed hour read %d times, want 0", n)
	}
	next := h + "db-raw_events_2026112313.parquet"
	if got, want := index.Target(next, "db"), LatePrefix("", h)+"db-raw_events_2026112313.parquet"; got != want {
		t.Fatalf("Target = %q, want %q", got, want)
	}
}

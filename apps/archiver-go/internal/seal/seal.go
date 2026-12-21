package seal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
)

func Eligible(hour, watermark time.Time, lateness time.Duration, direct bool) bool {
	delay := lateness
	if direct {
		delay = (lateness / time.Hour) * time.Hour
		if lateness%time.Hour != 0 {
			delay += time.Hour
		}
		return !watermark.Before(hour.Add(time.Hour).Add(delay))
	}
	return watermark.After(hour.Add(time.Hour).Add(delay))
}

func Prefix(profile string, ts time.Time) string {
	return PrefixWith("", profile, ts)
}

func PrefixWith(keyPrefix, profile string, ts time.Time) string {
	return s3x.NormalizePrefix(keyPrefix) + "raw/profile=" + profile + "/dt=" + ts.UTC().Format("2006-01-02") + "/hour=" + ts.UTC().Format("15") + "/"
}

func LatePrefix(keyPrefix, prefix string) string {
	normalized := s3x.NormalizePrefix(keyPrefix)
	rel := strings.TrimPrefix(prefix, normalized)
	return normalized + "raw-late/" + strings.TrimPrefix(rel, "raw/")
}

type hourKey struct {
	prefix, owner string
}
type hour struct {
	time   time.Time
	files  map[string]pq.Ref
	sealed bool
	// cold means the hour is sealed and its manifests and refs are not in
	// memory; Warm loads them again.
	cold bool
	used time.Time
}

// evictIdle is how long a warmed sealed hour stays in memory after its last Warm.
const evictIdle = 10 * time.Minute

type Index struct {
	Store     pq.Objects
	KeyPrefix string
	Hours     map[hourKey]*hour
	Refs      map[string]pq.Ref
	Manifests map[string]map[string]pq.Manifest
	Orphans   map[string]map[string]struct{}
	watermark map[string]time.Time
	// streams holds the JetStream streams of each owner's recorded files.
	streams map[string]map[string]struct{}
	include func(pq.Manifest) bool
	// OnConflict is called with the owner when an existing seal differs.
	OnConflict func(context.Context, string)
	// OnSeal is called with the owner and the outcome of each seal attempt:
	// "ok", "conflict" or "error".
	OnSeal func(ctx context.Context, owner, result string)
}

type Document struct {
	Files     []string `json:"files"`
	Rows      int64    `json:"rows"`
	Watermark string   `json:"watermark"`
	SealedAt  string   `json:"sealed_at"`
	// Closure is set only by Force: the evidence that sealed an hour before
	// its watermark reached the hour end.
	Closure      *Closure      `json:"closure,omitempty"`
	OwnerClosure *OwnerClosure `json:"owner_closure,omitempty"`
}

// OwnerClosure records the archived receive-time progress used to close one
// quiet Site A writer. Its event-time watermark is stored separately.
type OwnerClosure struct {
	Version                 int               `json:"version"`
	Owner                   string            `json:"owner"`
	ReceiveGraceFloor       string            `json:"receive_grace_floor"`
	LatenessMs              int64             `json:"lateness_ms"`
	GraceMs                 int64             `json:"grace_ms"`
	ArchivedThroughByStream map[string]string `json:"archived_through_by_stream"`
}

func LoadWithPrefix(ctx context.Context, store pq.Objects, keyPrefix string, include func(pq.Manifest) bool) (*Index, error) {
	keyPrefix = s3x.NormalizePrefix(keyPrefix)
	index := &Index{
		Store: store, KeyPrefix: keyPrefix, Hours: make(map[hourKey]*hour), Refs: make(map[string]pq.Ref),
		Manifests: make(map[string]map[string]pq.Manifest), Orphans: make(map[string]map[string]struct{}),
		watermark: make(map[string]time.Time), streams: make(map[string]map[string]struct{}), include: include,
	}
	var lists [2][]string
	listed := make(map[string]bool)
	for n, prefix := range []string{keyPrefix + "raw/", keyPrefix + "raw-late/"} {
		keys, err := store.List(ctx, prefix)
		if err != nil {
			return nil, err
		}
		lists[n] = keys
		for _, key := range keys {
			listed[key] = true
		}
	}
	// Mark sealed hours first: List order may put file keys before the seal.
	newest := make(map[string]hourKey)
	for _, key := range lists[0] {
		folder, name, ok := split(key)
		owner, sealed := strings.CutPrefix(name, "_SEALED-")
		owner, isJSON := strings.CutSuffix(owner, ".json")
		if !ok || !sealed || !isJSON {
			continue
		}
		h, err := index.hour(folder, owner)
		if err != nil {
			return nil, err
		}
		h.sealed, h.cold = true, true
		if last, ok := newest[owner]; !ok || h.time.After(index.Hours[last].time) {
			newest[owner] = hourKey{folder, owner}
		}
	}
	for _, key := range slices.Concat(lists[0], lists[1]) {
		folder, name, ok := split(key)
		if !ok {
			continue
		}
		switch {
		case strings.HasSuffix(name, ".parquet") && !listed[pq.ManifestKey(key)]:
			if index.Orphans[folder] == nil {
				index.Orphans[folder] = make(map[string]struct{})
			}
			index.Orphans[folder][key] = struct{}{}
		case strings.HasSuffix(name, ".manifest.json"):
			refKey := strings.TrimSuffix(key, ".manifest.json") + ".parquet"
			if !listed[refKey] {
				continue
			}
			if owner, ok := manifestOwner(name); ok {
				if h := index.Hours[hourKey{index.rawFolder(folder), owner}]; h != nil && h.cold {
					continue
				}
			}
			var manifest pq.Manifest
			if err := pq.ReadJSON(ctx, store, key, &manifest); err != nil {
				return nil, err
			}
			if include != nil && !include(manifest) {
				continue
			}
			owner := "db"
			if manifest.Source == "jetstream" {
				if manifest.FirstSeq == nil || manifest.LastSeq == nil {
					return nil, errors.New("invalid JetStream manifest bounds")
				}
				owner = strings.TrimSuffix(name, fmt.Sprintf("-%d-%d.manifest.json", *manifest.FirstSeq, *manifest.LastSeq))
			}
			ref := pq.Ref{Key: refKey, Rows: manifest.Rows, SHA256: manifest.SHA256}
			if err := index.Record(ref, manifest, owner); err != nil {
				return nil, err
			}
		}
	}
	// Restore each owner's watermark from its newest seal: the manifests of
	// cold hours are not read, and the seal watermark never exceeds the
	// watermark held before the restart.
	for owner, key := range newest {
		body, err := store.Get(ctx, key.prefix+"_SEALED-"+owner+".json")
		if err != nil {
			return nil, err
		}
		var doc Document
		err = json.NewDecoder(body).Decode(&doc)
		_ = body.Close()
		var watermark time.Time
		if err == nil {
			watermark, err = time.Parse(pq.Stamp, doc.Watermark)
		}
		if err != nil {
			slog.WarnContext(ctx, "Seal watermark unreadable; skipped", "key", key.prefix+"_SEALED-"+owner+".json", "error", err)
			continue
		}
		if watermark.After(index.watermark[owner]) {
			index.watermark[owner] = watermark
		}
	}
	return index, nil
}

var jetstreamManifest = regexp.MustCompile(`^(.+)-\d+-\d+\.manifest\.json$`)

// manifestOwner derives the owner from a manifest file name: the ingest ID
// for JetStream files and "db" for direct-db partition files. A JetStream
// ingest whose ID is "db" shares the direct-db owner, as its seal key does.
func manifestOwner(name string) (string, bool) {
	if match := jetstreamManifest.FindStringSubmatch(name); match != nil {
		return match[1], true
	}
	if strings.HasPrefix(name, "db-") && strings.HasSuffix(name, ".manifest.json") {
		return "db", true
	}
	return "", false
}

// rawFolder maps a raw-late/ folder to its raw/ folder; it inverts LatePrefix.
func (i *Index) rawFolder(folder string) string {
	if rel, ok := strings.CutPrefix(strings.TrimPrefix(folder, i.KeyPrefix), "raw-late/"); ok {
		return i.KeyPrefix + "raw/" + rel
	}
	return folder
}

func split(key string) (string, string, bool) {
	index := strings.LastIndexByte(key, '/')
	if index < 0 {
		return "", "", false
	}
	return key[:index+1], key[index+1:], true
}

func (i *Index) hour(prefix, owner string) (*hour, error) {
	key := hourKey{prefix, owner}
	if h := i.Hours[key]; h != nil {
		return h, nil
	}
	rel := strings.TrimPrefix(prefix, i.KeyPrefix)
	components := strings.Split(strings.TrimSuffix(rel, "/"), "/")
	if len(components) != 4 || components[0] != "raw" {
		return nil, errors.New("invalid archive prefix")
	}
	ts, err := time.Parse("dt=2006-01-02/hour=15", components[2]+"/"+components[3])
	if err != nil {
		return nil, err
	}
	h := &hour{time: ts, files: make(map[string]pq.Ref)}
	i.Hours[key] = h
	return h, nil
}

func (i *Index) Target(key, owner string) string {
	if _, exists := i.Refs[key]; exists {
		return key
	}
	prefix, _, _ := split(key)
	return i.TargetPrefix(prefix, owner) + strings.TrimPrefix(key, prefix)
}

func (i *Index) TargetPrefix(prefix, owner string) string {
	if h := i.Hours[hourKey{prefix, owner}]; h != nil && h.sealed {
		return LatePrefix(i.KeyPrefix, prefix)
	}
	return prefix
}

func (i *Index) Record(ref pq.Ref, manifest pq.Manifest, owner string) error {
	maxTime, err := time.Parse(pq.Stamp, manifest.MaxTime)
	if err != nil {
		return err
	}
	if maxTime.After(i.watermark[owner]) {
		i.watermark[owner] = maxTime
	}
	i.Refs[ref.Key] = ref
	prefix, _, _ := split(ref.Key)
	if manifest.Source == "jetstream" {
		if manifest.Stream != nil {
			if i.streams[owner] == nil {
				i.streams[owner] = make(map[string]struct{})
			}
			i.streams[owner][*manifest.Stream] = struct{}{}
		}
		if i.Manifests[prefix] == nil {
			i.Manifests[prefix] = make(map[string]pq.Manifest)
		}
		i.Manifests[prefix][ref.Key] = manifest
		delete(i.Orphans[prefix], ref.Key)
	}
	if strings.HasPrefix(strings.TrimPrefix(ref.Key, i.KeyPrefix), "raw/") {
		h, err := i.hour(prefix, owner)
		if err != nil {
			return err
		}
		if !h.sealed {
			h.files[ref.Key] = ref
		}
	}
	return nil
}

// Warm loads the raw and raw-late manifests of a cold (sealed and evicted)
// hour, so that coverage checks see them again.
func (i *Index) Warm(ctx context.Context, prefix, owner string) error {
	h := i.Hours[hourKey{prefix, owner}]
	if h == nil {
		return nil
	}
	if h.cold {
		if err := i.load(ctx, prefix, owner); err != nil {
			return err
		}
		h.cold = false
	}
	h.used = time.Now()
	return nil
}

// load records the owner's stored files of an hour and of its raw-late/ folder.
func (i *Index) load(ctx context.Context, prefix, owner string) error {
	for _, p := range []string{prefix, LatePrefix(i.KeyPrefix, prefix)} {
		keys, err := i.Store.List(ctx, p)
		if err != nil {
			return err
		}
		listed := make(map[string]bool, len(keys))
		for _, key := range keys {
			listed[key] = true
		}
		for _, key := range keys {
			folder, name, _ := split(key)
			refKey := strings.TrimSuffix(key, ".manifest.json") + ".parquet"
			if o, ok := manifestOwner(name); folder != p || !ok || o != owner || !listed[refKey] {
				continue
			}
			var manifest pq.Manifest
			if err := pq.ReadJSON(ctx, i.Store, key, &manifest); err != nil {
				return err
			}
			if i.include != nil && !i.include(manifest) {
				continue
			}
			if err := i.Record(pq.Ref{Key: refKey, Rows: manifest.Rows, SHA256: manifest.SHA256}, manifest, owner); err != nil {
				return err
			}
		}
	}
	return nil
}

// evict drops the files, refs and manifests of a sealed hour's owner from
// memory. The hour entry stays, so TargetPrefix still routes to raw-late/.
func (i *Index) evict(key hourKey) {
	h := i.Hours[key]
	for file := range h.files {
		delete(i.Refs, file)
		delete(i.Manifests[key.prefix], file)
	}
	h.files = nil
	late := LatePrefix(i.KeyPrefix, key.prefix)
	owned := func(file string) bool {
		folder, name, _ := split(pq.ManifestKey(file))
		owner, ok := manifestOwner(name)
		return ok && owner == key.owner && (folder == key.prefix || folder == late)
	}
	for _, p := range []string{key.prefix, late} {
		maps.DeleteFunc(i.Manifests[p], func(file string, _ pq.Manifest) bool { return owned(file) })
		if len(i.Manifests[p]) == 0 {
			delete(i.Manifests, p)
		}
	}
	maps.DeleteFunc(i.Refs, func(file string, _ pq.Ref) bool { return owned(file) })
	h.cold = true
}

func (i *Index) reportSeal(ctx context.Context, owner, result string) {
	if i.OnSeal != nil {
		i.OnSeal(ctx, owner, result)
	}
}

func (i *Index) Flush(ctx context.Context, owner string, watermark time.Time, lateness time.Duration, direct bool) error {
	if !direct {
		watermark = i.watermark[owner]
	}
	for key, h := range i.Hours {
		if key.owner != owner || h.sealed || len(h.files) == 0 || !Eligible(h.time, watermark, lateness, direct) {
			continue
		}
		if err := i.sealHour(ctx, key, h, watermark, "Hour sealed", nil); err != nil {
			return err
		}
	}
	for key, h := range i.Hours {
		if key.owner == owner && h.sealed && !h.cold && time.Since(h.used) > evictIdle {
			i.evict(key)
		}
	}
	return nil
}

func (i *Index) sealHour(ctx context.Context, key hourKey, h *hour, watermark time.Time, message string, ownerClosure *OwnerClosure) error {
	files := slices.Sorted(maps.Keys(h.files))
	var rows int64
	for _, file := range files {
		rows += h.files[file].Rows
	}
	doc := Document{Files: files, Rows: rows, Watermark: watermark.UTC().Format(pq.Stamp),
		SealedAt: time.Now().UTC().Format(pq.Stamp), OwnerClosure: ownerClosure}
	sealKey := key.prefix + "_SEALED-" + key.owner + ".json"
	_, err := pq.PutJSON(ctx, i.Store, sealKey, &doc, func(existing Document) bool {
		return existing.Rows == doc.Rows && existing.Watermark == doc.Watermark && slices.Equal(existing.Files, doc.Files)
	})
	if errors.Is(err, pq.ErrManifestConflict) {
		// The stored seal is canonical: readers may already rely on it.
		// Keep it and route later data for this hour to raw-late/.
		h.sealed = true
		var missing []string
		var existing Document
		if pq.ReadJSON(ctx, i.Store, sealKey, &existing) == nil {
			for _, file := range files {
				if !slices.Contains(existing.Files, file) {
					missing = append(missing, file)
				}
			}
		}
		slog.ErrorContext(ctx, "Seal manifest conflict; existing seal kept", "key", sealKey, "missing_files", missing)
		if i.OnConflict != nil {
			i.OnConflict(ctx, key.owner)
		}
		i.reportSeal(ctx, key.owner, "conflict")
		i.evict(key)
		return nil
	}
	if err != nil {
		i.reportSeal(ctx, key.owner, "error")
		return err
	}
	slog.InfoContext(ctx, message, "key", sealKey, "files", len(files), "rows", rows)
	i.reportSeal(ctx, key.owner, "ok")
	h.sealed = true
	i.evict(key)
	return nil
}

// SealStale seals the open hours of owners that can no longer add data, such
// as a replaced ingest pod. progress holds, for each stream this process
// consumes, a receive time up to which the stream is archived. received holds
// the newest receive time archived per owner; since is the floor for it, so a
// restart gives every owner the full grace. An owner is stale when its
// newest event and receive times are more than lateness+grace behind progress
// on every stream it wrote. An owner of any other stream is left alone: its
// own archiver sees whether it is alive.
func (i *Index) SealStale(ctx context.Context, progress, received map[string]time.Time,
	since time.Time, lateness, grace time.Duration) error {
	for key, h := range i.Hours {
		if h.sealed || len(h.files) == 0 {
			continue
		}
		var reached time.Time
		for stream := range i.streams[key.owner] {
			at, consumed := progress[stream]
			if !consumed {
				reached = time.Time{}
				break
			}
			if reached.IsZero() || at.Before(reached) {
				reached = at
			}
		}
		if reached.IsZero() {
			continue
		}
		// Redeliveries after a restart may carry old receive times.
		last := received[key.owner]
		if since.After(last) {
			last = since
		}
		silent := reached.Add(-lateness - grace)
		stale := func() bool { return i.watermark[key.owner].Before(silent) && last.Before(silent) }
		if !stale() || !Eligible(h.time, reached.Add(-grace), lateness, false) {
			continue
		}
		// Another process on the same consumer, such as the pod a rollout
		// replaces, may have written files after this index was loaded.
		if err := i.load(ctx, key.prefix, key.owner); err != nil {
			return err
		}
		if !stale() {
			continue
		}
		// The seal records the owner's actual event-time watermark. A new
		// stream discovered on reload must also meet the grace boundary.
		watermark := i.watermark[key.owner]
		var closure *OwnerClosure
		if watermark.Before(h.time.Add(time.Hour)) &&
			(strings.HasPrefix(key.prefix, "jammy-a/raw/") || strings.HasPrefix(key.prefix, "jammy-meter/jammy-a/raw/")) {
			through := make(map[string]string, len(i.streams[key.owner]))
			for stream := range i.streams[key.owner] {
				at := progress[stream]
				if (stream != "raw-a1" && stream != "raw-a2") || at.Before(reached) {
					break
				}
				through[stream] = at.UTC().Format(pq.Stamp)
			}
			if len(through) == 0 || len(through) != len(i.streams[key.owner]) {
				continue
			}
			closure = &OwnerClosure{Version: 1, Owner: key.owner, ReceiveGraceFloor: last.UTC().Format(pq.Stamp),
				LatenessMs: lateness.Milliseconds(), GraceMs: grace.Milliseconds(), ArchivedThroughByStream: through}
		}
		if err := i.sealHour(ctx, key, h, watermark, "Stale owner hour sealed", closure); err != nil {
			return err
		}
	}
	return nil
}

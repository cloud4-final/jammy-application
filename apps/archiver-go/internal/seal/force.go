package seal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
	"github.com/parquet-go/parquet-go"
)

// ForceStore is the archive storage that Force needs.
type ForceStore interface {
	pq.Objects
	PutIfAbsent(context.Context, string, []byte) (bool, error)
}

// Evidence is what the operator fixed on the source side after ingest stopped.
// The stored files of the hour must agree with it.
type Evidence struct {
	FailbackID    string `json:"failback_id"`
	LeaseEpoch    int64  `json:"lease_epoch"`
	IngestGoneAt  string `json:"ingest_gone_at"`
	Stream        string `json:"stream"`
	StreamLastSeq uint64 `json:"stream_last_seq"`
	// FirstSeq, FinalSeq, Rows and EventIDsSHA256 describe this owner,
	// profile and hour only.
	FirstSeq uint64 `json:"first_seq"`
	FinalSeq uint64 `json:"final_seq"`
	Rows     int64  `json:"rows"`
	// EventIDsSHA256 is the SHA-256 of the event IDs in byte order, one per
	// line, each line ending in "\n".
	EventIDsSHA256 string `json:"event_ids_sha256"`
}

func (e Evidence) validate() error {
	if _, err := time.Parse(time.RFC3339, e.IngestGoneAt); err != nil {
		return fmt.Errorf("invalid evidence ingest_gone_at: %w", err)
	}
	if e.FailbackID == "" || e.LeaseEpoch <= 0 || e.Stream == "" || e.FirstSeq == 0 || e.FinalSeq < e.FirstSeq ||
		e.StreamLastSeq < e.FinalSeq || e.Rows <= 0 || e.EventIDsSHA256 == "" {
		return errors.New("incomplete or inconsistent evidence")
	}
	return nil
}

// Closure records why an hour was sealed and what was verified.
type Closure struct {
	Reason string `json:"reason"`
	Evidence
	Verified []pq.Ref `json:"verified_files"`
}

// ForceRequest names one seal: the hour of one profile and one ingest owner.
type ForceRequest struct {
	Profile, Owner string
	Hour           time.Time
	KeyPrefix      string
	Evidence       Evidence
}

type ForceResult struct {
	Key string `json:"key"`
	// Created is false when the same seal was already stored.
	Created   bool   `json:"created"`
	Files     int    `json:"files"`
	Rows      int64  `json:"rows"`
	Watermark string `json:"watermark"`
}

// Force seals the last hour of an ingest owner that stopped. It verifies every
// stored file against its manifest and the evidence, keeps the newest event
// time as the watermark, and writes the seal only if none exists. The archiver
// of the owner must not run at the same time.
func Force(ctx context.Context, store ForceStore, request ForceRequest) (ForceResult, error) {
	var result ForceResult
	evidence := request.Evidence
	if err := evidence.validate(); err != nil {
		return result, err
	}
	if request.Profile == "" || request.Owner == "" || !request.Hour.Equal(request.Hour.Truncate(time.Hour)) {
		return result, errors.New("profile, owner and a whole hour are required")
	}
	prefix := PrefixWith(request.KeyPrefix, request.Profile, request.Hour)
	result.Key = prefix + "_SEALED-" + request.Owner + ".json"

	keys, err := store.List(ctx, prefix)
	if err != nil {
		return result, err
	}
	slices.Sort(keys)
	owned := func(folder, key string) bool {
		name := strings.TrimPrefix(key, folder)
		if strings.HasSuffix(name, ".parquet") {
			name = pq.ManifestKey(name)
		}
		owner, ok := manifestOwner(name)
		return ok && owner == request.Owner
	}
	var files []string
	var verified []pq.Ref
	var ids []string
	var first, last uint64
	var newest int64
	for _, key := range keys {
		if !owned(prefix, key) {
			continue
		}
		if strings.HasSuffix(key, ".parquet") {
			if !slices.Contains(keys, pq.ManifestKey(key)) {
				return result, fmt.Errorf("parquet without manifest: %s", key)
			}
			continue
		}
		file := strings.TrimSuffix(key, ".manifest.json") + ".parquet"
		if !slices.Contains(keys, file) {
			return result, fmt.Errorf("manifest without Parquet: %s", key)
		}
		var manifest pq.Manifest
		if err := pq.ReadJSON(ctx, store, key, &manifest); err != nil {
			return result, fmt.Errorf("read manifest %s: %w", key, err)
		}
		if manifest.Source != "jetstream" || manifest.Stream == nil || *manifest.Stream != evidence.Stream {
			return result, fmt.Errorf("manifest stream differs from evidence: %s", key)
		}
		if manifest.FirstSeq == nil || manifest.LastSeq == nil ||
			file != fmt.Sprintf("%s%s-%d-%d.parquet", prefix, request.Owner, *manifest.FirstSeq, *manifest.LastSeq) {
			return result, fmt.Errorf("manifest sequence bounds differ from file name: %s", key)
		}
		rows, err := readRows(ctx, store, file, manifest.SHA256)
		if err != nil {
			return result, err
		}
		if int64(len(rows)) != manifest.Rows {
			return result, fmt.Errorf("parquet rows %d differ from manifest rows %d: %s", len(rows), manifest.Rows, file)
		}
		for _, row := range rows {
			if row.IngestID != request.Owner || row.Profile != request.Profile ||
				!time.UnixMilli(row.EventTime).UTC().Truncate(time.Hour).Equal(request.Hour) {
				return result, fmt.Errorf("parquet row outside owner, profile or hour: %s", file)
			}
			ids = append(ids, row.EventID)
			newest = max(newest, row.EventTime)
		}
		if first == 0 || *manifest.FirstSeq < first {
			first = *manifest.FirstSeq
		}
		last = max(last, *manifest.LastSeq)
		files = append(files, file)
		verified = append(verified, pq.Ref{Key: file, Rows: manifest.Rows, SHA256: manifest.SHA256})
	}
	if len(files) == 0 {
		return result, fmt.Errorf("no files for owner %s under %s", request.Owner, prefix)
	}
	if first != evidence.FirstSeq || last != evidence.FinalSeq {
		return result, fmt.Errorf("stored sequence %d-%d differs from evidence %d-%d", first, last, evidence.FirstSeq, evidence.FinalSeq)
	}
	if int64(len(ids)) != evidence.Rows {
		return result, fmt.Errorf("stored rows %d differ from evidence rows %d", len(ids), evidence.Rows)
	}
	slices.Sort(ids)
	digest := sha256.Sum256([]byte(strings.Join(ids, "\n") + "\n"))
	if got := hex.EncodeToString(digest[:]); got != evidence.EventIDsSHA256 {
		return result, fmt.Errorf("stored event ID digest %s differs from evidence", got)
	}

	doc := Document{Files: files, Rows: evidence.Rows, Watermark: time.UnixMilli(newest).UTC().Format(pq.Stamp),
		SealedAt: time.Now().UTC().Format(pq.Stamp),
		Closure:  &Closure{Reason: "ingest_stopped", Evidence: evidence, Verified: verified}}
	result.Files, result.Rows, result.Watermark = len(files), doc.Rows, doc.Watermark

	exists, err := store.Exists(ctx, result.Key)
	if err != nil {
		return result, err
	}
	if !exists {
		// Files in raw-late/ without a seal mean another process sealed or
		// routed this hour. After our own seal they are expected.
		latePrefix := LatePrefix(s3x.NormalizePrefix(request.KeyPrefix), prefix)
		late, err := store.List(ctx, latePrefix)
		if err != nil {
			return result, err
		}
		for _, key := range late {
			if owned(latePrefix, key) {
				return result, fmt.Errorf("unsealed hour has a raw-late file: %s", key)
			}
		}
		data, err := json.Marshal(doc)
		if err != nil {
			return result, err
		}
		if result.Created, err = store.PutIfAbsent(ctx, result.Key, data); err != nil || result.Created {
			return result, err
		}
	}
	var existing Document
	if err := pq.ReadJSON(ctx, store, result.Key, &existing); err != nil {
		return result, err
	}
	existing.SealedAt = doc.SealedAt
	if !reflect.DeepEqual(existing, doc) {
		return result, fmt.Errorf("%w for %s", pq.ErrManifestConflict, result.Key)
	}
	return result, nil
}

func readRows(ctx context.Context, store pq.Objects, key, hash string) ([]pq.Row, error) {
	body, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	if digest := sha256.Sum256(data); hex.EncodeToString(digest[:]) != hash {
		return nil, fmt.Errorf("parquet hash differs from manifest: %s", key)
	}
	rows, err := parquet.Read[pq.Row](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	return rows, nil
}

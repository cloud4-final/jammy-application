package sourcejs

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/seal"
)

func (a *Archiver) covered(ctx context.Context, key group, seq uint64) (bool, error) {
	for _, prefix := range []string{key.prefix, seal.LatePrefix(a.KeyPrefix, key.prefix)} {
		for object, m := range a.index.Manifests[prefix] {
			if m.Stream != nil && *m.Stream == key.stream && m.SchemaVersion == key.version && contains(m, seq) {
				if _, _, ok := bounds(object, prefix, key.ingest); ok {
					return true, nil
				}
			}
		}
		for object := range a.index.Orphans[prefix] {
			first, last, ok := bounds(object, prefix, key.ingest)
			if !ok || seq < first || seq > last {
				continue
			}
			m, recovered, err := a.recoverOrphan(ctx, prefix, object, key.ingest)
			if err != nil {
				return false, err
			}
			if recovered && m.Stream != nil && *m.Stream == key.stream && m.SchemaVersion == key.version && contains(m, seq) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (a *Archiver) recoverOrphan(ctx context.Context, prefix, object, ingest string) (pq.Manifest, bool, error) {
	m, err := a.Archive.Inspect(ctx, object)
	if err != nil {
		return pq.Manifest{}, false, err
	}
	if m.Stream == nil || len(m.SequenceRanges) == 0 {
		return pq.Manifest{}, false, nil
	}
	first, last, ok := bounds(object, prefix, ingest)
	if !ok {
		return pq.Manifest{}, false, nil
	}
	m.FirstSeq, m.LastSeq = &first, &last
	if a.EnqueueRecovered != nil {
		// Inspect fills the digest only for objects with coverage metadata.
		if err := a.EnqueueRecovered(ctx, object, m.SHA256); err != nil {
			return pq.Manifest{}, false, err
		}
	}
	if _, err := pq.PutJSON(ctx, a.Archive.Objects, pq.ManifestKey(object), &m, nil); err != nil {
		return pq.Manifest{}, false, err
	}
	ref := pq.Ref{Key: object, Rows: m.Rows, SHA256: m.SHA256}
	if err := a.index.Record(ref, m, ingest); err != nil {
		return pq.Manifest{}, false, err
	}
	return m, true, nil
}

func (a *Archiver) recoverOrphans(ctx context.Context) error {
	for _, prefix := range slices.Sorted(maps.Keys(a.index.Orphans)) {
		for _, object := range slices.Sorted(maps.Keys(a.index.Orphans[prefix])) {
			ingest, ok := orphanIngest(object, prefix)
			if !ok {
				continue
			}
			if _, _, err := a.recoverOrphan(ctx, prefix, object, ingest); err != nil {
				return err
			}
		}
	}
	return nil
}

func orphanIngest(object, prefix string) (string, bool) {
	name, ok := strings.CutPrefix(object, prefix)
	if !ok || !strings.HasSuffix(name, ".parquet") {
		return "", false
	}
	stem := strings.TrimSuffix(name, ".parquet")
	lastDash := strings.LastIndexByte(stem, '-')
	if lastDash <= 0 {
		return "", false
	}
	prevDash := strings.LastIndexByte(stem[:lastDash], '-')
	if prevDash <= 0 {
		return "", false
	}
	_, errA := strconv.ParseUint(stem[prevDash+1:lastDash], 10, 64)
	_, errB := strconv.ParseUint(stem[lastDash+1:], 10, 64)
	if errA != nil || errB != nil {
		return "", false
	}
	return stem[:prevDash], true
}

func contains(m pq.Manifest, sequence uint64) bool {
	if m.FirstSeq == nil || m.LastSeq == nil || sequence < *m.FirstSeq || sequence > *m.LastSeq {
		return false
	}
	if len(m.SequenceRanges) == 0 {
		// Older manifests only prove coverage if both bounds are identical.
		return *m.FirstSeq == *m.LastSeq
	}
	_, found := slices.BinarySearchFunc(m.SequenceRanges, sequence, func(r [2]uint64, seq uint64) int {
		switch {
		case r[1] < seq:
			return -1
		case r[0] > seq:
			return 1
		default:
			return 0
		}
	})
	return found
}

func bounds(object, prefix, ingest string) (uint64, uint64, bool) {
	name, ok := strings.CutPrefix(object, prefix+ingest+"-")
	if !ok {
		return 0, 0, false
	}
	first, last, ok := strings.Cut(strings.TrimSuffix(name, ".parquet"), "-")
	if !ok {
		return 0, 0, false
	}
	low, a := strconv.ParseUint(first, 10, 64)
	high, b := strconv.ParseUint(last, 10, 64)
	return low, high, a == nil && b == nil
}

func (a *Archiver) write(ctx context.Context, prefix string, key group, items []item) error {
	first, last := items[0].sequence, items[len(items)-1].sequence
	object := fmt.Sprintf("%s%s-%d-%d.parquet", prefix, key.ingest, first, last)
	_, known := a.index.Manifests[prefix][object]
	_, orphan := a.index.Orphans[prefix][object]
	if known || orphan {
		// Preserve a legacy file whose bounds do not establish coverage. Split
		// at a sequence boundary to keep every batch intact.
		if first == last {
			return fmt.Errorf("cannot verify coverage for existing archive object %s", object)
		}
		pivot := items[len(items)/2].sequence
		split := 0
		for split < len(items) && (items[split].sequence < pivot || items[split].sequence == first) {
			split++
		}
		if err := a.write(ctx, prefix, key, items[:split]); err != nil {
			return err
		}
		return a.write(ctx, prefix, key, items[split:])
	}
	var ranges [][2]uint64
	for _, entry := range items {
		if len(ranges) == 0 || entry.sequence-ranges[len(ranges)-1][1] > 1 {
			ranges = append(ranges, [2]uint64{entry.sequence, entry.sequence})
		} else {
			ranges[len(ranges)-1][1] = entry.sequence
		}
	}
	rows := iter.Seq2[pq.Row, error](func(yield func(pq.Row, error) bool) {
		for _, entry := range items {
			if !yield(entry.row, nil) {
				return
			}
		}
	})
	ref, manifest, err := a.Archive.Write(ctx, object, rows, pq.Manifest{
		Source: "jetstream", Stream: &key.stream, FirstSeq: &first, LastSeq: &last, SequenceRanges: ranges,
	})
	if err != nil {
		return err
	}
	return a.index.Record(ref, manifest, key.ingest)
}

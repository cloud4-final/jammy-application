package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/codec"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/natsx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/parquet-go/parquet-go"
)

// Verdicts. Only OK allows the operator to delete the message from raw-b.
const (
	verdictOK         = "OK"
	verdictMissing    = "MISSING"
	verdictUnverified = "UNVERIFIED"
)

// verdict judges one raw-b batch.
//   - MISSING: A has no processed_batches claim, or an event_id is absent from Parquet.
//   - UNVERIFIED: A has the batch, but nothing proves A counted every event of this
//     copy: no receipt, a duplicate receipt (counts unknown), fewer accepted than
//     events, or a claim older than the replay POST. An older claim may be a
//     partial accept of an earlier lane attempt; the processor then skipped the replay.
//   - OK: otherwise.
//
// The claim time comes from the A database clock and the POST time from the
// replayer clock; skew between them is assumed small next to an A outage.
func verdict(events []string, receipt *Receipt, claimedAt *time.Time, archived map[string]struct{}) (string, string) {
	if claimedAt == nil {
		return verdictMissing, "no processed_batches claim"
	}
	for _, id := range events {
		if _, ok := archived[id]; !ok {
			return verdictMissing, "event " + id + " not in Parquet"
		}
	}
	switch {
	case receipt == nil:
		return verdictUnverified, "no replay receipt"
	case receipt.Duplicate || receipt.Accepted == nil:
		return verdictUnverified, "duplicate receipt: accepted count unknown"
	case *receipt.Accepted != len(events):
		return verdictUnverified, fmt.Sprintf("partial accept: %d of %d events", *receipt.Accepted, len(events))
	case claimedAt.UnixMilli() < receipt.PostedAtMs:
		return verdictUnverified, "claim predates the replay: may be an earlier partial accept"
	}
	return verdictOK, ""
}

// archivedEvents reads the event_id column of every .parquet file under dir.
func archivedEvents(dir string) (map[string]struct{}, error) {
	type row struct {
		EventID string `parquet:"event_id"`
	}
	ids := make(map[string]struct{})
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".parquet") {
			return err
		}
		rows, err := parquet.ReadFile[row](path)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		for _, r := range rows {
			ids[r.EventID] = struct{}{}
		}
		return nil
	})
	return ids, err
}

// reconcile writes one line per raw-b message and returns the number that are not OK.
func reconcile(ctx context.Context, stream jetstream.Stream, receipts jetstream.KeyValue, pool *pgxpool.Pool,
	consumer string, archived map[string]struct{}, out io.Writer) (int, error) {
	info, err := stream.Info(ctx)
	if err != nil {
		return 0, err
	}
	counts := map[string]int{}
	for seq := info.State.FirstSeq; info.State.Msgs > 0 && seq <= info.State.LastSeq; seq++ {
		msg, err := stream.GetMsg(ctx, seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return 0, err
		}
		batchID := msg.Header.Get("Nats-Msg-Id")
		batch, _, err := codec.DecodeBatch(msg.Data, msg.Header.Get("Content-Type"), msg.Header.Get("Content-Encoding"), maxDecoded, maxDecoded)
		if err != nil {
			return 0, fmt.Errorf("stream seq %d: %w", seq, err)
		}
		events := make([]string, len(batch.Events))
		for i, event := range batch.Events {
			events[i] = event.EventId
		}
		var receipt *Receipt
		if receipts != nil {
			entry, err := receipts.Get(ctx, fmt.Sprint(seq))
			switch {
			case err == nil:
				receipt = new(Receipt)
				if err := json.Unmarshal(entry.Value(), receipt); err != nil {
					return 0, fmt.Errorf("receipt %d: %w", seq, err)
				}
			case !errors.Is(err, jetstream.ErrKeyNotFound):
				return 0, err
			}
		}
		var claimedAt *time.Time
		var at time.Time
		err = pool.QueryRow(ctx, `SELECT processed_at FROM jammy.processed_batches WHERE consumer = $1 AND batch_id = $2`,
			consumer, batchID).Scan(&at)
		switch {
		case err == nil:
			claimedAt = &at
		case !errors.Is(err, pgx.ErrNoRows):
			return 0, err
		}
		v, reason := verdict(events, receipt, claimedAt, archived)
		counts[v]++
		if _, err := fmt.Fprintf(out, "%d\t%s\t%d\t%s\t%s\n", seq, batchID, len(events), v, reason); err != nil {
			return 0, err
		}
	}
	_, err = fmt.Fprintf(out, "# total OK=%d MISSING=%d UNVERIFIED=%d\n",
		counts[verdictOK], counts[verdictMissing], counts[verdictUnverified])
	return counts[verdictMissing] + counts[verdictUnverified], err
}

// reconcileMain reads NATS_URL, DATABASE_URL (Site A), REPLAY_STREAM and
// REPLAY_RECEIPTS_BUCKET. It exits 0 only when every batch is OK, 2 when some
// are not and 1 on error.
func reconcileMain(args []string) int {
	flags := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	parquetDir := flags.String("parquet-dir", "", "directory holding Site A Parquet files (required)")
	consumer := flags.String("consumer", "processor", "processed_batches consumer name")
	if err := flags.Parse(args); err != nil {
		return 1
	}
	fail := func(err error) int {
		fmt.Fprintln(os.Stderr, "reconcile:", err)
		return 1
	}
	if *parquetDir == "" {
		return fail(errors.New("-parquet-dir is required"))
	}
	streamName, bucket, err := loadStore()
	if err != nil {
		return fail(err)
	}
	ctx := context.Background()
	archived, err := archivedEvents(*parquetDir)
	if err != nil {
		return fail(err)
	}
	nc, err := natsx.Connect()
	if err != nil {
		return fail(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fail(err)
	}
	stream, err := js.Stream(ctx, streamName)
	if err != nil {
		return fail(err)
	}
	receipts, err := js.KeyValue(ctx, bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		receipts, err = nil, nil
	}
	if err != nil {
		return fail(err)
	}
	pool, err := dbx.Open(ctx)
	if err != nil {
		return fail(err)
	}
	defer pool.Close()
	bad, err := reconcile(ctx, stream, receipts, pool, *consumer, archived, os.Stdout)
	if err != nil {
		return fail(err)
	}
	if bad > 0 {
		return 2
	}
	return 0
}

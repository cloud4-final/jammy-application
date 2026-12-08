package e2e

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"google.golang.org/protobuf/proto"
)

type gateCase struct {
	Name        string
	InputFile   string         `json:"input_file"`
	ContentType string         `json:"content_type"`
	Encoding    string         `json:"content_encoding"`
	NowMS       int64          `json:"now_unix_ms"`
	Status      int            `json:"expect_status"`
	Accepted    int            `json:"expect_accepted"`
	Rejected    int            `json:"expect_rejected"`
	Reasons     map[string]int `json:"expect_reasons"`
}

func rebase(t *testing.T, c gateCase, suffix string, b []byte) []byte {
	t.Helper()
	if c.Status != 202 {
		return b
	}
	delta := time.Now().UnixMilli() - c.NowMS
	switch c.Name {
	case "earliest-valid-time", "too-far-in-future":
		delta += 5000
	case "latest-valid-time", "too-old":
		delta -= 5000
	}
	switch c.ContentType {
	case protobuf:
		var msg pb.EventBatch
		noError(t, proto.Unmarshal(b, &msg))
		msg.BatchId += "-" + suffix
		for _, ev := range msg.Events {
			ev.EventTimeUnixMs += delta
		}
		b, err := proto.Marshal(&msg)
		noError(t, err)
		return b
	case "application/json":
		if c.Encoding == "zstd" {
			b = decompress(t, b)
		}
		var msg map[string]any
		d := json.NewDecoder(bytes.NewReader(b))
		d.UseNumber()
		noError(t, d.Decode(&msg))
		for _, field := range []string{"batchId", "batch_id"} {
			if v, ok := msg[field].(string); ok {
				msg[field] = v + "-" + suffix
			}
		}
		for _, item := range msg["events"].([]any) {
			fields := item.(map[string]any)
			for _, field := range []string{"eventTimeUnixMs", "event_time_unix_ms"} {
				v, ok := fields[field]
				if !ok {
					continue
				}
				value, err := strconv.ParseInt(fmt.Sprint(v), 10, 64)
				noError(t, err)
				if _, numeric := v.(json.Number); numeric {
					fields[field] = value + delta
				} else {
					fields[field] = strconv.FormatInt(value+delta, 10)
				}
			}
		}
		b, err := json.Marshal(msg)
		noError(t, err)
		if c.Encoding == "zstd" {
			return compress(t, b)
		}
		return b
	default:
		return b
	}
}

func TestGateCasesOverHTTP(t *testing.T) {
	s := newStack(t, "", false)
	dir := filepath.Join(testdata, "gate_cases")
	lines := bytes.Split(bytes.TrimSpace(mustRead(t, filepath.Join(dir, "cases.jsonl"))), []byte("\n"))
	for _, line := range lines {
		c := decode[gateCase](t, line)
		t.Run(c.Name, func(t *testing.T) {
			body := rebase(t, c, tag(), mustRead(t, filepath.Join(dir, c.InputFile)))
			r, err := postBatch(s.ctx, s.http, s.ingest, body, c.ContentType, c.Encoding)
			noError(t, err)
			if c.Status == 202 {
				got := assertReceipt(t, r, c.Accepted, c.Rejected, false)
				check(t, got.Reasons != nil && maps.Equal(got.Reasons, c.Reasons), "unexpected receipt reasons: %s", r.body)
			} else {
				code := "bad_request"
				if c.Status == 413 {
					code = "payload_too_large"
				}
				problem(t, r, c.Status, code)
			}
		})
	}
}

type parquetContract struct {
	Compression string
	Columns     []struct{ Name, Type string }
}

func parquetIDs(data []byte, contract *parquetContract) ([]string, error) {
	reader := bytes.NewReader(data)
	file, err := parquet.OpenFile(reader, reader.Size())
	if err != nil {
		return nil, err
	}
	if contract != nil {
		cols := file.Schema().Fields()
		if len(cols) != len(contract.Columns) {
			return nil, fmt.Errorf("parquet columns %v, want %v", file.Schema().Columns(), contract.Columns)
		}
		for i, want := range contract.Columns {
			col := cols[i]
			typ := col.Type()
			var logical format.LogicalTypeValue
			if annotation := typ.LogicalType(); annotation != nil {
				logical = annotation.Value
			}
			ok := false
			switch want.Type {
			case "string":
				_, ok = logical.(*format.StringType)
			case "binary":
				ok = typ.Kind() == parquet.ByteArray && logical == nil
			case "int32":
				integer, signed := logical.(*format.IntType)
				ok = typ.Kind() == parquet.Int32 && (logical == nil || (signed && integer.IsSigned && integer.BitWidth == 32))
			case "double":
				ok = typ.Kind() == parquet.Double
			case "timestamp[ms, tz=UTC]":
				ts, isTimestamp := logical.(*format.TimestampType)
				ok = isTimestamp && ts.IsAdjustedToUTC && ts.Unit.Value != nil && ts.Unit.Value.Duration() == time.Millisecond
			}
			if col.Name() != want.Name || !ok {
				return nil, fmt.Errorf("parquet column %d: %s/%s, want %s/%s", i, col.Name(), typ, want.Name, want.Type)
			}
		}
		groups := file.Metadata().RowGroups
		if len(groups) != 0 && len(groups[0].Columns) != 0 {
			codec := groups[0].Columns[0].MetaData.Codec
			if !strings.EqualFold(codec.String(), contract.Compression) {
				return nil, fmt.Errorf("parquet codec %v, want %s", codec, contract.Compression)
			}
		}
	}
	column, ok := file.Schema().Lookup("event_id")
	if !ok {
		return nil, fmt.Errorf("parquet event_id missing")
	}
	var ids []string
	for _, group := range file.RowGroups() {
		pages := group.ColumnChunks()[column.ColumnIndex].Pages()
		err := collectIDs(pages, &ids)
		closeErr := pages.Close()
		if err := errors.Join(err, closeErr); err != nil {
			return nil, err
		}
	}
	if int64(len(ids)) != file.NumRows() {
		return nil, fmt.Errorf("parquet event_id count %d, want %d rows", len(ids), file.NumRows())
	}
	return ids, nil
}

func collectIDs(pages parquet.Pages, ids *[]string) error {
	values := make([]parquet.Value, 128)
	for {
		page, err := pages.ReadPage()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		reader := page.Values()
		for {
			n, err := reader.ReadValues(values)
			for _, v := range values[:n] {
				*ids = append(*ids, string(v.ByteArray()))
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
		}
	}
}

func rawPrefix(profile string, hour time.Time) string {
	return fmt.Sprintf("raw/profile=%s/dt=%s/hour=%s/", profile, hour.UTC().Format("2006-01-02"), hour.UTC().Format("15"))
}

func TestThreeProfilesEndToEnd(t *testing.T) {
	s := newStack(t, "", false)
	run := "e2e-" + tag()
	prefix := run + "-"
	profiles := []string{"solar", "synth-small", "synth-large"}
	target := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Hour).Add(10 * time.Minute)
	urls := []string{s.ingest}
	if s.arm == "split" {
		urls = append(urls, s.ingestA2)
	}
	accepted := make(map[string]bool)
	seq := 0
	for _, profile := range profiles {
		for i := range 50 {
			id := fmt.Sprintf("%s%s-%d", prefix, profile, i)
			rk := fmt.Sprintf("%s%s-%d", prefix, profile, i%5)
			var events []*pb.Event
			for j := range 5 {
				e := event(t, fmt.Sprintf("%s-%d", id, j), rk, profile, target.UnixMilli()+int64(j)*1000, 10+float64(j), nil)
				events = append(events, e)
				accepted[e.EventId] = true
			}
			assertReceipt(t, s.send(t, urls[seq%len(urls)], batch(t, id, events, true)), 5, 0, false)
			seq++
		}
	}
	if s.arm == "split" {
		for i, url := range urls {
			id := fmt.Sprintf("wm-%s-%d", run, i)
			r := s.send(t, url, batch(t, id, []*pb.Event{event(t, id, "wm-"+run, "synth-small", time.Now().UnixMilli(), 1, nil)}, true))
			status(t, r, 202)
		}
	}
	poll(t, 120*time.Second, 500*time.Millisecond, "summary_1m count == accepted", func() (bool, error) {
		n, err := s.summary(prefix + "%")
		return n == len(accepted), err
	})
	if s.arm == "mvp" {
		poll(t, 60*time.Second, 500*time.Millisecond, "raw_events unique event_id == accepted", func() (bool, error) {
			var count int
			err := s.db.QueryRow(s.ctx, "SELECT COUNT(DISTINCT event_id) FROM jammy.raw_events WHERE routing_key LIKE $1", prefix+"%").Scan(&count)
			return count == len(accepted), err
		})
		return
	}
	contract := decode[parquetContract](t, mustRead(t, filepath.Join(testdata, "parquet_schema.json")))
	poll(t, 300*time.Second, 2*time.Second, "S3 parquet + seal", func() (bool, error) {
		seen := make(map[string]bool)
		for _, profile := range profiles {
			ready, err := s.checkSealedProfile(rawPrefix(profile, target), prefix, &contract, seen)
			if err != nil || !ready {
				return false, err
			}
		}
		return maps.Equal(seen, accepted), nil
	})
}

func (s *stack) checkSealedProfile(prefix, runPrefix string, contract *parquetContract, seen map[string]bool) (bool, error) {
	keys, err := s.keys(prefix)
	if err != nil {
		return false, err
	}
	sealed := make(map[string]bool)
	for _, key := range keys {
		if strings.Contains(key, "/_SEALED-") && strings.HasSuffix(key, ".json") {
			body, err := s.object(key)
			if err != nil {
				return false, err
			}
			var seal struct{ Files []string }
			if err := json.Unmarshal(body, &seal); err != nil {
				return false, err
			}
			for _, file := range seal.Files {
				sealed[file] = true
			}
		}
	}
	matched := false
	for _, key := range keys {
		if !strings.HasSuffix(key, ".parquet") {
			continue
		}
		manifestKey := strings.TrimSuffix(key, ".parquet") + ".manifest.json"
		if !slices.Contains(keys, manifestKey) {
			return false, nil
		}
		body, err := s.object(key)
		if err != nil {
			return false, err
		}
		ids, err := parquetIDs(body, contract)
		if err != nil {
			return false, err
		}
		manifestBytes, err := s.object(manifestKey)
		if err != nil {
			return false, err
		}
		var manifest struct {
			Version int `json:"manifest_version"`
			Source  string
			Rows    int
			SHA256  string
		}
		if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
			return false, err
		}
		if manifest.Version != 1 || manifest.Source != "jetstream" || manifest.Rows != len(ids) || manifest.SHA256 != fmt.Sprintf("%x", sha256.Sum256(body)) {
			return false, fmt.Errorf("%s: invalid manifest %s", key, manifestBytes)
		}
		for _, id := range ids {
			if strings.HasPrefix(id, runPrefix) {
				if !sealed[key] {
					return false, nil
				}
				matched = true
				seen[id] = true
			}
		}
	}
	return matched, nil
}

func TestDuplicateBatchResendNoDoubleCount(t *testing.T) {
	s := newStack(t, "", false)
	rk := "e2e-" + tag() + "-dup"
	now := time.Now().UnixMilli()
	var events []*pb.Event
	for i := range 10 {
		events = append(events, event(t, fmt.Sprintf("%s-%d", rk, i), rk, "synth-small", now, 5, nil))
	}
	payload := batch(t, rk, events, true)
	assertReceipt(t, s.send(t, s.ingest, payload), 10, 0, false)
	assertReceipt(t, s.send(t, s.ingest, payload), 0, 0, true)
	s.exactSummary(t, rk, 10, 30*time.Second, 2*time.Second)
}

func (s *stack) exactSummary(t *testing.T, rk string, want int, timeout, settle time.Duration) {
	t.Helper()
	poll(t, timeout, 500*time.Millisecond, fmt.Sprintf("summary_1m %s == %d", rk, want), func() (bool, error) {
		got, err := s.summary(rk)
		return got == want, err
	})
	time.Sleep(settle)
	got, err := s.summary(rk)
	noError(t, err)
	check(t, got == want, "summary count %d, want %d", got, want)
}

func (s *stack) insertPartition(t *testing.T, hour time.Time, addClosing bool, rk, profile, ingest string, value float64, minute, count int) (string, map[string]bool) {
	t.Helper()
	partition := hour.Format("raw_events_2006010215")
	end := hour.Add(time.Hour)
	tx, err := s.db.Begin(s.ctx)
	noError(t, err)
	defer func() { _ = tx.Rollback(s.ctx) }()
	noError(t, createPartition(s.ctx, tx, partition, hour, end))
	if addClosing {
		noError(t, createPartition(s.ctx, tx, end.Format("raw_events_2006010215"), end, end.Add(time.Hour)))
	}
	ids := make(map[string]bool)
	ts := hour.Add(time.Duration(minute) * time.Minute)
	for i := range count {
		id := fmt.Sprintf("%s-%d", rk, i)
		_, err := tx.Exec(s.ctx, `INSERT INTO jammy.raw_events
			(event_id,routing_key,profile,schema_version,event_time,received_at,ingest_id,primary_value,payload)
			VALUES ($1,$2,$3,1,$4,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, id, rk, profile, ts, ingest, value, []byte{8, 1})
		noError(t, err)
		ids[id] = true
	}
	noError(t, tx.Commit(s.ctx))
	return partition, ids
}

func TestDirectDBPartitionArchivedAndDropped(t *testing.T) {
	s := newStack(t, "mvp", false)
	hour := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
	partition, expected := s.insertPartition(t, hour, true, "e2e-"+tag()+"-dbarch", "solar", "e2e-direct", 15, 5, 20)
	var key, checksum string
	var rows int
	poll(t, 120*time.Second, time.Second, "archive_exports & drop of "+partition, func() (bool, error) {
		err := s.db.QueryRow(s.ctx, `SELECT s3_key,rows,sha256 FROM jammy.archive_exports
			WHERE partition_name=$1 AND dropped_at IS NOT NULL AND to_regclass($2) IS NULL`, partition, "jammy."+partition).Scan(&key, &rows, &checksum)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	})
	check(t, key == "exports/direct-db/"+partition+".json", "unexpected export key %s", key)
	data, err := s.object(key)
	noError(t, err)
	check(t, checksum == fmt.Sprintf("%x", sha256.Sum256(data)), "export manifest checksum mismatch")
	manifest := decode[struct {
		Partition string `json:"partition_name"`
		Rows      int
		Files     []struct {
			Key, SHA256 string
			Rows        int
		}
	}](t, data)
	check(t, manifest.Partition == partition && manifest.Rows == rows, "unexpected export manifest %s", data)
	contract := decode[parquetContract](t, mustRead(t, filepath.Join(testdata, "parquet_schema.json")))
	seen := make(map[string]bool)
	for _, file := range manifest.Files {
		data, err := s.object(file.Key)
		noError(t, err)
		check(t, file.SHA256 == fmt.Sprintf("%x", sha256.Sum256(data)), "%s: checksum mismatch", file.Key)
		ids, err := parquetIDs(data, &contract)
		noError(t, err)
		check(t, len(ids) == file.Rows, "%s: %d rows, want %d", file.Key, len(ids), file.Rows)
		for _, id := range ids {
			if expected[id] {
				seen[id] = true
			}
		}
	}
	check(t, maps.Equal(seen, expected), "archived %d/%d expected events", len(seen), len(expected))
	seal := rawPrefix("solar", hour) + "_SEALED-db.json"
	poll(t, 30*time.Second, 500*time.Millisecond, "_SEALED-db.json written", func() (bool, error) {
		keys, err := s.keys(seal)
		return slices.Contains(keys, seal), err
	})
}

func TestZstdFrameErrors400(t *testing.T) {
	s := newStack(t, "", false)
	for _, kind := range []string{"truncated", "trailing_bytes", "two_frames"} {
		t.Run(kind, func(t *testing.T) {
			id := "e2e-zstd-" + tag()
			valid := batch(t, id, []*pb.Event{event(t, id, id, "synth-small", time.Now().UnixMilli(), 12.5, nil)}, true)
			var b []byte
			switch kind {
			case "truncated":
				b = valid[:len(valid)-4]
			case "trailing_bytes":
				b = append(valid, []byte("\x00\x01trailing")...)
			case "two_frames":
				b = append(valid, valid...)
			}
			problem(t, s.send(t, s.ingest, b), 400, "bad_request")
		})
	}
}

func recent(t *testing.T, js nats.JetStreamContext, stream, header, id string, count int) []*nats.RawStreamMsg {
	t.Helper()
	info, err := js.StreamInfo(stream)
	noError(t, err)
	var found []*nats.RawStreamMsg
	for seq := info.State.LastSeq; seq > 0 && seq >= info.State.FirstSeq && info.State.LastSeq-seq < 200; seq-- {
		msg, err := js.GetMsg(stream, seq)
		if errors.Is(err, nats.ErrMsgNotFound) {
			continue
		}
		noError(t, err)
		if msg.Header.Get(header) == id {
			found = append(found, msg)
			if len(found) == count {
				break
			}
		}
	}
	check(t, len(found) == count, "%s %s=%s: got %d messages, want %d", stream, header, id, len(found), count)
	return found
}

func TestJetStreamMessageContract(t *testing.T) {
	s := newStack(t, "split", false)
	js, info := s.rawStream(t)
	rawStream := info.Config.Name
	run := tag()
	now := time.Now().UnixMilli()
	id := "e2e-js-partial-" + run
	valid := event(t, "e2e-"+run+"-ok", "e2e-"+run+"-rk", "synth-small", now, 9.5, nil)
	badID := event(t, "bad/event/id", valid.RoutingKey, "synth-small", now, 12.5, nil)
	badRK := event(t, "e2e-"+run+"-bad-rk", "bad routing key", "synth-small", now, 12.5, nil)
	got := assertReceipt(t, s.send(t, s.ingest, batch(t, id, []*pb.Event{valid, badID, badRK}, true)), 1, 2, false)
	check(t, maps.Equal(got.Reasons, map[string]int{"bad_event_id": 1, "bad_routing_key": 1}), "unexpected reasons: %v", got.Reasons)
	raw := recent(t, js, rawStream, "Nats-Msg-Id", id, 1)[0]
	check(t, raw.Subject == "jammy.raw."+rawStream && raw.Header.Get("Content-Type") == protobuf &&
		raw.Header.Get("Content-Encoding") == "zstd", "invalid raw subject or headers: %s %v", raw.Subject, raw.Header)
	assertIngestHeaders(t, raw.Header)
	var rawBatch pb.EventBatch
	noError(t, proto.Unmarshal(decompress(t, raw.Data), &rawBatch))
	check(t, rawBatch.BatchId == id && len(rawBatch.Events) == 1 && rawBatch.Events[0].EventId == valid.EventId, "unexpected raw batch: %v", &rawBatch)
	expected := map[string]struct{ reason, eventID string }{
		id + ":q:1": {"bad_event_id", badID.EventId},
		id + ":q:2": {"bad_routing_key", badRK.EventId},
	}
	for _, msg := range recent(t, js, "quarantine-"+rawStream, "Jammy-Batch-Id", id, 2) {
		msgID := msg.Header.Get("Nats-Msg-Id")
		want, ok := expected[msgID]
		check(t, ok && msg.Subject == "jammy.quarantine."+rawStream && msg.Header.Get("Jammy-Reason") == want.reason, "unexpected quarantine message: %s %v", msg.Subject, msg.Header)
		delete(expected, msgID)
		assertIngestHeaders(t, msg.Header)
		var quarantined pb.Event
		noError(t, proto.Unmarshal(msg.Data, &quarantined))
		check(t, quarantined.EventId == want.eventID, "quarantine event %s, want %s", quarantined.EventId, want.eventID)
	}
	fullID := "e2e-js-full-" + run
	full := event(t, "e2e-"+run+"-full", valid.RoutingKey, "synth-small", now, 12.5, nil)
	wire := batch(t, fullID, []*pb.Event{full}, true)
	status(t, s.send(t, s.ingest, wire), 202)
	msg := recent(t, js, rawStream, "Nats-Msg-Id", fullID, 1)[0]
	check(t, bytes.Equal(msg.Data, wire) && msg.Header.Get("Content-Encoding") == "zstd", "valid wire bytes or encoding were modified")
	rejected := batch(t, "e2e-js-allrej-"+run, []*pb.Event{badID}, true)
	assertReceipt(t, s.send(t, s.ingest, rejected), 0, 1, false)
	assertReceipt(t, s.send(t, s.ingest, rejected), 0, 0, true)
}

func assertIngestHeaders(t *testing.T, headers nats.Header) {
	t.Helper()
	ms, err := strconv.ParseInt(headers.Get("Jammy-Received-At-Ms"), 10, 64)
	check(t, err == nil && ms > 0 && headers.Get("Jammy-Ingest-Id") != "", "missing ingest headers: %v", headers)
}

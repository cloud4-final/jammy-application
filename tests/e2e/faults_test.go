package e2e

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/jackc/pgx/v5"
)

func TestKill9ProcessorExact(t *testing.T) {
	s := newStack(t, "", false)
	rk := "e2e-" + tag() + "-proc"
	now := time.Now().UnixMilli()
	cid := s.container(t, "processor")
	for i := range 40 {
		id := fmt.Sprintf("%s-%d", rk, i)
		events := syntheticBatch(t, id, rk, now, 3, 5)
		status(t, s.send(t, s.ingest, batch(t, id, events, true)), 202)
		if i == 15 {
			kill(t, cid)
		}
	}
	start(t, s.ctx, cid)
	s.exactSummary(t, rk, 200, 90*time.Second, 3*time.Second)
}

func syntheticBatch(t *testing.T, id, rk string, now int64, value float64, count int) []*pb.Event {
	t.Helper()
	events := make([]*pb.Event, 0, count)
	for i := range count {
		events = append(events, event(t, fmt.Sprintf("%s-%d", id, i), rk, "synth-small", now+int64(i), value, nil))
	}
	return events
}

func TestKill9ArchiverExact(t *testing.T) {
	s := newStack(t, "", false)
	cid := s.container(t, "archiver")
	now := time.Now().UTC()
	rk := "e2e-" + tag() + "-arch"
	if s.arm == "mvp" {
		hour := now.Truncate(time.Hour).Add(-4 * time.Hour)
		partition, expected := s.insertPartition(t, hour, false, rk, "synth-small", "e2e-arch", 7, 10, 30)
		kill(t, cid)
		start(t, s.ctx, cid)
		poll(t, 120*time.Second, time.Second, "mvp archiver export after SIGKILL", func() (bool, error) {
			var exported bool
			err := s.db.QueryRow(s.ctx, "SELECT dropped_at IS NOT NULL FROM jammy.archive_exports WHERE partition_name=$1", partition).Scan(&exported)
			return exported, err
		})
		ok, err := s.hasArchived(expected, hour)
		noError(t, err)
		check(t, ok, "missing events from %s after archiver restart", partition)
		return
	}
	expected := make(map[string]bool)
	for i := range 30 {
		id := fmt.Sprintf("%s-%d", rk, i)
		events := syntheticBatch(t, id, rk, now.UnixMilli(), 4, 5)
		for _, ev := range events {
			expected[ev.EventId] = true
		}
		status(t, s.send(t, s.ingest, batch(t, id, events, true)), 202)
		if i == 10 {
			kill(t, cid)
		}
	}
	start(t, s.ctx, cid)
	poll(t, 120*time.Second, time.Second, "archiver S3 rows after SIGKILL", func() (bool, error) {
		return s.hasArchived(expected, now, now.Add(time.Hour))
	})
}

func (s *stack) hasArchived(expected map[string]bool, hours ...time.Time) (bool, error) {
	seen := make(map[string]bool)
	for _, hour := range hours {
		keys, err := s.keys(rawPrefix("synth-small", hour))
		if err != nil {
			return false, err
		}
		for _, key := range keys {
			if !strings.HasSuffix(key, ".parquet") {
				continue
			}
			data, err := s.object(key)
			if err != nil {
				return false, err
			}
			ids, err := parquetIDs(data, nil)
			if err != nil {
				return false, err
			}
			for _, id := range ids {
				if expected[id] {
					seen[id] = true
				}
			}
		}
	}
	return maps.Equal(seen, expected), nil
}

func TestKill9IngestAckedNotLost(t *testing.T) {
	s := newStack(t, "", false)
	cid := s.container(t, "ingest-a1")
	now := time.Now().UTC()
	rk := "e2e-" + tag() + "-ing"
	type sentBatch struct {
		id   string
		ids  []string
		wire []byte
	}
	var pending []sentBatch
	for i := range 60 {
		id := fmt.Sprintf("%s-%d", rk, i)
		events := syntheticBatch(t, id, rk, now.UnixMilli(), 8, 5)
		p := sentBatch{id: id, wire: batch(t, id, events, true)}
		for _, ev := range events {
			p.ids = append(p.ids, ev.EventId)
		}
		pending = append(pending, p)
	}
	ctx, cancel := context.WithCancel(s.ctx)
	acks := make(chan sentBatch, len(pending))
	go func() {
		defer close(acks)
		client := &http.Client{Timeout: 5 * time.Second}
		for _, p := range pending {
			if ctx.Err() != nil {
				return
			}
			r, err := postBatch(ctx, client, s.ingest, p.wire, protobuf, "zstd")
			if err == nil && r.status == 202 {
				acks <- p
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	defer func() {
		cancel()
		for range acks {
		}
	}()
	var batches []string
	events := make(map[string]bool)
	record := func(p sentBatch) {
		batches = append(batches, p.id)
		for _, id := range p.ids {
			events[id] = true
		}
	}
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	for len(events) < 25 {
		select {
		case p, ok := <-acks:
			check(t, ok, "sender stopped after %d acknowledged events", len(events))
			record(p)
		case <-deadline.C:
			t.Fatalf("only %d acknowledged events before SIGKILL", len(events))
		}
	}
	kill(t, cid)
	cancel()
	for p := range acks {
		record(p)
	}
	start(t, s.ctx, cid)
	probe := "probe-" + tag()
	wire := batch(t, probe, []*pb.Event{event(t, probe, probe, "synth-small", now.UnixMilli(), 1, nil)}, true)
	poll(t, 30*time.Second, 500*time.Millisecond, "ingest-a1 back up after SIGKILL", func() (bool, error) {
		r, err := postBatch(s.ctx, s.http, s.ingest, wire, protobuf, "zstd")
		return r.status == 202, err
	})
	poll(t, 90*time.Second, 500*time.Millisecond, "summary_1m >= acked events and all acked batch_ids stored", func() (bool, error) {
		n, err := s.summary(rk)
		if err != nil || n < len(events) {
			return false, err
		}
		err = s.db.QueryRow(s.ctx, "SELECT COUNT(DISTINCT batch_id) FROM jammy.processed_batches WHERE batch_id=ANY($1)", batches).Scan(&n)
		return n == len(batches), err
	})
	if s.arm == "mvp" {
		rows, err := s.db.Query(s.ctx, "SELECT event_id FROM jammy.raw_events WHERE routing_key=$1", rk)
		noError(t, err)
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		noError(t, err)
		for id := range events {
			check(t, slices.Contains(ids, id), "missing acknowledged event %s in raw_events", id)
		}
		return
	}
	poll(t, 120*time.Second, time.Second, "S3 has all 202-acked events", func() (bool, error) {
		return s.hasArchived(events, now, now.Add(time.Hour))
	})
}

func TestJetStreamFull503(t *testing.T) {
	s := newStack(t, "split", false)
	js, info := s.rawStream(t)
	original := info.Config
	updated := original
	updated.MaxBytes = int64(info.State.Bytes) + 512*1024
	_, err := js.UpdateStream(&updated)
	noError(t, err)
	t.Cleanup(func() {
		_, err := js.UpdateStream(&original)
		noError(t, err)
	})
	rk := "e2e-" + tag() + "-full"
	blob := make([]byte, 65536)
	for i := range blob {
		blob[i] = byte(i * 37)
	}
	now := time.Now().UnixMilli()
	for i := range 20 {
		id := fmt.Sprintf("%s-%d", rk, i)
		var events []*pb.Event
		for j := range 4 {
			events = append(events, event(t, fmt.Sprintf("%s-%d", id, j), rk, "synth-large", now, 1, blob))
		}
		r, err := postBatch(s.ctx, s.http, s.ingest, batch(t, id, events, false), protobuf, "")
		noError(t, err)
		if r.status == 503 {
			problem(t, r, 503, "unavailable")
			check(t, r.header.Get("Retry-After") == "2", "unexpected Retry-After: %v", r.header)
			return
		}
		status(t, r, 202)
	}
	t.Fatal("did not observe 503 after filling JetStream stream")
}

func TestLeaseFenceBlocksWritesWithoutLease(t *testing.T) {
	s := newStack(t, "", true)
	cid := s.container(t, "instruction-api")
	out, err := docker(s.ctx, "inspect", cid)
	noError(t, err)
	inspect := decode[[]struct {
		Config struct {
			Env   []string
			Image string
		}
		NetworkSettings struct{ Networks map[string]any }
	}](t, []byte(out))
	check(t, len(inspect) == 1, "expected instruction-api inspection result")
	settings := inspect[0]
	env := make(map[string]string)
	for _, value := range settings.Config.Env {
		k, v, _ := strings.Cut(value, "=")
		env[k] = v
	}
	name := "e2e-fence-" + tag()
	env["SITE_ID"], env["INSTANCE_ID"], env["WRITE_FENCE"] = name, name, "true"
	networks := slices.Sorted(maps.Keys(settings.NetworkSettings.Networks))
	check(t, len(networks) == 1, "expected one Compose network: %v", networks)
	keys, err := filepath.Abs(filepath.Join(filepath.Dir(s.composeFile), ".local-hmac-keys.json"))
	noError(t, err)
	readable := name + "-read"
	r := s.submit(t, instructionBody(t, readable, "1.000", []string{readable + "-rk"}, time.Now()))
	check(t, r.status == 201 || r.status == 202, "normal write: HTTP %d: %s", r.status, r.body)

	args := []string{"run", "-d", "--name", name, "--network", networks[0], "-p", "127.0.0.1::8080", "-v", keys + ":" + env["HMAC_KEYS_FILE"] + ":ro"}
	// Let the Docker CLI inherit values. Keep inspected credentials out of command arguments.
	cmdEnv := make(map[string]string)
	for k, v := range env {
		args = append(args, "-e", k)
		cmdEnv[k] = v
	}
	startIsolated(t, cmdEnv, append(args, settings.Config.Image))
	t.Cleanup(func() {
		_, err := docker(context.Background(), "rm", "-f", name)
		noError(t, err)
	})
	address, err := docker(s.ctx, "port", name, "8080/tcp")
	noError(t, err)
	fencedURL := "http://" + strings.Split(address, "\n")[0]
	poll(t, 30*time.Second, 500*time.Millisecond, "fenced instruction-api serving", func() (bool, error) {
		var err error
		r, err = s.signed(http.MethodGet, fencedURL, instructions+"/"+readable, nil)
		return r.status != 0, err
	})
	status(t, r, 200)
	blocked := name + "-write"
	r, err = s.signed(http.MethodPost, fencedURL, instructions, instructionBody(t, blocked, "1.000", []string{blocked + "-rk"}, time.Now()))
	noError(t, err)
	status(t, r, 503)
	check(t, decode[struct{ Type string }](t, r.body).Type == "https://jammy.dev/problems/unavailable", "unexpected fence response: %s", r.body)
	var count int
	noError(t, s.db.QueryRow(s.ctx, "SELECT count(*) FROM jammy.instructions WHERE instruction_id=$1", blocked).Scan(&count))
	check(t, count == 0, "blocked instruction was written")
}

func TestSQSDrainAfterSiteSwitch(t *testing.T) {
	s := newStack(t, "split", false)
	queue, err := s.sqs.GetQueueUrl(s.ctx, &sqs.GetQueueUrlInput{QueueName: aws.String("jammy-instructions")})
	noError(t, err)
	run := "e2e-sqs-" + tag()
	var ids []string
	bodies := make(map[string]string)
	for i := range 5 {
		id := fmt.Sprintf("%s-%d", run, i)
		ids = append(ids, id)
		bodies[id] = string(instructionBody(t, id, "1.000", []string{id + "-rk"}, time.Now()))
	}
	setHolder := func(ctx context.Context, holder string) error {
		_, err := s.ddb.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: &s.table, Key: leaseKey(s.config), UpdateExpression: aws.String("SET holder = :holder ADD epoch :one"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":holder": &ddbtypes.AttributeValueMemberS{Value: holder}, ":one": &ddbtypes.AttributeValueMemberN{Value: "1"},
			},
		})
		return err
	}
	noError(t, setHolder(s.ctx, "e2e-site-b"))
	restored := false
	t.Cleanup(func() {
		if !restored {
			noError(t, setHolder(context.Background(), s.siteID))
		}
	})
	poll(t, 30*time.Second, 500*time.Millisecond, "site fenced after lease moved", func() (bool, error) {
		var fenced bool
		err := s.db.QueryRow(s.ctx, "SELECT fenced FROM jammy.site_lease_state WHERE site_id=$1", s.siteID).Scan(&fenced)
		return fenced, err
	})
	for _, id := range append(slices.Clone(ids), ids[0]) {
		// Sign like the AWS command router: the attributes carry the instruction-api request headers.
		attrs := make(map[string]sqstypes.MessageAttributeValue)
		for name, values := range s.config.signedHeaders(time.Now().Unix(), http.MethodPost, instructions, []byte(bodies[id])) {
			if name != "Content-Type" {
				attrs[name] = sqstypes.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(values[0])}
			}
		}
		_, err := s.sqs.SendMessage(s.ctx, &sqs.SendMessageInput{QueueUrl: queue.QueueUrl, MessageBody: aws.String(bodies[id]), MessageAttributes: attrs})
		noError(t, err)
	}
	time.Sleep(10 * time.Second)
	type instructionRow struct{ ID, Source string }
	readRows := func() ([]instructionRow, error) {
		rows, err := s.db.Query(s.ctx, "SELECT instruction_id,source FROM jammy.instructions WHERE instruction_id=ANY($1) ORDER BY instruction_id", ids)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowToStructByPos[instructionRow])
	}
	rows, err := readRows()
	noError(t, err)
	check(t, len(rows) == 0, "instructions were consumed while fenced: %+v", rows)
	noError(t, setHolder(s.ctx, s.siteID))
	restored = true
	poll(t, 60*time.Second, 500*time.Millisecond, "SQS instructions drained after lease returned", func() (bool, error) {
		var err error
		rows, err = readRows()
		return len(rows) == len(ids), err
	})
	for i, row := range rows {
		check(t, row.ID == ids[i] && row.Source == "sqs", "unexpected SQS instruction row: %+v", row)
	}
	attributes := []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameApproximateNumberOfMessages, sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible}
	poll(t, 30*time.Second, 500*time.Millisecond, "SQS queue empty after drain", func() (bool, error) {
		out, err := s.sqs.GetQueueAttributes(s.ctx, &sqs.GetQueueAttributesInput{QueueUrl: queue.QueueUrl, AttributeNames: attributes})
		if err != nil {
			return false, err
		}
		return out.Attributes[string(attributes[0])] == "0" && out.Attributes[string(attributes[1])] == "0", nil
	})
}

package e2e

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	"github.com/cloud4-final/jammy-application/tests/e2e/internal/ready"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/klauspost/compress/zstd"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
)

const testdata = "../../contracts/testdata"
const protobuf = "application/x-protobuf"

type config struct {
	impl, arm, composeFile                                                     string
	ingest, ingestA2, instruction, plantsim, database, nats                    string
	bucket, s3Endpoint, region, accessKey, secretKey, ddbEndpoint, sqsEndpoint string
	table, keyName, keyValue, siteID, hmacID, hmacSecret                       string
	controlOnly                                                                bool
}

func env(fallback string, names ...string) string {
	for _, name := range names {
		if value, ok := os.LookupEnv(name); ok {
			return value
		}
	}
	return fallback
}

func loadConfig(t *testing.T) config {
	t.Helper()
	c := config{
		impl:        strings.ToLower(strings.TrimSpace(env("go", "E2E_IMPL", "IMPL"))),
		arm:         strings.ToLower(strings.TrimSpace(env("mvp", "E2E_ARM", "ARM"))),
		composeFile: env("../../deploy/compose/docker-compose.yml", "E2E_COMPOSE_FILE"),
		ingest:      strings.TrimRight(env("http://127.0.0.1:18081", "E2E_INGEST_A1_URL"), "/"),
		ingestA2:    strings.TrimRight(env("http://127.0.0.1:18082", "E2E_INGEST_A2_URL"), "/"),
		instruction: strings.TrimRight(env("http://127.0.0.1:18080", "E2E_INSTRUCTION_API_URL"), "/"),
		plantsim:    strings.TrimRight(env("http://127.0.0.1:18090", "E2E_PLANTSIM_URL"), "/"),
		database:    env("postgresql://jammy:jammy@127.0.0.1:5432/jammy", "E2E_DATABASE_URL", "DATABASE_URL"),
		nats:        env("nats://127.0.0.1:4222", "E2E_NATS_URL", "NATS_URL"),
		bucket:      env("jammy-local", "E2E_S3_BUCKET", "S3_BUCKET"),
		s3Endpoint:  env("http://127.0.0.1:8333", "E2E_S3_ENDPOINT", "S3_ENDPOINT"),
		region:      env("ap-northeast-2", "E2E_S3_REGION", "S3_REGION"),
		accessKey:   env("jammy", "E2E_AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"),
		secretKey:   env("jammy", "E2E_AWS_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"),
		ddbEndpoint: env("http://127.0.0.1:8000", "E2E_DYNAMODB_ENDPOINT", "DYNAMODB_ENDPOINT"),
		sqsEndpoint: env("http://127.0.0.1:9324", "E2E_SQS_ENDPOINT"),
		table:       env("jammy-site-lease", "E2E_LEASE_TABLE", "LEASE_TABLE"),
		keyName:     env("lease_id", "E2E_LEASE_KEY_NAME", "LEASE_KEY_NAME"),
		keyValue:    env("db-primary", "E2E_LEASE_KEY_VALUE", "LEASE_KEY_VALUE"),
		siteID:      env("jammy-a", "E2E_SITE_ID", "SITE_ID"),
		hmacID:      env("key-a", "E2E_HMAC_KEY_ID"),
		hmacSecret:  env("fixture-secret", "E2E_HMAC_SECRET"),
		controlOnly: strings.TrimSpace(os.Getenv("E2E_CONTROL_ONLY")) == "1",
	}
	if path := os.Getenv("HMAC_KEYS_FILE"); path != "" {
		// go test runs from the package directory. Resolve relative overrides from the repo root.
		if !filepath.IsAbs(path) {
			path = filepath.Join("../..", path)
		}
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
			raw := mustRead(t, path)
			var keys map[string]string
			noError(t, json.Unmarshal(raw, &keys))
			if secret, ok := keys[c.hmacID]; ok {
				c.hmacSecret = secret
			} else if len(keys) != 0 {
				decoder := json.NewDecoder(bytes.NewReader(raw))
				_, err := decoder.Token()
				noError(t, err)
				key, err := decoder.Token()
				noError(t, err)
				c.hmacID = fmt.Sprint(key)
				c.hmacSecret = keys[c.hmacID]
			}
		}
	}
	if path := os.Getenv("E2E_COMPOSE_FILE"); path != "" && !filepath.IsAbs(path) {
		c.composeFile = filepath.Join("../..", path)
	}
	return c
}

type stack struct {
	config
	ctx  context.Context
	db   *pgx.Conn
	http *http.Client
	s3   *s3.Client
	ddb  *dynamodb.Client
	sqs  *sqs.Client
}

var checkStackOnce sync.Once
var stackErr error

func newStack(t *testing.T, arm string, control bool) *stack {
	t.Helper()
	if os.Getenv("E2E_RUN") != "1" {
		t.Skip("run with make e2e against a local Compose stack")
	}
	c := loadConfig(t)
	check(t, c.impl == "go" || c.impl == "py", "invalid E2E_IMPL=%q", c.impl)
	check(t, c.arm == "mvp" || c.arm == "split", "invalid E2E_ARM=%q", c.arm)
	if arm != "" && c.arm != arm {
		t.Skipf("requires ARM=%s (current ARM=%s)", arm, c.arm)
	}
	if c.controlOnly && !control {
		t.Skip("requires the data plane")
	}
	checkStackOnce.Do(func() { stackErr = checkStack(c) })
	noError(t, stackErr)
	ctx := t.Context()
	db, err := pgx.Connect(ctx, c.database)
	noError(t, err)
	t.Cleanup(func() { noError(t, db.Close(context.Background())) })
	awsConfig := aws.Config{
		Region:      c.region,
		Credentials: credentials.NewStaticCredentialsProvider(c.accessKey, c.secretKey, ""),
		HTTPClient:  &http.Client{Timeout: 5 * time.Second},
	}
	return &stack{
		config: c, ctx: ctx, db: db, http: &http.Client{Timeout: 15 * time.Second},
		s3:  s3.NewFromConfig(awsConfig, func(o *s3.Options) { o.BaseEndpoint = &c.s3Endpoint; o.UsePathStyle = true }),
		ddb: dynamodb.NewFromConfig(awsConfig, func(o *dynamodb.Options) { o.BaseEndpoint = &c.ddbEndpoint }),
		sqs: sqs.NewFromConfig(awsConfig, func(o *sqs.Options) { o.BaseEndpoint = &c.sqsEndpoint }),
	}
}

func checkStack(c config) error {
	ctx := context.Background()
	ports, err := ready.Ports(ctx, c.composeFile, c.arm, c.controlOnly)
	if err == nil {
		err = ready.Wait(ctx, ports, 90*time.Second)
	}
	if err != nil {
		return fmt.Errorf("%w (ARM=%s, IMPL=%s); start with make up-%s APPS=1 IMPL=%s", err, c.arm, c.impl, c.arm, c.impl)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	db, err := pgx.Connect(ctx, c.database)
	if err != nil {
		return fmt.Errorf("PostgreSQL check: %w", err)
	}
	defer func() { _ = db.Close(ctx) }()
	var migrated bool
	if err := db.QueryRow(ctx, "SELECT to_regclass('jammy.assets') IS NOT NULL").Scan(&migrated); err != nil {
		return err
	}
	if !migrated {
		return fmt.Errorf("jammy.assets is missing; run migrate")
	}
	return nil
}

func check(t *testing.T, ok bool, format string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(format, args...)
	}
}

func noError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	noError(t, err)
	return b
}

func decode[T any](t *testing.T, b []byte) T {
	t.Helper()
	var value T
	noError(t, json.Unmarshal(b, &value))
	return value
}

func poll(t *testing.T, timeout, interval time.Duration, desc string, condition func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := condition()
		if err != nil {
			lastErr = err
		} else if ok {
			return
		}
		time.Sleep(interval)
	}
	t.Fatalf("timed out after %s waiting for %s (last error: %v)", timeout, desc, lastErr)
}

func tag() string            { return uuid.NewString()[:8] }
func utc(t time.Time) string { return t.UTC().Format(time.RFC3339) }

func event(t *testing.T, id, routingKey, profile string, ms int64, value float64, pad []byte) *pb.Event {
	t.Helper()
	if pad == nil {
		pad = []byte("e2e")
	}
	var payload proto.Message
	switch profile {
	case "solar":
		payload = &pb.SolarReading{AssetId: routingKey, PowerKw: value, IrradianceWm2: 800, TemperatureC: 25, Status: pb.Status_STATUS_OK}
	case "synth-small":
		payload = &pb.SynthSmall{Value: value, Pad: pad}
	case "synth-large":
		payload = &pb.SynthLarge{Value: value, Blob: pad}
	default:
		t.Fatalf("unsupported profile %q", profile)
	}
	data, err := proto.Marshal(payload)
	noError(t, err)
	return &pb.Event{EventId: id, RoutingKey: routingKey, Profile: profile, SchemaVersion: 1, EventTimeUnixMs: ms, Payload: data}
}

var zstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false))
})

func compress(t *testing.T, b []byte) []byte {
	t.Helper()
	encoder, err := zstdEncoder()
	noError(t, err)
	return encoder.EncodeAll(b, nil)
}

func decompress(t *testing.T, b []byte) []byte {
	t.Helper()
	decoder, err := zstd.NewReader(nil)
	noError(t, err)
	defer decoder.Close()
	data, err := decoder.DecodeAll(b, nil)
	noError(t, err)
	return data
}

func batch(t *testing.T, id string, events []*pb.Event, compressed bool) []byte {
	t.Helper()
	b, err := proto.Marshal(&pb.EventBatch{BatchId: id, ProducerId: "e2e-runner", Events: events})
	noError(t, err)
	if compressed {
		return compress(t, b)
	}
	return b
}

type response struct {
	status int
	header http.Header
	body   []byte
}

func request(ctx context.Context, client *http.Client, method, url string, body []byte, headers http.Header) (response, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return response{}, err
	}
	req.Header = headers
	res, err := client.Do(req)
	if err != nil {
		return response{}, err
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	return response{status: res.StatusCode, header: res.Header, body: data}, err
}

func postBatch(ctx context.Context, client *http.Client, url string, body []byte, contentType, encoding string) (response, error) {
	h := http.Header{"Content-Type": {contentType}}
	if encoding != "" {
		h.Set("Content-Encoding", encoding)
	}
	return request(ctx, client, http.MethodPost, url+"/v1/batches", body, h)
}

func status(t *testing.T, r response, want int) {
	t.Helper()
	check(t, r.status == want, "HTTP %d, want %d: %s", r.status, want, r.body)
}

func problem(t *testing.T, r response, want int, code string) {
	t.Helper()
	status(t, r, want)
	check(t, strings.HasPrefix(r.header.Get("Content-Type"), "application/problem+json"), "unexpected content type: %v", r.header)
	p := decode[struct {
		Status              int
		Type, Title, Detail string
	}](t, r.body)
	check(t, p.Status == want && p.Type == "https://jammy.dev/problems/"+code && p.Title != "" && p.Detail != "", "unexpected problem: %s", r.body)
}

type receipt struct {
	Accepted, Rejected int
	Duplicate          *bool
	Reasons            map[string]int
}

func assertReceipt(t *testing.T, r response, accepted, rejected int, duplicate bool) receipt {
	t.Helper()
	status(t, r, 202)
	got := decode[receipt](t, r.body)
	check(t, got.Accepted == accepted && got.Rejected == rejected && got.Duplicate != nil && *got.Duplicate == duplicate,
		"unexpected receipt: %s; want accepted=%d rejected=%d duplicate=%v", r.body, accepted, rejected, duplicate)
	return got
}

func (s *stack) send(t *testing.T, url string, payload []byte) response {
	t.Helper()
	r, err := postBatch(s.ctx, s.http, url, payload, protobuf, "zstd")
	noError(t, err)
	return r
}

func sign(secret string, ts int64, method, path string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = fmt.Fprintf(mac, "%d\n%s\n%s\n%x", ts, method, path, sha256.Sum256(body))
	return fmt.Sprintf("%x", mac.Sum(nil))
}

func (c config) signedHeaders(ts int64, method, path string, body []byte) http.Header {
	h := make(http.Header)
	h.Set("X-Jammy-Key-Id", c.hmacID)
	h.Set("X-Jammy-Timestamp", strconv.FormatInt(ts, 10))
	h.Set("X-Jammy-Signature", sign(c.hmacSecret, ts, method, path, body))
	if body != nil {
		h.Set("Content-Type", "application/json")
	}
	return h
}

func docker(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	out, err := cmd.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			return "", fmt.Errorf("docker %s: %w: %s", args[0], err, exit.Stderr)
		}
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func findContainer(ctx context.Context, c config, service string) (string, error) {
	out, err := docker(ctx, "compose", "-f", c.composeFile, "--profile", c.arm, "ps", "-aq", service)
	if err != nil {
		return "", err
	}
	ids := strings.Fields(out)
	if len(ids) != 1 {
		return "", fmt.Errorf("expected one container for Compose service %q, found %d", service, len(ids))
	}
	return ids[0], nil
}

func (s *stack) container(t *testing.T, service string) string {
	t.Helper()
	id, err := findContainer(s.ctx, s.config, service)
	noError(t, err)
	return id
}

func kill(t *testing.T, id string) {
	t.Helper()
	// Cleanup is registered before killing so a failed test leaves the service running.
	t.Cleanup(func() { start(t, context.Background(), id) })
	_, err := docker(t.Context(), "kill", "-s", "SIGKILL", id)
	noError(t, err)
	_, err = docker(t.Context(), "wait", id)
	noError(t, err)
}

func start(t *testing.T, ctx context.Context, id string) {
	t.Helper()
	_, err := docker(ctx, "start", id)
	noError(t, err)
}

func (s *stack) summary(routingKey string) (int, error) {
	var count int
	err := s.db.QueryRow(s.ctx, "SELECT COALESCE(SUM(count), 0) FROM jammy.summary_1m WHERE routing_key LIKE $1", routingKey).Scan(&count)
	return count, err
}

func (s *stack) keys(prefix string) ([]string, error) {
	p := s3.NewListObjectsV2Paginator(s.s3, &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &prefix})
	var keys []string
	for p.HasMorePages() {
		page, err := p.NextPage(s.ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Contents {
			keys = append(keys, aws.ToString(item.Key))
		}
	}
	return keys, nil
}

func (s *stack) object(key string) ([]byte, error) {
	res, err := s.s3.GetObject(s.ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	return io.ReadAll(res.Body)
}

func createPartition(ctx context.Context, tx pgx.Tx, name string, start, end time.Time) error {
	table := pgx.Identifier{"jammy", name}.Sanitize()
	_, err := tx.Exec(ctx, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s PARTITION OF jammy.raw_events FOR VALUES FROM ('%s') TO ('%s')", table, utc(start), utc(end)))
	return err
}

type lease struct {
	holder string
	epoch  int64
}

type leaseGetter interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
}

func getLease(ctx context.Context, c config, client leaseGetter) (lease, error) {
	out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &c.table, Key: leaseKey(c), ConsistentRead: aws.Bool(true)})
	if err != nil || len(out.Item) == 0 {
		return lease{}, err
	}
	holder, ok := out.Item["holder"].(*ddbtypes.AttributeValueMemberS)
	if !ok {
		return lease{}, fmt.Errorf("missing or invalid lease holder")
	}
	var epoch string
	switch v := out.Item["epoch"].(type) {
	case *ddbtypes.AttributeValueMemberS:
		epoch = v.Value
	case *ddbtypes.AttributeValueMemberN:
		epoch = v.Value
	}
	n, err := strconv.ParseInt(epoch, 10, 64)
	return lease{holder.Value, n}, err
}

func leaseKey(c config) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{c.keyName: &ddbtypes.AttributeValueMemberS{Value: c.keyValue}}
}

func (s *stack) rawStream(t *testing.T) (nats.JetStreamContext, *nats.StreamInfo) {
	t.Helper()
	nc, err := nats.Connect(s.nats, nats.Timeout(5*time.Second))
	noError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	noError(t, err)
	info, err := js.StreamInfo("raw-a1")
	if err == nil {
		return js, info
	}
	for stream := range js.StreamsInfo() {
		if !strings.HasPrefix(stream.Config.Name, "quarantine-") {
			return js, stream
		}
	}
	t.Fatalf("no raw JetStream stream found: %v", err)
	return nil, nil
}

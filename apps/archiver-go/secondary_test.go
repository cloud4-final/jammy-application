package main

import (
	"bytes"
	"context"
	"encoding/pem"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/sourcejs"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	pb "github.com/cloud4-final/jammy-application/libs/go/pb/jammyv1"
	nserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"
)

type fakeObject struct {
	data []byte
	sha  string
}

type fakeArchiveS3 struct {
	mu          sync.Mutex
	objects     map[string]fakeObject
	gets, puts  int
	unavailable bool
	denied      bool
}

func (s *fakeArchiveS3) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/"), "archive/")
	if r.URL.Query().Get("list-type") == "2" {
		var keys []string
		for key := range s.objects {
			if strings.HasPrefix(key, r.URL.Query().Get("prefix")) {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		_, _ = io.WriteString(w, "<ListBucketResult>")
		for _, key := range keys {
			_, _ = io.WriteString(w, "<Contents><Key>")
			_ = xml.EscapeText(w, []byte(key))
			_, _ = io.WriteString(w, "</Key></Contents>")
		}
		_, _ = io.WriteString(w, "</ListBucketResult>")
		return
	}
	object, exists := s.objects[key]
	switch r.Method {
	case http.MethodPut:
		s.puts++
		if s.denied {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if s.unavailable {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if exists && r.Header.Get("If-None-Match") == "*" {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.objects[key] = fakeObject{data, r.Header.Get("X-Amz-Meta-Sha256")}
		w.Header().Set("ETag", `"primary-etag"`)
	case http.MethodGet, http.MethodHead:
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"primary-etag"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(object.data)))
		w.Header().Set("X-Amz-Meta-Sha256", object.sha)
		if r.Method == http.MethodGet {
			s.gets++
			_, _ = w.Write(object.data)
		}
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func testSecondaryStores(t *testing.T) (settings, jetstream.JetStream, pq.S3, *fakeArchiveS3, *fakeArchiveS3) {
	t.Helper()
	server, err := nserver.NewServer(&nserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
	check(t, err)
	go server.Start()
	t.Cleanup(func() { server.Shutdown(); server.WaitForShutdown() })
	if !server.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded JetStream did not start")
	}
	nc, err := nats.Connect(server.ClientURL())
	check(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	check(t, err)

	primary := &fakeArchiveS3{objects: make(map[string]fakeObject)}
	target := &fakeArchiveS3{objects: make(map[string]fakeObject)}
	primaryServer := httptest.NewServer(http.HandlerFunc(primary.serve))
	t.Cleanup(primaryServer.Close)
	targetServer := httptest.NewServer(http.HandlerFunc(target.serve))
	t.Cleanup(targetServer.Close)
	for key, value := range map[string]string{
		"SITE_ID": "test", "S3_BUCKET": "archive", "S3_PREFIX": "garage",
		"S3_ENDPOINT": primaryServer.URL, "S3_FORCE_PATH_STYLE": "true",
		"NATS_URL": server.ClientURL(), "NATS_STREAMS": "raw-test",
		"ARCHIVE_SECONDARY_ENABLED": "true", "S3_SECONDARY_REGION": "us-east-1",
		"S3_SECONDARY_BUCKET": "archive", "S3_SECONDARY_PREFIX": "aws",
		"S3_SECONDARY_ENDPOINT": targetServer.URL, "S3_SECONDARY_FORCE_PATH_STYLE": "true",
		"S3_PRIMARY_ACCESS_KEY_ID": "garage-key", "S3_PRIMARY_SECRET_ACCESS_KEY": "garage-secret",
		"AWS_ACCESS_KEY_ID": "aws-key", "AWS_SECRET_ACCESS_KEY": "aws-secret",
		"STAGE_DIR": t.TempDir(),
	} {
		t.Setenv(key, value)
	}
	cfg, err := load()
	check(t, err)
	client, err := cfg.primaryClient(t.Context())
	check(t, err)
	return cfg, js, pq.S3{Client: client, Bucket: cfg.bucket}, primary, target
}

func rawDelivery(t *testing.T, js jetstream.JetStream) (jetstream.Consumer, jetstream.Msg) {
	t.Helper()
	const name = "raw-test"
	stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: name, Subjects: []string{"jammy.raw." + name}})
	check(t, err)
	consumer, err := stream.CreateConsumer(t.Context(), jetstream.ConsumerConfig{Durable: "archiver", AckWait: 500 * time.Millisecond})
	check(t, err)
	at := time.Now().UTC().Truncate(time.Hour)
	msg := nats.NewMsg("jammy.raw." + name)
	msg.Header.Set("Nats-Msg-Id", "batch")
	msg.Header.Set("Content-Type", "application/x-protobuf")
	msg.Header.Set("Jammy-Ingest-Id", "owner")
	msg.Header.Set("Jammy-Received-At-Ms", strconv.FormatInt(at.UnixMilli(), 10))
	msg.Data, err = proto.Marshal(&pb.EventBatch{BatchId: "batch", Events: []*pb.Event{{
		EventId: "event", RoutingKey: "fixture", Profile: "synth-small", SchemaVersion: 1, EventTimeUnixMs: at.UnixMilli(),
	}}})
	check(t, err)
	_, err = js.PublishMsg(t.Context(), msg)
	check(t, err)
	raw, err := consumer.Next(jetstream.FetchMaxWait(2 * time.Second))
	check(t, err)
	return consumer, raw
}

func configuredArchive(cfg settings, store pq.S3) sourcejs.Archiver {
	return sourcejs.Archiver{Archive: pq.Archive{Objects: store, Dir: cfg.stage, Level: cfg.zstdLevel}, Lateness: cfg.lateness, KeyPrefix: cfg.s3Prefix}
}

func TestSecondaryDisabledKeepsPrimaryPath(t *testing.T) {
	_, js, store, primary, target := testSecondaryStores(t)
	t.Setenv("ARCHIVE_SECONDARY_ENABLED", "false")
	t.Setenv("S3_SECONDARY_BUCKET_FILE", "/missing")
	t.Setenv("S3_PRIMARY_ACCESS_KEY_ID", "")
	t.Setenv("S3_PRIMARY_SECRET_ACCESS_KEY", "")
	cfg, err := load()
	check(t, err)
	if cfg.secondary != nil {
		t.Fatal("disabled configuration created a secondary uploader configuration")
	}
	rawConsumer, raw := rawDelivery(t, js)
	archiver := configuredArchive(cfg, store)
	check(t, archiver.Flush(t.Context(), []jetstream.Msg{raw}))
	retry(t, 2*time.Second, func() error {
		info, err := rawConsumer.Info(t.Context())
		if err == nil && info.NumAckPending != 0 {
			return fmt.Errorf("raw message still pending")
		}
		return err
	})
	if primary.puts == 0 || target.puts != 0 {
		t.Fatalf("primary PUTs=%d secondary PUTs=%d", primary.puts, target.puts)
	}
	if _, err := js.Stream(t.Context(), "archive-secondary-test"); err != jetstream.ErrStreamNotFound {
		t.Fatalf("disabled stream lookup: %v", err)
	}
}

func TestSecondaryCrashRecoversFromPrimary(t *testing.T) {
	cfg, js, store, primary, target := testSecondaryStores(t)
	rawConsumer, raw := rawDelivery(t, js)
	first := configuredArchive(cfg, store)
	second, err := cfg.startSecondary(t.Context(), js, store, noop.NewMeterProvider().Meter("test"))
	check(t, err)
	// End the first process after its validated primary object is written but
	// before its JetStream publish can complete. No manifest should be written.
	first.Archive.Enqueue = func(_ context.Context, object pq.ReplicaObject, data io.ReaderAt) error {
		crashed, cancel := context.WithCancel(t.Context())
		cancel()
		return second.Enqueue(crashed, object, data)
	}
	if err := first.Flush(t.Context(), []jetstream.Msg{raw}); err == nil {
		t.Fatal("flush succeeded without a durable handoff")
	}
	if primary.puts != 1 || target.puts != 0 {
		t.Fatalf("primary PUTs=%d secondary PUTs=%d", primary.puts, target.puts)
	}
	redelivery, err := rawConsumer.Next(jetstream.FetchMaxWait(3 * time.Second))
	check(t, err)
	restarted := configuredArchive(cfg, store)
	restarted.Archive.Enqueue = second.Enqueue
	restarted.EnqueueRecovered = second.EnqueueRecovered
	check(t, restarted.Flush(t.Context(), []jetstream.Msg{redelivery}))
	msg, err := second.consumer.Next(jetstream.FetchMaxWait(2 * time.Second))
	check(t, err)
	before := primary.gets
	second.process(t.Context(), msg)
	if primary.gets != before+1 || target.puts != 1 {
		t.Fatalf("cache miss GETs=%d->%d secondary PUTs=%d", before, primary.gets, target.puts)
	}
	for key, expected := range primary.objects {
		if strings.HasSuffix(key, ".parquet") {
			got := target.objects["aws/"+strings.TrimPrefix(key, "garage/")]
			if !bytes.Equal(got.data, expected.data) {
				t.Fatalf("secondary bytes differ for %s", key)
			}
		}
	}
}

func TestSecondaryRetriesOutageAndTerminatesCorruption(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		t.Run(fmt.Sprintf("corrupt=%v", corrupt), func(t *testing.T) {
			cfg, js, store, primary, target := testSecondaryStores(t)
			if corrupt {
				cfg.secondary.cacheBytes = 0
			}
			worker, err := cfg.startSecondary(t.Context(), js, store, noop.NewMeterProvider().Meter("test"))
			check(t, err)
			target.unavailable = !corrupt
			_, raw := rawDelivery(t, js)
			archiver := configuredArchive(cfg, store)
			archiver.Archive.Enqueue = worker.Enqueue
			check(t, archiver.Flush(t.Context(), []jetstream.Msg{raw}))
			msg, err := worker.consumer.Next(jetstream.FetchMaxWait(2 * time.Second))
			check(t, err)
			for key := range primary.objects {
				if corrupt && strings.HasSuffix(key, ".parquet") {
					primary.objects[key] = fakeObject{data: []byte("corrupted")}
				}
			}
			before := primary.gets
			worker.process(t.Context(), msg)
			if corrupt {
				retry(t, 2*time.Second, func() error {
					info, err := worker.consumer.Info(t.Context())
					if err == nil && info.NumAckPending != 0 {
						return fmt.Errorf("corrupt message was not terminated")
					}
					return err
				})
				if target.puts != 0 || primary.gets != before+1 {
					t.Fatal("corrupt primary bytes were not isolated")
				}
				return
			}
			if len(target.objects) != 0 {
				t.Fatal("outage unexpectedly stored an object")
			}
			target.unavailable = false
			msg, err = worker.consumer.Next(jetstream.FetchMaxWait(8 * time.Second))
			check(t, err)
			meta, err := msg.Metadata()
			check(t, err)
			if meta.NumDelivered != 2 {
				t.Fatalf("secondary delivery count = %d", meta.NumDelivered)
			}
			worker.process(t.Context(), msg)
			if len(target.objects) != 1 || primary.gets != before {
				t.Fatal("secondary did not recover via the cache")
			}
		})
	}
}

func TestSecondaryFullStreamLeavesRawUnacked(t *testing.T) {
	cfg, js, store, primary, _ := testSecondaryStores(t)
	cfg.secondary.maxBytes = 1
	worker, err := cfg.startSecondary(t.Context(), js, store, noop.NewMeterProvider().Meter("test"))
	check(t, err)
	rawConsumer, raw := rawDelivery(t, js)
	archiver := configuredArchive(cfg, store)
	archiver.Archive.Enqueue = worker.Enqueue
	if err := archiver.Flush(t.Context(), []jetstream.Msg{raw}); err == nil {
		t.Fatal("discard-new stream accepted an object beyond its byte limit")
	}
	info, err := rawConsumer.Info(t.Context())
	check(t, err)
	if info.NumAckPending != 1 || primary.puts != 1 {
		t.Fatalf("ack pending=%d primary PUTs=%d", info.NumAckPending, primary.puts)
	}
}

func TestSecondaryWebIdentityIgnoresPrimaryCABundle(t *testing.T) {
	var calls atomic.Int64
	sts := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer sts.Close()
	dir := t.TempDir()
	bundle, token := filepath.Join(dir, "garage-ca.pem"), filepath.Join(dir, "token")
	check(t, os.WriteFile(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: sts.Certificate().Raw}), 0600))
	check(t, os.WriteFile(token, []byte("token"), 0600))
	for key, value := range map[string]string{
		"AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "AWS_CA_BUNDLE": bundle,
		"AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/archive", "AWS_WEB_IDENTITY_TOKEN_FILE": token,
		"AWS_ENDPOINT_URL_STS": sts.URL, "AWS_MAX_ATTEMPTS": "1",
	} {
		t.Setenv(key, value)
	}
	client, err := secondarySettings{region: "us-east-1"}.client(t.Context())
	check(t, err)
	_, err = client.Options().Credentials.Retrieve(t.Context())
	if err == nil || !strings.Contains(err.Error(), "certificate") || calls.Load() != 0 {
		t.Fatalf("STS trusted the primary CA bundle: calls=%d err=%v", calls.Load(), err)
	}
}

func TestSecondaryMetricsExport(t *testing.T) {
	cfg, js, store, _, _ := testSecondaryStores(t)
	common := cfg.Common
	meter, stop, err := obs.Setup("archiver", common)
	check(t, err)
	t.Cleanup(func() { _ = stop(context.Background()) })
	worker, err := cfg.startSecondary(t.Context(), js, store, meter)
	check(t, err)
	_, raw := rawDelivery(t, js)
	archiver := configuredArchive(cfg, store)
	archiver.Archive.Enqueue = worker.Enqueue
	check(t, archiver.Flush(t.Context(), []jetstream.Msg{raw}))
	msg, err := worker.consumer.Next(jetstream.FetchMaxWait(2 * time.Second))
	check(t, err)
	worker.process(t.Context(), msg)
	check(t, worker.refresh(t.Context()))
	response := httptest.NewRecorder()
	obs.MetricsHandler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	body := response.Body.String()
	for _, pattern := range []string{
		`jammy_archiver_secondary_uploads_total\{[^}]*result="ok"[^}]*\} 1`,
		`jammy_archiver_secondary_uploads_total\{[^}]*result="failed"[^}]*\} 0`,
		`jammy_archiver_secondary_cache_hits_total\{[^}]*\} 1`,
		`jammy_archiver_secondary_upload_seconds_bucket\{[^}]*le="0.05"`,
		`jammy_archiver_secondary_backlog_messages\{[^}]*stream_name="archive-secondary-test"[^}]*\} 0`,
		`jammy_archiver_secondary_backlog_bytes\{[^}]*site="test"[^}]*stream_name="archive-secondary-test"`,
		`jammy_archiver_secondary_oldest_age_seconds\{`,
	} {
		if !regexp.MustCompile(pattern).MatchString(body) {
			t.Errorf("metrics missing %s", pattern)
		}
	}
}

func TestSecondaryConfigFailsFast(t *testing.T) {
	for name, value := range map[string]string{
		"S3_SECONDARY_BUCKET": "", "S3_SECONDARY_REGION": "", "S3_PRIMARY_ACCESS_KEY_ID": "",
		"ARCHIVE_SECONDARY_CONCURRENCY": "0", "S3_SECONDARY_STORAGE_CLASS": "COLD",
	} {
		t.Run(name, func(t *testing.T) {
			testSecondaryStores(t)
			t.Setenv(name, value)
			if _, err := load(); err == nil {
				t.Fatalf("%s=%q was accepted", name, value)
			}
		})
	}
}

func TestSecondaryRunWiresDualWrite(t *testing.T) {
	_, js, _, _, target := testSecondaryStores(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	t.Setenv("ADMIN_PORT", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	check(t, listener.Close())
	t.Setenv("ARCHIVE_FLUSH_SECONDS", "1")
	cfg, err := load()
	check(t, err)
	_, raw := rawDelivery(t, js)
	check(t, raw.Nak())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cfg.run(ctx) }()
	defer func() { cancel(); check(t, <-done) }()
	retry(t, 20*time.Second, func() error {
		target.mu.Lock()
		defer target.mu.Unlock()
		if len(target.objects) == 0 {
			return fmt.Errorf("no secondary object")
		}
		return nil
	})
}

func TestSecondaryAccessDeniedStaysInBacklog(t *testing.T) {
	cfg, js, store, _, target := testSecondaryStores(t)
	worker, err := cfg.startSecondary(t.Context(), js, store, noop.NewMeterProvider().Meter("test"))
	check(t, err)
	target.denied = true
	_, raw := rawDelivery(t, js)
	archiver := configuredArchive(cfg, store)
	archiver.Archive.Enqueue = worker.Enqueue
	check(t, archiver.Flush(t.Context(), []jetstream.Msg{raw}))
	msg, err := worker.consumer.Next(jetstream.FetchMaxWait(2 * time.Second))
	check(t, err)
	worker.process(t.Context(), msg)
	check(t, worker.refresh(t.Context()))
	target.denied = false
	msg, err = worker.consumer.Next(jetstream.FetchMaxWait(8 * time.Second))
	check(t, err)
	worker.process(t.Context(), msg)
	if len(target.objects) != 1 {
		t.Fatal("object was dropped after an access error")
	}
}

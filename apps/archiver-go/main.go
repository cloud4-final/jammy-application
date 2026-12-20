package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/exportdb"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/sourcejs"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/dbx"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/natsx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type settings struct {
	config.Common
	streams                          []string
	consumer, stage, bucket          string
	s3Prefix                         string
	flushInterval, lateness, ackWait time.Duration
	flushBytes, uploadBPS            int64
	zstdLevel                        int
	primaryCredentials               aws.CredentialsProvider
	// secondary is nil unless ARCHIVE_SECONDARY_ENABLED is true.
	secondary *secondarySettings
}

func load() (settings, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return settings{}, err
	}
	cfg := settings{Common: common}
	for _, item := range []struct {
		name, fallback string
		dest           *string
	}{
		{"CONSUMER_NAME", "archiver", &cfg.consumer},
		{"STAGE_DIR", "/stage", &cfg.stage},
		{"S3_BUCKET", "", &cfg.bucket},
	} {
		value, err := config.Lookup(item.name, item.fallback)
		if err != nil {
			return cfg, err
		}
		if value == "" {
			return cfg, fmt.Errorf("%s is required", item.name)
		}
		*item.dest = value
	}
	for _, item := range []struct {
		name, fallback string
		dest           *time.Duration
	}{
		{"ARCHIVE_FLUSH_SECONDS", "10", &cfg.flushInterval},
		{"SEAL_LATENESS", "10m", &cfg.lateness},
	} {
		value, err := config.Lookup(item.name, item.fallback)
		if err != nil {
			return cfg, err
		}
		*item.dest, err = config.ParseDuration(item.name, value)
		if err != nil {
			return cfg, err
		}
	}
	if cfg.flushInterval == 0 {
		return cfg, errors.New("ARCHIVE_FLUSH_SECONDS must be positive")
	}
	for _, item := range []struct {
		name, fallback string
		dest           *int64
	}{
		{"ARCHIVE_FLUSH_BYTES", "64MiB", &cfg.flushBytes},
		{"ARCHIVE_MAX_UPLOAD_BPS", "0", &cfg.uploadBPS},
	} {
		value, err := config.Lookup(item.name, item.fallback)
		if err != nil {
			return cfg, err
		}
		*item.dest, err = config.ParseSize(value)
		if err != nil {
			return cfg, fmt.Errorf("invalid %s", item.name)
		}
	}
	if cfg.flushBytes == 0 {
		return cfg, errors.New("ARCHIVE_FLUSH_BYTES must be positive")
	}
	level, err := config.Lookup("ARCHIVE_ZSTD_LEVEL", "1")
	if err != nil {
		return cfg, err
	}
	cfg.zstdLevel, err = strconv.Atoi(level)
	if err != nil || cfg.zstdLevel < 1 || cfg.zstdLevel > 22 {
		return cfg, errors.New("ARCHIVE_ZSTD_LEVEL must be in 1..22")
	}
	cfg.s3Prefix, err = s3x.Prefix()
	if err != nil {
		return cfg, err
	}
	if cfg.PipelineMode == "jetstream" {
		natsURL, err := config.Lookup("NATS_URL", "")
		if err != nil {
			return cfg, err
		}
		if natsURL == "" {
			return cfg, errors.New("NATS_URL is required")
		}
		if err := natsx.ValidateURL(natsURL); err != nil {
			return cfg, err
		}
		streams, err := config.Lookup("NATS_STREAMS", "")
		if err != nil {
			return cfg, err
		}
		cfg.streams, err = config.ParseList(streams)
		if err != nil {
			return cfg, fmt.Errorf("invalid NATS_STREAMS: %w", err)
		}
		seen := make(map[string]struct{}, len(cfg.streams))
		for _, stream := range cfg.streams {
			if _, duplicate := seen[stream]; duplicate {
				return cfg, fmt.Errorf("invalid NATS_STREAMS: duplicate stream %q", stream)
			}
			seen[stream] = struct{}{}
		}
	} else {
		if _, err := dbx.LoadConfig(); err != nil {
			return cfg, err
		}
	}
	const ackWaitName = "ACK_WAIT_SECONDS"
	const overhead = 60 * time.Second
	fallback := ""
	if cfg.flushInterval > (time.Duration(math.MaxInt64)-overhead)/3 {
		_, hasValue := os.LookupEnv(ackWaitName)
		_, hasFile := os.LookupEnv(ackWaitName + "_FILE")
		if !hasValue && !hasFile {
			return cfg, errors.New("ARCHIVE_FLUSH_SECONDS is too large to derive ACK_WAIT_SECONDS")
		}
	} else {
		fallback = strconv.FormatInt(int64((3*cfg.flushInterval+overhead)/time.Second), 10)
	}
	ack, err := config.Lookup(ackWaitName, fallback)
	if err != nil {
		return cfg, err
	}
	cfg.ackWait, err = config.ParseDuration(ackWaitName, ack)
	if err != nil || cfg.ackWait == 0 {
		return cfg, errors.New("invalid ACK_WAIT_SECONDS")
	}
	return cfg, cfg.loadSecondary()
}

// s3ResponseHeaderTimeout bounds the wait for response headers after the
// request body is sent, so a stalled S3 call fails instead of hanging a flush.
const s3ResponseHeaderTimeout = 60 * time.Second

// withResponseHeaderTimeout sets only the response header timeout. A
// BuildableClient keeps its earlier transport options, such as the
// AWS_CA_BUNDLE root CAs, and applies this one on a cloned transport.
func withResponseHeaderTimeout(opts s3.Options, d time.Duration) s3.Options {
	set := func(t *http.Transport) { t.ResponseHeaderTimeout = d }
	switch c := opts.HTTPClient.(type) {
	case *awshttp.BuildableClient:
		opts.HTTPClient = c.WithTransportOptions(set)
	case nil:
		opts.HTTPClient = awshttp.NewBuildableClient().WithTransportOptions(set)
	}
	return opts
}

func consumerConfig(cfg settings, stream string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable: cfg.consumer, AckPolicy: jetstream.AckExplicitPolicy, AckWait: cfg.ackWait,
		// MaxDeliver -1 is unlimited: a batch whose upload keeps failing with a
		// transient error stays in JetStream until the upload succeeds.
		FilterSubject: "jammy.raw." + stream, MaxDeliver: -1,
	}
}

// archiveMetrics holds the seal and batch-commit counters.
type archiveMetrics struct {
	seals, messages, rows metric.Int64Counter
}

// newArchiveMetrics registers the counters and pre-initialises every
// result and stream series to 0, so rate() and absent() work before the
// first event.
func newArchiveMetrics(meter metric.Meter, streams []string) (archiveMetrics, error) {
	seals, e1 := meter.Int64Counter("jammy_archiver_seals")
	messages, e2 := meter.Int64Counter("jammy_archiver_messages")
	rows, e3 := meter.Int64Counter("jammy_archiver_rows")
	if err := errors.Join(e1, e2, e3); err != nil {
		return archiveMetrics{}, err
	}
	ctx := context.Background()
	for _, result := range []string{"ok", "conflict", "error"} {
		seals.Add(ctx, 0, metric.WithAttributes(attribute.String("result", result)))
	}
	for _, stream := range streams {
		messages.Add(ctx, 0, metric.WithAttributes(attribute.String("stream_name", stream)))
		rows.Add(ctx, 0, metric.WithAttributes(attribute.String("stream_name", stream)))
	}
	return archiveMetrics{seals, messages, rows}, nil
}

func (m archiveMetrics) seal(ctx context.Context, result string) {
	m.seals.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m archiveMetrics) committed(ctx context.Context, stream string, messages, rows int) {
	attrs := metric.WithAttributes(attribute.String("stream_name", stream))
	m.messages.Add(ctx, int64(messages), attrs)
	m.rows.Add(ctx, int64(rows), attrs)
}

// logStartup logs the non-secret configuration once per process start.
func logStartup(ctx context.Context, cfg settings) {
	slog.InfoContext(ctx, "Archiver started",
		"site", cfg.SiteID, "mode", cfg.PipelineMode, "streams", cfg.streams, "consumer", cfg.consumer,
		"bucket", cfg.bucket, "prefix", cfg.s3Prefix, "flush_interval", cfg.flushInterval.String(),
		"flush_bytes", cfg.flushBytes, "lateness", cfg.lateness.String(), "ack_wait", cfg.ackWait.String(),
		"secondary", cfg.secondary != nil)
}

type streamStatus struct {
	name    string
	ready   atomic.Bool
	unacked atomic.Int64
}

func (cfg settings) run(ctx context.Context) error {
	if err := logx.Setup("archiver", cfg.Common); err != nil {
		return err
	}
	logStartup(ctx, cfg)
	// stopBy is the single shutdown deadline shared by every shutdown step.
	// It is set when shutdown starts, or on first use if run fails early.
	var stopBy time.Time
	shutdownContext := func() (context.Context, context.CancelFunc) {
		if stopBy.IsZero() {
			stopBy = time.Now().Add(cfg.ShutdownTimeout - time.Second)
		}
		return context.WithDeadline(context.Background(), stopBy)
	}
	meter, stop, err := obs.Setup("archiver", cfg.Common)
	if err != nil {
		return err
	}
	defer func() {
		shutdown, cancel := shutdownContext()
		defer cancel()
		_ = stop(shutdown)
	}()
	if err := prepareStage(cfg.stage); err != nil {
		return err
	}
	client, err := cfg.primaryClient(ctx)
	if err != nil {
		return err
	}
	objects := pq.S3{Client: client, Bucket: cfg.bucket, Limit: cfg.uploadBPS}
	if cfg.uploadBPS > 0 {
		objects.UploadSlot = make(chan struct{}, 1)
	}

	var nc *nats.Conn
	var js jetstream.JetStream
	var pool *pgxpool.Pool
	if cfg.PipelineMode == "jetstream" {
		nc, err = natsx.Connect()
		if err != nil {
			return err
		}
		defer nc.Close()
		js, err = jetstream.New(nc)
		if err != nil {
			return err
		}
	} else {
		pool, err = dbx.Open(ctx)
		if err != nil {
			return err
		}
		defer pool.Close()
		if cfg.secondary != nil {
			nc, err = natsx.Connect()
			if err != nil {
				return err
			}
			defer nc.Close()
			js, err = jetstream.New(nc)
			if err != nil {
				return err
			}
		}
	}
	streams := make([]streamStatus, len(cfg.streams))
	for i, stream := range cfg.streams {
		streams[i].name = stream
	}
	ready := func(ctx context.Context) bool {
		return isReady(ctx, cfg.bucket, cfg.s3Prefix, client, pool, nc, js, streams)
	}
	probe := admin.New(cfg.AdminPort, map[string]func(context.Context) bool{"dependencies": ready})
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		shutdown, cancel := shutdownContext()
		defer cancel()
		_ = probe.Shutdown(shutdown)
	}()
	files, e1 := meter.Int64Counter("jammy_archiver_files")
	bytes, e2 := meter.Int64Counter("jammy_archiver_upload_bytes")
	rawBytes, e7 := meter.Int64Counter("jammy_archiver_raw_bytes")
	duration, e3 := meter.Float64Histogram("jammy_archiver_upload_duration", metric.WithUnit("s"))
	unacked, e4 := meter.Int64ObservableGauge("jammy_archiver_unacked_messages")
	sealConflicts, e5 := meter.Int64Counter("jammy_archiver_seal_conflicts")
	archived, e6 := newArchiveMetrics(meter, cfg.streams)
	lockTimeouts, e8 := meter.Int64Counter("jammy_archiver_detach_lock_timeouts")
	if err := errors.Join(e1, e2, e3, e4, e5, e6, e7, e8); err != nil {
		return err
	}
	registration, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		var total int64
		for i := range streams {
			total += streams[i].unacked.Load()
		}
		o.ObserveInt64(unacked, total)
		return nil
	}, unacked)
	if err != nil {
		return err
	}
	defer func() { _ = registration.Unregister() }()
	recordFile := func(ctx context.Context, result string) {
		files.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	}
	recordRetry := func(ctx context.Context, reason string) {
		files.Add(ctx, 1, metric.WithAttributes(
			attribute.String("result", "retry"),
			attribute.String("reason", reason),
		))
	}
	archive := pq.Archive{Objects: objects, Dir: cfg.stage, Level: cfg.zstdLevel,
		Uploaded: func(ctx context.Context, size int64, elapsed time.Duration) {
			bytes.Add(ctx, size)
			duration.Record(ctx, elapsed.Seconds())
		},
		UploadedRaw: func(ctx context.Context, n int64) { rawBytes.Add(ctx, n) },
		Written:     func(ctx context.Context) { recordFile(ctx, "ok") },
	}

	var workers sync.WaitGroup
	var recovered func(context.Context, string, string) error
	if cfg.secondary != nil {
		// Primary archiving cannot hand off without the backlog stream, so wait
		// for it instead of exiting while NATS is unavailable.
		var replica *secondaryUploader
		for {
			replica, err = cfg.startSecondary(ctx, js, objects, meter)
			if err == nil {
				break
			}
			slog.WarnContext(ctx, "Secondary archive setup failed", "error", err)
			if pause(ctx, sourcejs.RetryWait); ctx.Err() != nil {
				return nil
			}
		}
		defer func() { _ = replica.registration.Unregister() }()
		archive.Enqueue, recovered = replica.Enqueue, replica.EnqueueRecovered
		workers.Go(func() { replica.run(ctx) })
	}
	tracer := otel.Tracer("jammy.archiver")
	if pool != nil {
		exporter := exportdb.Exporter{Pool: pool, Archive: archive, Lateness: cfg.lateness, KeyPrefix: cfg.s3Prefix}
		workers.Go(func() {
			for ctx.Err() == nil {
				work, span := tracer.Start(context.WithoutCancel(ctx), "archive.export")
				exported, err := exporter.ExportNext(work)
				lockTimeout := exportdb.IsLockTimeout(err)
				if lockTimeout {
					lockTimeouts.Add(work, 1)
				}
				if err != nil {
					reason := sourcejs.RetryReason(err)
					recordRetry(work, reason)
					span.RecordError(err)
					span.SetStatus(codes.Error, err.Error())
					slog.WarnContext(work, "Direct DB archive export failed", "reason", reason, "error", err)
					if lockTimeout && exporter.LockTimeoutAlert() {
						slog.ErrorContext(work, "Direct DB archive export hit 55P03 lock_timeout repeatedly", "backoff", exporter.LockBackoff(), "error", err)
					}
				}
				span.End()
				if lockTimeout {
					pause(ctx, max(sourcejs.RetryWait, exporter.LockBackoff()))
				} else if err != nil {
					pause(ctx, sourcejs.RetryWait)
				} else if !exported {
					pause(ctx, cfg.flushInterval)
				}
			}
		})
	} else {
		archiver := sourcejs.Archiver{
			Archive: archive, Lateness: cfg.lateness, KeyPrefix: cfg.s3Prefix,
			EnqueueRecovered: recovered,
			Poison:           func(ctx context.Context) { recordFile(ctx, "poison") },
			SealResult:       archived.seal,
			Committed:        archived.committed,
			SealConflict: func(ctx context.Context, owner string) {
				sealConflicts.Add(ctx, 1, metric.WithAttributes(attribute.String("ingest", owner)))
			},
		}
		for i, stream := range cfg.streams {
			workers.Go(func() {
				status := &streams[i]
				for ctx.Err() == nil {
					if nc.IsConnected() {
						consumer, err := js.CreateOrUpdateConsumer(ctx, stream, consumerConfig(cfg, stream))
						if err == nil {
							status.ready.Store(true)
							slog.InfoContext(ctx, "JetStream consumer ready", "stream", stream, "consumer", cfg.consumer)
							err = sourcejs.Run(ctx, consumer, cfg.flushBytes, cfg.flushInterval, cfg.ackWait, drainBudget(cfg.ShutdownTimeout), func(work context.Context, messages []jetstream.Msg) error {
								parent, links := sourcejs.FlushTraceContext(work, messages)
								work, span := tracer.Start(parent, "archive.flush", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(links...))
								defer span.End()
								err := archiver.Flush(work, messages)
								if err != nil {
									span.RecordError(err)
									span.SetStatus(codes.Error, err.Error())
									slog.WarnContext(work, "JetStream archive flush failed", "reason", sourcejs.RetryReason(err), "error", err)
								}
								return err
							}, func(n int) { status.unacked.Store(int64(n)) }, func(ctx context.Context) { recordFile(ctx, "dead_letter") }, recordRetry)
						}
						if err != nil && ctx.Err() == nil {
							slog.WarnContext(ctx, "JetStream archive consumer unavailable", "stream", stream, "error", err)
						}
					}
					status.ready.Store(false)
					pause(ctx, sourcejs.RetryWait)
				}
			})
		}
	}
	<-ctx.Done()
	stopBy = time.Now().Add(cfg.ShutdownTimeout - time.Second)
	probe.SetDraining()
	slog.Info("Archiver shutting down, draining pending batches", "shutdown_timeout", cfg.ShutdownTimeout.String())
	workers.Wait()
	slog.Info("Archiver stopped")
	return nil
}

func isReady(ctx context.Context, bucket, prefix string, client *s3.Client, pool *pgxpool.Pool, nc *nats.Conn, js jetstream.JetStream, streams []streamStatus) bool {
	check, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if pool != nil {
		if err := pool.Ping(check); err != nil {
			return false
		}
	} else {
		if nc == nil || !nc.IsConnected() || nc.FlushWithContext(check) != nil {
			return false
		}
		for i := range streams {
			if !streams[i].ready.Load() {
				return false
			}
			if _, err := js.Stream(check, streams[i].name); err != nil {
				return false
			}
		}
	}
	return s3Ready(check, client, bucket, prefix)
}

func s3Ready(ctx context.Context, client *s3.Client, bucket, prefix string) bool {
	check, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	// HeadBucket sends no prefix, so an IAM s3:prefix condition denies it.
	input := &s3.ListObjectsV2Input{Bucket: &bucket, MaxKeys: aws.Int32(1)}
	if prefix != "" {
		input.Prefix = &prefix
	}
	_, err := client.ListObjectsV2(check, input)
	return err == nil
}

func prepareStage(dir string) error {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !strings.HasPrefix(name, "jammy-") || !strings.HasSuffix(name, ".parquet") {
			continue
		}
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func drainBudget(shutdownTimeout time.Duration) time.Duration {
	if shutdownTimeout <= 0 {
		return 0
	}
	return shutdownTimeout - min(2*time.Second, shutdownTimeout/4)
}

func pause(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func main() {
	cfg, err := load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if len(os.Args) > 1 && os.Args[1] == "seal" {
		if err := cfg.runSeal(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	lifecycle.Run(cfg.run, cfg.ShutdownTimeout)
}

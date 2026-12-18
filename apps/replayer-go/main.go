// Command replayer re-sends the batches Site B buffered in raw-b to Site A ingest
// after A returns, and "replayer reconcile" checks that A holds all of them.
// It never deletes from raw-b; an operator deletes after reconcile reports OK.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/hmacauth"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/natsx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric"
)

type settings struct {
	config.Common
	stream, consumer, bucket string
	targets                  []string
	secret                   []byte
	interval                 time.Duration
	holder, table            string
	keyName, keyValue        string
	dynamoEndpoint           string
	selection                []selectedBatch
	expectedEpoch            int64
	jetStreamDomain          string
}

func lookup(name, fallback string, required bool) (string, error) {
	value, err := config.Lookup(name, fallback)
	if err == nil && required && value == "" {
		err = fmt.Errorf("%s is required", name)
	}
	return value, err
}

// loadStore reads the settings shared by replay and reconcile.
func loadStore() (stream, bucket string, err error) {
	if stream, err = lookup("REPLAY_STREAM", "raw-b", true); err != nil {
		return "", "", err
	}
	bucket, err = lookup("REPLAY_RECEIPTS_BUCKET", "replay-receipts", true)
	return stream, bucket, err
}

func load() (settings, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return settings{}, err
	}
	cfg := settings{Common: common}
	if cfg.stream, cfg.bucket, err = loadStore(); err != nil {
		return settings{}, err
	}
	for _, s := range []struct {
		name, fallback string
		dest           *string
	}{
		{"REPLAY_CONSUMER", "replayer", &cfg.consumer},
		{"REPLAY_LEASE_HOLDER", "", &cfg.holder},
		{"LEASE_TABLE", "", &cfg.table},
		{"LEASE_KEY_NAME", "lease_id", &cfg.keyName},
		{"LEASE_KEY_VALUE", "db-primary", &cfg.keyValue},
	} {
		if *s.dest, err = lookup(s.name, s.fallback, true); err != nil {
			return settings{}, err
		}
	}
	if cfg.dynamoEndpoint, err = config.Lookup("DYNAMODB_ENDPOINT", ""); err != nil {
		return settings{}, err
	}
	targets, err := lookup("REPLAY_TARGETS", "", true)
	if err != nil {
		return settings{}, err
	}
	if cfg.targets, err = config.ParseList(targets); err != nil {
		return settings{}, fmt.Errorf("invalid REPLAY_TARGETS: %w", err)
	}
	for i, target := range cfg.targets {
		// The signature covers the path /v1/batches, so a target is scheme://host[:port] only.
		parsed, err := url.Parse(strings.TrimRight(target, "/"))
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
			parsed.Path != "" || parsed.RawQuery != "" || parsed.User != nil {
			return settings{}, errors.New("invalid REPLAY_TARGETS: expected http(s)://host[:port] without a path")
		}
		cfg.targets[i] = parsed.String()
	}
	if err := cfg.loadSelection(); err != nil {
		return settings{}, err
	}
	// REPLAY_RATE_PER_SECOND caps POST attempts per second, failover attempts included.
	rate, err := lookup("REPLAY_RATE_PER_SECOND", "5", true)
	if err != nil {
		return settings{}, err
	}
	perSecond, err := strconv.ParseUint(rate, 10, 16)
	if err != nil || perSecond == 0 {
		return settings{}, errors.New("invalid REPLAY_RATE_PER_SECOND")
	}
	cfg.interval = time.Second / time.Duration(perSecond)
	keysFile, err := lookup("REPLAY_KEYS_FILE", "", true)
	if err != nil {
		return settings{}, err
	}
	if cfg.secret, err = replaySecret(keysFile); err != nil {
		return settings{}, err
	}
	return cfg, nil
}

// replaySecret reads the "replay" key from a JSON key file, the same file ingest mounts.
func replaySecret(path string) ([]byte, error) {
	invalid := errors.New("invalid REPLAY_KEYS_FILE: expected {\"replay\": \"<secret>\"}")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, invalid
	}
	var keys map[string]string
	if json.Unmarshal(data, &keys) != nil || keys[hmacauth.ReplayKeyID] == "" {
		return nil, invalid
	}
	return []byte(keys[hmacauth.ReplayKeyID]), nil
}

// openStore binds the raw stream and the receipt bucket. It refuses a stream
// whose retention is not limits: there an ACK could delete the message.
func openStore(ctx context.Context, js jetstream.JetStream, name, bucket string) (jetstream.Stream, jetstream.KeyValue, error) {
	stream, err := js.Stream(ctx, name)
	if err != nil {
		return nil, nil, fmt.Errorf("stream %s: %w", name, err)
	}
	if stream.CachedInfo().Config.Retention != jetstream.LimitsPolicy {
		return nil, nil, fmt.Errorf("stream %s retention is not limits; an ACK could delete messages", name)
	}
	kv, err := js.KeyValue(ctx, bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		kv, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket: bucket, Storage: jetstream.FileStorage, Replicas: stream.CachedInfo().Config.Replicas,
		})
	}
	if err != nil {
		return nil, nil, fmt.Errorf("receipt bucket %s: %w", bucket, err)
	}
	return stream, kv, nil
}

func newReplayer(ctx context.Context, js jetstream.JetStream, cfg settings, lease leaseReader, meter metric.Meter) (*replayer, error) {
	guard := &leaseGuard{
		table: lease, tableName: cfg.table, holder: cfg.holder, epoch: cfg.expectedEpoch, now: time.Now,
		key: map[string]types.AttributeValue{cfg.keyName: &types.AttributeValueMemberS{Value: cfg.keyValue}},
	}
	if err := guard.Check(ctx); err != nil {
		return nil, err
	}
	stream, kv, err := openStore(ctx, js, cfg.stream, cfg.bucket)
	if err != nil {
		return nil, err
	}
	r := &replayer{
		receipts: kv, lease: guard, client: &http.Client{Timeout: 15 * time.Second},
		targets: cfg.targets, secret: cfg.secret, interval: cfg.interval, retry: 5 * time.Second, now: time.Now,
		stream: stream, selection: cfg.selection,
	}
	if r.batches, err = meter.Int64Counter("jammy_replayer_batches"); err != nil {
		return nil, err
	}
	if len(cfg.selection) != 0 {
		return r, nil
	}
	consumer, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: cfg.consumer, AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy,
		MaxAckPending: 1, AckWait: time.Minute,
	})
	if err != nil {
		return nil, err
	}
	r.consumer = consumer
	_, err = meter.Int64ObservableGauge("jammy_replayer_pending",
		metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
			info, err := consumer.Info(ctx)
			if err != nil {
				return err
			}
			o.Observe(int64(info.NumPending) + int64(info.NumAckPending))
			return nil
		}))
	return r, err
}

func (cfg settings) run(ctx context.Context) error {
	meter, stopTelemetry, err := obs.Setup("replayer", cfg.Common)
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = stopTelemetry(stop)
	}()
	if err := logx.Setup("replayer", cfg.Common); err != nil {
		return err
	}
	slog.Info("replayer started", "stream", cfg.stream, "consumer", cfg.consumer, "targets", len(cfg.targets),
		"rate_per_second", time.Second/cfg.interval, "lease_holder", cfg.holder)
	probe := admin.New(cfg.AdminPort, nil)
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = probe.Shutdown(stop)
	}()
	nc, err := natsx.Connect()
	if err != nil {
		return err
	}
	defer nc.Close()
	var js jetstream.JetStream
	if cfg.jetStreamDomain == "" {
		js, err = jetstream.New(nc)
	} else {
		js, err = jetstream.NewWithDomain(nc, cfg.jetStreamDomain)
	}
	if err != nil {
		return err
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRetryMaxAttempts(1),
		awsconfig.WithHTTPClient(awshttp.NewBuildableClient().WithTimeout(5*time.Second)))
	if err != nil {
		return err
	}
	table := dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		if cfg.dynamoEndpoint != "" {
			o.BaseEndpoint = aws.String(cfg.dynamoEndpoint)
		}
	})
	r, err := newReplayer(ctx, js, cfg, table, meter)
	if err != nil {
		return err
	}
	return r.Run(ctx)
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "reconcile" {
		os.Exit(reconcileMain(os.Args[2:]))
	}
	if len(os.Args) > 1 && os.Args[1] == "selected" && os.Getenv("REPLAY_SELECTION_FILE") == "" {
		fmt.Fprintln(os.Stderr, "selected replay requires REPLAY_SELECTION_FILE")
		os.Exit(1)
	}
	cfg, err := load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.ShutdownTimeout)
}

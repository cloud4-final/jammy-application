package main

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	nserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric/noop"
)

func TestSelectedReplayWithScopedNATSPermissions(t *testing.T) {
	const domain = "jammy-b"
	// The server maps JetStream domain subjects to local subjects before applying publish permissions.
	const prefix = "$JS.API."
	const bucket = "replay-receipts-b2-1216-selected"
	const kvStream = "KV_" + bucket
	const kvSubject = "$KV." + bucket + "."

	allow := []string{
		prefix + "STREAM.INFO.raw-b",
		prefix + "STREAM.MSG.GET.raw-b",
		prefix + "DIRECT.GET.raw-b",
		prefix + "STREAM.INFO." + kvStream,
	}
	for seq := 191; seq <= 199; seq++ {
		key := kvSubject + strconv.Itoa(seq)
		allow = append(allow, prefix+"DIRECT.GET."+kvStream+"."+key, key)
	}
	b, err := nserver.NewServer(&nserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true,
		JetStreamDomain: domain, StoreDir: t.TempDir(), NoSigs: true, Users: []*nserver.User{
			{Username: "fixture-admin", Password: "fixture-admin"},
			{Username: "fixture-selected", Password: "fixture-selected", Permissions: &nserver.Permissions{
				Publish: &nserver.SubjectPermission{Allow: allow}, Subscribe: &nserver.SubjectPermission{Allow: []string{"_INBOX.>"}},
			}},
		}})
	check(t, err)
	go b.Start()
	t.Cleanup(func() { b.Shutdown(); b.WaitForShutdown() })
	if !b.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded broker did not start")
	}
	violations := make(chan error, 16)
	open := func(account string) jetstream.JetStream {
		t.Helper()
		c, err := nats.Connect(b.ClientURL(), nats.UserInfo(account, account), nats.ErrorHandler(
			func(_ *nats.Conn, _ *nats.Subscription, err error) {
				select {
				case violations <- err:
				default:
				}
			}))
		check(t, err)
		t.Cleanup(c.Close)
		js, err := jetstream.NewWithDomain(c, domain, jetstream.WithDefaultTimeout(2*time.Second))
		check(t, err)
		return js
	}
	admin, worker := open("fixture-admin"), open("fixture-selected")
	raw, err := admin.CreateStream(t.Context(), jetstream.StreamConfig{Name: "raw-b", Subjects: []string{"jammy.raw.raw-b"},
		Retention: jetstream.LimitsPolicy, AllowDirect: true, FirstSeq: 190})
	check(t, err)
	_, err = admin.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: bucket})
	check(t, err)
	other, err := admin.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: "outside-replay"})
	check(t, err)
	f := &fixture{t: t, js: admin, raw: raw, a2: newIngest(t),
		lease: &fakeLease{item: leaseItem("site-a", 7, time.Now().Add(time.Minute).Unix())}}
	for _, id := range []string{"before", "selected", "after"} {
		f.publish(id, time.Now(), false, id+"-event")
	}
	cfg := selectedFixtureSettings(f, selectedFixtureBatch(f, 191))
	cfg.bucket = bucket
	meter := noop.NewMeterProvider().Meter("test")
	for range 2 {
		r, err := newReplayer(t.Context(), worker, cfg, f.lease, meter)
		check(t, err)
		check(t, r.Run(t.Context()))
	}
	if got := f.a2.Posts(); !slices.Equal(got, []string{"selected"}) {
		t.Fatalf("selected worker POSTs: %v", got)
	}
	assertDenied := func(label string, do func(context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
		defer cancel()
		if err := do(ctx); err == nil {
			t.Errorf("worker unexpectedly allowed: %s", label)
		}
		select {
		case err := <-violations:
			if !errors.Is(err, nats.ErrPermissionViolation) {
				t.Errorf("%s: expected a permission violation, got %v", label, err)
			}
		case <-time.After(time.Second):
			t.Errorf("%s: server did not report a permission violation", label)
		}
	}
	workerRaw, err := worker.Stream(t.Context(), "raw-b")
	check(t, err)
	assertDenied("publish original", func(ctx context.Context) error {
		_, err := worker.Publish(ctx, "jammy.raw.raw-b", []byte("unexpected fixture write"))
		return err
	})
	assertDenied("delete original", func(ctx context.Context) error { return workerRaw.DeleteMsg(ctx, 191) })
	assertDenied("create consumer", func(ctx context.Context) error {
		_, err := workerRaw.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "unexpected-fixture-consumer"})
		return err
	})
	assertDenied("create another bucket", func(ctx context.Context) error {
		_, err := worker.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "unexpected-fixture-bucket"})
		return err
	})
	assertDenied("read another bucket", func(ctx context.Context) error {
		_, err := worker.KeyValue(ctx, "outside-replay")
		return err
	})
	kv, err := worker.KeyValue(t.Context(), bucket)
	check(t, err)
	assertDenied("write outside the selected receipt keys", func(ctx context.Context) error {
		_, err := kv.Create(ctx, "190", []byte("unexpected fixture receipt"))
		return err
	})
	if _, err := other.Get(t.Context(), "191"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("unexpected receipt in other bucket: %v", err)
	}
	info, err := raw.Info(t.Context())
	check(t, err)
	if info.State.Msgs != 3 || info.State.Consumers != 0 {
		t.Fatalf("original stream changed: %+v", info.State)
	}
}

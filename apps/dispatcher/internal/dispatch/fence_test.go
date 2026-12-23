package dispatch

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease/leasetest"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/testdb"
	"github.com/jackc/pgx/v5/pgconn"
)

const farFuture = 1 << 40

func leaseOptions(holder string, clock *fakeClock) lease.Options {
	return lease.Options{Holder: holder, KeyName: "lease_id", KeyValue: "db-primary", AutoAcquire: true,
		TTL: 15 * time.Second, Renew: 5 * time.Second, Fence: 10 * time.Second, Clock: clock.Now}
}

func newDispatcher(t *testing.T, opts Options) *Dispatcher {
	t.Helper()
	d, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// row renders publishLease arguments for comparison.
func row(args []any) string {
	if len(args) != 5 {
		return fmt.Sprint(args)
	}
	return fmt.Sprintf("%v %v %v %v %.0f", args[0], args[1], args[2], args[3], args[4])
}

func TestUnpublishedRenewalRetriesOnlyWhileFresh(t *testing.T) {
	for _, failed := range []any{pgconn.NewCommandTag("INSERT 0 0"), errors.New("database unavailable")} {
		for _, retryAfter := range []time.Duration{time.Second, 11 * time.Second} {
			t.Run(fmt.Sprintf("%v/%v", failed, retryAfter), func(t *testing.T) {
				ctx := context.Background()
				clock := newClock(100)
				table := &leasetest.Table{}
				table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: farFuture})
				l := lease.New(table, leaseOptions("site-a", clock))
				fl := &fakeLeader{gen: 1, results: []any{failed, pgconn.NewCommandTag("INSERT 0 1")}}
				d := newDispatcher(t, Options{Leader: fl, Lease: l, SiteID: "site-a", Clock: clock.Now})

				err := d.RenewLease(ctx)
				if _, isErr := failed.(error); isErr != (err != nil) {
					t.Fatalf("renew error %v", err)
				}
				renewal := l.Renewal()
				if d.ActiveLease(ctx).Active {
					t.Fatal("unpublished renewal is active")
				}
				if err := d.FenceIfStale(ctx); err != nil || fl.releaseCount() != 0 {
					t.Fatalf("fresh renewal fenced: %v releases=%d", err, fl.releaseCount())
				}

				clock.Advance(retryAfter)
				if retryAfter < l.Fence() {
					if err := d.RenewLease(ctx); err != nil {
						t.Fatal(err)
					}
					if l.Renewal() != renewal || !d.ActiveLease(ctx).Active {
						t.Fatal("retry did not publish the existing renewal")
					}
					if got := row(fl.lastExec()); got != "site-a true 4 false 1" {
						t.Fatalf("published %s", got)
					}
				} else {
					if err := d.FenceIfStale(ctx); err != nil {
						t.Fatal(err)
					}
					if d.ActiveLease(ctx).Active {
						t.Fatal("stale renewal is active")
					}
					if got := row(fl.lastExec()); got != "site-a false 4 true 11" {
						t.Fatalf("published %s", got)
					}
					if fl.releases[0] != 1 || fl.releaseCount() != 1 {
						t.Fatalf("releases %v", fl.releases)
					}
				}
				if fl.execCount() != 2 {
					t.Fatalf("exec count %d", fl.execCount())
				}
			})
		}
	}
}

func TestLeaderFencesDuringStalledRenewalAndRecovers(t *testing.T) {
	ctx := context.Background()
	clock := newClock(100)
	table := &leasetest.Table{}
	l := lease.New(table, leaseOptions("site-a", clock))
	fl := &fakeLeader{gen: 1}
	d := newDispatcher(t, Options{Leader: fl, Lease: l, SiteID: "site-a", Clock: clock.Now})

	if err := d.RenewLease(ctx); err != nil || !d.ActiveLease(ctx).Active {
		t.Fatalf("first renewal: %v", err)
	}
	if got := row(fl.lastExec()); got != "site-a true 1 false 0" {
		t.Fatalf("published %s", got)
	}

	pending, release := make(chan struct{}), make(chan struct{})
	table.OnGet = func(*dynamodb.GetItemInput) {
		close(pending)
		<-release
	}
	clock.Advance(5 * time.Second)
	blocked := make(chan error, 1)
	go func() { blocked <- d.RenewLease(ctx) }()
	<-pending
	clock.Advance(6 * time.Second)
	if err := d.FenceIfStale(ctx); err != nil {
		t.Fatal(err)
	}
	if fl.Generation() != 0 || d.ActiveLease(ctx).Active {
		t.Fatal("stalled renewal did not fence")
	}
	if claimed, err := d.DispatchOne(ctx, ctx, ctx); claimed || err != nil {
		t.Fatalf("dispatch while fenced: %v %v", claimed, err)
	}
	if got := row(fl.lastExec()); got != "site-a false 1 true 11" {
		t.Fatalf("published %s", got)
	}
	table.OnGet = nil
	close(release)
	if err := <-blocked; err != nil {
		t.Fatal(err)
	}

	clock.Advance(time.Second)
	fl.setGeneration(2)
	if err := d.RenewLease(ctx); err != nil || !d.ActiveLease(ctx).Active {
		t.Fatalf("recovery: %v", err)
	}
	if got := row(fl.lastExec()); got[:len("site-a true 1 false")] != "site-a true 1 false" {
		t.Fatalf("published %s", got)
	}

	table.Put(&leasetest.Item{Holder: "site-b", Epoch: 2, ExpiresAt: farFuture})
	if err := d.RenewLease(ctx); err != nil {
		t.Fatal(err)
	}
	if fl.Generation() != 0 {
		t.Fatal("lost lease kept leadership")
	}
	if got := row(fl.lastExec()); got[:len("site-a false 1 true")] != "site-a false 1 true" {
		t.Fatalf("published %s", got)
	}
	if err := d.RenewLease(ctx); err != nil || d.ActiveLease(ctx).Active {
		t.Fatalf("after loss: %v", err)
	}
	if fl.execCount() != 4 {
		t.Fatalf("exec count %d", fl.execCount())
	}
}

func TestRenewalErrorReleasesNewGeneration(t *testing.T) {
	ctx := context.Background()
	clock := newClock(100)
	table := &leasetest.Table{Err: errors.New("throttled")}
	fl := &fakeLeader{gen: 3}
	d := newDispatcher(t, Options{Leader: fl, Lease: lease.New(table, leaseOptions("site-a", clock)), Clock: clock.Now})
	if err := d.RenewLease(ctx); err == nil || fl.Generation() != 0 || fl.releases[0] != 3 {
		t.Fatalf("err=%v releases=%v", err, fl.releases)
	}
}

func TestLeaderPublishesRenewalAndFence(t *testing.T) {
	ctx := context.Background()
	_, pool := testdb.New(t)
	ld := leader.New(pool, "dispatcher", "dispatcher")
	if _, ok, err := ld.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("acquire %v %v", ok, err)
	}
	defer ld.Release(ctx, 0)
	clock := newClock(100)
	table := &leasetest.Table{}
	// An expired lease this site still holds renews under its epoch.
	table.Put(&leasetest.Item{Holder: "aws-site-a", Epoch: 4, ExpiresAt: 1})
	l := lease.New(table, leaseOptions("aws-site-a", clock))
	d := newDispatcher(t, Options{Leader: ld, Lease: l, SiteID: "site-a", Clock: clock.Now})
	if err := d.RenewLease(ctx); err != nil {
		t.Fatal(err)
	}
	type state struct {
		holder, fenced bool
		epoch          int64
		renewedAt      time.Time
	}
	read := func() state {
		var s state
		if err := pool.QueryRow(ctx, `SELECT holder, epoch, fenced, renewed_at FROM jammy.site_lease_state
			WHERE site_id = 'site-a'`).Scan(&s.holder, &s.epoch, &s.fenced, &s.renewedAt); err != nil {
			t.Fatal(err)
		}
		return s
	}
	renewed := read()
	if !renewed.holder || renewed.epoch != 4 || renewed.fenced {
		t.Fatalf("renewed %+v", renewed)
	}
	clock.Advance(11 * time.Second)
	if err := d.FenceIfStale(ctx); err != nil {
		t.Fatal(err)
	}
	if fenced := read(); fenced != (state{holder: false, fenced: true, epoch: 4, renewedAt: renewed.renewedAt}) {
		t.Fatalf("fenced %+v, renewed %+v", fenced, renewed)
	}
	if ld.Generation() != 0 {
		t.Fatal("fence kept leadership")
	}
}

func TestSameEpochRenewalKeepsHeartbeatWithoutReacquire(t *testing.T) {
	ctx := context.Background()
	reader, provider := testMeter()
	clock := newClock(100)
	table := &leasetest.Table{}
	l := lease.New(table, leaseOptions("site-a", clock))
	fl := &fakeLeader{gen: 1}
	d := newDispatcher(t, Options{Leader: fl, Lease: l, SiteID: "site-a", Clock: clock.Now, Meter: provider.Meter("test")})

	for i := 0; i < 5; i++ {
		if err := d.RenewLease(ctx); err != nil || !d.ActiveLease(ctx).Active {
			t.Fatalf("renewal %d: %v", i, err)
		}
		clock.Advance(5 * time.Second)
	}
	if n := counter(t, reader, "jammy_dispatcher_leader_transitions", map[string]string{"kind": "lease_acquired"}); n != 1 {
		t.Fatalf("lease_acquired %d", n)
	}
	if fl.execCount() != 5 {
		t.Fatalf("heartbeat upserts %d", fl.execCount())
	}

	fl.mu.Lock()
	fl.results = []any{errors.New("db down")}
	fl.mu.Unlock()
	if err := d.RenewLease(ctx); err == nil || d.ActiveLease(ctx).Active {
		t.Fatalf("publish failure kept lease active: %v", err)
	}
}

func TestEpochChangeReacquires(t *testing.T) {
	ctx := context.Background()
	reader, provider := testMeter()
	clock := newClock(100)
	table := &leasetest.Table{}
	l := lease.New(table, leaseOptions("site-a", clock))
	fl := &fakeLeader{gen: 1}
	d := newDispatcher(t, Options{Leader: fl, Lease: l, SiteID: "site-a", Clock: clock.Now, Meter: provider.Meter("test")})
	if err := d.RenewLease(ctx); err != nil {
		t.Fatal(err)
	}
	table.Put(&leasetest.Item{Holder: "site-a", Epoch: 2, ExpiresAt: farFuture})
	clock.Advance(5 * time.Second)
	if err := d.RenewLease(ctx); err != nil || d.ActiveLease(ctx).Epoch != 2 {
		t.Fatalf("epoch change: %v", err)
	}
	if n := counter(t, reader, "jammy_dispatcher_leader_transitions", map[string]string{"kind": "lease_acquired"}); n != 2 {
		t.Fatalf("lease_acquired %d", n)
	}
}

func TestEpochChangeStopsSending(t *testing.T) {
	ctx := context.Background()
	clock := newClock(100)
	table := &leasetest.Table{}
	table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: farFuture})
	l := lease.New(table, leaseOptions("site-a", clock))
	ld := &fakeLeader{gen: 1}
	server := gateway(t, func(sent, http.Header) int {
		t.Error("stale epoch reached the gateway")
		return http.StatusOK
	})
	d := newDispatcher(t, Options{GatewayURL: server.URL, Leader: ld, Lease: l, SiteID: "site-a", Clock: clock.Now})
	if err := d.RenewLease(ctx); err != nil {
		t.Fatal(err)
	}
	if active := d.ActiveLease(ctx); !active.Active || active.Epoch != 4 {
		t.Fatalf("expected active epoch 4, got %+v", active)
	}
	sent, err := d.send(ctx, ctx, &claimed{validUntil: time.Now().Add(time.Minute)}, command{}, 1, 3)
	if sent || err != nil {
		t.Fatalf("stale epoch send returned %v, %v", sent, err)
	}
}

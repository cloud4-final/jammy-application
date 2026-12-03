package lease_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease/leasetest"
)

func clearLeaseEnv(t *testing.T) {
	for _, name := range []string{"SITE_ID", "LEASE_MODE", "LEASE_TABLE", "LEASE_AUTO_ACQUIRE", "LEASE_KEY_NAME",
		"LEASE_KEY_VALUE", "LEASE_HOLDER", "LEASE_TTL_SECONDS", "LEASE_RENEW_SECONDS", "LEASE_FENCE_SECONDS", "DYNAMODB_ENDPOINT"} {
		unset(t, name)
		unset(t, name+"_FILE")
	}
}

// unset removes a variable for the test and restores it afterwards.
func unset(t *testing.T, name string) {
	t.Setenv(name, "")
	_ = os.Unsetenv(name)
}

func setDynamo(t *testing.T) {
	clearLeaseEnv(t)
	t.Setenv("SITE_ID", "site-a")
	t.Setenv("LEASE_MODE", "dynamodb")
	t.Setenv("LEASE_TABLE", "aws-owned")
	t.Setenv("LEASE_AUTO_ACQUIRE", "true")
}

func options(holder string, auto bool) lease.Options {
	return lease.Options{Holder: holder, KeyName: "lease_id", KeyValue: "db-primary", AutoAcquire: auto,
		TTL: 15 * time.Second, Renew: 5 * time.Second, Fence: 10 * time.Second}
}

func TestLeaseDisabled(t *testing.T) {
	clearLeaseEnv(t)
	t.Setenv("LEASE_MODE", "disabled")
	cfg, err := lease.LoadConfig()
	if err != nil || cfg.Mode != "disabled" {
		t.Fatalf("%+v %v", cfg, err)
	}
	l := lease.Disabled()
	if state, err := l.Tick(context.Background(), false); err != nil || state != (lease.State{Active: true}) {
		t.Fatalf("%+v %v", state, err)
	}
	if !l.Ready(context.Background()) || l.Enabled() {
		t.Fatal("disabled lease must be ready and not enabled")
	}
}

func TestLeaseEnvControlsItemAndHolder(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		setDynamo(t)
		keyName, keyValue, holder := "lease_id", "db-primary", "site-a"
		if legacy {
			keyName, keyValue, holder = "lease_name", "active-site", "shared-holder"
			t.Setenv("LEASE_KEY_NAME", keyName)
			t.Setenv("LEASE_KEY_VALUE", keyValue)
			t.Setenv("LEASE_HOLDER", holder)
		}
		cfg, err := lease.LoadConfig()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Table != "aws-owned" || !cfg.AutoAcquire || cfg.TTL != 15*time.Second || cfg.Fence != 10*time.Second {
			t.Fatalf("config %+v", cfg)
		}
		table := &leasetest.Table{}
		state, err := lease.New(table, cfg.Options).Tick(context.Background(), false)
		if err != nil || state != (lease.State{Active: true, Epoch: 1}) {
			t.Fatalf("%+v %v", state, err)
		}
		get := table.Gets[0]
		if key := get.Key[keyName].(*types.AttributeValueMemberS).Value; key != keyValue || len(get.Key) != 1 || !*get.ConsistentRead {
			t.Fatalf("get %+v", get)
		}
		update := table.Updates[0]
		if update.ExpressionAttributeNames["#key"] != keyName || update.ExpressionAttributeValues[":holder"].(*types.AttributeValueMemberS).Value != holder {
			t.Fatalf("update %+v", update)
		}
		if table.Item().Holder != holder {
			t.Fatalf("item %+v", table.Item())
		}
	}
}

func TestLeaseConfigErrors(t *testing.T) {
	for _, tc := range []struct {
		env  map[string]string
		want string
	}{
		{map[string]string{"LEASE_MODE": ""}, "LEASE_MODE is required"},
		{map[string]string{"LEASE_MODE": "static"}, "invalid LEASE_MODE"},
		{map[string]string{"LEASE_TABLE": ""}, "LEASE_TABLE is required"},
		{map[string]string{"LEASE_AUTO_ACQUIRE": ""}, "LEASE_AUTO_ACQUIRE is required"},
		{map[string]string{"LEASE_AUTO_ACQUIRE": "yes"}, "invalid LEASE_AUTO_ACQUIRE"},
		{map[string]string{"LEASE_TTL_SECONDS": "0"}, "invalid LEASE_TTL_SECONDS"},
		{map[string]string{"LEASE_RENEW_SECONDS": "15"}, "LEASE_RENEW_SECONDS must be positive and less than LEASE_TTL_SECONDS"},
		{map[string]string{"LEASE_FENCE_SECONDS": "15", "LEASE_TTL_SECONDS": "15", "LEASE_RENEW_SECONDS": "5"}, "LEASE_FENCE_SECONDS must be less than LEASE_TTL_SECONDS"},
		{map[string]string{"LEASE_FENCE_SECONDS": "0"}, "invalid LEASE_FENCE_SECONDS"},
		{map[string]string{"LEASE_KEY_NAME": ""}, "LEASE_KEY_NAME is required"},
		{map[string]string{"DYNAMODB_ENDPOINT": "localhost:8000"}, "invalid DYNAMODB_ENDPOINT"},
	} {
		setDynamo(t)
		for name, value := range tc.env {
			t.Setenv(name, value)
		}
		if _, err := lease.LoadConfig(); err == nil || err.Error() != tc.want {
			t.Fatalf("%v: got %v, want %q", tc.env, err, tc.want)
		}
	}
}

func TestFenceIntervalShorterThanTTL(t *testing.T) {
	setDynamo(t)
	t.Setenv("LEASE_FENCE_SECONDS", "15")
	t.Setenv("LEASE_TTL_SECONDS", "15")
	t.Setenv("LEASE_RENEW_SECONDS", "5")
	if _, err := lease.LoadConfig(); err == nil || !strings.Contains(err.Error(), "LEASE_FENCE_SECONDS") {
		t.Fatalf("got %v", err)
	}
	l := lease.New(&leasetest.Table{}, options("site-a", true))
	if l.RenewInterval() != 5*time.Second {
		t.Fatalf("renew interval %v", l.RenewInterval())
	}
	short := options("site-a", true)
	short.Fence = 4 * time.Second
	if got := lease.New(&leasetest.Table{}, short).RenewInterval(); got != 2*time.Second {
		t.Fatalf("renew interval capped at fence/2: %v", got)
	}
}

func TestReadinessUsesFreshObservationDuringTick(t *testing.T) {
	for _, tc := range []struct {
		renew time.Duration
		ready bool
	}{{5 * time.Second, true}, {0, false}} {
		table := &leasetest.Table{}
		opts := options("site-a", false)
		opts.Renew = tc.renew
		l := lease.New(table, opts)
		if state, err := l.Tick(context.Background(), false); err != nil || state.Active {
			t.Fatalf("%+v %v", state, err)
		}
		started, release := make(chan struct{}), make(chan struct{})
		table.OnGet = func(*dynamodb.GetItemInput) {
			close(started)
			<-release
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = l.Tick(context.Background(), false)
		}()
		<-started
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		got := l.Ready(ctx)
		cancel()
		close(release)
		<-done
		if got != tc.ready {
			t.Fatalf("renew %v: ready %v, want %v", tc.renew, got, tc.ready)
		}
	}
}

func TestReadinessIgnoresFailedTickDuringTick(t *testing.T) {
	table := &leasetest.Table{}
	l := lease.New(table, options("site-a", false))
	readyDuringTick := func() bool {
		started, release := make(chan struct{}), make(chan struct{})
		table.OnGet = func(*dynamodb.GetItemInput) {
			close(started)
			<-release
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = l.Tick(context.Background(), false)
		}()
		<-started
		got := l.Ready(context.Background())
		close(release)
		<-done
		table.OnGet = nil
		return got
	}

	table.Err = errors.New("throttled")
	if _, err := l.Tick(context.Background(), false); err == nil {
		t.Fatal("tick hid a table error")
	}
	table.Err = nil
	if readyDuringTick() {
		t.Fatal("ready during a tick after only a failed tick")
	}
	if !readyDuringTick() {
		t.Fatal("not ready during a tick after a successful tick")
	}
}

func TestReadyReportsTableErrors(t *testing.T) {
	table := &leasetest.Table{Err: errors.New("unavailable")}
	if lease.New(table, options("site-a", false)).Ready(context.Background()) {
		t.Fatal("ready with a failing table")
	}
}

func TestLeaseRenewAndLose(t *testing.T) {
	table := &leasetest.Table{}
	opts := options("site-a", true)
	opts.Renew = 0
	l := lease.New(table, opts)
	ctx := context.Background()
	if state, err := l.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 1}) {
		t.Fatalf("%+v %v", state, err)
	}
	original := table.Item()
	time.Sleep(1050 * time.Millisecond)
	if state, err := l.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 1}) {
		t.Fatalf("%+v %v", state, err)
	}
	if renewed := table.Item(); renewed.ExpiresAt <= original.ExpiresAt {
		t.Fatalf("expiry not extended: %d <= %d", renewed.ExpiresAt, original.ExpiresAt)
	}
	table.Put(&leasetest.Item{Holder: "site-b", Epoch: 2, ExpiresAt: time.Now().Unix() + 30})
	if state, err := l.Tick(ctx, false); err != nil || state.Active {
		t.Fatalf("%+v %v", state, err)
	}
}

func TestRenewalSkippedUntilDue(t *testing.T) {
	table := &leasetest.Table{}
	now := time.Unix(100, 0)
	opts := options("site-a", true)
	opts.Clock = func() time.Time { return now }
	l := lease.New(table, opts)
	ctx := context.Background()
	if _, err := l.Tick(ctx, false); err != nil {
		t.Fatal(err)
	}
	first := l.Renewal()
	now = now.Add(4 * time.Second)
	if _, err := l.Tick(ctx, false); err != nil || l.Renewal() != first || len(table.Updates) != 1 {
		t.Fatalf("renewed before due: %v updates=%d", err, len(table.Updates))
	}
	if _, err := l.Tick(ctx, true); err != nil || l.Renewal() == first || len(table.Updates) != 2 {
		t.Fatalf("forced tick did not renew: %v updates=%d", err, len(table.Updates))
	}
}

func TestNoAutoAcquireOnSiteB(t *testing.T) {
	table := &leasetest.Table{}
	l := lease.New(table, options("site-b", false))
	ctx := context.Background()
	table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: time.Now().Unix() + 30})
	if state, err := l.Tick(ctx, false); err != nil || state.Active {
		t.Fatalf("%+v %v", state, err)
	}
	table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: time.Now().Unix() - 10})
	if state, err := l.Tick(ctx, false); err != nil || state.Active {
		t.Fatalf("%+v %v", state, err)
	}
	operatorTakeover(t, table, "site-b", 4)
	if state, err := l.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 5}) {
		t.Fatalf("%+v %v", state, err)
	}
}

func TestSameSiteLeaderSwitchKeepsLease(t *testing.T) {
	table := &leasetest.Table{}
	ctx := context.Background()
	first := lease.New(table, options("site-a", true))
	if state, err := first.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 1}) {
		t.Fatalf("%+v %v", state, err)
	}
	original := table.Item()
	time.Sleep(1050 * time.Millisecond)
	// A replacement process of the same site does not auto-acquire, but it renews
	// the live lease it shares a holder with on its first tick.
	second := lease.New(table, options("site-a", false))
	if state, err := second.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 1}) {
		t.Fatalf("%+v %v", state, err)
	}
	renewed := table.Item()
	if renewed.Epoch != original.Epoch || renewed.Holder != "site-a" || renewed.ExpiresAt <= original.ExpiresAt {
		t.Fatalf("original %+v renewed %+v", original, renewed)
	}
}

func TestTickReturnsTableErrors(t *testing.T) {
	table := &leasetest.Table{Err: errors.New("throttled")}
	if _, err := lease.New(table, options("site-a", true)).Tick(context.Background(), false); err == nil {
		t.Fatal("tick hid a table error")
	}
}

// operatorTakeover stands in for the operator's conditional takeover of an
// expired lease: it moves the lease to holder with the next epoch.
func operatorTakeover(t *testing.T, table *leasetest.Table, holder string, epoch int64) {
	t.Helper()
	item := table.Item()
	if item == nil || item.Epoch != epoch || item.ExpiresAt > time.Now().Unix() {
		t.Fatalf("takeover of %+v", item)
	}
	table.Put(&leasetest.Item{Holder: holder, Epoch: epoch + 1, ExpiresAt: time.Now().Unix() + 15})
}

func TestLeaseRenewAfterExpiryKeepsEpoch(t *testing.T) {
	for _, auto := range []bool{false, true} {
		table := &leasetest.Table{}
		now := time.Now().Unix()
		table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: now - 1})
		l := lease.New(table, options("site-a", auto))
		ctx := context.Background()
		if state, err := l.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 4}) {
			t.Fatalf("auto=%v: %+v %v", auto, state, err)
		}
		renewed := table.Item()
		if renewed.Epoch != 4 || renewed.ExpiresAt <= now {
			t.Fatalf("auto=%v: %+v", auto, renewed)
		}
		for _, update := range table.Updates {
			if strings.Contains(*update.ConditionExpression, "expires_at") {
				t.Fatalf("renewal condition %q", *update.ConditionExpression)
			}
		}
		// Expiry between renewals is renewed on the next tick, under the same epoch.
		table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: now - 1})
		if state, err := l.Tick(ctx, false); err != nil || state != (lease.State{Active: true, Epoch: 4}) {
			t.Fatalf("auto=%v: %+v %v", auto, state, err)
		}
		if item := table.Item(); item.Epoch != 4 || item.ExpiresAt <= now {
			t.Fatalf("auto=%v: %+v", auto, item)
		}
	}
}

func TestTickLeavesOtherSitesLeaseUntouched(t *testing.T) {
	for _, auto := range []bool{false, true} {
		for _, expiresIn := range []int64{-1, 30} {
			table := &leasetest.Table{}
			item := &leasetest.Item{Holder: "site-b", Epoch: 4, ExpiresAt: time.Now().Unix() + expiresIn}
			table.Put(item)
			l := lease.New(table, options("site-a", auto))
			if state, err := l.Tick(context.Background(), false); err != nil || state != (lease.State{Epoch: 4}) {
				t.Fatalf("auto=%v expires_in=%d: %+v %v", auto, expiresIn, state, err)
			}
			if got := table.Item(); *got != *item || len(table.Updates) != 0 {
				t.Fatalf("auto=%v expires_in=%d: %+v updates=%d", auto, expiresIn, got, len(table.Updates))
			}
		}
	}
}

func TestTakeoverBetweenReadAndRenewalRejectsStaleWrite(t *testing.T) {
	table := &leasetest.Table{}
	table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: time.Now().Unix() - 10})
	table.OnUpdate = func(*dynamodb.UpdateItemInput) {
		table.OnUpdate = nil
		operatorTakeover(t, table, "site-b", 4)
	}
	l := lease.New(table, options("site-a", false))
	if state, err := l.Tick(context.Background(), false); err != nil || state != (lease.State{Epoch: 4}) {
		t.Fatalf("%+v %v", state, err)
	}
	if l.Renewal() != nil {
		t.Fatal("a rejected renewal was recorded")
	}
	if item := table.Item(); item.Holder != "site-b" || item.Epoch != 5 {
		t.Fatalf("%+v", item)
	}
}

func TestAutomaticCreateDoesNotOverwriteItemCreatedAfterRead(t *testing.T) {
	table := &leasetest.Table{}
	item := &leasetest.Item{Holder: "site-b", Epoch: 4, ExpiresAt: time.Now().Unix() - 1}
	table.OnUpdate = func(*dynamodb.UpdateItemInput) {
		table.OnUpdate = nil
		table.Put(item)
	}
	l := lease.New(table, options("site-a", true))
	if state, err := l.Tick(context.Background(), false); err != nil || state != (lease.State{}) {
		t.Fatalf("%+v %v", state, err)
	}
	if got := table.Item(); *got != *item {
		t.Fatalf("%+v", got)
	}
}

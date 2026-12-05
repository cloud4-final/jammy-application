package k8slease

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"
)

var testTiming = Timing{LeaseDuration: time.Second, RenewDeadline: 500 * time.Millisecond, RetryPeriod: 100 * time.Millisecond}

func unsetElection(t *testing.T) {
	t.Helper()
	for _, name := range []string{"LEADER_ELECTION", "LEADER_ELECTION_LEASE", "POD_NAMESPACE"} {
		for _, key := range []string{name, name + "_FILE"} {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestLoadConfig(t *testing.T) {
	unsetElection(t)
	cfg, err := LoadConfig("pod-1")
	if err != nil || cfg != (Config{Mode: ModeDisabled, Identity: "pod-1"}) {
		t.Fatalf("default = %+v, %v", cfg, err)
	}
	for _, tc := range []struct{ mode, lease, namespace, identity, want string }{
		{"leader", "", "", "pod-1", "invalid LEADER_ELECTION"},
		{"kubernetes", "", "jammy", "pod-1", "LEADER_ELECTION_LEASE is required when LEADER_ELECTION=kubernetes"},
		{"kubernetes", "l", "", "pod-1", "POD_NAMESPACE is required when LEADER_ELECTION=kubernetes"},
		{"kubernetes", "l", "jammy", "", "leader election identity is empty"},
	} {
		unsetElection(t)
		t.Setenv("LEADER_ELECTION", tc.mode)
		t.Setenv("LEADER_ELECTION_LEASE", tc.lease)
		t.Setenv("POD_NAMESPACE", tc.namespace)
		if _, err := LoadConfig(tc.identity); err == nil || err.Error() != tc.want {
			t.Errorf("%+v: err = %v, want %q", tc, err, tc.want)
		}
	}
	unsetElection(t)
	t.Setenv("LEADER_ELECTION", "kubernetes")
	t.Setenv("LEADER_ELECTION_LEASE", "jammy-platform-plantsim")
	t.Setenv("POD_NAMESPACE", "jammy")
	cfg, err = LoadConfig("pod-1")
	want := Config{Mode: ModeKubernetes, Namespace: "jammy", LeaseName: "jammy-platform-plantsim", Identity: "pod-1"}
	if err != nil || cfg != want {
		t.Fatalf("kubernetes = %+v, %v", cfg, err)
	}
}

func TestDisabledModeAlwaysLeads(t *testing.T) {
	var started, stopped atomic.Bool
	e, err := New(nil, Config{Mode: ModeDisabled, Identity: "pod-1"}, DefaultTiming, Callbacks{
		OnStartedLeading: func(context.Context) { started.Store(true) },
		OnStoppedLeading: func() { stopped.Store(true) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if !e.IsLeader() || e.Leader() != "pod-1" {
		t.Fatalf("disabled elector: leader=%v holder=%q", e.IsLeader(), e.Leader())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e.Run(ctx)
	if !started.Load() || !stopped.Load() {
		t.Fatalf("callbacks started=%v stopped=%v", started.Load(), stopped.Load())
	}
}

func TestNewRejectsMissingClientAndBadTiming(t *testing.T) {
	cfg := Config{Mode: ModeKubernetes, Namespace: "jammy", LeaseName: "l", Identity: "pod-1"}
	work := Callbacks{OnStartedLeading: func(context.Context) {}}
	if _, err := New(nil, cfg, DefaultTiming, work); err == nil {
		t.Fatal("missing client accepted")
	}
	bad := Timing{LeaseDuration: time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: 100 * time.Millisecond}
	if _, err := New(fake.NewClientset(), cfg, bad, work); err == nil {
		t.Fatal("renew deadline longer than the lease accepted")
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOnlyOneLeaderAtATime(t *testing.T) {
	client := fake.NewClientset()
	var working atomic.Int32
	var overlap atomic.Bool
	start := func(ctx context.Context, identity string) *Elector {
		cfg := Config{Mode: ModeKubernetes, Namespace: "jammy", LeaseName: "test-lease", Identity: identity}
		e, err := New(client, cfg, testTiming, Callbacks{OnStartedLeading: func(ctx context.Context) {
			if working.Add(1) > 1 {
				overlap.Store(true)
			}
			<-ctx.Done()
			working.Add(-1)
		}})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { e.Run(ctx); close(done) }()
		t.Cleanup(func() { <-done })
		return e
	}
	ctx1, stop1 := context.WithCancel(context.Background())
	defer stop1()
	first := start(ctx1, "pod-1")
	waitFor(t, "pod-1 to lead", first.IsLeader)
	ctx2, stop2 := context.WithCancel(context.Background())
	defer stop2()
	second := start(ctx2, "pod-2")
	waitFor(t, "pod-2 to observe pod-1", func() bool { return second.Leader() == "pod-1" })
	time.Sleep(time.Second) // two lease durations: pod-2 keeps following
	if second.IsLeader() {
		t.Fatal("pod-2 leads while pod-1 holds the lease")
	}
	stop1()
	waitFor(t, "pod-2 to lead after pod-1 released", second.IsLeader)
	if first.IsLeader() || overlap.Load() {
		t.Fatalf("pod-1 leader=%v, overlapping work=%v", first.IsLeader(), overlap.Load())
	}
}

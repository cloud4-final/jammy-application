// Package k8slease runs work in one replica at a time through a Kubernetes
// coordination.k8s.io/v1 Lease.
package k8slease

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/config"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const (
	// ModeDisabled runs the work at once, for Compose and single replicas.
	ModeDisabled = "disabled"
	// ModeKubernetes runs the work only while this pod holds the Lease.
	ModeKubernetes = "kubernetes"
)

// Timing is the Lease timing. DefaultTiming is the production value.
type Timing struct {
	LeaseDuration, RenewDeadline, RetryPeriod time.Duration
}

// DefaultTiming: lease 15 s, renew deadline 10 s, retry 2 s.
var DefaultTiming = Timing{LeaseDuration: 15 * time.Second, RenewDeadline: 10 * time.Second, RetryPeriod: 2 * time.Second}

// Config is the validated leader election environment.
type Config struct {
	Mode      string
	Namespace string
	LeaseName string
	Identity  string
}

// LoadConfig reads LEADER_ELECTION (default disabled), LEADER_ELECTION_LEASE
// and POD_NAMESPACE. identity names this replica in the Lease.
func LoadConfig(identity string) (Config, error) {
	mode, err := config.Lookup("LEADER_ELECTION", ModeDisabled)
	if err != nil {
		return Config{}, err
	}
	switch mode {
	case ModeDisabled:
		return Config{Mode: mode, Identity: identity}, nil
	case ModeKubernetes:
	default:
		return Config{}, errors.New("invalid LEADER_ELECTION")
	}
	cfg := Config{Mode: mode, Identity: identity}
	if cfg.LeaseName, err = config.Lookup("LEADER_ELECTION_LEASE", ""); err != nil {
		return Config{}, err
	}
	if cfg.LeaseName == "" {
		return Config{}, errors.New("LEADER_ELECTION_LEASE is required when LEADER_ELECTION=kubernetes")
	}
	if cfg.Namespace, err = config.Lookup("POD_NAMESPACE", ""); err != nil {
		return Config{}, err
	}
	if cfg.Namespace == "" {
		return Config{}, errors.New("POD_NAMESPACE is required when LEADER_ELECTION=kubernetes")
	}
	if identity == "" {
		return Config{}, errors.New("leader election identity is empty")
	}
	return cfg, nil
}

// Callbacks are run by the Elector.
type Callbacks struct {
	// OnStartedLeading runs while this replica leads; its ctx ends when
	// leadership ends. Required.
	OnStartedLeading func(ctx context.Context)
	// OnStoppedLeading runs after leadership ends. Optional.
	OnStoppedLeading func()
}

// Elector campaigns for the Lease until its Run context ends.
type Elector struct {
	cfg       Config
	callbacks Callbacks
	election  *leaderelection.LeaderElectionConfig // nil when disabled
	current   atomic.Pointer[leaderelection.LeaderElector]
}

// New validates the settings. client may be nil in disabled mode.
func New(client kubernetes.Interface, cfg Config, timing Timing, callbacks Callbacks) (*Elector, error) {
	if callbacks.OnStartedLeading == nil {
		return nil, errors.New("OnStartedLeading is required")
	}
	e := &Elector{cfg: cfg, callbacks: callbacks}
	if cfg.Mode != ModeKubernetes {
		return e, nil
	}
	if client == nil {
		return nil, errors.New("a Kubernetes client is required when LEADER_ELECTION=kubernetes")
	}
	e.election = &leaderelection.LeaderElectionConfig{
		Lock: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Name: cfg.LeaseName, Namespace: cfg.Namespace},
			Client:     client.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{Identity: cfg.Identity},
		},
		LeaseDuration:   timing.LeaseDuration,
		RenewDeadline:   timing.RenewDeadline,
		RetryPeriod:     timing.RetryPeriod,
		ReleaseOnCancel: true,
		Name:            cfg.LeaseName,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(ctx context.Context) {
				slog.Info("leadership acquired", "lease", cfg.LeaseName, "identity", cfg.Identity)
				callbacks.OnStartedLeading(ctx)
			},
			OnStoppedLeading: func() {
				slog.Info("leadership ended", "lease", cfg.LeaseName, "identity", cfg.Identity)
				if callbacks.OnStoppedLeading != nil {
					callbacks.OnStoppedLeading()
				}
			},
		},
	}
	// Validate the timing now instead of at the first campaign.
	if _, err := leaderelection.NewLeaderElector(*e.election); err != nil {
		return nil, err
	}
	return e, nil
}

// Run blocks until ctx ends. In disabled mode it runs OnStartedLeading(ctx)
// once. In kubernetes mode it campaigns again after each lost leadership and
// releases the Lease when ctx ends.
func (e *Elector) Run(ctx context.Context) {
	if e.election == nil {
		e.callbacks.OnStartedLeading(ctx)
		<-ctx.Done()
		if e.callbacks.OnStoppedLeading != nil {
			e.callbacks.OnStoppedLeading()
		}
		return
	}
	for ctx.Err() == nil {
		le, err := leaderelection.NewLeaderElector(*e.election)
		if err != nil { // New validated the same config.
			slog.Error("leader election config", "error", err)
			return
		}
		e.current.Store(le)
		le.Run(ctx)
	}
}

// IsLeader reports whether this replica holds the Lease. Disabled mode always leads.
func (e *Elector) IsLeader() bool {
	if e.election == nil {
		return true
	}
	le := e.current.Load()
	return le != nil && le.IsLeader()
}

// Leader returns the last observed holder identity, or "" when unknown.
func (e *Elector) Leader() string {
	if e.election == nil {
		return e.cfg.Identity
	}
	le := e.current.Load()
	if le == nil {
		return ""
	}
	return le.GetLeader()
}

// InClusterClient builds a client from the pod's service account.
func InClusterClient() (kubernetes.Interface, error) {
	restCfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(restCfg)
}

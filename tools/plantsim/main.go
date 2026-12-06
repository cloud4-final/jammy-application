// Plantsim handles the dispatcher command contract for local experiments.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/k8slease"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/client-go/kubernetes"
)

type command struct {
	CommandID     string    `json:"command_id"`
	InstructionID string    `json:"instruction_id"`
	AssetID       string    `json:"asset_id"`
	ReductionKW   string    `json:"reduction_kw"`
	Generation    *int64    `json:"generation"`
	Epoch         *int64    `json:"epoch"`
	ValidUntil    time.Time `json:"valid_until"`
}

type outcome struct {
	code   int
	status string
}

type simulator struct {
	mu        sync.Mutex
	maxEpoch  map[string]int64
	outcomes  map[string]outcome
	delay     time.Duration
	failRatio float64
	commands  metric.Int64Counter
	duration  metric.Float64Histogram

	// serving is true while this replica leads and has restored maxEpoch.
	// A replica that does not serve forwards commands to the leader.
	serving  atomic.Bool
	store    epochStore    // nil keeps maxEpoch in memory only
	leader   func() string // Lease holder identity "<instance>@<host:port>"
	identity string
}

const (
	service      = "plantsim"
	commandRoute = "/v1/commands"
	// forwardedHeader marks a command a follower forwarded, so it is never
	// forwarded twice.
	forwardedHeader = "X-Plantsim-Forwarded"
	saveTimeout     = 2 * time.Second
	restoreRetry    = 2 * time.Second
)

func newSimulator(delay time.Duration, failRatio float64, meter metric.Meter) (*simulator, error) {
	commands, err := meter.Int64Counter("jammy_plantsim_commands", metric.WithDescription("Command outcomes."))
	if err != nil {
		return nil, err
	}
	duration, err := meter.Float64Histogram("http.server.request.duration", metric.WithUnit("s"),
		metric.WithDescription("HTTP request duration in seconds."))
	if err != nil {
		return nil, err
	}
	for _, status := range []string{"acked", "stale_epoch", "error"} {
		commands.Add(context.Background(), 0, metric.WithAttributes(attribute.String("result", status)))
	}
	sim := &simulator{
		maxEpoch: make(map[string]int64), outcomes: make(map[string]outcome),
		delay: delay, failRatio: failRatio, commands: commands, duration: duration,
	}
	sim.serving.Store(true)
	return sim, nil
}

// becomeLeader restores maxEpoch from the store and starts serving.
func (s *simulator) becomeLeader(ctx context.Context) error {
	if s.store != nil {
		restored, err := s.store.Load(ctx)
		if err != nil {
			return err
		}
		s.mu.Lock()
		for asset, epoch := range restored {
			if epoch > s.maxEpoch[asset] {
				s.maxEpoch[asset] = epoch
			}
		}
		s.mu.Unlock()
	}
	s.serving.Store(true)
	return nil
}

// forward sends a command to the leader, or answers 503 not_leader when no
// other leader is known.
func (s *simulator) forward(w http.ResponseWriter, r *http.Request) {
	leader := ""
	if s.leader != nil {
		leader = s.leader()
	}
	_, addr, ok := strings.Cut(leader, "@")
	if !ok || addr == "" || leader == s.identity || r.Header.Get(forwardedHeader) != "" {
		writeStatus(w, http.StatusServiceUnavailable, "not_leader")
		return
	}
	proxy := &httputil.ReverseProxy{Rewrite: func(pr *httputil.ProxyRequest) {
		pr.SetURL(&url.URL{Scheme: "http", Host: addr})
		pr.Out.Header.Set(forwardedHeader, "1")
	}}
	proxy.ServeHTTP(w, r)
}

func (s *simulator) command(w http.ResponseWriter, r *http.Request) {
	if !s.serving.Load() {
		s.forward(w, r)
		return
	}
	start := time.Now()
	method := attribute.String("http.request.method", http.MethodPost)
	route := attribute.String("http.route", commandRoute)
	ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	ctx, span := otel.Tracer(service).Start(ctx, "POST "+commandRoute,
		trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(method, route))
	defer span.End()
	respond := func(code int, status string) {
		statusCode := attribute.Int("http.response.status_code", code)
		span.SetAttributes(statusCode)
		if code >= http.StatusInternalServerError {
			span.SetStatus(codes.Error, "")
		}
		writeStatus(w, code, status)
		s.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(method, route, statusCode))
	}
	var c command
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	if err := decoder.Decode(&c); err != nil || decoder.Decode(new(any)) != io.EOF ||
		c.CommandID == "" || c.InstructionID == "" || c.AssetID == "" || c.ReductionKW == "" ||
		c.Generation == nil || c.Epoch == nil || *c.Epoch < 0 || c.ValidUntil.IsZero() {
		respond(http.StatusBadRequest, "invalid_body")
		return
	}
	if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return
		}
	}

	s.mu.Lock()
	if ctx.Err() != nil {
		s.mu.Unlock()
		return
	}
	result, found := s.outcomes[c.CommandID]
	if !found {
		switch {
		case *c.Epoch < s.maxEpoch[c.AssetID]:
			result = outcome{http.StatusConflict, "stale_epoch"}
		case s.failRatio > 0 && rand.Float64() < s.failRatio:
			result = outcome{http.StatusServiceUnavailable, "error"}
		default:
			if s.store != nil && *c.Epoch > s.maxEpoch[c.AssetID] {
				next := maps.Clone(s.maxEpoch)
				next[c.AssetID] = *c.Epoch
				saveCtx, cancel := context.WithTimeout(ctx, saveTimeout)
				err := s.store.Save(saveCtx, next)
				cancel()
				if err != nil {
					// Not acked and not recorded: a retry of the command can still succeed.
					s.mu.Unlock()
					slog.WarnContext(ctx, "plantsim state save failed", "error", err)
					s.commands.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "error")))
					respond(http.StatusServiceUnavailable, "error")
					return
				}
			}
			result = outcome{http.StatusOK, "acked"}
			s.maxEpoch[c.AssetID] = *c.Epoch
		}
		s.outcomes[c.CommandID] = result
	}
	s.mu.Unlock()
	s.commands.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result.status)))
	respond(result.code, result.status)
}

func writeStatus(w http.ResponseWriter, code int, status string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": status})
}

type settings struct {
	config.Common
	delay     time.Duration
	failRatio float64
	election  k8slease.Config
	stateName string
}

func load() (settings, error) {
	common, err := config.LoadCommon()
	if err != nil {
		return settings{}, err
	}
	rawDelay, err := config.Lookup("PLANTSIM_DELAY_MS", "0")
	if err != nil {
		return settings{}, err
	}
	delay, err := strconv.ParseUint(rawDelay, 10, 64)
	if err != nil || delay > math.MaxInt64/uint64(time.Millisecond) {
		return settings{}, errors.New("PLANTSIM_DELAY_MS must be a nonnegative millisecond duration")
	}
	rawRatio, err := config.Lookup("PLANTSIM_FAIL_RATIO", "0")
	if err != nil {
		return settings{}, err
	}
	failRatio, err := strconv.ParseFloat(rawRatio, 64)
	if err != nil || math.IsNaN(failRatio) || failRatio < 0 || failRatio > 1 {
		return settings{}, errors.New("PLANTSIM_FAIL_RATIO must be a number in [0, 1]")
	}
	cfg := settings{Common: common, delay: time.Duration(delay) * time.Millisecond, failRatio: failRatio}
	// In kubernetes mode the Lease identity carries this pod's address, so a
	// follower can forward commands to the leader.
	identity := common.InstanceID
	mode, err := config.Lookup("LEADER_ELECTION", k8slease.ModeDisabled)
	if err != nil {
		return settings{}, err
	}
	if mode == k8slease.ModeKubernetes {
		podIP, err := config.Lookup("POD_IP", "")
		if err != nil {
			return settings{}, err
		}
		if podIP == "" {
			return settings{}, errors.New("POD_IP is required when LEADER_ELECTION=kubernetes")
		}
		identity = common.InstanceID + "@" + net.JoinHostPort(podIP, strconv.Itoa(common.HTTPPort))
		if cfg.stateName, err = config.Lookup("PLANTSIM_STATE_CONFIGMAP", ""); err != nil {
			return settings{}, err
		}
		if cfg.stateName == "" {
			return settings{}, errors.New("PLANTSIM_STATE_CONFIGMAP is required when LEADER_ELECTION=kubernetes")
		}
	}
	if cfg.election, err = k8slease.LoadConfig(identity); err != nil {
		return settings{}, err
	}
	return cfg, nil
}

// newElector serves commands only while this replica holds the Lease and
// has restored maxEpoch. It retries the restore every restoreRetry.
func newElector(client kubernetes.Interface, election k8slease.Config, timing k8slease.Timing,
	sim *simulator) (*k8slease.Elector, error) {
	return k8slease.New(client, election, timing, k8slease.Callbacks{
		OnStartedLeading: func(ctx context.Context) {
			for {
				err := sim.becomeLeader(ctx)
				if err == nil {
					break
				}
				slog.Warn("plantsim state restore failed", "error", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(restoreRetry):
				}
			}
			<-ctx.Done()
			sim.serving.Store(false)
		},
		OnStoppedLeading: func() { sim.serving.Store(false) },
	})
}

func main() {
	cfg, err := load()
	if err != nil {
		logger, _ := logx.New(os.Stdout, service, config.Common{LogLevel: "info"})
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	if err := logx.Setup(service, cfg.Common); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.ShutdownTimeout)
}

func (cfg settings) run(ctx context.Context) error {
	meter, stopTelemetry, err := obs.Setup(service, cfg.Common)
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = stopTelemetry(stop)
	}()

	sim, err := newSimulator(cfg.delay, cfg.failRatio, meter)
	if err != nil {
		return err
	}
	var client kubernetes.Interface
	if cfg.election.Mode == k8slease.ModeKubernetes {
		if client, err = k8slease.InClusterClient(); err != nil {
			return err
		}
		sim.serving.Store(false)
		sim.store = configMapStore{client: client.CoreV1().ConfigMaps(cfg.election.Namespace), name: cfg.stateName}
		sim.identity = cfg.election.Identity
	}
	elector, err := newElector(client, cfg.election, k8slease.DefaultTiming, sim)
	if err != nil {
		return err
	}
	sim.leader = elector.Leader
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+commandRoute, sim.command)
	public := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	listener, err := net.Listen("tcp", ":"+strconv.Itoa(cfg.HTTPPort))
	if err != nil {
		return err
	}
	probe := admin.New(cfg.AdminPort, nil)
	if err := probe.Start(); err != nil {
		return errors.Join(err, listener.Close())
	}

	finished := make(chan error, 1)
	go func() { finished <- public.Serve(listener) }()
	electCtx, stopElection := context.WithCancel(ctx)
	defer stopElection()
	elected := make(chan struct{})
	go func() { elector.Run(electCtx); close(elected) }()
	slog.Info("plantsim listening", "http_port", cfg.HTTPPort, "admin_port", cfg.AdminPort)
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-finished:
	}
	probe.SetDraining()
	drain, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	err = errors.Join(serveErr, public.Shutdown(drain), probe.Shutdown(drain))
	stopElection()
	<-elected // the Lease is released before exit
	return err
}

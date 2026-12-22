// Package dispatch persists allocations and sends pending commands under leader and site fences.
package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/allocate"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/instruction"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/ranking"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// sendConcurrency bounds concurrent command requests within one instruction.
const sendConcurrency = 8

// Allocation modes (ALLOCATION_MODE).
const (
	ModeProportional = "proportional"
	ModeRanking      = ranking.ModeRanking
)

// errFenceLost rolls back ranking work when its generation or lease is no longer current.
var errFenceLost = errors.New("ranking fence lost")

// Leader is the leader lock the dispatcher writes through.
type Leader interface {
	Name() string
	Generation() int64
	IsHeld(ctx context.Context) bool
	Tx(ctx context.Context, fn func(leader.DB) error) error
	Release(ctx context.Context, generation int64)
}

type Options struct {
	HTTP           *http.Client // no client timeout; each request has its own deadline
	GatewayURL     string
	Leader         Leader
	Lease          *lease.Lease
	CommandTimeout time.Duration
	MaxAge         time.Duration // ALLOCATION_STATE_MAX_AGE
	// AllocationMode is ModeProportional (the default when empty) or ModeRanking.
	AllocationMode   string
	AbnormalLookback time.Duration // RANKING_ABNORMAL_LOOKBACK
	MinRemaining     time.Duration // minimum remaining validity when waiting on active curtailment
	// ControlEvents writes control events in the transaction of each state change.
	ControlEvents bool
	SiteID        string
	Clock         func() time.Time // lease renewal clock; time.Now by default
	Meter         metric.Meter
}

type Dispatcher struct {
	http         *http.Client
	url          string
	leader       Leader
	lease        *lease.Lease
	timeout      time.Duration
	maxAge       time.Duration
	minRemaining time.Duration
	mode         string
	ranking      *ranking.Allocator
	events       bool
	siteID       string
	clock        func() time.Time
	// rankingFence checks the ranking fence; a test hook around checkRankingFence.
	rankingFence func(ctx context.Context, tx leader.DB, generation, epoch int64) error
	commands     metric.Int64Counter
	duration     metric.Float64Histogram
	transitions  metric.Int64Counter

	pubMu     sync.Mutex // serializes lease publication; held to write the lease fields below
	stateMu   sync.Mutex // also held to write the lease fields, so leader transactions can read them
	leaseGen  int64
	renewal   *lease.Renewal
	state     lease.State
	leaseLost bool
	fenced    bool
}

func New(opts Options) (*Dispatcher, error) {
	meter := opts.Meter
	if meter == nil {
		meter = noop.NewMeterProvider().Meter("dispatcher")
	}
	commands, err := meter.Int64Counter("jammy_dispatcher_commands")
	if err != nil {
		return nil, err
	}
	duration, err := meter.Float64Histogram("jammy_dispatcher_dispatch_duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	transitions, err := meter.Int64Counter("jammy_dispatcher_leader_transitions")
	if err != nil {
		return nil, err
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	client := opts.HTTP
	if client == nil {
		client = &http.Client{}
	}
	l := opts.Lease
	if l == nil {
		l = lease.Disabled()
	}
	mode := opts.AllocationMode
	if mode == "" {
		mode = ModeProportional
	}
	if mode != ModeProportional && mode != ModeRanking {
		return nil, errors.New("ALLOCATION_MODE must be proportional or ranking")
	}
	d := &Dispatcher{
		http: client, url: strings.TrimRight(opts.GatewayURL, "/") + "/v1/commands",
		leader: opts.Leader, lease: l, timeout: opts.CommandTimeout, maxAge: opts.MaxAge,
		minRemaining: opts.MinRemaining, mode: mode, events: opts.ControlEvents,
		ranking: ranking.New(ranking.Config{Mode: mode, AbnormalLookback: opts.AbnormalLookback,
			StateMaxAge: opts.MaxAge, Events: opts.ControlEvents, SiteID: opts.SiteID}),
		siteID: opts.SiteID, clock: clock, commands: commands, duration: duration,
		transitions: transitions,
	}
	d.rankingFence = d.checkRankingFence
	return d, nil
}

type claimed struct {
	id          string
	body        []byte
	targetMilli int64
	validUntil  time.Time
	status      string
}

type command struct {
	id, assetID, reductionKW string
}

// DispatchOne claims one instruction, allocates it once, and sends its pending commands.
// ctx bounds database work, while gateway carries the caller's lifetime for HTTP sends.
// Once stop is done no new command starts and the instruction
// is left for the next cycle or leader to finalize. claimed is true when an
// instruction was claimed.
func (d *Dispatcher) DispatchOne(ctx, stop, gateway context.Context) (bool, error) {
	_, didWork, err := d.dispatchOne(ctx, stop, gateway, nil)
	return didWork, err
}

func (d *Dispatcher) DispatchNext(ctx, stop, gateway context.Context, seen []string) (string, error) {
	id, _, err := d.dispatchOne(ctx, stop, gateway, seen)
	return id, err
}

func (d *Dispatcher) dispatchOne(ctx, stop, gateway context.Context, seen []string) (string, bool, error) {
	active := d.ActiveLease(ctx)
	if !active.Active {
		return "", false, nil
	}
	generation := d.leader.Generation()
	started := time.Now()
	inst, pending, id, didWork, err := d.claim(ctx, generation, active.Epoch, seen)
	if errors.Is(err, errFenceLost) {
		return "", false, nil
	}
	if err != nil || inst == nil {
		return id, didWork, err
	}
	defer func() { d.duration.Record(ctx, time.Since(started).Seconds()) }()

	sem := make(chan struct{}, sendConcurrency)
	var wg sync.WaitGroup
	var halt atomic.Bool
	var failure atomic.Pointer[error]
	for _, cmd := range pending {
		if halt.Load() || stop.Err() != nil {
			halt.Store(true)
			break
		}
		sem <- struct{}{}
		if halt.Load() || stop.Err() != nil {
			<-sem
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			ok, err := d.send(ctx, gateway, inst, cmd, generation, active.Epoch)
			if err != nil {
				failure.CompareAndSwap(nil, &err)
			}
			if err != nil || !ok {
				halt.Store(true)
			}
		})
	}
	wg.Wait()
	if err := failure.Load(); err != nil {
		return id, true, *err
	}
	if halt.Load() || stop.Err() != nil || ctx.Err() != nil {
		return id, true, nil
	}
	return id, true, d.finalize(ctx, inst.id, generation, active.Epoch)
}

type delivery struct {
	inst *claimed
	cmd  command
}

func (d *Dispatcher) DispatchBatch(ctx, stop, gateway context.Context, limit int) error {
	active := d.ActiveLease(ctx)
	if !active.Active {
		return nil
	}
	generation := d.leader.Generation()
	started := time.Now()
	seen := make([]string, 0, limit)
	claimedIDs := make([]string, 0, limit)
	groups := make([][]delivery, 0)
	positions := make(map[string]int)
	for range limit {
		if ctx.Err() != nil || stop.Err() != nil || d.ActiveLease(ctx) != active || d.leader.Generation() != generation {
			return nil
		}
		inst, pending, id, _, err := d.claim(ctx, generation, active.Epoch, seen)
		if errors.Is(err, errFenceLost) {
			return nil
		}
		if err != nil {
			return err
		}
		if id == "" {
			break
		}
		seen = append(seen, id)
		if inst == nil {
			continue
		}
		claimedIDs = append(claimedIDs, inst.id)
		for _, cmd := range pending {
			position, ok := positions[cmd.assetID]
			if !ok {
				position = len(groups)
				positions[cmd.assetID] = position
				groups = append(groups, nil)
			}
			groups[position] = append(groups[position], delivery{inst, cmd})
		}
	}
	if len(claimedIDs) == 0 {
		return nil
	}
	defer func() { d.duration.Record(ctx, time.Since(started).Seconds()) }()
	complete, err := d.deliver(ctx, stop, gateway, groups, generation, active.Epoch)
	if !complete || err != nil {
		return err
	}
	for _, id := range claimedIDs {
		if ctx.Err() != nil || stop.Err() != nil || d.ActiveLease(ctx) != active || d.leader.Generation() != generation {
			return nil
		}
		if err := d.finalize(ctx, id, generation, active.Epoch); err != nil {
			return err
		}
	}
	return nil
}

func (d *Dispatcher) deliver(ctx, stop, gateway context.Context, groups [][]delivery, generation, epoch int64) (bool, error) {
	sem := make(chan struct{}, sendConcurrency)
	var wg sync.WaitGroup
	var halt atomic.Bool
	var failure atomic.Pointer[error]
	for _, group := range groups {
		if halt.Load() || stop.Err() != nil || ctx.Err() != nil {
			break
		}
		sem <- struct{}{}
		if halt.Load() || stop.Err() != nil || ctx.Err() != nil {
			<-sem
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			for _, item := range group {
				if halt.Load() || stop.Err() != nil || ctx.Err() != nil {
					return
				}
				ok, err := d.send(ctx, gateway, item.inst, item.cmd, generation, epoch)
				if err != nil {
					failure.CompareAndSwap(nil, &err)
				}
				if err == nil && !ok && !item.inst.validUntil.After(time.Now()) {
					continue
				}
				if err != nil || !ok {
					halt.Store(true)
					return
				}
			}
		})
	}
	wg.Wait()
	if err := failure.Load(); err != nil {
		return false, *err
	}
	return !halt.Load() && stop.Err() == nil && ctx.Err() == nil, nil
}

// rankingTx runs fn in a leader transaction that commits only while the
// persisted leader generation and site lease still match generation and epoch.
func (d *Dispatcher) rankingTx(ctx context.Context, generation, epoch int64, fn func(leader.DB) error) error {
	return d.leader.Tx(ctx, func(tx leader.DB) error {
		if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '1s'"); err != nil {
			return err
		}
		if err := d.rankingFence(ctx, tx, generation, epoch); err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			return err
		}
		return d.rankingFence(ctx, tx, generation, epoch)
	})
}

// checkRankingFence keeps the persisted fence rows stable until the transaction commits.
func (d *Dispatcher) checkRankingFence(ctx context.Context, tx leader.DB, generation, epoch int64) error {
	rows, err := tx.Query(ctx, `
		SELECT generation FROM jammy.leader_generation
		WHERE name = $1 AND generation = $2 FOR SHARE`, d.leader.Name(), generation)
	if err != nil {
		return err
	}
	if !held(rows) {
		return errors.Join(errFenceLost, rows.Err())
	}
	if d.lease.Enabled() {
		rows, err := tx.Query(ctx, `
			SELECT epoch FROM jammy.site_lease_state
			WHERE site_id = $1 AND epoch = $2 AND holder AND NOT fenced
			  AND renewed_at > clock_timestamp() - make_interval(secs => $3)
			FOR SHARE`, d.siteID, epoch, d.lease.Fence().Seconds())
		if err != nil {
			return err
		}
		if !held(rows) {
			return errors.Join(errFenceLost, rows.Err())
		}
		// pubMu may be held by a publication waiting for this transaction's connection.
		d.stateMu.Lock()
		current := d.state.Epoch == epoch && d.leaseFresh()
		d.stateMu.Unlock()
		if !current {
			return errFenceLost
		}
	}
	if generation != d.leader.Generation() {
		return errFenceLost
	}
	return nil
}

// held reports whether rows has a row, and closes it.
func held(rows pgx.Rows) bool {
	defer rows.Close()
	return rows.Next()
}

// RefreshRanking recomputes the curtailment ranking in ranking mode while the lease is active.
func (d *Dispatcher) RefreshRanking(ctx context.Context) error {
	if d.mode != ModeRanking {
		return nil
	}
	active := d.ActiveLease(ctx)
	if !active.Active {
		return nil
	}
	generation := d.leader.Generation()
	err := d.rankingTx(ctx, generation, active.Epoch, func(tx leader.DB) error {
		_, err := d.ranking.Refresh(ctx, tx, generation, active.Epoch)
		return err
	})
	if errors.Is(err, errFenceLost) {
		return nil
	}
	return err
}

func (d *Dispatcher) claim(ctx context.Context, generation, epoch int64, seen []string) (*claimed, []command, string, bool, error) {
	var inst *claimed
	var pending []command
	var didWork bool
	var id string
	tx := func(fn func(leader.DB) error) error { return d.leader.Tx(ctx, fn) }
	if d.mode == ModeRanking {
		tx = func(fn func(leader.DB) error) error { return d.rankingTx(ctx, generation, epoch, fn) }
	}
	err := tx(func(tx leader.DB) error {
		inst, pending, id, didWork = nil, nil, "", false
		var row claimed
		err := tx.QueryRow(ctx, `
			SELECT instruction_id, body, (target_reduction_kw * 1000)::bigint, valid_until, status
			FROM jammy.instructions
			WHERE status IN ('accepted','dispatching') AND valid_from <= now() AND now() < valid_until
 AND NOT (instruction_id::text = ANY(coalesce($1::text[], ARRAY[]::text[])))
			ORDER BY (status = 'dispatching') DESC, received_at, instruction_id
			LIMIT 1 FOR UPDATE SKIP LOCKED`, seen).Scan(&row.id, &row.body, &row.targetMilli, &row.validUntil, &row.status)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		id = row.id
		if row.status == "accepted" {
			hasCommands, activeExcluded, err := d.allocate(ctx, tx, &row, generation, epoch)
			if err != nil {
				return err
			}
			if !hasCommands && activeExcluded {
				if row.validUntil.Sub(d.clock()) <= d.minRemaining {
					if _, err := tx.Exec(ctx, `
						WITH updated AS (
							UPDATE jammy.instructions SET status = 'expired'
							WHERE instruction_id = $1 AND status = 'accepted'
							RETURNING instruction_id
						)
						INSERT INTO jammy.control_events
							(event_type, site_id, instruction_id, generation, epoch, data)
						SELECT 'instruction.status', $2, instruction_id, $3, $4,
							jsonb_build_object('status', 'expired', 'previous_status', 'accepted')
						FROM updated WHERE $5`,
						row.id, d.siteID, generation, epoch, d.events); err != nil {
						return err
					}
					didWork = true
				}
				return nil
			}
			if _, err := tx.Exec(ctx, `
				WITH updated AS (
					UPDATE jammy.instructions SET status = 'dispatching', allocation_mode = $1
					WHERE instruction_id = $2
					RETURNING instruction_id, allocation_mode
				)
				INSERT INTO jammy.control_events
					(event_type, site_id, instruction_id, generation, epoch, data)
				SELECT 'instruction.allocated', $3, u.instruction_id, $4, $5,
					jsonb_build_object(
						'allocation_mode', u.allocation_mode,
						'commands', coalesce((
							SELECT jsonb_agg(jsonb_build_object(
								'command_id', command_id, 'asset_id', asset_id,
								'reduction_kw', reduction_kw::text
							) ORDER BY asset_id)
							FROM jammy.commands WHERE instruction_id = u.instruction_id
						), '[]'),
						'exclusions', coalesce((
							SELECT jsonb_agg(jsonb_build_object(
								'asset_id', asset_id, 'reasons', reasons
							) ORDER BY asset_id)
							FROM jammy.allocation_exclusions
							WHERE instruction_id = u.instruction_id
						), '[]')
					)
				FROM updated AS u WHERE $6`,
				d.mode, row.id, d.siteID, generation, epoch, d.events); err != nil {
				return err
			}
		}
		rows, err := tx.Query(ctx, `
			SELECT command_id::text, asset_id, reduction_kw::text FROM jammy.commands
			WHERE instruction_id = $1 AND status = 'pending' ORDER BY asset_id`, row.id)
		if err != nil {
			return err
		}
		pending, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (command, error) {
			var c command
			return c, r.Scan(&c.id, &c.assetID, &c.reductionKW)
		})
		if err != nil {
			return err
		}
		inst = &row
		didWork = true
		return nil
	})
	return inst, pending, id, didWork, err
}

// routingKeys returns the stored body's routing keys: nil for all assets.
// ok is false when the body cannot be read, which allocates nothing.
func routingKeys(body []byte) (keys []string, ok bool) {
	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(body, &parsed); err != nil || parsed == nil {
		return nil, false
	}
	raw, present := parsed["routing_keys"]
	if !present || string(raw) == "null" {
		return nil, true
	}
	if err := json.Unmarshal(raw, &keys); err != nil {
		return nil, false
	}
	// A key with NUL can never equal an asset_id, and PostgreSQL rejects it in text.
	usable := make([]string, 0, len(keys))
	for _, key := range keys {
		if !strings.ContainsRune(key, 0) {
			usable = append(usable, key)
		}
	}
	return usable, true
}

func (d *Dispatcher) allocate(ctx context.Context, tx leader.DB, inst *claimed, generation, epoch int64) (bool, bool, error) {
	keys, ok := routingKeys(inst.body)
	if !ok {
		slog.WarnContext(ctx, "Instruction body is unreadable; allocating no commands")
		return false, false, nil
	}
	var shares map[string]int64
	var activeExcluded bool
	if d.mode == ModeRanking {
		result, _, err := d.ranking.Allocate(ctx, tx, ranking.Input{
			InstructionID: inst.id, TargetMilli: inst.targetMilli, RoutingKeys: keys,
			Generation: generation, Epoch: epoch,
		})
		if err != nil {
			return false, false, err
		}
		shares = result.Allocations
		activeExcluded = result.HasActiveExclusion
	} else {
		var err error
		if shares, err = d.proportional(ctx, tx, inst, keys); err != nil {
			return false, false, err
		}
	}
	batch := &pgx.Batch{}
	for _, id := range slices.Sorted(maps.Keys(shares)) {
		if share := shares[id]; share > 0 {
			batch.Queue(`
				INSERT INTO jammy.commands
					(command_id, instruction_id, asset_id, reduction_kw, generation, epoch, status)
				VALUES ($1, $2, $3, $4::numeric, $5, $6, 'pending')
				ON CONFLICT (instruction_id, asset_id) DO NOTHING`,
				uuid.New().String(), inst.id, id, instruction.FormatKW(share), generation, epoch)
		}
	}
	if batch.Len() == 0 {
		return false, activeExcluded, nil
	}
	results := tx.SendBatch(ctx, batch)
	for range batch.Len() {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return false, activeExcluded, err
		}
	}
	return true, activeExcluded, results.Close()
}

// proportional splits the target across the selected solar assets by fresh power.
func (d *Dispatcher) proportional(ctx context.Context, tx leader.DB, inst *claimed, keys []string) (map[string]int64, error) {
	var wanted any // NULL selects every solar asset
	if keys != nil {
		wanted = keys
	}
	rows, err := tx.Query(ctx, `
		SELECT a.asset_id,
			trunc(greatest(CASE WHEN s.event_time >= now() - make_interval(secs => $1)
			                    THEN s.primary_value ELSE 0 END, 0)::numeric * 1000)::bigint
		FROM jammy.assets AS a
		LEFT JOIN jammy.latest_state AS s ON s.routing_key = a.asset_id AND s.profile = 'solar'
		WHERE a.profile = 'solar' AND ($2::text[] IS NULL OR a.asset_id = ANY($2::text[]))`,
		d.maxAge.Seconds(), wanted)
	if err != nil {
		return nil, err
	}
	assets, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (allocate.Asset, error) {
		var a allocate.Asset
		return a, r.Scan(&a.ID, &a.CapacityMilli)
	})
	if err != nil {
		return nil, err
	}
	shares, _ := allocate.Allocate(inst.targetMilli, assets)
	return shares, nil
}

func (d *Dispatcher) finalize(ctx context.Context, instructionID string, generation, epoch int64) error {
	status := ""
	err := d.rankingTx(ctx, generation, epoch, func(tx leader.DB) error {
		status = ""
		err := tx.QueryRow(ctx, `
			WITH updated AS (
				UPDATE jammy.instructions AS i
				SET status = CASE WHEN targets.acked_kw = i.target_reduction_kw
				                  THEN 'dispatched' ELSE 'partially_dispatched' END
				FROM (
					SELECT coalesce(sum(reduction_kw) FILTER (WHERE status = 'acked'), 0) AS acked_kw,
					       count(*) FILTER (WHERE status = 'pending') AS pending
					FROM jammy.commands WHERE instruction_id = $1
				) AS targets
				WHERE i.instruction_id = $1 AND i.status = 'dispatching' AND targets.pending = 0
				RETURNING i.instruction_id, i.status
			), event AS (
				INSERT INTO jammy.control_events
					(event_type, site_id, instruction_id, generation, epoch, data)
				SELECT 'instruction.status', $2, instruction_id, $3, $4,
					jsonb_build_object('status', status, 'previous_status', 'dispatching')
				FROM updated WHERE $5
			)
			SELECT status FROM updated`, instructionID, d.siteID, generation, epoch, d.events).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	if errors.Is(err, errFenceLost) {
		return nil
	}
	if err == nil && status != "" {
		slog.InfoContext(ctx, "Instruction finalized", "instruction_id", instructionID, "status", status)
	}
	return err
}

// Expire marks unfinished instructions past valid_until as expired.
func (d *Dispatcher) Expire(ctx context.Context) error {
	d.pubMu.Lock()
	epoch := d.state.Epoch
	d.pubMu.Unlock()
	type expired struct{ id, previous string }
	var done []expired
	err := d.leader.Tx(ctx, func(tx leader.DB) error {
		rows, err := tx.Query(ctx, `
			WITH target AS (
				SELECT instruction_id, status FROM jammy.instructions
				WHERE status IN ('accepted', 'dispatching') AND valid_until <= now()
				FOR UPDATE
			), updated AS (
				UPDATE jammy.instructions AS i SET status = 'expired'
				FROM target WHERE i.instruction_id = target.instruction_id
				RETURNING i.instruction_id, target.status AS previous_status
			), event AS (
				INSERT INTO jammy.control_events
					(event_type, site_id, instruction_id, generation, epoch, data)
				SELECT 'instruction.status', $1, instruction_id, $2, $3,
					jsonb_build_object('status', 'expired', 'previous_status', previous_status)
				FROM updated WHERE $4
			)
			SELECT instruction_id, previous_status FROM updated`, d.siteID, d.leader.Generation(), epoch, d.events)
		if err != nil {
			return err
		}
		done, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (expired, error) {
			var e expired
			return e, r.Scan(&e.id, &e.previous)
		})
		return err
	})
	if err == nil {
		for _, e := range done {
			slog.InfoContext(ctx, "Instruction expired", "instruction_id", e.id, "status", "expired", "previous_status", e.previous)
		}
	}
	return err
}

func (d *Dispatcher) PendingStats(ctx context.Context) (int64, float64, error) {
	var count int64
	var oldest float64
	err := d.leader.Tx(ctx, func(tx leader.DB) error {
		return tx.QueryRow(ctx, `
			SELECT count(*), greatest(0, extract(epoch FROM (now() - min(received_at))))::double precision
			FROM jammy.instructions
			WHERE status IN ('accepted','dispatching') AND valid_from <= now() AND now() < valid_until
		`).Scan(&count, &oldest)
	})
	return count, oldest, err
}

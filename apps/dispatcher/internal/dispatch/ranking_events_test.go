package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/leader"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease/leasetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// setupRankedPlants adds solar-2 (20 kW), solar-3 (30 kW) and solar-4 (no
// telemetry) and lowers solar-1 to 10 kW.
func setupRankedPlants(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	exec(t, pool, "UPDATE jammy.latest_state SET primary_value = 10 WHERE routing_key = 'solar-1'")
	exec(t, pool, `INSERT INTO jammy.assets VALUES
		('solar-2', 'tenant-a', 'solar', 100), ('solar-3', 'tenant-a', 'solar', 100), ('solar-4', 'tenant-a', 'solar', 100)`)
	exec(t, pool, `INSERT INTO jammy.latest_state VALUES
		('solar-2', 'solar', 20, now(), now()), ('solar-3', 'solar', 30, now(), now())`)
}

func routingBody(t *testing.T, keys []string) []byte {
	t.Helper()
	if keys == nil {
		return []byte("{}")
	}
	body, err := json.Marshal(map[string]any{"routing_keys": keys})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func rankingOptions(ld Leader, url string) Options {
	return Options{GatewayURL: url, Leader: ld, CommandTimeout: 10 * time.Second, MaxAge: 120 * time.Second,
		AllocationMode: ModeRanking, AbnormalLookback: 15 * time.Minute, SiteID: "site-a"}
}

func count(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestNewRejectsUnknownAllocationMode(t *testing.T) {
	if _, err := New(Options{AllocationMode: "random"}); err == nil {
		t.Fatal("accepted ALLOCATION_MODE=random")
	}
}

func TestNoDuplicateCommandsOnLeaderSwitchRanking(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	id := insertInstruction(t, pool, "25.000", []byte("{}"))
	first := acquire(t, pool, "a")
	second := leader.New(pool, "dispatcher", "b")
	t.Cleanup(func() { second.Release(ctx, 0) })
	rec := &recorder{}
	server := gateway(t, func(body sent, _ http.Header) int {
		if rec.add(body) == 1 {
			first.Release(ctx, 0)
			exec(t, pool, "UPDATE jammy.latest_state SET primary_value = 1")
			exec(t, pool, "INSERT INTO jammy.assets VALUES ('solar-new', 'tenant-a', 'solar', 100)")
			exec(t, pool, "INSERT INTO jammy.latest_state VALUES ('solar-new', 'solar', 40, now(), now())")
			if _, ok, err := second.TryAcquire(ctx); err != nil || !ok {
				t.Errorf("second acquire %v %v", ok, err)
			}
		}
		return http.StatusOK
	})
	if claimed, err := newDispatcher(t, rankingOptions(first, server.URL)).DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("first dispatch %v %v", claimed, err)
	}
	if claimed, err := newDispatcher(t, rankingOptions(second, server.URL)).DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("second dispatch %v %v", claimed, err)
	}
	seen := rec.all()
	if len(seen) != 2 || seen[0]["command_id"] != seen[1]["command_id"] ||
		seen[0]["reduction_kw"] != "25.000" || seen[1]["reduction_kw"] != "25.000" ||
		seen[0]["generation"].(float64)+1 != seen[1]["generation"].(float64) {
		t.Fatalf("seen %v", seen)
	}
	commands, status := statuses(t, pool, id)
	if len(commands) != 1 || commands[0].status != "acked" || status != "dispatched" {
		t.Fatalf("commands %v status %s", commands, status)
	}
}

func TestRankedDispatchUsesRankAndRecordsInScopeExclusions(t *testing.T) {
	for _, tc := range []struct {
		wanted     []string
		expected   []string
		exclusions string
	}{
		{nil, []string{"solar-1=10.000", "solar-2=15.000"}, "[{solar-4 [no_telemetry]}]"},
		{[]string{"solar-3", "solar-2"}, []string{"solar-2=20.000", "solar-3=5.000"}, "[]"},
	} {
		t.Run(fmt.Sprint(tc.wanted), func(t *testing.T) {
			ctx := context.Background()
			pool := setup(t)
			setupRankedPlants(t, pool)
			id := insertInstruction(t, pool, "25.000", routingBody(t, tc.wanted))
			rec := &recorder{}
			server := gateway(t, func(body sent, _ http.Header) int {
				rec.add(body)
				return http.StatusOK
			})
			d := newDispatcher(t, rankingOptions(acquire(t, pool, "a"), server.URL))
			if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
				t.Fatalf("dispatch %v %v", claimed, err)
			}
			var seen []string
			for _, body := range rec.all() {
				seen = append(seen, fmt.Sprintf("%v=%v", body["asset_id"], body["reduction_kw"]))
			}
			sort.Strings(seen)
			if !slices.Equal(seen, tc.expected) {
				t.Fatalf("seen %v", seen)
			}
			var status, mode string
			if err := pool.QueryRow(ctx, "SELECT status, allocation_mode FROM jammy.instructions WHERE instruction_id = $1", id).
				Scan(&status, &mode); err != nil || status != "dispatched" || mode != "ranking" {
				t.Fatalf("%s %s %v", status, mode, err)
			}
			rows, err := pool.Query(ctx, "SELECT asset_id, reasons FROM jammy.allocation_exclusions WHERE instruction_id = $1 ORDER BY asset_id", id)
			if err != nil {
				t.Fatal(err)
			}
			type exclusion struct {
				Asset   string
				Reasons []string
			}
			got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[exclusion])
			if err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(got) != tc.exclusions && (tc.exclusions != "[]" || len(got) != 0) {
				t.Fatalf("exclusions %v", got)
			}
		})
	}
}

func TestRankedDispatchExcludesActivePlantsAndDispatchesRemaining(t *testing.T) {
	for _, target := range []string{"25", "100"} {
		t.Run(target, func(t *testing.T) {
			ctx := context.Background()
			pool := setup(t)
			setupRankedPlants(t, pool)
			first := insertInstruction(t, pool, target, routingBody(t, []string{"solar-1", "solar-2"}))
			second := insertInstruction(t, pool, "25.000", []byte("{}"))
			waiting := insertInstruction(t, pool, "25.000", []byte("{}"))
			rec := &recorder{}
			server := gateway(t, func(body sent, _ http.Header) int {
				rec.add(body)
				return http.StatusOK
			})
			d := newDispatcher(t, rankingOptions(acquire(t, pool, "a"), server.URL))
			if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
				t.Fatalf("dispatch first %v %v", claimed, err)
			}
			if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
				t.Fatalf("dispatch second during first window %v %v", claimed, err)
			}
			var got []string
			for _, body := range rec.all() {
				if body["instruction_id"] == second {
					got = append(got, fmt.Sprintf("%v=%v", body["asset_id"], body["reduction_kw"]))
				}
			}
			if !slices.Equal(got, []string{"solar-3=25.000"}) {
				t.Fatalf("second sent %v", got)
			}
			// All three plants are now active; waiting stays accepted with active_curtailment exclusions.
			if claimed, err := d.DispatchOne(ctx, ctx, ctx); claimed || err != nil {
				t.Fatalf("claimed when all plants busy: %v %v", claimed, err)
			}
			if commands, status := statuses(t, pool, waiting); len(commands) != 0 || status != "accepted" {
				t.Fatalf("waiting %v %s", commands, status)
			}
			exec(t, pool, "UPDATE jammy.instructions SET valid_until = now() WHERE instruction_id = $1", waiting)
			if err := d.Expire(ctx); err != nil {
				t.Fatal(err)
			}
			if commands, status := statuses(t, pool, waiting); len(commands) != 0 || status != "expired" {
				t.Fatalf("waiting %v %s", commands, status)
			}
			_ = first
		})
	}
}

func TestRefreshRequiresRankingModeAndActiveLeadership(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	ld := leader.New(pool, "dispatcher", "a")
	t.Cleanup(func() { ld.Release(ctx, 0) })
	ranked := newDispatcher(t, rankingOptions(ld, ""))
	if err := ranked.RefreshRanking(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ld.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("acquire %v %v", ok, err)
	}
	if err := newDispatcher(t, Options{Leader: ld, MaxAge: 120 * time.Second}).RefreshRanking(ctx); err != nil {
		t.Fatal(err)
	}
	inactive := rankingOptions(ld, "")
	inactive.Lease = lease.New(&leasetest.Table{}, leaseOptions("site-a", newClock(100)))
	if err := newDispatcher(t, inactive).RefreshRanking(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(t, pool, "jammy.curtailment_ranking"); n != 0 {
		t.Fatalf("ranking rows %d", n)
	}
	if err := ranked.RefreshRanking(ctx); err != nil {
		t.Fatal(err)
	}
	var assets []string
	rows, err := pool.Query(ctx, "SELECT asset_id FROM jammy.curtailment_ranking")
	if err != nil {
		t.Fatal(err)
	}
	if assets, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil || !slices.Equal(assets, []string{"solar-1"}) {
		t.Fatalf("ranking %v %v", assets, err)
	}
}

func TestRankedClaimRollsBackWhenFenced(t *testing.T) {
	for _, lost := range []string{"generation", "epoch", "freshness"} {
		t.Run(lost, func(t *testing.T) {
			ctx := context.Background()
			pool := setup(t)
			setupRankedPlants(t, pool)
			id := insertInstruction(t, pool, "25.000", []byte("{}"))
			ld := acquire(t, pool, "a")
			clock := newClock(100)
			table := &leasetest.Table{}
			table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: farFuture})
			opts := rankingOptions(ld, "")
			opts.Lease = lease.New(table, leaseOptions("site-a", clock))
			opts.Clock = clock.Now
			d := newDispatcher(t, opts)
			if err := d.RenewLease(ctx); err != nil {
				t.Fatal(err)
			}
			if !d.ActiveLease(ctx).Active {
				t.Fatal("lease inactive")
			}
			switch lost {
			case "generation":
				exec(t, pool, "UPDATE jammy.leader_generation SET generation = $1 WHERE name = $2", ld.Generation()+1, ld.Name())
			case "epoch":
				exec(t, pool, "UPDATE jammy.site_lease_state SET epoch = 5")
			case "freshness":
				checks := 0
				d.rankingFence = func(ctx context.Context, tx leader.DB, generation, epoch int64) error {
					// The second check follows the refresh: the renewal ages past the fence meanwhile.
					if checks++; checks == 2 {
						clock.Advance(opts.Lease.Fence())
					}
					return d.checkRankingFence(ctx, tx, generation, epoch)
				}
			}
			if claimed, err := d.DispatchOne(ctx, ctx, ctx); claimed || err != nil {
				t.Fatalf("dispatch %v %v", claimed, err)
			}
			if lost == "freshness" && clock.Now() != time.Unix(110, 0) {
				t.Fatalf("clock %v", clock.Now())
			}
			if err := d.RefreshRanking(ctx); err != nil {
				t.Fatal(err)
			}
			if commands, status := statuses(t, pool, id); len(commands) != 0 || status != "accepted" {
				t.Fatalf("commands %v status %s", commands, status)
			}
			if r, e := count(t, pool, "jammy.curtailment_ranking"), count(t, pool, "jammy.allocation_exclusions"); r != 0 || e != 0 {
				t.Fatalf("ranking %d exclusions %d", r, e)
			}
		})
	}
}

type event struct {
	Type          string
	Site          string
	InstructionID *string
	Generation    *int64
	Epoch         *int64
	Data          map[string]any
}

func events(t *testing.T, pool *pgxpool.Pool, kind string) []event {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT event_type, site_id, instruction_id, generation, epoch, data FROM jammy.control_events
		WHERE $1 = '' OR event_type = $1 ORDER BY seq`, kind)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[event])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func eventOptions(ld Leader, url string, enabled bool) Options {
	return Options{GatewayURL: url, Leader: ld, CommandTimeout: 10 * time.Second, MaxAge: 120 * time.Second,
		SiteID: "site-a", ControlEvents: enabled}
}

func common(e event) string {
	return fmt.Sprintf("%s %s %v %v %v", e.Type, e.Site, deref(e.InstructionID), deref(e.Generation), deref(e.Epoch))
}

func deref[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

func jsonText(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestDispatchEvents(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			ctx := context.Background()
			pool := setup(t)
			id := insertInstruction(t, pool, "25.000", []byte("{}"))
			ld := acquire(t, pool, "a")
			server := gateway(t, func(sent, http.Header) int { return http.StatusOK })
			if claimed, err := newDispatcher(t, eventOptions(ld, server.URL, enabled)).DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
				t.Fatalf("dispatch %v %v", claimed, err)
			}
			commands, status := statuses(t, pool, id)
			if status != "dispatched" {
				t.Fatalf("status %s", status)
			}
			received := events(t, pool, "")
			if !enabled {
				if len(received) != 0 {
					t.Fatalf("events %+v", received)
				}
				return
			}
			if len(received) != 3 {
				t.Fatalf("events %+v", received)
			}
			want := fmt.Sprintf("site-a %s %d 0", id, ld.Generation())
			allocated, result, finished := received[0], received[1], received[2]
			if common(allocated) != "instruction.allocated "+want || jsonText(t, allocated.Data) !=
				fmt.Sprintf(`{"allocation_mode":"proportional","commands":[{"asset_id":"solar-1","command_id":"%s","reduction_kw":"25.000"}],"exclusions":[]}`, commands[0].id) {
				t.Fatalf("allocated %s %v", common(allocated), allocated.Data)
			}
			sentAt, _ := result.Data["sent_at"].(string)
			ackedAt, _ := result.Data["acked_at"].(string)
			delete(result.Data, "sent_at")
			delete(result.Data, "acked_at")
			if common(result) != "command.result "+want || jsonText(t, result.Data) !=
				fmt.Sprintf(`{"asset_id":"solar-1","command_id":"%s","reduction_kw":"25.000","status":"acked"}`, commands[0].id) ||
				len(sentAt) == 0 || sentAt[len(sentAt)-1] != 'Z' || len(ackedAt) == 0 || ackedAt[len(ackedAt)-1] != 'Z' {
				t.Fatalf("result %s %v %q %q", common(result), result.Data, sentAt, ackedAt)
			}
			if common(finished) != "instruction.status "+want ||
				jsonText(t, finished.Data) != `{"previous_status":"dispatching","status":"dispatched"}` {
				t.Fatalf("finished %s %v", common(finished), finished.Data)
			}
		})
	}
}

func TestRankedAllocationEventListsExclusions(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	setupRankedPlants(t, pool)
	insertInstruction(t, pool, "25.000", []byte("{}"))
	server := gateway(t, func(sent, http.Header) int { return http.StatusOK })
	opts := rankingOptions(acquire(t, pool, "a"), server.URL)
	opts.ControlEvents = true
	if claimed, err := newDispatcher(t, opts).DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("dispatch %v %v", claimed, err)
	}
	allocated := events(t, pool, "instruction.allocated")
	if len(allocated) != 1 || allocated[0].Data["allocation_mode"] != "ranking" ||
		jsonText(t, allocated[0].Data["exclusions"]) != `[{"asset_id":"solar-4","reasons":["no_telemetry"]}]` {
		t.Fatalf("allocated %+v", allocated)
	}
	if len(events(t, pool, "ranking.updated")) != 1 {
		t.Fatal("allocation did not record ranking.updated")
	}
}

func TestResumedDispatchReusesCommandWithoutSecondAllocation(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	insertInstruction(t, pool, "25.000", []byte("{}"))
	ld := acquire(t, pool, "a")
	_, pending, _, _, err := newDispatcher(t, eventOptions(ld, "", true)).claim(ctx, ld.Generation(), 0, nil)
	if err != nil || len(pending) != 1 {
		t.Fatalf("claim %v %v", pending, err)
	}
	ld.Release(ctx, 0)
	resumed, ok, err := ld.TryAcquire(ctx)
	if err != nil || !ok {
		t.Fatalf("acquire %v %v", ok, err)
	}
	server := gateway(t, func(sent, http.Header) int { return http.StatusOK })
	if claimed, err := newDispatcher(t, eventOptions(ld, server.URL, true)).DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("dispatch %v %v", claimed, err)
	}
	if n := len(events(t, pool, "instruction.allocated")); n != 1 {
		t.Fatalf("allocated events %d", n)
	}
	results := events(t, pool, "command.result")
	if len(results) != 1 || deref(results[0].Generation) != resumed || results[0].Data["command_id"] != pending[0].id {
		t.Fatalf("results %+v", results)
	}
}

func TestSupersededCommandResultWritesNoEvent(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	insertInstruction(t, pool, "25.000", []byte("{}"))
	server := gateway(t, func(sent, http.Header) int {
		exec(t, pool, "UPDATE jammy.commands SET generation = generation + 1")
		return http.StatusOK
	})
	if claimed, err := newDispatcher(t, eventOptions(acquire(t, pool, "a"), server.URL, true)).DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("dispatch %v %v", claimed, err)
	}
	if r, s := events(t, pool, "command.result"), events(t, pool, "instruction.status"); len(r) != 0 || len(s) != 0 {
		t.Fatalf("results %+v statuses %+v", r, s)
	}
}

func TestFencedRankingRefreshWritesNoEvent(t *testing.T) {
	ctx := context.Background()
	pool := setup(t)
	opts := rankingOptions(acquire(t, pool, "a"), "")
	opts.ControlEvents = true
	d := newDispatcher(t, opts)
	checks := 0
	d.rankingFence = func(ctx context.Context, tx leader.DB, generation, epoch int64) error {
		if checks++; checks == 2 {
			return errFenceLost
		}
		return d.checkRankingFence(ctx, tx, generation, epoch)
	}
	if err := d.RefreshRanking(ctx); err != nil {
		t.Fatal(err)
	}
	if checks != 2 || len(events(t, pool, "")) != 0 || count(t, pool, "jammy.curtailment_ranking") != 0 {
		t.Fatalf("checks %d events %+v", checks, events(t, pool, ""))
	}
}

func TestExpireEvents(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			ctx := context.Background()
			pool := setup(t)
			first := insertInstruction(t, pool, "25.000", []byte("{}"))
			second := insertInstruction(t, pool, "25.000", []byte("{}"))
			exec(t, pool, "UPDATE jammy.instructions SET valid_until = now()")
			exec(t, pool, "UPDATE jammy.instructions SET status = 'dispatching' WHERE instruction_id = $1", second)
			ld := acquire(t, pool, "a")
			d := newDispatcher(t, eventOptions(ld, "", enabled))
			for range 2 {
				if err := d.Expire(ctx); err != nil {
					t.Fatal(err)
				}
			}
			received := events(t, pool, "")
			if !enabled {
				if len(received) != 0 {
					t.Fatalf("events %+v", received)
				}
				return
			}
			got := map[string]string{}
			for _, e := range received {
				got[deref(e.InstructionID).(string)] = fmt.Sprintf("%s %v %v %s", e.Type, deref(e.Generation), deref(e.Epoch), jsonText(t, e.Data))
			}
			gen := ld.Generation()
			want := map[string]string{
				first:  fmt.Sprintf(`instruction.status %d 0 {"previous_status":"accepted","status":"expired"}`, gen),
				second: fmt.Sprintf(`instruction.status %d 0 {"previous_status":"dispatching","status":"expired"}`, gen),
			}
			if len(received) != 2 || fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("events %v", got)
			}
		})
	}
}

func TestBlockedInstructionCanBeSkippedForTheRestOfTheCycle(t *testing.T) {
	ctx := t.Context()
	pool := setup(t)
	setupRankedPlants(t, pool)
	insertInstruction(t, pool, "25.000", routingBody(t, []string{"solar-1"}))
	waiting := insertInstruction(t, pool, "25.000", routingBody(t, []string{"solar-1"}))
	ready := insertInstruction(t, pool, "5.000", routingBody(t, []string{"solar-2"}))
	server := gateway(t, func(body sent, _ http.Header) int { return http.StatusOK })
	d := newDispatcher(t, rankingOptions(acquire(t, pool, "a"), server.URL))
	if claimed, err := d.DispatchOne(ctx, ctx, ctx); !claimed || err != nil {
		t.Fatalf("dispatch first: %v, %v", claimed, err)
	}
	var seen []string
	for _, want := range []string{waiting, ready} {
		id, err := d.DispatchNext(ctx, ctx, ctx, seen)
		if id != want || err != nil {
			t.Fatalf("dispatch next = %q, %v, want %q", id, err, want)
		}
		seen = append(seen, id)
	}
	if _, status := statuses(t, pool, waiting); status != "accepted" {
		t.Fatalf("blocked instruction status = %s", status)
	}
	if _, status := statuses(t, pool, ready); status != "dispatched" {
		t.Fatalf("ready instruction status = %s", status)
	}
}

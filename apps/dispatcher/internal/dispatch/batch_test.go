package dispatch

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease"
	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/lease/leasetest"
)

func TestBatchKeepsAssetOrderWhileAnotherAssetProgresses(t *testing.T) {
	pool := setup(t)
	setupRankedPlants(t, pool)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	first := insertInstruction(t, pool, "5.000", routingBody(t, []string{"solar-1"}))
	second := insertInstruction(t, pool, "5.000", routingBody(t, []string{"solar-1"}))
	other := insertInstruction(t, pool, "5.000", routingBody(t, []string{"solar-2"}))
	arrived := make(chan string, 3)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	server := gateway(t, func(body sent, _ http.Header) int {
		id, _ := body["instruction_id"].(string)
		arrived <- id
		if id == first {
			<-release
		}
		return http.StatusOK
	})
	defer unblock()
	d := newDispatcher(t, Options{Leader: acquire(t, pool, "a"), GatewayURL: server.URL, CommandTimeout: 30 * time.Second, MaxAge: 120 * time.Second})
	done := make(chan error, 1)
	go func() { done <- d.DispatchBatch(ctx, ctx, ctx, 100) }()
	for range 2 {
		select {
		case id := <-arrived:
			if id != first && id != other {
				t.Fatalf("asset order violated, received %s before releasing first command", id)
			}
		case <-ctx.Done():
			t.Fatal("independent asset did not progress")
		}
	}
	unblock()
	select {
	case id := <-arrived:
		if id != second {
			t.Fatalf("last command = %s, want %s", id, second)
		}
	case <-ctx.Done():
		t.Fatal("second command did not arrive")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{first, second, other} {
		commands, _ := statuses(t, pool, id)
		if len(commands) != 1 || commands[0].status != "acked" {
			t.Fatalf("instruction %s commands %+v", id, commands)
		}
	}
}

func TestBatchLeavesUnsentCommandsForNextCycle(t *testing.T) {
	ctx := t.Context()
	stop, cancel := context.WithCancel(ctx)
	defer cancel()
	pool := setup(t)
	first := insertInstruction(t, pool, "5.000", []byte("{}"))
	second := insertInstruction(t, pool, "5.000", []byte("{}"))
	server := gateway(t, func(body sent, _ http.Header) int {
		if body["instruction_id"] == first {
			cancel()
		}
		return http.StatusOK
	})
	d := newDispatcher(t, Options{Leader: acquire(t, pool, "a"), GatewayURL: server.URL,
		CommandTimeout: time.Second, MaxAge: 120 * time.Second})
	if err := d.DispatchBatch(ctx, stop, ctx, 100); err != nil {
		t.Fatal(err)
	}
	before, status := statuses(t, pool, second)
	if status != "dispatching" || len(before) != 1 || before[0].status != "pending" {
		t.Fatalf("second instruction after stop = %s, %+v", status, before)
	}
	if err := d.DispatchBatch(ctx, ctx, ctx, 100); err != nil {
		t.Fatal(err)
	}
	after, status := statuses(t, pool, second)
	if status != "dispatched" || len(after) != 1 || after[0].id != before[0].id || after[0].status != "acked" {
		t.Fatalf("second instruction after recovery = %s, %+v", status, after)
	}
}

func TestBatchRecordsFailureBeforeSendingNextCommandForAsset(t *testing.T) {
	ctx := t.Context()
	pool := setup(t)
	first := insertInstruction(t, pool, "5.000", []byte("{}"))
	second := insertInstruction(t, pool, "5.000", []byte("{}"))
	server := gateway(t, func(body sent, _ http.Header) int {
		if body["instruction_id"] == first {
			return http.StatusServiceUnavailable
		}
		commands, _ := statuses(t, pool, first)
		if len(commands) != 1 || commands[0].status != "error" {
			t.Errorf("first result must be recorded before the second send: %+v", commands)
		}
		return http.StatusOK
	})
	d := newDispatcher(t, Options{Leader: acquire(t, pool, "a"), GatewayURL: server.URL,
		CommandTimeout: time.Second, MaxAge: 120 * time.Second})
	if err := d.DispatchBatch(ctx, ctx, ctx, 100); err != nil {
		t.Fatal(err)
	}
	commands, _ := statuses(t, pool, second)
	if len(commands) != 1 || commands[0].status != "acked" {
		t.Fatalf("second command: %+v", commands)
	}
}

func TestBatchCannotFinalizeUnderStaleEpoch(t *testing.T) {
	ctx := t.Context()
	pool := setup(t)
	id := insertInstruction(t, pool, "5.000", []byte("{}"))
	exec(t, pool, "UPDATE jammy.instructions SET status='dispatching' WHERE instruction_id=$1", id)
	clock := newClock(100)
	table := &leasetest.Table{}
	table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: farFuture})
	l := lease.New(table, leaseOptions("site-a", clock))
	ld := acquire(t, pool, "a")
	d := newDispatcher(t, Options{Leader: ld, SiteID: "site-a", Lease: l, Clock: clock.Now})
	if err := d.RenewLease(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.finalize(ctx, id, ld.Generation(), 3); err != nil && !errors.Is(err, errFenceLost) {
		t.Fatal(err)
	}
	if _, status := statuses(t, pool, id); status != "dispatching" {
		t.Fatalf("stale epoch finalized instruction: %s", status)
	}
}

func TestBatchStopsAtEpochChangeAndResumesWithSameCommandIDs(t *testing.T) {
	ctx := t.Context()
	pool := setup(t)
	ids := []string{
		insertInstruction(t, pool, "5.000", []byte("{}")),
		insertInstruction(t, pool, "5.000", []byte("{}")),
		insertInstruction(t, pool, "5.000", []byte("{}")),
	}
	clock := newClock(100)
	table := &leasetest.Table{}
	table.Put(&leasetest.Item{Holder: "site-a", Epoch: 4, ExpiresAt: farFuture})
	var d *Dispatcher
	var received []string
	var switched bool
	server := gateway(t, func(body sent, _ http.Header) int {
		id, _ := body["instruction_id"].(string)
		command, _ := body["command_id"].(string)
		received = append(received, id+" "+command)
		if id == ids[1] && !switched {
			switched = true
			table.Put(&leasetest.Item{Holder: "site-a", Epoch: 5, ExpiresAt: farFuture})
			clock.Advance(5 * time.Second)
			if err := d.RenewLease(ctx); err != nil {
				t.Error(err)
			}
		}
		return http.StatusOK
	})
	d = newDispatcher(t, Options{Leader: acquire(t, pool, "a"), GatewayURL: server.URL, SiteID: "site-a",
		Lease: lease.New(table, leaseOptions("site-a", clock)), Clock: clock.Now,
		CommandTimeout: time.Second, MaxAge: 120 * time.Second})
	if err := d.RenewLease(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.DispatchBatch(ctx, ctx, ctx, 100); err != nil {
		t.Fatal(err)
	}
	unfinished, status := statuses(t, pool, ids[1])
	if len(received) != 2 || status != "dispatching" || len(unfinished) != 1 || unfinished[0].status != "pending" {
		t.Fatalf("after epoch change: sends %v, %s %+v", received, status, unfinished)
	}
	if err := d.DispatchBatch(ctx, ctx, ctx, 100); err != nil {
		t.Fatal(err)
	}
	last, _ := statuses(t, pool, ids[2])
	if len(received) != 4 || received[2] != received[1] || len(last) != 1 || received[3] != ids[2]+" "+last[0].id {
		t.Fatalf("resume order: %v", received)
	}
	for _, id := range ids {
		if _, status := statuses(t, pool, id); status != "dispatched" {
			t.Fatalf("instruction %s status %s", id, status)
		}
	}
}

func TestBatchExpiredCommandDoesNotHoldOtherInstructions(t *testing.T) {
	ctx := t.Context()
	pool := setup(t)
	setupRankedPlants(t, pool)
	first := insertInstruction(t, pool, "5.000", routingBody(t, []string{"solar-1"}))
	expiring := insertInstruction(t, pool, "5.000", routingBody(t, []string{"solar-1"}))
	other := insertInstruction(t, pool, "5.000", routingBody(t, []string{"solar-2"}))
	deadline := time.Now().Add(2 * time.Second)
	exec(t, pool, "UPDATE jammy.instructions SET valid_until=$2 WHERE instruction_id=$1", expiring, deadline)
	server := gateway(t, func(body sent, _ http.Header) int {
		switch body["instruction_id"] {
		case first:
			time.Sleep(time.Until(deadline) + 100*time.Millisecond)
		case expiring:
			t.Error("expired command was sent")
		}
		return http.StatusOK
	})
	d := newDispatcher(t, Options{Leader: acquire(t, pool, "a"), GatewayURL: server.URL,
		CommandTimeout: 5 * time.Second, MaxAge: 120 * time.Second})
	if err := d.DispatchBatch(ctx, ctx, ctx, 100); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{first, other} {
		if _, status := statuses(t, pool, id); status != "dispatched" {
			t.Fatalf("instruction %s status %s", id, status)
		}
	}
	commands, status := statuses(t, pool, expiring)
	if status != "dispatching" || len(commands) != 1 || commands[0].status != "pending" {
		t.Fatalf("expired instruction = %s, %+v", status, commands)
	}
}

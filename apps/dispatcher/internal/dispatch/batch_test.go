package dispatch

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestBatchKeepsAssetOrderWhileAnotherAssetProgresses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool := setup(t)
	setupRankedPlants(t, pool)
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
	d := newDispatcher(t, Options{Leader: acquire(t, pool, "a"), GatewayURL: server.URL, CommandTimeout: 5 * time.Second, MaxAge: 120 * time.Second})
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

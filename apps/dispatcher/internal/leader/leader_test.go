package leader

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/cloud4-final/jammy-application/apps/dispatcher/internal/testdb"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

func pools(t *testing.T) (*pgxpool.Pool, *pgxpool.Pool) {
	t.Helper()
	dsn, one := testdb.New(t)
	two, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(two.Close)
	return one, two
}

func TestOnlyOneLeader(t *testing.T) {
	one, two := pools(t)
	ctx := context.Background()
	leaders := []*Leader{New(one, "dispatcher", "one"), New(two, "dispatcher", "two")}
	var wg sync.WaitGroup
	held := make([]bool, len(leaders))
	for i, l := range leaders {
		wg.Go(func() {
			_, ok, err := l.TryAcquire(ctx)
			if err != nil {
				t.Error(err)
			}
			held[i] = ok
		})
	}
	wg.Wait()
	defer func() {
		for _, l := range leaders {
			l.Release(ctx, 0)
		}
	}()
	if held[0] == held[1] {
		t.Fatalf("held %v, want exactly one leader", held)
	}
}

func TestGenerationIncrementsOnTakeover(t *testing.T) {
	one, two := pools(t)
	ctx := context.Background()
	first, second := New(one, "dispatcher", "first"), New(two, "dispatcher", "second")
	initial, ok, err := first.TryAcquire(ctx)
	if err != nil || !ok {
		t.Fatalf("first acquire: %v %v", ok, err)
	}
	if again, ok, _ := first.TryAcquire(ctx); !ok || again != initial {
		t.Fatalf("held leader returned %d %v", again, ok)
	}
	first.Release(ctx, 0)
	defer second.Release(ctx, 0)
	next, ok, err := second.TryAcquire(ctx)
	if err != nil || !ok || next != initial+1 {
		t.Fatalf("second acquire: %d %v %v, want %d", next, ok, err, initial+1)
	}
	var holder string
	if err := two.QueryRow(ctx, "SELECT holder FROM jammy.leader_generation WHERE name='dispatcher'").Scan(&holder); err != nil || holder != "second" {
		t.Fatalf("holder %q %v", holder, err)
	}
}

func TestReleaseUnlocksBeforeClose(t *testing.T) {
	one, two := pools(t)
	ctx := context.Background()
	first, second := New(one, "dispatcher", "first"), New(two, "dispatcher", "second")
	initial, ok, err := first.TryAcquire(ctx)
	if err != nil || !ok {
		t.Fatalf("first acquire: %v %v", ok, err)
	}
	var acquired int64
	first.beforeClose = func() {
		acquired, _, _ = second.TryAcquire(ctx)
	}
	first.Release(ctx, 0)
	defer second.Release(ctx, 0)
	if acquired != initial+1 {
		t.Fatalf("second acquired %d before close, want %d", acquired, initial+1)
	}
}

func TestReleaseIgnoresOtherGeneration(t *testing.T) {
	_, pool := testdb.New(t)
	ctx := context.Background()
	l := New(pool, "dispatcher", "a")
	gen, _, err := l.TryAcquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release(ctx, 0)
	l.Release(ctx, gen+1)
	if l.Generation() != gen || !l.IsHeld(ctx) {
		t.Fatal("release of another generation dropped leadership")
	}
	if err := l.Tx(ctx, func(DB) error { return nil }); err != nil {
		t.Fatal(err)
	}
	l.Release(ctx, gen)
	if l.Generation() != 0 || l.Tx(ctx, func(DB) error { return nil }) != ErrNotLeader {
		t.Fatal("release of own generation kept leadership")
	}
}

func TestLeaderPingReportsHealthAndReleasesOnError(t *testing.T) {
	_, pool := testdb.New(t)
	ctx := context.Background()
	l := New(pool, "dispatcher", "ping-test")
	if held, _ := l.Ping(ctx); held {
		t.Fatal("ping reported leadership before acquire")
	}
	if _, ok, err := l.TryAcquire(ctx); err != nil || !ok {
		t.Fatalf("acquire: %v %v", ok, err)
	}
	defer l.Release(ctx, 0)
	if held, healthy := l.Ping(ctx); !held || !healthy {
		t.Fatalf("ping %v %v", held, healthy)
	}
	l.mu.Lock()
	_ = l.conn.Conn().Close(ctx)
	l.mu.Unlock()
	if held, healthy := l.Ping(ctx); !held || healthy {
		t.Fatalf("ping after close %v %v", held, healthy)
	}
	if l.Generation() != 0 || l.IsHeld(ctx) {
		t.Fatal("failed ping kept leadership")
	}
}

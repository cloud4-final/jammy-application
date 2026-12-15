package leasegate

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

type fakeRow struct {
	age float64
	err error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(*float64) = r.age
	return nil
}

type fakeDB struct {
	row   fakeRow
	reads int
}

func (d *fakeDB) QueryRow(context.Context, string, ...any) pgx.Row {
	d.reads++
	return d.row
}

func newGate(db *fakeDB, clock *time.Time) *Gate {
	g := New("jammy-a", 165*time.Second, db)
	g.now = func() time.Time { return *clock }
	return g
}

func TestFreshLeaseAccepts(t *testing.T) {
	clock := time.Unix(1000, 0)
	db := &fakeDB{row: fakeRow{age: 12}} // fenced after 10s, still inside grace
	if err := newGate(db, &clock).Check(context.Background()); err != nil {
		t.Fatalf("want accept, got %v", err)
	}
}

func TestStaleLeaseRejects(t *testing.T) {
	clock := time.Unix(1000, 0)
	db := &fakeDB{row: fakeRow{age: 165}}
	if err := newGate(db, &clock).Check(context.Background()); !errors.Is(err, ErrStale) {
		t.Fatalf("want ErrStale, got %v", err)
	}
}

func TestMissingRowRejects(t *testing.T) {
	clock := time.Unix(1000, 0)
	db := &fakeDB{row: fakeRow{err: pgx.ErrNoRows}}
	if err := newGate(db, &clock).Check(context.Background()); !errors.Is(err, ErrStale) {
		t.Fatalf("want ErrStale, got %v", err)
	}
}

func TestReadFailureUsesLastConfirmation(t *testing.T) {
	clock := time.Unix(1000, 0)
	db := &fakeDB{row: fakeRow{age: 5}}
	g := newGate(db, &clock)
	if err := g.Check(context.Background()); err != nil {
		t.Fatalf("want accept, got %v", err)
	}
	db.row = fakeRow{err: errors.New("connection refused")}
	clock = clock.Add(100 * time.Second)
	if err := g.Check(context.Background()); err != nil {
		t.Fatalf("read failure inside grace should accept, got %v", err)
	}
	clock = clock.Add(70 * time.Second) // 170s after last confirmation
	if err := g.Check(context.Background()); err == nil {
		t.Fatal("read failure after grace should reject")
	}
}

func TestReadFailureWithoutConfirmationRejects(t *testing.T) {
	clock := time.Unix(1000, 0)
	db := &fakeDB{row: fakeRow{err: errors.New("connection refused")}}
	if err := newGate(db, &clock).Check(context.Background()); err == nil {
		t.Fatal("want reject before any confirmation")
	}
}

func TestReadsAtMostOncePerSecond(t *testing.T) {
	clock := time.Unix(1000, 0)
	db := &fakeDB{row: fakeRow{age: 5}}
	g := newGate(db, &clock)
	for range 5 {
		_ = g.Check(context.Background())
	}
	if db.reads != 1 {
		t.Fatalf("want 1 read, got %d", db.reads)
	}
	clock = clock.Add(time.Second)
	_ = g.Check(context.Background())
	if db.reads != 2 {
		t.Fatalf("want 2 reads, got %d", db.reads)
	}
}

type blockingRow struct{ ctx context.Context }

func (r blockingRow) Scan(...any) error {
	<-r.ctx.Done()
	return r.ctx.Err()
}

type blockingDB struct{}

func (blockingDB) QueryRow(ctx context.Context, _ string, _ ...any) pgx.Row {
	return blockingRow{ctx}
}

func TestStuckReadIsBounded(t *testing.T) {
	g := New("jammy-a", 165*time.Second, blockingDB{})
	g.timeout = 10 * time.Millisecond
	start := time.Now()
	if err := g.Check(context.Background()); err == nil {
		t.Fatal("want reject when the first read never completes")
	}
	if time.Since(start) > time.Second {
		t.Fatalf("stuck read held Check for %v", time.Since(start))
	}
}

func TestReadFailureDoesNotExtendGrace(t *testing.T) {
	clock := time.Unix(1000, 0)
	db := &fakeDB{row: fakeRow{age: 160}}
	g := newGate(db, &clock)
	if err := g.Check(context.Background()); err != nil {
		t.Fatalf("want accept, got %v", err)
	}
	db.row = fakeRow{err: errors.New("connection refused")}
	clock = clock.Add(2 * time.Second)
	if err := g.Check(context.Background()); err != nil {
		t.Fatalf("read failure inside grace should accept, got %v", err)
	}
	clock = clock.Add(10 * time.Second)
	if err := g.Check(context.Background()); err == nil {
		t.Fatal("read failure 172s after the renewal must reject")
	}
}

func TestReadFailureDoesNotReopenStaleLease(t *testing.T) {
	clock := time.Unix(1000, 0)
	db := &fakeDB{row: fakeRow{age: 160}}
	g := newGate(db, &clock)
	_ = g.Check(context.Background())
	db.row = fakeRow{age: 170}
	clock = clock.Add(10 * time.Second)
	if err := g.Check(context.Background()); !errors.Is(err, ErrStale) {
		t.Fatalf("want ErrStale, got %v", err)
	}
	db.row = fakeRow{err: errors.New("connection refused")}
	clock = clock.Add(2 * time.Second)
	if err := g.Check(context.Background()); err == nil {
		t.Fatal("read failure must not reopen a stale lease")
	}
	db.row = fakeRow{age: 1}
	clock = clock.Add(2 * time.Second)
	if err := g.Check(context.Background()); err != nil {
		t.Fatalf("new renewal should reopen, got %v", err)
	}
}

type ctxDB struct{ row fakeRow }

func (d ctxDB) QueryRow(ctx context.Context, _ string, _ ...any) pgx.Row {
	if err := ctx.Err(); err != nil {
		return fakeRow{err: err}
	}
	return d.row
}

func TestCanceledRequestDoesNotFailTheRead(t *testing.T) {
	clock := time.Unix(1000, 0)
	g := New("jammy-a", 165*time.Second, ctxDB{fakeRow{age: 5}})
	g.now = func() time.Time { return clock }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.Check(ctx); err != nil {
		t.Fatalf("canceled request must not poison the shared read, got %v", err)
	}
}

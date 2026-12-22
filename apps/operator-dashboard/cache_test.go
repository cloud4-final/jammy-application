package main

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReadCacheRunsOneQueryForConcurrentViewers(t *testing.T) {
	cache := &readCache{ttl: time.Minute}
	var queries atomic.Int64
	release := make(chan struct{})
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			data, err := cache.load(t.Context(), "overview", func(context.Context) (any, error) {
				queries.Add(1)
				<-release
				return "data", nil
			})
			if data != "data" || err != nil {
				t.Errorf("load = %v, %v", data, err)
			}
		})
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if queries.Load() != 1 {
		t.Fatalf("queries = %d", queries.Load())
	}
}

func TestReadCacheDoesNotKeepErrors(t *testing.T) {
	cache := &readCache{ttl: time.Minute}
	var queries int
	for range 2 {
		_, err := cache.load(t.Context(), "ranking", func(context.Context) (any, error) {
			queries++
			return nil, context.DeadlineExceeded
		})
		if err == nil {
			t.Fatal("missing error")
		}
	}
	if queries != 2 {
		t.Fatalf("queries = %d", queries)
	}
}

func TestScreenDelayBudget(t *testing.T) {
	if readCacheTTL != time.Second {
		t.Fatalf("read cache TTL = %s", readCacheTTL)
	}
	script, err := assets.ReadFile(assetsPath + "app.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"window.setInterval(() => { if (!document.hidden) refresh(); }, 2_000);",
		`document.addEventListener("visibilitychange", () => { if (!document.hidden) refresh(); });`,
	} {
		if !strings.Contains(string(script), want) {
			t.Fatalf("app.js lacks %q", want)
		}
	}
}

func TestReadCacheReturnsQueryPanicAsError(t *testing.T) {
	cache := &readCache{ttl: time.Minute}
	_, err := cache.load(t.Context(), "overview", func(context.Context) (any, error) { panic("boom") })
	if err == nil {
		t.Fatal("missing error")
	}
	data, err := cache.load(t.Context(), "overview", func(context.Context) (any, error) { return "data", nil })
	if data != "data" || err != nil {
		t.Fatalf("load after panic = %v, %v", data, err)
	}
}

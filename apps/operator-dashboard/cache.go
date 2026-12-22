package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

const readCacheTTL = time.Second

type readCache struct {
	ttl     time.Duration
	mu      sync.Mutex
	entries map[string]*readEntry
}

type readEntry struct {
	done    chan struct{}
	expires time.Time
	data    any
	err     error
}

func (c *readCache) load(ctx context.Context, key string, query func(context.Context) (any, error)) (any, error) {
	c.mu.Lock()
	entry := c.entries[key]
	if entry == nil || (!entry.expires.IsZero() && !time.Now().Before(entry.expires)) {
		entry = &readEntry{done: make(chan struct{})}
		if c.entries == nil {
			c.entries = map[string]*readEntry{}
		}
		c.entries[key] = entry
		go c.fill(context.WithoutCancel(ctx), key, entry, query)
	}
	c.mu.Unlock()
	select {
	case <-entry.done:
		return entry.data, entry.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *readCache) fill(ctx context.Context, key string, entry *readEntry, query func(context.Context) (any, error)) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			slog.Error("cached query panicked", "key", key, "panic", r)
			entry.data, entry.err = nil, fmt.Errorf("query panic: %v", r)
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		entry.expires = time.Now().Add(c.ttl)
		if entry.err != nil {
			delete(c.entries, key)
		}
		close(entry.done)
	}()
	entry.data, entry.err = query(ctx)
}

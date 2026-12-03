// Package publish checks the evt streams and publishes batches with ack waits.
// Streams are create-only: existing streams are never updated.
package publish

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloud4-final/jammy-application/apps/evt-relay/internal/tables"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ErrSubjectMismatch means an existing stream does not capture the relay subject.
var ErrSubjectMismatch = errors.New("existing stream does not capture the relay subject")

// ErrStreamMissing means a stream is absent and creation is disabled.
var ErrStreamMissing = errors.New("stream does not exist and EVT_CREATE_STREAMS is false")

// checkTTL is how long the readiness stream check is cached.
const checkTTL = 10 * time.Second

type Publisher struct {
	js        jetstream.JetStream
	connected func() bool
	site      string
	classes   []string
	create    bool
	replicas  int
	maxAge    time.Duration
	prepared  atomic.Bool

	mu        sync.Mutex
	checkedAt time.Time
	checked   bool
}

// New returns a publisher for the given classes.
func New(js jetstream.JetStream, connected func() bool, site string, classes []string, create bool, replicas int, maxAge time.Duration) *Publisher {
	return &Publisher{js: js, connected: connected, site: site, classes: classes, create: create, replicas: replicas, maxAge: maxAge}
}

func (p *Publisher) desired(class string) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name: tables.Stream(class), Subjects: []string{"jammy.evt." + class + ".*"},
		Replicas: p.replicas, MaxAge: p.maxAge, Storage: jetstream.FileStorage,
		Discard: jetstream.DiscardOld, Duplicates: 2 * time.Minute,
	}
}

// Prepared reports whether every stream was found or created.
func (p *Publisher) Prepared() bool { return p.prepared.Load() }

// Prepare ensures every class stream. It wraps ErrSubjectMismatch or
// ErrStreamMissing, or returns the NATS error.
func (p *Publisher) Prepare(ctx context.Context) error {
	if !p.connected() {
		return errors.New("NATS unavailable")
	}
	for _, class := range p.classes {
		if err := p.ensure(ctx, class); err != nil {
			return fmt.Errorf("stream %s: %w", tables.Stream(class), err)
		}
	}
	p.prepared.Store(true)
	return nil
}

func (p *Publisher) ensure(ctx context.Context, class string) error {
	cfg := p.desired(class)
	stream, err := p.js.Stream(ctx, cfg.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		if !p.create {
			return ErrStreamMissing
		}
		stream, err = p.js.CreateStream(ctx, cfg)
		if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			stream, err = p.js.Stream(ctx, cfg.Name)
		}
	}
	if err != nil {
		return err
	}
	actual := stream.CachedInfo().Config
	subject := tables.Subject(class, p.site)
	captured := false
	for _, s := range actual.Subjects {
		captured = captured || matches(s, subject)
	}
	if !captured {
		return fmt.Errorf("%w %s", ErrSubjectMismatch, subject)
	}
	var fields, have, want []string
	differs := func(field string, a, d any) {
		if a != d {
			fields = append(fields, field)
			have = append(have, fmt.Sprint(a))
			want = append(want, fmt.Sprint(d))
		}
	}
	differs("replicas", actual.Replicas, cfg.Replicas)
	differs("max_age", actual.MaxAge, cfg.MaxAge)
	differs("discard", actual.Discard, cfg.Discard)
	differs("duplicates", actual.Duplicates, cfg.Duplicates)
	if len(fields) > 0 {
		slog.Warn("Stream config differs from desired; not modified", "stream", cfg.Name,
			"field", strings.Join(fields, ","), "actual", strings.Join(have, ","), "desired", strings.Join(want, ","))
	}
	return nil
}

// matches reports whether filter, which may hold * and >, matches subject.
func matches(filter, subject string) bool {
	f, s := strings.Split(filter, "."), strings.Split(subject, ".")
	for i, token := range f {
		if token == ">" {
			return len(s) > i
		}
		if i >= len(s) || (token != "*" && token != s[i]) {
			return false
		}
	}
	return len(f) == len(s)
}

// Check reports whether NATS is connected and every class stream exists.
// The stream lookup is cached for 10 seconds.
func (p *Publisher) Check(ctx context.Context) bool {
	if !p.connected() {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if time.Since(p.checkedAt) < checkTTL {
		return p.checked
	}
	ok := true
	for _, class := range p.classes {
		if _, err := p.js.Stream(ctx, tables.Stream(class)); err != nil {
			ok = false
			break
		}
	}
	if ctx.Err() == nil {
		p.checked, p.checkedAt = ok, time.Now()
	}
	return ok
}

// Publish sends every message and waits for every ack. It returns the number
// of acks the stream marked as duplicate.
func (p *Publisher) Publish(ctx context.Context, msgs []*nats.Msg) (int, error) {
	futures := make([]jetstream.PubAckFuture, 0, len(msgs))
	for _, msg := range msgs {
		future, err := p.js.PublishMsgAsync(msg)
		if err != nil {
			return 0, err
		}
		futures = append(futures, future)
	}
	// Wait on each future, not PublishAsyncComplete: that channel also waits
	// for the other class loop sharing this JetStream context.
	duplicates := 0
	for _, future := range futures {
		select {
		case ack := <-future.Ok():
			if ack.Duplicate {
				duplicates++
			}
		case err := <-future.Err():
			return 0, err
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return duplicates, nil
}

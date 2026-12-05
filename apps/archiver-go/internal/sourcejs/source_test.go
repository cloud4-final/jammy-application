package sourcejs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"
)

type fixtureMessage struct {
	jetstream.Msg
	body []byte
}

func (m fixtureMessage) Data() []byte { return m.body }
func (m fixtureMessage) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: 1}}, nil
}
func (m fixtureMessage) InProgress() error { return nil }

type fixtureConsumer struct {
	jetstream.Consumer
	message  jetstream.Msg
	requests int
}

func (f *fixtureConsumer) Fetch(_ int, _ ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	f.requests++
	messages := make(chan jetstream.Msg, 1)
	if f.requests == 1 {
		messages <- f.message
	}
	close(messages)
	return fixtureBatch{messages}, nil
}

type fixtureBatch struct{ messages chan jetstream.Msg }

func (f fixtureBatch) Messages() <-chan jetstream.Msg { return f.messages }
func (f fixtureBatch) Error() error                   { return nil }

func TestRunFlushesAtByteOrTimeThreshold(t *testing.T) {
	for _, test := range []struct {
		name     string
		limit    int64
		interval time.Duration
		minimum  time.Duration
	}{
		{"bytes", 3, time.Hour, 0},
		{"time", 64, 20 * time.Millisecond, 20 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			consumer := &fixtureConsumer{message: fixtureMessage{body: []byte("abc")}}
			started := time.Now()
			flushed := false
			err := Run(ctx, consumer, test.limit, test.interval, time.Second, 0, func(_ context.Context, messages []jetstream.Msg) error {
				if len(messages) != 1 || time.Since(started) < test.minimum {
					t.Fatalf("unexpected flush of %d messages", len(messages))
				}
				flushed = true
				cancel()
				return nil
			}, func(int) {}, nil, nil)
			if err != nil || !flushed {
				t.Fatalf("flush=%v error=%v", flushed, err)
			}
			if test.name == "bytes" && consumer.requests != 1 {
				t.Fatal("byte flush waited for another pull")
			}
		})
	}
}

func TestRunRetriesFailedFlushBeforeFetching(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	consumer := &fixtureConsumer{message: fixtureMessage{body: []byte("abc")}}
	var failures int
	var first time.Time
	err := Run(ctx, consumer, 3, time.Hour, time.Second, 0, func(_ context.Context, messages []jetstream.Msg) error {
		if len(messages) != 1 || consumer.requests != 1 {
			t.Fatalf("retry lost the original batch or fetched more")
		}
		if failures == 0 {
			failures++
			first = time.Now()
			return errors.New("failed upload")
		}
		if time.Since(first) < time.Second {
			t.Fatal("retry did not back off for one second")
		}
		cancel()
		return nil
	}, func(int) {}, nil, nil)
	if err != nil || ctx.Err() != context.Canceled {
		t.Fatalf("unexpected retry result: %v, %v", err, ctx.Err())
	}
}

type poisonMessage struct {
	fixtureMessage
	terminated bool
}

func (m *poisonMessage) Headers() nats.Header {
	headers := nats.Header{}
	headers.Set("Content-Type", "application/x-protobuf")
	headers.Set("Jammy-Ingest-Id", "test")
	headers.Set("Jammy-Received-At-Ms", "0")
	return headers
}

func (m *poisonMessage) Term() error {
	if m.terminated {
		return jetstream.ErrMsgAlreadyAckd
	}
	m.terminated = true
	return nil
}

type headerMessage struct {
	fixtureMessage
	headers nats.Header
}

func (m headerMessage) Headers() nats.Header { return m.headers }

func TestFlushTraceContextExtractsTraceparentAndLinks(t *testing.T) {
	first := headerMessage{headers: nats.Header{
		"Traceparent": {"00-00000000000000000000000000000042-0000000000000023-01"},
	}}
	second := headerMessage{headers: nats.Header{
		"traceparent": {"00-00000000000000000000000000000043-0000000000000024-01"},
	}}
	missing := headerMessage{}

	parent, links := FlushTraceContext(t.Context(), []jetstream.Msg{missing, first, first, second})
	sc := trace.SpanContextFromContext(parent)
	wantTraceID, err := trace.TraceIDFromHex("00000000000000000000000000000042")
	if err != nil {
		t.Fatal(err)
	}
	wantSpanID, err := trace.SpanIDFromHex("0000000000000023")
	if err != nil {
		t.Fatal(err)
	}
	if !sc.IsValid() || sc.TraceID() != wantTraceID || sc.SpanID() != wantSpanID {
		t.Fatalf("got parent span context %+v", sc)
	}
	if len(links) != 2 {
		t.Fatalf("got %d links, want 2 deduplicated links", len(links))
	}

	emptyParent, emptyLinks := FlushTraceContext(t.Context(), []jetstream.Msg{missing})
	if trace.SpanContextFromContext(emptyParent).IsValid() || len(emptyLinks) != 0 {
		t.Fatalf("expected invalid span context and no links when traceparent is missing")
	}
}

func TestFlushTerminatesUndecodableBatch(t *testing.T) {
	message := &poisonMessage{fixtureMessage: fixtureMessage{body: []byte{0xff}}}
	poison := 0
	archiver := Archiver{Poison: func(context.Context) { poison++ }}
	for range 2 {
		if err := archiver.Flush(t.Context(), []jetstream.Msg{message}); err != nil {
			t.Fatal(err)
		}
	}
	if !message.terminated || poison != 1 {
		t.Fatalf("terminated=%v poison=%d", message.terminated, poison)
	}
}

type shutdownConsumer struct {
	jetstream.Consumer
	message jetstream.Msg
	cancel  context.CancelFunc
	fetched bool
}

func (c *shutdownConsumer) Fetch(_ int, _ ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	messages := make(chan jetstream.Msg, 1)
	if !c.fetched {
		c.fetched = true
		messages <- c.message
		c.cancel()
	}
	close(messages)
	return fixtureBatch{messages}, nil
}

func TestRunRetriesFailedFlushDuringShutdownWithinBudget(t *testing.T) {
	t.Run("cancels an in-flight flush when the drain budget expires", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		consumer := &fixtureConsumer{message: fixtureMessage{body: []byte("abc")}}
		budget := 50 * time.Millisecond
		err := Run(ctx, consumer, 1, time.Hour, time.Second, budget, func(work context.Context, _ []jetstream.Msg) error {
			cancel()
			select {
			case <-work.Done():
				return context.Cause(work)
			case <-time.After(time.Second):
				return errors.New("flush context remained active after shutdown budget")
			}
		}, func(int) {}, nil, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("flush returned %v, want shutdown deadline error", err)
		}
	})

	t.Run("retries and succeeds within drain budget", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		consumer := &shutdownConsumer{message: fixtureMessage{body: []byte("abc")}, cancel: cancel}
		attempts := 0
		started := time.Now()
		err := Run(ctx, consumer, 64, time.Hour, time.Second, 3*time.Second, func(_ context.Context, messages []jetstream.Msg) error {
			attempts++
			if len(messages) != 1 {
				t.Fatalf("got %d messages, want 1", len(messages))
			}
			if attempts == 1 {
				return errors.New("transient s3 error")
			}
			return nil
		}, func(int) {}, nil, nil)
		if err != nil {
			t.Fatalf("expected shutdown retry to succeed, got %v", err)
		}
		if attempts != 2 || time.Since(started) < RetryWait {
			t.Fatalf("attempts=%d elapsed=%s, want 2 attempts after retry wait", attempts, time.Since(started))
		}
	})

	t.Run("stops retrying once drain budget expires", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		consumer := &shutdownConsumer{message: fixtureMessage{body: []byte("abc")}, cancel: cancel}
		attempts := 0
		wantErr := errors.New("persistent s3 error")
		err := Run(ctx, consumer, 64, time.Hour, time.Second, 200*time.Millisecond, func(_ context.Context, _ []jetstream.Msg) error {
			attempts++
			return wantErr
		}, func(int) {}, nil, nil)
		if !errors.Is(err, wantErr) || attempts != 1 {
			t.Fatalf("got err=%v attempts=%d, want %v with 1 attempt", err, attempts, wantErr)
		}
	})

	t.Run("zero drain budget aborts without retry", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		consumer := &shutdownConsumer{message: fixtureMessage{body: []byte("abc")}, cancel: cancel}
		attempts := 0
		wantErr := errors.New("transient error")
		err := Run(ctx, consumer, 64, time.Hour, time.Second, 0, func(_ context.Context, _ []jetstream.Msg) error {
			attempts++
			return wantErr
		}, func(int) {}, nil, nil)
		if !errors.Is(err, wantErr) || attempts != 1 {
			t.Fatalf("got err=%v attempts=%d, want %v with 1 attempt", err, attempts, wantErr)
		}
	})
}

// redeliveringConsumer hands the same message back after every NAK with
// NumDelivered raised by one, and cancels the run once the message is acked.
type redeliveringConsumer struct {
	jetstream.Consumer
	message *recordingMessage
	cancel  context.CancelFunc
	sent    int
}

func (c *redeliveringConsumer) Fetch(_ int, _ ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	messages := make(chan jetstream.Msg, 1)
	c.message.mu.Lock()
	acked, naks := c.message.acked, c.message.naks
	c.message.mu.Unlock()
	switch {
	case acked > 0:
		c.cancel()
	case naks == c.sent:
		c.sent++
		c.message.delivered = uint64(c.sent)
		messages <- c.message
	}
	close(messages)
	return fixtureBatch{messages}, nil
}

func TestUploadFailureNeverTerminates(t *testing.T) {
	saved := retryWait
	retryWait = time.Millisecond
	t.Cleanup(func() { retryWait = saved })
	const failedDeliveries = 20
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	message := batchMessage(t, "batch-1", "batch-1", 9, hour)
	store := newMemoryObjects()
	failures := 0
	store.fail = func(key string) error {
		if strings.HasSuffix(key, ".parquet") && message.delivered <= failedDeliveries {
			failures++
			return errors.New("s3: 502 Bad Gateway")
		}
		return nil
	}
	archiver := &Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	consumer := &redeliveringConsumer{message: message, cancel: cancel}
	err := Run(ctx, consumer, 1, time.Hour, time.Second, 0, archiver.Flush, func(int) {}, nil, nil)
	if err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	if message.terms != 0 {
		t.Fatalf("terms=%d reason=%q, want no termination for upload failures", message.terms, message.termReason)
	}
	if message.naks != failedDeliveries || failures != failedDeliveries*flushAttempts {
		t.Fatalf("naks=%d failures=%d, want %d NAKs after %d failed uploads", message.naks, failures, failedDeliveries, failedDeliveries*flushAttempts)
	}
	if message.nakDelay < 48*time.Second || message.nakDelay > 72*time.Second {
		t.Fatalf("last NAK delay=%s, want the 60s cap +/-20%%", message.nakDelay)
	}
	if message.acked != 1 || consumer.sent != failedDeliveries+1 {
		t.Fatalf("acked=%d deliveries=%d, want ack on delivery %d", message.acked, consumer.sent, failedDeliveries+1)
	}
	if key := "raw/profile=synth-small/dt=2026-11-23/hour=12/a1-9-9.parquet"; store.puts[key] != 1 {
		t.Fatalf("puts=%v, want %s uploaded once", store.puts, key)
	}
}

func TestDecodeFailureTerminates(t *testing.T) {
	message := batchMessage(t, "batch-1", "batch-1", 4, time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC))
	message.body = []byte{0xff}
	store := newMemoryObjects()
	poison := 0
	archiver := Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1},
		Lateness: 10 * time.Minute, Poison: func(context.Context) { poison++ }}
	if err := archiver.Flush(t.Context(), []jetstream.Msg{message}); err != nil {
		t.Fatalf("Flush returned %v, want nil", err)
	}
	if message.terms != 1 || message.termReason != "" || poison != 1 {
		t.Fatalf("terms=%d reason=%q poison=%d, want one plain Term counted as poison", message.terms, message.termReason, poison)
	}
	if message.naks != 0 || message.acked != 0 || len(store.puts) != 0 {
		t.Fatalf("naks=%d acked=%d puts=%v, want no NAK, ack or upload", message.naks, message.acked, store.puts)
	}
}

func s3ResponseError(status int, code string) error {
	return &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
		Err:      &smithy.GenericAPIError{Code: code, Message: http.StatusText(status)},
	}}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestPermanentFlushErrorClassification(t *testing.T) {
	for _, test := range []struct {
		name      string
		err       error
		permanent bool
	}{
		{"401 unauthorized", s3ResponseError(http.StatusUnauthorized, "Unauthorized"), false},
		{"403 access denied", s3ResponseError(http.StatusForbidden, "AccessDenied"), false},
		{"404 no such bucket", s3ResponseError(http.StatusNotFound, "NoSuchBucket"), false},
		{"404 no such upload", s3ResponseError(http.StatusNotFound, "NoSuchUpload"), true},
		{"400 request timeout", s3ResponseError(http.StatusBadRequest, "RequestTimeout"), false},
		{"400 request timeout exception", s3ResponseError(http.StatusBadRequest, "RequestTimeoutException"), false},
		{"400 expired token", s3ResponseError(http.StatusBadRequest, "ExpiredToken"), false},
		{"400 expired token exception", s3ResponseError(http.StatusBadRequest, "ExpiredTokenException"), false},
		{"400 bad request", s3ResponseError(http.StatusBadRequest, "InvalidArgument"), true},
		{"wrapped 400", fmt.Errorf("upload archive k: %w", s3ResponseError(http.StatusBadRequest, "InvalidArgument")), true},
		{"wrapped 403", fmt.Errorf("upload archive k: %w", s3ResponseError(http.StatusForbidden, "AccessDenied")), false},
		{"invalid parquet", fmt.Errorf("validate staged archive k: %w: rows", pq.ErrInvalidParquet), true},
		{"parquet encode", fmt.Errorf("stage archive: %w: mixed Parquet schema versions", pq.ErrEncodeParquet), true},
		{"408 request timeout", s3ResponseError(http.StatusRequestTimeout, "RequestTimeout"), false},
		{"429 too many requests", s3ResponseError(http.StatusTooManyRequests, "TooManyRequests"), false},
		{"400 throttling code", s3ResponseError(http.StatusBadRequest, "ThrottlingException"), false},
		{"500 internal error", s3ResponseError(http.StatusInternalServerError, "InternalError"), false},
		{"502 bad gateway", s3ResponseError(http.StatusBadGateway, "BadGateway"), false},
		{"503 slow down", s3ResponseError(http.StatusServiceUnavailable, "SlowDown"), false},
		{"context deadline", fmt.Errorf("upload: %w", context.DeadlineExceeded), false},
		{"context canceled", context.Canceled, false},
		{"network timeout", &net.OpError{Op: "dial", Net: "tcp", Err: timeoutError{}}, false},
		{"unknown error", errors.New("s3: 502 Bad Gateway"), false},
	} {
		if got := permanentFlushError(test.err); got != test.permanent {
			t.Errorf("%s: permanentFlushError = %v, want %v", test.name, got, test.permanent)
		}
	}
}

func TestRetryReason(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want string
	}{
		{"401", s3ResponseError(http.StatusUnauthorized, "Unauthorized"), "auth"},
		{"wrapped 403", fmt.Errorf("upload: %w", s3ResponseError(http.StatusForbidden, "AccessDenied")), "auth"},
		{"404 no such bucket", s3ResponseError(http.StatusNotFound, "NoSuchBucket"), "bucket"},
		{"400 request timeout", s3ResponseError(http.StatusBadRequest, "RequestTimeout"), "io"},
		{"400 request timeout exception", s3ResponseError(http.StatusBadRequest, "RequestTimeoutException"), "io"},
		{"400 expired token", s3ResponseError(http.StatusBadRequest, "ExpiredToken"), "auth"},
		{"400 expired token exception", s3ResponseError(http.StatusBadRequest, "ExpiredTokenException"), "auth"},
		{"429", s3ResponseError(http.StatusTooManyRequests, "TooManyRequests"), "throttle"},
		{"400 throttling code", s3ResponseError(http.StatusBadRequest, "ThrottlingException"), "throttle"},
		{"503 slow down", s3ResponseError(http.StatusServiceUnavailable, "SlowDown"), "throttle"},
		{"500", s3ResponseError(http.StatusInternalServerError, "InternalError"), "server"},
		{"408", s3ResponseError(http.StatusRequestTimeout, "RequestTimeout"), "io"},
		{"wrapped path error", fmt.Errorf("stage: %w", &fs.PathError{Op: "write", Path: "/stage/a", Err: syscall.ENOSPC}), "io"},
		{"network timeout", &net.OpError{Op: "dial", Net: "tcp", Err: timeoutError{}}, "io"},
		{"wrapped context deadline", fmt.Errorf("upload: %w", context.DeadlineExceeded), "io"},
		{"unknown", errors.New("boom"), "unknown"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := RetryReason(test.err); got != test.want {
				t.Errorf("RetryReason() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestPermanentUploadErrorTerminates(t *testing.T) {
	hour := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	message := batchMessage(t, "batch-1", "batch-1", 11, hour)
	store := newMemoryObjects()
	store.fail = func(key string) error {
		if strings.HasSuffix(key, ".parquet") {
			return s3ResponseError(http.StatusBadRequest, "InvalidArgument")
		}
		return nil
	}
	archiver := &Archiver{Archive: pq.Archive{Objects: store, Dir: t.TempDir(), Level: 1}, Lateness: 10 * time.Minute}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	consumer := &onceConsumer{message: message}
	consumer.onFetch = func(requests int) {
		if requests > 1 {
			cancel()
		}
	}
	flushes, deadLetters := 0, 0
	err := Run(ctx, consumer, 1, time.Hour, time.Second, 0, func(work context.Context, messages []jetstream.Msg) error {
		flushes++
		return archiver.Flush(work, messages)
	}, func(int) {}, func(context.Context) { deadLetters++ }, nil)
	if err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	if flushes != 1 {
		t.Fatalf("flush called %d times, want 1 (no retry of a permanent error)", flushes)
	}
	if message.terms != 1 || message.termReason != "permanent_error" || deadLetters != 1 {
		t.Fatalf("terms=%d reason=%q deadLetters=%d, want one permanent_error termination", message.terms, message.termReason, deadLetters)
	}
	if message.naks != 0 || message.acked != 0 || len(store.puts) != 0 {
		t.Fatalf("naks=%d acked=%d puts=%v, want no NAK, ack or upload", message.naks, message.acked, store.puts)
	}
}

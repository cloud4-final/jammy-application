package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.opentelemetry.io/otel/metric/noop"
)

func liveObject(t *testing.T, epoch, asOf string, kw string) []byte {
	t.Helper()
	body := `{"epoch":` + epoch + `,"as_of":"` + asOf + `","tenants":{"tenant-a":[["solar-a",` + kw + `,1]],"tenant-b":[["solar-b",999]]},` +
		`"minute":"2026-12-22T10:58:00+00:00","summaries":{"tenant-a":[{"asset_id":"solar-a","count":60,"avg_kw":12,"min_kw":11,"max_kw":13}],` +
		`"tenant-b":[{"asset_id":"solar-b","count":1,"avg_kw":999,"min_kw":999,"max_kw":999}]}}`
	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	_, _ = writer.Write([]byte(body))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

type liveSource struct {
	body []byte
	tag  string
	err  error
	sent []string
}

func (s *liveSource) fetch(_ context.Context, tag string) ([]byte, string, error) {
	s.sent = append(s.sent, tag)
	if s.err != nil {
		return nil, "", s.err
	}
	if tag == s.tag {
		return nil, "", errNotModified
	}
	return s.body, s.tag, nil
}

func livePortal(t *testing.T, source *liveSource) (portal, *liveHub) {
	t.Helper()
	hub := newLiveHub(source.fetch, nil, nil)
	return portal{
		users: map[string]account{"alice": {Tenant: "tenant-a", Password: "secret"}},
		read:  func(context.Context, string, string) ([]byte, error) { return nil, errMissing },
		live:  hub,
	}, hub
}

func refresh(t *testing.T, hub *liveHub) {
	t.Helper()
	if err := hub.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func liveRequest(path, etag string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r.SetBasicAuth("alice", "secret")
	if etag != "" {
		r.Header.Set("If-None-Match", etag)
	}
	return r
}

func serveLive(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func TestNowReturnsOnlyTheTenantAndRevalidates(t *testing.T) {
	source := &liveSource{body: liveObject(t, "7", "2026-12-22T11:00:00Z", "12.5"), tag: "1"}
	p, hub := livePortal(t, source)
	h := p.handler()
	if rec := serveLive(h, liveRequest("/now", "")); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("before the first object: %d", rec.Code)
	}
	refresh(t, hub)
	rec := serveLive(h, liveRequest("/now?tenant=tenant-b", ""))
	body := rec.Body.String()
	for _, want := range []string{`"as_of":"2026-12-22T11:00:00Z"`, `["solar-a",12.5,1]`, `"total_kw":12`, `"html":"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("status %d body %s lacks %s", rec.Code, body, want)
		}
	}
	if strings.Contains(body, "solar-b") {
		t.Fatalf("other tenant leaked: %s", body)
	}
	etag := rec.Header().Get("ETag")
	if rec = serveLive(h, liveRequest("/now", etag)); etag == "" || rec.Code != http.StatusNotModified || rec.Body.Len() != 0 {
		t.Fatalf("revalidation: etag %q status %d", etag, rec.Code)
	}
	for _, path := range []string{"/now", "/events"} {
		if rec := serveLive(h, httptest.NewRequest(http.MethodGet, path, nil)); rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s without login: %d", path, rec.Code)
		}
	}
}

func TestLiveRefreshTreatsNotModifiedAsNormalAndNeverRegresses(t *testing.T) {
	source := &liveSource{body: liveObject(t, "7", "2026-12-22T11:00:00Z", "1"), tag: "1"}
	p, hub := livePortal(t, source)
	h := p.handler()
	refresh(t, hub)
	refresh(t, hub)
	if strings.Join(source.sent, ",") != ",1" {
		t.Fatalf("conditional tags %q", source.sent)
	}
	for _, tc := range []struct{ epoch, asOf, kw, want string }{
		{"7", "2026-12-22T10:59:59Z", "2", `["solar-a",1,1]`},
		{"6", "2026-12-22T12:00:00Z", "3", `["solar-a",1,1]`},
		{"8", "2026-12-22T10:00:00Z", "4", `["solar-a",4,1]`},
	} {
		source.body, source.tag = liveObject(t, tc.epoch, tc.asOf, tc.kw), source.tag+"+"
		refresh(t, hub)
		if body := serveLive(h, liveRequest("/now", "")).Body.String(); !strings.Contains(body, tc.want) {
			t.Fatalf("epoch %s as_of %s: %s", tc.epoch, tc.asOf, body)
		}
	}
	source.err = errMissing
	if err := hub.refresh(t.Context()); err != nil {
		t.Fatalf("missing object: %v", err)
	}
	source.err = errors.New("unavailable")
	if err := hub.refresh(t.Context()); err == nil {
		t.Fatal("source failure not reported")
	}
}

type stream struct {
	t     *testing.T
	lines *bufio.Scanner
	body  io.Closer
}

func openStream(t *testing.T, url string) (*http.Response, stream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url+"/events", nil)
	req.SetBasicAuth("alice", "secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp, stream{t: t, lines: bufio.NewScanner(resp.Body), body: resp.Body}
}

func (s stream) until(prefix, contains string) string {
	s.t.Helper()
	event := ""
	for s.lines.Scan() {
		line := s.lines.Text()
		if name, ok := strings.CutPrefix(line, "event: "); ok {
			event = name
		}
		if (strings.HasPrefix(line, prefix) || strings.HasPrefix(event+" "+line, prefix)) && strings.Contains(line, contains) {
			return line
		}
	}
	s.t.Fatalf("stream ended before %q %q: %v", prefix, contains, s.lines.Err())
	return ""
}

func liveServer(t *testing.T, p portal) *httptest.Server {
	t.Helper()
	handler, err := instrument(noop.NewMeterProvider().Meter("test"), p.handler())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.Config.WriteTimeout = 100 * time.Millisecond
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func TestEventsPushAndOutliveTheWriteTimeout(t *testing.T) {
	source := &liveSource{body: liveObject(t, "7", "2026-12-22T11:00:00Z", "1"), tag: "1"}
	p, hub := livePortal(t, source)
	refresh(t, hub)
	hub.resend = 50 * time.Millisecond
	server := liveServer(t, p)
	resp, events := openStream(t, server.URL)
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" ||
		resp.Header.Get("Cache-Control") != "private, no-store" {
		t.Fatalf("status %d headers %v", resp.StatusCode, resp.Header)
	}
	events.until("retry: ", "")
	events.until("live data: ", `["solar-a",1,1]`)
	events.until("metering data: ", `"total_kw":12`)
	time.Sleep(250 * time.Millisecond)
	source.body, source.tag = liveObject(t, "7", "2026-12-22T11:00:05Z", "2"), "2"
	refresh(t, hub)
	events.until("live data: ", `["solar-a",2,1]`)
	events.until("live data: ", `["solar-a",2,1]`)
}

func TestEventsKeepAliveBeforeTheFirstObject(t *testing.T) {
	p, hub := livePortal(t, &liveSource{err: errMissing})
	hub.resend = 20 * time.Millisecond
	_, events := openStream(t, liveServer(t, p).URL)
	events.until("event: ping", "")
}

func TestEventsSendPublicStatus(t *testing.T) {
	p, hub := livePortal(t, &liveSource{err: errMissing})
	hub.status = func(context.Context) ([]byte, error) {
		return []byte(`{"service":{"state":"available"},"data":{"state":"checking"},"last_checked_at":"` +
			time.Now().UTC().Format(time.RFC3339) + `","alert":"secret-name"}`), nil
	}
	hub.refreshStatus(t.Context())
	_, events := openStream(t, liveServer(t, p).URL)
	if line := events.until("status data: ", `"available"`); strings.Contains(line, "secret-name") {
		t.Fatal(line)
	}
}

func TestEventsCapAndLifetimeAndShutdown(t *testing.T) {
	p, hub := livePortal(t, &liveSource{err: errMissing})
	hub.limit = 1
	server := liveServer(t, p)
	_, first := openStream(t, server.URL)
	first.until("retry: ", "")
	if resp, _ := openStream(t, server.URL); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("over the cap: %d", resp.StatusCode)
	}
	hub.close()
	if _, err := io.ReadAll(first.body.(io.Reader)); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	p, hub = livePortal(t, &liveSource{err: errMissing})
	hub.lifetime = 50 * time.Millisecond
	resp, _ := openStream(t, liveServer(t, p).URL)
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatalf("lifetime: %v", err)
	}
}

func TestServeClosesStreamsOnShutdown(t *testing.T) {
	p, hub := livePortal(t, &liveSource{err: errMissing})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: p.handler()}
	server.RegisterOnShutdown(hub.close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, server, listener, 2*time.Second) }()
	_, events := openStream(t, "http://"+listener.Addr().String())
	events.until("retry: ", "")
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("drain with an open stream: %v", err)
	}
}

func TestLiveRoutesAndPageScripts(t *testing.T) {
	p := portal{users: map[string]account{"alice": {Tenant: "tenant-a", Password: "secret"}},
		read: func(context.Context, string, string) ([]byte, error) { return nil, errMissing }}
	off := p.handler()
	for _, path := range []string{"/now", "/events"} {
		if rec := serveLive(off, liveRequest(path, "")); rec.Code != http.StatusNotFound {
			t.Fatalf("%s while off: %d", path, rec.Code)
		}
	}
	if body := serveLive(off, liveRequest("/", "")).Body.String(); strings.Contains(body, "EventSource") ||
		!strings.Contains(body, `fetch("/status"`) {
		t.Fatal("page changed while live is off")
	}
	p.live = newLiveHub((&liveSource{}).fetch, nil, nil)
	body := serveLive(p.handler(), liveRequest("/", "")).Body.String()
	for _, want := range []string{`loginEnded(r)`, `"jammy:signed-out"`, `new EventSource("/events"`, `fetch("/now"`, "visibilitychange", `id="live-list"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("live page lacks %s", want)
		}
	}
	if strings.Contains(body, `fetch("/status"`) {
		t.Fatal("live page still polls /status")
	}
	if body := serveLive(p.handler(), liveRequest("/?minute=202612221058", "")).Body.String(); strings.Contains(body, "EventSource") {
		t.Fatal("historical view must not follow live values")
	}
}

func TestLiveFetcherUsesConditionalGet(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/bucket/missing":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
		case r.Header.Get("If-None-Match") == `"v1"`:
			w.WriteHeader(http.StatusNotModified)
		default:
			w.Header().Set("ETag", `"v1"`)
			_, _ = w.Write([]byte("body"))
		}
	}))
	defer server.Close()
	client := s3.New(s3.Options{BaseEndpoint: aws.String(server.URL), UsePathStyle: true, Region: "ap-northeast-2",
		Credentials: aws.AnonymousCredentials{}})
	fetch := newLiveFetcher(client, "bucket", "key")
	body, tag, err := fetch(t.Context(), "")
	if err != nil || string(body) != "body" || tag != `"v1"` {
		t.Fatalf("first read: %q %q %v", body, tag, err)
	}
	if _, _, err := fetch(t.Context(), tag); !errors.Is(err, errNotModified) {
		t.Fatalf("304: %v", err)
	}
	if _, _, err := newLiveFetcher(client, "bucket", "missing")(t.Context(), ""); !errors.Is(err, errMissing) {
		t.Fatalf("missing: %v", err)
	}
}

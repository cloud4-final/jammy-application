package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	liveMaxBytes     = 16 << 20
	liveWriteTimeout = 10 * time.Second
)

var errNotModified = errors.New("object not modified")

type liveFetch func(context.Context, string) ([]byte, string, error)

func newLiveFetcher(client *s3.Client, bucket, key string) liveFetch {
	return func(ctx context.Context, etag string) ([]byte, string, error) {
		ctx, cancel := context.WithTimeout(ctx, meteringReadTimeout)
		defer cancel()
		in := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
		if etag != "" {
			in.IfNoneMatch = aws.String(etag)
		}
		out, err := client.GetObject(ctx, in)
		var response *smithyhttp.ResponseError
		if errors.As(err, &response) {
			switch response.HTTPStatusCode() {
			case http.StatusNotModified:
				return nil, "", errNotModified
			case http.StatusNotFound:
				return nil, "", errMissing
			}
		}
		if err != nil {
			return nil, "", err
		}
		defer func() { _ = out.Body.Close() }()
		body, err := io.ReadAll(io.LimitReader(out.Body, liveMaxBytes+1))
		if len(body) > liveMaxBytes {
			return nil, "", errors.New("live object too large")
		}
		return body, aws.ToString(out.ETag), err
	}
}

type liveMetering struct {
	layout, version, full, delta string
}

func (m liveMetering) since(layout, version string) string {
	switch {
	case m.version == version:
		return ""
	case m.layout == layout:
		return m.delta
	}
	return m.full
}

type liveTenant struct {
	live, source string
	metering     liveMetering
}

type liveSnapshot struct {
	live, status string
	liveMetering
}

type liveHub struct {
	fetch  liveFetch
	status func(context.Context) ([]byte, error)
	sites  map[string]assetSite

	resend, lifetime time.Duration
	limit            int

	mu         sync.Mutex
	etag       string
	epoch      int64
	asOf       time.Time
	tenants    map[string]liveTenant
	statusJSON string
	changed    chan struct{}
	open       int

	done      chan struct{}
	closeOnce sync.Once
}

func newLiveHub(fetch liveFetch, status func(context.Context) ([]byte, error), sites map[string]assetSite) *liveHub {
	return &liveHub{fetch: fetch, status: status, sites: sites, resend: 5 * time.Second, lifetime: 15 * time.Minute,
		limit: 3000, changed: make(chan struct{}), done: make(chan struct{})}
}

func (h *liveHub) close() { h.closeOnce.Do(func() { close(h.done) }) }

func (h *liveHub) run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	failing := false
	for tick := 0; ; tick++ {
		if h.status != nil && tick%10 == 0 {
			h.refreshStatus(ctx)
		}
		err := h.refresh(ctx)
		if err != nil && !failing && ctx.Err() == nil {
			slog.Warn("portal live read failed", "error", err)
		}
		failing = err != nil
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (h *liveHub) refresh(ctx context.Context) error {
	h.mu.Lock()
	etag, epoch, asOf, previous := h.etag, h.epoch, h.asOf, h.tenants
	h.mu.Unlock()
	body, tag, err := h.fetch(ctx, etag)
	if errors.Is(err, errNotModified) || errors.Is(err, errMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	reader, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return err
	}
	var object struct {
		Epoch     int64                      `json:"epoch"`
		AsOf      time.Time                  `json:"as_of"`
		Tenants   map[string]json.RawMessage `json:"tenants"`
		Minute    string                     `json:"minute"`
		Summaries map[string]json.RawMessage `json:"summaries"`
	}
	if err := json.NewDecoder(io.LimitReader(reader, liveMaxBytes)).Decode(&object); err != nil {
		return err
	}
	if object.Epoch < epoch || (object.Epoch == epoch && !object.AsOf.After(asOf)) {
		return nil
	}
	tenants := make(map[string]liveTenant, len(object.Tenants))
	for tenant, old := range previous {
		tenants[tenant] = liveTenant{metering: old.metering, source: old.source}
	}
	for tenant, assets := range object.Tenants {
		entry := tenants[tenant]
		entry.live = liveData(object.AsOf, assets)
		tenants[tenant] = entry
	}
	for tenant, assets := range object.Summaries {
		entry := tenants[tenant]
		if source := object.Minute + string(assets); source != entry.source {
			metering, err := h.meteringData(tenant, object.Minute, source, assets)
			if err != nil {
				return err
			}
			entry.metering, entry.source = metering, source
			tenants[tenant] = entry
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.etag, h.epoch, h.asOf, h.tenants = tag, object.Epoch, object.AsOf, tenants
	h.broadcast()
	return nil
}

func liveData(asOf time.Time, assets json.RawMessage) string {
	data, _ := json.Marshal(struct {
		AsOf   time.Time       `json:"as_of"`
		Assets json.RawMessage `json:"assets"`
	}{asOf, assets})
	return string(data)
}

func (h *liveHub) meteringData(tenant, minute, source string, assets json.RawMessage) (liveMetering, error) {
	view := statusView{Tenant: tenant, Minute: minute, Sites: h.sites}
	if err := json.Unmarshal(assets, &view.Assets); err != nil {
		return liveMetering{}, err
	}
	var html bytes.Buffer
	if err := page.ExecuteTemplate(&html, "metering", view); err != nil {
		return liveMetering{}, err
	}
	ids := make([]string, 0, len(view.Assets))
	values := make([]float64, 0, 4*len(view.Assets))
	round := func(v float64) float64 { return math.Round(v*100) / 100 }
	for _, a := range view.Assets {
		ids = append(ids, a.ID)
		values = append(values, round(a.Avg), round(a.Min), round(a.Max), float64(a.Count))
	}
	out := liveMetering{layout: shortHash(strings.Join(ids, "\n")), version: shortHash(source)}
	event := struct {
		Minute  string    `json:"minute"`
		TotalKW float64   `json:"total_kw"`
		Layout  string    `json:"layout"`
		Version string    `json:"version"`
		HTML    string    `json:"html,omitempty"`
		Values  []float64 `json:"v,omitempty"`
	}{Minute: minute, TotalKW: round(view.TotalKW()), Layout: out.layout, Version: out.version, HTML: html.String()}
	full, err := json.Marshal(event)
	if err != nil {
		return liveMetering{}, err
	}
	event.HTML, event.Values = "", values
	delta, err := json.Marshal(event)
	out.full, out.delta = string(full), string(delta)
	return out, err
}

func shortHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return fmt.Sprintf("%x", sum[:6])
}

func (h *liveHub) refreshStatus(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, meteringReadTimeout)
	defer cancel()
	data := "null"
	if raw, err := h.status(ctx); err == nil {
		if out, err := sanitizePublicStatus(raw); err == nil {
			out.applyFreshness(time.Now())
			encoded, _ := json.Marshal(out)
			data = string(encoded)
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if data != h.statusJSON {
		h.statusJSON = data
		h.broadcast()
	}
}

func (h *liveHub) broadcast() {
	close(h.changed)
	h.changed = make(chan struct{})
}

func (h *liveHub) snapshot(tenant string) (liveSnapshot, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry := h.tenants[tenant]
	if entry.live == "" && !h.asOf.IsZero() {
		entry.live = liveData(h.asOf, json.RawMessage("[]"))
	}
	return liveSnapshot{entry.live, h.statusJSON, entry.metering}, h.changed
}

func (h *liveHub) join(delta int) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if delta > 0 && h.open >= h.limit {
		return false
	}
	h.open += delta
	return true
}

func (p portal) events(w http.ResponseWriter, r *http.Request, tenant string) {
	hub := p.live
	if !hub.join(1) {
		w.Header().Set("Retry-After", "30")
		http.Error(w, "접속이 많아 잠시 후 다시 시도합니다.", http.StatusServiceUnavailable)
		return
	}
	defer hub.join(-1)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	controller := http.NewResponseController(w)
	write := func(out string) bool {
		_ = controller.SetWriteDeadline(time.Now().Add(liveWriteTimeout))
		if _, err := io.WriteString(w, out); err != nil {
			return false
		}
		return controller.Flush() == nil
	}
	if !write(fmt.Sprintf("retry: %d\n\n", 1000+rand.IntN(9000))) {
		return
	}
	lifetime := time.NewTimer(hub.lifetime - rand.N(hub.lifetime/10+1))
	defer lifetime.Stop()
	resend := time.NewTicker(hub.resend)
	defer resend.Stop()
	var sent liveSnapshot
	due := false
	layout := r.Header.Get("Last-Event-ID")
	if layout == "" {
		layout = r.URL.Query().Get("layout")
	}
	for {
		current, changed := hub.snapshot(tenant)
		out := ""
		if current.live != "" && (due || current.live != sent.live) {
			out += "event: live\ndata: " + current.live + "\n\n"
			resend.Reset(hub.resend)
		} else if due {
			out += "event: ping\ndata: null\n\n"
		}
		if data := current.since(layout, sent.version); data != "" {
			out += "id: " + current.layout + "\nevent: metering\ndata: " + data + "\n\n"
			layout = current.layout
		}
		if current.status != sent.status {
			out += "event: status\ndata: " + current.status + "\n\n"
		}
		sent, due = current, false
		if out != "" && !write(out) {
			return
		}
		select {
		case <-changed:
		case <-resend.C:
			due = true
		case <-lifetime.C:
			return
		case <-hub.done:
			return
		case <-r.Context().Done():
			return
		}
	}
}

func (p portal) nowView(w http.ResponseWriter, r *http.Request, tenant string) {
	current, _ := p.live.snapshot(tenant)
	if current == (liveSnapshot{}) {
		http.Error(w, "현재값이 아직 없습니다.", http.StatusServiceUnavailable)
		return
	}
	metering := current.since(r.URL.Query().Get("layout"), r.URL.Query().Get("have"))
	body, err := json.Marshal(struct {
		Live     json.RawMessage `json:"live,omitempty"`
		Metering json.RawMessage `json:"metering,omitempty"`
		Status   json.RawMessage `json:"status,omitempty"`
	}{json.RawMessage(current.live), json.RawMessage(metering), json.RawMessage(current.status)})
	if err != nil {
		slog.Error("portal live view failed", "error", err)
		http.Error(w, "현재값을 조회할 수 없습니다.", http.StatusInternalServerError)
		return
	}
	sum := sha256.Sum256(body)
	etag := fmt.Sprintf(`"%x"`, sum[:12])
	w.Header().Set("ETag", etag)
	if r.Header.Get("If-None-Match") == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

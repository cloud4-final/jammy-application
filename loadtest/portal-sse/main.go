package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"time"
)

type account struct {
	user, password, tenant string
}

type config struct {
	url, mode                      string
	connections                    int
	ramp, duration, lifetime, poll time.Duration
	accounts                       []account
}

type summary struct {
	Connected   int     `json:"connected"`
	Failed      int     `json:"failed"`
	Drops       int     `json:"unexpected_drops"`
	Events      int     `json:"events"`
	Foreign     int     `json:"foreign_assets"`
	Open        int     `json:"open"`
	IntervalP99 float64 `json:"event_interval_p99_s"`
	LagP99      float64 `json:"as_of_lag_p99_s"`
	RequestP99  float64 `json:"request_p99_s"`
}

type recorder struct {
	mu                       sync.Mutex
	total                    summary
	seen                     map[int]bool
	intervals, lags, latency []float64
}

func (r *recorder) add(change func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	change()
}

func (r *recorder) summary() summary {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.total
	out.IntervalP99, out.LagP99, out.RequestP99 = p99(r.intervals), p99(r.lags), p99(r.latency)
	return out
}

func p99(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Sorted(slices.Values(values))
	return sorted[(len(sorted)*99+99)/100-1]
}

type client struct {
	cfg      config
	id       int
	account  account
	record   *recorder
	asOf     string
	received time.Time
}

func (c *client) live(data []byte) {
	var view struct {
		AsOf   string  `json:"as_of"`
		Assets [][]any `json:"assets"`
	}
	if json.Unmarshal(data, &view) != nil {
		return
	}
	now := time.Now()
	c.record.add(func() {
		c.record.total.Events++
		if !c.received.IsZero() {
			c.record.intervals = append(c.record.intervals, now.Sub(c.received).Seconds())
		}
		if at, err := time.Parse(time.RFC3339, view.AsOf); err == nil && c.asOf != "" && view.AsOf != c.asOf {
			c.record.lags = append(c.record.lags, now.Sub(at).Seconds())
		}
		for _, asset := range view.Assets {
			if id, _ := asset[0].(string); !strings.HasPrefix(id, c.account.tenant+"-") {
				c.record.total.Foreign++
			}
		}
	})
	c.received, c.asOf = now, view.AsOf
}

func (c *client) get(ctx context.Context, path string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.url+path, nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(c.account.user, c.account.password)
	resp, err := http.DefaultClient.Do(req)
	if err == nil && resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		err = fmt.Errorf("status %d", resp.StatusCode)
	}
	return resp, err
}

func (c *client) connected() {
	c.record.add(func() {
		if !c.record.seen[c.id] {
			c.record.seen[c.id] = true
			c.record.total.Connected++
		}
	})
}

func (c *client) stream(ctx context.Context) {
	resp, err := c.get(ctx, "/events")
	if err != nil {
		if ctx.Err() == nil {
			c.record.add(func() { c.record.total.Failed++ })
		}
		return
	}
	defer func() { _ = resp.Body.Close() }()
	opened := time.Now()
	c.connected()
	c.record.add(func() { c.record.total.Open++ })
	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(nil, 4<<20)
	event := ""
	for lines.Scan() {
		if name, ok := strings.CutPrefix(lines.Text(), "event: "); ok {
			event = name
		} else if data, ok := strings.CutPrefix(lines.Text(), "data: "); ok && event == "live" {
			c.live([]byte(data))
		}
	}
	c.record.add(func() {
		c.record.total.Open--
		if ctx.Err() == nil && time.Since(opened) < c.cfg.lifetime {
			c.record.total.Drops++
		}
	})
}

func (c *client) request(ctx context.Context) {
	started := time.Now()
	resp, err := c.get(ctx, "/now")
	var body struct {
		Live json.RawMessage `json:"live"`
	}
	if err == nil {
		err = json.NewDecoder(resp.Body).Decode(&body)
		_ = resp.Body.Close()
	}
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		c.record.add(func() { c.record.total.Failed++ })
		return
	}
	c.connected()
	c.record.add(func() { c.record.latency = append(c.record.latency, time.Since(started).Seconds()) })
	c.live(body.Live)
}

func (c *client) run(ctx context.Context) {
	for ctx.Err() == nil {
		wait := time.Second + rand.N(9*time.Second)
		if c.cfg.mode == "poll" {
			c.request(ctx)
			wait = c.cfg.poll
		} else {
			c.stream(ctx)
			c.received = time.Time{}
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

func run(ctx context.Context, cfg config) summary {
	ctx, cancel := context.WithTimeout(ctx, cfg.ramp+cfg.duration)
	defer cancel()
	record := &recorder{seen: map[int]bool{}}
	var wg sync.WaitGroup
	for i := range cfg.connections {
		c := &client{cfg: cfg, id: i, account: cfg.accounts[i%len(cfg.accounts)], record: record}
		delay := cfg.ramp * time.Duration(i) / time.Duration(cfg.connections)
		wg.Go(func() {
			select {
			case <-ctx.Done():
			case <-time.After(delay):
				c.run(ctx)
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	progress := time.NewTicker(10 * time.Second)
	defer progress.Stop()
	open := 0
	for {
		select {
		case <-progress.C:
			now := record.summary()
			open = now.Open
			log.Printf("%+v", now)
		case <-ctx.Done():
			last := record.summary()
			<-done
			out := record.summary()
			out.Open = max(open, last.Open)
			return out
		}
	}
}

func loadAccounts(path string) ([]account, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var users map[string]struct {
		Tenant   string `json:"tenant_id"`
		Password string `json:"password"`
	}
	if err := json.Unmarshal(data, &users); err != nil || len(users) == 0 {
		return nil, fmt.Errorf("invalid accounts file: %v", err)
	}
	var out []account
	for user, entry := range users {
		out = append(out, account{user, entry.Password, entry.Tenant})
	}
	return out, nil
}

func synthetic(w io.Writer, accounts []account, assets int, now time.Time) error {
	tenants := map[string][][]any{}
	summaries := map[string][]map[string]any{}
	for _, account := range accounts {
		var live [][]any
		var minute []map[string]any
		for i := range assets {
			id := fmt.Sprintf("%s-%03d", account.tenant, i)
			kw := float64(rand.IntN(100000)) / 100
			live = append(live, []any{id, kw})
			minute = append(minute, map[string]any{"asset_id": id, "count": 60, "avg_kw": kw, "min_kw": kw, "max_kw": kw})
		}
		tenants[account.tenant], summaries[account.tenant] = live, minute
	}
	writer := gzip.NewWriter(w)
	if err := json.NewEncoder(writer).Encode(map[string]any{
		"epoch": 1, "as_of": now.UTC(), "tenants": tenants,
		"minute": now.UTC().Truncate(time.Minute).Add(-time.Minute).Format(time.RFC3339), "summaries": summaries,
	}); err != nil {
		return err
	}
	return writer.Close()
}

func main() {
	var cfg config
	var users string
	var gen int
	flag.StringVar(&cfg.url, "url", "", "portal base URL")
	flag.StringVar(&users, "users", "", "portal accounts JSON file")
	flag.StringVar(&cfg.mode, "mode", "sse", "sse or poll")
	flag.IntVar(&cfg.connections, "connections", 1000, "concurrent clients")
	flag.DurationVar(&cfg.ramp, "ramp", time.Minute, "time to open all clients")
	flag.DurationVar(&cfg.duration, "duration", 30*time.Minute, "time to hold after the ramp")
	flag.DurationVar(&cfg.lifetime, "lifetime", 13*time.Minute, "a stream closed earlier counts as a drop")
	flag.DurationVar(&cfg.poll, "poll", 5*time.Second, "polling interval")
	flag.IntVar(&gen, "synthetic", 0, "write one synthetic live object with this many assets per tenant to stdout")
	flag.Parse()
	accounts, err := loadAccounts(users)
	if err != nil {
		log.Fatal(err)
	}
	if gen > 0 {
		if err := synthetic(os.Stdout, accounts, gen, time.Now()); err != nil {
			log.Fatal(err)
		}
		return
	}
	if cfg.url == "" || (cfg.mode != "sse" && cfg.mode != "poll") || cfg.connections < 1 {
		log.Fatal("-url, -mode sse|poll and -connections are required")
	}
	cfg.accounts, cfg.url = accounts, strings.TrimRight(cfg.url, "/")
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = cfg.connections
	http.DefaultClient.Transport = transport
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	_ = json.NewEncoder(os.Stdout).Encode(run(ctx, cfg))
}

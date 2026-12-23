package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
)

type meteringRow struct {
	id            string
	avg, min, max float64
	count         int
}

type meteringEvent struct {
	Minute  string    `json:"minute"`
	Total   float64   `json:"total_kw"`
	Layout  string    `json:"layout"`
	Version string    `json:"version"`
	HTML    string    `json:"html"`
	V       []float64 `json:"v"`
}

func minuteObject(t *testing.T, minute int, rows []meteringRow) []byte {
	t.Helper()
	var summaries []string
	for _, row := range rows {
		summaries = append(summaries, fmt.Sprintf(`{"asset_id":%q,"count":%d,"avg_kw":%v,"min_kw":%v,"max_kw":%v}`,
			row.id, row.count, row.avg, row.min, row.max))
	}
	body := fmt.Sprintf(`{"epoch":1,"as_of":"2026-12-22T11:%02d:10Z","tenants":{},"minute":"2026-12-22T11:%02d:00+00:00",`+
		`"summaries":{"tenant-a":[%s]}}`, minute, minute-1, strings.Join(summaries, ","))
	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	_, _ = writer.Write([]byte(body))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func fiftyRows(offset float64) []meteringRow {
	var rows []meteringRow
	for i := range 50 {
		avg := 912.3456789 - float64(i) - offset
		if i%10 == 0 {
			avg = -avg
		}
		rows = append(rows, meteringRow{fmt.Sprintf("solar-kr-%03d", i), avg, avg - 11.111111, avg + 11.111111, 60})
	}
	return rows
}

func decodeEvent(t *testing.T, line string) meteringEvent {
	t.Helper()
	var event meteringEvent
	if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event); err != nil {
		t.Fatal(err)
	}
	return event
}

func resume(t *testing.T, url, lastID string) stream {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, url+"/events", nil)
	req.SetBasicAuth("alice", "secret")
	req.Header.Set("Last-Event-ID", lastID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(nil, 1<<20)
	return stream{t: t, lines: lines, body: resp.Body}
}

func TestMeteringSendsFullOnceThenSmallDeltas(t *testing.T) {
	source := &liveSource{body: minuteObject(t, 1, fiftyRows(0)), tag: "1"}
	p, hub := livePortal(t, source)
	refresh(t, hub)
	server := liveServer(t, p)
	events := resume(t, server.URL, "")
	id := strings.TrimPrefix(events.until("id: ", ""), "id: ")
	first := decodeEvent(t, events.until("metering data: ", ""))
	if first.HTML == "" || first.Layout != id || first.V != nil {
		t.Fatalf("first event must be complete: id %q layout %q v %v", id, first.Layout, first.V)
	}

	source.body, source.tag = minuteObject(t, 2, fiftyRows(1)), "2"
	refresh(t, hub)
	line := events.until("metering data: ", "")
	delta := decodeEvent(t, line)
	if delta.HTML != "" || delta.Layout != id || len(delta.V) != 200 || delta.V[0] != -911.35 || delta.V[3] != 60 {
		t.Fatalf("delta %s", line)
	}
	if size := len(line) - len("data: "); size > 1500 {
		t.Fatalf("delta is %d bytes", size)
	}

	again := decodeEvent(t, resume(t, server.URL, id).until("metering data: ", ""))
	if again.HTML != "" || len(again.V) != 200 {
		t.Fatal("a reconnect with the same layout got the complete view again")
	}

	source.body, source.tag = minuteObject(t, 3, fiftyRows(1)[:49]), "3"
	refresh(t, hub)
	if changed := decodeEvent(t, events.until("metering data: ", "")); changed.HTML == "" || changed.Layout == id {
		t.Fatal("a changed asset list needs the complete view")
	}
}

func TestNowSendsOnlyWhatThePageLacks(t *testing.T) {
	source := &liveSource{body: minuteObject(t, 1, fiftyRows(0)), tag: "1"}
	p, hub := livePortal(t, source)
	refresh(t, hub)
	h := p.handler()
	metering := func(query string) *meteringEvent {
		var view struct {
			Metering *meteringEvent `json:"metering"`
		}
		if err := json.Unmarshal(serveLive(h, liveRequest("/now"+query, "")).Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		return view.Metering
	}
	first := metering("")
	if first == nil || first.HTML == "" {
		t.Fatal("first poll must be complete")
	}
	held := "?layout=" + first.Layout + "&have=" + first.Version
	if got := metering(held); got != nil {
		t.Fatalf("unchanged minute sent again: %+v", got)
	}
	source.body, source.tag = minuteObject(t, 2, fiftyRows(1)), "2"
	refresh(t, hub)
	if got := metering(held); got == nil || got.HTML != "" || len(got.V) != 200 {
		t.Fatalf("new minute: %+v", got)
	}
}

func chrome(t *testing.T) string {
	t.Helper()
	for _, name := range []string{"google-chrome", "chromium", "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"} {
		if path, err := exec.LookPath(name); err == nil {
			return path
		}
	}
	if os.Getenv("CI") != "" {
		t.Fatal("no browser in CI")
	}
	t.Skip("no browser")
	return ""
}

func TestDeltaUpdatesTheScreenLikeACompleteView(t *testing.T) {
	sites := map[string]assetSite{"solar-a": {Name: "해남", Lat: 34.5, Lon: 126.6}, "solar-b": {Name: "강릉", Lat: 37.7, Lon: 128.9}}
	before := []meteringRow{{"solar-a", 100, 90, 110, 60}, {"solar-b", -50, -60, -40, 60}, {"solar-c", 10, 9, 11, 30}}
	after := []meteringRow{{"solar-a", -20.129, -30, -10, 59}, {"solar-b", 400, 390.5, 410, 61}, {"solar-c", 0, 0, 0, 1}}
	source := &liveSource{body: minuteObject(t, 1, before), tag: "1"}
	_, hub := livePortal(t, source)
	hub.sites = sites
	metering := func(minute int, rows []meteringRow) (string, string) {
		source.body, source.tag = minuteObject(t, minute, rows), fmt.Sprint(minute)
		refresh(t, hub)
		current, _ := hub.snapshot("tenant-a")
		return current.full, current.delta
	}
	old, _ := metering(1, before)
	want, delta := metering(59, after)

	var script bytes.Buffer
	if err := page.ExecuteTemplate(&script, "apply", nil); err != nil {
		t.Fatal(err)
	}
	dom := func(view, apply string) string {
		document := `<!doctype html><meta charset="utf-8"><div id="metering-data">` + decodeEvent(t, view).HTML + `</div>` + script.String()
		if apply != "" {
			document += `<script>applyMetering(document.getElementById("metering-data"), ` + apply + `);</script>`
		}
		path := filepath.Join(t.TempDir(), "page.html")
		if err := os.WriteFile(path, []byte(document), 0600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.CommandContext(t.Context(), chrome(t), "--headless=new", "--disable-gpu", "--no-sandbox",
			"--user-data-dir="+t.TempDir(), "--dump-dom", "file://"+path).Output()
		if err != nil {
			t.Fatal(err)
		}
		found := regexp.MustCompile(`(?s)<div id="metering-data">(.*)</div><script>`).FindSubmatch(out)
		if found == nil {
			t.Fatalf("no metering block in %s", out)
		}
		return string(found[1])
	}
	got, expected := dom(old, delta), dom(want, "")
	if got != expected {
		t.Fatalf("screen after delta differs\n got: %s\nwant: %s", got, expected)
	}
	if !strings.Contains(expected, "충전 방향") || !strings.Contains(expected, "11:59") && !strings.Contains(expected, "20:59") {
		t.Fatalf("fixture does not exercise the map and time: %s", expected)
	}
}

func TestLiveStaleStateCoversRowsAndStaysStable(t *testing.T) {
	var script bytes.Buffer
	for _, name := range []string{"login", "live"} {
		if err := page.ExecuteTemplate(&script, name, nil); err != nil {
			t.Fatal(err)
		}
	}
	document := `<!doctype html><meta charset="utf-8"><div id="metering-data"></div><p id="metering-message"></p>` +
		`<p id="live-note"></p><b id="live-total"></b><table><tbody id="live-list"></tbody></table><pre id="out"></pre><script>
let now = Date.parse("2026-12-22T11:00:00Z"), tick, source;
Date.now = () => now;
window.setInterval = fn => { tick = fn; };
window.setTimeout = () => 0;
window.EventSource = class { static CLOSED = 2; constructor() { source = this; this.on = {}; } addEventListener(n, f) { this.on[n] = f; } close() {} };
window.fetch = () => Promise.reject(new Error("relay down"));
const send = () => source.on.live({data: JSON.stringify({as_of: "2026-12-22T11:00:00Z", assets: [["solar-a", 1, 0], ["solar-b", 2, 1]]})});
const log = step => document.getElementById("out").textContent += step + "=" +
  [document.getElementById("live-note").textContent, ...[...document.getElementById("live-list").rows].map(r => r.cells[2].textContent)].join("|") + "\n";
</script>` + script.String() + `<script>
send(); log("fresh");
now += 20000; tick(); log("silent");
send(); log("resent");
source.readyState = 2; source.onerror();
</script><script>log("failed"); tick(); log("ticked");</script><script>
now = Date.parse("2026-12-22T11:00:00Z"); send(); log("recovered");
</script>`
	path := filepath.Join(t.TempDir(), "page.html")
	if err := os.WriteFile(path, []byte(document), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(t.Context(), chrome(t), "--headless=new", "--disable-gpu", "--no-sandbox",
		"--user-data-dir="+t.TempDir(), "--dump-dom", "file://"+path).Output()
	if err != nil {
		t.Fatal(err)
	}
	found := regexp.MustCompile(`(?s)<pre id="out">(.*?)</pre>`).FindSubmatch(out)
	if found == nil {
		t.Fatalf("no log in %s", out)
	}
	const basis = "20:00:00 KST 기준"
	want := "fresh=" + basis + "|정상|갱신 지연\n" +
		"silent=" + basis + " · 갱신 지연|갱신 지연|갱신 지연\n" +
		"resent=" + basis + " · 갱신 지연|갱신 지연|갱신 지연\n" +
		"failed=" + basis + " · 갱신 지연|갱신 지연|갱신 지연\n" +
		"ticked=" + basis + " · 갱신 지연|갱신 지연|갱신 지연\n" +
		"recovered=" + basis + "|정상|갱신 지연\n"
	if string(found[1]) != want {
		t.Fatalf("live state\n got: %s\nwant: %s", found[1], want)
	}
}

// The page keeps the last metering on a storage error, but removes it and stops
// refreshing when the login is no longer valid.
func TestPageTellsLoginExpiryFromDelay(t *testing.T) {
	browser := chrome(t)
	for _, tc := range []struct {
		name       string
		live       bool
		code       int
		want, lack string
	}{
		{"polling, login expired", false, http.StatusUnauthorized, "로그인이 만료되어", "solar-a"},
		{"polling, storage error", false, http.StatusBadGateway, "solar-a", "로그인이 만료되어"},
		{"live, login expired", true, http.StatusUnauthorized, "로그인이 만료되어", "solar-a"},
		{"live, storage error", true, http.StatusBadGateway, "solar-a", "로그인이 만료되어"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p, hub := livePortal(t, &liveSource{body: minuteObject(t, 1, []meteringRow{{"solar-a", 100, 90, 110, 60}}), tag: "1"})
			refresh(t, hub)
			p.read = func(context.Context, string, string) ([]byte, error) {
				return []byte(`{"tenant_id":"tenant-a","minute":"2026-12-22T11:00:00Z","assets":[{"asset_id":"solar-a","count":60,"avg_kw":100}]}`), nil
			}
			if !tc.live {
				p.live = nil
			}
			handler := p.handler()
			var failures atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/" {
					failures.Add(1)
					http.Error(w, "unavailable", tc.code)
					return
				}
				r.SetBasicAuth("alice", "secret")
				handler.ServeHTTP(w, r)
			}))
			defer server.Close()
			out, err := exec.CommandContext(t.Context(), browser, "--headless=new", "--disable-gpu", "--no-sandbox",
				"--user-data-dir="+t.TempDir(), "--virtual-time-budget=200000", "--dump-dom", server.URL).Output()
			if err != nil {
				t.Fatal(err)
			}
			found := regexp.MustCompile(`(?s)<p id="metering-message".*?<section class="panel" id="trend-panel"`).Find(out)
			if found == nil {
				t.Fatalf("no metering block in %s", out)
			}
			if !strings.Contains(string(found), tc.want) || strings.Contains(string(found), tc.lack) {
				t.Fatalf("metering block: %s", found)
			}
			if n := failures.Load(); tc.code == http.StatusUnauthorized && n > 4 {
				t.Fatalf("%d requests after the login expired", n)
			} else if tc.code != http.StatusUnauthorized && n < 5 {
				t.Fatalf("stopped after %d failed requests", n)
			}
		})
	}
}

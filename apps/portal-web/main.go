package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
)

const service = "portal-web"

const (
	meteringReadTimeout  = 2 * time.Second
	publicSnapshotMaxAge = 3 * time.Minute
)

var portalKST = time.FixedZone("KST", 9*60*60)

var errMissing = errors.New("object missing")

type account struct {
	Tenant   string `json:"tenant_id"`
	Password string `json:"password"`
}

type statusView struct {
	Tenant string `json:"tenant_id"`
	Minute string `json:"minute"`
	Assets []struct {
		ID    string  `json:"asset_id"`
		Count int64   `json:"count"`
		Avg   float64 `json:"avg_kw"`
		Min   float64 `json:"min_kw"`
		Max   float64 `json:"max_kw"`
	} `json:"assets"`
	Reports             bool `json:"-"`
	StatusCard          bool `json:"-"`
	RefreshMetering     bool `json:"-"`
	MeteringUnavailable bool `json:"-"`
}

// MinuteKST preserves the machine-readable offset for the status probe.
func (v statusView) MinuteKST() string {
	if minute, err := time.Parse(time.RFC3339, v.Minute); err == nil {
		return minute.In(portalKST).Format(time.RFC3339Nano)
	}
	return v.Minute
}

// MaxKW is the largest absolute average among assets, used to scale bars.
func (v statusView) MaxKW() float64 {
	largest := 0.0
	for _, a := range v.Assets {
		largest = max(largest, math.Abs(a.Avg))
	}
	return largest
}

// percent returns a CSS width between 0 and 100 for value relative to largest.
func percent(value, largest float64) string {
	if largest <= 0 {
		return "0"
	}
	return fmt.Sprintf("%.0f", min(100, math.Abs(value)/largest*100))
}

type portal struct {
	users        map[string]account
	read         func(context.Context, string, string) ([]byte, error)
	statusBucket string
	reportBucket string
	statusPrefix string
	reportPrefix string
	// publicStatus reads the allow-listed public status (GET /public/status).
	// nil leaves the status card and route off.
	publicStatus func(context.Context) ([]byte, error)
}

var page = template.Must(template.New("portal").Funcs(template.FuncMap{"percent": percent}).Parse(`{{define "metering"}}{{if .Minute}}<p class="muted">집계 시각 <time datetime="{{.Minute}}">{{.MinuteKST}}</time></p>{{end}}
{{if .Assets}}<div style="overflow-x:auto"><table><thead><tr><th>발전소</th><th class="bar">평균 출력</th><th>평균 kW</th><th>최소 kW</th><th>최대 kW</th><th>계량 건수</th></tr></thead>
<tbody>{{$max := .MaxKW}}{{range .Assets}}<tr><td>{{.ID}}</td><td class="bar"><div class="meter"><i style="width:{{percent .Avg $max}}%"></i></div></td><td>{{printf "%.2f" .Avg}}</td><td>{{printf "%.2f" .Min}}</td><td>{{printf "%.2f" .Max}}</td><td>{{.Count}}</td></tr>{{end}}</tbody></table></div>
{{else}}<p>표시할 계량이 없습니다.</p>{{end}}{{end}}<!doctype html>
<html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>JAMMY 사업자 포털</title>
<style>:root{color-scheme:light}*{box-sizing:border-box}
body{margin:0;font:16px/1.55 "IBM Plex Sans KR",system-ui,sans-serif;color:#141b29;background:#f4f6f9;word-break:keep-all}
.top{background:#fff;border-bottom:1px solid #e1e5eb}.top div{max-width:72rem;margin:0 auto;padding:.8rem 1rem;display:flex;align-items:center;gap:.6rem;flex-wrap:wrap}
.top .brand{font-size:1.05rem;margin:0}.top p{margin:0 0 0 auto;color:#4b5565;font-size:.9rem}
main{max-width:72rem;margin:0 auto;padding:1.5rem 1rem 3rem}
h2.page{font-size:1.75rem;margin:0 0 .25rem}h2{font-size:1.15rem;margin:0 0 .75rem}
section.panel{margin-top:1rem;background:#fff;border:1px solid #e1e5eb;border-radius:14px;padding:1.1rem 1.25rem}
table{width:100%;border-collapse:collapse}th,td{padding:.6rem;text-align:left;border-bottom:1px solid #e1e5eb;font-variant-numeric:tabular-nums}
th{font-size:.85rem;color:#4b5565;font-weight:600}td.bar{width:30%}
.meter{height:10px;border-radius:5px;background:#eceff5;overflow:hidden}.meter i{display:block;height:100%;background:#1f5fd1;border-radius:5px}
a{color:#1f5fd1}.muted{color:#4b5565;font-size:.9rem}
.btn{display:inline-flex;align-items:center;min-height:44px;padding:0 1rem;border-radius:10px;background:#1f5fd1;color:#fff;text-decoration:none;font-weight:600}
.card{margin-top:1rem;background:#fff;border:1px solid #e1e5eb;border-left:6px solid #5b6b8c;border-radius:14px;padding:1.1rem 1.25rem}
.hero{display:flex;align-items:center;gap:.9rem;flex-wrap:wrap}.hero-text{flex:1 1 16rem}.hero h2{margin:0;font-size:1.3rem}.hero p{margin:.25rem 0 0;color:#4b5565}
.badge{width:3rem;height:3rem;border-radius:50%;display:grid;place-items:center;background:#eceff5;color:#5b6b8c;flex:none}
#status-refresh{min-height:44px;padding:0 1rem;border:1px solid #e1e5eb;border-radius:10px;background:#fff;font:inherit;font-weight:600;cursor:pointer}
#status-refresh:focus-visible,.btn:focus-visible{outline:2px solid #1f5fd1;outline-offset:2px}
.cells{display:grid;grid-template-columns:repeat(3,1fr);gap:.75rem;margin:1rem 0 0}.cells div{border:1px solid #e1e5eb;border-radius:10px;padding:.75rem}
.cells dt{font-size:.85rem;color:#4b5565}.cells dd{margin:.3rem 0 0;font-weight:700}.cells dd.note{font-weight:400;font-size:.85rem;color:#4b5565}
.card[data-state=ok]{border-left-color:#18794e}.card[data-state=ok] .badge{background:#e2f4ea;color:#18794e}
.card[data-state=delayed]{border-left-color:#9a5b00}.card[data-state=delayed] .badge{background:#fff1d9;color:#9a5b00}
.card[data-state=checking]{border-left-style:dashed}.card[data-state=checking] .badge{background:#eceff5;color:#5b6b8c}
.card[data-state=unavailable]{border-left-color:#c4231a}.card[data-state=unavailable] .badge{background:#fde7e5;color:#c4231a}
@media (max-width:40rem){.cells{grid-template-columns:1fr}#status-refresh{width:100%}td.bar{display:none}th.bar{display:none}}</style>
<header class="top"><div><svg width="26" height="26" viewBox="0 0 26 26" aria-hidden="true"><rect x="1" y="1" width="24" height="24" rx="7" fill="#1f5fd1"/><path d="M7 15l4-7 3 5 2-3 3 5" fill="none" stroke="#fff" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/></svg><h1 class="brand">JAMMY 사업자 포털</h1><p>{{.Tenant}}</p></div></header>
<main><h2 class="page">{{.Tenant}} 발전소</h2><p class="muted">로그인한 사업자의 발전소만 보입니다.</p>{{if .StatusCard}}<section id="service-status" class="card" data-state="checking" aria-labelledby="status-title">
<div class="hero"><span class="badge" aria-hidden="true"><svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><path id="status-icon" d="M12 7v5l3 2"/></svg></span>
<div class="hero-text"><h2 id="status-title" role="status" aria-live="polite">상태를 확인하는 중입니다</h2><p id="status-sub">서비스 상태를 불러오고 있습니다.</p></div>
<button type="button" id="status-refresh">지금 확인</button></div>
<dl class="cells"><div><dt>서비스 이용</dt><dd id="status-service">확인 중</dd></div>
<div><dt>계량 기준 시각</dt><dd id="status-as-of">-</dd><dd class="note" id="status-window" hidden></dd></div>
<div><dt>마지막 확인 시각</dt><dd id="status-checked">-</dd><dd class="note" id="status-next"></dd></div></dl>
<noscript><p>상태 카드는 자바스크립트가 켜져 있어야 표시됩니다. <a href="/public/status">상태 원본 보기</a></p></noscript>
</section>{{end}}
<section class="panel"><h2>발전소 상태</h2><p id="metering-message" class="muted" role="status">{{if .MeteringUnavailable}}계량 정보를 조회할 수 없습니다. 잠시 후 다시 시도합니다.{{end}}</p>
<div id="metering-data">{{if not .MeteringUnavailable}}{{template "metering" .}}{{end}}</div>
{{if .RefreshMetering}}<noscript><p><a href="/status">최근 발전소 상태 열기</a></p></noscript>{{end}}</section>
<section class="panel"><h2>B1 확정 정산 리포트</h2>{{if .Reports}}<p class="muted">B1이 봉인된 계량과 같은 기간 제어 이력을 맞춰 확정한 리포트입니다.</p><a class="btn" href="/reports/latest">최근 확정 리포트 열기</a>{{else}}<p>B1 확정 리포트 연동 대기 중입니다.</p>{{end}}</section></main>
{{if .RefreshMetering}}<script>
(() => {
  const data = document.getElementById("metering-data");
  const message = document.getElementById("metering-message");
  async function refreshMetering() {
    try {
      const response = await fetch("/status", {cache: "no-store", signal: AbortSignal.timeout(4000)});
      if (response.status === 404 && !data.querySelector("time[datetime]") && data.textContent.trim()) return;
      if (!response.ok) throw new Error("status " + response.status);
      data.innerHTML = await response.text();
      message.textContent = "";
    } catch {
      message.textContent = data.querySelector("time[datetime]")
        ? "계량 갱신이 지연되고 있습니다. 마지막으로 확인한 계량을 표시합니다."
        : "계량 정보를 조회할 수 없습니다. 잠시 후 다시 시도합니다.";
    } finally {
      setTimeout(refreshMetering, 60000);
    }
  }
  setTimeout(refreshMetering, message.textContent ? 0 : 60000);
})();
</script>{{end}}
{{if .StatusCard}}<script>
(() => {
  const card = document.getElementById("service-status");
  const el = id => document.getElementById(id);
  const icons = {ok: "M5 12.5l4.5 4.5L19 7.5", delayed: "M12 7v5l3 2M12 3a9 9 0 1 0 0 18a9 9 0 0 0 0-18", checking: "M12 7v5l3 2", unavailable: "M12 8v5M12 16.5v.5M10.3 3.9L2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0"};
  const fmt = new Intl.DateTimeFormat("ko-KR", {timeZone: "Asia/Seoul", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"});
  const when = v => { if (!v) return "-"; const d = new Date(v); return isNaN(d) ? "-" : fmt.format(d) + " KST"; };
  const services = {available: "이용 가능", degraded: "일부 지연", unavailable: "이용 불가", checking: "확인 중"};
  let timer, next = 0;
  function classify(s) {
    const service = s.service && s.service.state, data = s.data && s.data.state;
    if (service === "unavailable") return ["unavailable", "서비스를 이용할 수 없습니다", "로그인이나 리포트 열람이 되지 않을 수 있습니다. 복구되면 자동으로 바뀝니다."];
    if (service === "checking" || data === "checking" || !service || !data) return ["checking", "상태를 확인하는 중입니다", "최근 점검 결과가 아직 없습니다. 잠시 뒤 다시 확인합니다."];
    if (service === "degraded" || data === "stale" || data === "partial") return ["delayed", "계량 반영이 지연되고 있습니다", data === "partial" ? "일부 구간의 계량 반영을 확인하고 있습니다. 확정 리포트는 그대로 열람할 수 있습니다." : "아래 기준 시각까지의 계량만 반영되어 있습니다."];
    return ["ok", "정상 운영 중입니다", "서비스를 이용할 수 있고 계량이 최신입니다."];
  }
  function render(state, title, sub, s) {
    card.dataset.state = state;
    el("status-icon").setAttribute("d", icons[state]);
    el("status-title").textContent = title;
    el("status-sub").textContent = sub;
    el("status-service").textContent = s ? (services[s.service.state] || "확인 중") : "조회 불가";
    el("status-as-of").textContent = s ? when(s.data.as_of) : "-";
    el("status-checked").textContent = s ? when(s.last_checked_at) : "-";
    const w = s && s.data.affected_window;
    el("status-window").hidden = !w;
    el("status-window").textContent = w ? "확인 구간 " + when(w.start) + " ~ " + when(w.end) : "";
  }
  async function refresh() {
    clearTimeout(timer);
    el("status-refresh").disabled = true;
    try {
      const r = await fetch(new URL("/public/status", location.origin), {cache: "no-store", signal: AbortSignal.timeout(5000)});
      if (!r.ok) throw new Error("status " + r.status);
      const s = await r.json();
      const [state, title, sub] = classify(s);
      render(state, title, sub, s);
    } catch {
      render("unavailable", "상태를 조회할 수 없습니다", "상태 정보를 받지 못했습니다. 서비스 이용 여부는 알 수 없습니다. 1분 뒤 다시 시도합니다.", null);
    } finally {
      el("status-refresh").disabled = false;
      next = Date.now() + 60000;
      timer = setTimeout(refresh, 60000);
    }
  }
  setInterval(() => { const s = Math.max(0, Math.round((next - Date.now()) / 1000)); el("status-next").textContent = next ? "다음 자동 확인까지 " + s + "초" : ""; }, 1000);
  el("status-refresh").addEventListener("click", refresh);
  refresh();
})();
</script>{{end}}
</html>`))

func (p portal) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /{$}", p.auth(p.home))
	mux.HandleFunc("GET /status", p.auth(p.status))
	mux.HandleFunc("GET /reports/latest", p.auth(p.report))
	if p.publicStatus != nil {
		mux.HandleFunc("GET /public/status", p.publicStatusHandler)
	}
	return mux
}

func (p portal) auth(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		user, password, sent := r.BasicAuth()
		acct, exists := p.users[user]
		expected := sha256.Sum256([]byte(acct.Password))
		actual := sha256.Sum256([]byte(password))
		valid := subtle.ConstantTimeCompare(expected[:], actual[:])
		if !sent || !exists || valid != 1 {
			if sent {
				// Unknown user names and passwords are never logged.
				attrs := []any{"remote_addr", r.RemoteAddr, "user_known", exists}
				if exists {
					attrs = append(attrs, "user", user)
				}
				slog.Warn("portal login failed", attrs...)
			}
			w.Header().Set("WWW-Authenticate", `Basic realm="jammy-portal", charset="UTF-8"`)
			http.Error(w, "로그인이 필요합니다.", http.StatusUnauthorized)
			return
		}
		next(w, r, acct.Tenant)
	}
}

func (p portal) home(w http.ResponseWriter, r *http.Request, tenant string) {
	minute := r.URL.Query().Get("minute")
	key := p.statusPrefix + tenant + "/latest.json"
	if minute != "" {
		if _, err := time.Parse("200601021504", minute); err != nil {
			http.Error(w, "집계 시각 형식이 올바르지 않습니다.", http.StatusBadRequest)
			return
		}
		key = p.statusPrefix + tenant + "/1m/" + minute + ".json"
	}
	view, err := p.readMetering(r.Context(), tenant, key)
	if errors.Is(err, errMissing) {
		err = nil
	}
	if err != nil && minute != "" {
		http.Error(w, "계량 정보를 조회할 수 없습니다.", http.StatusBadGateway)
		return
	}
	view.Reports = p.reportPrefix != ""
	view.StatusCard = p.publicStatus != nil
	view.RefreshMetering = minute == ""
	view.MeteringUnavailable = err != nil
	p.render(w, "portal", view)
}

func (p portal) status(w http.ResponseWriter, r *http.Request, tenant string) {
	view, err := p.readMetering(r.Context(), tenant, p.statusPrefix+tenant+"/latest.json")
	if errors.Is(err, errMissing) {
		http.Error(w, "표시할 계량이 없습니다.", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "계량 정보를 조회할 수 없습니다.", http.StatusBadGateway)
		return
	}
	p.render(w, "metering", view)
}

func (p portal) readMetering(ctx context.Context, tenant, key string) (statusView, error) {
	ctx, cancel := context.WithTimeout(ctx, meteringReadTimeout)
	defer cancel()
	var view statusView
	data, err := p.read(ctx, p.statusBucket, key)
	if errors.Is(err, errMissing) {
		return statusView{Tenant: tenant}, err
	}
	if err == nil {
		err = json.Unmarshal(data, &view)
		if err == nil && view.Tenant != tenant {
			err = errors.New("metering tenant does not match authenticated tenant")
		}
	}
	if err != nil {
		warnReadFailed(tenant, key, err)
		return statusView{Tenant: tenant}, err
	}
	return view, nil
}

func (p portal) render(w http.ResponseWriter, name string, view statusView) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := page.ExecuteTemplate(w, name, view); err != nil {
		slog.Error("portal template failed", "error", err)
	}
}

// Public status values follow GET /public/status of tools/dr-incident-eval.
var (
	publicServiceStates = map[string]bool{"available": true, "degraded": true, "unavailable": true, "checking": true}
	publicDataStates    = map[string]bool{"fresh": true, "stale": true, "partial": true, "checking": true}
)

type publicWindow struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

type publicStatus struct {
	Service struct {
		State string `json:"state"`
	} `json:"service"`
	Data struct {
		State          string        `json:"state"`
		AsOf           *time.Time    `json:"as_of"`
		AffectedWindow *publicWindow `json:"affected_window,omitempty"`
	} `json:"data"`
	LastCheckedAt *time.Time `json:"last_checked_at"`
}

// sanitizePublicStatus re-applies the allow list so only the four public fields
// leave the portal, whatever else the upstream sends.
func sanitizePublicStatus(raw []byte) (publicStatus, error) {
	var in publicStatus
	if err := json.Unmarshal(raw, &in); err != nil {
		return publicStatus{}, err
	}
	if !publicServiceStates[in.Service.State] || !publicDataStates[in.Data.State] {
		return publicStatus{}, errors.New("unknown public status state")
	}
	if in.Data.State != "checking" && (in.Data.AsOf == nil || in.LastCheckedAt == nil) {
		return publicStatus{}, errors.New("public status without timestamps")
	}
	var out publicStatus
	out.Service.State = in.Service.State
	out.Data.State = in.Data.State
	out.Data.AsOf = in.Data.AsOf
	out.LastCheckedAt = in.LastCheckedAt
	if w := in.Data.AffectedWindow; in.Data.State == "partial" && w != nil && w.Start.Before(w.End) {
		out.Data.AffectedWindow = &publicWindow{Start: w.Start, End: w.End}
	}
	return out, nil
}

func (s *publicStatus) applyFreshness(now time.Time) {
	if s.LastCheckedAt == nil || s.LastCheckedAt.After(now) || now.Sub(*s.LastCheckedAt) > publicSnapshotMaxAge {
		s.Service.State = "checking"
		s.Data.State = "checking"
		s.Data.AsOf = nil
		s.Data.AffectedWindow = nil
		if s.LastCheckedAt != nil && s.LastCheckedAt.After(now) {
			s.LastCheckedAt = nil
		}
		return
	}
	if s.Data.State == "fresh" && s.Data.AsOf != nil {
		if s.Data.AsOf.After(now) {
			s.Data.State = "checking"
			s.Data.AsOf = nil
		} else if now.Sub(*s.Data.AsOf) > publicSnapshotMaxAge {
			s.Data.State = "stale"
		}
	}
}

func (p portal) publicStatusHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Type", "application/json")
	raw, err := p.publicStatus(r.Context())
	var out publicStatus
	if err == nil {
		out, err = sanitizePublicStatus(raw)
	}
	if err != nil {
		slog.Warn("public status unavailable", "error", err)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"public status unavailable"}`))
		return
	}
	out.applyFreshness(time.Now())
	_ = json.NewEncoder(w).Encode(out)
}

// newPublicStatusReader fetches the upstream status with a short timeout and size cap.
func newPublicStatusReader(url string) func(context.Context) ([]byte, error) {
	client := &http.Client{Timeout: 3 * time.Second}
	return func(ctx context.Context) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("public status upstream returned %d", resp.StatusCode)
		}
		const maxBytes = 8 << 10
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
		if len(data) > maxBytes {
			return nil, errors.New("public status too large")
		}
		return data, err
	}
}

func (p portal) report(w http.ResponseWriter, r *http.Request, tenant string) {
	if p.reportPrefix == "" {
		http.Error(w, "B1 확정 리포트 연동 대기 중입니다.", http.StatusNotFound)
		return
	}
	data, err := p.read(r.Context(), p.reportBucket, p.reportPrefix+tenant+"/latest.json")
	if errors.Is(err, errMissing) {
		http.Error(w, "게시된 확정 리포트가 없습니다.", http.StatusNotFound)
		return
	}
	var doc struct {
		Tenant string          `json:"tenant_id"`
		Report json.RawMessage `json:"report"`
	}
	key := p.reportPrefix + tenant + "/latest.json"
	if err != nil || json.Unmarshal(data, &doc) != nil || doc.Tenant != tenant || len(doc.Report) == 0 || string(doc.Report) == "null" {
		warnReadFailed(tenant, key, err)
		http.Error(w, "확정 리포트를 조회할 수 없습니다.", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(doc.Report)
}

// warnReadFailed logs why a 502 was returned. Object bodies are never logged.
func warnReadFailed(tenant, key string, err error) {
	if err == nil {
		err = errors.New("object is not valid JSON or belongs to another tenant")
	}
	slog.Warn("portal read failed", "tenant", tenant, "key", key, "error", err)
}

type settings struct {
	common             config.Common
	addr, statusPrefix string
	shutdownTimeout    time.Duration
}

func load() (settings, error) {
	var cfg settings
	var err error
	if cfg.common, err = config.LoadCommonNoSite(); err != nil {
		return cfg, err
	}
	prefix, err := s3x.Prefix()
	if err != nil {
		return cfg, err
	}
	portalPrefix, err := config.Lookup("PORTAL_PREFIX", "portal")
	if err != nil {
		return cfg, err
	}
	cfg.statusPrefix = prefix + s3x.NormalizePrefix(portalPrefix)
	cfg.addr, err = config.Lookup("PORTAL_LISTEN_ADDR", ":8080")
	if err != nil {
		return cfg, err
	}
	if cfg.addr == "" {
		return cfg, errors.New("PORTAL_LISTEN_ADDR must not be empty")
	}
	timeout, err := config.Lookup("SHUTDOWN_TIMEOUT_SECONDS", "25")
	if err != nil {
		return cfg, err
	}
	cfg.shutdownTimeout, err = config.ParseDuration("SHUTDOWN_TIMEOUT_SECONDS", timeout)
	if err != nil || cfg.shutdownTimeout <= 0 {
		return cfg, errors.New("invalid SHUTDOWN_TIMEOUT_SECONDS")
	}
	return cfg, nil
}

func (cfg settings) logStartup(reports bool, accounts int) {
	slog.Info("portal-web starting", "addr", cfg.addr, "admin_port", cfg.common.AdminPort,
		"status_prefix", cfg.statusPrefix, "reports", reports, "accounts", accounts)
}

func (cfg settings) run(ctx context.Context) error {
	meter, shutdownTelemetry, err := obs.Setup(service, cfg.common)
	if err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = shutdownTelemetry(stop)
	}()
	if err := logx.Setup(service, cfg.common); err != nil {
		return err
	}
	data, err := os.ReadFile(os.Getenv("PORTAL_USERS_FILE"))
	if err != nil {
		return fmt.Errorf("read portal accounts: %w", err)
	}
	var users map[string]account
	if err := json.Unmarshal(data, &users); err != nil || len(users) == 0 {
		return errors.New("invalid portal accounts")
	}
	tenantID := regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	for username, acct := range users {
		if username == "" || strings.Contains(username, ":") || acct.Password == "" || !tenantID.MatchString(acct.Tenant) {
			return errors.New("invalid portal account")
		}
	}
	bucket := os.Getenv("S3_BUCKET")
	if bucket == "" || os.Getenv("S3_ENDPOINT") == "" {
		return errors.New("S3_BUCKET and S3_ENDPOINT are required")
	}
	client, err := s3x.New(ctx)
	if err != nil {
		return err
	}
	read := func(ctx context.Context, bucket, key string) ([]byte, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		obj, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			var noKey *types.NoSuchKey
			var api smithy.APIError
			if errors.As(err, &noKey) || (errors.As(err, &api) && (api.ErrorCode() == "NoSuchKey" || api.ErrorCode() == "NotFound")) {
				return nil, errMissing
			}
			return nil, err
		}
		defer func() { _ = obj.Body.Close() }()
		const maxBytes = 1 << 20
		data, err := io.ReadAll(io.LimitReader(obj.Body, maxBytes+1))
		if len(data) > maxBytes {
			return nil, errors.New("portal object too large")
		}
		return data, err
	}
	reportBucket := os.Getenv("PORTAL_REPORTS_BUCKET")
	reportPrefix := s3x.NormalizePrefix(os.Getenv("PORTAL_REPORTS_PREFIX"))
	if reportPrefix != "" && reportBucket == "" {
		return errors.New("PORTAL_REPORTS_BUCKET is required when reports are configured")
	}
	p := portal{users: users, read: read, statusBucket: bucket, statusPrefix: cfg.statusPrefix, reportBucket: reportBucket, reportPrefix: reportPrefix}
	if url := os.Getenv("PUBLIC_STATUS_URL"); url != "" {
		if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
			return errors.New("PUBLIC_STATUS_URL must be an http(s) URL")
		}
		p.publicStatus = newPublicStatusReader(url)
	}
	handler, err := instrument(meter, p.handler())
	if err != nil {
		return err
	}
	probe := admin.New(cfg.common.AdminPort, nil)
	if err := probe.Start(); err != nil {
		return err
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = probe.Shutdown(stop)
	}()
	stopDraining := context.AfterFunc(ctx, probe.SetDraining)
	defer stopDraining()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	listener, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	// Leave time for lifecycle.Run to observe the shutdown result.
	drainTimeout := cfg.shutdownTimeout - min(time.Second, cfg.shutdownTimeout/2)
	cfg.logStartup(reportPrefix != "", len(users))
	return serve(ctx, server, listener, drainTimeout)
}

func serve(ctx context.Context, server *http.Server, listener net.Listener, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			return errors.Join(err, server.Close())
		}
		return nil
	}
}

func main() {
	cfg, err := load()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	lifecycle.Run(cfg.run, cfg.shutdownTimeout)
}

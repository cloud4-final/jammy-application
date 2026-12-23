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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/cloud4-final/jammy-application/libs/go/admin"
	"github.com/cloud4-final/jammy-application/libs/go/awsinput"
	"github.com/cloud4-final/jammy-application/libs/go/config"
	"github.com/cloud4-final/jammy-application/libs/go/lifecycle"
	"github.com/cloud4-final/jammy-application/libs/go/logx"
	"github.com/cloud4-final/jammy-application/libs/go/obs"
	"github.com/cloud4-final/jammy-application/libs/go/s3x"
)

const service = "portal-web"

const (
	meteringReadTimeout  = 2 * time.Second
	meteringFreshMaxAge  = 3 * time.Minute
	publicSnapshotMaxAge = 3 * time.Minute
	publicClockSkew      = 30 * time.Second

	historyDefaultMinutes = 30
	historyMaxMinutes     = 60
	historyReadWorkers    = 6
	historyTimeout        = 4 * time.Second
	historyCacheTTL       = (historyMaxMinutes + 1) * time.Minute
	historyCacheMinLimit  = 2048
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
	Reports             bool                 `json:"-"`
	StatusCard          bool                 `json:"-"`
	RefreshMetering     bool                 `json:"-"`
	MeteringUnavailable bool                 `json:"-"`
	MeteringState       string               `json:"-"`
	Sites               map[string]assetSite `json:"-"`
	Live                bool                 `json:"-"`
}

// MinuteKST preserves the machine-readable offset for the status probe.
func (v statusView) MinuteKST() string {
	if minute, err := time.Parse(time.RFC3339, v.Minute); err == nil {
		return minute.In(portalKST).Format(time.RFC3339Nano)
	}
	return v.Minute
}

func (v statusView) CoverageEnd() *time.Time {
	minute, err := time.Parse(time.RFC3339, v.Minute)
	if err != nil {
		return nil
	}
	end := minute.Add(time.Minute).In(portalKST)
	return &end
}

func (v statusView) meteringState(now time.Time) string {
	end := v.CoverageEnd()
	if end == nil || len(v.Assets) == 0 || end.After(now) {
		return "checking"
	}
	if now.Sub(*end) > meteringFreshMaxAge {
		return "delayed"
	}
	return "ok"
}

// MaxKW is the largest absolute average among assets, used to scale bars.
func (v statusView) MaxKW() float64 {
	largest := 0.0
	for _, a := range v.Assets {
		largest = max(largest, math.Abs(a.Avg))
	}
	return largest
}

// TotalKW sums the assets' average output. ESS charging counts as negative.
func (v statusView) TotalKW() float64 {
	total := 0.0
	for _, a := range v.Assets {
		total += a.Avg
	}
	return total
}

// TotalCount sums the meter readings behind the minute aggregate.
func (v statusView) TotalCount() int64 {
	var total int64
	for _, a := range v.Assets {
		total += a.Count
	}
	return total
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
	// now is the clock for GET /history. nil uses time.Now.
	now func() time.Time
	// sites holds registered asset locations for the map. nil hides it.
	sites        map[string]assetSite
	historyCache *minuteCache
	live         *liveHub
}

func (p portal) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

var page = template.Must(template.New("portal").Funcs(template.FuncMap{"percent": percent, "add": func(a, b, c float64) float64 { return a + b + c }, "sub": func(a, b, c float64) float64 { return a - b - c }}).Parse(`{{define "metering"}}{{with .MeteringState}}<div class="card metering-card" data-state="{{.}}">
<p class="metering-heading"><span class="badge" aria-hidden="true">●</span><strong>{{if eq . "ok"}}최근 계량 반영됨{{else if eq . "delayed"}}계량 반영 지연{{else if eq . "unavailable"}}계량 조회 불가{{else}}계량 반영 상태 확인 중{{end}}</strong></p>
{{if or (eq . "ok") (eq . "delayed")}}{{with $.CoverageEnd}}<p class="muted">계량 반영 기준 <time datetime="{{.Format "2006-01-02T15:04:05Z07:00"}}">{{.Format "01/02 15:04 KST"}}</time></p>{{end}}{{end}}
</div>{{end}}{{if not .MeteringUnavailable}}{{if .Assets}}<div class="kpis"><div><span>순평균 출력</span><b>{{printf "%.1f" .TotalKW}} kW</b><small>ESS 충전 시 차감</small></div><div><span>설비</span><b>{{len .Assets}}곳</b></div><div><span>계량 건수</span><b>{{.TotalCount}}건</b></div></div>{{end}}
{{with .CoverageEnd}}<p hidden>집계 시각 <time datetime="{{$.Minute}}">{{$.MinuteKST}}</time></p>{{if not $.MeteringState}}<div class="muted">이 화면의 계량 <time datetime="{{.Format "2006-01-02T15:04:05Z07:00"}}">{{.Format "01/02 15:04 KST"}}</time>까지 반영</div>{{end}}{{end}}
{{if .Assets}}<div style="overflow-x:auto"><table><thead><tr><th>발전소</th><th class="bar">평균 출력</th><th>평균 kW</th><th>최소 kW</th><th>최대 kW</th><th>계량 건수</th></tr></thead>
<tbody>{{$max := .MaxKW}}{{range .Assets}}<tr><td>{{.ID}}</td><td class="bar"><div class="meter"><i style="width:{{percent .Avg $max}}%"></i></div></td><td>{{printf "%.2f" .Avg}}</td><td>{{printf "%.2f" .Min}}</td><td>{{printf "%.2f" .Max}}</td><td>{{.Count}}</td></tr>{{end}}</tbody></table></div>
{{with .SiteMap}}<div class="map"><svg viewBox="0 0 {{printf "%.0f" .Width}} {{printf "%.0f" .Height}}" role="img" aria-label="등록된 발전소 위치와 최근 집계 평균 출력">{{range .Land}}<path class="land" d="{{.}}"/>{{end}}
{{range .Points}}<g role="img" aria-label="{{.ID}} {{.Name}}" class="{{if .Charging}}charging{{else}}output{{end}}"><circle class="area" cx="{{printf "%.1f" .X}}" cy="{{printf "%.1f" .Y}}" r="{{printf "%.1f" .R}}"/><circle class="pin" cx="{{printf "%.1f" .X}}" cy="{{printf "%.1f" .Y}}" r="2.5"/><text x="{{if .LabelOnLeft}}{{printf "%.1f" (sub .X .R 3)}}{{else}}{{printf "%.1f" (add .X .R 3)}}{{end}}" y="{{printf "%.1f" (add .Y 4 0)}}"{{if .LabelOnLeft}} text-anchor="end"{{end}}>{{.ID}}</text></g>{{end}}</svg>
<ul>{{range .Points}}<li><b>{{.ID}}</b> {{.Name}}{{if .Charging}} · 충전 방향{{end}}</li>{{end}}{{range .Unplaced}}<li><b>{{.}}</b> 위치 미등록</li>{{end}}</ul>
<div class="muted">등록 좌표를 바탕으로 그린 개략 지도입니다. 원이 클수록 최근 1분 평균 출력의 절댓값이 큽니다. 초록은 음수 출력(충전 방향)입니다. 위에 표시된 계량 반영 시각 기준입니다.</div></div>{{end}}
{{else}}<p>표시할 계량이 없습니다.</p>{{end}}{{end}}{{end}}<!doctype html>
<html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>JAMMY 사업자 포털</title>
<style>:root{color-scheme:light dark;--bg:light-dark(#f4f6f9,#0e1218);--card:light-dark(#fff,#161b23);--ink:light-dark(#141b29,#e8ecf2);--sub:light-dark(#4b5565,#a7b0bd);--line:light-dark(#e1e5eb,#2a313c);--soft:light-dark(#eceff5,#222934);--blue:light-dark(#1f5fd1,#7aa7ff);--on-blue:light-dark(#fff,#0b1a33);--ok:light-dark(#18794e,#5fd39a);--ok-bg:light-dark(#e2f4ea,#173528);--warn:light-dark(#9a5b00,#f2b54a);--warn-bg:light-dark(#fff1d9,#3a2c12);--bad:light-dark(#c4231a,#ff8a80);--bad-bg:light-dark(#fde7e5,#3d1b19);--mute:light-dark(#5b6b8c,#97a6c4)}
*{box-sizing:border-box}
body{margin:0;font:16px/1.55 "IBM Plex Sans KR",system-ui,sans-serif;color:var(--ink);background:var(--bg);word-break:keep-all}
.skip{position:absolute;left:.75rem;top:-4rem;z-index:9;background:var(--blue);color:var(--on-blue);padding:.6rem .9rem;border-radius:10px;font-weight:600}.skip:focus{top:.75rem}
.top{background:var(--card);border-bottom:1px solid var(--line);position:sticky;top:0;z-index:5}.top div{max-width:76rem;margin:0 auto;padding:.7rem 1rem;display:flex;align-items:center;gap:.6rem;flex-wrap:wrap}
.top .brand{font-size:1.05rem;margin:0}.top p{margin:0 0 0 auto;color:var(--sub);font-size:.9rem}
.shell{max-width:76rem;margin:0 auto;display:grid;grid-template-columns:13rem minmax(0,1fr);gap:1.5rem;padding:1.5rem 1rem 3rem}
nav.side{position:sticky;top:5rem;align-self:start;display:grid;gap:.25rem}
nav.side a{display:flex;align-items:center;gap:.6rem;min-height:44px;padding:0 .8rem;border-radius:10px;color:var(--ink);text-decoration:none;font-weight:500}
nav.side a:hover{background:var(--soft)}nav.side a[aria-current=page]{background:color-mix(in srgb,var(--blue) 14%,transparent);color:var(--blue);font-weight:700}
nav.side svg{width:18px;height:18px;flex:none}
main{min-width:0}
h2.page{font-size:1.75rem;margin:0 0 .25rem}h2{font-size:1.15rem;margin:0 0 .75rem}
section.panel{margin-top:1rem;background:var(--card);border:1px solid var(--line);border-radius:14px;padding:1.1rem 1.25rem;scroll-margin-top:5rem}
.kpis{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:.75rem;margin-bottom:.75rem}.kpis div{border:1px solid var(--line);border-radius:12px;padding:.8rem .9rem}
.kpis span{display:block;font-size:.85rem;color:var(--sub)}.kpis b{font-size:1.45rem;font-variant-numeric:tabular-nums}.kpis small{display:block;color:var(--sub);margin-top:.2rem}
table{width:100%;border-collapse:collapse}th,td{padding:.6rem;text-align:left;border-bottom:1px solid var(--line);font-variant-numeric:tabular-nums}
th{font-size:.85rem;color:var(--sub);font-weight:600}td.bar{width:30%}td:first-child{white-space:nowrap}
.meter{height:10px;border-radius:5px;background:var(--soft);overflow:hidden}.meter i{display:block;height:100%;background:var(--blue);border-radius:5px}
a{color:var(--blue)}.muted{color:var(--sub);font-size:.9rem}
.btn{display:inline-flex;align-items:center;min-height:44px;padding:0 1rem;border-radius:10px;background:var(--blue);color:var(--on-blue);text-decoration:none;font-weight:600}
.card{margin-top:1rem;background:var(--card);border:1px solid var(--line);border-left:6px solid var(--mute);border-radius:14px;padding:1.1rem 1.25rem}
.hero{display:flex;align-items:center;gap:.9rem;flex-wrap:wrap}.hero-text{flex:1 1 16rem}.hero h2{margin:0;font-size:1.3rem}.hero p{margin:.25rem 0 0;color:var(--sub)}
.badge{width:3rem;height:3rem;border-radius:50%;display:grid;place-items:center;background:var(--soft);color:var(--mute);flex:none}
#status-refresh{min-height:44px;padding:0 1rem;border:1px solid var(--line);border-radius:10px;background:var(--card);color:var(--ink);font:inherit;font-weight:600;cursor:pointer}
#status-refresh:focus-visible,.btn:focus-visible,nav.side a:focus-visible,#trend:focus-visible{outline:2px solid var(--blue);outline-offset:2px}
.cells{display:grid;grid-template-columns:repeat(3,1fr);gap:.75rem;margin:1rem 0 0}.cells div{border:1px solid var(--line);border-radius:10px;padding:.75rem}
.cells dt{font-size:.85rem;color:var(--sub)}.cells dd{margin:.3rem 0 0;font-weight:700}.cells dd.note{font-weight:400;font-size:.85rem;color:var(--sub)}
.card[data-state=ok]{border-left-color:var(--ok)}.card[data-state=ok] .badge{background:var(--ok-bg);color:var(--ok)}
.card[data-state=delayed]{border-left-color:var(--warn)}.card[data-state=delayed] .badge{background:var(--warn-bg);color:var(--warn)}
.card[data-state=checking]{border-left-style:dashed}.card[data-state=checking] .badge{background:var(--soft);color:var(--mute)}
.card[data-state=unavailable]{border-left-color:var(--bad)}.card[data-state=unavailable] .badge{background:var(--bad-bg);color:var(--bad)}
.metering-card{margin:0 0 1rem;padding:.6rem .85rem}.metering-card p{margin:0}.metering-heading{display:flex;align-items:center;gap:.6rem}.metering-heading .badge{width:1.55rem;height:1.55rem;font-size:.7rem}.metering-card .muted{margin-top:.35rem}
.map{display:grid;grid-template-columns:minmax(12rem,18rem) 1fr;gap:1rem 1.5rem;align-items:start;margin-top:1rem}.map svg{width:100%;height:auto}
.map .land{fill:var(--soft);stroke:var(--line)}.map text{font-size:11px;fill:var(--ink)}
.map .output{--c:var(--blue)}.map .charging{--c:var(--ok)}.map .area{fill:color-mix(in srgb,var(--c) 22%,transparent);stroke:var(--c);stroke-width:2}.map .pin{fill:var(--c)}
.map ul{list-style:none;margin:0;padding:0}.map li{padding:.45rem 0;border-bottom:1px solid var(--line)}.map li b{margin-right:.4rem}.map .muted{grid-column:1/-1}
.trend-wrap{position:relative}#trend{display:block;width:100%;height:220px;border-radius:8px}
#trend .grid line{stroke:var(--line)}#trend text{fill:var(--sub);font-size:11px}#trend .area{fill:color-mix(in srgb,var(--blue) 14%,transparent)}#trend .line{fill:none;stroke:var(--blue);stroke-width:2}
#trend .cursor{stroke:var(--sub);stroke-dasharray:3 3}#trend .dot{fill:var(--blue);stroke:var(--card);stroke-width:2}
#trend-tip{position:absolute;pointer-events:none;background:var(--ink);color:var(--bg);font-size:.85rem;padding:.35rem .55rem;border-radius:8px;white-space:nowrap;transform:translate(-50%,-110%)}
@media (max-width:52rem){.shell{grid-template-columns:1fr;gap:.5rem;padding-top:.75rem}nav.side{position:static;display:flex;overflow-x:auto;gap:.25rem}nav.side a{white-space:nowrap;min-height:40px}}
@media (max-width:40rem){.cells,.kpis,.map{grid-template-columns:1fr}#status-refresh{width:100%}td.bar{display:none}th.bar{display:none}}
@media (prefers-reduced-motion:no-preference){html{scroll-behavior:smooth}}</style>
<a class="skip" href="#content">본문으로 건너뛰기</a>
<header class="top"><div><svg width="26" height="26" viewBox="0 0 26 26" aria-hidden="true"><rect x="1" y="1" width="24" height="24" rx="7" fill="#1f5fd1"/><path d="M7 15l4-7 3 5 2-3 3 5" fill="none" stroke="#fff" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/></svg><h1 class="brand">JAMMY 사업자 포털</h1><p>{{.Tenant}}</p></div></header>
<div class="shell"><nav class="side" aria-label="포털 메뉴"><a href="#content" aria-current="page"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 4h7v7H4zM13 4h7v4h-7zM13 10h7v10h-7zM4 13h7v7H4z"/></svg>대시보드</a><a href="#plants"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 3v3M5.6 5.6l2.1 2.1M3 12h3M18.4 5.6l-2.1 2.1M21 12h-3M8 12a4 4 0 0 1 8 0M4 20h16"/></svg>발전소</a><a href="#trend-panel"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 19h16M5 15l4-5 4 3 6-7"/></svg>출력 추이</a><a href="#reports"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5"/></svg>정산 리포트</a></nav>
<main id="content" tabindex="-1"><h2 class="page">{{.Tenant}} 발전소</h2><p class="muted">로그인한 사업자의 발전소만 보입니다.</p>{{if .StatusCard}}<section id="service-status" class="card" data-state="checking" aria-labelledby="status-title">
<div class="hero"><span class="badge" aria-hidden="true"><svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><path id="status-icon" d="M12 7v5l3 2"/></svg></span>
<div class="hero-text"><h2 id="status-title" role="status" aria-live="polite">상태를 확인하는 중입니다</h2><p id="status-sub">서비스 상태를 불러오고 있습니다.</p></div>
<button type="button" id="status-refresh">지금 확인</button></div>
<dl class="cells"><div><dt>서비스 이용</dt><dd id="status-service">확인 중</dd></div>
<div><dt>상태 점검으로 확인한 계량 반영 시각</dt><dd id="status-as-of">-</dd><dd class="note" id="status-window" hidden></dd></div>
<div><dt>마지막 확인 시각</dt><dd id="status-checked">-</dd><dd class="note" id="status-next"></dd></div></dl>
<noscript><p>상태 카드는 자바스크립트가 켜져 있어야 표시됩니다. <a href="/public/status">상태 원본 보기</a></p></noscript>
</section>{{end}}
{{if .Live}}<section class="panel" id="now"><h2>현재 출력</h2><p class="muted" id="live-note" role="status">현재값을 불러오는 중입니다.</p><div class="kpis"><div><span>현재 합계</span><b id="live-total">-</b><small>ESS 충전 시 차감</small></div></div><div style="overflow-x:auto"><table><thead><tr><th>발전소</th><th>현재 kW</th><th>상태</th></tr></thead><tbody id="live-list"></tbody></table></div></section>{{end}}<section class="panel" id="plants"><h2>발전소 상태</h2><p id="metering-message" class="muted" role="status">{{if .MeteringUnavailable}}계량 정보를 조회할 수 없습니다. 잠시 후 다시 시도합니다.{{end}}</p>
<div id="metering-data">{{template "metering" .}}</div>
{{if .RefreshMetering}}<noscript><p><a href="/status">최근 발전소 상태 열기</a></p></noscript>{{end}}</section>
<section class="panel" id="trend-panel"><h2>최근 30분 순평균 출력</h2><p class="muted" id="trend-note">ESS 충전 시 차감됩니다. 1분마다 갱신합니다.</p>
<div class="trend-wrap"><svg id="trend" role="img" aria-label="최근 30분 순평균 출력" tabindex="0" viewBox="0 0 720 220"></svg><div id="trend-tip" hidden></div></div>
<p class="muted" id="trend-live" aria-live="polite"></p></section>
<section class="panel" id="reports"><h2>B1 정산 리포트</h2>{{if .Reports}}<p class="muted">가장 최근에 게시한 정산 결과를 확인합니다.</p><a class="btn" href="/reports">최근 정산 리포트 열기</a>{{else}}<p>B1 리포트 연동 대기 중입니다.</p>{{end}}</section></main></div>
{{template "login"}}<script>
const later = fn => setTimeout(() => document.hidden ? document.addEventListener("visibilitychange", fn, {once: true}) : fn(), 60000);
(() => {
  const svg = document.getElementById("trend"), tip = document.getElementById("trend-tip");
  const note = document.getElementById("trend-note"), live = document.getElementById("trend-live");
  const NS = "http://www.w3.org/2000/svg", H = 220, L = 44, R = 10, T = 12, B = 26;
  let W = 720;
  const fmt = new Intl.DateTimeFormat("ko-KR", {timeZone: "Asia/Seoul", hour: "2-digit", minute: "2-digit", hourCycle: "h23"});
  let pts = [], sel = -1;
  const el = (name, attrs, text) => { const e = document.createElementNS(NS, name); for (const k in attrs) e.setAttribute(k, attrs[k]); if (text !== undefined) e.textContent = text; return e; };
  function scale() {
    let lo = Math.min(0, ...pts.map(p => p.kw)), hi = Math.max(1, ...pts.map(p => p.kw));
    const pad = (hi - lo) * 0.1; hi += pad; lo = lo < 0 ? lo - pad : lo;
    const t0 = pts[0].t, t1 = Math.max(pts[pts.length - 1].t, t0 + 60000);
    return {x: t => L + (t - t0) / (t1 - t0) * (W - L - R), y: v => T + (hi - v) / (hi - lo) * (H - T - B), lo, hi};
  }
  function draw() {
    svg.replaceChildren();
    W = Math.max(280, Math.round(svg.clientWidth || 720));
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);
    if (!pts.length) return;
    const s = scale(), g = el("g", {class: "grid"});
    for (let i = 0; i <= 3; i++) { const v = s.lo + (s.hi - s.lo) * i / 3, y = s.y(v); g.append(el("line", {x1: L, x2: W - R, y1: y, y2: y}), el("text", {x: L - 6, y: y + 4, "text-anchor": "end"}, Math.round(v))); }
    [0, Math.floor((pts.length - 1) / 2), pts.length - 1].forEach(i => g.append(el("text", {x: s.x(pts[i].t), y: H - 6, "text-anchor": i ? (i === pts.length - 1 ? "end" : "middle") : "start"}, fmt.format(pts[i].t))));
    svg.append(g);
    let d = "", prev = null;
    pts.forEach(p => { const gap = prev && p.t - prev.t > 90000; d += (d && !gap ? "L" : "M") + s.x(p.t).toFixed(1) + " " + s.y(p.kw).toFixed(1); prev = p; });
    svg.append(el("path", {class: "line", d}));
    if (sel >= 0) { const p = pts[sel], x = s.x(p.t), y = s.y(p.kw); svg.append(el("line", {class: "cursor", x1: x, x2: x, y1: T, y2: H - B}), el("circle", {class: "dot", cx: x, cy: y, r: 4})); }
  }
  function show(i) {
    sel = i; draw();
    if (i < 0) { tip.hidden = true; return; }
    const p = pts[i], s = scale(), r = svg.getBoundingClientRect();
    tip.textContent = fmt.format(p.t) + " KST · " + p.kw.toFixed(1) + " kW"; tip.hidden = false;
    tip.style.left = Math.min(r.width - tip.offsetWidth / 2 - 4, Math.max(tip.offsetWidth / 2 + 4, s.x(p.t) / W * r.width)) + "px"; tip.style.top = s.y(p.kw) / H * r.height + "px"; tip.hidden = false;
    live.textContent = tip.textContent;
  }
  const nearest = clientX => { const r = svg.getBoundingClientRect(), s = scale(), x = (clientX - r.left) / r.width * W; let best = 0; pts.forEach((p, i) => { if (Math.abs(s.x(p.t) - x) < Math.abs(s.x(pts[best].t) - x)) best = i; }); return best; };
  svg.addEventListener("pointermove", e => { if (pts.length) show(nearest(e.clientX)); });
  svg.addEventListener("pointerleave", () => show(-1));
  svg.addEventListener("blur", () => show(-1));
  svg.addEventListener("keydown", e => {
    if (!pts.length || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(e.key)) return;
    e.preventDefault();
    const i = sel < 0 ? pts.length - 1 : sel;
    show(e.key === "Home" ? 0 : e.key === "End" ? pts.length - 1 : Math.max(0, Math.min(pts.length - 1, i + (e.key === "ArrowLeft" ? -1 : 1))));
  });
  let loading = false;
  async function load() {
    if (loading) return;
    loading = true;
    try {
      const r = await fetch("/history?minutes=30", {cache: "no-store", signal: AbortSignal.timeout(6000)});
      if (signedOut || loginEnded(r)) return;
      if (!r.ok) throw new Error("history " + r.status);
      const h = await r.json();
      pts = h.points.map(p => ({t: Date.parse(p.minute) + 60000, kw: Number(p.total_kw)})).filter(p => Number.isFinite(p.t) && Number.isFinite(p.kw));
      sel = -1; tip.hidden = true; draw();
      note.textContent = pts.length ? "ESS 충전 시 차감됩니다. 마지막 집계는 " + fmt.format(pts.at(-1).t) + " KST까지이며, 1분마다 갱신합니다." + (h.missing ? " 집계가 없는 " + h.missing + "분은 비워 두었습니다." : "") : "최근 30분 집계가 없습니다.";
    } catch {
      note.textContent = pts.length ? "출력 추이 갱신이 지연되고 있습니다. 마지막으로 받은 추이를 표시합니다." : "출력 추이를 불러올 수 없습니다. 1분 뒤 다시 시도합니다.";
    } finally {
      loading = false;
      {{if not .Live}}if (!signedOut) later(load);{{end}}
    }
  }
  {{if .Live}}document.addEventListener("jammy:metering", e => {
    const t = Date.parse(e.detail.minute) + 60000, kw = Number(e.detail.total_kw), last = pts.at(-1);
    if (!Number.isFinite(t) || !Number.isFinite(kw)) return;
    if (!last || t - last.t > 90000) { load(); return; }
    if (t <= last.t) return;
    pts = pts.concat({t, kw}).filter(p => p.t > t - 1800000);
    sel = -1; tip.hidden = true; draw();
    note.textContent = "ESS 충전 시 차감됩니다. 마지막 집계는 " + fmt.format(t) + " KST까지이며, 1분마다 갱신합니다.";
  });{{end}}
  const links = document.querySelectorAll("nav.side a");
  const mark = () => { const ids = ["reports", "trend-panel", "plants"]; let cur = "content"; for (const id of ids) { const e = document.getElementById(id); if (e && e.getBoundingClientRect().top < 140) { cur = id; break; } } links.forEach(a => a.setAttribute("aria-current", a.getAttribute("href") === "#" + cur ? "page" : "false")); };
  addEventListener("scroll", mark, {passive: true});
  addEventListener("resize", () => draw());
  load();
})();
</script>
{{if and .RefreshMetering (not .Live)}}<script>
(() => {
  const data = document.getElementById("metering-data");
  const message = document.getElementById("metering-message");
  function setMeteringState(state, title) {
    const card = data.querySelector(".metering-card");
    if (card) {
      card.dataset.state = state;
      card.querySelector("strong").textContent = title;
    }
  }
  async function refreshMetering() {
    try {
      const response = await fetch("/status", {cache: "no-store", signal: AbortSignal.timeout(4000)});
      if (signedOut || loginEnded(response)) return;
      if (response.status === 404 && !data.querySelector("time[datetime]") && data.textContent.trim()) {
        setMeteringState("checking", "계량 반영 상태 확인 중");
        message.textContent = "";
        return;
      }
      if (!response.ok) throw new Error("status " + response.status);
      const html = await response.text();
      if (signedOut) return;
      data.innerHTML = html;
      message.textContent = "";
    } catch {
      if (signedOut) return;
      message.textContent = data.querySelector("time[datetime]")
        ? "계량 갱신이 지연되고 있습니다. 마지막으로 확인한 계량을 표시합니다."
        : "계량 정보를 조회할 수 없습니다. 잠시 후 다시 시도합니다.";
      setMeteringState("unavailable", "계량 조회 불가");
    } finally {
      if (!signedOut) later(refreshMetering);
    }
  }
  message.textContent ? refreshMetering() : later(refreshMetering);
})();
</script>{{end}}
{{if .StatusCard}}<script>
(() => {
  const card = document.getElementById("service-status");
  const el = id => document.getElementById(id);
  const icons = {ok: "M5 12.5l4.5 4.5L19 7.5", delayed: "M12 7v5l3 2M12 3a9 9 0 1 0 0 18a9 9 0 0 0 0-18", checking: "M12 7v5l3 2", unavailable: "M12 8v5M12 16.5v.5M10.3 3.9L2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0"};
  const fmt = new Intl.DateTimeFormat("ko-KR", {timeZone: "Asia/Seoul", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"});
  const when = v => { if (!v) return "-"; const d = new Date(v); return isNaN(d) ? "-" : fmt.format(d) + " KST"; };
  const minute = new Intl.DateTimeFormat("ko-KR", {timeZone: "Asia/Seoul", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hourCycle: "h23"});
  const covered = v => {
    if (!v) return "-";
    const t = Date.parse(v);
    return Number.isFinite(t) ? minute.format(t % 60000 === 0 ? t + 60000 : t) + " KST까지" : "-";
  };
  const services = {available: "이용 가능", degraded: "일부 지연", unavailable: "이용 불가", checking: "확인 중"};
  let timer, next = 0;
  function classify(s) {
    const service = s.service && s.service.state, data = s.data && s.data.state;
    if (service === "unavailable") return ["unavailable", "서비스를 이용할 수 없습니다", "로그인이나 리포트 열람이 되지 않을 수 있습니다. 복구되면 자동으로 바뀝니다."];
    if (service === "checking" || data === "checking" || !service || !data) return ["checking", "상태를 확인하는 중입니다", "최근 점검 결과가 아직 없습니다. 잠시 뒤 다시 확인합니다."];
    if (service === "degraded" || data === "stale" || data === "partial") return ["delayed", "계량 반영이 지연되고 있습니다", data === "partial" ? "일부 구간의 계량 반영을 확인하고 있습니다. 리포트는 확정되어 게시된 최신본을 제공합니다." : "아래 기준 시각까지의 계량만 반영되어 있습니다."];
    return ["ok", "정상 운영 중입니다", "서비스를 이용할 수 있고 계량이 최신입니다."];
  }
  function render(state, title, sub, s) {
    card.dataset.state = state;
    el("status-icon").setAttribute("d", icons[state]);
    el("status-title").textContent = title;
    el("status-sub").textContent = sub;
    el("status-service").textContent = s ? (services[s.service.state] || "확인 중") : "조회 불가";
    el("status-as-of").textContent = s ? covered(s.data.as_of) : "-";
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
      {{if not .Live}}next = Date.now() + 60000;
      timer = later(refresh);{{end}}
    }
  }
  setInterval(() => { const s = Math.max(0, Math.round((next - Date.now()) / 1000)); el("status-next").textContent = next ? "다음 자동 확인까지 " + s + "초" : ""; }, 1000);
  el("status-refresh").addEventListener("click", refresh);
  {{if .Live}}document.addEventListener("jammy:status", e => {
    const s = e.detail;
    if (s) render(...classify(s), s); else render("unavailable", "상태를 조회할 수 없습니다", "상태 정보를 받지 못했습니다. 서비스 이용 여부는 알 수 없습니다.", null);
  });{{else}}refresh();{{end}}
})();
</script>{{end}}{{if .Live}}{{template "live"}}{{end}}
</html>`))

func (p portal) handler() http.Handler {
	p.historyCache = &minuteCache{limit: max(historyCacheMinLimit, len(p.users)*(historyMaxMinutes+1)),
		entries: make(map[string]cachedMinute)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /{$}", p.auth(p.home))
	mux.HandleFunc("GET /status", p.auth(p.status))
	mux.HandleFunc("GET /reports", p.auth(p.reportPage))
	mux.HandleFunc("GET /reports/latest", p.auth(p.report))
	mux.HandleFunc("GET /history", p.auth(p.history))
	if p.publicStatus != nil {
		mux.HandleFunc("GET /public/status", p.publicStatusHandler)
	}
	if p.live != nil {
		mux.HandleFunc("GET /events", p.auth(p.events))
		mux.HandleFunc("GET /now", p.auth(p.nowView))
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
	view.Sites = p.sites
	view.Reports = p.reportPrefix != ""
	view.StatusCard = p.publicStatus != nil
	view.RefreshMetering = minute == ""
	view.Live = p.live != nil && minute == ""
	view.MeteringUnavailable = err != nil
	if view.RefreshMetering && p.publicStatus == nil && !view.Live {
		view.MeteringState = view.meteringState(p.clock())
		if view.MeteringUnavailable {
			view.MeteringState = "unavailable"
		}
	}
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
	view.Sites = p.sites
	if p.publicStatus == nil && p.live == nil {
		view.MeteringState = view.meteringState(p.clock())
	}
	p.render(w, "metering", view)
}

type historyPoint struct {
	Minute  string  `json:"minute"`
	TotalKW float64 `json:"total_kw"`
}

type historyView struct {
	Tenant  string         `json:"tenant_id"`
	Points  []historyPoint `json:"points"`
	Missing int            `json:"missing"`
}

// history returns the tenant's minute aggregates for the last whole minutes,
// oldest first. The newest missing object may still be publishing. Missing
// or invalid objects in the rest of the window are reported as gaps.
func (p portal) history(w http.ResponseWriter, r *http.Request, tenant string) {
	minutes := historyDefaultMinutes
	if v := r.URL.Query().Get("minutes"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > historyMaxMinutes {
			http.Error(w, "minutes는 1에서 60 사이여야 합니다.", http.StatusBadRequest)
			return
		}
		minutes = n
	}
	end := p.clock().UTC().Truncate(time.Minute).Add(-time.Minute)
	ctx, cancel := context.WithTimeout(r.Context(), historyTimeout)
	defer cancel()
	points := make([]*historyPoint, minutes)
	newestUnpublished := false
	slots := make(chan struct{}, historyReadWorkers)
	var wg sync.WaitGroup
	for i := range minutes {
		minute := end.Add(-time.Duration(minutes-1-i) * time.Minute)
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			key := p.statusPrefix + tenant + "/1m/" + minute.Format("200601021504") + ".json"
			point, err := p.readHistoryMinute(ctx, tenant, key, minute)
			points[i] = point
			if i == minutes-1 {
				newestUnpublished = errors.Is(err, errMissing)
			}
		}()
	}
	wg.Wait()
	out := historyView{Tenant: tenant, Points: []historyPoint{}}
	if newestUnpublished {
		points = points[:len(points)-1]
	}
	for _, point := range points {
		if point == nil {
			out.Missing++
			continue
		}
		out.Points = append(out.Points, *point)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

type cachedMinute struct {
	point   *historyPoint
	expires time.Time
}

type minuteCache struct {
	limit   int
	mu      sync.Mutex
	entries map[string]cachedMinute
}

func (c *minuteCache) get(key string, now time.Time) *historyPoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.entries[key]
	if now.Before(entry.expires) {
		return entry.point
	}
	delete(c.entries, key)
	return nil
}

func (c *minuteCache) put(key string, now time.Time, point *historyPoint) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= c.limit {
		for key, entry := range c.entries {
			if !now.Before(entry.expires) {
				delete(c.entries, key)
			}
		}
	}
	if len(c.entries) < c.limit {
		c.entries[key] = cachedMinute{point: point, expires: now.Add(historyCacheTTL)}
	}
}

func (p portal) readHistoryMinute(ctx context.Context, tenant, key string, minute time.Time) (*historyPoint, error) {
	// The object key includes the authenticated tenant and UTC minute.
	if point := p.historyCache.get(key, p.clock()); point != nil {
		return point, nil
	}
	view, err := p.readMetering(ctx, tenant, key)
	if err != nil {
		return nil, err
	}
	recorded, err := time.Parse(time.RFC3339, view.Minute)
	if err != nil || !recorded.Equal(minute) {
		err := errors.New("metering minute does not match history object key")
		warnReadFailed(tenant, key, err)
		return nil, err
	}
	point := &historyPoint{Minute: minute.Format(time.RFC3339), TotalKW: view.TotalKW()}
	p.historyCache.put(key, p.clock(), point)
	return point, nil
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
	if s.LastCheckedAt == nil || s.LastCheckedAt.After(now.Add(publicClockSkew)) || now.Sub(*s.LastCheckedAt) > publicSnapshotMaxAge {
		s.Service.State = "checking"
		s.Data.State = "checking"
		s.Data.AsOf = nil
		s.Data.AffectedWindow = nil
		if s.LastCheckedAt != nil && s.LastCheckedAt.After(now.Add(publicClockSkew)) {
			s.LastCheckedAt = nil
		}
		return
	}
	if s.Data.State == "fresh" && s.Data.AsOf != nil {
		if s.Data.AsOf.After(now.Add(publicClockSkew)) {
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
	doc, code, message := p.readReport(r.Context(), tenant)
	if code != http.StatusOK {
		http.Error(w, message, code)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(doc)
}

func (p portal) readReport(ctx context.Context, tenant string) (json.RawMessage, int, string) {
	if p.reportPrefix == "" {
		return nil, http.StatusNotFound, "B1 리포트 연동 대기 중입니다."
	}
	key := p.reportPrefix + tenant + "/latest.json"
	data, err := p.read(ctx, p.reportBucket, key)
	if errors.Is(err, errMissing) {
		return nil, http.StatusNotFound, "게시된 정산 리포트가 없습니다."
	}
	var doc struct {
		Tenant string          `json:"tenant_id"`
		Report json.RawMessage `json:"report"`
	}
	if err != nil || json.Unmarshal(data, &doc) != nil || doc.Tenant != tenant || len(doc.Report) == 0 || string(doc.Report) == "null" {
		warnReadFailed(tenant, key, err)
		return nil, http.StatusBadGateway, "정산 리포트를 조회할 수 없습니다."
	}
	return doc.Report, http.StatusOK, ""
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
	data, err := awsinput.ReadFile(ctx, os.Getenv("PORTAL_USERS_FILE"))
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
	sites, err := loadAssetSites(ctx, os.Getenv("PORTAL_ASSET_SITES_FILE"))
	if err != nil {
		slog.Warn("portal site map disabled", "error", err)
	}
	p := portal{users: users, read: read, statusBucket: bucket, statusPrefix: cfg.statusPrefix, reportBucket: reportBucket, reportPrefix: reportPrefix, sites: sites}
	if url := os.Getenv("PUBLIC_STATUS_URL"); url != "" {
		if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
			return errors.New("PUBLIC_STATUS_URL must be an http(s) URL")
		}
		p.publicStatus = newPublicStatusReader(url)
	}
	if key := os.Getenv("PORTAL_PUBLIC_STATUS_KEY"); key != "" {
		p.publicStatus = func(ctx context.Context) ([]byte, error) { return read(ctx, bucket, key) }
	}
	if key := os.Getenv("PORTAL_LIVE_KEY"); key != "" {
		p.live = newLiveHub(newLiveFetcher(client, bucket, key), p.publicStatus, sites)
		go p.live.run(ctx)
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
	if p.live != nil {
		server.RegisterOnShutdown(p.live.close)
	}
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

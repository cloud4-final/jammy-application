package main

import (
	"encoding/json"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"time"
)

type settlementReport struct {
	SchemaVersion int    `json:"schema_version"`
	Month         string `json:"month"`
	SampleOnly    *bool  `json:"sample_only"`
	Coverage      struct {
		CompleteMonth bool `json:"complete_month"`
	} `json:"coverage"`
	Source struct {
		SnapshotAt time.Time `json:"snapshot_at_utc"`
	} `json:"source"`
	Settlements []struct {
		Asset       string    `json:"asset_id"`
		ValidFrom   time.Time `json:"valid_from"`
		ValidUntil  time.Time `json:"valid_until"`
		RequestedKW *float64  `json:"requested_reduction_kw"`
		ObservedKW  *float64  `json:"observed_reduction_kw"`
		Decision    string    `json:"decision"`
	} `json:"settlements"`
}

func (r settlementReport) Label() string {
	if r.SampleOnly == nil {
		return "정산 구분 미확인"
	}
	if *r.SampleOnly {
		return "시험용 샘플"
	}
	if r.Coverage.CompleteMonth {
		return "월간 정산"
	}
	return "부분 집계"
}

var reportScreen = template.Must(template.New("report").Funcs(template.FuncMap{
	"kw": func(value *float64) string {
		if value == nil {
			return "—"
		}
		return fmt.Sprintf("%.3f", *value)
	},
	"kst": func(t time.Time) string {
		if t.IsZero() {
			return "—"
		}
		return t.In(portalKST).Format("01/02 15:04 KST")
	},
	"decision": func(value string) string {
		switch value {
		case "compliant":
			return "이행"
		case "non_compliant":
			return "미이행"
		case "pending":
			return "보류"
		}
		return "미확인"
	},
}).Parse(`<!doctype html>
<html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>JAMMY 정산 리포트</title>
<style>:root{color-scheme:light dark}body{max-width:72rem;margin:0 auto;padding:1.5rem 1rem 3rem;background:light-dark(#f4f6f9,#0e1218);color:light-dark(#141b29,#e8ecf2);font:16px/1.55 "IBM Plex Sans KR",system-ui,sans-serif}
h1{margin:.8rem 0 .25rem}a{color:light-dark(#1f5fd1,#7aa7ff)}.card{margin:1rem 0;padding:1rem;border:1px solid light-dark(#e1e5eb,#2a313c);border-radius:14px;background:light-dark(#fff,#161b23)}
.muted{color:light-dark(#4b5565,#a7b0bd)}.table-wrap{overflow-x:auto}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}th,td{padding:.65rem .55rem;text-align:left;border-bottom:1px solid light-dark(#e1e5eb,#2a313c);white-space:nowrap}.numeric{text-align:right}</style>
<a href="/#reports">← 사업자 포털</a>
<main><h1>B1 정산 리포트</h1>
{{with .Report}}<p class="muted">{{.Month}} · 정산 데이터 기준 {{kst .Source.SnapshotAt}}</p>
<div class="card"><strong>{{.Label}}</strong>{{if not .Coverage.CompleteMonth}}<p>게시 범위는 월 일부입니다.</p>{{end}}</div>
{{if .Settlements}}<section class="card table-wrap" aria-label="정산 내역"><table><thead><tr>
<th scope="col">설비</th><th scope="col">지시 유효 구간</th><th scope="col" class="numeric">요청 감축량 (kW)</th><th scope="col" class="numeric">관측 감축량 (kW)</th><th scope="col">이행 판정</th></tr></thead>
<tbody>{{range .Settlements}}<tr><td>{{.Asset}}</td><td>{{kst .ValidFrom}}–{{kst .ValidUntil}}</td>
<td class="numeric">{{kw .RequestedKW}}</td>
<td class="numeric">{{kw .ObservedKW}}</td><td>{{decision .Decision}}</td></tr>{{end}}</tbody></table></section>
{{else}}<p>게시된 정산 내역이 없습니다.</p>{{end}}
{{else}}<p class="card">{{.Message}}</p>{{end}}
{{if .HasRaw}}<a href="/reports/latest">리포트 원본 JSON 보기</a>{{end}}</main></html>`))

func (p portal) reportPage(w http.ResponseWriter, r *http.Request, tenant string) {
	raw, code, message := p.readReport(r.Context(), tenant)
	view := struct {
		Report  *settlementReport
		Message string
		HasRaw  bool
	}{Message: message, HasRaw: code == http.StatusOK}
	if view.HasRaw {
		var report settlementReport
		if err := json.Unmarshal(raw, &report); err == nil && report.SchemaVersion == 1 {
			view.Report = &report
		} else {
			view.Message = "표로 표시할 수 없는 형식입니다. 리포트 원본에서 확인할 수 있습니다."
		}
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	if err := reportScreen.Execute(w, view); err != nil {
		slog.Error("report template failed", "error", err)
	}
}

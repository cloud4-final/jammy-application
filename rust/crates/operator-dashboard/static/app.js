"use strict";

const byId = id => document.getElementById(id);
const view = byId("view");
const title = byId("title");
const crumb = byId("crumb");
const loadStatus = byId("load-status");
const freshness = byId("freshness");
const plantTools = byId("plant-tools");
const plantCount = byId("plant-count");
const dialog = byId("draft");
const form = byId("instruction-form");
const fields = byId("draft-fields");
const review = byId("draft-review");
const closeDraft = byId("close-draft");
const submitResult = byId("submit-result");
const submitButton = form.querySelector('[type="submit"]');
const menu = document.querySelectorAll(".side .item");
const freshnessText = byId("freshness-text");

const states = {
  accepted: "접수", dispatching: "전송 중", dispatched: "배정 완료",
  partially_dispatched: "일부 배정", expired: "만료",
  pending: "전송 대기", acked: "ACK 완료", stale_epoch: "lease epoch 만료",
  timeout: "무응답", error: "오류", not_met: "미이행", no_data: "계량 없음", met: "이행",
};
const abnormal = {
  no_telemetry: "최신 계량 없음", over_capacity: "설비 용량 초과",
  drop: "출력 급락", command_failed: "최근 지시 실패",
  active_curtailment: "선행 지시 이행 중",
};
const reasons = {
  excluded: "보류 · 이상 상태로 제외", not_reached: "보류 · 순번 도달 전에 목표 충족",
  no_allocation: "배분 없음 (출력 0 또는 대상 아님)", not_targeted: "지시 대상 아님",
  awaiting_allocation: "보류 · 배분 대기", pending: "보류 · 전송 대기",
  stale_epoch: "미이행 · lease epoch 만료로 거부", timeout: "미이행 · 발전소 무응답",
  error: "미이행 · 발전소 오류", not_met: "미이행 · 관측 감축량 부족",
  no_data: "미이행 · 계량 없음", awaiting_compliance: "ACK 완료, 판정 대기", met: "이행",
};
const rejections = {
  invalid_submission_time: "종료 시각이 지났거나 15분을 넘었습니다. 시각을 다시 확인하세요.",
  invalid_basis: "대상 발전소의 최신 계량을 확인할 수 없습니다. 대상과 계량 상태를 확인하세요.",
  upstream_unavailable: "지시 접수 서비스에 연결할 수 없습니다. 같은 내용으로 다시 전송할 수 있습니다.",
};
const modes = {ranking: "순번표", proportional: "비례"};
const incidentDetails = {
  window_mean: ["5분 평균", "kW"], last_mean: ["마지막 1분 평균", "kW"], ratio: ["급락 기준 비율", ""],
  power_kw: ["최대 출력", "kW"], capacity_kw: ["설비 용량", "kW"],
};
const kinds = {
  accepted: "idle", pending: "idle", dispatching: "run",
  dispatched: "ok", acked: "ok", met: "ok",
  partially_dispatched: "warn", no_data: "warn",
  expired: "bad", stale_epoch: "bad", timeout: "bad", error: "bad", not_met: "bad",
};
const sections = {"/": 0, instructions: 1, plants: 2, incidents: 3};
const narrow = "(max-width: 760px)";
const minute = 60_000;
const submitLimit = 15 * minute;

const clock = new Intl.DateTimeFormat("ko-KR", {hour: "2-digit", minute: "2-digit", hourCycle: "h23"});
const amount = new Intl.NumberFormat("ko-KR", {maximumFractionDigits: 3});
const whole = new Intl.NumberFormat("ko-KR", {maximumFractionDigits: 0});
const today = new Intl.DateTimeFormat("ko-KR", {year: "numeric", month: "2-digit", day: "2-digit", weekday: "short"});
let draftId;
let draftBody;
let retry;
let activeRequest;
let rendered;
let plantPageNumber = 0;
let chartTableOpen = false;

function element(tag, content, className) {
  const node = document.createElement(tag);
  if (content instanceof Node) node.append(content);
  else if (content != null) node.textContent = content;
  if (className) node.className = className;
  return node;
}

function shape(tag, attributes, text) {
  const node = document.createElementNS(document.querySelector("#svg").content.firstElementChild.namespaceURI, tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  if (text != null) node.textContent = text;
  return node;
}

function pad(value) {
  return String(value).padStart(2, "0");
}

function day(date) {
  const year = date.getFullYear() === new Date().getFullYear() ? "" : `${date.getFullYear()}-`;
  return `${year}${pad(date.getMonth() + 1)}-${pad(date.getDate())}`;
}

function clockTime(date) {
  return [date.getHours(), date.getMinutes(), date.getSeconds()].map(pad).join(":");
}

function time(value) {
  if (!value) return "—";
  const date = new Date(value);
  return `${day(date)} ${clockTime(date)}`;
}

function rounded(value) {
  return value == null ? "—" : whole.format(Number(value));
}

function interval(row) {
  const until = new Date(row.valid_until);
  const sameDay = day(new Date(row.valid_from)) === day(until);
  return `${time(row.valid_from)} ~\u00a0${sameDay ? clockTime(until) : time(row.valid_until)}`;
}

function shortInterval(row) {
  const from = new Date(row.valid_from);
  const until = new Date(row.valid_until);
  const end = day(from) === day(until) ? "" : `${day(until)} `;
  return `${day(from)} ${clock.format(from)} ~\u00a0${end}${clock.format(until)}`;
}

function number(value) {
  if (value == null) return "—";
  const [whole, fraction] = String(value).split(".");
  const grouped = whole.replace(/\B(?=(\d{3})+$)/g, ",");
  return fraction == null ? grouped : `${grouped}.${fraction}`;
}

function power(value) {
  return value == null ? "—" : `${number(value)} kW`;
}

function label(values, code) {
  return code ? (Object.hasOwn(values, code) ? values[code] : code) : "—";
}

function indicator(kind, text, code) {
  const node = element("span", text, `state ${kind}`);
  if (code) node.title = code;
  return node;
}

function state(code) {
  return code ? indicator(kinds[code] ?? "idle", label(states, code), code) : "—";
}

function abnormalList(codes) {
  if (!codes.length) return "—";
  const list = element("span", null, "states");
  list.append(...codes.map(code => indicator(severe.has(code) ? "bad" : "warn", label(abnormal, code), code)));
  return list;
}

function link(text, hash) {
  const anchor = element("a", text);
  anchor.href = hash;
  anchor.title = text;
  return anchor;
}

function instructionLink(id) {
  return link(id, `#/instructions/${encodeURIComponent(id)}`);
}

function plantLink(asset, instruction, text = asset) {
  const query = instruction == null ? "" : `?${new URLSearchParams({instruction_id: instruction})}`;
  return link(text, `#/plants/${encodeURIComponent(asset)}${query}`);
}

function panel(heading, aside, ...children) {
  const node = element("section", null, "panel");
  const header = element("header");
  header.append(element("h2", heading));
  if (aside) header.append(aside instanceof Node ? aside : element("p", aside));
  node.append(header, ...children);
  return node;
}

function empty(text) {
  return element("p", text, "empty");
}

function table(name, columns, rows, emptyText) {
  if (!rows.length) return empty(emptyText);
  const wrapper = element("div", null, "table-wrap");
  wrapper.tabIndex = 0;
  wrapper.setAttribute("role", "region");
  wrapper.setAttribute("aria-label", name);
  const grid = element("table");
  const head = grid.createTHead().insertRow();
  for (const [text, className] of columns) {
    const cell = element("th", text, className);
    cell.scope = "col";
    head.append(cell);
  }
  const body = grid.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    values.forEach((value, index) => {
      const cell = row.insertCell();
      cell.className = columns[index][1] ?? "";
      cell.dataset.label = columns[index][0];
      if (value === "—") cell.classList.add("none");
      cell.append(value ?? "—");
    });
  }
  wrapper.append(grid);
  return wrapper;
}

function strip(entries, className = "") {
  const list = element("dl", null, `strip ${className}`);
  for (const [name, value, unit] of entries) {
    const item = element("div");
    const data = element("dd", value);
    if (value === 0) data.className = "zero";
    if (unit) data.append(element("small", unit));
    item.append(element("dt", name), data);
    list.append(item);
  }
  return list;
}

function counts(values, names) {
  return strip(Object.keys(names).filter(code => Object.hasOwn(values, code))
    .map(code => [names[code], values[code]]), "counts");
}

function incidentText(details) {
  const order = Object.keys(incidentDetails);
  return Object.entries(details).sort(([a], [b]) => order.indexOf(a) - order.indexOf(b)).map(([key, value]) => {
    const [name, unit] = incidentDetails[key] ?? [key, ""];
    const text = typeof value === "number" ? amount.format(value) : JSON.stringify(value);
    return `${name} ${text}${unit && ` ${unit}`}`;
  }).join(" · ") || "—";
}

const severe = new Set(["no_telemetry", "command_failed"]);

function summary(overview, instructions, ranking, basis) {
  const output = Number(overview.total_power_kw);
  const capacity = ranking.reduce((sum, row) => sum + Number(row.capacity_kw), 0);
  const now = Date.now();
  const active = instructions.filter(row => !["expired", "accepted"].includes(row.status)
    && Date.parse(row.valid_from) <= now && now < Date.parse(row.valid_until));
  const received = Object.values(overview.instruction_counts).reduce((sum, count) => sum + count, 0);
  const abnormalCount = overview.abnormal_count
    ? link(`${rounded(overview.abnormal_count)}개소`, "#/plants?abnormal=1") : "0개소";
  const total = element("p", basis ? rounded(output) : "—", "total");
  if (basis) total.append(element("small", "kW"));
  const rows = element("dl", null, "rows");
  for (const [name, value, className] of [
    ["설비 용량", capacity ? `${rounded(capacity)} kW` : "—"],
    ["이용률", basis && capacity ? `${(output / capacity * 100).toFixed(1)}%` : "—"],
    ["등록 발전소", `${rounded(overview.plant_count)}개소`],
    ["정상", `${rounded(overview.normal_count)}개소`],
    ["이상", abnormalCount, overview.abnormal_count ? "alert" : ""],
    ["적용 중인 지시", `${active.length}건`],
    ["24시간 접수", `${received}건`],
    ["24시간 만료", `${overview.instruction_counts.expired ?? 0}건`],
  ]) rows.append(element("dt", name), element("dd", value, className));
  const node = panel("현재 총 출력", null, total,
    element("p", basis ? `${time(basis)} 계량 기준` : "수신된 최신 계량이 없습니다", basis ? "basis" : "basis alert"), rows);
  node.classList.add("summary");
  return node;
}

function ackRate(row) {
  const target = Number(row.target_reduction_kw);
  return target ? `${(Number(row.dispatched_kw) / target * 100).toFixed(1)}%` : "—";
}

function overviewPage([overview, instructions, ranking, anomalies, trend], basis) {
  const bands = instructions.filter(row => !["expired", "accepted"].includes(row.status));
  const top = element("div", summary(overview, instructions, ranking, basis), "top");
  top.append(panel("총 출력 추이", "최근 60분 / 1분 평균 / kW", ...(trend ? outputChart(trend, {
    bands, fleet: true, height: 318, width: view.clientWidth - (window.innerWidth > 1000 ? 292 : 0) - 26,
    note: point => `${rounded(point.plant_count)}개소 집계`,
  }) : [empty("추이를 불러오지 못했습니다. 자동으로 다시 시도합니다.")])));
  const recent = panel("감축 지시", link("전체 보기", "#/instructions"), table("감축 지시",
    [["지시 ID", "id"], ["상태"], ["적용 구간"], ["배분 방식", "minor"], ["목표 (kW)", "num"], ["ACK 감축량 (kW)", "num"],
      ["목표 대비", "num"], ["관측 감축량 (kW)", "num"], ["접수 시각", "minor"]],
    instructions.slice(0, 8).map(row => [
      instructionLink(row.instruction_id), state(row.status), shortInterval(row), label(modes, row.allocation_mode),
      number(row.target_reduction_kw), number(row.dispatched_kw), ackRate(row),
      number(row.observed_reduction_kw), time(row.received_at),
    ]), "접수된 지시가 없습니다."));
  const troubled = ranking.filter(row => row.abnormal.length);
  const plants = panel("이상 발전소", troubled.length ? link(`전체 ${troubled.length}개소`, "#/plants?abnormal=1") : null,
    table("이상 발전소", [["발전소", "id"], ["사유", "wrap"], ["현재 출력 (kW)", "num"], ["설비 용량 (kW)", "num"]],
      troubled.slice(0, 6).map(row => [
        plantLink(row.asset_id), abnormalList(row.abnormal), number(row.current_power_kw), number(row.capacity_kw),
      ]), "이상 상태인 발전소가 없습니다."));
  const incidents = panel("최근 60분 사건", anomalies.length ? link(`전체 ${anomalies.length}건`, "#/incidents") : null,
    table("최근 60분 사건", [["종료"], ["발전소", "id"], ["유형"], ["측정값", "wrap"]],
      anomalies.slice(0, 6).map(row => [
        clock.format(new Date(row.window_end)), plantLink(row.routing_key), label(abnormal, row.kind), incidentText(row.details),
      ]), "최근 60분 동안 발생한 사건이 없습니다."));
  const halves = element("div", plants, "halves");
  halves.append(incidents);
  return [top, recent, halves];
}

function instructionsPage([instructions]) {
  return [panel("지시 목록", "최근 접수 순, 최대 50건", table("감축 지시",
    [["지시 ID", "id"], ["상태"], ["배분 방식", "minor"], ["목표 (kW)", "num"], ["ACK 감축량 (kW)", "num"],
      ["관측 감축량 (kW)", "num"], ["적용 구간"], ["접수 시각", "minor"]],
    instructions.map(row => [
      instructionLink(row.instruction_id), state(row.status), label(modes, row.allocation_mode),
      number(row.target_reduction_kw), number(row.dispatched_kw), number(row.observed_reduction_kw),
      interval(row), time(row.received_at),
    ]), "접수된 지시가 없습니다."))];
}

function plantsPage([ranking]) {
  const text = plantTools.elements.text.value.trim().toLowerCase();
  const onlyAbnormal = plantTools.elements.abnormal.checked;
  const rows = ranking.filter(row => (!onlyAbnormal || row.abnormal.length)
    && (row.asset_id.toLowerCase().includes(text) || row.tenant_id.toLowerCase().includes(text)));
  const plantsPerPage = window.matchMedia(narrow).matches ? 20 : 50;
  const pages = Math.max(1, Math.ceil(rows.length / plantsPerPage));
  plantPageNumber = Math.min(plantPageNumber, pages - 1);
  const first = plantPageNumber * plantsPerPage;
  const summary = `전체 ${ranking.length}개소 중 ${rows.length}개소`;
  if (plantCount.textContent !== summary) plantCount.textContent = summary;
  const grid = table("발전소 순번표",
    [["발전소", "id"], ["순번", "num"], ["사업자"], ["현재 출력 (kW)", "num"], ["설비 용량 (kW)", "num"],
      ["누적 감축량 (kW)", "num"], ["이상 사유", "wrap"], ["마지막 감축 라운드"], ["마지막 ACK", "minor"], ["갱신 시각", "minor"]],
    rows.slice(first, first + plantsPerPage).map(row => [
      plantLink(row.asset_id), row.rank_order, row.tenant_id,
      number(row.current_power_kw), number(row.capacity_kw), number(row.cumulative_reduction_kw), abnormalList(row.abnormal),
      time(row.last_curtailed_round_at), time(row.last_acked_at), time(row.updated_at),
    ]), ranking.length ? "조건에 맞는 발전소가 없습니다." : "저장된 순번표가 없습니다.");
  const node = element("section", grid, "panel");
  if (pages > 1) {
    const pager = element("div", null, "pager");
    const turn = (name, step, disabled) => {
      const button = element("button", name, "secondary");
      button.type = "button";
      button.disabled = disabled;
      button.addEventListener("click", () => { plantPageNumber += step; render(); });
      return button;
    };
    pager.append(`${first + 1}–${Math.min(first + plantsPerPage, rows.length)} / ${rows.length}`,
      turn("이전", -1, plantPageNumber === 0), turn("다음", 1, plantPageNumber === pages - 1));
    node.append(pager);
  }
  return [node];
}

function incidentsPage([overview, anomalies]) {
  return [
    panel("현재 이상 상태", "발전소 수, 사유가 여러 개면 중복 집계", counts(overview.abnormal_counts, abnormal)),
    panel("최근 60분 사건", `${anomalies.length}건`, table("최근 60분 사건",
      [["발전소", "id"], ["유형"], ["시작"], ["종료"], ["측정값", "wrap"]],
      anomalies.map(row => [
        plantLink(row.routing_key), indicator("warn", label(abnormal, row.kind), row.kind), time(row.window_start),
        time(row.window_end), incidentText(row.details),
      ]), "최근 60분 동안 발생한 사건이 없습니다.")),
  ];
}

const commandColumns = [["배정량 (kW)", "num"], ["전송 상태"], ["전송 시각"], ["ACK 시각"],
  ["기대 감축량 (kW)", "num"], ["관측 감축량 (kW)", "num"], ["판정"]];

function commandValues(row) {
  return [
    number(row.reduction_kw), state(row.status), time(row.sent_at), time(row.acked_at),
    number(row.expected_kw), number(row.observed_reduction_kw), state(row.verdict),
  ];
}

function reductionBars(row) {
  const entries = [["목표", row.target_reduction_kw, "#9aa1ab"], ["ACK 감축량", row.dispatched_kw, "#2b5797"],
    ["관측 감축량", row.observed_reduction_kw, "#2b5797"]];
  const largest = Math.max(...entries.map(([, value]) => Number(value)));
  const target = Number(row.target_reduction_kw);
  const bars = element("div", null, "bars");
  for (const [name, value, fill] of entries) {
    const bar = shape("svg", {"aria-hidden": "true"});
    const share = largest > 0 ? Math.max(0, Number(value)) / largest * 100 : 0;
    bar.append(shape("rect", {width: `${share}%`, height: 12, fill}));
    const ratio = value == null || !target ? "—" : `${(Number(value) / target * 100).toFixed(1)}%`;
    bars.append(element("span", name), bar, element("b", power(value)), element("i", ratio));
  }
  return bars;
}

function verdictSummary(commands) {
  const names = [["met", "이행"], ["not_met", "미이행"], ["no_data", "계량 없음"], [null, "판정 없음"]];
  return [`${commands.length}개소`, ...names.map(([code, name]) => [name, commands.filter(row => row.verdict === code).length])
    .filter(([, count]) => count).map(([name, count]) => `${name} ${count}`)].join(" · ");
}

function instructionPage([row]) {
  return [
    element("section", strip([
      ["상태", state(row.status)], ["배분 방식", label(modes, row.allocation_mode)],
      ["적용 구간", interval(row)], ["접수 시각", time(row.received_at)],
    ]), "panel"),
    panel("목표 대비 감축량", null, reductionBars(row)),
    panel("발전소별 전송 및 이행", row.commands.length ? verdictSummary(row.commands) : null, table("발전소별 전송 및 이행",
      [["발전소", "id"], ...commandColumns],
      row.commands.map(command => [plantLink(command.asset_id, row.instruction_id), ...commandValues(command)]),
      "아직 전송된 명령이 없습니다.")),
    panel("배분에서 제외된 발전소", row.allocation_exclusions.length ? `${row.allocation_exclusions.length}개소` : null,
      table("배분에서 제외된 발전소", [["발전소", "id"], ["보류 사유", "wrap"]],
        row.allocation_exclusions.map(exclusion => [
          plantLink(exclusion.asset_id, row.instruction_id), abnormalList(exclusion.reasons),
        ]), "제외된 발전소가 없습니다.")),
  ];
}

function niceStep(range, target) {
  const base = 10 ** Math.floor(Math.log10(range / target));
  return [1, 2, 5, 10].map(factor => factor * base).find(step => range / step <= target);
}

function outputChart(series, {measurement, bands = [], fleet, note, height = 260, width: available} = {}) {
  const points = series.filter(point => point.power_kw != null)
    .map(point => ({at: Date.parse(point.minute), kw: Number(point.power_kw), text: fleet ? `${rounded(point.power_kw)} kW` : power(point.power_kw), note: note?.(point)}));
  if (!points.length) return [empty("해당 구간의 계량이 없습니다.")];
  const width = Math.max(280, available ?? view.clientWidth - 26);
  const left = 60, right = width - 12, top = 24, bottom = height - 28;
  const first = points[0].at;
  const span = points.at(-1).at - first || minute;
  const peak = Math.max(...points.map(point => point.kw)) || 1;
  const step = niceStep(peak, 4);
  const ceiling = Math.ceil(peak / step) * step;
  const x = at => left + (right - left) * (at - first) / span;
  const y = kw => bottom - (bottom - top) * kw / ceiling;
  const svg = shape("svg", {viewBox: `0 0 ${width} ${height}`, height, tabindex: 0, role: "img",
    "aria-label": `분 단위 평균 출력 그래프. 최대 ${amount.format(peak)} kW. 좌우 화살표로 분별 값을 볼 수 있습니다.`});

  let labelled = -Infinity;
  for (const command of bands.toSorted((a, b) => Date.parse(a.valid_from) - Date.parse(b.valid_from))) {
    const from = Math.max(left, x(Date.parse(command.valid_from)));
    const until = Math.min(right, x(Date.parse(command.valid_until)));
    if (until > from) {
      svg.append(shape("rect", {class: "band", x: from, y: top, width: until - from, height: bottom - top}));
      if (from >= labelled) {
        const position = Math.min(from + 6, right - 84);
        svg.append(shape("text", {x: position, y: top - 8}, "감축 적용 구간"));
        labelled = position + 96;
      }
    }
  }
  for (let value = 0; value <= ceiling + step / 2; value += step) {
    svg.append(shape("path", {class: value ? "grid" : "axis", d: `M${left} ${y(value)}H${right}`}),
      shape("text", {x: left - 8, y: y(value) + 4, "text-anchor": "end"}, amount.format(value)));
  }
  const spacing = [1, 2, 5, 10, 15, 30, 60, 120, 240, 480, 1440]
    .find(size => span / (size * minute) <= width / 80) * minute || span;
  for (let at = Math.ceil(first / spacing) * spacing; at <= first + span; at += spacing) {
    svg.append(shape("text", {x: Math.min(x(at), right - 14), y: bottom + 20, "text-anchor": "middle"}, clock.format(at)));
  }

  let path = "";
  points.forEach((point, index) => {
    const joined = index && point.at - points[index - 1].at <= 1.5 * minute;
    path += `${joined ? "L" : "M"}${x(point.at).toFixed(1)} ${y(point.kw).toFixed(1)}`;
    const next = points[index + 1];
    const last = !next || next.at - point.at > 1.5 * minute;
    if (!joined && last) {
      svg.append(shape("circle", {class: "dot", cx: x(point.at), cy: y(point.kw), r: 4}));
    }
  });
  svg.append(shape("path", {class: "line", d: path}));
  if (measurement) {
    for (const [name, at, kw] of [["기준", measurement.baseline_at, measurement.baseline_power_kw],
      ["관측", measurement.observed_at, measurement.observed_power_kw]]) {
      const position = x(Date.parse(at));
      if (kw == null || position < left || position > right) continue;
      const anchor = position > right - 120 ? "end" : "start";
      const above = name === "기준";
      svg.append(shape("circle", {class: "mark", cx: position, cy: y(Number(kw)), r: 5}),
        shape("text", {class: "mark-label", x: position + (anchor === "end" ? -10 : 10), y: y(Number(kw)) + (above ? -12 : 20), "text-anchor": anchor},
          `${name} ${number(kw)}`));
    }
  }

  const cross = shape("path", {class: "cross"});
  const dot = shape("circle", {class: "dot", r: 5});
  const tip = element("div", null, "tip");
  cross.style.display = dot.style.display = "none";
  tip.hidden = true;
  svg.append(cross, dot);
  let selected = points.length - 1;
  const show = index => {
    selected = Math.max(0, Math.min(points.length - 1, index));
    const point = points[selected];
    cross.setAttribute("d", `M${x(point.at)} ${top}V${bottom}`);
    dot.setAttribute("cx", x(point.at));
    dot.setAttribute("cy", y(point.kw));
    cross.style.display = dot.style.display = "";
    tip.replaceChildren(element("b", point.text), [clock.format(point.at), point.note].filter(Boolean).join(" · "));
    tip.hidden = false;
    const offset = x(point.at) + 16;
    tip.style.left = `${offset + 12 + tip.offsetWidth > width ? offset - 12 - tip.offsetWidth : offset + 12}px`;
  };
  const hide = () => {
    cross.style.display = dot.style.display = "none";
    tip.hidden = true;
  };
  svg.addEventListener("pointermove", event => {
    const at = first + (event.clientX - svg.getBoundingClientRect().left - left) / (right - left) * span;
    let nearest = 0;
    points.forEach((point, index) => {
      if (Math.abs(point.at - at) < Math.abs(points[nearest].at - at)) nearest = index;
    });
    show(nearest);
  });
  svg.addEventListener("pointerleave", hide);
  svg.addEventListener("blur", hide);
  svg.addEventListener("keydown", event => {
    const move = {ArrowLeft: -1, ArrowRight: 1}[event.key];
    if (!move) return;
    event.preventDefault();
    show(tip.hidden ? selected : selected + move);
  });
  const chart = element("div", svg, "chart");
  chart.append(tip);

  const values = element("details");
  values.open = chartTableOpen;
  values.addEventListener("toggle", () => { chartTableOpen = values.open; });
  values.append(element("summary", "수치 보기"), table("분별 평균 출력", [["시각"], ["평균 출력 (kW)", "num"]],
    series.map(point => [time(point.minute), number(point.power_kw)]), ""));
  return [chart, values];
}

function reasonState(reason) {
  const kind = reason.code === "met" ? "ok" : label(reasons, reason.code).startsWith("미이행") ? "bad" : "idle";
  const node = element("p", indicator(kind, label(reasons, reason.code), reason.code), "verdict states");
  if (reason.reasons) node.append(abnormalList(reason.reasons));
  return node;
}

function plantPage([row]) {
  const {ranking, measurement} = row;
  const page = [element("section", strip([
    ["현재 출력", power(row.current_power_kw)], ["설비 용량", power(row.capacity_kw)], ["사업자", row.tenant_id],
    ...(ranking ? [
      ["감축 순번", ranking.rank_order ?? "—"], ["누적 감축량", power(ranking.cumulative_reduction_kw)],
      ["마지막 ACK", time(ranking.last_acked_at)], ["이상 사유", abnormalList(ranking.abnormal)],
    ] : [["감축 순번", "순번표에 없음"]]),
  ]), "panel")];
  if (measurement) {
    const command = row.commands.find(item => item.instruction_id === measurement.instruction_id);
    page.push(
      panel("지시 이행 결과", instructionLink(measurement.instruction_id), reasonState(row.reason), strip([
        ["기준 출력", power(measurement.baseline_power_kw)], ["기준 시각", time(measurement.baseline_at)],
        ["관측 출력", power(measurement.observed_power_kw)], ["관측 시각", time(measurement.observed_at)],
      ])),
      panel("지시 전후 출력", "분 단위 평균, kW", ...outputChart(row.series, {measurement, bands: command ? [command] : []})),
    );
  } else {
    page.push(panel("최근 60분 출력", "분 단위 평균, kW", ...outputChart(row.series)));
  }
  page.push(panel("지시 이력", "최근 50건까지", table("지시 이력",
    [["지시 ID", "id"], ["적용 구간"], ...commandColumns, ["그래프"]],
    row.commands.map(command => [
      instructionLink(command.instruction_id), shortInterval(command), ...commandValues(command),
      plantLink(row.asset_id, command.instruction_id, "보기"),
    ]), "이 발전소에 전송된 지시가 없습니다.")));
  return page;
}

function currentRoute() {
  const [path, query] = (location.hash.slice(1) || "/").split("?", 2);
  const [, group, id] = path.match(/^\/(instructions|plants)\/(.*)$/) ?? [];
  if (group) {
    const name = decodeURIComponent(id);
    return group === "instructions"
      ? {section: group, parent: "감축 지시", title: name, reads: [`/api${path}`], page: instructionPage}
      : {section: group, parent: "발전소", title: name, reads: [`/api${path}${query ? `?${query}` : ""}`], page: plantPage};
  }
  return {
    "/": {section: "/", title: "운영 현황", reads: ["/api/overview", "/api/instructions", "/api/ranking", "/api/anomalies", "/api/trend"], page: overviewPage},
    "/instructions": {section: "instructions", title: "감축 지시", reads: ["/api/instructions"], page: instructionsPage},
    "/plants": {section: "plants", title: "발전소", reads: ["/api/ranking"], page: plantsPage, tools: true},
    "/incidents": {section: "incidents", title: "이상 사건", reads: ["/api/overview", "/api/anomalies"], page: incidentsPage},
  }[path] ?? {title: "화면을 찾을 수 없습니다", reads: [], page: () => [empty("주소를 확인하거나 메뉴에서 화면을 선택하세요.")]};
}

async function read(path, signal) {
  const response = await fetch(path, {signal});
  if (response.status === 404) throw Object.assign(new Error("요청한 항목을 찾을 수 없습니다. ID를 확인하세요."), {missing: true});
  if (!response.ok) throw new Error(`데이터를 불러오지 못했습니다 (${response.status}). 자동으로 다시 시도합니다.`);
  return {data: await response.json(), basis: response.headers.get("X-Jammy-As-Of")};
}

function render() {
  const focusable = "a, .table-wrap, button, summary, .chart > svg";
  const focused = [...view.querySelectorAll(focusable)].indexOf(document.activeElement);
  const scrolled = [...view.querySelectorAll(".table-wrap")].map(node => [node.scrollLeft, node.scrollTop]);
  view.replaceChildren(...rendered.route.page(rendered.data, rendered.basis));
  view.querySelectorAll(".table-wrap").forEach((node, index) => node.scrollTo(...(scrolled[index] ?? [0, 0])));
  if (focused >= 0) view.querySelectorAll(focusable)[focused]?.focus({preventScroll: true});
}

function reading() {
  const selection = window.getSelection();
  return view.querySelector(".chart > svg:hover, .chart > svg:focus")
    || (!selection.isCollapsed && view.contains(selection.anchorNode));
}

async function refresh() {
  if (activeRequest) return;
  const controller = new AbortController();
  activeRequest = controller;
  const route = currentRoute();
  try {
    const results = await Promise.all(route.reads.map(path => {
      const result = read(path, controller.signal);
      return path === "/api/trend" ? result.catch(() => ({data: null})) : result;
    }));
    if (controller.signal.aborted) return;
    const first = !rendered;
    rendered = {route, data: results.map(result => result.data), basis: results[0]?.basis};
    if (first || !reading()) render();
    title.textContent = route.title;
    loadStatus.className = "";
    loadStatus.textContent = "";
    freshnessText.textContent = `${clockTime(new Date())} 조회`;
    freshness.className = "";
  } catch (error) {
    if (controller.signal.aborted) return;
    if (error.missing && route.parent) {
      if (loadStatus.className === "failed missing") return;
      loadStatus.className = "failed missing";
      title.textContent = `${route.parent} 조회 결과 없음`;
      loadStatus.replaceChildren(`ID "${route.title}"에 해당하는 항목이 없습니다. `, link(`${route.parent} 목록으로 이동`, `#/${route.section}`));
      return;
    }
    loadStatus.className = "failed";
    loadStatus.textContent = error instanceof TypeError ? "서버에 연결할 수 없습니다. 자동으로 다시 시도합니다." : error.message;
    if (freshnessText.textContent) {
      freshness.className = "stale";
      freshnessText.textContent = `연결 끊김 (마지막 ${freshnessText.textContent.replace("연결 끊김 (마지막 ", "").replace(")", "")})`;
    }
  } finally {
    if (activeRequest === controller) activeRequest = null;
  }
}

function showClock() {
  const now = new Date();
  byId("now").textContent = `${today.format(now)} ${clockTime(now)}`;
}

function changePage() {
  activeRequest?.abort();
  activeRequest = null;
  rendered = null;
  const route = currentRoute();
  title.textContent = route.title;
  document.title = `${route.title} | JAMMY 운영 포털`;
  crumb.hidden = !route.parent;
  crumb.replaceChildren(...(route.parent ? [link(route.parent, `#/${route.section}`)] : []));
  menu.forEach((item, index) => {
    if (index === sections[route.section]) item.setAttribute("aria-current", route.parent ? "true" : "page");
    else item.removeAttribute("aria-current");
  });
  plantTools.hidden = !route.tools;
  if (route.tools) plantTools.elements.abnormal.checked = location.hash.endsWith("?abnormal=1");
  view.replaceChildren();
  loadStatus.className = "";
  loadStatus.textContent = "불러오는 중…";
  void refresh();
}

function localMinute(date) {
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function editDraft() {
  fields.hidden = false;
  fields.disabled = false;
  review.hidden = true;
  submitButton.hidden = false;
  submitButton.textContent = "내용 확인";
  closeDraft.textContent = "취소";
  byId("draft-title").textContent = "감축 지시 입력";
}

function report(text, className = "") {
  submitResult.className = className;
  submitResult.replaceChildren(...[text].flat());
}

async function reviewDraft() {
  const [units, fraction = ""] = form.elements.target.value.split(".");
  const target = `${units}.${fraction.padEnd(3, "0")}`;
  const start = new Date(form.elements.start.value);
  const end = new Date(form.elements.end.value);
  if (target === "0.000" || !(end > start)) {
    report("목표는 0보다 커야 하며 종료 시각은 시작 시각보다 늦어야 합니다.");
    return;
  }
  const routing = form.elements.routing.value.split(",").map(value => value.trim()).filter(Boolean);
  const input = JSON.stringify([target, start, end, routing]);
  if (retry?.input !== input) {
    if (end <= Date.now() || end - Date.now() > submitLimit) {
      report("종료 시각을 현재 시각부터 15분 이내로 입력하세요.");
      return;
    }
    submitButton.disabled = true;
    closeDraft.disabled = true;
    report("계량 근거를 확인하는 중…", "busy");
    let basis;
    try {
      ({basis} = await read("/api/overview"));
    } catch {
      basis = null;
    }
    submitButton.disabled = false;
    closeDraft.disabled = false;
    if (!basis) {
      report("최신 계량을 확인할 수 없어 지시를 만들 수 없습니다. 잠시 뒤 다시 시도하세요.");
      return;
    }
    draftBody = {input, basis, body: JSON.stringify({
      instruction_id: draftId, target_reduction_kw: target,
      basis_as_of: basis, valid_from: start.toISOString(), valid_until: end.toISOString(),
      ...(routing.length ? {routing_keys: routing} : {}),
    })};
  } else {
    draftBody = retry;
  }
  review.replaceChildren();
  for (const [name, value] of [["목표 감축량", power(target)],
    ["적용 구간", interval({valid_from: start, valid_until: end})],
    ["대상 발전소", routing.length ? routing.join(", ") : "전체 발전소"],
    ["계량 근거 시각", time(draftBody.basis)]]) {
    review.append(element("dt", name), element("dd", value));
  }
  report("");
  fields.hidden = true;
  fields.disabled = true;
  review.hidden = false;
  submitButton.textContent = "지시 전송";
  closeDraft.textContent = "수정";
  byId("draft-title").textContent = "지시 내용 확인";
}

async function sendDraft() {
  retry = draftBody;
  submitButton.disabled = true;
  closeDraft.disabled = true;
  report("전송 중…", "busy");
  try {
    const response = await fetch("/api/instructions", {
      method: "POST", headers: {"Content-Type": "application/json"}, body: draftBody.body,
    });
    const receipt = await response.json();
    if (response.ok) {
      const result = response.status === 200 ? "이미 접수된 지시입니다" : "지시를 접수했습니다";
      report([`${label(states, receipt.status)} · ${time(receipt.received_at)} · `,
        link("지시 상세 보기", `#/instructions/${encodeURIComponent(receipt.instruction_id)}`)], "sent");
      byId("draft-title").textContent = result;
      submitButton.hidden = true;
      closeDraft.textContent = "닫기";
      void refresh();
    } else {
      if (response.status < 500) {
        retry = undefined;
        editDraft();
      }
      report(`${rejections[receipt.type?.split("/").at(-1)] ?? receipt.title ?? "전송 실패"} (${response.status})`);
    }
  } catch {
    report("전송 결과를 확인할 수 없습니다. 같은 내용으로 다시 전송할 수 있습니다.");
  } finally {
    submitButton.disabled = false;
    closeDraft.disabled = false;
  }
}

byId("open-draft").addEventListener("click", () => {
  if (closeDraft.disabled) {
    dialog.showModal();
    return;
  }
  draftId = crypto.randomUUID();
  retry = undefined;
  form.reset();
  const start = new Date(Math.ceil(Date.now() / minute) * minute);
  form.elements.start.value = localMinute(start);
  form.elements.end.value = localMinute(new Date(start.getTime() + 10 * minute));
  byId("draft-id").textContent = draftId;
  report("");
  editDraft();
  dialog.showModal();
  form.elements.target.focus();
});

closeDraft.addEventListener("click", () => {
  if (fields.hidden && !submitButton.hidden) {
    report("");
    editDraft();
  } else {
    dialog.close();
  }
});

dialog.addEventListener("cancel", event => {
  if (closeDraft.disabled) event.preventDefault();
});

form.addEventListener("submit", event => {
  event.preventDefault();
  if (fields.hidden) void sendDraft();
  else void reviewDraft();
});

plantTools.addEventListener("submit", event => event.preventDefault());
plantTools.addEventListener("input", () => {
  plantPageNumber = 0;
  if (rendered) render();
});

byId("skip").addEventListener("click", event => {
  event.preventDefault();
  title.focus();
});

window.addEventListener("hashchange", () => {
  if (dialog.open && !closeDraft.disabled) dialog.close();
  changePage();
  window.scrollTo(0, 0);
  title.focus({preventScroll: true});
});
window.addEventListener("resize", () => {
  if (rendered) render();
});
window.setInterval(() => { if (!document.hidden) refresh(); }, 2_000);
window.setInterval(showClock, 1_000);
document.addEventListener("visibilitychange", () => { if (!document.hidden) refresh(); });
showClock();
changePage();

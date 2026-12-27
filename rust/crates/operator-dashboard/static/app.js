"use strict";

const byId = id => document.getElementById(id);
const view = byId("view");
const title = byId("title");
const crumb = byId("crumb");
const copyId = byId("copy-id");
const loadStatus = byId("load-status");
const freshness = byId("freshness");
const plantTools = byId("plant-tools");
const plantCount = byId("plant-count");
const instructionTools = byId("instruction-tools");
const instructionCount = byId("instruction-count");
const auditTools = byId("audit-tools");
const page = byId("page");
const places = byId("places");
const csv = byId("csv");
const shell = byId("shell");
const find = byId("find");
const found = byId("found");
const themeToggle = byId("theme-toggle");
const draft = byId("draft");
const form = byId("instruction-form");
const fields = byId("draft-fields");
const review = byId("draft-review");
const closeDraft = byId("close-draft");
const submitResult = byId("submit-result");
const submitButton = form.querySelector('[type="submit"]');
const menu = document.querySelectorAll(".side .nav");
const freshnessText = byId("freshness-text");
const schedulingPage = location.pathname === "/flex-schedules";
const lineagePage = location.pathname === "/settlement-lineage";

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
  accepted: "mute", pending: "mute", dispatching: "info",
  dispatched: "ok", acked: "ok", met: "ok",
  partially_dispatched: "warn", no_data: "warn",
  expired: "bad", stale_epoch: "bad", timeout: "bad", error: "bad", not_met: "bad",
};
const brieflyAbnormal = {
  no_telemetry: "계량 없음", command_failed: "지시 실패", drop: "출력 급락",
  over_capacity: "용량 초과", active_curtailment: "지시 이행 중",
};
const narrow = "(max-width: 600px)";
const minute = 60_000;
const crowd = 300;
const submitLimit = 15 * minute;
const lateAfter = 3 * minute;

const clock = new Intl.DateTimeFormat("ko-KR", {hour: "2-digit", minute: "2-digit", hourCycle: "h23"});
const amount = new Intl.NumberFormat("ko-KR", {maximumFractionDigits: 3});
const whole = new Intl.NumberFormat("ko-KR", {maximumFractionDigits: 0});
let draftId;
let draftBody;
let retry;
let activeRequest;
let rendered;
let plantPageNumber = 0;
let plantOrder = {key: "state", descending: false};
let highlight = () => {};
let group;
let measuredAt;
let fetchedAt;
let disconnected = false;
let signedOut = false;
let chartTableOpen = false;
let timesEdited = false;
const cached = new Map();
let resourceTab = 0;
let searchable;
let searchedAt = 0;
const dayIncidents = "/api/anomalies?minutes=1440";
const optional = new Set(["/api/trend", "/api/sites", "/api/map-resources", dayIncidents]);
const keepFor = {"/api/sites": Infinity, [dayIncidents]: minute};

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
  const year = date.getFullYear() === new Date().getFullYear() ? "" : `${date.getFullYear()}/`;
  return `${year}${pad(date.getMonth() + 1)}/${pad(date.getDate())}`;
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

function brief(value) {
  const digits = Number(value) && Math.abs(value) < 99.95 ? 1 : 0;
  return Number(value).toLocaleString("ko-KR", {minimumFractionDigits: digits, maximumFractionDigits: digits});
}

function decimals(value, digits) {
  return Number(value).toLocaleString("ko-KR", {minimumFractionDigits: digits, maximumFractionDigits: digits});
}

function compact(value) {
  if (value == null) return "—";
  const node = element("span", brief(value));
  node.title = power(value);
  return node;
}

function power(value) {
  return value == null ? "—" : `${number(value)} kW`;
}

function label(values, code) {
  return code ? (Object.hasOwn(values, code) ? values[code] : code) : "—";
}

function indicator(kind, text, code) {
  const node = element("span", text, `tag ${kind}`);
  if (code) node.title = code;
  return node;
}

function state(code) {
  return code ? indicator(kinds[code] ?? "mute", label(states, code), code) : "—";
}

function abnormalList(codes) {
  if (!codes.length) return "—";
  const list = element("span", null, "tags");
  list.append(...codes.toSorted((a, b) => severe.has(b) - severe.has(a))
    .map(code => indicator(severe.has(code) ? "bad" : "warn", label(abnormal, code), code)));
  return list;
}

function urgency(row) {
  return row.abnormal.some(code => severe.has(code)) ? 0 : row.abnormal.length ? 1 : 2;
}

function output(row) {
  if (row.abnormal.includes("no_telemetry")) return "—";
  const node = element("span", decimals(row.current_power_kw, 1));
  node.title = power(row.current_power_kw);
  return node;
}

function link(text, hash) {
  const anchor = element("a", text);
  anchor.href = hash;
  anchor.title = text;
  return anchor;
}

function instructionLink(id) {
  const text = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id) ? `${id.slice(0, 8)}…${id.slice(-4)}` : id;
  const anchor = link(text, `#/instructions/${encodeURIComponent(id)}`);
  anchor.title = id;
  return anchor;
}

function plantLink(asset, instruction, text = asset) {
  const query = instruction == null ? "" : `?${new URLSearchParams({instruction_id: instruction})}`;
  return link(text, `#/plants/${encodeURIComponent(asset)}${query}`);
}

function icon(...paths) {
  const node = shape("svg", {viewBox: "0 0 24 24", class: "icon", "aria-hidden": "true"});
  node.append(...paths.map(d => shape("path", {d})));
  return node;
}

function heading(text, aside) {
  const header = element("header", element("h2", text));
  if (aside) header.append(aside instanceof Node ? aside : element("p", aside));
  return header;
}

function panel(name, aside, ...children) {
  const node = element("section", heading(name, aside), "card");
  node.append(...children);
  if (children.length === 1 && children[0].classList?.contains("scroll")) node.classList.add("flat");
  return node;
}

function grid(className, ...children) {
  const node = element("div", null, `grid ${className}`);
  node.append(...children.filter(Boolean));
  return node;
}

function empty(text) {
  return element("p", text, "empty");
}

function table(name, columns, rows, emptyText, order) {
  if (!rows.length) return empty(emptyText);
  const wrapper = element("div", null, "scroll stack");
  wrapper.tabIndex = 0;
  wrapper.setAttribute("role", "region");
  wrapper.setAttribute("aria-label", name);
  const grid = element("table");
  const head = grid.createTHead().insertRow();
  columns.forEach(([text, className], index) => {
    const cell = element("th", order ? null : text, className);
    cell.scope = "col";
    if (order) {
      const button = element("button", text, "sort");
      button.type = "button";
      button.addEventListener("click", () => order.choose(index));
      cell.append(button);
      if (order.index === index) cell.setAttribute("aria-sort", order.descending ? "descending" : "ascending");
    }
    head.append(cell);
  });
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

function cells(entries) {
  const list = element("dl", null, "totals");
  for (const [name, value] of entries) {
    const item = element("div", element("dt", name));
    item.append(element("dd", value));
    list.append(item);
  }
  return list;
}

function incidentText(details, short) {
  const order = Object.keys(incidentDetails);
  return Object.entries(details).sort(([a], [b]) => order.indexOf(a) - order.indexOf(b)).map(([key, value]) => {
    const [name, unit] = incidentDetails[key] ?? [key, ""];
    const text = typeof value === "number" ? (short && unit ? brief(value) : unit ? decimals(value, 1) : amount.format(value)) : JSON.stringify(value);
    return `${name} ${text}${unit && ` ${unit}`}`;
  }).join(" · ") || "—";
}

const severe = new Set(["no_telemetry", "command_failed"]);

function active(instructions) {
  const now = Date.now();
  return instructions.filter(row => !["accepted", "expired"].includes(row.status)
    && Date.parse(row.valid_from) <= now && now < Date.parse(row.valid_until));
}

function sum(rows, name) {
  return rows.reduce((total, row) => total + Number(row[name]), 0);
}

function megawatts(rows) {
  return (sum(rows, "capacity_kw") / 1000).toLocaleString("ko-KR", {minimumFractionDigits: 1, maximumFractionDigits: 1});
}

function box(name, className, ...children) {
  const node = element("section", element("h3", name), `box ${className}`);
  node.append(...children.filter(Boolean));
  return node;
}

function quantity(value, unit) {
  const node = element("span", value, "quantity");
  node.append(element("small", unit));
  return node;
}

function lines(entries) {
  const list = element("dl", null, "lines");
  for (const [name, ...values] of entries) {
    const row = element("div", element("dt", name));
    row.append(...values.map(value => element("dd", value)));
    list.append(row);
  }
  return list;
}

function spark(points) {
  const [width, height] = [240, 38];
  const least = Math.min(...points);
  const range = Math.max(...points) - least || 1;
  const path = points.map((value, index) =>
    `${index ? "L" : "M"}${(index / (points.length - 1) * width).toFixed(1)} ${(height - 3 - (value - least) / range * (height - 8)).toFixed(1)}`).join("");
  const svg = shape("svg", {viewBox: `0 0 ${width} ${height}`, preserveAspectRatio: "none", class: "spark", "aria-hidden": "true"});
  svg.append(shape("path", {class: "line", d: path}));
  return svg;
}

function resourceBox(overview, ranking, trend, basis) {
  const [good, bad] = [ranking.filter(row => !row.abnormal.length), ranking.filter(row => row.abnormal.length)];
  const size = rows => quantity(ranking.length ? megawatts(rows) : "—", "MW");
  const count = value => quantity(ranking.length ? rounded(value) : "—", "곳");
  const capacity = sum(ranking, "capacity_kw");
  const share = element("p", "용량 대비 출력 ", "note");
  share.append(element("b", capacity && basis ? `${(Number(overview.total_power_kw) / capacity * 100).toFixed(1)}%` : "—"));
  const points = trend?.filter(point => point.power_kw != null).map(point => Number(point.power_kw)) ?? [];
  const head = element("p", "60분 출력 추이", "ends");
  if (points.length) head.append(element("span", `${(Math.min(...points) / 1000).toFixed(1)} ~ ${(Math.max(...points) / 1000).toFixed(1)} MW`));
  const foot = element("div", head, "foot");
  foot.append(points.length > 1 ? spark(points) : element("p", "추이 없음", "note"));
  return box("전체 자원", "", lines([
    ["등록", quantity(rounded(overview.plant_count), "곳"), size(ranking)],
    ["정상", count(good.length), size(good)], ["이상", count(bad.length), size(bad)],
  ]), share, foot);
}

function outcomes(commands) {
  const parts = {met: 0, acked: 0, waiting: 0, failed: 0};
  for (const {status, verdict} of commands) {
    if (verdict === "met") parts.met += 1;
    else if (verdict === "not_met" || ["timeout", "error", "stale_epoch"].includes(status)) parts.failed += 1;
    else if (status === "acked") parts.acked += 1;
    else parts.waiting += 1;
  }
  return [["s-ok", "이행", parts.met], ["s-ack", "ACK만 받음", parts.acked], ["s-wait", "대기", parts.waiting], ["s-bad", "실패", parts.failed]];
}

function segments(parts, withLegend) {
  const total = parts.reduce((all, [, , count]) => all + count, 0);
  const bar = element("div", null, "segments");
  for (const [className, name, count] of parts) {
    if (!count) continue;
    const part = element("i", null, className);
    part.style.flexGrow = count;
    part.title = `${name} ${count}`;
    bar.append(part);
  }
  const node = document.createDocumentFragment();
  node.append(bar);
  if (!withLegend) return node;
  const legend = element("ul", null, "keys");
  for (const [className, name, count] of parts) {
    const item = element("li", element("i", null, className));
    item.append(name, " ", element("b", total ? rounded(count) : "—"));
    legend.append(item);
  }
  node.append(legend);
  return node;
}

function outcomeRow(detail, withLegend) {
  const head = element("p", instructionLink(detail.instruction_id), "run");
  head.append(element("span", `${clock.format(new Date(detail.valid_from))} · ${rounded(detail.commands.length)}곳`));
  const node = document.createDocumentFragment();
  node.append(head, segments(outcomes(detail.commands), withLegend));
  return node;
}

function outcomeBox(overview, assigned, latest, previous) {
  const received = Object.values(overview.instruction_counts).reduce((all, count) => all + count, 0);
  const tabs = element("div", null, "tabs");
  tabs.setAttribute("role", "tablist");
  const body = element("div", null, "tab-body");
  body.id = "outcome-body";
  body.setAttribute("role", "tabpanel");
  const fill = () => {
    [...tabs.children].forEach((tab, index) => {
      tab.setAttribute("aria-selected", String(index === resourceTab));
      tab.tabIndex = index === resourceTab ? 0 : -1;
    });
    if (resourceTab) {
      const counts = overview.instruction_counts;
      body.replaceChildren(segments([
        ["s-ok", "배정 완료", counts.dispatched ?? 0], ["s-part", "일부 배정", counts.partially_dispatched ?? 0],
        ["s-ack", "전송 중", counts.dispatching ?? 0], ["s-wait", "접수", counts.accepted ?? 0], ["s-bad", "만료", counts.expired ?? 0],
      ], true));
    } else {
      body.replaceChildren(...latest ? [outcomeRow(latest, true)] : [element("p", assigned ? "이행 내역을 불러오지 못했습니다." : "배정된 지시가 없습니다.", "note")],
        ...previous ? [outcomeRow(previous)] : []);
    }
  };
  ["최근 지시", `24시간 ${rounded(received)}건`].forEach((name, index) => {
    const tab = element("button", name);
    tab.type = "button";
    tab.setAttribute("role", "tab");
    tab.setAttribute("aria-controls", "outcome-body");
    tab.addEventListener("click", () => { resourceTab = index; fill(); });
    tab.addEventListener("keydown", event => {
      if (!["ArrowLeft", "ArrowRight"].includes(event.key)) return;
      resourceTab = 1 - resourceTab;
      fill();
      tabs.children[resourceTab].focus();
    });
    tabs.append(tab);
  });
  fill();
  return box("감축 지시 이행", "", tabs, body);
}

function hourBars(incidents) {
  const [width, height] = [240, 38];
  const hours = Array(24).fill(0);
  for (const row of incidents) {
    const ago = Math.floor((Date.now() - Date.parse(row.window_end)) / (60 * minute));
    if (ago >= 0 && ago < 24) hours[23 - ago] += 1;
  }
  const most = Math.max(...hours, 4);
  const svg = shape("svg", {viewBox: `0 0 ${width} ${height}`, preserveAspectRatio: "none", class: "spark", "aria-hidden": "true"});
  hours.forEach((count, index) => {
    const size = count / most * height;
    svg.append(shape("rect", {class: "base", x: index * 10 + 1, y: 0, width: 8, height}),
      shape("rect", {class: "bar", x: index * 10 + 1, y: height - size, width: 8, height: size}));
  });
  return svg;
}

function troubleBox(overview, incidents) {
  const count = (value, hash) => {
    if (!value) return quantity("0", "곳");
    const anchor = link("", hash);
    anchor.replaceChildren(quantity(rounded(value), "곳"));
    anchor.removeAttribute("title");
    return anchor;
  };
  const foot = element("div", element("p", `24시간 사건 ${incidents ? `${rounded(incidents.length)}건` : "—"}`), "foot");
  if (incidents) {
    const ends = element("p", "24시간 전", "ends");
    ends.append(element("span", "현재"));
    foot.append(hourBars(incidents), ends);
  }
  return box("이상 사유 (중복 집계)", "trouble", lines(["no_telemetry", "command_failed", "drop", "over_capacity"].map(code =>
    [abnormal[code], count(overview.abnormal_counts[code], `#/plants?abnormal=${code}`)])), foot);
}

function resultBox(row, detail) {
  if (!row) return box("최근 지시 결과", "result", element("p", "배정된 지시가 없습니다.", "note"));
  const target = Number(row.target_reduction_kw);
  const ratio = value => (value == null || !target ? "—" : `${(Number(value) / target * 100).toFixed(1)}%`);
  const goal = element("div", element("span", "목표"), "goal");
  goal.append(quantity(rounded(target), "kW"), element("small", shortInterval(row)));
  const parts = element("dl", null, "parts");
  for (const [className, name, value] of [["info", "ACK", row.dispatched_kw], ["ok", "관측", row.observed_reduction_kw]]) {
    const line = element("div", element("dt", name, `tag ${className}`));
    line.append(element("dd", value == null ? "—" : quantity(rounded(value), "kW")), element("dd", ratio(value)));
    parts.append(line);
  }
  const about = element("div", element("p", instructionLink(row.instruction_id)), "note");
  if (detail?.instruction_id === row.instruction_id) about.append(element("p", `대상 ${rounded(detail.commands.length)}곳`));
  if (row.observed_reduction_kw != null) {
    const short = target - Number(row.observed_reduction_kw);
    about.append(element("p", short > 0 ? `목표 미달 ${rounded(short)} kW` : "목표 달성"));
  }
  return box("최근 지시 결과", "result", about, goal, parts);
}

function runningBox(instructions) {
  const running = active(instructions).sort((a, b) => Date.parse(a.valid_until) - Date.parse(b.valid_until));
  const [first] = running;
  const value = first ? link("", first && running.length === 1 ? `#/instructions/${encodeURIComponent(first.instruction_id)}` : "#/instructions") : element("span");
  value.append(quantity(rounded(running.length), "건"));
  value.className = "big";
  if (!first) {
    const waiting = instructions.filter(row => row.status === "accepted" && Date.parse(row.valid_until) > Date.now()).length;
    const ended = instructions.filter(row => !["accepted", "expired"].includes(row.status)).map(row => Date.parse(row.valid_until));
    return box("적용 중", "running", value, element("p", [`배정 대기 ${rounded(waiting)}건`,
      ended.length && `마지막 종료 ${time(new Date(Math.max(...ended)).toISOString()).slice(0, -3)}`].filter(Boolean).join(" · "), "note end"));
  }
  const [from, until] = [Date.parse(first.valid_from), Date.parse(first.valid_until)];
  const left = Math.max(0, until - Date.now());
  const elapsed = element("div", element("i"), "elapsed");
  elapsed.firstChild.style.width = `${Math.min(100, (Date.now() - from) / (until - from) * 100)}%`;
  const foot = element("p", instructionLink(first.instruction_id), "run");
  foot.append(element("span", `${clock.format(new Date(until))} 까지 · ${left < minute ? "1분 미만" : `${Math.floor(left / minute)}분 남음`}`));
  return box("적용 중", "running", value, elapsed, foot);
}

function troubledTable(ranking) {
  const troubled = ranking.filter(row => row.abnormal.length).sort((a, b) => urgency(a) - urgency(b));
  const shown = troubled.slice(0, 6);
  const node = element("section", element("h3", "이상 발전소"), "part");
  node.append(table("이상 발전소", [["발전소", "id"], ["사유"], ["출력 kW", "num"]], shown.map(row => {
    const code = row.abnormal.toSorted((a, b) => severe.has(b) - severe.has(a))[0];
    const tag = indicator(severe.has(code) ? "bad" : "warn", label(brieflyAbnormal, code) + (row.abnormal.length > 1 ? ` +${row.abnormal.length - 1}` : ""));
    tag.title = row.abnormal.map(item => label(abnormal, item)).join(", ");
    return [plantLink(row.asset_id), tag, output(row)];
  }), ranking.length ? "이상 발전소 없음" : "순번표 없음"));
  if (troubled.length > shown.length) node.append(element("p", link(`외 ${rounded(troubled.length - shown.length)}곳`, "#/plants?abnormal=1"), "more"));
  return node;
}

function timeline(incidents) {
  const node = element("section", element("h3", "최근 사건"), "part timeline");
  if (!incidents?.length) {
    node.append(empty(incidents ? "24시간 내 사건 없음" : "사건을 불러오지 못했습니다."));
    return node;
  }
  const list = element("ol");
  for (const row of incidents.slice(0, 5)) {
    const item = element("li", element("time", time(row.window_end).slice(0, -3)));
    const what = element("p", plantLink(row.routing_key));
    what.append(" ", label(brieflyAbnormal, row.kind));
    const {window_mean: before, last_mean: after, power_kw: peak, capacity_kw: limit} = row.details;
    const detail = before != null && after != null ? `${decimals(before, 1)} → ${decimals(after, 1)} kW`
      : peak != null && limit != null ? `${decimals(peak, 1)} / 용량 ${decimals(limit, 1)} kW` : incidentText(row.details, true);
    item.append(what, element("p", detail, "note"));
    list.append(item);
  }
  node.append(list);
  if (incidents.length > 5) node.append(element("p", link("이상 사건 보기", "#/incidents"), "more"));
  return node;
}

function shareDonut(ranking) {
  const tenants = Object.entries(Object.groupBy(ranking, row => row.tenant_id))
    .map(([name, rows]) => [name, sum(rows, "capacity_kw")]).sort((a, b) => b[1] - a[1]);
  const shown = tenants.length > 6 ? [...tenants.slice(0, 5), ["기타", tenants.slice(5).reduce((all, [, size]) => all + size, 0)]] : tenants;
  const total = shown.reduce((all, [, size]) => all + size, 0);
  const node = element("section", null, "part donut");
  if (!total) {
    node.append(empty("발전소 목록 없음"));
    return node;
  }
  const round = 2 * Math.PI * 54;
  const svg = shape("svg", {viewBox: "0 0 150 150", role: "img", "aria-label": "사업자별 설비 용량 비중"});
  const list = element("ul", null, "shares");
  let from = 0;
  shown.forEach(([name, size], index) => {
    const part = size / total;
    svg.append(shape("circle", {class: `c${index}`, cx: 75, cy: 75, r: 54, transform: "rotate(-90 75 75)",
      "stroke-dasharray": `${Math.max(0, part * round - 2)} ${round}`, "stroke-dashoffset": -from * round}));
    from += part;
    const item = element("li", element("i", null, `c${index}`));
    item.append(element("span", name), element("b", `${(part * 100).toFixed(1)}%`));
    list.append(item);
  });
  svg.append(shape("text", {x: 75, y: 76, "text-anchor": "middle"}, (total / 1000).toLocaleString("ko-KR", {maximumFractionDigits: 1})), shape("text", {class: "unit", x: 75, y: 92, "text-anchor": "middle"}, "MW"));
  node.append(svg, list);
  return node;
}

function onMap(lon, lat) {
  return [(lon - 125.6) * 60, (38.7 - lat) * 74.4];
}

const mapKinds = {solar: "태양광", ess: "ESS", datacenter: "데이터센터"};

function mapRows(ranking, resources) {
  return [...ranking, ...(resources ?? []).map(resource => ({
    ...resource,
    abnormal: resource.current_power_kw == null ? ["no_telemetry"] : [],
  }))];
}

function plantPoints(ranking, sites) {
  return ranking.filter(row => sites && Object.hasOwn(sites, row.asset_id)).map(row => {
    const site = sites[row.asset_id];
    return {
      row, name: site.name || row.asset_id, at: onMap(site.lon, site.lat), level: urgency(row),
      kind: Object.hasOwn(mapKinds, site.kind) ? site.kind : "solar",
      test: site.test_location, kw: row.abnormal.includes("no_telemetry") ? null : Number(row.current_power_kw),
    };
  }).sort(byConcern);
}

function byConcern(a, b) {
  return a.level - b.level || (b.kw ?? -1) - (a.kw ?? -1);
}

function gather(points) {
  const reach = points.length > crowd ? 31 : 13;
  const groups = [];
  for (const point of points) {
    const near = (point.level === 2 || points.length > crowd) && groups.find(({at, level, points: [first]}) =>
      first.kind === point.kind && (level === 2 || points.length > crowd) &&
      Math.hypot(at[0] - point.at[0], at[1] - point.at[1]) < reach);
    if (near) near.points.push(point);
    else groups.push({at: point.at, level: point.level, points: [point]});
  }
  return groups;
}

function plantMap(ranking, sites, [left, right], open) {
  const points = plantPoints(ranking, sites);
  if (!points.length) return null;
  const troubled = points.filter(point => point.level < 2).length;
  const groups = gather(points);
  const largest = Math.max(...points.map(point => Math.abs(point.kw ?? 0))) || 1;
  const svg = shape("svg", {viewBox: `${left} -6 ${right - left} 436`, tabindex: 0, role: "listbox",
    "aria-label": `설비 위치 지도. ${points.length}곳 중 이상 ${troubled}곳. 화살표로 고르고 Enter로 엽니다.`});
  svg.append(shape("use", {class: "land", href: "/static/korea.svg#land"}));
  const marks = groups.map(({at: [cx, cy], level, points: inside}, index) => {
    const [{row, name, kind, kw}] = inside;
    const many = inside.length > 1;
    const bad = inside.filter(item => item.level < 2).length;
    const radius = many ? Math.min(15, 8 + Math.sqrt(inside.length)) : kw == null ? 6 : 5 + (points.length > crowd ? 8 : 13) * Math.sqrt(Math.abs(kw) / largest);
    const node = shape("g", {class: `mark s${many ? 2 : level}`, id: `mark-${index}`, role: "option", "aria-selected": "false",
      "data-map-kind": kind,
      "aria-label": many ? `${mapKinds[kind]} ${inside.length}곳 묶음, 이상 ${bad}곳` : `${name} ${plantStatus(row)} ${kw == null ? "" : `${decimals(kw, 1)} kW`}`});
    node.append(shape("circle", {class: !many && kw == null ? "area none" : "area", cx, cy, r: radius}));
    if (many) node.append(shape("text", {x: cx, y: cy + 4, "text-anchor": "middle"}, inside.length));
    else if (kind === "ess") node.append(shape("rect", {class: "pin kind-pin", x: cx - 4, y: cy - 4, width: 8, height: 8, rx: 1}));
    else if (kind === "datacenter") node.append(shape("path", {class: "pin kind-pin", d: `M${cx} ${cy - 6}l6 6-6 6-6-6Z`}));
    else node.append(shape("circle", {class: "pin kind-pin", cx, cy, r: 4}));
    if (many && bad) {
      const [x, y] = [cx + radius * .75, cy - radius * .75];
      const count = shape("g", {class: `count s${level}`});
      count.append(shape("circle", {cx: x, cy: y, r: bad > 9 ? 8 : 6.5}), shape("text", {x, y: y + 3.2, "text-anchor": "middle"}, bad > 99 ? "99+" : bad));
      node.append(count);
    }
    return {node, radius};
  });
  svg.append(...marks.map(({node}) => node).toReversed());
  const taken = [];
  if (points.length <= crowd && troubled <= 30) groups.forEach(({at: [cx, cy], level, points: [{name}]}, index) => {
    if (level === 2 && points.length > 8) return;
    const width = name.length * 11;
    const {radius} = marks[index];
    const covered = ([x, y]) => groups.reduce((sum, {at: [a, b]}, other) => {
      const reach = marks[other].radius;
      const across = Math.min(x + width, a + reach) - Math.max(x, a - reach);
      const down = Math.min(y + 3, b + reach) - Math.max(y - 12, b - reach);
      return sum + Math.max(0, across) * Math.max(0, down);
    }, 0);
    const [spot] = [0, 14, 28].flatMap(gap => [[radius + 5 + gap, 5], [-radius - 5 - gap - width, 5], [radius + 4 + gap / 2, -radius - gap / 2], [-radius - 4 - gap / 2 - width, -radius - gap / 2],
      [radius + gap / 2, radius + 12 + gap / 2], [-radius - gap / 2 - width, radius + 12 + gap / 2], [-width / 2, -radius - 5 - gap], [-width / 2, radius + 16 + gap]])
      .map(([dx, dy], order) => [cx + dx, cy + dy, order])
      .filter(([x, y]) => x > left + 4 && x + width < right - 4 && y > 8 && y < 424 && taken.every(([a, b, w]) => x > a + w || x + width < a || Math.abs(y - b) > 15))
      .toSorted((a, b) => covered(a) + a[2] * 6 - covered(b) - b[2] * 6);
    if (!spot) return;
    taken.push([spot[0], spot[1], width]);
    const edge = [Math.max(spot[0], Math.min(cx, spot[0] + width)), Math.max(spot[1] - 11, Math.min(cy, spot[1] + 2))];
    const away = Math.hypot(edge[0] - cx, edge[1] - cy);
    if (away > radius + 8) svg.append(shape("path", {class: "lead", d: `M${cx + (edge[0] - cx) * radius / away} ${cy + (edge[1] - cy) * radius / away}L${edge[0]} ${edge[1]}`}));
    svg.append(shape("text", {class: "name", x: spot[0], y: spot[1]}, name));
  });
  const tip = element("div", null, "tip");
  tip.hidden = true;
  const map = element("div", svg, "map");
  map.append(tip);
  let chosen = -1;
  const choose = (index, only) => {
    if (chosen >= 0) {
      marks[chosen].node.setAttribute("aria-selected", "false");
      svg.removeAttribute("aria-activedescendant");
    }
    chosen = index;
    tip.hidden = index < 0;
    if (index < 0) return;
    const {node, radius} = marks[index];
    node.setAttribute("aria-selected", "true");
    svg.setAttribute("aria-activedescendant", node.id);
    const {at: [cx, cy], points: inside} = groups[index];
    const point = only ?? (inside.length === 1 ? inside[0] : null);
    const bad = inside.filter(item => item.level < 2).length;
    tip.replaceChildren(...(point ? [
      element("b", point.name), lines([
        ["설비 ID", point.row.asset_id], ["종류", mapKinds[point.kind]],
        [point.kind === "datacenter" ? "소비" : "출력", point.kw == null ? "—" : `${brief(point.kind === "datacenter" ? Math.abs(point.kw) : point.kw)} kW`],
        ["용량", `${brief(point.row.capacity_kw)} kW`], ["상태", plantStatus(point.row)],
      ])] : [element("b", `${rounded(inside.length)}곳`), lines([
      ["출력", `${rounded(inside.reduce((all, item) => all + (item.kw ?? 0), 0))} kW`], ["이상", `${rounded(bad)}곳`],
    ])]));
    const scale = svg.getBoundingClientRect().width / (right - left);
    const [x, y] = [(cx - left) * scale, (cy + 6) * scale];
    const space = radius * scale + 8;
    tip.style.left = `${Math.max(4, Math.min(x - tip.offsetWidth / 2, map.clientWidth - tip.offsetWidth - 4))}px`;
    tip.style.top = `${y > tip.offsetHeight + space ? y - tip.offsetHeight - space : y + space}px`;
  };
  const enter = index => {
    const {points: inside} = groups[index];
    if (inside.length > 1) open(inside.map(({row}) => row.asset_id));
    else if (inside[0].kind === "solar") location.hash = `#/plants/${encodeURIComponent(inside[0].row.asset_id)}`;
    else choose(index);
  };
  const nearest = event => {
    const frame = svg.getBoundingClientRect();
    const scale = frame.width / (right - left);
    const [x, y] = [(event.clientX - frame.left) / scale + left, (event.clientY - frame.top) / scale - 6];
    let [best, found] = [0, -1];
    groups.forEach(({at}, index) => {
      const distance = Math.hypot(at[0] - x, at[1] - y) - Math.max(8, marks[index].radius);
      if (distance <= best) [best, found] = [distance, index];
    });
    return found;
  };
  const point = event => {
    const index = nearest(event);
    svg.style.cursor = index < 0 ? "" : "pointer";
    if (index !== chosen) highlight(index < 0 ? null : groups[index].points[0].row.asset_id, groups[index]?.points.length > 1);
  };
  const show = (id, whole) => {
    const index = groups.findIndex(({points: inside}) => inside.some(({row}) => row.asset_id === id));
    choose(index, whole ? null : groups[index]?.points.find(({row}) => row.asset_id === id));
    const lit = new Set(whole ? groups[index].points.map(({row}) => row.asset_id) : [id]);
    for (const item of places.querySelectorAll("[data-plant]")) item.className = lit.has(item.dataset.plant) ? "on" : "";
  };
  highlight = show;
  svg.addEventListener("mousedown", event => event.preventDefault());
  svg.addEventListener("pointermove", point);
  svg.addEventListener("pointerleave", () => highlight(null));
  svg.addEventListener("blur", () => highlight(null));
  svg.addEventListener("click", event => {
    const index = nearest(event);
    if (index >= 0) enter(index);
  });
  svg.addEventListener("keydown", event => {
    const step = {ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1}[event.key];
    if (step) {
      const index = (chosen + step + groups.length + (chosen < 0 && step < 0 ? 1 : 0)) % groups.length;
      highlight(groups[index].points[0].row.asset_id, groups[index].points.length > 1);
    } else if (event.key === "Enter" && chosen >= 0) enter(chosen);
    else if (event.key === "Escape") highlight(null);
    else return;
    event.preventDefault();
  });
  const kinds = element("div", null, "resource-map-legend");
  for (const [kind, label] of Object.entries(mapKinds)) {
    const entry = element("span", element("i"));
    entry.dataset.mapKind = kind;
    entry.append(label);
    kinds.append(entry);
  }
  map.append(kinds);
  if (points.some(point => point.test)) map.append(element("p", "이 지도에는 시연용 개략 위치가 포함됩니다.", "resource-map-note"));
  return map;
}

function mapKeys(missing) {
  const legend = element("ul", null, "keys");
  legend.append(...["계량 없음·지시 실패", "출력 이상", "정상"].map((text, level) => {
    const item = element("li", element("i", null, `s${level}`));
    item.append(text);
    return item;
  }));
  if (missing) legend.append(element("li", `위치 미등록 ${rounded(missing)}곳`));
  return legend;
}

function missingSites(ranking, sites) {
  return ranking.filter(row => !Object.hasOwn(sites, row.asset_id)).length;
}

function plantStatus(row) {
  return row.abnormal.map(code => label(abnormal, code)).join(", ") || "정상";
}

function outputBox(overview, instructions, trend, basis) {
  const node = box("총 출력 추이 (kW)", "output");
  if (!trend) {
    node.append(empty("추이를 불러오지 못했습니다. 자동으로 다시 시도합니다."));
    return node;
  }
  const beside = window.innerWidth >= 1700 ? 414 : window.innerWidth >= 1360 ? 334 : 0;
  const width = view.parentElement.clientWidth - beside;
  node.append(...outputChart(trend, {
    bands: instructions.filter(row => !["expired", "accepted"].includes(row.status)),
    fleet: true, height: 172, width: width + 6, note: point => `${rounded(point.plant_count)}곳`,
  }));
  const points = trend.filter(point => point.power_kw != null).map(point => ({at: point.minute, kw: Number(point.power_kw)}));
  if (!points.length) return node;
  const highest = points.reduce((a, b) => (b.kw > a.kw ? b : a));
  const lowest = points.reduce((a, b) => (b.kw < a.kw ? b : a));
  const totals = element("dl", null, "totals");
  for (const [name, value, detail] of [
    ["현재", basis ? overview.total_power_kw : null, basis ? `${clockTime(new Date(basis))} 기준` : "최신 계량 없음"],
    ["60분 평균", points.reduce((all, point) => all + point.kw, 0) / points.length, `${clock.format(new Date(points[0].at))} ~ ${clock.format(new Date(points.at(-1).at))}`],
    ["최고", highest.kw, clock.format(new Date(highest.at))], ["최저", lowest.kw, clock.format(new Date(lowest.at))],
  ]) {
    const item = element("div", element("dt", name));
    item.firstChild.append(element("span", detail));
    item.append(element("dd", quantity(rounded(value), "kW")));
    totals.append(item);
  }
  node.querySelector("details").before(totals);
  return node;
}

function ackRate(row) {
  const target = Number(row.target_reduction_kw);
  return target ? `${(Number(row.dispatched_kw) / target * 100).toFixed(1)}%` : "—";
}

const instructionColumns = [["지시 ID", "id"], ["접수"], ["적용 구간"], ["목표 kW", "num"], ["ACK kW", "num"],
  ["ACK 비율", "num"], ["관측 kW", "num"], ["상태", "after"]];

function instructionValues(row) {
  const received = new Date(row.received_at);
  const from = new Date(row.valid_from);
  const until = new Date(row.valid_until);
  const span = day(received) === day(from) && day(from) === day(until)
    ? `${clock.format(from)}~${clock.format(until)}` : shortInterval(row);
  return [instructionLink(row.instruction_id), `${day(received)} ${clock.format(received)}`, span,
    compact(row.target_reduction_kw), compact(row.dispatched_kw), ackRate(row), compact(row.observed_reduction_kw), state(row.status)];
}

function overviewPage([overview, instructions, ranking, incidents, trend, sites, resources, latest, previous], basis) {
  const recent = box("최근 감축 지시", "recent", table("최근 감축 지시", instructionColumns,
    instructions.slice(0, window.matchMedia(narrow).matches ? 4 : 5).map(instructionValues), "접수된 지시가 없습니다."));
  recent.querySelector("h3").append(link("전체", "#/instructions"));
  const mapped = mapRows(ranking, resources);
  const map = plantMap(mapped, sites, [-90, 341], () => { location.hash = "#/plants"; });
  if (map) map.append(mapKeys(missingSites(mapped, sites)));
  const [assigned] = assignedInstructions(instructions);
  const left = element("div", element("h2", "자원 현황", "unseen"), "left");
  left.append(
    grid("trio", resourceBox(overview, ranking, trend, basis), outcomeBox(overview, assigned, latest, previous), troubleBox(overview, incidents)),
    grid("duo", resultBox(assigned, latest), runningBox(instructions)),
    outputBox(overview, instructions, trend, basis), recent);
  const joined = element("div", element("header", element("h3", map ? "설비 위치 및 이상" : "사업자별 용량")), "joined");
  joined.append(map ?? shareDonut(ranking), troubledTable(ranking), timeline(incidents));
  const right = element("div", joined, "right");
  return [grid("board", left, right)];
}

function assignedInstructions(instructions) {
  return instructions.filter(row => ["dispatching", "dispatched", "partially_dispatched"].includes(row.status)).slice(0, 2);
}

function latestDispatched([, instructions]) {
  return assignedInstructions(instructions).map(row => `/api/instructions/${encodeURIComponent(row.instruction_id)}`);
}

function parameters() {
  return new URLSearchParams(location.hash.split("?", 2)[1]);
}

function remember(path, values) {
  const query = new URLSearchParams(Object.entries(values).filter(([, value]) => value)).toString();
  history.replaceState(null, "", `#${path}${query && `?${query}`}`);
}

function inPeriod(row, period) {
  const received = Date.parse(row.received_at);
  if (period === "24h") return received >= Date.now() - 1440 * minute;
  return period !== "today" || received >= new Date().setHours(0, 0, 0, 0);
}

function instructionsPage([instructions]) {
  const status = instructionTools.elements.status.value;
  const period = instructionTools.elements.period.value;
  const rows = instructions.filter(row => (!status || row.status === status) && inPeriod(row, period));
  const summary = status || period ? `최근 접수 200건 안에서 ${rows.length}건` : `최근 접수 ${rows.length}건 (최대 50건)`;
  if (instructionCount.textContent !== summary) instructionCount.textContent = summary;
  return [element("section", table("감축 지시", instructionColumns, rows.map(instructionValues),
    status || period ? "조건에 맞는 지시가 없습니다. 상태나 기간을 바꿔 보세요." : "접수된 지시가 없습니다."), "card flat")];
}

const plantColumns = [
  ["발전소", "id", "id", row => row.asset_id], ["위치", "", "place", row => row.place], ["사업자", "", "tenant", row => row.tenant_id],
  ["용량 kW", "num", "capacity", row => Number(row.capacity_kw), true],
  ["현재 kW", "num", "power", row => (row.abnormal.includes("no_telemetry") ? null : Number(row.current_power_kw)), true],
  ["상태", "after", "state", row => urgency(row)], ["감축 순번", "num", "rank", row => row.rank_order],
  ["누적 감축 kW", "num", "reduction", row => Number(row.cumulative_reduction_kw), true],
  ["마지막 감축 라운드", "after", "round", row => row.last_curtailed_round_at && Date.parse(row.last_curtailed_round_at), true],
  ["마지막 ACK", "", "ack", row => row.last_acked_at && Date.parse(row.last_acked_at), true],
];

function plantRows([ranking, sites]) {
  const {text, abnormal: choice, reason} = plantTools.elements;
  const words = text.value.trim().toLowerCase();
  const rows = ranking.map(row => ({...row, place: sites?.[row.asset_id]?.name}))
    .filter(row => (!choice.value || (choice.value === "1") === row.abnormal.length > 0) && (!reason.value || row.abnormal.includes(reason.value))
      && [row.asset_id, row.tenant_id, row.place ?? ""].some(value => value.toLowerCase().includes(words)));
  const value = plantColumns.find(column => column[2] === plantOrder.key)[3];
  const direction = plantOrder.descending ? -1 : 1;
  return rows.toSorted((left, right) => {
    const [a, b] = [value(left), value(right)];
    if (a == null || b == null) return (a == null) - (b == null);
    return a === b ? 0 : a < b ? -direction : direction;
  });
}

function rememberPlants() {
  const {key, descending} = plantOrder;
  const {text, abnormal: choice, reason} = plantTools.elements;
  remember("/plants", {
    q: text.value.trim(), abnormal: reason.value || choice.value,
    sort: key === "state" && !descending ? "" : key, desc: descending ? "1" : "",
  });
}

function choosePlantOrder([, , key, , largestFirst]) {
  plantOrder = {key, descending: plantOrder.key === key ? !plantOrder.descending : Boolean(largestFirst)};
  plantPageNumber = 0;
  rememberPlants();
  render();
}

function meter(part) {
  const bar = element("div", element("i"), "meter");
  bar.firstChild.style.width = `${Math.max(0, Math.min(100, part * 100))}%`;
  return bar;
}

function placesCard(ranking, sites) {
  const map = plantMap(ranking, sites, [-8, 264], ids => {
    group = new Set(ids);
    render();
  });
  const measured = ranking.map(row => ({row, name: sites?.[row.asset_id]?.name, level: urgency(row),
    kw: row.abnormal.includes("no_telemetry") ? null : Number(row.current_power_kw)})).sort(byConcern);
  if (!map) {
    const first = measured.filter(point => point.kw != null).sort((a, b) => b.kw - a.kw).slice(0, 8);
    const bars = element("ul", null, "bars");
    bars.append(...first.map(({row, kw}) => {
      const item = element("li", plantLink(row.asset_id));
      item.append(meter(kw / (first[0].kw || 1)), element("b", `${decimals(kw, 1)} kW`));
      return item;
    }));
    return grid("half", panel("사업자별 용량", null, shareDonut(ranking)),
      panel("발전소별 현재 출력", first.length ? `상위 ${first.length}곳` : null, first.length ? bars : empty("최신 계량이 없습니다.")));
  }
  const shown = group ? measured.filter(({row}) => group.has(row.asset_id)) : measured;
  const list = element("ul", null, "scroll rows");
  list.tabIndex = 0;
  list.setAttribute("aria-label", "설비 위치와 전력");
  list.append(...shown.slice(0, 50).map(({row, name, kw}) => {
    const item = element("li", row.profile === "ess" || row.profile === "datacenter"
      ? element("span", mapKinds[row.profile])
      : plantLink(row.asset_id));
    item.dataset.plant = row.asset_id;
    const [reason] = row.abnormal.toSorted((a, b) => severe.has(b) - severe.has(a));
    const status = element("span", reason && indicator(severe.has(reason) ? "bad" : "warn", brieflyAbnormal[reason]));
    status.title = plantStatus(row);
    item.append(element("span", `${name ?? "위치 미등록"} · ${row.tenant_id}`, "where"), status,
      element("b", kw == null ? "—" : `${decimals(row.profile === "datacenter" ? Math.abs(kw) : kw, 1)} kW`));
    return item;
  }));
  if (shown.length > 50) list.append(element("li", `외 ${rounded(shown.length - 50)}곳는 아래 표에 있습니다.`, "note"));
  const head = element("header", element("h2", group ? `선택한 지점 ${rounded(shown.length)}곳` : "설비 위치"));
  if (group) {
    const back = element("button", "전체 보기", "btn sm");
    back.type = "button";
    back.addEventListener("click", () => {
      group = null;
      render();
    });
    head.append(back);
  }
  const side = element("div", head, "side-list");
  const keys = mapKeys(missingSites(ranking, sites));
  keys.append(element("li", "원 크기는 현재 출력"));
  side.append(keys, list);
  const card = element("section", map, "card places");
  card.append(side);
  return card;
}

function plantsPage([ranking, sites, resources]) {
  places.replaceChildren(placesCard(mapRows(ranking, resources), sites));
  const rows = plantRows([ranking, sites]);
  const plantsPerPage = window.matchMedia(narrow).matches ? 20 : 50;
  const pages = Math.max(1, Math.ceil(rows.length / plantsPerPage));
  plantPageNumber = Math.min(plantPageNumber, pages - 1);
  const first = plantPageNumber * plantsPerPage;
  const updated = Math.max(...ranking.map(row => Date.parse(row.updated_at)));
  const summary = `전체 ${rounded(ranking.length)}곳 중 ${rounded(rows.length)}곳${ranking.length ? ` · 순번표 갱신 ${time(updated)}` : ""}`;
  if (plantCount.textContent !== summary) plantCount.textContent = summary;
  const plantState = row => {
    const list = row.abnormal.length ? abnormalList(row.abnormal) : element("span", indicator("plain", "정상"), "tags");
    if (updated - Date.parse(row.updated_at) > lateAfter) list.append(indicator("warn", `${clock.format(new Date(row.updated_at))} 이후 갱신 멈춤`));
    return list;
  };
  const cell = {id: row => plantLink(row.asset_id), place: row => row.place ?? "—", tenant: row => row.tenant_id, state: plantState,
    rank: row => row.rank_order, power: output, capacity: row => decimals(row.capacity_kw, 1), reduction: row => compact(row.cumulative_reduction_kw),
    round: row => time(row.last_curtailed_round_at), ack: row => time(row.last_acked_at)};
  const columns = plantColumns.filter(([, , key]) => key !== "place" || (sites && Object.keys(sites).length));
  const listing = table("발전소 순번표", columns,
    rows.slice(first, first + plantsPerPage).map(row => columns.map(([, , key]) => cell[key](row))),
    ranking.length ? "조건에 맞는 발전소가 없습니다." : "순번표가 아직 만들어지지 않았습니다.",
    {index: columns.findIndex(([, , key]) => key === plantOrder.key), descending: plantOrder.descending, choose: index => choosePlantOrder(columns[index])});
  const node = element("section", listing, "card flat roomy");
  if (pages > 1) {
    const pager = element("div", null, "pager");
    const turn = (name, step, disabled) => {
      const button = element("button", name, "btn sm");
      button.type = "button";
      button.disabled = disabled;
      button.addEventListener("click", () => { plantPageNumber += step; render(); });
      return button;
    };
    pager.append(`${first + 1}–${Math.min(first + plantsPerPage, rows.length)} / ${rounded(rows.length)}`,
      turn("이전", -1, plantPageNumber === 0), turn("다음", 1, plantPageNumber === pages - 1));
    node.append(pager);
  }
  return [node];
}

function savePlants() {
  const quote = value => {
    const text = String(value ?? "");
    return `"${(typeof value === "string" && /^[=+\-@\t\r]/.test(text) ? `'${text}` : text).replaceAll('"', '""')}"`;
  };
  const rows = plantRows(rendered.data).map(row => [row.asset_id, row.place, row.tenant_id, Number(row.capacity_kw),
    row.abnormal.includes("no_telemetry") ? "" : Number(row.current_power_kw), plantStatus(row), row.rank_order,
    Number(row.cumulative_reduction_kw), row.last_curtailed_round_at, row.last_acked_at]);
  const text = [plantColumns.map(([name]) => name), ...rows].map(row => row.map(quote).join(",")).join("\r\n");
  const now = new Date();
  const file = element("a");
  file.href = URL.createObjectURL(new Blob(["\ufeff", text], {type: "text/csv"}));
  file.download = `plants-${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}-${pad(now.getHours())}${pad(now.getMinutes())}.csv`;
  file.click();
  window.setTimeout(() => URL.revokeObjectURL(file.href), 10_000);
}

function incidentsPage([overview, anomalies]) {
  return [
    panel("사유별 이상 발전소", "한 발전소가 여러 사유에 들 수 있습니다", cells(["no_telemetry", "command_failed", "drop", "over_capacity"].map(code => {
      const count = overview.abnormal_counts[code] ?? 0;
      return [abnormal[code], count ? link(`${rounded(count)}곳`, `#/plants?abnormal=${code}`) : "0곳"];
    }))),
    panel("최근 24시간 사건", anomalies ? `${anomalies.length}건` : "", !anomalies ? empty("사건을 불러오지 못했습니다. 잠시 후 다시 시도합니다.") : table("최근 24시간 사건",
      [["발전소", "id"], ["유형"], ["시작"], ["종료"], ["측정값", "wrap"]],
      anomalies.map(row => [
        plantLink(row.routing_key), indicator("warn", label(abnormal, row.kind), row.kind), time(row.window_start),
        time(row.window_end), incidentText(row.details),
      ]), "최근 24시간 동안 발생한 사건이 없습니다.")),
  ];
}

const commandColumns = [["배정량 kW", "num"], ["전송 상태"], ["전송 시각"], ["ACK 시각"],
  ["기대 감축량 kW", "num"], ["관측 감축량 kW", "num"], ["판정"]];

function commandValues(row, clockOnly) {
  const when = value => (clockOnly && value ? clockTime(new Date(value)) : time(value));
  return [
    number(row.reduction_kw), state(row.status), when(row.sent_at), when(row.acked_at),
    number(row.expected_kw), number(row.observed_reduction_kw), state(row.verdict),
  ];
}

function reductionBars(row) {
  const entries = [["목표", row.target_reduction_kw], ["ACK 감축량", row.dispatched_kw], ["관측 감축량", row.observed_reduction_kw]];
  const largest = Math.max(...entries.map(([, value]) => Number(value)));
  const target = Number(row.target_reduction_kw);
  const bars = element("div", null, "funnel amounts");
  entries.forEach(([name, value], index) => {
    const line = element("div", element("span", name));
    const bar = element("i", null, index ? "" : "goal");
    bar.style.width = `${largest > 0 ? Math.max(0, Number(value)) / largest * 100 : 0}%`;
    line.append(bar, element("b", power(value)),
      element("em", value == null || !target ? "—" : `${(Number(value) / target * 100).toFixed(1)}%`));
    bars.append(line);
  });
  return bars;
}

function verdictSummary(commands) {
  const names = [["met", "이행"], ["not_met", "미이행"], ["no_data", "계량 없음"], [null, "판정 없음"]];
  return [`${commands.length}곳`, ...names.map(([code, name]) => [name, commands.filter(row => row.verdict === code).length])
    .filter(([, count]) => count).map(([name, count]) => `${name} ${count}`)].join(" · ");
}

function instructionPage([row]) {
  const outcome = element("div", element("h3", `이행 결과 ${rounded(row.commands.length)}곳`));
  outcome.append(row.commands.length ? segments(outcomes(row.commands), true) : empty("아직 전송된 명령이 없습니다."));
  return [
    panel("목표 대비 감축량", null, cells([
      ["상태", state(row.status)], ["배분 방식", label(modes, row.allocation_mode)],
      ["적용 구간", interval(row)], ["접수 시각", time(row.received_at)],
    ]), grid("wide apart", reductionBars(row), outcome)),
    panel("발전소별 전송 및 이행", row.commands.length ? verdictSummary(row.commands) : null, table("발전소별 전송 및 이행",
      [["발전소", "id"], ...commandColumns],
      row.commands.map(command => [plantLink(command.asset_id, row.instruction_id), ...commandValues(command)]),
      "아직 전송된 명령이 없습니다.")),
    panel("배분에서 제외된 발전소", row.allocation_exclusions.length ? `${row.allocation_exclusions.length}곳` : null,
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
  const width = Math.max(280, (available ?? view.parentElement.clientWidth) - 38);
  const left = 56, right = width - 12, top = 12, bottom = height - 28;
  const first = points[0].at;
  const span = points.at(-1).at - first || minute;
  const peak = Math.max(...points.map(point => point.kw)) || 1;
  const step = niceStep(peak, 4);
  const ceiling = Math.ceil(peak / step) * step;
  const x = at => left + (right - left) * (at - first) / span;
  const y = kw => bottom - (bottom - top) * kw / ceiling;
  const svg = shape("svg", {viewBox: `0 0 ${width} ${height}`, height, tabindex: 0, role: "img",
    "aria-label": `1분 평균 출력 그래프. 최대 ${amount.format(peak)} kW. 좌우 화살표로 분별 값을 볼 수 있습니다.`});

  const spans = [];
  for (const command of bands.toSorted((a, b) => Date.parse(a.valid_from) - Date.parse(b.valid_from))) {
    const from = Math.max(left, x(Date.parse(command.valid_from)));
    const until = Math.min(right, x(Date.parse(command.valid_until)));
    if (until <= from) continue;
    if (spans.length && from <= spans.at(-1)[1] + 1) spans.at(-1)[1] = Math.max(spans.at(-1)[1], until);
    else spans.push([from, until]);
  }
  for (const [from, until] of spans) {
    svg.append(shape("rect", {class: "band", x: from, y: top, width: until - from, height: bottom - top}));
    if (from === spans.find(([start, end]) => end - start > 56)?.[0]) svg.append(shape("text", {class: "band-label", x: from + 6, y: top + 14}, "감축 지시"));
  }
  const spacing = [1, 2, 5, 10, 15, 30, 60, 120, 240, 480, 1440]
    .find(size => span / (size * minute) <= width / 80) * minute || span;
  for (let at = Math.ceil(first / spacing) * spacing; at <= first + span; at += spacing) {
    svg.append(shape("text", {x: Math.min(x(at), right - 14), y: bottom + 20, "text-anchor": "middle"}, clock.format(at)));
  }

  let path = "";
  let area = "";
  points.forEach((point, index) => {
    const joined = index && point.at - points[index - 1].at <= 1.5 * minute;
    path += `${joined ? "L" : "M"}${x(point.at).toFixed(1)} ${y(point.kw).toFixed(1)}`;
    area += `${joined ? "L" : `M${x(point.at).toFixed(1)} ${bottom}L`}${x(point.at).toFixed(1)} ${y(point.kw).toFixed(1)}`;
    const next = points[index + 1];
    const last = !next || next.at - point.at > 1.5 * minute;
    if (last) area += `V${bottom}Z`;
    if (!joined && last) {
      svg.append(shape("circle", {class: "dot", cx: x(point.at), cy: y(point.kw), r: 4}));
    }
  });
  const fade = shape("linearGradient", {id: "fade", x1: 0, y1: 0, x2: 0, y2: 1});
  fade.append(shape("stop", {class: "from", offset: 0}), shape("stop", {class: "to", offset: 1}));
  svg.prepend(fade);
  svg.append(shape("path", {class: "under", d: area}), shape("path", {class: "area", d: area}));
  for (let value = 0; value <= ceiling + step / 2; value += step) {
    svg.append(shape("path", {class: "grid", d: `M${left} ${y(value)}H${right}`}),
      shape("text", {x: left - 8, y: y(value) + 4, "text-anchor": "end"}, amount.format(value)));
  }
  for (const [from, until] of spans) {
    svg.append(shape("rect", {class: "span", x: from, y: bottom - 3, width: until - from, height: 3}));
  }
  svg.append(shape("path", {class: "line", d: path}),
    shape("circle", {class: "dot", cx: x(points.at(-1).at), cy: y(points.at(-1).kw), r: 5}));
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
    const applied = bands.some(row => Date.parse(row.valid_from) <= point.at && point.at < Date.parse(row.valid_until));
    tip.replaceChildren(element("b", clock.format(point.at)), lines([["출력", point.text],
      ...(point.note ? [["집계", point.note]] : []), ...(applied ? [["감축 지시", "적용 중"]] : [])]));
    tip.hidden = false;
    const position = x(point.at);
    tip.style.left = `${position + 16 + tip.offsetWidth > width ? position - 16 - tip.offsetWidth : position + 16}px`;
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
  values.append(element("summary", "수치 보기"), table("분별 평균 출력", [["시각"], ["평균 출력 kW", "num"]],
    series.map(point => [time(point.minute), number(point.power_kw)]), ""));
  if (spans.length < 2) return [chart, values];
  const legend = element("ul", null, "keys center");
  const item = element("li", element("i", null, "band"));
  item.append("감축 지시 구간");
  legend.append(item);
  return [chart, legend, values];
}

function reasonState(reason) {
  const kind = reason.code === "met" ? "ok" : label(reasons, reason.code).startsWith("미이행") ? "bad" : "mute";
  const node = element("p", indicator(kind, label(reasons, reason.code), reason.code), "verdict row");
  if (reason.reasons) node.append(abnormalList(reason.reasons));
  return node;
}

function plantPage([row]) {
  const {ranking, measurement} = row;
  const command = measurement && row.commands.find(item => item.instruction_id === measurement.instruction_id);
  const silent = ranking?.abnormal.includes("no_telemetry") || row.current_power_kw == null;
  const title = element("h2", "현재 출력", "metric");
  if (ranking) title.append(ranking.abnormal.length ? abnormalList(ranking.abnormal) : indicator("plain", "정상"));
  const value = element("p", silent ? "—" : decimals(row.current_power_kw, 2), "figure");
  if (!silent) value.append(element("small", "kW"));
  const now = element("section", title, "card");
  const room = view.parentElement.clientWidth;
  now.append(value, element("p", `설비 용량 ${decimals(row.capacity_kw, 2)} kW${!silent && Number(row.capacity_kw) ? `의 ${(Number(row.current_power_kw) / Number(row.capacity_kw) * 100).toFixed(1)}%` : ""} · 그래프는 1분 평균`),
    ...outputChart(row.series, {width: window.innerWidth > 860 ? (room - 14) * 2 / 3 : room, ...(measurement ? {measurement, bands: command ? [command] : []} : {})}));
  const facts = cells([
    ["사업자", row.tenant_id],
    ...(ranking ? [
      ["감축 순번", ranking.rank_order ?? "—"], ["누적 감축량", power(ranking.cumulative_reduction_kw)],
      ["마지막 감축 라운드", time(ranking.last_curtailed_round_at)], ["마지막 ACK", time(ranking.last_acked_at)],
    ] : [["감축 순번", "순번표에 없음"]]),
  ]);
  facts.className = "facts";
  const page = [grid("wide", now, panel("발전소 정보", null, facts))];
  if (measurement) {
    page.unshift(panel("지시 이행 결과", instructionLink(measurement.instruction_id), reasonState(row.reason), cells([
      ["기준 출력", power(measurement.baseline_power_kw)], ["기준 시각", time(measurement.baseline_at)],
      ["관측 출력", power(measurement.observed_power_kw)], ["관측 시각", time(measurement.observed_at)],
    ])));
  }
  page.push(panel("지시 이력", "최근 50건까지", table("지시 이력",
    [["지시 ID", "id"], ["적용 구간"], ...commandColumns, ["그래프"]],
    row.commands.map(command => [
      instructionLink(command.instruction_id), shortInterval(command), ...commandValues(command, true),
      plantLink(row.asset_id, command.instruction_id, "보기"),
    ]), "이 발전소에 전송된 지시가 없습니다.")));
  return page;
}

function elapsed(value, now) {
  const seconds = Math.max(0, Math.floor((Date.parse(now) - Date.parse(value)) / 1000));
  if (seconds < 60) return `${seconds}초 전`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}분 전`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}시간 전`;
  return `${Math.floor(seconds / 86400)}일 전`;
}

function described(text, original) {
  const node = element("span", text);
  if (original) node.append(element("small", original, "original"));
  return node;
}

function systemRow(name, at, now, status, ...details) {
  const cell = element("div", null, "tags");
  cell.append(...details);
  return [name, status, at ? time(at) : "—", at ? elapsed(at, now) : "—", details.length ? cell : "—"];
}

function unknownRow(name, failed) {
  return systemRow(name, null, null, indicator("mute", "정보 없음"), failed ? "조회하지 못했습니다" : "기록이 없습니다");
}

function receiving(at, now, fine = "수신 중") {
  return Date.parse(now) - Date.parse(at) > lateAfter ? indicator("warn", "지연") : indicator("plain", fine);
}

function archivedHour(name) {
  const [, year, month, date, hour] = name.match(/^raw_events_(\d{4})(\d{2})(\d{2})(\d{2})$/) ?? [];
  return year ? `${time(`${year}-${month}-${date}T${hour}:00:00Z`).slice(0, -3)}부터 1시간 분량` : name;
}

function systemPage([system]) {
  const {items, checked_at: now} = system;
  const {metering, summary, dispatch, leases, archive, quarantine} = items;
  const rows = [];
  rows.push(metering?.last_event_at
    ? systemRow("계량 수신", metering.last_event_at, now, receiving(metering.last_event_at, now),
      metering.silent_count
        ? link(`최근 계량 없는 발전소 ${rounded(metering.silent_count)}곳 / ${rounded(metering.plant_count)}곳`, "#/plants?abnormal=no_telemetry")
        : `발전소 ${rounded(metering.plant_count)}곳 모두 최근 계량 있음`)
    : unknownRow("계량 수신", !metering));
  rows.push(summary?.last_minute
    ? systemRow("1분 집계", summary.last_minute, now, receiving(summary.last_minute, now, "집계 중"), "마지막으로 집계된 분")
    : unknownRow("1분 집계", !summary));
  const waiting = dispatch ? `전송 대기 명령 ${rounded(dispatch.pending_commands)}건` : null;
  if (dispatch?.leaders.length) {
    for (const {holder, generation, acquired_at: at} of dispatch.leaders) {
      rows.push(systemRow("감축 지시 처리", at, now, indicator("plain", "담당 지정"), described(`${waiting} · 기록은 담당이 정해진 시각`, `${holder}, generation ${generation}`)));
    }
  } else {
    rows.push(dispatch ? systemRow("감축 지시 처리", null, now, indicator("mute", "정보 없음"), `담당 기록 없음 · ${waiting}`)
      : unknownRow("감축 지시 처리", true));
  }
  if (leases?.length) {
    for (const lease of leases) {
      const status = lease.fenced ? indicator("bad", "차단됨") : lease.holder ? indicator("plain", "권한 보유") : indicator("mute", "권한 없음");
      rows.push(systemRow("사이트 권한", lease.renewed_at, now, status, described(lease.fenced ? "이 사이트의 저장과 전송을 막은 상태" : lease.holder ? "이 사이트가 운영을 맡고 있음" : "다른 사이트가 운영을 맡고 있음", `${lease.site_id}, epoch ${lease.epoch}`)));
    }
  } else rows.push(unknownRow("사이트 권한", !leases));
  rows.push(archive?.exported_at
    ? systemRow("원본 보관", archive.exported_at, now, indicator("plain", "내보냄"), described(`${archivedHour(archive.partition_name)} · ${rounded(archive.rows)}행`, archive.partition_name))
    : unknownRow("원본 보관", !archive));
  if (quarantine) {
    const count = quarantine.day_count;
    rows.push(systemRow("격리된 입력", quarantine.last_received_at, now, count ? indicator("warn", "확인 필요") : indicator("plain", "없음"),
      `최근 24시간 ${rounded(count)}건${quarantine.capped ? " 이상" : ""}`));
  } else rows.push(unknownRow("격리된 입력", true));
  return [element("section", table("시스템 상태", [["항목"], ["상태"], ["마지막 기록"], ["경과"], ["내용", "wrap"]], rows, ""), "card flat roomy"),
    element("p", `DB 기록 기준 · 조회 ${clockTime(new Date(now))} · 서비스 실행 여부는 이 화면에서 확인할 수 없습니다`, "src")];
}

const auditKinds = {
  instruction: "지시 접수", command: "감축 명령 전송", compliance: "이행 판정",
  "instruction.allocated": "지시 배분", "instruction.status": "지시 상태 변경",
};
const auditOpened = new Set();
const auditAmounts = {instruction: "목표", command: "배정", compliance: "관측"};

function auditAmount(kind, value) {
  const node = element("span", `${auditAmounts[kind]} `);
  node.append(compact(value), " kW");
  return node;
}

function auditResults(row) {
  const results = Object.entries(row.results ?? {});
  if (!results.length) return "—";
  const node = element("span", null, "tags");
  node.append(...results.map(([code, count]) => indicator(kinds[code] ?? "mute",
    `${label(states, code)}${row.plant_count > 1 ? ` ${rounded(count)}곳` : ""}`, code)));
  return node;
}

function auditPlants(row) {
  if (!row.plant_count) return "—";
  if (row.plant_count === 1) return plantLink(row.plants[0].asset_id, row.instruction_id);
  const key = `${row.kind} ${row.instruction_id} ${row.occurred_at}`;
  const node = element("details", element("summary", `${rounded(row.plant_count)}곳`), "each");
  node.open = auditOpened.has(key);
  node.addEventListener("toggle", () => { if (node.open) auditOpened.add(key); else auditOpened.delete(key); });
  const list = element("ul");
  for (const plant of row.plants) {
    const item = element("li", plantLink(plant.asset_id, row.instruction_id));
    item.append(state(plant.result), auditAmount(row.kind, plant.reduction_kw));
    list.append(item);
  }
  node.append(list);
  const rest = row.plant_count - row.plants.length;
  if (rest > 0) node.append(link(`나머지 ${rounded(rest)}곳은 지시 상세에서 보기`, `#/instructions/${encodeURIComponent(row.instruction_id)}`));
  return node;
}

function auditPath() {
  const values = parameters();
  const query = new URLSearchParams({minutes: values.get("minutes") ?? "1440"});
  for (const name of ["kind", "page"]) if (values.get(name)) query.set(name, values.get(name));
  if (values.get("id")) query.set("instruction_id", values.get("id"));
  return `/api/audit?${query}`;
}

function auditPage([audit]) {
  const number = Number(parameters().get("page") ?? 1);
  const rows = audit.events.map(row => [
    time(row.occurred_at), label(auditKinds, row.kind),
    row.instruction_id ? instructionLink(row.instruction_id) : "—", auditPlants(row),
    row.source ? row.source.toUpperCase() : "—", auditResults(row),
    row.reduction_kw == null ? "—" : auditAmount(row.kind, row.reduction_kw),
  ]);
  const node = element("section", table("감사 기록",
    [["시각"], ["한 일"], ["지시 ID", "id"], ["발전소", "wrap"], ["접수 경로"], ["현재 결과"], ["감축량", "num"]],
    rows, number > 1 ? "이 페이지에는 기록이 없습니다." : "조건에 맞는 기록이 없습니다. 기간이나 종류를 바꿔 보세요."), "card flat roomy");
  if (number > 1 || audit.more) {
    const pager = element("div", null, "pager");
    const turn = (name, step, disabled) => {
      const button = element("button", name, "btn sm");
      button.type = "button";
      button.disabled = disabled;
      button.addEventListener("click", () => openAudit(number + step));
      return button;
    };
    pager.append(`${rounded(number)}페이지`, turn("이전", -1, number <= 1), turn("다음", 1, !audit.more || number >= 100));
    node.append(pager);
  }
  const notes = [
    audit.instructions_capped && "이 기간의 최근 지시 200건까지만 보여 줍니다. 더 오래된 지시는 ID로 찾으세요.",
    !audit.control_available && "배분과 상태 변경 기록은 조회하지 못했습니다.",
  ].filter(Boolean).map(text => element("p", text, "src"));
  return [...notes, node];
}

function openAudit(number) {
  const {id, minutes, kind} = auditTools.elements;
  const query = new URLSearchParams({minutes: minutes.value});
  if (kind.value) query.set("kind", kind.value);
  if (id.value.trim()) query.set("id", id.value.trim());
  if (number > 1) query.set("page", number);
  location.hash = `#/audit?${query}`;
}

function currentRoute() {
  if (schedulingPage) return {section: "flex-schedules", title: "설비·작업 예약"};
  if (lineagePage) return {section: "settlement-lineage", title: "정산 원본 추적"};
  const [path, query] = (location.hash.slice(1) || "/").split("?", 2);
  const [, group, id] = path.match(/^\/(instructions|plants)\/(.*)$/) ?? [];
  if (group) {
    const name = decodeURIComponent(id);
    return group === "instructions"
      ? {section: group, parent: "감축 지시", title: name, reads: [`/api${path}`], page: instructionPage}
      : {section: group, parent: "발전소", title: name, reads: [`/api${path}${query ? `?${query}` : ""}`], page: plantPage};
  }
  return {
    "/": {section: "/", title: "관제 개요", 
      reads: ["/api/overview", "/api/instructions", "/api/ranking", dayIncidents, "/api/trend", "/api/sites", "/api/map-resources"], follow: latestDispatched, page: overviewPage},
    "/instructions": {section: "instructions", title: "감축 지시", reads: [query ? "/api/instructions?limit=200" : "/api/instructions"], page: instructionsPage, tools: instructionTools},
    "/plants": {section: "plants", title: "발전소", reads: ["/api/ranking", "/api/sites", "/api/map-resources"], page: plantsPage, tools: plantTools},
    "/incidents": {section: "incidents", title: "이상 사건", reads: ["/api/overview", dayIncidents], page: incidentsPage},
    "/system": {section: "system", title: "시스템 상태", reads: ["/api/system"], age: 10_000, page: systemPage},
    "/audit": {section: "audit", title: "감사 기록", reads: [auditPath()], age: 10_000, page: auditPage, tools: auditTools},
  }[path] ?? {title: "화면을 찾을 수 없습니다", reads: [], page: () => [element("p", "주소를 확인하거나 메뉴에서 화면을 선택하세요.", "card empty")]};
}

function loginLink() {
  return link("다시 로그인", `/login?expired=1${location.hash}`);
}

function endSession() {
  signedOut = true;
  activeRequest?.abort();
  activeRequest = null;
  if (lineagePage) {
    byId("lineage-workspace").hidden = true;
    document.dispatchEvent(new Event("jammy:session-ended"));
  }
  disconnected = true;
  showFreshness();
  loadStatus.className = "failed";
  loadStatus.replaceChildren("로그인이 만료되어 갱신을 멈췄습니다. ", loginLink());
}

async function read(path, signal) {
  const response = await fetch(path, {signal});
  if (response.status === 401) endSession();
  if (response.status === 404) throw Object.assign(new Error("요청한 항목을 찾을 수 없습니다. ID를 확인하세요."), {missing: true});
  if (!response.ok) throw new Error(`데이터를 불러오지 못했습니다 (${response.status}). 자동으로 다시 시도합니다.`);
  return {data: await response.json(), basis: response.headers.get("X-Jammy-As-Of")};
}

async function readKept(path, signal, age) {
  const kept = cached.get(path);
  if (kept && Date.now() - kept.at < age) return kept.result;
  const result = await read(path, signal);
  cached.set(path, {at: Date.now(), result});
  return result;
}

function render() {
  const areas = [places, view];
  const all = selector => areas.flatMap(area => [...area.querySelectorAll(selector)]);
  const focusable = "a, .scroll, button, summary, .chart > svg, .map > svg";
  const focused = all(focusable).indexOf(document.activeElement);
  const scrolled = all(".scroll").map(node => [node.scrollLeft, node.scrollTop]);
  view.replaceChildren(...rendered.route.page(rendered.data, rendered.basis));
  all(".scroll").forEach((node, index) => node.scrollTo(...(scrolled[index] ?? [0, 0])));
  if (focused >= 0) all(focusable)[focused]?.focus({preventScroll: true});
}

function showFreshness() {
  if (!fetchedAt) return;
  const lag = measuredAt ? Date.now() - Date.parse(measuredAt) : Infinity;
  const measured = measuredAt && clockTime(new Date(measuredAt));
  const text = disconnected ? `연결 끊김 · 마지막 조회 ${clockTime(fetchedAt)}`
    : !measuredAt ? "최신 계량 없음"
      : lag > lateAfter ? `계량 ${Math.floor(lag / minute)}분 지연 · 기준 ${measured}` : `계량 기준 ${measured}`;
  if (freshnessText.textContent !== text) freshnessText.textContent = text;
  freshness.className = disconnected || lag > lateAfter ? "stale" : "";
}

function received({data, basis}) {
  const count = data.abnormal_count ?? 0;
  byId("alarm").hidden = !count;
  byId("alarm-count").textContent = rounded(count);
  byId("alarm").title = `이상 발전소 ${rounded(count)}곳`;
  measuredAt = basis;
  fetchedAt = new Date();
  disconnected = false;
  showFreshness();
}

async function readMeasured(signal) {
  try {
    const result = await read("/api/overview", signal);
    if (!signal.aborted) received(result);
  } catch {
    return;
  }
}

async function countIncidents(signal) {
  try {
    const {data} = await readKept(dayIncidents, signal, minute);
    const badge = byId("incident-count");
    badge.hidden = byId("incident-span").hidden = !data.length;
    badge.textContent = rounded(data.length);
    badge.title = `최근 24시간 사건 ${rounded(data.length)}건`;
  } catch {
    return;
  }
}

function reading() {
  const selection = window.getSelection();
  const held = ".chart > svg:hover, .chart > svg:focus-visible, .map > svg:hover, .map > svg:focus-visible";
  return view.querySelector(held) || places.querySelector(held)
    || (!selection.isCollapsed && view.contains(selection.anchorNode));
}

async function refresh() {
  if (schedulingPage) return;
  if (signedOut) {
    endSession();
    return;
  }
  if (activeRequest) return;
  const controller = new AbortController();
  activeRequest = controller;
  if (lineagePage) {
    try {
      await read("/api/session", controller.signal);
    } catch {
      // An expired session is handled in read(); transient errors are retried on the next refresh.
    } finally {
      if (activeRequest === controller) activeRequest = null;
    }
    return;
  }
  const route = currentRoute();
  const withOverview = route.reads.includes("/api/overview");
  if (!withOverview) void readMeasured(controller.signal);
  void countIncidents(controller.signal);
  try {
    const results = await Promise.all(route.reads.map(path => {
      const result = readKept(path, controller.signal, keepFor[path] ?? route.age ?? 0);
      return optional.has(path) ? result.catch(() => ({data: null})) : result;
    }));
    const next = route.follow?.(results.map(result => result.data)) ?? [];
    results.push(...await Promise.all(next.map((path, index) =>
      readKept(path, controller.signal, index * minute).catch(() => ({data: null})))));
    if (controller.signal.aborted) return;
    const first = !rendered;
    rendered = {route, data: results.map(result => result.data), basis: results[0]?.basis};
    if (first || !reading()) render();
    title.textContent = route.title;
    loadStatus.className = "";
    loadStatus.textContent = "";
    if (withOverview) received(results[0]);
  } catch (error) {
    if (controller.signal.aborted) return;
    if (error.missing && route.parent) {
      if (loadStatus.className === "failed missing") return;
      loadStatus.className = "failed missing";
      title.textContent = `${route.parent} 조회 결과 없음`;
      copyId.hidden = true;
      loadStatus.replaceChildren(`ID "${route.title}"에 해당하는 항목이 없습니다. `, link(`${route.parent} 목록으로 이동`, `#/${route.section}`));
      return;
    }
    loadStatus.className = "failed";
    loadStatus.textContent = error instanceof TypeError ? "서버에 연결할 수 없습니다. 자동으로 다시 시도합니다." : error.message;
    disconnected = true;
    showFreshness();
  } finally {
    if (activeRequest === controller) activeRequest = null;
  }
}

function showClock() {
  showFreshness();
  if (draftId && !timesEdited && !fields.hidden) defaultTimes();
}

function pick(options, value) {
  const chosen = [...options].find(option => option.value === value) ?? options[0];
  chosen.checked = true;
}

function restoreTools(tools) {
  const values = parameters();
  if (tools === instructionTools) {
    const {status, period} = tools.elements;
    pick(status, values.get("status"));
    period.value = values.get("period") ?? "";
    if (period.selectedIndex < 0) period.value = "";
    return;
  }
  if (tools === auditTools) {
    const {id, minutes, kind} = tools.elements;
    id.value = values.get("id") ?? "";
    minutes.value = values.get("minutes") ?? "1440";
    if (minutes.selectedIndex < 0) minutes.value = "1440";
    kind.value = values.get("kind") ?? "";
    if (kind.selectedIndex < 0) kind.value = "";
    return;
  }
  tools.elements.text.value = values.get("q") ?? "";
  const {abnormal: choice, reason} = tools.elements;
  const wanted = values.get("abnormal");
  reason.value = Object.hasOwn(abnormal, wanted) ? wanted : "";
  pick(choice, reason.value ? "1" : wanted);
  const key = values.get("sort");
  plantOrder = {key: plantColumns.some(column => column[2] === key) ? key : "state", descending: values.get("desc") === "1"};
  plantPageNumber = 0;
}

function changePage() {
  activeRequest?.abort();
  activeRequest = null;
  rendered = null;
  const route = currentRoute();
  title.textContent = route.title;
  document.title = `${route.title} | JAMMY 운영자 콘솔`;
  page.dataset.section = route.section ?? "";
  crumb.replaceChildren(element("span", "운영자 콘솔 ›"),
    ...(route.parent ? [link(route.parent, `#/${route.section}`), element("span", "›"), element("b", "상세")] : [element("b", route.title)]));
  toggleMenu(false);
  csv.hidden = route.page !== plantsPage;
  group = null;
  highlight = () => {};
  places.replaceChildren();
  draft.hidden = route.tools !== instructionTools;
  if (!draft.hidden && !draftId) startDraft();
  const currentLink = schedulingPage || lineagePage ? location.pathname : route.section === "/" ? "#/" : `#/${route.section}`;
  menu.forEach(item => {
    if (item.getAttribute("href") === currentLink) item.setAttribute("aria-current", route.parent ? "true" : "page");
    else item.removeAttribute("aria-current");
  });
  copyId.hidden = !(route.parent && route.section === "instructions");
  plantTools.hidden = route.tools !== plantTools;
  instructionTools.hidden = route.tools !== instructionTools;
  auditTools.hidden = route.tools !== auditTools;
  if (route.tools) restoreTools(route.tools);
  view.replaceChildren();
  loadStatus.className = "";
  loadStatus.textContent = schedulingPage || lineagePage ? "" : "불러오는 중…";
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
  closeDraft.textContent = "초기화";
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
    report("감축량은 0보다 커야 하며 종료 시각은 시작 시각보다 늦어야 합니다.");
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
      closeDraft.textContent = "새 지시 작성";
      void refresh();
    } else {
      if (response.status === 401) {
        endSession();
        report(["로그인이 만료되어 전송하지 않았습니다. ", loginLink()]);
        return;
      }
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

function defaultTimes() {
  const start = new Date(Math.ceil(Date.now() / minute) * minute);
  const [from, until] = [localMinute(start), localMinute(new Date(start.getTime() + 10 * minute))];
  if (form.elements.start.value === from) return;
  form.elements.start.value = from;
  form.elements.end.value = until;
}

function startDraft() {
  draftId = crypto.randomUUID();
  retry = undefined;
  timesEdited = false;
  form.reset();
  defaultTimes();
  byId("draft-id").textContent = draftId;
  report("");
  editDraft();
}

byId("open-draft").addEventListener("click", () => {
  if (!closeDraft.disabled) startDraft();
  draft.className = "card open";
  if (page.dataset.section === "instructions" && !draft.hidden) form.elements.target.focus();
  else location.hash = "#/instructions";
});

closeDraft.addEventListener("click", () => {
  if (fields.hidden && !submitButton.hidden) {
    report("");
    editDraft();
    return;
  }
  if (!submitButton.hidden) draft.className = "card";
  startDraft();
});

form.addEventListener("input", event => {
  if (["start", "end"].includes(event.target.name)) timesEdited = true;
});

form.addEventListener("submit", event => {
  event.preventDefault();
  if (fields.hidden) void sendDraft();
  else void reviewDraft();
});

function choose(step) {
  const options = [...found.querySelectorAll("a")];
  if (!options.length) return;
  const current = options.findIndex(option => option.getAttribute("aria-selected") === "true");
  const next = (current + step + options.length + (current < 0 && step < 0 ? 1 : 0)) % options.length;
  options.forEach((option, index) => option.setAttribute("aria-selected", String(index === next)));
  find.setAttribute("aria-activedescendant", options[next].id);
}

function closeSearch() {
  found.hidden = true;
  find.setAttribute("aria-expanded", "false");
  find.removeAttribute("aria-activedescendant");
}

function showMatches() {
  const text = find.value.trim().toLowerCase();
  if (!text) {
    closeSearch();
    return;
  }
  find.removeAttribute("aria-activedescendant");
  find.setAttribute("aria-expanded", "true");
  found.hidden = false;
  found.removeAttribute("role");
  if (!searchable) {
    found.replaceChildren(element("p", "검색할 목록을 불러오는 중…", "src"));
    return;
  }
  const [plants, instructions] = searchable;
  const options = [
    ...plants.filter(row => row.asset_id.toLowerCase().includes(text) || row.tenant_id.toLowerCase().includes(text)).slice(0, 5)
      .map(row => [row.asset_id, `발전소 · ${row.tenant_id} · ${row.abnormal.map(code => label(abnormal, code)).join(", ") || "정상"}`,
        `#/plants/${encodeURIComponent(row.asset_id)}`]),
    ...instructions.filter(row => row.instruction_id.toLowerCase().includes(text)).slice(0, 5)
      .map(row => [row.instruction_id, `감축 지시 · ${label(states, row.status)} · 접수 ${time(row.received_at)}`,
        `#/instructions/${encodeURIComponent(row.instruction_id)}`]),
  ].map(([name, detail, hash], index) => {
    const option = element("a", element("b", name));
    option.append(element("small", detail));
    option.href = hash;
    option.id = `found-${index}`;
    option.tabIndex = -1;
    option.setAttribute("role", "option");
    option.setAttribute("aria-selected", "false");
    return option;
  });
  if (options.length) {
    found.setAttribute("role", "listbox");
    found.replaceChildren(...options);
  } else {
    found.replaceChildren(element("p", "일치하는 항목이 없습니다. 지시는 최근 접수 200건에서 찾습니다.", "src"));
  }
}

async function loadSearch() {
  if (Date.now() - searchedAt < 30_000) return;
  searchedAt = Date.now();
  try {
    searchable = (await Promise.all(["/api/ranking", "/api/instructions?limit=200"].map(path => read(path)))).map(result => result.data);
  } catch {
    searchedAt = 0;
  }
  if (document.activeElement === find && !find.getAttribute("aria-activedescendant")) showMatches();
}

find.addEventListener("focus", () => {
  void loadSearch();
  showMatches();
});
find.addEventListener("input", () => {
  void loadSearch();
  showMatches();
});
find.addEventListener("blur", closeSearch);
find.addEventListener("keydown", event => {
  if (event.key === "Escape") closeSearch();
  if (event.isComposing || !["ArrowDown", "ArrowUp", "Enter"].includes(event.key)) return;
  event.preventDefault();
  if (event.key !== "Enter") {
    choose(event.key === "ArrowDown" ? 1 : -1);
    return;
  }
  (found.querySelector('[aria-selected="true"]') ?? found.querySelector("a"))?.click();
});
found.addEventListener("mousedown", event => event.preventDefault());
found.addEventListener("click", event => {
  if (!event.target.closest("a")) return;
  find.value = "";
  closeSearch();
});

function isDark() {
  return document.documentElement.dataset.theme === "dark";
}

themeToggle.addEventListener("click", () => {
  const theme = isDark() ? "light" : "dark";
  document.documentElement.dataset.theme = theme;
  themeToggle.setAttribute("aria-pressed", String(theme === "dark"));
  try {
    localStorage.setItem("jammy-portal-theme", theme);
  } catch {
    return;
  }
});

function toggleMenu(open) {
  shell.className = open ? "shell open" : "shell";
  byId("menu-btn").setAttribute("aria-expanded", String(open));
}

byId("menu-btn").addEventListener("click", () => toggleMenu(shell.className === "shell"));
byId("scrim").addEventListener("click", () => toggleMenu(false));
document.addEventListener("keydown", event => {
  if (event.key !== "Escape" || shell.className === "shell" || window.innerWidth > 1024) return;
  toggleMenu(false);
  byId("menu-btn").focus();
});

for (const menu of document.querySelectorAll(".switch")) {
  const summary = menu.querySelector("summary");
  document.addEventListener("click", event => { if (!event.target.closest(".switch summary")) menu.open = false; });
  menu.addEventListener("focusout", event => { if (event.relatedTarget && !menu.contains(event.relatedTarget)) menu.open = false; });
  menu.addEventListener("keydown", event => {
    if (event.key !== "Escape" || !menu.open) return;
    event.stopPropagation();
    menu.open = false;
    summary.focus();
  });
}

async function showUser() {
  try {
    const {user, session, business_portal: portal, recovery_center: recovery, settlement_lineage: lineage, flex_schedules: schedules} = (await read("/api/session")).data;
    byId("lineage-link").hidden = !lineage;
    byId("flex-schedules-link").hidden = !schedules;
    byId("uname").textContent = user;
    byId("user").hidden = false;
    byId("logout").hidden = !session;
    if (recovery) {
      const recoveryLink = byId("recovery-link");
      recoveryLink.href = `${recovery}/ops/recovery`;
      recoveryLink.hidden = false;
    }
    if (!portal) return;
    byId("to-business").href = `${portal}/login`;
    byId("to-home").href = byId("home-link").href = `${portal}/welcome`;
    byId("logo").setAttribute("aria-label", "관제 개요");
    byId("logo-name").hidden = true;
    for (const id of ["switch", "public-group", "home-link"]) byId(id).hidden = false;
  } catch {
    return;
  }
}

plantTools.addEventListener("submit", event => event.preventDefault());
plantTools.addEventListener("input", event => {
  const {abnormal: choice, reason} = plantTools.elements;
  if (event.target === reason && reason.value) pick(choice, "1");
  if (event.target.name === "abnormal" && choice.value !== "1") reason.value = "";
  plantPageNumber = 0;
  rememberPlants();
  if (rendered) render();
});

instructionTools.addEventListener("submit", event => event.preventDefault());
instructionTools.addEventListener("change", () => {
  const {status, period} = instructionTools.elements;
  remember("/instructions", {status: status.value, period: period.value});
  if (rendered) render();
  activeRequest?.abort();
  activeRequest = null;
  void refresh();
});

auditTools.addEventListener("submit", event => {
  event.preventDefault();
  openAudit(1);
});
auditTools.addEventListener("change", () => openAudit(1));

places.addEventListener("pointerover", event => {
  if (!event.target.closest(".map")) highlight(event.target.closest("[data-plant]")?.dataset.plant);
});
places.addEventListener("pointerleave", () => highlight(null));
places.addEventListener("focusin", event => {
  if (!event.target.closest(".map")) highlight(event.target.closest("[data-plant]")?.dataset.plant);
});
csv.addEventListener("click", () => { if (rendered) savePlants(); });

copyId.addEventListener("click", () => {
  const selection = window.getSelection();
  selection.selectAllChildren(title);
  const copied = document.execCommand("copy");
  if (copied) selection.removeAllRanges();
  copyId.textContent = copied ? "복사됨" : "선택됨";
  window.setTimeout(() => { copyId.textContent = "ID 복사"; }, 2_000);
});

byId("skip").addEventListener("click", event => {
  event.preventDefault();
  title.focus();
});

window.addEventListener("hashchange", () => {
  changePage();
  window.scrollTo(0, 0);
  title.focus({preventScroll: true});
});
window.addEventListener("resize", () => {
  if (rendered) render();
});
window.setInterval(() => { if (!document.hidden && !signedOut) refresh(); }, lineagePage ? 15_000 : 2_000);
window.setInterval(showClock, 1_000);
document.addEventListener("visibilitychange", () => { if (!document.hidden) refresh(); });
window.addEventListener("load", () => themeToggle.setAttribute("aria-pressed", String(isDark())));
void showUser();
showClock();
changePage();
if (schedulingPage) {
  byId("open-draft").hidden = true;
  byId("flex-description").hidden = false;
  byId("flex-workspace").hidden = false;
  void import("/static/flex-schedules.js");
}
if (lineagePage) {
  byId("open-draft").hidden = true;
  byId("lineage-description").hidden = false;
  byId("lineage-workspace").hidden = signedOut;
  void import("/static/settlement-lineage.js");
}

"use strict";

const view = document.querySelector("#view");
const loadStatus = document.querySelector("#load-status");
const actions = document.querySelector("#actions");
const form = document.querySelector("#instruction-form");
const openDraft = document.querySelector("#open-draft");
const closeDraft = document.querySelector("#close-draft");
const submitResult = document.querySelector("#submit-result");
const submitButton = form.querySelector('[type="submit"]');

const states = {
  accepted: "접수", dispatching: "전송 중", dispatched: "배정 완료",
  partially_dispatched: "일부 배정", expired: "만료",
  pending: "전송 대기", acked: "ACK 완료", stale_epoch: "lease epoch 만료",
  timeout: "무응답", error: "오류", not_met: "미이행", no_data: "계측 없음", met: "이행",
};
const abnormal = {
  no_telemetry: "최신 계측 없음", over_capacity: "설비 용량 초과",
  drop: "출력 급락", command_failed: "최근 지시 실패",
  active_curtailment: "선행 지시 이행 중",
};
const reasons = {
  excluded: "보류 · 이상 상태로 제외", not_reached: "보류 · 순번 도달 전에 목표 충족",
  no_allocation: "배분 없음 (출력 0 또는 대상 아님)", not_targeted: "지시 대상 아님",
  awaiting_allocation: "보류 · 배분 대기", pending: "보류 · 전송 대기",
  stale_epoch: "미이행 · lease epoch 만료로 거부", timeout: "미이행 · 발전소 무응답",
  error: "미이행 · 발전소 오류", not_met: "미이행 · 관측 감축량 부족",
  no_data: "미이행 · 계측 없음", awaiting_compliance: "ACK 완료, 판정 대기", met: "이행",
};
const modes = {ranking: "순번표", proportional: "비례"};
const stamp = new Intl.DateTimeFormat("ko-KR", {dateStyle: "short", timeStyle: "medium"});
const clock = new Intl.DateTimeFormat("ko-KR", {hour: "2-digit", minute: "2-digit", hour12: false});
let draftId;
let activeRequest;

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text != null) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function time(value) {
  return value ? stamp.format(new Date(value)) : "—";
}

function power(value) {
  return value == null ? "—" : `${value} kW`;
}

function interval(row) {
  return `${time(row.valid_from)} ~ ${time(row.valid_until)}`;
}

function label(values, code) {
  return code ? (Object.hasOwn(values, code) ? `${values[code]} (${code})` : code) : "—";
}

function badge(code) {
  return element("span", label(states, code), "badge");
}

function abnormalList(codes) {
  return codes.length ? codes.map(code => label(abnormal, code)).join(", ") : "—";
}

function link(text, hash) {
  const anchor = element("a", text);
  anchor.href = hash;
  return anchor;
}

function instructionLink(id) {
  return link(id, `#/instructions/${encodeURIComponent(id)}`);
}

function plantLink(asset, instruction, text = asset) {
  const query = instruction == null ? "" : `?${new URLSearchParams({instruction_id: instruction})}`;
  return link(text, `#/plants/${encodeURIComponent(asset)}${query}`);
}

function section(title, ...children) {
  const panel = element("section", null, "panel");
  panel.append(element("h2", title), ...children);
  return panel;
}

function table(headers, rows) {
  if (!rows.length) return element("p", "표시할 데이터가 없습니다.", "muted");

  const wrapper = element("div", null, "table-wrap");
  wrapper.tabIndex = 0;
  wrapper.setAttribute("aria-label", "데이터 표");
  const grid = element("table");
  const head = grid.createTHead().insertRow();
  for (const header of headers) {
    const cell = element("th", header);
    cell.scope = "col";
    head.append(cell);
  }
  const body = grid.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    for (const value of values) {
      const cell = row.insertCell();
      if (value instanceof Node) cell.append(value);
      else cell.textContent = value ?? "—";
    }
  }
  wrapper.append(grid);
  return wrapper;
}

function metrics(entries) {
  const list = element("dl", null, "metrics");
  for (const [name, value] of entries) {
    const item = element("div");
    item.append(element("dt", name), element("dd", value));
    list.append(item);
  }
  return list;
}

function rankingTable(rows) {
  return table(
    ["순번", "발전소", "테넌트", "설비 용량", "현재 출력", "누적 감축량", "마지막 감축 라운드",
      "마지막 ACK", "이상 사유", "갱신 시각"],
    rows.map(row => [
      row.rank_order, plantLink(row.asset_id), row.tenant_id, power(row.capacity_kw),
      power(row.current_power_kw), power(row.cumulative_reduction_kw),
      time(row.last_curtailed_round_at), time(row.last_acked_at), abnormalList(row.abnormal),
      time(row.updated_at),
    ]),
  );
}

function overviewPage([overview, instructions, ranking, anomalies]) {
  const heading = element("h1", "운영 현황");
  const sites = metrics([
    ["총 출력", power(overview.total_power_kw)], ["발전소", overview.plant_count],
    ["정상", overview.normal_count], ["이상", overview.abnormal_count],
  ]);
  const counts = metrics(Object.entries(overview.instruction_counts).map(([code, count]) => [
    label(states, code), count,
  ]));
  const recent = table(
    ["지시 ID", "상태", "배분 방식", "목표", "ACK 감축량", "관측 감축량", "적용 구간", "접수 시각"],
    instructions.map(row => [
      instructionLink(row.instruction_id), badge(row.status), label(modes, row.allocation_mode),
      power(row.target_reduction_kw), power(row.dispatched_kw), power(row.observed_reduction_kw),
      interval(row), time(row.received_at),
    ]),
  );
  const abnormalCounts = metrics(Object.entries(overview.abnormal_counts).map(([code, count]) => [
    label(abnormal, code), count,
  ]));
  const incidents = table(
    ["발전소", "유형", "시작", "종료", "상세"],
    anomalies.map(row => [
      plantLink(row.routing_key), label(abnormal, row.kind), time(row.window_start),
      time(row.window_end), JSON.stringify(row.details),
    ]),
  );
  return [
    heading, sites, section("최근 24시간 지시 상태", counts), section("최근 감축 지시", recent),
    section("발전소 순번표", rankingTable(ranking)), section("이상 상태와 최근 60분 사건", abnormalCounts, incidents),
  ];
}

function commandValues(row) {
  return [
    power(row.reduction_kw), badge(row.status), time(row.sent_at), time(row.acked_at),
    power(row.expected_kw), power(row.observed_reduction_kw), badge(row.verdict),
  ];
}

const commandHeaders = ["배정량", "전송 상태", "전송 시각", "ACK 시각", "기대 감축량", "관측 감축량", "판정"];

function instructionPage(row) {
  return [
    element("h1", `지시 ${row.instruction_id}`),
    section("지시 요약", metrics([
      ["상태", label(states, row.status)], ["배분 방식", label(modes, row.allocation_mode)],
      ["목표", power(row.target_reduction_kw)], ["ACK 감축량", power(row.dispatched_kw)],
      ["관측 감축량", power(row.observed_reduction_kw)], ["적용 구간", interval(row)],
      ["접수", time(row.received_at)],
    ])),
    section("발전소 전송 및 이행", table(
      ["발전소", ...commandHeaders],
      row.commands.map(command => [plantLink(command.asset_id, row.instruction_id), ...commandValues(command)]),
    )),
    section("배분 제외", table(
      ["발전소", "보류 사유"],
      row.allocation_exclusions.map(exclusion => [
        plantLink(exclusion.asset_id, row.instruction_id), abnormalList(exclusion.reasons),
      ]),
    )),
  ];
}

function outputChart(series) {
  if (!series.length) return element("p", "해당 구간의 계측이 없습니다.", "muted");
  const svg = document.querySelector("#chart-template").content.firstElementChild.cloneNode(true);
  const first = Date.parse(series[0].minute);
  const last = Date.parse(series.at(-1).minute);
  const peak = series.reduce((max, point) => Math.max(max, Number(point.power_kw)), 1);
  const points = series.map(point => [
    52 + 648 * ((Date.parse(point.minute) - first) / (last - first || 1)),
    164 - 152 * (Number(point.power_kw) / peak),
  ]);
  svg.querySelector(".chart-max").textContent = peak.toFixed(1);
  svg.querySelector(".chart-start").textContent = clock.format(first);
  if (last !== first) svg.querySelector(".chart-end").textContent = clock.format(last);
  const line = document.createElementNS(svg.namespaceURI, "polyline");
  line.setAttribute("points", points.map(point => point.join(",")).join(" "));
  svg.append(line);
  if (points.length === 1) {
    const marker = document.createElementNS(svg.namespaceURI, "circle");
    marker.setAttribute("cx", points[0][0]);
    marker.setAttribute("cy", points[0][1]);
    marker.setAttribute("r", 4);
    svg.append(marker);
  }
  return svg;
}

function plantPage(row) {
  const page = [
    element("h1", `발전소 ${row.asset_id}`),
    section("발전소 정보", metrics([
      ["테넌트", row.tenant_id], ["설비 용량", power(row.capacity_kw)], ["현재 출력", power(row.current_power_kw)],
    ])),
    section("현재 순번", rankingTable(row.ranking ? [row.ranking] : [])),
    section(row.measurement ? "지시 전후 출력 (kW)" : "최근 60분 출력 (kW)", outputChart(row.series)),
  ];
  if (row.measurement) {
    const measurement = row.measurement;
    const reason = label(reasons, row.reason.code);
    const reasonText = row.reason.reasons ? `${reason} · ${abnormalList(row.reason.reasons)}` : reason;
    page.push(section("적용 구간 계측",
      element("p", reasonText),
      instructionLink(measurement.instruction_id),
      metrics([
        ["기준 분", time(measurement.baseline_at)], ["기준 출력", power(measurement.baseline_power_kw)],
        ["관측 분", time(measurement.observed_at)], ["관측 출력", power(measurement.observed_power_kw)],
      ]),
    ));
  }
  page.push(section("최근 지시 이력", table(
    ["지시 ID", "적용 구간", ...commandHeaders, "계측 보기"],
    row.commands.map(command => [
      instructionLink(command.instruction_id), interval(command), ...commandValues(command),
      plantLink(row.asset_id, command.instruction_id, "보기"),
    ]),
  )));
  return page;
}

let basisAsOf;
let readOnly = false;
let retryBody;

async function read(path, signal, readBasis) {
  const response = await fetch(path, {signal});
  if (!response.ok) throw new Error(`조회에 실패했습니다 (${response.status}).`);
  if (readBasis) readBasis(response.headers);
  return response.json();
}

async function refresh() {
  if (activeRequest) return;
  const controller = new AbortController();
  activeRequest = controller;
  const [path, query] = (location.hash.slice(1) || "/").split("?", 2);
  const request = endpoint => read(endpoint, controller.signal);
  actions.hidden = path !== "/";
  try {
    let content;
    let overviewHeaders;
    if (path === "/") {
      const data = await Promise.all(
        ["overview", "instructions", "ranking", "anomalies"].map(name => name === "overview"
          ? read("/api/overview", controller.signal, headers => { overviewHeaders = headers; })
          : request(`/api/${name}`)),
      );
      if (!controller.signal.aborted) {
        basisAsOf = overviewHeaders.get("X-Jammy-As-Of");
        readOnly = overviewHeaders.get("X-Jammy-Read-Only") === "true" || !basisAsOf
          || Date.now() - Date.parse(basisAsOf) > 900_000;
      }
      content = overviewPage(data);
    } else if (path.startsWith("/instructions/")) {
      content = instructionPage(await request(`/api${path}`));
    } else if (path.startsWith("/plants/")) {
      content = plantPage(await request(`/api${path}${query ? `?${query}` : ""}`));
    } else {
      throw new Error("화면을 찾을 수 없습니다.");
    }
    if (!controller.signal.aborted) {
      view.replaceChildren(...content);
      const snapshotTime = path === "/" && overviewHeaders?.get("X-Jammy-Snapshot-As-Of");
      loadStatus.textContent = [snapshotTime && `스냅샷 · ${time(snapshotTime)}`,
        path === "/" && readOnly && "읽기 전용"].filter(Boolean).join(" · ");
    }
  } catch (error) {
    if (!controller.signal.aborted) {
      basisAsOf = undefined;
      loadStatus.textContent = error.message;
    }
  } finally {
    if (activeRequest === controller) activeRequest = null;
  }
}

function changePage() {
  basisAsOf = undefined;
  activeRequest?.abort();
  activeRequest = null;
  view.replaceChildren();
  loadStatus.textContent = "불러오는 중…";
  void refresh();
}

openDraft.addEventListener("click", () => {
  draftId = crypto.randomUUID();
  form.reset();
  retryBody = undefined;
  document.querySelector("#draft-id").textContent = draftId;
  submitResult.textContent = "";
  form.hidden = false;
  openDraft.hidden = true;
  form.elements.target.focus();
});

closeDraft.addEventListener("click", () => {
  form.hidden = true;
  openDraft.hidden = false;
  openDraft.focus();
});

form.addEventListener("submit", async event => {
  event.preventDefault();
  if (!basisAsOf || readOnly) {
    submitResult.textContent = "계량 근거를 조회한 뒤 제출할 수 있습니다.";
    return;
  }
  const [whole, fraction = ""] = form.elements.target.value.split(".");
  const target = `${whole}.${fraction.padEnd(3, "0")}`;
  const start = new Date(form.elements.start.value);
  const end = new Date(form.elements.end.value);
  if (target === "0.000" || !(end > start)) {
    submitResult.textContent = "목표는 0보다 커야 하며 종료 시각은 시작 시각보다 늦어야 합니다.";
    return;
  }
  const routing = form.elements.routing.value.split(",").map(value => value.trim()).filter(Boolean);
  const body = retryBody ?? JSON.stringify({
    instruction_id: draftId, target_reduction_kw: target,
    basis_as_of: basisAsOf, valid_from: start.toISOString(), valid_until: end.toISOString(),
    ...(routing.length ? {routing_keys: routing} : {}),
  });
  const draftTarget = JSON.parse(body).target_reduction_kw;
  if (!window.confirm(`${draftTarget} kW 감축 지시를 전송하시겠습니까?`)) return;
  retryBody = body;

  submitButton.disabled = true;
  closeDraft.disabled = true;
  submitResult.textContent = "전송 중…";
  try {
    const response = await fetch("/api/instructions", {
      method: "POST", headers: {"Content-Type": "application/json"}, body,
    });
    const receipt = await response.json();
    if (response.ok) {
      if (receipt.result === "forwarded" || receipt.result === "queued") {
        const result = receipt.result === "forwarded" ? "거점 전달" : "AWS 대기열 보관(최대 900초)";
        submitResult.textContent = `${result} · ${receipt.command_id}`;
        void refresh();
        return;
      }
      const result = response.status === 200 ? "기존 지시 확인 (200 existing)" : "지시 접수 (202 accepted)";
      submitResult.replaceChildren(`${result} · `, instructionLink(receipt.instruction_id),
        ` · ${label(states, receipt.status)} · ${time(receipt.received_at)}`);
      void refresh();
    } else {
      if (response.status < 500) retryBody = undefined;
      submitResult.textContent = `${receipt.title ?? "전송 실패"} (${response.status})`;
    }
  } catch {
    submitResult.textContent = "전송 결과를 확인할 수 없습니다. 같은 폼에서 다시 시도할 수 있습니다.";
  } finally {
    submitButton.disabled = false;
    closeDraft.disabled = false;
  }
});

window.addEventListener("hashchange", changePage);
window.setInterval(() => { if (!document.hidden) refresh(); }, 30_000);
document.addEventListener("visibilitychange", () => { if (!document.hidden) refresh(); });
changePage();

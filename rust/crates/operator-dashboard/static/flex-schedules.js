const byId = id => document.getElementById(id);
const form = byId("schedule");
const lookup = byId("schedule-lookup");
const lookupId = byId("lookup-id");
const choice = [...form.querySelectorAll('input[name="target"]')];
const controls = [byId("approve"), byId("refresh"), byId("load-run"), ...choice];
const receipt = byId("receipt");
const message = byId("message");
const currentTarget = () => form.elements.target.value;
const dateString = value => new Date(value).toISOString().replace(".000Z", "Z");
const localMinute = value => {
  const date = new Date(value);
  return new Date(date.valueOf() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
};
const newId = () => Array.from(crypto.getRandomValues(new Uint8Array(16)),
  byte => byte.toString(16).padStart(2, "0")).join("");
const localTime = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "Asia/Seoul", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
const energyFormat = new Intl.NumberFormat("ko-KR", {maximumFractionDigits: 6});
const percentFormat = new Intl.NumberFormat("ko-KR", {maximumFractionDigits: 1});
const states = {
  queued: ["예약됨", "info"], running: ["실행 중", "info"], completed: ["실행 종료", "ok"],
  late: ["마감 초과", "warn"], failed: ["실행 실패", "bad"], expired: ["만료", "warn"],
  interrupted: ["중단됨", "warn"], soc_limit: ["충전 잔량 한도", "warn"],
};
const errors = {
  site_fenced: "현재 거점에서는 새 일정을 승인할 수 없습니다.",
  lease_unavailable: "활성 거점을 확인하지 못했습니다. 잠시 뒤 다시 시도하세요.",
  scheduling_unavailable: "예약 서비스에 연결하지 못했습니다. 같은 내용으로 다시 시도할 수 있습니다.",
};
let last;

function report(text, error = false) {
  message.textContent = text;
  message.dataset.error = String(error);
}

function selectTarget() {
  const target = currentTarget();
  for (const name of ["ess", "datacenter", "d1"]) {
    const fields = byId(name + "-fields");
    const enabled = target === name;
    fields.hidden = !enabled;
    fields.disabled = !enabled;
  }
  byId("start").step = target === "d1" ? 60 : 1;
  lookupId.value = "";
  receipt.hidden = true;
  byId("receipt-empty").hidden = false;
  report("");
}

function entry(label, value, unit, actual = false) {
  const row = document.createElement("div");
  const name = document.createElement("dt");
  const content = document.createElement("dd");
  name.textContent = label;
  content.textContent = value;
  if (unit) {
    const suffix = document.createElement("small");
    suffix.textContent = unit;
    content.append(suffix);
  }
  if (actual) row.dataset.actual = "true";
  row.append(name, content);
  return row;
}

function showComparison(run, requested, actual) {
  const comparison = byId("energy-comparison");
  comparison.hidden = !(requested > 0 && actual != null);
  if (comparison.hidden) return;
  const percent = actual / requested * 100;
  byId("energy-ratio").textContent = percentFormat.format(percent) + "%";
  byId("energy-meter").value = Math.min(100, percent);
  const delay = run.started_at ? (Date.parse(run.started_at) - Date.parse(run.start)) / 1000 : 0;
  const difference = actual - requested;
  comparison.dataset.variance = String(run.status === "completed" && Math.abs(difference) >= 0.0000005);
  byId("energy-note").textContent = delay > 0 ? "예정 시각보다 " + delay + "초 늦게 시작" : "";
}

function show(result, target) {
  const run = result.schedule ?? result;
  const ess = target === "ess";
  const datacenter = target === "datacenter";
  const start = run.start ?? run.scheduled_at;
  const actual = Number.isFinite(run.energy_kwh) && run.started_at ? Math.abs(run.energy_kwh) : null;
  const planned = run.end && start && Number.isFinite(run.power_kw)
    ? Math.abs(run.power_kw) * (Date.parse(run.end) - Date.parse(start)) / 3600000 : null;
  const state = run.status ?? run.state;
  const [label, tone] = states[state] ?? [state ?? "상태 미확인", "mute"];
  byId("receipt-title").textContent = ess
    ? (run.power_kw < 0 ? "가상 ESS 충전" : "가상 ESS 방전")
    : datacenter ? "가상 데이터센터 작업" : "D1 Iceberg 집계 점검";
  byId("receipt-id").textContent = run.instruction_id ?? run.run_id ?? "";
  byId("receipt-state").textContent = label;
  byId("receipt-state").className = "tag " + tone;

  const metrics = ess
    ? [["요청 에너지", planned, "kWh"], ["실행 에너지", actual, "kWh"], ["종료 충전 잔량", run.final_soc, "%"]]
    : datacenter ? [["요청 추가 부하", run.power_kw, "kW"], ["요청 에너지", planned, "kWh"]]
    : [["집계 그룹", run.result?.groups, "개"], ["예약 변경", run.history?.length, "건"]];
  const values = metrics.filter(([, value]) => Number.isFinite(value))
    .map(([name, value, unit]) => entry(name, energyFormat.format(value), unit));
  byId("receipt-metrics").replaceChildren(...values);
  byId("receipt-metrics").hidden = values.length === 0;
  showComparison(run, planned, actual);

  const times = [
    ["승인 접수", run.ack_at ?? result.ack_at],
    [target === "d1" ? "기존 예약" : "예약 시작", target === "d1" ? run.original_at : start],
    [target === "d1" ? "변경된 예약" : "예약 종료", target === "d1" ? start : run.end],
    ["실제 시작", run.started_at, true], ["실제 종료", run.finished_at, true],
  ];
  byId("receipt-times").replaceChildren(...times.map(([name, value, observed]) =>
    entry(name, value ? localTime.format(new Date(value)) : "—", null, observed && Boolean(value))));
  byId("receipt-details").hidden = !run.result?.groups_sha256;
  byId("receipt-hash").textContent = run.result?.groups_sha256 ?? "";
  byId("receipt-empty").hidden = true;
  receipt.hidden = false;
}

async function request(command, then) {
  if (controls[0].disabled) return;
  controls.forEach(control => { control.disabled = true; });
  report("처리 중입니다.");
  try {
    const response = await fetch("/api/flex-schedules", {method: "POST", credentials: "same-origin",
      headers: {"Content-Type": "application/json"}, body: JSON.stringify(command)});
    if (response.status === 401) {
      location.assign("/flex-schedules");
      return;
    }
    const result = await response.json();
    const code = result.type?.split(/[:/]/).at(-1);
    if (!response.ok) throw new Error(errors[code] ?? result.error ?? "예약 요청을 처리하지 못했습니다.");
    show(result, command.target);
    then?.(result);
    const ack = result.ack ?? result.scheduler_ack;
    report(ack === "duplicate" ? "이미 접수된 승인입니다."
      : command.operation === "approve" ? "승인을 접수했습니다. 작업 실행 후 상태를 다시 조회할 수 있습니다." : "");
  } catch (error) {
    report(error instanceof TypeError ? "예약 서비스에 연결하지 못했습니다." : error.message, true);
  } finally {
    controls.forEach(control => { control.disabled = false; });
  }
}

choice.forEach(input => input.addEventListener("change", selectTarget));
lookup.addEventListener("submit", event => {
  event.preventDefault();
  const id = lookupId.value.trim();
  if (id) request({operation: "status", target: currentTarget(), id});
});
byId("load-run").addEventListener("click", () => {
  const id = byId("run-id").value.trim();
  if (!id) {
    byId("run-id").reportValidity();
    return;
  }
  request({operation: "status", target: "d1", id}, result => {
    if (result.scheduled_at) byId("previous").value = localMinute(result.scheduled_at);
    lookupId.value = id;
  });
});
form.addEventListener("submit", event => {
  event.preventDefault();
  const data = new FormData(form);
  const target = currentTarget();
  const common = {operation: "approve", target, start: dateString(data.get("start"))};
  const command = target === "ess"
    ? {...common, kind: data.get("kind"), power_kw: Number(data.get("power")), duration_seconds: Number(data.get("duration"))}
    : target === "datacenter"
      ? {...common, power_kw: Number(data.get("dc_power")), duration_seconds: Number(data.get("dc_duration"))}
    : {...common, id: data.get("run_id").trim(), previous: dateString(data.get("previous"))};
  const key = JSON.stringify(command);
  if (last?.key !== key) last = {key, approval_id: newId()};
  command.approval_id = last.approval_id;
  if (target !== "d1") command.id = last.approval_id;
  lookupId.value = command.id;
  request(command, () => { byId("confirm").checked = false; });
});
selectTarget();

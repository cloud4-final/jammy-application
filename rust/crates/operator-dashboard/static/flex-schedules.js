const byId = (id) => document.getElementById(id);
const form = byId("schedule");
const target = byId("target");
const approval = byId("approve");
const refresh = byId("refresh");
const loadRun = byId("load-run");
const dateString = (value) => new Date(value).toISOString().replace(".000Z", "Z");
const localMinute = (value) => {
  const date = new Date(value);
  return new Date(date.valueOf() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
};
const newId = () => Array.from(crypto.getRandomValues(new Uint8Array(16)),
  (byte) => byte.toString(16).padStart(2, "0")).join("");
let last;

function selectTarget() {
  const ess = target.value === "ess";
  for (const [fields, enabled] of [[byId("ess-fields"), ess], [byId("d1-fields"), !ess]]) {
    fields.hidden = !enabled;
    fields.disabled = !enabled;
  }
  byId("start").step = ess ? 1 : 60;
  byId("lookup-id").value = "";
  byId("receipt").replaceChildren();
  byId("message").textContent = "";
}

function show(result) {
  const run = result.schedule ?? result;
  const energy = run.energy_kwh;
  const start = run.start ?? run.scheduled_at;
  const planned = run.end && start && Number.isFinite(run.power_kw)
    ? Math.abs(run.power_kw) * (Date.parse(run.end) - Date.parse(start)) / 3600000 : null;
  const number = (value, unit) => Number.isFinite(value) ? `${Number(value.toFixed(6))} ${unit}` : null;
  const states = {queued:"예약됨", running:"실행 중", completed:"완료", late:"마감 초과",
    failed:"실패", expired:"만료", interrupted:"중단됨", soc_limit:"충전 잔량 한도로 중단"};
  const labels = [
    ["조회 ID", run.instruction_id ?? run.run_id],
    ["상태", states[run.status ?? run.state] ?? run.status ?? run.state],
    ["동작", result.virtual ? (run.power_kw < 0 ? "충전" : "방전") : null],
    ["원래 예정 시각", run.original_at],
    ["예약 시각", start],
    ["실제 시작", run.started_at],
    ["실제 종료", run.finished_at],
    ["요청 에너지", number(planned, "kWh")],
    ["실행 에너지", Number.isFinite(energy) ? number(Math.abs(energy), "kWh") : null],
    ["종료 충전 잔량", number(run.final_soc, "%")],
    ["집계 그룹", run.result?.groups],
    ["집계 해시", run.result?.groups_sha256],
  ];
  const list = byId("receipt");
  list.replaceChildren();
  for (const [label, value] of labels) {
    if (value == null) continue;
    const name = document.createElement("dt");
    const content = document.createElement("dd");
    name.textContent = label;
    content.textContent = value;
    list.append(name, content);
  }
}

async function request(command, then) {
  approval.disabled = refresh.disabled = loadRun.disabled = true;
  const message = byId("message");
  message.textContent = "처리 중입니다.";
  try {
    const response = await fetch("/api/flex-schedules", {method:"POST", credentials:"same-origin",
      headers:{"Content-Type":"application/json"}, body:JSON.stringify(command)});
    if (response.status === 401) {
      location.assign("/flex-schedules");
      return;
    }
    const result = await response.json();
    if (!response.ok) throw new Error(result.error ?? result.title ?? "예약을 확인할 수 없습니다.");
    show(result);
    then?.(result);
    message.textContent = (result.ack ?? result.scheduler_ack) === "duplicate"
      ? "이미 접수된 승인입니다." : "예약 상태를 확인했습니다.";
  } catch (error) {
    message.textContent = error.message;
  } finally {
    approval.disabled = refresh.disabled = loadRun.disabled = false;
  }
}

target.addEventListener("change", selectTarget);
refresh.addEventListener("click", () => {
  const id = byId("lookup-id").value.trim();
  if (id) request({operation:"status", target:target.value, id});
});
loadRun.addEventListener("click", () => {
  const id = byId("run-id").value.trim();
  if (id) request({operation:"status", target:"d1", id}, (result) => {
    if (result.scheduled_at) byId("previous").value = localMinute(result.scheduled_at);
  });
});
form.addEventListener("submit", (event) => {
  event.preventDefault();
  const data = new FormData(form);
  const start = dateString(data.get("start"));
  const common = {operation:"approve", target:target.value, start};
  const command = target.value === "ess"
    ? {...common, kind:data.get("kind"), power_kw:Number(data.get("power")), duration_seconds:Number(data.get("duration"))}
    : {...common, id:data.get("run_id").trim(), previous:dateString(data.get("previous"))};
  const key = JSON.stringify(command);
  if (last?.key !== key) last = {key, approval_id:newId()};
  command.approval_id = last.approval_id;
  if (target.value === "ess") command.id = last.approval_id;
  byId("lookup-id").value = command.id;
  request(command, () => { byId("confirm").checked = false; });
});
selectTarget();

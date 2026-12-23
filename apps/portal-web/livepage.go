package main

import "html/template"

var _ = template.Must(page.New("apply").Parse(`<script>
function applyMetering(data, v) {
  const rows = [...data.querySelectorAll("tbody tr")], values = v.v || [];
  if (rows.length * 4 !== values.length) return false;
  if (!rows.length) return true;
  let largest = 0, count = 0;
  const assets = new Map(rows.map((row, i) => {
    const [avg, min, max, n] = values.slice(i * 4, i * 4 + 4);
    largest = Math.max(largest, Math.abs(avg));
    count += n;
    return [row.cells[0].textContent, {row, avg, min, max, n}];
  }));
  for (const {row, avg, min, max, n} of assets.values()) {
    const share = largest > 0 ? Math.min(100, Math.abs(avg) / largest * 100) : 0;
    row.querySelector(".meter i").setAttribute("style", "width:" + share.toFixed(0) + "%");
    [avg.toFixed(2), min.toFixed(2), max.toFixed(2), n].forEach((text, i) => row.cells[i + 2].textContent = text);
  }
  const totals = data.querySelectorAll(".kpis b");
  totals[0].textContent = v.total_kw.toFixed(1) + " kW";
  totals[2].textContent = count + "건";
  const kst = ms => new Date(ms + 32400000).toISOString().slice(0, 19) + "+09:00";
  const [start, covered] = data.querySelectorAll("time"), at = Date.parse(v.minute), end = kst(at + 60000);
  start.setAttribute("datetime", v.minute);
  start.textContent = kst(at);
  covered.setAttribute("datetime", end);
  covered.textContent = end.slice(5, 7) + "/" + end.slice(8, 10) + " " + end.slice(11, 16) + " KST";
  for (const g of data.querySelectorAll(".map svg g")) {
    const label = g.querySelector("text"), asset = assets.get(label.textContent);
    if (!asset) continue;
    const area = g.querySelector(".area"), x = Number(area.getAttribute("cx"));
    const r = 5 + (largest > 0 ? 13 * Math.sqrt(Math.abs(asset.avg) / largest) : 0);
    area.setAttribute("r", r.toFixed(1));
    label.setAttribute("x", (label.hasAttribute("text-anchor") ? x - r - 3 : x + r + 3).toFixed(1));
    g.setAttribute("class", asset.avg < 0 ? "charging" : "output");
  }
  for (const item of data.querySelectorAll(".map li")) {
    const asset = assets.get(item.querySelector("b").textContent), tail = item.lastChild;
    if (!asset || tail.textContent === " 위치 미등록") continue;
    tail.textContent = tail.textContent.replace(/ · 충전 방향$/, "") + (asset.avg < 0 ? " · 충전 방향" : "");
  }
  return true;
}
</script>`))

// login handles a response that says the login is no longer valid. Tenant data
// already on the page is removed and refreshing stops until the user logs in.
var _ = template.Must(page.New("login").Parse(`<script>
let signedOut = false;
const loginEnded = response => {
  if (response.status !== 401) return false;
  if (signedOut) return true;
  signedOut = true;
  for (const id of ["now", "trend-panel"]) { const e = document.getElementById(id); if (e) e.hidden = true; }
  document.getElementById("metering-data").replaceChildren();
  const message = document.getElementById("metering-message"), link = document.createElement("a");
  link.href = "/"; link.textContent = "다시 로그인";
  message.replaceChildren("로그인이 만료되어 계량을 숨겼습니다. ", link);
  document.dispatchEvent(new Event("jammy:signed-out"));
  return true;
};
</script>`))

var _ = template.Must(page.New("live").Parse(`{{template "apply"}}<script>
(() => {
  const data = document.getElementById("metering-data"), message = document.getElementById("metering-message");
  const note = document.getElementById("live-note"), total = document.getElementById("live-total"), list = document.getElementById("live-list");
  const clock = new Intl.DateTimeFormat("ko-KR", {timeZone: "Asia/Seoul", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"});
  let source, watchdog, poller, retry, round = 0, etag = "", asOf = "", seen = 0, layout = "", version = "", failed = false, delayed = [];
  const emit = (name, detail) => document.dispatchEvent(new CustomEvent("jammy:" + name, {detail}));
  const mark = () => {
    if (!asOf) { if (failed) note.textContent = "현재값 갱신이 지연되고 있습니다."; return; }
    const late = failed || Date.now() - seen > 15000;
    note.textContent = clock.format(Date.parse(asOf)) + " KST 기준" + (late ? " · 갱신 지연" : "");
    [...list.children].forEach((row, i) => row.cells[2].textContent = late || delayed[i] ? "갱신 지연" : "정상");
  };
  const cell = text => { const td = document.createElement("td"); td.textContent = text; return td; };
  const handlers = {
    live(v) {
      if (v.as_of !== asOf) { asOf = v.as_of; seen = Date.now() - Date.parse(asOf) > 60000 ? 0 : Date.now(); }
      let sum = 0;
      delayed = v.assets.map(asset => asset[2]);
      list.replaceChildren(...v.assets.map(([id, kw]) => {
        sum += kw;
        const row = document.createElement("tr");
        row.append(cell(id), cell(kw.toFixed(2)), cell(""));
        return row;
      }));
      total.textContent = sum.toFixed(1) + " kW";
      mark();
    },
    metering(v) {
      if (v.html) data.innerHTML = v.html;
      else if (v.layout !== layout || !applyMetering(data, v)) { layout = version = etag = ""; connect(); return; }
      layout = v.layout;
      version = v.version;
      message.textContent = "";
      emit("metering", v);
    },
    status(v) { emit("status", v); },
    ping() {}
  };
  function stop() {
    round++;
    if (source) source.close();
    clearTimeout(watchdog); clearTimeout(poller); clearTimeout(retry);
    source = undefined; poller = undefined;
  }
  function connect() {
    if (signedOut) return;
    if (source) source.close();
    clearTimeout(watchdog); clearTimeout(retry);
    source = new EventSource("/events" + (layout ? "?layout=" + layout : ""));
    for (const name in handlers) source.addEventListener(name, e => { alive(); handlers[name](JSON.parse(e.data)); });
    source.onerror = () => { if (source.readyState === EventSource.CLOSED) fallback(); };
    watchdog = setTimeout(fallback, 15000);
  }
  function alive() {
    round++;
    failed = false;
    clearTimeout(watchdog); clearTimeout(poller); clearTimeout(retry);
    poller = undefined;
    watchdog = setTimeout(fallback, 15000);
  }
  function fallback() {
    if (source) source.close();
    clearTimeout(watchdog); clearTimeout(retry);
    if (!poller) poll(round);
    retry = setTimeout(connect, 30000 + Math.random() * 30000);
  }
  async function poll(mine) {
    poller = true;
    try {
      const r = await fetch("/now" + (layout ? "?layout=" + layout + "&have=" + version : ""), {cache: "no-store", headers: etag ? {"If-None-Match": etag} : {}, signal: AbortSignal.timeout(4000)});
      if (signedOut || loginEnded(r)) return;
      if (r.status !== 304) {
        if (!r.ok) throw new Error("now " + r.status);
        const view = await r.json();
        if (mine !== round) return;
        etag = r.headers.get("ETag") || "";
        failed = false;
        for (const name in view) handlers[name](view[name]);
      } else if (mine === round) {
        failed = false;
        mark();
      }
    } catch {
      if (mine === round) { failed = true; mark(); }
    }
    if (mine === round && !signedOut) poller = setTimeout(poll, 5000 + Math.random() * 2000, mine);
  }
  setInterval(mark, 1000);
  document.addEventListener("jammy:signed-out", stop);
  document.addEventListener("visibilitychange", () => document.hidden || signedOut ? stop() : connect());
  if (!document.hidden) connect();
})();
</script>`))

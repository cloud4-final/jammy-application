package main

import "html/template"

var _ = template.Must(page.New("live").Parse(`<script>
(() => {
  const data = document.getElementById("metering-data"), message = document.getElementById("metering-message");
  const note = document.getElementById("live-note"), total = document.getElementById("live-total"), list = document.getElementById("live-list");
  const clock = new Intl.DateTimeFormat("ko-KR", {timeZone: "Asia/Seoul", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"});
  let source, watchdog, poller, retry, round = 0, etag = "", asOf = "", seen = 0;
  const emit = (name, detail) => document.dispatchEvent(new CustomEvent("jammy:" + name, {detail}));
  const mark = () => { if (asOf) note.textContent = clock.format(Date.parse(asOf)) + " KST 기준" + (Date.now() - seen > 15000 ? " · 갱신 지연" : ""); };
  const cell = text => { const td = document.createElement("td"); td.textContent = text; return td; };
  const handlers = {
    live(v) {
      if (v.as_of !== asOf) { asOf = v.as_of; seen = Date.now() - Date.parse(asOf) > 60000 ? 0 : Date.now(); }
      let sum = 0;
      list.replaceChildren(...v.assets.map(([id, kw, stale]) => {
        sum += kw;
        const row = document.createElement("tr");
        row.append(cell(id), cell(kw.toFixed(2)), cell(stale ? "갱신 지연" : "정상"));
        return row;
      }));
      total.textContent = sum.toFixed(1) + " kW";
      mark();
    },
    metering(v) { data.innerHTML = v.html; message.textContent = ""; emit("metering", v); },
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
    if (source) source.close();
    clearTimeout(watchdog); clearTimeout(retry);
    source = new EventSource("/events");
    for (const name in handlers) source.addEventListener(name, e => { alive(); handlers[name](JSON.parse(e.data)); });
    source.onerror = () => { if (source.readyState === EventSource.CLOSED) fallback(); };
    watchdog = setTimeout(fallback, 15000);
  }
  function alive() {
    round++;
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
      const r = await fetch("/now", {cache: "no-store", headers: etag ? {"If-None-Match": etag} : {}, signal: AbortSignal.timeout(4000)});
      if (r.status !== 304) {
        if (!r.ok) throw new Error("now " + r.status);
        const view = await r.json();
        if (mine !== round) return;
        etag = r.headers.get("ETag") || "";
        for (const name in view) handlers[name](view[name]);
      }
    } catch {
      note.textContent = "현재값 갱신이 지연되고 있습니다.";
    }
    if (mine === round) poller = setTimeout(poll, 5000 + Math.random() * 2000, mine);
  }
  setInterval(mark, 1000);
  document.addEventListener("visibilitychange", () => document.hidden ? stop() : connect());
  if (!document.hidden) connect();
})();
</script>`))

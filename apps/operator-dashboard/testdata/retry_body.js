"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

function stub() {
  const handlers = {};
  const children = {};
  return {
    handlers,
    createElement: stub,
    elements: {target: {focus() {}}, start: {}, end: {}, routing: {}},
    addEventListener(name, handler) { handlers[name] = handler; },
    querySelector(selector) { return (children[selector] ??= stub()); },
    createTHead() { return this; },
    createTBody() { return this; },
    insertRow() { return this; },
    insertCell() { return stub(); },
    append() {},
    replaceChildren() {},
    setAttribute() {},
    focus() {},
    reset() {},
  };
}

const document = stub();
const form = document.querySelector("#instruction-form");
const open = document.querySelector("#open-draft");
const posted = [];
let basis = 0;
let drafts = 0;
let respond;
let refresh;

const overview = {instruction_counts: {}, abnormal_counts: {}};

async function fetch(path, options = {}) {
  if (options.method === "POST") {
    posted.push(JSON.parse(options.body));
    return respond();
  }
  const data = path === "/api/overview" ? overview : [];
  return {ok: true, headers: {get: () => `2026-12-22T00:00:${String(++basis).padStart(2, "0")}Z`}, json: async () => data};
}

const context = {
  document, fetch, Intl, Date, Object, Promise, JSON, Number, String, Math, Node: class {},
  AbortController, URLSearchParams, location: {hash: ""},
  crypto: {randomUUID: () => `draft-${++drafts}`},
  window: {addEventListener() {}, confirm: () => true, setInterval: handler => { refresh = handler; }},
};

const settle = () => new Promise(resolve => setImmediate(resolve));
const unknown = () => { throw new Error("connection lost"); };
const status = code => () => ({ok: false, status: code, json: async () => ({})});

async function submit(response) {
  respond = response;
  await refresh();
  await settle();
  await form.handlers.submit({preventDefault() {}});
  return posted.at(-1);
}

(async () => {
  vm.runInNewContext(fs.readFileSync(process.argv[2], "utf8"), context);
  await settle();
  Object.assign(form.elements.start, {value: "2026-12-22T10:00"});
  Object.assign(form.elements.end, {value: "2026-12-22T11:00"});
  form.elements.routing.value = "";
  open.handlers.click();
  form.elements.target.value = "10";

  const first = await submit(unknown);
  assert.deepEqual(await submit(unknown), first, "retry after unknown result");
  assert.deepEqual(await submit(status(503)), first, "retry after 503");
  assert.deepEqual(await submit(status(409)), first, "retry after 5xx");

  const rebuilt = await submit(unknown);
  assert.notEqual(rebuilt.basis_as_of, first.basis_as_of, "4xx clears the stored body");

  form.elements.target.value = "20";
  const changed = await submit(unknown);
  assert.equal(changed.target_reduction_kw, "20.000", "changed input builds a new body");

  open.handlers.click();
  form.elements.target.value = "20";
  const redrafted = await submit(unknown);
  assert.equal(redrafted.instruction_id, "draft-2", "new draft builds a new body");
})().catch(error => {
  console.error(error.message);
  process.exit(1);
});

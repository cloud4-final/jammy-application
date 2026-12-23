"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

function stub() {
  const handlers = {};
  const children = {};
  const target = {
    handlers,
    style: {setProperty() {}},
    dataset: {},
    classList: {add() {}},
    elements: {target: stub.input(), start: stub.input(), end: stub.input(), routing: stub.input(), text: stub.input(), abnormal: stub.input()},
    children: [],
    addEventListener(name, handler) { handlers[name] = handler; },
    getElementById(id) { return (children[id] ??= stub()); },
    querySelector(selector) { return (children[selector] ??= stub()); },
    querySelectorAll() { return []; },
    getAttribute() { return ""; },
  };
  return new Proxy(target, {
    get(object, name) {
      if (name in object || typeof name === "symbol") return object[name];
      if (["content", "firstElementChild", "lastElementChild"].includes(name)) return (object[name] = stub());
      if (["textContent", "className", "namespaceURI", "value"].includes(name)) return "";
      if (["hidden", "disabled", "open"].includes(name)) return false;
      return () => stub();
    },
  });
}
stub.input = () => ({value: "", checked: false, focus() {}});

const document = stub();
const form = document.getElementById("instruction-form");
const open = document.getElementById("open-draft");
const fields = document.getElementById("draft-fields");
const edit = document.getElementById("close-draft");
const posted = [];
let basis = 0;
let drafts = 0;
let respond;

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
  document, fetch, Intl, Date, Object, Promise, JSON, Number, String, Math, Set, Map, Node: class {},
  AbortController, URLSearchParams, location: {hash: "#/none"},
  crypto: {randomUUID: () => `draft-${++drafts}`},
  window: {addEventListener() {}, setInterval() {}, scrollTo() {}, getSelection: () => ({isCollapsed: true})},
};

const settle = () => new Promise(resolve => setTimeout(resolve, 5));
const unknown = () => { throw new Error("connection lost"); };
const status = code => () => ({ok: false, status: code, json: async () => ({})});

async function press() {
  form.handlers.submit({preventDefault() {}});
  await settle();
}

async function submit(response) {
  respond = response;
  if (!fields.hidden) await press();
  assert.equal(fields.hidden, true, "review is shown before sending");
  const before = posted.length;
  await press();
  assert.equal(posted.length, before + 1, "one request is sent");
  return posted.at(-1);
}

(async () => {
  vm.runInNewContext(fs.readFileSync(process.argv[2], "utf8"), context);
  await settle();
  open.handlers.click();
  form.elements.target.value = "10";

  const first = await submit(unknown);
  assert.equal(posted.length, 1);
  assert.deepEqual(await submit(unknown), first, "retry after unknown result");
  assert.deepEqual(await submit(status(503)), first, "retry after 503");
  edit.handlers.click();
  assert.equal(fields.hidden, false, "edit returns to the form");
  assert.deepEqual(await submit(status(409)), first, "unchanged review after 5xx");
  assert.equal(fields.hidden, false, "4xx returns to the form");

  const rebuilt = await submit(unknown);
  assert.notEqual(rebuilt.basis_as_of, first.basis_as_of, "4xx clears the stored body");

  edit.handlers.click();
  form.elements.target.value = "20";
  const changed = await submit(unknown);
  assert.equal(changed.target_reduction_kw, "20.000", "changed input builds a new body");

  open.handlers.click();
  form.elements.target.value = "20";
  const redrafted = await submit(unknown);
  assert.equal(redrafted.instruction_id, "draft-2", "new draft builds a new body");

  let finish;
  respond = () => new Promise(resolve => { finish = resolve; });
  await press();
  open.handlers.click();
  assert.equal(drafts, 2, "no new draft while a request is pending");
  finish(status(503)());
  await settle();
  assert.deepEqual(await submit(unknown), redrafted, "the pending draft is kept");

  const sent = posted.length;
  open.handlers.click();
  form.elements.target.value = "20";
  form.elements.end.value = "2099-01-01T00:00";
  await press();
  assert.equal(fields.hidden, false, "an end more than 15 minutes ahead is not reviewed");
  assert.equal(posted.length, sent);
})().catch(error => {
  console.error(error.stack);
  process.exit(1);
});

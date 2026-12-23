// Node end of the live browser check: renders the real widget in jsdom and routes each
// action it sends to the Python controller (live_bridge.py), applying the traits it changes.
const path = require("path"), cp = require("child_process"), readline = require("readline");
const { JSDOM } = require(process.env.JSDOM_HOME ? path.join(process.env.JSDOM_HOME, "node_modules", "jsdom") : "jsdom");
module.exports = async function live() {
  const py = cp.spawn(process.env.PV2FAB_PYTHON || "python", ["-m", "tests.purview_to_fabric.js.live_bridge"], { stdio: ["pipe", "pipe", "inherit"] });
  const rl = readline.createInterface({ input: py.stdout });
  const waiting = [], received = [];
  rl.on("line", (l) => {
    if (!l.startsWith("@@")) return;
    const message = JSON.parse(l.slice(2));
    const resolve = waiting.shift();
    if (resolve) resolve(message);
    else received.push(message);
  });
  const next = () => received.length ? Promise.resolve(received.shift()) : new Promise((r) => waiting.push(r));
  const esm = await next(); const first = await next();
  const traits = first.traits;
  const dom = new JSDOM("<!doctype html><html><body><div id=host></div></body></html>", { pretendToBeVisual: true, url: "http://localhost/" });
  const errors = [];
  dom.window.addEventListener("error", (e) => errors.push("window error: " + (e.error && e.error.stack || e.message)));
  for (const k of ["window", "document", "navigator", "HTMLElement", "Node", "Event", "KeyboardEvent", "MouseEvent", "getComputedStyle", "requestAnimationFrame", "localStorage", "CustomEvent", "Blob", "URL"]) { try { global[k] = k === "window" ? dom.window : dom.window[k]; } catch (e) {} }
  global.requestAnimationFrame = dom.window.requestAnimationFrame ? dom.window.requestAnimationFrame.bind(dom.window) : (f) => setTimeout(f, 0);
  console.error = (...a) => errors.push("console.error: " + a.join(" "));
  const listeners = {}, queue = [], sent = [], customs = [];
  const model = {
    get: (k) => traits[k],
    set: (k, v) => { traits[k] = v; if (k === "pending_action") { queue.push(v); sent.push(v); } (listeners["change:" + k] || []).forEach((f) => f()); },
    on: (e, f) => { (listeners[e] = listeners[e] || []).push(f); }, off() {}, save_changes() {},
    // Custom messages (the one-shot secret message) reach the controller in order with actions.
    send: (content) => { customs.push(content); queue.push({ action: "__custom", content }); },
  };
  const apply = (changed) => { for (const [k, v] of Object.entries(changed)) { traits[k] = v; (listeners["change:" + k] || []).forEach((f) => f()); } };
  const mod = await import(require("url").pathToFileURL(esm.path).href);
  const el = dom.window.document.getElementById("host");
  mod.default.render({ model, el });
  const frame = () => new Promise((r) => setTimeout(r, 30));
  const step = async () => {
    await frame();
    if (!queue.length) return null;
    const a = queue.shift();
    py.stdin.write(JSON.stringify(a) + "\n");
    apply((await next()).traits);
    await frame();
    return a;
  };
  const settle = async () => {
    await frame();
    while (queue.length) await step();
  };
  const W = dom.window;
  const click = async (n) => { n.dispatchEvent(new W.MouseEvent("pointerdown", { bubbles: true })); n.dispatchEvent(new W.MouseEvent("mousedown", { bubbles: true })); n.dispatchEvent(new W.MouseEvent("click", { bubbles: true })); await settle(); };
  const key = async (target, k, opts = {}) => { const e = new W.KeyboardEvent("keydown", Object.assign({ key: k, bubbles: true, cancelable: true }, opts)); target.dispatchEvent(e); await settle(); return e; };
  const type = async (n, v) => { n.focus(); n.value = v; n.dispatchEvent(new W.Event("input", { bubbles: true })); await settle(); };
  const close = () => { py.stdin.end(); };
  return { dom, W, el, $: (s) => el.querySelector(s), $$: (s) => [...el.querySelectorAll(s)], model, traits, sent, customs, errors, step, settle, click, key, type, close, apply };
};

// A draft whose simulation fails never keeps showing "Simulating"; the status says why
// and Save stays available.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, click, errors, W } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="policy"]'));
  for (let i = 0; i < 20 && !$('[data-pol-enabled="reuse-same-named-domain"]'); i++) { await wait(50); await t.settle(); }
  const toggle = $('[data-pol-enabled="reuse-same-named-domain"]');
  out(!!toggle, "the rules are listed");
  toggle.checked = false;
  toggle.dispatchEvent(new W.Event("change", { bubbles: true }));
  out(/Simulating/.test(($('[data-testid="policy-impact"]') || {}).textContent || ""), "an edit shows Simulating while it runs");
  await wait(400); await t.settle(); await wait(50); await t.settle();
  out(!!t.sent.find((m) => m.action === "policy_simulate"), "the edit is simulated");
  out((t.traits.done || {}).ok === false, "the simulation failed");
  out(!/Simulating/.test(($('[data-testid="policy-impact"]') || {}).textContent || ""), "Simulating ends when the simulation fails");
  out(/could not read the plan/.test((t.traits.status || {}).message || ""), "the status says why: " + ((t.traits.status || {}).message || "").slice(0, 100));
  out(/Unsaved draft/.test(($('[data-testid="policy-actions"]') || {}).textContent || ""), "the draft stays");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });
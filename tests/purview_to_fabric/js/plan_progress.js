// Live run 1221: Plan said "0 changes need you" and "99% decided · 28 of 28 changes".
// The percentage is the shown numerator over the shown denominator.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, click, errors } = t;
  const doc = t.dom.window.document;
  t.W.HTMLElement.prototype.scrollIntoView = () => {};
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const hero = () => ($('[data-testid="decide-hero"]') || {}).textContent || "";
  const consistent = (text) => {
    const m = /(\d+)% decided \u00b7 ([\d,]+) of ([\d,]+)/.exec(text);
    if (!m) return false;
    const [pct, a, b] = [Number(m[1]), Number(m[2].replace(/,/g, "")), Number(m[3].replace(/,/g, ""))];
    return a === b ? pct === 100 : pct < 100 && Math.abs(pct - (100 * a) / b) <= 1;
  };
  await click($('[data-step="plan"]'));
  for (let i = 0; i < 6 && !$('[data-testid="decide-hero"]'); i++) await t.settle();
  out(consistent(hero()), "the hero's percentage matches its numbers: " + JSON.stringify(hero().replace(/\s+/g, " ").slice(0, 160)));
  // An open question that changes nothing (every change of its group waits).
  const decide = JSON.parse(JSON.stringify(t.traits.decide));
  const wl = decide.worklist;
  wl.rows = (wl.rows || []).map((r) => Object.assign(r, { done: true }));
  wl.rows.push({ id: "dest.collection|@empty|*", type: "dest", label: "Empty", gid: "collection|@empty|*", count: 0, status: "open", tier: "low", from: { name: "Empty" }, to: { name: "0 shortcuts" }, where: [], items: [] });
  wl.left = 1;
  wl.changes = 0; wl.pending_changes = 0;
  const home = JSON.parse(JSON.stringify(t.traits.home || {}));
  home.queues = Object.assign({}, home.queues, { needs: 0 });
  const policy = JSON.parse(JSON.stringify(t.traits.policy || {}));
  if (policy.counts) policy.counts.left = 0;
  t.model.set("home", home);
  t.model.set("policy", policy);
  t.model.set("decide", decide);
  await t.settle();
  out(consistent(hero()), "with an open question that changes nothing: " + JSON.stringify(hero().replace(/\s+/g, " ").slice(0, 160)));
  out(!errors.length, "no errors " + errors.join(" | "));
  t.close();
  process.exit(results.every(Boolean) ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

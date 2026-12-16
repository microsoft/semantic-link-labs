// A Low destination: its best guess is still option 1, in the mapping card's words,
// never preselected; picking it answers the question.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, apply, traits } = t;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  await click($('[data-step="plan"]'));
  const d = JSON.parse(JSON.stringify(traits.decide));
  const r = ((d.worklist || {}).rows || []).find((x) => x.rec && x.rec.workspace && !x.done);
  out(!!r, "a destination question with a recommendation");
  r.rec.confidence = "low";
  apply({ decide: d });
  await click($(`[data-wl-pick="${r.id}"]`) || $('[data-testid="plan-view-worklist"]'));
  const opts = $$('[data-testid="q-options"] .pv2fab-qopt');
  const first = opts.length ? opts[0].textContent : "";
  const where = text(".gl-where").replace(/\s+/g, " ");
  const place = [r.rec.domain && r.rec.domain.name, r.rec.workspace.name, r.rec.lakehouse && r.rec.lakehouse.name].filter(Boolean);
  out(/^1\s*Use the best guess:/.test(first.trim()) && /\(Low\)/.test(first) && place.every((n) => first.includes(n)), "option 1 is the best guess, labeled Low: " + first.trim().slice(0, 120));
  out(/Best guess/.test(where) && place.every((n) => where.includes(n)), "the mapping card calls it Best guess, the same place: " + where);
  out(!$(".pv2fab-qopt.on") && $("[data-q-confirm]").disabled, "a Low best guess is not preselected");
  await click(opts[0]);
  out(!$("[data-q-confirm]").disabled, "picking it enables Confirm");
  await click($("[data-q-confirm]"));
  const sent = t.sent.filter((m) => m.action === "dest_set").pop() || {};
  out(sent.gid === r.gid && ((sent.value || {}).workspace || {}).id === r.rec.workspace.id, "confirming records the best guess as the answer");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

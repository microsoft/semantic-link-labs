// Ren was handed the Finance work with its connection still open: he decides first (a
// temporary step in run mode), then approves and runs it from Your requests.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, type, errors, settle } = t;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  for (let i = 0; i < 10 && !$('[data-testid="your-requests"]'); i++) await settle();
  out(/2 still need a decision \(connection/.test(text('[data-testid="req-step-decide"]')), "Your requests says what is left for Ren: " + text('[data-testid="req-step-decide"]').trim().slice(0, 160));
  await click($('[data-testid="req-decide"]'));
  const steps = $$("[data-rail] [data-step]").map((b) => b.dataset.step);
  out(steps.includes("plan") && steps.length === 3, "Decide first adds a step to the run-mode rail: " + steps.join(", "));
  for (let i = 0; i < 10 && !$("[data-wl-apply]"); i++) await settle();
  out(!!$('[data-testid="wl-assigned-tier"]'), "the Worklist leads with what is assigned to Ren");
  const card = text('[data-testid="wl-card"]');
  out(/contosofin/.test(card) && /Which connection should Fabric use for/.test(card), "and opens on the Finance connection card: " + card.slice(0, 80));
  const apply = $("[data-wl-apply]");
  const field = $('[data-testid="wl-card"] [data-group-value]');
  const fin = (t.traits.connections || []).find((c) => /finance/.test(c.name || ""));
  out(apply.dataset.rec !== undefined || (!!field && !!fin), "with a recommended or listed connection" + (apply.dataset.rec !== undefined ? " (recommended)" : ""));
  if (apply.dataset.rec === undefined && field && fin) await type(field, fin.id);
  await click($("[data-wl-apply]"));
  for (let i = 0; i < 10 && !$("[data-ask-approve]:not([disabled])"); i++) await settle();
  await click($('[data-step="requests"]'));
  out(/Approve 2/.test(text('[data-testid="req-approve"]')), "after Apply, Your requests offers: " + text('[data-testid="req-approve"]'));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

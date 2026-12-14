// Ren was asked to decide the Finance connection Adi left open, then approve and run it.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, type, errors, settle } = t;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  await click($('[data-step="run"]'));
  for (let i = 0; i < 10 && !$('[data-testid="run-asked"]'); i++) await settle();
  out(/2 still needs? your decision \(connection/.test(text('[data-testid="run-asked"]')), "Run says what is left for Ren: " + text('[data-testid="run-asked"]').trim().slice(0, 160));
  await click($('[data-testid="run-asked-decide"]'));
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
  await click($('[data-step="run"]'));
  out(/Approve these 2/.test(text('[data-testid="run-asked"]')), "after Apply, Run offers: " + text('[data-testid="run-asked"] [data-ask-approve]'));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

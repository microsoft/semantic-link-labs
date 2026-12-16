// Round-8 UX: "This run" counts only this run's own outcomes (never checks of earlier
// work), shows an undo run's result, the Ready tile drops as soon as work is approved,
// and closeout exports can be requested while another one is working.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "").trim();
  const tile = (name) => { const el = $$(".pv2fab-rfig").find((x) => x.textContent.includes(name)); return el ? Number(el.querySelector("b").textContent.replace(/\D/g, "")) : NaN; };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="run"]'));

  // 3. Approving one drops Ready to approve at once.
  const ready = tile("ready");
  await click($$('[data-testid="ready-pick"]').find((c) => /certified/.test(c.closest('[data-testid="ready-row"]').textContent)));
  await click($('[data-testid="approve-selected"]'));
  out(tile("approved") === 1 && tile("ready") === ready - 1, `after approving 1: Ready ${tile("ready")} (was ${ready}), Approved ${tile("approved")}`);
  out(new RegExp(`Approve all ${ready - 1}`).test(text('[data-testid="approve-ready"]')), "the approve-all button counts the same: " + text('[data-testid="approve-ready"]'));

  // 1. A run of one: only its own outcome, never checks of earlier work.
  await click($('[data-run-tab="run"]')); await click($("[data-execute]"));
  for (let i = 0; i < 20 && (t.traits.execution || {}).running; i++) await t.settle();
  out(text('[data-run-outcome="done"]') === "1 applied" && text('[data-run-outcome="needs"]') === "0 blocked", "one-op run: " + text('[data-testid="run-result"]'));
  // The notebook also reports checks of earlier work (changed in Fabric, verified).
  t.apply({ execution: Object.assign({}, t.traits.execution, { drifted: 3, verified: 2 }) }); await t.settle();
  out(text('[data-run-outcome="manual"] b') === "0", "changed-in-Fabric checks are not this run's attention: " + text('[data-testid="run-result"]'));

  // 2. An undo run shows its own result.
  await click($('[data-step="history"]'));
  await click($('[data-hist-tab="applied"]'));
  await click($("[data-undo-select]"));
  await click($('[data-testid="undo-plan"]'));
  await click($('[data-testid="undo-approve"]'));
  await click($('[data-testid="undo-execute"]'));
  await click($('[data-step="run"]'));
  out(text('[data-run-outcome="done"]') === "1 reversed" && text('[data-run-outcome="needs"]') === "0 blocked", "after the undo: " + text('[data-testid="run-result"]'));

  // 4. Exports never lock each other.
  await click($('[data-step="verify"]'));
  await click($('[data-verify-tab="report"]'));
  await click($('[data-closeout]') || $('[data-testid="closeout-generate"]') || doc.createElement("i"));
  const summary = $('[data-testid="closeout-export-summary"]');
  if (summary) {
    t.apply({ busy: true }); await t.settle();
    out(!$('[data-testid="closeout-export-html"]').disabled, "HTML can be requested while another step works");
    t.apply({ busy: false }); await t.settle();
  } else out(true, "(no closeout card in this estate)");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

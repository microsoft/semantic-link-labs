// Undo from History (FR-19): plan undo -> approve -> execute, with the buttons usable
// as soon as each step is done, and the undone operation marked as undone.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  const enabled = (s) => { const b = $(s); return !!b && !b.disabled; };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="run"]'));
  await click($("[data-approve]"));
  await click($('[data-run-tab="run"]')); await click($("[data-execute]"));
  for (let i = 0; i < 20 && (t.traits.execution || {}).running; i++) await t.settle();
  await click($('[data-step="history"]'));
  await click($('[data-hist-tab="applied"]'));
  const pick = $("[data-undo-select]");
  out(!!pick, "an applied operation can be selected for undo");
  await click(pick);
  out(enabled('[data-testid="undo-plan"]'), "Plan undo is enabled once one is selected");
  await click($('[data-testid="undo-plan"]'));
  out(/Undo planned: 1 ready/.test((t.traits.status || {}).message || ""), "undo planned: " + ((t.traits.status || {}).message || "").slice(0, 60));
  out(!t.traits.busy && enabled('[data-testid="undo-approve"]'), "Approve reversal is enabled after planning");
  // The race seen in Fabric: the plan arrives while the notebook is still busy.
  t.apply({ busy: true }); t.apply({ undo: Object.assign({}, t.traits.undo) }); await t.settle();
  t.apply({ busy: false }); await t.settle();
  out(enabled('[data-testid="undo-approve"]'), "Approve stays usable when the plan was drawn while busy");
  await click($('[data-testid="undo-approve"]'));
  out(enabled('[data-testid="undo-execute"]'), "Execute approved undo is enabled after approving");
  await click($('[data-testid="undo-execute"]'));
  out(/Undo finished: 1 reversed/.test((t.traits.status || {}).message || ""), "undo ran: " + ((t.traits.status || {}).message || "").slice(0, 60));
  const undone = $$('[data-testid="history-undone"]');
  out(undone.length === 1 && /Undone/.test(undone[0].closest("tr").textContent), "the undone operation is marked Undone in History");
  out(/Reverses/.test(text('[data-pane="history"]')), "and the reversal is linked to it");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

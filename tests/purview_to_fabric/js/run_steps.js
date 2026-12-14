// Run (UX v3): a four-step stepper that doubles as the tabs: Approve, Run, Manual tasks, Results.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, key, traits } = t;
  const doc = t.dom.window.document;
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  const ok = (cond, text) => { console.log((cond ? "OK   " : "FAIL ") + text); if (!cond) process.exitCode = 1; };
  await click($('[data-step="run"]'));
  const tabs = $$('[data-testid="run-stepper"] [role="tab"]');
  ok(tabs.map((b) => b.dataset.runTab).join() === "approve,run,tasks,results" && tabs[0].getAttribute("aria-selected") === "true", "Run opens on Approve, with four steps");
  ok(/\d+ ready/.test(tabs[0].textContent), "the Approve step counts what is ready: " + tabs[0].textContent);
  ok($$('[data-testid^="run-source-"]').length === 3 && $('[data-testid="approve-ready"]') && $('[data-testid="run-choose"]'), "Approve: a card per decision source, Approve all and the individual changes");
  // Arrow keys move between the steps.
  await key(tabs[0], "ArrowRight");
  ok($('[data-testid="run-panel-run"]') && doc.activeElement && doc.activeElement.dataset.runTab === "run", "ArrowRight moves to Run and keeps focus on the tab");
  ok($('[data-testid="run-prerun"]') && $$('[data-testid="run-check"]').length === 3, "Run: the pre-run check lists permissions, connections and capacity");
  ok(/Nothing approved yet/.test($('[data-testid="run-panel-run"]').textContent), "no waves before anything is approved");
  await click($('[data-run-tab="approve"]'));
  await click($('[data-testid="approve-ready"]'));
  await click($('[data-run-tab="run"]'));
  const waves = $$('[data-testid="run-wave"]');
  ok(waves.length > 0 && waves[0].dataset.wave === "structure", "approved changes are listed by wave, structure first");
  await click($("[data-execute]"));
  ok(traits.plan.stats.applied > 0, "Run approved applies them");
  await click($('[data-run-tab="results"]'));
  ok($$('[data-testid="result-row"]').length === traits.plan.stats.outcomes && $('[data-testid="results-filter-not_ready"]') && $("[data-readiness]"), "Results: one row per change run, Created but not ready and Check readiness");
  await click($('[data-run-tab="tasks"]'));
  const all = $$('[data-testid="manual-task"]').length;
  await click($('[data-testid="manual-filter-todo"]'));
  ok(traits.view_manual.params.show === "todo" && $$('[data-testid="manual-task"]').length <= all, "Manual tasks filter to what is left to do");
  console.log(t.errors.length ? "ERRORS:\n" + t.errors.join("\n") : "no errors");
  t.close(); process.exit(t.errors.length ? 1 : process.exitCode || 0);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

// Round-6 UX: the way to connect leads Home when Purview is not readable; a clicked
// button shows it is working; Run's counts say "running" until the results arrive, and
// this run's outcomes are shown apart from earlier runs.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, W } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  const press = (b) => { b.dispatchEvent(new W.MouseEvent("pointerdown", { bubbles: true })); b.dispatchEvent(new W.MouseEvent("click", { bubbles: true })); };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());

  // 1. Purview not readable (a kernel restart): Connect to Purview leads Home.
  await click($('[data-step="overview"]'));
  out(!$('[data-testid="home-connect-cta"]'), "no call to connect while Purview is readable");
  const connection = Object.assign({}, t.traits.connection, { purview_sign_in_needed: true, source_access: { available: false, detail: "Sign in again." } });
  t.apply({ connection }); await t.settle();
  const cta = $('[data-testid="home-connect-cta"]');
  out(!!cta && /Connect to Purview/.test(cta.textContent) && !!$('[data-testid="home-sign-in"][data-home-sign-in]'), "Home leads with Connect to Purview and a Sign in button");
  out(!!cta && cta.compareDocumentPosition($("[data-home]")) & 4, "above everything else on Home");
  out($("[data-connect-box]").open, "and the connection section is expanded");
  $("[data-connect-box]").open = false;
  await click($('[data-testid="home-connection-settings"]'));
  out($("[data-connect-box]").open, "Connection settings opens it again");
  t.apply({ connection: Object.assign({}, connection, { purview_sign_in_needed: false, source_access: { available: true } }) }); await t.settle();
  out(!$('[data-testid="home-connect-cta"]'), "the call to connect goes once Purview is readable");

  // 2. A clicked button shows that it is working, until the notebook finishes.
  await click($('[data-step="run"]'));
  const pick = $$('[data-testid="ready-pick"]');
  await click(pick[0]);
  const approve = $('[data-testid="approve-selected"]');
  press(approve);
  const working = $('[data-testid="approve-selected"]');
  out(working && working.hasAttribute("data-working") && working.getAttribute("aria-busy") === "true" && !!working.querySelector(".slls-pv2fab-spin"), "the clicked button shows a spinner and aria-busy");
  out(/working/.test(working ? working.textContent : "") && $("[data-status]").getAttribute("role") === "status" && /sent to the notebook/.test(text("[data-status]")), "screen readers hear it: " + text("[data-status]").slice(0, 70));
  await t.settle();
  out(!$("[data-working]"), "the indicator goes when the notebook is done");

  // 3. Run's counts say running while it runs, and are current when it finishes.
  await click($('[data-run-tab="run"]')); press($("[data-execute]"));
  out(/approved and running/.test(text('[data-testid="run-total"]')), "while running: " + text('[data-testid="run-total"]'));
  out(!!$("[data-execute][data-working]"), "Execute shows it is working");
  await t.settle();
  for (let i = 0; i < 20 && (t.traits.execution || {}).running; i++) await t.settle();
  out(!/approved and/.test(text('[data-testid="run-total"]')) && /In total: 1 applied/.test(text('[data-testid="run-total"]')), "after the run: " + text('[data-testid="run-total"]'));
  out(text('[data-run-outcome="done"]').trim() === "1 applied" && text('[data-run-outcome="needs"]').trim() === "0 blocked", "this run's result: " + text('[data-testid="run-result"]'));

  // 4. A second run shows its own result next to the total.
  await click($('[data-run-tab="approve"]'));
  await click($('[data-testid="ready-pick"]'));
  await click($('[data-testid="approve-selected"]'));
  await click($('[data-run-tab="run"]')); await click($("[data-execute]"));
  for (let i = 0; i < 20 && (t.traits.execution || {}).running; i++) await t.settle();
  out(text('[data-run-outcome="done"]').trim() === "1 applied" && text('[data-run-outcome="needs"]').trim() === "0 blocked" && /In total: 2 applied/.test(text('[data-testid="run-total"]')), "second run: " + text('[data-testid="run-result"]') + " / " + text('[data-testid="run-total"]'));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

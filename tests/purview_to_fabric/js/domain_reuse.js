// An existing Fabric domain (FR-20, FR-88): its own card offers Reuse (High), Defer or
// Rename; reusing it lets its settings be approved and run.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  const status = () => ((t.traits.status || {}).message || "");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="plan"]'));
  // Rail rows are redrawn on each click: look them up again every time.
  const visit = async (re, done) => {
    const ids = $$("[data-wl-pick]").filter((b) => re.test(b.textContent)).map((b) => b.dataset.wlPick);
    for (const id of ids) {
      const b = $$("[data-wl-pick]").find((x) => x.dataset.wlPick === id);
      if (!b) continue;
      await click(b);
      if (done()) return true;
    }
    return false;
  };
  const open = (re) => visit(re, () => /Use the existing Fabric domain/.test(text("h2.pv2fab-qtitle")) && re.test(text("h2.pv2fab-qtitle")));
  out(await open(/Sales/), "Sales has its own Reuse card");
  out(/High/i.test(text('[data-testid="wl-rec"]')) && /Reuse the Fabric domain .Sales./.test(text('[data-testid="wl-rec"]')), "Reuse is recommended, High: " + text('[data-testid="wl-rec"]').slice(0, 70));
  out(/Or instead: .*rename it/.test(text('[data-testid="wl-also"]')), "Rename is offered as the alternative: " + text('[data-testid="wl-also"]'));
  out($$("[data-q-opt]").some((b) => /keep it for later|preserved|defer/i.test(b.textContent)), "and Defer can be chosen");
  out(await open(/Plant Ops/), "Plant Ops, which also exists, has its own Reuse card");
  await open(/Sales/);
  await click($('[data-wl-apply][data-rec]'));
  out(/Recorded|Applied|decision/i.test(status()) || t.sent.some((m) => m.action === "bulk"), "Reuse applied: " + status().slice(0, 70));
  // The administrators setting of Sales: the gov-sales-admins group, High.
  let granted = await visit(/Sales/, () => /gov-sales-admins/.test(text('[data-testid="wl-rec"]')));
  if (granted) await click($('[data-wl-apply][data-rec]'));
  out(granted, "the administrators setting recommends gov-sales-admins and is approved for granting");
  await click($('[data-step="run"]'));
  const pick = $$('[data-testid="ready-pick"]').find((c) => /Domain role/.test(c.closest('[data-testid="ready-row"]').textContent));
  out(!!pick, "the setting is ready to run (no longer waiting for the domain)");
  if (pick) {
    await click(pick);
    await click($('[data-testid="approve-selected"]'));
    out(/including 1 ready (?:operation|change)\(s\) they depend on/.test(status()), "approving it adds the reused domain: " + status().slice(0, 90));
    await click($('[data-run-tab="run"]')); await click($("[data-execute]"));
    for (let i = 0; i < 20 && (t.traits.execution || {}).running; i++) await t.settle();
    out(((t.traits.execution || {}).applied || 0) >= 2 && !((t.traits.execution || {}).blocked || 0), "both ran: " + JSON.stringify(t.traits.execution || {}).slice(0, 80));
  }
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

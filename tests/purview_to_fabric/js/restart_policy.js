// Fabric round 13: after a kernel restart with a policy adopted, Decide shows the saved
// plan with its policy, without a Build plan click and without signing in to Purview.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  // Policy is its own rail step now (no generic "Decide" tab); go straight to it.
  await click($('[data-step="policy"]'));
  await t.settle(); await new Promise((r) => setTimeout(r, 300)); await t.settle();
  out(!$("[data-plan]") || !/Build plan/.test(($("[data-plan]") || {}).textContent || ""), "no Build plan click is needed");
  out(!!$('[data-testid="policy-current"]'), "the saved policy's adopted profile is shown, not the choose-a-policy prompt");
  const tabs = $$('[data-testid="decide-tabs"] [role="tab"]').map((b) => b.textContent.replace(/\d[\d,]*$/, "").trim());
  out(tabs.includes("Rules") && tabs.includes("Structure") && tabs.includes("People and access"), "the Policy section tabs are shown: " + tabs.join(", "));
  out(/saved plan revision/.test((t.traits.status || {}).message || ""), "the saved revision is shown: " + ((t.traits.status || {}).message || "").slice(0, 80));
  out(!t.sent.some((m) => m.action === "plan" && !m.saved), "nothing is planned again");
  await click($('[data-step="plan"]'));
  const hero = ($('[data-testid="decide-hero"]') || {}).textContent || "";
  const left = ($('[data-testid="decisions-left"]') || {}).textContent || "";
  out(/^\d+$/.test(left.trim()) && /open decisions?/i.test(hero), "Questions shows the questions left: " + left.trim() + " / " + hero.trim().slice(0, 60));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

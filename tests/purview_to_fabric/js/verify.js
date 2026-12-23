// Verify (UX v3): a verdict, five gates from live state, and Coverage / Outstanding work / Sign-off / Report tabs.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, key, traits, W } = t;
  const doc = t.dom.window.document;
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  const ok = (cond, text) => { console.log((cond ? "OK   " : "FAIL ") + text); if (!cond) process.exitCode = 1; };
  let copied = "";
  Object.defineProperty(W.navigator, "clipboard", { configurable: true, value: { writeText: async (x) => { copied = x; } } });
  doc.execCommand = () => { const ta = [...doc.querySelectorAll("textarea[readonly]")].pop(); if (ta) copied = ta.value; return true; };
  await click($('[data-step="verify"]'));
  const gates = $$('[data-testid="verify-gates"] [data-gate]');
  ok(gates.length === 5, "five gates");
  const open = gates.filter((g) => g.dataset.ok !== "true").length;
  ok(open > 0 && new RegExp(`${open} of 5 gates open`).test($('[data-testid="verify-verdict"]').textContent), "the verdict counts the open gates");
  ok(gates.every((g) => g.dataset.ok === "true" || g.querySelector("button, a")), "every open gate links to its fix");
  const tabs = $$('[role="tab"][data-verify-tab]');
  ok(tabs.map((b) => b.dataset.verifyTab).join() === "coverage,outstanding,signoff,report", "four tabs: " + tabs.map((b) => b.textContent).join(", "));
  await key(tabs[0], "ArrowRight");
  ok($('[data-testid="verify-panel-outstanding"]') && doc.activeElement && doc.activeElement.dataset.verifyTab === "outstanding", "ArrowRight moves to Outstanding work and keeps focus");
  ok(traits.view_tasks && traits.view_tasks.params.open, "Outstanding work asks for open work only");
  const chip = $$('[data-testid="owner-chip"]').find((b) => !b.disabled);
  if (chip) {
    await click(chip);
    ok(traits.view_tasks.params.actor === chip.dataset.owner && traits.view_tasks.params.open, "an owner chip filters the outstanding list to that owner");
  } else ok($('[data-testid="verify-outstanding"]'), "outstanding work renders");
  await click($('[data-verify-tab="signoff"]'));
  ok($$("[data-cont-status]").length > 0 && $("[data-cont-save]"), "Sign-off records evidence per check");
  ok($$('[data-cont-status] option').some((o) => o.value === "not_applicable"), "a check can be Not applicable");
  await click($('[data-testid="signoff-copy"]'));
  ok(/How to verify/.test(copied) && /Confirmed or Not applicable/.test(copied), "Copy request writes the customer request to the clipboard");
  await click($('[data-verify-tab="report"]'));
  await click($("[data-closeout]"));
  ok($('[data-testid="closeout-card"]') && $("[data-readiness-download]"), "Report: the closeout and the downloads");
  ok($$('[data-testid="report-row"]').length === 1, "the generated closeout is listed under past reports");
  // Training findings: the gate passed while the closeout said Not complete (kept fields not accepted).
  const lost = () => $('[data-testid="verify-gates"] [data-gate="lost"]');
  const kept = () => $('[data-closeout-check="kept_accepted"]');
  ok(kept() && /Not met/.test(kept().textContent), "a fresh closeout waits for a person to accept the kept fields");
  ok(lost().dataset.ok === "false" && /Accept the fields kept in Purview|can't be verified/.test(lost().textContent), "so Nothing silently lost stays open and names the step: " + lost().textContent);
  if ($("[data-closeout-accept]")) {
    await click($("[data-closeout-accept]"));
    ok(/Met/.test(kept().textContent) && !/Accept the fields kept/.test(lost().textContent), "accepting them clears that step from the gate");
  }
  await click($('[data-verify-tab="coverage"]'));
  const n = $("[data-cov-open]");
  ok(n, "Coverage lists counts per source type");
  if (n) {
    const stype = n.dataset.covOpen;
    await click(n);
    ok(traits.objects && traits.objects.params && traits.objects.params.stype === stype && $('[data-testid="x-stype"]'), "a coverage count opens Plan › Explore on that source type");
    await click($("[data-x-stype-clear]"));
    ok(!traits.objects.params.stype && !$('[data-testid="x-stype"]'), "and Show every source type clears it");
  }
  console.log(t.errors.length ? "ERRORS:\n" + t.errors.join("\n") : "no errors");
  t.close(); process.exit(t.errors.length ? 1 : process.exitCode || 0);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

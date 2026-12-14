// Hold the saved-plan response, as in Fabric's auto-height notebook output.
const assert = require("node:assert/strict");
const live = require("./live.js");
(async () => {
  const t = await live();
  try {
    // Let Overview's summary arrive, but not the full plan or its pages.
    while (!t.traits.home || !t.traits.home.queues) {
      const request = await t.step();
      assert(request && request.action !== "plan", "Overview does not wait for the plan");
    }
    // The bridge seeds traits before render; Fabric sends this live kernel message.
    // Saved notebook outputs without a live message must never start background work.
    t.apply({ home: t.traits.home });
    await new Promise((r) => setTimeout(r, 60));
    assert(!t.traits.plan.plan_id);
    const prefetch = t.sent.filter((m) => m.action === "plan" && m.saved);
    assert.equal(prefetch.length, 1, "Overview queued one saved-plan prefetch");
    const initialRules = t.traits.policy.rules.length;
    assert(initialRules > 0);

    // No settle here: inspect the very first synchronous render after the click.
    t.$('[data-step="policy"]').click();
    assert(t.$('[data-testid="policy-current"]').textContent.includes("Microsoft default"));
    assert.equal(t.$$('[data-testid="policy-rule"]').length, initialRules);
    assert(t.$('[data-testid="policy-group-safety"]'));
    assert(t.$('[data-testid="policy-impact"]'));
    assert(t.$$('[data-testid="policy-rule-reach"]').every((e) => /counting/.test(e.textContent)));
    assert(!t.$('[data-testid="plan-loading"]'), "Policy is not gated by the full plan");
    assert(!t.$('.slls-p2f-pane.active .slls-p2f-empty'));
    assert(!t.$('.slls-p2f-pane.active').textContent.includes("Loading the saved plan"));

    for (const [step, text] of [
      ["plan", "Preparing your open decisions"],
      ["run", "Checking changes ready to approve"],
      ["verify", "Customer"], // Verify always has its own checklist/closeout content.
      ["requests", "Asked of you"],
      ["history", "Applied changes"],
    ]) {
      t.$(`[data-step="${step}"]`).click();
      const pane = t.$('.slls-p2f-pane.active');
      assert(!pane.textContent.includes("Loading the saved plan"), step);
      assert(pane.textContent.includes(step === "verify" ? "Readiness checklist" : text), step);
      if (["plan", "run"].includes(step)) {
        assert(pane.querySelector('[data-testid="plan-loading"]'), `${step} has an inline skeleton`);
      }
    }
    assert.equal(t.sent.filter((m) => m.action === "plan" && m.saved).length, 1);
    t.$('[data-step="policy"]').click();
    await t.settle();
    assert(t.traits.plan.plan_id);
    assert.equal(t.$$('[data-testid="policy-rule"]').length, initialRules);
    assert(t.$$('[data-testid="policy-rule-reach"]').every((e) => !/counting/.test(e.textContent)));
    assert(t.$('[data-step="policy"][aria-current="page"]'), "prefetch never navigates away");
    assert.equal(t.errors.length, 0, t.errors.join("\n"));
  } finally {
    t.close();
  }
  process.exit(0);
})().catch((e) => { console.log(e.stack); process.exit(1); });

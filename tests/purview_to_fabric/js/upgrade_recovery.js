// A degraded saved migration must never look complete, or hide configuration.
const assert = require("node:assert/strict");
const live = require("./live.js");
(async () => {
  const t = await live();
  try {
    const { $, click, apply, traits } = t;
    await click($('[data-step="policy"]'));
    await click($('[data-pol-adopt="microsoft-default"]'));
    const healthy = structuredClone(traits.policy);
    await click($('[data-step="plan"]'));
    await click($('[data-dtab="worklist"]'));
    apply({
      home: { ...traits.home, operations: 7271, queues: { ready: 543, needs: 6728 } },
      policy: { ...healthy, counts: { approve: 543, left: 6728, decisions: 0 } },
      decide: { ...traits.decide, worklist: { left: 0, rows: [], stages: [] } },
    });
    await t.settle();
    const questions = $('[data-pane="decide"]').textContent;
    assert.ok($('[data-testid="questions-degraded"]'), "inconsistent counts show a degraded state");
    assert.ok(!/Nothing needs you|All changes are decided|100% decided/.test(questions), questions);
    assert.match($('[data-testid="decide-hero"]').textContent, /6,728/);
    assert.match($('[data-testid="decide-hero"]').textContent, /7% decided/);
    await click($('[data-step="overview"]'));
    const journey = $('[data-testid="overview-journey"]').textContent;
    assert.match(journey, /6,728 changes need you/);
    assert.ok(!/Questions[^]*Answered/.test(journey), journey);

    // A real failed policy still exposes every configuration section for recovery.
    apply({ policy: { ...healthy, adopted: false, problem: "Custom profile hash mismatch" } });
    await t.settle();
    assert.match($('[data-testid="overview-journey"]').textContent, /Your saved policy needs attention/);
    assert.ok(!$('[data-testid="overview-journey"]').textContent.includes("No policy yet"));
    await click($('[data-step="policy"]'));
    for (const section of ["structure", "people", "mappings", "rules"]) {
      const tab = $(`[data-pol-tab="${section}"]`);
      assert.ok(tab, `${section} remains reachable after a policy failure`);
      await click(tab);
      assert.match($('[data-testid="policy-view"]').textContent, /Custom profile hash mismatch/);
    }

    apply({ policy: { ...healthy, update: { version: "1.2.0", same_version: false } } });
    await t.settle();
    assert.match($('[data-testid="policy-update-notice"]').textContent, /Microsoft default has been updated/);
    assert.ok($("[data-pol-update-preview]") && $("[data-pol-update-adopt]"));
    assert.deepEqual(t.errors, []);
    console.log("OK upgrade notice, recovery navigation, and 7,271-change degraded-count invariant");
  } finally {
    t.close();
  }
  process.exit(0);
})().catch((e) => { console.log(e.stack); process.exit(1); });

// Structure is configuration: the destination tree may load later, not its rules.
const assert = require("node:assert/strict");
const live = require("./live.js");
(async () => {
  const t = await live();
  try {
    while (!t.traits.home || !t.traits.home.queues) {
      const request = await t.step();
      assert(request && request.action !== "plan");
    }
    assert(!t.traits.plan.plan_id);
    t.$('[data-step="policy"]').click();
    t.$('[data-pol-tab="structure"]').click();
    assert.equal(t.$$('[data-testid="structure-rule"]').length, 10);
    assert.equal(t.$('[data-tpl="lakehouse"]').value, "lh_{source}");
    assert(t.$('[data-testid="tpl-preview"]').textContent.includes("Counting destinations"));
    assert(t.$('[data-testid="policy-impact"]'));
    assert(!t.$('[data-testid="plan-loading"]'));
    assert.equal(t.errors.length, 0, t.errors.join("\n"));
  } finally {
    t.close();
  }
  process.exit(0);
})().catch((e) => { console.log(e.stack); process.exit(1); });

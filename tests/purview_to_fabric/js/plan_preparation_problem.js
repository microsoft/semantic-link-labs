const assert = require("node:assert/strict");
const live = require("./live.js");

(async () => {
  const t = await live();
  try {
    await t.click(t.$('[data-step="plan"]'));
    const problem = t.$('[data-testid="plan-preparation-problem"]');
    assert(problem, "Plan explains why preparation did not finish");
    assert(!t.$('[data-testid="plan-loading"]'), "the loading state has ended");
    assert(!t.traits.plan.plan_id, "a rejected plan is not actionable");
    if (process.env.PV2FAB_PLAN_READ_FAIL) {
      assert.match(problem.textContent, /The saved plan could not be opened/);
      assert.match(problem.querySelector("button").textContent, /Try again/);
    } else {
      assert.match(problem.textContent, /The saved plan has approved work/);
      assert.match(problem.querySelector("button").textContent, /Refresh plan/);
      assert.match(problem.parentElement.textContent, /Open decisions in the saved plan/);
      assert(problem.parentElement.querySelector("li"), "saved decisions are visible");
    }
    assert.deepEqual(t.errors, []);
  } finally {
    t.close();
  }
  process.exit(0);
})().catch((err) => { console.log(err.stack); process.exit(1); });

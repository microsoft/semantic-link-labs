const assert = require("node:assert/strict");
const live = require("./live.js");
const report = console.error;

// Live round 4: the inspector's Why line showed the chosen connection's ID.
const CONN = "12e29b8a-a6f0-5817-ad2b-d86aa1a80604";
(async () => {
  const t = await live();
  const { $, click, settle } = t;
  t.W.HTMLElement.prototype.scrollIntoView = () => {};
  try {
    await click($('[data-step="plan"]'));
    await click($('[data-testid="plan-view-all"]'));
    await click($('[data-x-lens="destination"]'));
    await click($('[data-detail="shortcut|data_map:asset:h-orders"]'));
    await settle();
    await settle();
    const why = $('.pv2fab-insp [data-testid="decision-why-stack"]');
    assert(why, "the Why section is shown");
    const decided = why.querySelector("li").textContent;
    assert.match(decided, /You decided.*: contososales lake$/, "the connection is named");
    assert.doesNotMatch(why.textContent, new RegExp(CONN, "i"), "its ID is not shown");

    assert.deepEqual(t.errors, []);
  } finally {
    t.close();
  }
})().then(() => process.exit(0), e => { report(e); process.exit(1); });

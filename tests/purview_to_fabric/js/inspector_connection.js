const assert = require("node:assert/strict");
const live = require("./live.js");
const report = console.error;

// Live round 4: the inspector's Why line showed the chosen connection's ID, and its
// connection picker stayed disabled (mounted while the notebook was busy) until Change.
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

    const button = () => $('.pv2fab-insp [data-insp-pick="connection"] .slls-ss-btn');
    assert(button(), "the connection picker is shown");
    t.apply({ busy: true });
    await settle();
    // Remount the inspector while the notebook is busy, as a publication does.
    t.apply({ detail: Object.assign({}, t.traits.detail) });
    await settle();
    assert.equal(button().disabled, true, "the picker waits while the notebook works");
    const hint = () => $('.pv2fab-insp [data-testid="insp-pick-hint"]');
    assert(hint() && !hint().hidden, "a hint says why the picker is off");
    t.apply({ busy: false });
    await settle();
    assert.equal(button().disabled, false, "the picker is usable once the notebook is free, without Change");
    assert(hint().hidden, "the hint goes away with it");
    assert.deepEqual(t.errors, []);
  } finally {
    t.close();
  }
})().then(() => process.exit(0), e => { report(e); process.exit(1); });

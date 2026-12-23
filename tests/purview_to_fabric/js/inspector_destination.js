const assert = require("node:assert/strict");
const live = require("./live.js");
const report = console.error;

(async () => {
  const t = await live();
  const { $, click, settle } = t;
  t.W.HTMLElement.prototype.scrollIntoView = () => {};
  const picker = aspect => $(`.pv2fab-insp [data-insp-pick="${aspect}"]`);
  const label = aspect => picker(aspect).querySelector(".slls-ss-btn").textContent.trim();
  const choose = async (aspect, name, selected) => {
    await click(picker(aspect).querySelector(".slls-ss-btn"));
    const options = [...picker(aspect).querySelectorAll('[role="option"]')];
    if (selected) assert.equal(options.find(e => e.getAttribute("aria-selected") === "true").textContent.trim(), selected);
    const option = options.find(e => e.textContent.trim() === name);
    assert(option, `${name} is listed`);
    await click(option);
    await settle();
  };
  const assertOverride = () => {
    assert.match($(".pv2fab-insp [data-testid='decision-source']").textContent, /^You/);
    assert.equal(t.traits.detail.operation.decision_source, "you");
    assert.equal(t.traits.detail.operation.overrides_rule, "accept-high-destinations");
    assert.match($(".pv2fab-insp [data-testid='overrides-rule']").textContent, /overrides rule/);
  };
  try {
    await click($('[data-step="plan"]'));
    await click($('[data-testid="plan-view-all"]'));
    await click($('[data-x-lens="destination"]'));
    await click($('[data-detail="shortcut|data_map:asset:h-orders"]'));
    await settle();
    assert.match(label("workspace"), /Sales$/);
    assert.match(label("lakehouse"), /lh_sales$/);
    await choose("lakehouse", "lh_sales_archive", "lh_sales");
    assert.match(label("lakehouse"), /lh_sales_archive$/);
    assertOverride();
    await choose("workspace", "Sales Sandbox", "Sales");
    assert.match(label("workspace"), /Sales Sandbox$/);
    assert.match(label("lakehouse"), /Choose a lakehouse$/);
    assertOverride();
    await choose("lakehouse", "lh_scratch");
    assert.match(label("lakehouse"), /lh_scratch$/);
    assertOverride();
    assert.deepEqual(t.errors, []);
  } finally {
    t.close();
  }
})().then(() => process.exit(0), e => { report(e); process.exit(1); });

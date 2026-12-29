const assert = require("node:assert/strict");
const live = require("./live.js");
const report = console.error;

// Seen in review: every inspector redraw registered new pickers with the shared kit and
// never removed the old ones, so the page kept every picker it had ever drawn.
(async () => {
  const t = await live();
  const { $, click, settle } = t;
  t.W.HTMLElement.prototype.scrollIntoView = () => {};
  const picker = aspect => $(`.pv2fab-insp [data-insp-pick="${aspect}"]`);
  const choose = async name => {
    await click(picker("lakehouse").querySelector(".slls-ss-btn"));
    const option = [...picker("lakehouse").querySelectorAll('[role="option"]')].find(e => e.textContent.trim() === name);
    assert(option, `${name} is listed`);
    await click(option);
    await settle();
  };
  // Each registered picker runs its close() on a document click, which marks its
  // button collapsed; count those calls.
  const registered = () => {
    let closes = 0;
    const set = t.W.Element.prototype.setAttribute;
    t.W.Element.prototype.setAttribute = function (name, value) {
      if (name === "aria-expanded" && value === "false" && this.classList.contains("slls-ss-btn")) closes += 1;
      return set.call(this, name, value);
    };
    try {
      t.W.document.dispatchEvent(new t.W.MouseEvent("click", { bubbles: true }));
    } finally {
      t.W.Element.prototype.setAttribute = set;
    }
    return closes;
  };
  try {
    await click($('[data-step="plan"]'));
    await click($('[data-testid="plan-view-all"]'));
    await click($('[data-x-lens="destination"]'));
    await click($('[data-detail="shortcut|data_map:asset:h-orders"]'));
    await settle();
    const first = registered();
    for (const name of ["lh_sales_archive", "lh_sales", "lh_sales_archive", "lh_sales"]) await choose(name);
    const after = registered();
    const shown = t.W.document.querySelectorAll(".slls-ss").length;
    assert.equal(first, shown, "only the pickers on the page are registered");
    assert.equal(after, shown, "redraws leave only the pickers on the page registered");
    assert.deepEqual(t.errors, []);
  } finally {
    t.close();
  }
})().then(() => process.exit(0), e => { report(e); process.exit(1); });


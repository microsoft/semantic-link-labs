// Live run 1221: an agent recorded a proposal; the header badge and Overview > Review
// showed it, but both opened ordinary Plan without it. Every entry point must land
// where the proposal is listed with Accept; with two proposals, both are listed.
const live = require("./live.js");
const expected = Number(process.env.PV2FAB_PROPOSALS || 1);
const results = [];
const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };

async function enter(name, go) {
  const t = await live();
  const { $, click, errors } = t;
  const doc = t.dom.window.document;
  t.W.HTMLElement.prototype.scrollIntoView = () => {};
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  try {
    await go(t, $, click, doc);
    for (let i = 0; i < 4 && doc.querySelectorAll("[data-proposal-accept]").length < expected; i++) await t.settle();
    const accepts = [...doc.querySelectorAll("[data-proposal-accept]")];
    out(accepts.length === expected, `${name}: ${accepts.length} of ${expected} proposal(s) listed with Accept`);
    out(accepts.length > 0 && accepts.every((b) => /Accept/.test(b.textContent) && !b.disabled), `${name}: Accept is actionable`);
    out(/Pilot wave 1 first/.test(doc.body.textContent), `${name}: the proposal's rationale is shown`);
    if (name === "header badge" && accepts.length) {
      const before = t.traits.suggestions.open_total;
      await click(accepts[0]);
      for (let i = 0; i < 4 && t.traits.suggestions.open_total === before; i++) await t.settle();
      out(t.traits.suggestions.open_total === before - 1, `${name}: Accept takes the suggestion (${before} -> ${t.traits.suggestions.open_total} open)`);
    }
    out(!errors.length, `${name}: no errors ${errors.join(" | ")}`);
  } finally {
    t.close();
  }
}

(async () => {
  await enter("header badge", async (t, $, click) => {
    const badge = $('[data-testid="header-notice"]');
    out(!!badge && !badge.hidden, "header badge: shown");
    // Live round 2: the notebook was busy, and the first click showed the queue shown
    // before (open decisions) until it answered. The proposals must show at once.
    badge.dispatchEvent(new t.W.MouseEvent("click", { bubbles: true }));
    const now = t.dom.window.document.querySelectorAll("[data-proposal-accept]").length;
    out(now === expected, `header badge: ${now} of ${expected} proposal(s) listed before the notebook answers`);
    await t.settle();
  });
  await enter("Overview > Review", async (t, $, click, doc) => {
    await click($('[data-step="overview"]'));
    const review = [...doc.querySelectorAll('[data-home-queue="suggestions"]')].find((b) => /Review/.test(b.textContent));
    out(!!review, "Overview > Review: shown");
    await click(review);
  });
  await enter("Requests", async (t, $, click) => {
    await click($('[data-step="requests"]'));
    const link = $('[data-testid="req-suggestions"]');
    out(!!link, "Requests: links to the suggestions it counts");
    if (link) await click(link);
  });
  process.exit(results.every(Boolean) ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

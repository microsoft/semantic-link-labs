// The Policy view never stays on its skeleton when reading the policy fails: it says
// why and offers Retry, which reads it again.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());

  await click($('[data-step="policy"]'));
  for (let i = 0; i < 4 && !t.traits.policy.failed; i++) await t.settle();
  const view = $('[data-testid="policy-view"]');
  out(!!t.traits.policy.failed && !!(t.traits.policy.profiles || []).length, "a failed read reports the problem and still lists the profiles");
  out(!!$('[data-testid="policy-retry"]') && /could not be read/.test(view.textContent), "the view shows the problem and Retry: " + JSON.stringify(view.textContent.trim().slice(0, 120)));
  out(!view.querySelector('[aria-busy="true"]'), "no skeleton is left behind");

  await click($('[data-testid="policy-retry"]'));
  for (let i = 0; i < 4 && !(t.traits.policy.profiles && !t.traits.policy.failed); i++) await t.settle();
  out(!t.traits.policy.failed && !!t.traits.policy.profiles, "Retry reads the policy again");
  out(!$('[data-testid="policy-retry"]') && !!$('[data-testid="policy-view"]') && !/Reading your saved policy/.test($('[data-testid="policy-view"]').textContent), "the full Policy view replaces the problem");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

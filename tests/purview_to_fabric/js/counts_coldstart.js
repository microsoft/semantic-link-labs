// Cold start and one count everywhere (audit final8): while the first plan load is in
// flight Open decisions says it is loading (never "unavailable"/Try again), and the
// changes that need you are one number on Overview, Plan and Policy, even when the
// open decisions cover a few more changes than the outcome bar's Needs you.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const body = () => doc.body.textContent.replace(/\s+/g, " ");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="policy"]'));
  await click($$('[data-testid="policy-adopt"]').find((b) => /Use Microsoft default/.test(b.textContent)));
  const counts = async () => {
    await click($('[data-step="overview"]'));
    const ov = (body().match(/decisions? to make \(([\d,]+) changes\)/) || [])[1];
    await click($('[data-step="plan"]'));
    await click($('[data-dtab="worklist"]'));
    const plan = (body().match(/([\d,]+) changes? need you/) || [])[1];
    await click($('[data-step="policy"]'));
    const pol = (((($('[data-testid="policy-decisions-left"]') || {}).textContent || "").match(/\(([\d,]+) change/) || [])[1]);
    return { ov, plan, pol };
  };
  const a = await counts();
  out(!!a.ov && a.ov === a.plan && a.plan === a.pol, `Overview, Plan and Policy show the same changes: ${JSON.stringify(a)}`);
  // The audit's case: the open decisions cover 4 more changes than Needs you.
  const decide = JSON.parse(JSON.stringify(t.traits.decide || {}));
  if (decide.worklist) decide.worklist.changes = (decide.worklist.changes || 0) + 4;
  t.apply({ decide });
  await wait(30);
  const b = await counts();
  out(!!b.ov && b.ov === b.plan && b.plan === b.pol && b.ov === a.ov, `still one number when they differ: ${JSON.stringify(b)}`);
  // The first plan load in flight: loading, not an error.
  t.apply({ decide: {}, busy: true });
  await wait(30);
  await click($('[data-step="plan"]'));
  await click($('[data-dtab="worklist"]'));
  out(!!$('[data-testid="wl-loading"]') && !$('[data-testid="questions-degraded"]') && !/Try again/.test(body()), "while the plan loads, Open decisions says Loading: " + (($('[data-testid="wl-loading"]') || {}).textContent || "").slice(0, 60));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

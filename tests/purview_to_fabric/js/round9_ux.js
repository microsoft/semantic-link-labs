// Round-9 UX: the Home "Sign in to Purview" button signs in; a tick made while Run is
// still redrawing is kept; a button's working mark ends with its own result.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, W } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "").trim();
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="overview"]'));

  // 1. Home's Sign in to Purview starts the sign-in itself.
  // Seen in Fabric: Home loads the saved plan's summary right after connecting, so
  // the notebook is busy when the person clicks.
  t.apply({ busy: true }); await t.settle();
  const signIn = $('[data-testid="home-sign-in"]');
  out(!!signIn && !signIn.disabled, "Home offers Sign in to Purview, usable while the notebook is busy");
  t.apply({ busy: false });
  await click(signIn);
  out(t.sent.some((m) => m.action === "device_sign_in"), "clicking it starts the device-code sign-in: " + JSON.stringify(t.sent.map((m) => m.action)));
  out(((t.traits.connection || {}).source_access || {}).available === true && !$('[data-testid="home-connect-cta"]'), "and Purview is readable afterwards: " + ((t.traits.status || {}).message || "").slice(0, 60));

  // 3. A tick made while a redraw of Run is still arriving is kept.
  await click($('[data-step="run"]'));
  const first = $$('[data-testid="ready-pick"]')[0];
  const id = first.dataset.readyPick;
  await click(first);
  t.apply({ plan: Object.assign({}, t.traits.plan) }); await t.settle();  // a late redraw
  const again = $$('[data-testid="ready-pick"]').find((c) => c.dataset.readyPick === id);
  out(!!again && again.checked && /Approve 1 selected/.test(text('[data-testid="approve-selected"]')), "the tick survives the redraw: " + text('[data-testid="approve-selected"]'));
  // A tick toggled by the browser before the widget's own handler ran (fast click
  // during a redraw) is read from the boxes on screen when approving.
  const box = $$('[data-testid="ready-pick"]').find((c) => c.dataset.readyPick !== id);
  if (box) { box.checked = true; box.dispatchEvent(new W.Event("change", { bubbles: true })); await t.settle(); }
  out(/Approve 2 selected/.test(text('[data-testid="approve-selected"]')) || !box, "a box ticked by a change event counts too: " + text('[data-testid="approve-selected"]'));

  // 4. The working mark ends when this action's result is published, even while
  // later work keeps the notebook busy.
  const approve = $('[data-testid="approve-selected"]');
  approve.dispatchEvent(new W.MouseEvent("click", { bubbles: true }));
  out(!!$('[data-testid="approve-selected"][data-working]'), "Approve shows it is working");
  // The notebook picks it up and publishes the new counts, then keeps working on
  // other publications before it reports the action done.
  t.apply({ busy: true });
  t.apply({ plan: Object.assign({}, t.traits.plan) });
  out(!$("[data-working]"), "the mark ends when the approval's counts arrive, not when later work ends");
  t.apply({ busy: false }); await t.settle();
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

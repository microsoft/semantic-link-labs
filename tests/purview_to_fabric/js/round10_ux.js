// Round-10: a request made while the notebook works is never lost when a later one is
// sent (the browser merges unsent changes); approving shows the new counts at once.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, W } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const press = (b) => b.dispatchEvent(new W.MouseEvent("click", { bubbles: true }));
  const tile = (name) => { const el = $$(".p2f-fig").find((x) => x.textContent.includes(name)); return el ? Number((el.querySelector("b") || {}).textContent.replace(/\D/g, "")) : NaN; };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="connect"]'));

  // 1. Sign in clicked while the notebook works, then another request before it ran.
  t.apply({ busy: true });
  press($('[data-testid="home-sign-in"]'));
  press($("[data-reload]"));  // any later request
  const last = t.sent[t.sent.length - 1] || {};
  out(last.action === "reload_workspaces" && (last._requests || []).some((r) => r.action === "device_sign_in"), "the later request carries the unfinished sign-in: " + JSON.stringify((last._requests || []).map((r) => r.action)));
  t.apply({ busy: false });
  await t.settle();
  out(((t.traits.connection || {}).source_access || {}).available === true, "the sign-in ran: " + ((t.traits.status || {}).message || "").slice(0, 60));
  const after = t.sent.length;
  await click($('[data-step="run"]'));
  out(!t.sent.slice(after).some((m) => (m._requests || []).length), "finished requests are not sent again");

  // 2. Approving one updates the tiles with the approval itself.
  const ready = tile("Ready to approve");
  await click($$('[data-testid="ready-pick"]')[0]);
  await click($('[data-testid="approve-selected"]'));
  out(tile("Ready to approve") === ready - 1 && tile("Approved") === 1, `tiles after approving 1: Ready ${tile("Ready to approve")} (was ${ready}), Approved ${tile("Approved")}`);
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

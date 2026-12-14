// Hand off is proactive: any selection in Explore, a Fabric destination, or one change in
// its inspector can be handed to someone to run, with no preflight block needed.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, type, traits, errors, settle } = t;
  const doc = t.dom.window.document;
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  const results = [];
  const out = (ok, what) => { results.push(!!ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const form = () => $('[data-ask-scrim] [data-testid="hand-form"]');
  const close = async () => { const x = $("[data-ask-scrim] [data-ask-cancel]") || $("[data-ask-scrim]"); if (x) await click(x); };
  const handed = () => t.sent.filter((m) => m.action === "ask" && m.mode === "run");
  await click($('[data-step="plan"]'));
  await click($('[data-dtab="all"]'));
  await click($('[data-x-rows="changes"]'));
  // A picked selection.
  await click($("[data-x-pick]"));
  out(!!$('[data-testid="x-selbar"] [data-testid="x-hand"]'), "the selection bar offers Hand off to run");
  await click($('[data-testid="x-hand"]'));
  for (let i = 0; i < 6 && !$('[data-testid="hand-groups"] [data-testid="hand-ws"]'); i++) await settle();
  out(!!form() && $$('[data-testid="hand-ws"]').length >= 1, "it opens the hand off form, suggested per workspace: " + (($('[data-testid="hand-groups"]') || {}).textContent || "").trim().slice(0, 120));
  await type(form().querySelector('[data-ask-field="person"]'), "Ren (ren@contoso.com)");
  await click(form().querySelector("[data-ask-send]"));
  const a = handed().pop() || {};
  out(a.selection && (a.selection.op_ids || []).length === 1, "it hands off the picked change: " + JSON.stringify(a.selection || {}));
  out($$('[data-testid="x-handed"]').some((c) => /Handed to Ren/.test(c.textContent)), "the change shows Handed to Ren");
  // A Fabric destination.
  await click($('[data-x-lens="destination"]'));
  const dest = $$('[data-testid="x-tree"] [data-x-node]').find((b) => b.dataset.xNode && b.dataset.xNode !== "No place yet" && b.dataset.xNode !== "");
  if (dest) await click(dest);
  out(!!$('[data-testid="x-card"] [data-testid="x-hand-dest"]'), "a destination node offers Hand off");
  await click($('[data-testid="x-hand-dest"]'));
  out(!!form(), "which opens the same form");
  await close();
  // One change, from its inspector.
  await click($('[data-x-lens="source"]'));
  const row = $$('[data-testid="object-row"]').find((r) => !/Handed to/.test(r.textContent) && r.querySelector("[data-detail]"));
  await click(row.querySelector("[data-detail]"));
  for (let i = 0; i < 8 && !$('[data-testid="detail-hand"],[data-testid="detail-ask-run"]'); i++) await settle();
  out(!!$('[data-testid="detail-hand"],[data-testid="detail-ask-run"]'), "the inspector offers Hand off to run");
  await click($('[data-testid="detail-hand"],[data-testid="detail-ask-run"]'));
  out(!!form(), "which opens the form for that change");
  await type(form().querySelector('[data-ask-field="person"]'), "Ren (ren@contoso.com)");
  await click(form().querySelector("[data-ask-send]"));
  const b = handed().pop() || {};
  out(b !== a && (b.op_id || (b.selection && b.selection.op_ids)), "it hands off that change: " + JSON.stringify({ op_id: b.op_id, selection: b.selection }));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

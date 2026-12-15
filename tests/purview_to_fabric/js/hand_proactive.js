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
  // The Who picker: type-ahead, writers first with badges, keyboard, Microsoft Entra fallback.
  const who = () => form().querySelector('[data-ask-field="person"]');
  const opts = () => [...form().querySelectorAll('[role="listbox"] [role="option"]')];
  out(who().getAttribute("role") === "combobox" && !form().querySelector("datalist"), "Who is a type-ahead combobox");
  await type(who(), "re");
  out(opts().length >= 1 && opts().every((o) => /re/i.test(o.textContent)) && /^Ren/.test(opts()[0].querySelector("b").textContent), "typing 're' filters by name or email: " + opts().map((o) => o.textContent.trim()).join(" | "));
  const n = opts().length;
  await t.key(who(), "ArrowDown");
  out(n === 1 ? who().getAttribute("aria-activedescendant") === opts()[0].id : who().getAttribute("aria-activedescendant") === opts()[1].id, "ArrowDown moves the active suggestion");
  await t.key(who(), "ArrowUp");
  out(who().getAttribute("aria-activedescendant") === opts()[0].id, "ArrowUp moves it back");
  await t.key(who(), "Escape");
  out(who().getAttribute("aria-expanded") === "false" && !!form(), "Escape closes the list, not the dialog");
  await type(who(), "zelda");
  out(!opts().length && /Nobody listed matches/.test(form().querySelector('[role="listbox"]').textContent), "no match says so");
  await new Promise((r) => setTimeout(r, 450));
  await settle();
  const search = t.sent.filter((m) => m.action === "people_search").pop();
  out(search && search.q === "zelda", "it then searches Microsoft Entra: " + JSON.stringify(search || {}));
  for (let i = 0; i < 6 && !/not available/.test(form().querySelector('[role="listbox"]').textContent); i++) await settle();
  out(/not available/.test(form().querySelector('[role="listbox"]').textContent), "and says why nothing was found: " + form().querySelector('[role="listbox"]').textContent.trim());
  await type(who(), "Ren");
  await t.key(who(), "Enter");
  out(/^Ren \u00b7 ren@contoso\.com$/.test(who().value), "Enter picks Ren: " + who().value);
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
  for (let i = 0; i < 6 && !$('[data-testid="hand-groups"] [data-testid="hand-ws"]'); i++) await settle();
  await type(who(), "");
  out(!!opts()[0] && /^Ren/.test(opts()[0].querySelector("b").textContent) && /can write/.test(opts()[0].textContent) && /Suggested/.test((form().querySelector("[data-combo-h]") || {}).textContent || ""), "for a workspace, who can write there comes first under Suggested: " + opts().map((o) => o.textContent.trim()).join(" | "));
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

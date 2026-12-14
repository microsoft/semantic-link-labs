// The target architecture (FR-86): lives in Policy \u203a Structure, defaults marked, a tree preview.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="policy"]'));
  const adopt = $$('[data-testid="policy-adopt"]').find((b) => /Use Microsoft default/.test(b.textContent));
  if (adopt) await click(adopt);
  await click($('[data-pol-tab="structure"]'));
  out(!!$('[data-testid="policy-structure"]'), "the target architecture now lives in Policy \u203a Structure");
  out(!!$('[data-testid="tpl-form"]') && $$('[data-testid="tpl-form"] .gl-tpl-def').length >= 8, "its rules are an input, with the defaults marked");
  out(/ws-gov-sales/.test(text('[data-testid="tpl-preview"]')) && /nothing written/.test(text('[data-testid="tpl-preview"]')), "the preview shows the governance workspace as the intended home, nothing written");
  out(/Sales/.test(text('[data-testid="tpl-preview"]')) && /lh_sales/.test(text('[data-testid="tpl-preview"]')), "and where the data lands");
  // Editing a rule previews the tree at once; nothing is recorded until Save.
  const lake = $('[data-tpl="lakehouse"]');
  lake.value = "lake_{source}";
  lake.dispatchEvent(new t.W.Event("change", { bubbles: true }));
  await t.settle();
  out(t.sent.some((m) => m.action === "template_preview") && !t.sent.some((m) => m.action === "template_set"), "a changed rule sends a preview, not a decision");
  out(!!$('[data-testid="tpl-draft"]') && /lake_sales/.test(text('[data-testid="tpl-preview"]')) && /existing lakehouse kept/.test(text('[data-testid="tpl-preview"]')), "the tree shows the edit, and the rule's name beside an existing lakehouse: " + text('[data-testid="tpl-kept"]').slice(0, 80));
  out(($('[data-tpl="lakehouse"]') || {}).value === "lake_{source}", "the form keeps the unsaved edit");
  out(/In this estate/.test(text('[data-testid="tpl-applies"]')), "it says what the rules act on: " + text('[data-testid="tpl-applies"]').slice(0, 90));
  await click($('[data-testid="tpl-reset"]'));
  out(($('[data-tpl="lakehouse"]') || {}).value === "lh_{source}" && !t.sent.some((m) => m.action === "template_set"), "Reset fills the form with the defaults, without recording");
  const level3 = $('[data-tpl="level3"]');
  level3.value = "folder";
  await click($('[data-testid="tpl-save"]'));
  const sent = t.sent.filter((m) => m.action === "template_set").pop() || {};
  out((sent.value || {}).level3 === "folder" && Array.isArray((sent.value || {}).stage_tokens), "saving sends the edited rules: " + JSON.stringify(sent.value || {}).slice(0, 80));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

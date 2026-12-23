// Structure uses sentence editors and the same draft/save flow as Rules.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  const change = async (selector, value) => {
    const el = $(selector);
    el.value = value;
    el.dispatchEvent(new t.W.Event("change", { bubbles: true }));
    await new Promise((r) => setTimeout(r, 380));
    await t.settle();
  };
  $$("button").filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="policy"]'));
  const adopt = $$('[data-testid="policy-adopt"]').find((b) => /Use Microsoft default/.test(b.textContent));
  if (adopt) await click(adopt);
  await click($('[data-pol-tab="structure"]'));
  out($$('[data-testid="structure-rule"]').length === 10 && !$(".gl-tpl"),
    "Structure is ten plain sentence rules, not the old template form");
  out($$(".pol-edit > summary").length === 10 && $(".pol-edit-pop"),
    "underlined values open small labelled editors");
  out(!!$('[data-testid="structure-tree"].pv2fab-ptree') &&
    /Sales/.test(text('[data-testid="tpl-preview"]')) &&
    /lh_sales/.test(text('[data-testid="tpl-preview"]')),
    "Where it lands reuses Plan's tree and shows the destination hierarchy");
  out($('[data-structure-rule="governance_workspace"] .pv2fab-ochip').dataset.tone === "deferred" &&
    $('[data-structure-rule="left_out_statuses"] .pv2fab-ochip').dataset.tone === "excluded" &&
    $$('[data-testid="structure-tree"] .pv2fab-ochip').every((chip) => chip.dataset.tone === "deferred"),
    "Later and Skip use the shared outcome chips in rules and the destination preview");
  out($('[data-testid="structure-tree"]').firstElementChild.classList.contains("pv2fab-ptree-h"),
    "Where it lands heads the destination preview before its counts");
  out(/ws-gov-sales/.test(text('[data-testid="tpl-preview"]')) &&
    /nothing written/.test(text('[data-testid="tpl-preview"]')),
    "governance workspaces are clearly intended only, never created");
  await click($('[data-structure-rule="lakehouse"] summary'));
  out($('[data-structure-rule="lakehouse"] details').open, "an editable chip opens its popover");
  const before = t.sent.length;
  await change('[data-tpl="lakehouse"]', "lake_{source}");
  out(t.sent.slice(before).some((m) => m.action === "policy_simulate" && m.draft._structure.lakehouse === "lake_{source}") &&
    !t.sent.slice(before).some((m) => /^(template_set|policy_save)$/.test(m.action)),
    "editing simulates the shared policy draft, without saving a decision");
  out(!!$('[data-testid="tpl-draft"]') &&
    /lake_sales/.test(text('[data-testid="tpl-preview"]')) &&
    /Existing lakehouse kept/.test(text('[data-testid="tpl-preview"]')),
    "the live preview reflects edited names and retains existing destinations");
  out(!$('[data-testid="policy-save"]').disabled &&
    /Unsaved draft/.test(text('[data-testid="policy-impact"]')),
    "Structure shares the impact summary and Save/Discard with Rules");
  await click($('[data-pol-tab="rules"]'));
  await click($('[data-pol-tab="structure"]'));
  out($('[data-tpl="lakehouse"]').value === "lake_{source}",
    "the draft survives switching between policy tabs");
  await click($('[data-pol-discard]'));
  out($('[data-tpl="lakehouse"]').value === "lh_{source}" &&
    !$('[data-testid="tpl-draft"]') && $('[data-testid="policy-save"]').disabled,
    "Discard restores saved settings and the saved destination tree");
  await change('[data-tpl="lakehouse"]', "lake_{source}");
  await click($('[data-testid="policy-save"]'));
  const saved = t.sent.filter((m) => m.action === "policy_save").pop() || {};
  out(((saved.draft || {})._structure || {}).lakehouse === "lake_{source}" &&
    !$('[data-testid="tpl-draft"]') && $('[data-tpl="lakehouse"]').value === "lake_{source}",
    "the shared Save persists Structure and clears the preview draft");
  const writes = t.sent.filter((m) => m.action === "policy_save").length;
  await click($('[data-testid="tpl-reset"]'));
  await new Promise((r) => setTimeout(r, 380));
  await t.settle();
  out($('[data-tpl="lakehouse"]').value === "lh_{source}" &&
    t.sent.filter((m) => m.action === "policy_save").length === writes &&
    !!$('[data-testid="tpl-draft"]'),
    "Reset to profile defaults remains a draft until Save");
  await change('[data-tpl="lakehouse"]', "missing-token");
  out($('[data-testid="policy-save"]').disabled &&
    /must contain/.test(text('[data-testid="policy-impact"]')) &&
    $('[data-tpl="lakehouse"]').value === "missing-token",
    "invalid edits remain visible and cannot be saved");
  await click($('[data-pol-discard]'));
  out($('[data-tpl="lakehouse"]').value === "lake_{source}",
    "discarding reset or invalid edits restores the last saved structure");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

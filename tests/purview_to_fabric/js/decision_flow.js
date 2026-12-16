// Approved one-decision flow against the real Python controller.
const assert = require("node:assert/strict");
const live = require("./live.js");
(async () => {
  const t = await live();
  const change = async (node, value) => {
    assert(node, "control exists");
    node.value = value;
    node.dispatchEvent(new t.W.Event("change", { bubbles: true }));
    await new Promise((r) => setTimeout(r, 450));
    await t.settle();
  };
  try {
    await t.settle();
    assert(!t.$('.pv2fab-step[data-step="questions"]'), "Questions is not a rail step");
    await t.click(t.$('[data-step="policy"]'));
    await t.click(t.$('[data-pol-adopt="microsoft-default"]'));
    assert.deepEqual(t.$$('[role="tablist"][aria-label="Policy views"] [role="tab"]').map((e) => e.textContent.trim()),
      ["Rules", "Structure", "People and access", "Concepts"]);
    assert(!/exception/i.test(t.$('[data-testid="policy-current"]').textContent));
    const rule = t.traits.policy.rules.find((r) => r.decision_reach > 0 && !r.safety && r.outcome !== "defer");
    assert(rule, "fixture has a deciding editable rule");
    const ruleRow = () => t.$$('[data-testid="policy-rule"]').find((e) => e.dataset.rule === rule.id);
    await t.click(ruleRow().querySelector('[data-pol-byrule]'));
    assert(t.$('[data-testid="plan-view-all"][aria-selected="true"]'));
    assert(t.$('[data-testid="plan-rule-banner"]').textContent.includes(rule.title));
    assert.equal(t.traits.objects.params.rule, rule.id);
    assert(t.$$('[data-testid="decision-source"]').length);
    await t.click(t.$('.gl-olist [data-detail]'));
    const inspector = t.$('.pv2fab-insp');
    assert(inspector);
    assert(inspector.querySelector('[data-testid="decision-why-stack"] [data-winner="true"]'));
    for (const text of ["Before → after", "Change", "Reset to rule", "Make this a rule", "Ask someone"]) {
      assert(inspector.textContent.includes(text), text);
    }
    await t.click(t.$('[data-testid="plan-rule-banner"] [data-rule-policy]'));
    assert(ruleRow().classList.contains("pol-highlight"));
    const saved = JSON.stringify(t.traits.policy.value);
    await change(ruleRow().querySelector('[data-pol-outcome]'), "defer");
    assert(t.$('[data-testid="policy-preview-changes"]'));
    assert(t.traits.policy.sim.changes_total > 0);
    await t.click(t.$('[data-plan-draft]'));
    assert(t.$('[data-testid="plan-draft-banner"]'));
    assert(t.$$('[data-testid="draft-change"]').length);
    assert(!t.$(".pv2fab-insp"), "a saved-plan inspector cannot be mistaken for draft values");
    const connectionId = "2e9f4732-d1a5-5756-8bdc-5a86f5d28d05";
    const digest = "a".repeat(64);
    t.apply({ policy: { ...t.traits.policy, sim: { ...t.traits.policy.sim, changes: [{
      op_id: "draft-readable", title: "https://contoso.dfs.core.windows.net/sales/invoices",
      kind: "create_shortcut",
      before: { outcome: "decide", connection: connectionId },
      after: { outcome: "defer", review: { status: "deferred", reason: "Policy: Keep it for later",
        source_hashes: digest, by_policy: "later-rule" } },
    }] } } });
    await t.settle();
    const preview = t.$('[data-testid="draft-change"]');
    assert(preview.textContent.includes("invoices"));
    assert(preview.textContent.includes("Selected connection"));
    assert(preview.textContent.includes("Later"));
    const visibleCopy = [...preview.querySelectorAll("td")].map(td => {
      const copy = td.cloneNode(true);
      copy.querySelectorAll("details").forEach(d => d.remove());
      return copy.textContent;
    }).join(" ");
    assert(!visibleCopy.includes(connectionId));
    assert(!visibleCopy.includes(digest));
    assert(!visibleCopy.includes("source_hashes"));
    assert(preview.querySelector("details").textContent.includes(digest), "evidence stays in Technical details");
    assert.equal(JSON.stringify(t.traits.policy.value), saved, "preview never saves");
    await t.click(t.$('[data-plan-return-policy]'));
    await t.click(t.$('[data-plan-draft]'));
    await t.click(t.$('[data-testid="plan-view-all"]'));
    await t.click(t.$('[data-x-lens="destination"]'));
    assert(!t.$('[data-testid="plan-draft-banner"]'), "normal destinations are not labelled as simulated values");
    assert(t.$('[data-testid="x-tree"]'));
    await t.click(t.$('.pv2fab-step[data-step="policy"]'));
    await t.click(t.$('[data-pol-discard]'));
    assert.equal(JSON.stringify(t.traits.policy.value), saved);
    await t.click(t.$('.pv2fab-step[data-step="plan"]'));
    assert(t.$('[data-testid="plan-view-worklist"][aria-selected="true"]'), "questions open first");
    assert(t.$('.pv2fab-step[data-step="plan"] .pv2fab-step-n'));
    await t.click(t.$('[data-testid="plan-view-all"]'));
    await t.click(t.$('[data-plan-clear-rule]'));
    await change(t.$('[data-obj-by]'), "rules");
    await change(t.$('[data-obj-group]'), "source");
    assert(t.$('[data-obj-kind]'));
    assert(t.$('[data-obj-source]'));
    if (!t.$('[data-testid="plan-saved-views"]')) await t.click(t.$('[data-testid="plan-views-toggle"]'));
    assert(t.$('[data-testid="plan-saved-views"]'));
    t.$('[data-view-name]').value = "My source rules";
    await t.click(t.$('[data-view-save]'));
    const save = t.sent.filter((a) => a.action === "view_save").at(-1);
    assert.equal(save.params.by, "rules");
    assert.equal(save.params.group, "source");
    await change(t.$('[data-obj-by]'), "nobody");
    const view = t.traits.decide.views.find((v) => v.name === "My source rules");
    assert(view);
    await t.click(t.$$('[data-view-open]').find((e) => e.dataset.viewOpen === view.id));
    assert.equal(t.traits.objects.params.by, "rules");
    assert.equal(t.traits.objects.params.group, "source");
    assert(!t.$('[data-testid="plan-tree"]'), "Changes is the full-width change list, not the destination tree");
    // Where it lands is Plan > Explore by destination (UX v3).
    if (t.$("[data-x-back]")) await t.click(t.$("[data-x-back]"));
    await t.click(t.$('[data-testid="plan-view-all"]'));
    await t.click(t.$('[data-x-lens="destination"]'));
    assert(t.$('[data-testid="x-tree"]'));
    assert(!t.$('[data-testid="x-card"]').textContent.includes("undefined"));
    const destNode = t.$$('[data-testid="x-tree"] [data-x-node]').find((b) => b.dataset.xNode);
    await t.click(destNode);
    assert.equal(t.traits.objects.params.dest, destNode.dataset.xNode, "a destination node filters the list");
    await t.click(t.$('[data-x-rows="changes"]'));
    assert.equal(t.traits.objects.params.dest, destNode.dataset.xNode, "the rows keep the destination filter");
    // Remember the selected non-recommended answer, not the recommendation.
    await t.click(t.$('[data-testid="plan-view-worklist"]'));
    const grant = t.traits.decide.worklist.rows.find(r => r.type === "group" && r.kind === "assign_domain_role");
    assert(grant);
    await t.click(t.$$("[data-wl-pick]").find(e => e.dataset.wlPick === grant.id));
    const alternative = t.$$("[data-q-opt]").find(e => /Grant nothing now/.test(e.textContent));
    assert(alternative);
    await t.click(alternative);
    await t.click(t.$("[data-q-remember]"));
    const beforeRemember = t.sent.length;
    const savedRuleIds = new Set(t.traits.policy.value.user_rules.map(r => r.id));
    await t.click(t.$("[data-pol-remember]"));
    const actions = t.sent.slice(beforeRemember).map(m => m.action);
    assert(actions.indexOf("bulk") >= 0 && actions.indexOf("policy_save") > actions.indexOf("bulk"),
      "the answer is recorded personally before the rule is saved");
    const remembered = t.traits.policy.value.user_rules.find(r => !savedRuleIds.has(r.id));
    assert(remembered);
    assert.equal(remembered.then.choice.value, "defer");
    assert(t.$(".ui-toast-action"), "remember toast offers View");
    await t.click(t.$(".ui-toast-action"));
    assert(t.$$('[data-testid="policy-rule"]').find(e => e.dataset.rule === remembered.id).classList.contains("pol-highlight"));
    // Remembering another answer cannot silently save existing Policy edits.
    await change(ruleRow().querySelector('[data-pol-outcome]'), "defer");
    const savedPolicy = JSON.stringify(t.traits.policy.value);
    const saves = t.sent.filter(m => m.action === "policy_save").length;
    await t.click(t.$('.pv2fab-step[data-step="plan"]'));
    const certifiers = t.traits.decide.worklist.rows.find(r => r.type === "group" && r.kind === "set_domain_certifiers");
    assert(certifiers);
    await t.click(t.$$("[data-wl-pick]").find(e => e.dataset.wlPick === certifiers.id));
    await t.click(t.$$("[data-q-opt]").find(e => /Grant nothing now/.test(e.textContent)));
    await t.click(t.$("[data-q-remember]"));
    await t.click(t.$("[data-pol-remember]"));
    await new Promise(r => setTimeout(r, 450));
    await t.settle();
    assert.equal(t.sent.filter(m => m.action === "policy_save").length, saves);
    assert.equal(JSON.stringify(t.traits.policy.value), savedPolicy);
    assert(t.$("[data-pol-save]"), "the new rule joins the unsaved Policy draft");
    assert.equal(t.errors.length, 0, t.errors.join("\n"));
  } finally { t.close(); }
  process.exit(0);
})().catch((e) => { console.log(e.stack); process.exit(1); });

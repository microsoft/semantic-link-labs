// Governance permissions are an explicit policy draft, never an automatic grant.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, W } = t;
  const checks = [];
  const check = (ok, message) => {
    checks.push(!!ok);
    console.log((ok ? "OK   " : "BUG  ") + message);
  };
  const change = async (node, value) => {
    node.value = value;
    node.dispatchEvent(new W.Event("change", { bubbles: true }));
    await new Promise((resolve) => setTimeout(resolve, 450));
    await t.settle();
  };
  $$("button").filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="policy"]'));
  const adopt = $$('[data-testid="policy-adopt"]').find((b) => /Use Microsoft default/.test(b.textContent));
  if (adopt) await click(adopt);
  await click($('[data-pol-tab="people"]'));
  const page = $('[data-testid="policy-people-access"]');
  check(!!page && $$('[data-testid="policy-access-row"]').length === 9, "each readable governance role has one mapping row");
  check(page.textContent.includes("Workspace roles give access to the data, not just its metadata."), "workspace data-access warning is visible");
  check($('[data-pol-access="governance_domain_owner"][data-field="domain"]').value === "Admins", "default owner mapping suggests domain admin");
  check($$('[data-pol-access][data-field="workspace"]').every((n) => n.value === "skip"), "default grants no workspace role");
  check($$('[data-pol-access][data-field="mode"] option').every((n) => !/automatic/i.test(n.textContent)), "Automatic is never offered");
  const savesBefore = t.sent.filter((m) => m.action === "policy_save").length;
  await change($('[data-pol-access="data_reader"][data-field="workspace"]'), "Viewer");
  await change($('[data-pol-access="data_reader"][data-field="mode"]'), "ask");
  const simulation = t.sent.filter((m) => m.action === "policy_simulate").pop();
  const draft = simulation && simulation.draft && simulation.draft.mappings.access_roles.data_reader;
  check(draft && draft.workspace === "Viewer" && draft.mode === "ask", "changing a mapping simulates both fields");
  check(t.sent.filter((m) => m.action === "policy_save").length === savesBefore, "editing does not save or grant access");
  await click($('[data-testid="policy-save"]'));
  check(t.traits.policy.mappings.access_roles.data_reader.workspace === "Viewer", "Save persists the workspace mapping");
  check(t.traits.policy.mappings.access_roles.data_reader.mode === "ask", "Save persists explicit Ask me");
  await click($('[data-pol-tab="rules"]'));
  check(!$('[data-testid="policy-people-access"]'), "People and access is separate from Rules");
  check(!errors.length, "widget has no JavaScript errors");
  if (errors.length) console.log(errors.join("\n"));
  t.close();
  process.exit(checks.every(Boolean) ? 0 : 1);
})().catch((e) => { console.log(e.stack); process.exit(1); });

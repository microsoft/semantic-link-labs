// Ren was handed the Sales shortcuts Adi cannot write: he opens in run mode (Your requests
// and History only), approves and runs them under his own identity, can send back or
// decline, and can open the full tool after a warning.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, type, errors, settle, step } = t;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  out(!t.traits.plan.plan_id, "Ren opens the same saved migration without a loaded plan");
  const startup = await step();
  out(startup?.action === "home_summary" && !t.traits.plan.plan_id && /changes from Adi/i.test(text('[data-testid="your-requests"]')), "the request is visible after the first startup response, before loading the plan");
  out(!$('[data-testid="req-approve"]'), "approval is not available before the permission check");
  await settle();
  const steps = $$("[data-rail] [data-step]").map((b) => b.dataset.step);
  out(JSON.stringify(steps) === JSON.stringify(["requests", "history"]), "run mode: the rail shows only Your requests and History: " + steps.join(", "));
  out(!!$('[data-testid="rail-run-full"]'), "with a quiet Open the full tool link");
  const page = text('[data-testid="your-requests"]');
  out(/Adi handed you 9 changes to run/.test(page) && /please run these/.test(page), "the request says who handed what, with the note: " + page.slice(0, 120));
  // The kernel's clock is 23 minutes behind this browser: a request made just now (by
  // the kernel's clock) still says "just now", never "23 min ago".
  {
    const late = new Date(Date.now() - 23 * 60000).toISOString();
    const tasks = JSON.parse(JSON.stringify(t.traits.tasks));
    tasks.handoff.now = late;
    tasks.handoff.for_me.forEach((r) => { r.at = late; });
    t.apply({ tasks });
    await settle();
    const shown = text('[data-testid="your-requests"]');
    out(/just now/.test(shown) && !/23 min ago/.test(shown), "a skewed browser clock still says just now: " + (shown.match(/(just now|\d+ min ago)/) || [""])[0]);
  }  out(/shortcut/i.test(text('[data-testid="req-kinds"]')), "a summary by kind: " + text('[data-testid="req-kinds"]'));
  out(!!$('[data-testid="req-perm"]'), "their own permission check: " + text('[data-testid="req-perm"]').trim());
  out(/1 still needs a decision/.test(text('[data-testid="req-step-decide"]')) && !!$('[data-testid="req-decide"]'), "a Decide first step: " + text('[data-testid="req-step-decide"]').trim().slice(0, 80));
  out($$('[data-testid="req-change"]').length === 9, "a read-only list of the 9 changes");
  {
    const original = JSON.parse(JSON.stringify(t.traits.tasks));
    const modified = JSON.parse(JSON.stringify(original));
    const request = modified.handoff.for_me[0];
    const ready = request.changes.filter((c) => c.ready);
    ready[0].ready = false;
    ready[0].readiness_label = "Excluded";
    ready[0].readiness_tone = "needs";
    ready[0].why = "This change is not included in the plan.";
    request.ready--;
    t.apply({ tasks: modified });
    await settle();
    const rows = $$('[data-testid="req-change"]');
    const excluded = rows.find((r) => r.querySelector("[data-req-op]")?.dataset.reqOp === ready[0].op);
    const readyChips = rows.filter((r) => [...r.querySelectorAll(".ui-chip")].some((c) => c.textContent.trim() === "Ready")).length;
    out(readyChips === request.ready && /not included/.test(excluded?.textContent || "") && text('[data-testid="req-approve"]').includes(`Approve ${request.ready}`), `the row chips, explanation and Approve count agree (${readyChips} ready, ${request.ready} expected)`);
    const approved = ready[1];
    approved.approval = "approved";
    approved.readiness_label = "Approved";
    approved.readiness_tone = "approved";
    request.approved = 1;
    t.apply({ tasks: modified });
    await settle();
    out(text('[data-testid="req-steps"]').includes(`${request.ready - 1} ready for you`) && text('[data-testid="req-approve"]').includes(`Approve ${request.ready - 1}`), "already approved work is not counted as awaiting approval");
    t.apply({ tasks: original });
    await settle();
  }
  await click($('[data-testid="req-change"] [data-req-op]'));
  const insp = text('[data-testid="req-insp"]');
  out(/Who decided (Adi|Rule)/.test(insp) && !$('[data-testid="req-insp"] [data-dest-change],[data-testid="req-insp"] [data-detail-change]'), "its inspector says who decided, with no Change: " + insp.slice(0, 80));
  // Send back: blocked changes are ticked for him.
  await click($('[data-testid="req-back"]'));
  out(!!$('[data-testid="req-back-form"]') && $$("[data-req-tick]").length > 0, "Send back asks for a note and which changes");
  await click($('[data-testid="req-back"]'));
  await click($('[data-testid="req-decline"]'));
  await click($('[data-testid="req-decline-send"]'));
  out(!t.sent.some((m) => m.action === "handoff_decline"), "Decline needs a reason");
  await click($('[data-testid="req-decline"]'));
  await click($('[data-testid="req-approve"]'));
  out(/Approved 4 (operation|change)/.test((t.traits.status || {}).message || ""), "Ren approves the ready ones as himself: " + ((t.traits.status || {}).message || ""));
  out(!!$('[data-testid="your-requests"]'), "and stays on Your requests");
  await click($('[data-testid="req-run"]'));
  for (let i = 0; i < 20 && (t.traits.execution || {}).running; i++) await settle();
  out(((t.traits.execution || {}).applied || 0) === 4, "and runs them: " + JSON.stringify((t.traits.execution || {}).applied));
  out(!!$('[data-testid="your-requests"]'), "still in run mode after the run");
  out(/4 applied/.test(text('[data-testid="req-done"]')) && /still open/.test(text('[data-testid="req-done"]')), "the request closes with its results: " + text('[data-testid="req-done"]').trim());
  {
    const original = JSON.parse(JSON.stringify(t.traits.tasks));
    const tasks = JSON.parse(JSON.stringify(original));
    const reason = "You don't have access to connection 'Sales'. Ask the connection owner.";
    Object.assign(tasks.handoff.done_for_me[0], {
      label: "3 selected changes", total: 2, results: { blocked: 2 }, can_send_back: true,
      blocked_changes: [{ title: "Customers", reason }, { title: "Orders", reason }],
    });
    t.apply({ tasks });
    await settle();
    const done = text('[data-testid="req-done"]');
    out(done.includes("2 changes from Adi") && !done.includes("3 selected changes") && done.includes("2 blocked"), "Finished shows the actual handoff count");
    out(text('[data-testid="req-finished-reason"]') === reason && $$('[data-testid="req-finished-change"]').every((r) => r.textContent.includes(reason)) && $$('[data-testid="req-finished-change"]').length === 2, "Finished explains the block on the card and both rows");
    out(!!$('[data-req-finished-back]'), "Finished offers Send back for blocked changes");
    t.apply({ tasks: original });
    await settle();
  }
  await click($('[data-step="history"]'));
  out(!!$('[data-pane="history"].active') && $$("[data-rail] [data-step]").length === 2, "History is open in run mode");
  await click($('[data-h-type="requests"]'));
  out(/Sales/.test(text('[data-testid="history-asks"]')), "History records the request: " + text('[data-testid="history-asks"]').trim().slice(0, 120));
  await click($('[data-testid="rail-run-full"]'));
  out(/voids Adi\u2019s approval/.test(text('[data-testid="run-full-warn"]')), "Open the full tool warns first: " + text('[data-testid="run-full-warn"]').trim().slice(0, 140));
  await click($('[data-testid="run-full-yes"]'));
  out($$("[data-rail] [data-step]").length > 5, "then the full rail is shown");
  await click($('[data-step="requests"]'));
  out(!!$('[data-testid="run-back"]'), "and Requests leads back to Your requests");
  await click($('[data-testid="run-back"]'));
  out(!!$('[data-testid="your-requests"]'), "which returns to run mode");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

// Decide as policy (FR-94) and the single policy approve (AC-92.6) in the real widget.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, W } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const change = async (n, value) => { if (n.type === "checkbox") n.checked = value; else n.value = value; n.dispatchEvent(new W.Event("change", { bubbles: true })); await wait(400); await t.settle(); await wait(50); await t.settle(); };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());

  // AC-94.1: a first visit with no profile adopted opens on Policy, Microsoft default preselected.
  await click($('[data-step="policy"]'));
  await t.settle();
  // The segmented control only shows the views that belong to the current rail step;
  // Configuration stays reachable even before adoption or after a policy failure.
  const tabs = $$('[data-testid="decide-tabs"] [role="tab"]').map((b) => b.textContent.replace(/\d[\d,]*$/, "").trim());
  out(tabs.join("|") === "Rules|Structure|People and access|Concepts", "Profile selection view: " + tabs.join(", "));
  out(!!$('[data-testid="policy-view"]'), "a first visit opens on Policy");
  // Each card is one line, the counts, and the full description behind Details.
  const sums = $$('[data-testid="policy-profile-summary"]').map((n) => n.textContent.trim());
  out(sums.length >= 3 && sums.every((x) => x.length <= 120) && $$('[data-testid="policy-profile"] details').length >= 3, "profile cards show one line each, with Details: " + sums[0]);
  const adopt = $$('[data-testid="policy-adopt"]').find((b) => /Use Microsoft default/.test(b.textContent));
  out(!!adopt && /primary/.test(adopt.className), "Microsoft default is preselected with one action");
  await click(adopt);
  out($$('[data-testid="decide-tabs"] [role="tab"]').map((b) => b.textContent.trim()).join("|") === "Rules|Structure|People and access|Concepts", "Policy has the four approved tabs");
  const strip = () => (($('[data-testid="policy-strip"]') || {}).textContent || "").replace(/\s+/g, " ");
  const stripChips = () => { const el = $('[data-testid="policy-strip"]'); return el ? [...el.querySelectorAll(".pol-ochip")] : []; };
  out(/\d+ open decisions?/.test(strip()) && stripChips().length >= 4, "the simulation strip shows open decisions, then the outcome counts: " + strip().slice(0, 160));
  const lead = ($('[data-testid="policy-decisions-left"]') || {}).textContent || "";
  out(/\(\d+ changes?\)/.test(lead), "questions left say how many changes they cover: " + lead.trim());
  // Why work is left, each reason with "Make a rule from this" (FR-94).
  const reasons = $$('[data-testid="policy-reason"]').map((r) => r.dataset.code);
  out($$('[data-testid="policy-reasons"] > ul > li').length <= 3 && $$('[data-testid="policy-reason"]').every((r) => r.tagName === "LI"), "left because is a short list (top 3 visible)");
  // The "automatic" outcome chip calls out how many still need an explicit approval
  // (not settled by a rule), separately from what the policy already settled.
  const own = [...doc.querySelectorAll('[data-testid="policy-strip"] [title]')].find((n) => /recommended, ready/.test(n.getAttribute("title") || ""));
  out(!!own, "operations still needing approval are called out separately from what's settled: " + (own ? own.getAttribute("title") : "none"));
  // The domain workspace rule decides Contoso's Medium destinations: no destination is left.
  out(reasons.includes("connection") && reasons.includes("ask:ask-medium-low") && !reasons.includes("destination"), "left because: " + reasons.join(", "));
  const sug = $('[data-pol-suggest="connection"]');
  out(!!sug, "a reason offers a rule");
  if (sug) {
    await click(sug);
    await wait(400); await t.settle(); await wait(50); await t.settle();
    const actionsText = (($('[data-testid="policy-actions"]') || {}).textContent || "");
    out($$('[data-testid="policy-rule"]').some((r) => r.dataset.rule === "my-defer-no-connection" && /mine/.test(r.textContent)) && !!$('[data-testid="policy-delta"]') && /Unsaved draft/.test(actionsText), "the suggested rule is a simulated draft of mine: " + ((($('[data-testid="policy-delta"]') || {}).textContent) || "").slice(0, 200));
    await click($("[data-pol-discard]"));
  }
  out(/^Adopted Microsoft default/.test((t.traits.status || {}).message || ""), "adopting is one decision: " + ((t.traits.status || {}).message || "").slice(0, 80));
  // Rules are grouped by pipeline stage (structure, landing data, metadata, scope), not outcome.
  const groups = $$('[data-testid^="policy-group-"]').map((g) => g.dataset.testid.replace("policy-group-", ""));
  out(["structure", "landing", "content", "triage"].every((g) => groups.includes(g)), "rules grouped by stage: " + groups.join(", "));

  // A chip edit re-simulates with no write; Save records it (AC-92.8).
  const decisionsBefore = t.sent.filter((m) => m.action === "policy_save").length;
  const toggle = $('[data-pol-enabled="reuse-same-named-domain"]');
  await change(toggle, false);
  out(!!t.sent.find((m) => m.action === "policy_simulate"), "an edit is simulated");
  const actionsAfterEdit = (($('[data-testid="policy-actions"]') || {}).textContent || "");
  out(!!$('[data-testid="policy-delta"]') && /Unsaved draft/.test(actionsAfterEdit) && !/Simulating/.test((($('[data-testid="policy-impact"]') || {}).textContent) || ""), "the draft's effect is shown: " + ((($('[data-testid="policy-delta"]') || {}).textContent) || "").slice(0, 160));
  out(t.sent.filter((m) => m.action === "policy_save").length === decisionsBefore, "nothing is saved while editing");
  const save = $('[data-testid="policy-save"]');
  out(!!save && !save.disabled, "Save is offered for the draft");
  await click($("[data-pol-discard]"));
  out(!!$('[data-pol-enabled="reuse-same-named-domain"]').checked && !$('[data-testid="policy-delta"]') && $('[data-testid="policy-save"]').disabled, "Discard drops the draft");
  // An edit and its undo leave a draft equal to the saved policy: nothing is unsaved
  // (live round 3: "Unsaved draft", "1 -> 1, no change").
  const simsBefore = t.sent.filter((m) => m.action === "policy_simulate").length;
  await change($('[data-pol-enabled="reuse-same-named-domain"]'), false);
  await change($('[data-pol-enabled="reuse-same-named-domain"]'), true);
  const undone = (($('[data-testid="policy-actions"]') || {}).textContent || "");
  out(!/Unsaved draft/.test(undone) && $('[data-testid="policy-save"]').disabled && $("[data-pol-discard]").disabled && !$('[data-testid="policy-delta"]') && !/Unsaved changes/.test(doc.body.textContent), "an edit and its undo leave nothing unsaved: " + JSON.stringify([undone.trim(), $('[data-testid="policy-save"]').disabled, $("[data-pol-discard]").disabled, !!$('[data-testid="policy-delta"]'), /Unsaved changes/.test(doc.body.textContent)]));
  out(t.sent.filter((m) => m.action === "policy_simulate").length <= simsBefore + 1, "the undo is not simulated again");
  const param = $('[data-pol-param="defer-stale"]');
  await change(param, "730");
  await click($('[data-testid="policy-save"]'));
  out(/^Policy saved/.test((t.traits.status || {}).message || ""), "Save records the policy: " + ((t.traits.status || {}).message || "").slice(0, 80));

  // The deferred count opens why (by rule or reason); the profile cards count rules.
  // Once a profile is adopted, the profile list collapses behind "Change profile".
  await click($("[data-pol-profiles]"));
  await t.settle();
  const rulesMix = (($('[data-testid="policy-profile-rules"]') || {}).textContent || "").trim();
  out(/\d+\s+(automatic|I approve|ask me|later|skip)/.test(rulesMix), "profile cards count their rules, not operations: " + rulesMix);
  await click($("[data-pol-profiles]"));
  await t.settle();
  const openDeferred = $('[data-testid="policy-open-deferred"]');
  out(!!openDeferred, "the deferred count opens its reasons");
  if (openDeferred) {
    await click(openDeferred);
    out($$('[data-testid="policy-out-reason"]').length >= 1, "deferred because: " + $$('[data-testid="policy-out-reason"]').map((r) => r.textContent.replace(/\s+/g, " ").trim()).join(" | ").slice(0, 160));
    // Listing one reason lists exactly its operations (Fabric round 13b).
    const reasonRow = $('[data-testid="policy-out-reason"]');
    const expected = Number((reasonRow.querySelector(".num") || {}).textContent.replace(/\D/g, ""));
    await click(reasonRow.querySelector('[data-testid="policy-deferred-list"]'));
    await wait(300); await t.settle();
    const vg = t.traits.view_groups || {};
    out(vg.params && vg.params.out === "deferred" && vg.rows_total === expected && $$('[data-testid="scope-chip"]').some((c) => /^Later: /.test(c.textContent)), `the reason's list holds its ${expected} operation(s) (${vg.rows_total}), with a chip`);
    // "List them" switched us to the Plan step (Items/Operations); return to Policy via the rail.
    await click($('[data-step="policy"]'));
  }
  out(/decisions made by you/.test((($('[data-testid="policy-your-decisions"]') || {}).textContent) || ""), "the policy header counts your decisions");
  // Mappings and Structure are part of the policy.
  await click($('[data-pol-tab="mappings"]'));
  out(!!$('[data-testid="policy-mappings"]') && !!$('[data-pol-concept="glossary_term"]'), "Mappings: concepts and sources");
  await click($('[data-pol-tab="rules"]'));

  // What's left: the Worklist of what no rule settled (AC-94.3).
  await click($('[data-step="plan"]'));
  const hero = Number((($('[data-testid="decisions-left"]') || {}).textContent || "").replace(/\D/g, ""));
  const counted = Number(lead.replace(/,/g, "").match(/\d+/)[0]);
  out(hero === counted, `the Worklist lists exactly the decisions counted (${hero} cards, ${counted} decisions)`);
  const heroSub = (($('[data-testid="decide-hero"]') || {}).textContent || "");
  out(/open decision/i.test(heroSub) && /manual task/.test(heroSub), "the Worklist hero explains what's left, including manual tasks elsewhere: " + heroSub.replace(/\s+/g, " ").slice(0, 160));
  out(!$$(".gl-note").some((n) => /Manual tasks: set these up yourself/.test(n.textContent)), "guided tasks are not Worklist decisions");
  // Every account without a matching connection is one decision: a table with a
  // connection per account and bulk actions (Fabric round 12).
  const connsPick = $('[data-wl-pick="conns"]');
  out(!!connsPick, "one connections card in What's left");
  if (connsPick) {
    await click(connsPick);
    const crow = $$('[data-testid="conns-row"]');
    out(crow.length >= 2 && !!$('[data-testid="conns-defer"]') && !!$('[data-testid="conns-tasks"]'), `the card lists ${crow.length} accounts with Defer and guided tasks`);
    out(/Draft a rule: /.test(($('[data-testid="conns-tasks"]') || {}).textContent || ""), "guided tasks for all is labelled as a draft rule");
    const sel = crow[0].querySelector("select");
    const opt = [...sel.options].find((o) => o.value);
    if (opt) {
      await change(sel, opt.value);
      await click($('[data-testid="conns-apply"]'));
      await click($("[data-q-confirm]"));
      await wait(300); await t.settle();
      out(/Recorded the connection of \d+ account/.test((t.traits.status || {}).message || ""), "a connection per account is recorded at once: " + ((t.traits.status || {}).message || "").slice(0, 80));
    } else {
      out(true, "no connection to choose here");
    }
  }
  const from = $("[data-pol-rule-from]");
  if (from) {
    await click(from);
    await wait(400); await t.settle();
    out(!!$('[data-testid="policy-view"]') && $$('[data-testid="policy-rule"]').some((r) => /mine/.test(r.textContent)), "Make a rule from this opens a draft rule of mine");
    await click($("[data-pol-discard]"));
  } else {
    out(true, "no open card to make a rule from");
  }

  // Rule reach opens Plan Changes with a return link and the shared Why inspector.
  await click($('[data-step="policy"]'));
  const rb = $$("[data-pol-byrule]").find((b) => !b.disabled && /[1-9]/.test(b.textContent));
  out(!!rb, "rule reach links to the changes it decided");
  await click(rb);
  const rows = $$('[data-testid="object-row"]');
  out(rows.length > 0 && !!$('[data-testid="plan-rule-banner"]'), `its changes, with a return banner (${rows.length})`);
  await click(rows[0].querySelector("[data-detail]"));
  out(!!$('[data-testid="detail-policy-matched"]'), "why names the facts that matched");

  // Explore: Hidden by policy and Decided by (AC-94.5).
  await click($('[data-testid="plan-view-all"]'));
  await click($("[data-views-toggle]"));
  await click($('[data-x-preset="needs"]'));
  out(!!$('[data-testid="chip-policy-hidden"]'), "All items offers Hidden by policy");
  await click($('[data-step="policy"]'));
  await click($('[data-plan-source="you"]'));
  out(t.traits.objects.params.by === "you" && !!$('[data-testid="plan-view-all"][aria-selected="true"]'), "your decisions open Plan filtered to You");

  // Run: approve the exact current Rules subset, without applying it.
  await click($('[data-step="run"]'));
  await click($('[data-run-tab="tasks"]'));
  const guided = $('[data-testid="run-guided"]');
  out(!!guided && /Manual tasks/.test(guided.textContent) && /acknowledgement only/.test(guided.textContent), "Run lists guided work as manual tasks with acknowledgement-only semantics");
  await click($('[data-run-tab="approve"]'));
  const ap = $('[data-approve-source="rules"]');
  out(!!ap && !ap.disabled, "Run offers source-scoped rule approval");
  if (ap && !ap.disabled) {
    const bucket = t.traits.plan.stats.approval_sources.rules;
    await click(ap);
    const sentA = t.sent.filter((m) => m.action === "approve").pop() || {};
    out(sentA.source === "rules" && sentA.ready_digest === bucket.ready_digest && sentA.count === bucket.count && !sentA.fingerprints, "approval sends the exact bounded source-set digest and count");
    out(t.traits.plan.stats.approval_sources.rules.count === 0, "those rule decisions are now approved");
    out(!t.sent.some(m => m.action === "execute"), "approval never runs a change");
  }
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

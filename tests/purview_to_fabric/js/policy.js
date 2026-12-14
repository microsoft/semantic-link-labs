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
  // Policy's own views (Rules, By rule, Exceptions & views) are what's "mine" here.
  const tabs = $$('[data-testid="decide-tabs"] [role="tab"]').map((b) => b.textContent.replace(/\d[\d,]*$/, "").trim());
  out(tabs.join("|") === "Rules|By rule|Exceptions & views", "Decide > Policy views: " + tabs.join(", "));
  out(!!$('[data-testid="policy-view"]'), "a first visit opens on Policy");
  // Each card is one line, the counts, and the full description behind Details.
  const sums = $$('[data-testid="policy-profile-summary"]').map((n) => n.textContent.trim());
  out(sums.length >= 3 && sums.every((x) => x.length <= 120) && $$('[data-testid="policy-profile"] details').length >= 3, "profile cards show one line each, with Details: " + sums[0]);
  const adopt = $$('[data-testid="policy-adopt"]').find((b) => /Use Microsoft default/.test(b.textContent));
  out(!!adopt && /primary/.test(adopt.className), "Microsoft default is preselected with one action");
  await click(adopt);
  const strip = () => (($('[data-testid="policy-strip"]') || {}).textContent || "").replace(/\s+/g, " ");
  const stripChips = () => { const el = $('[data-testid="policy-strip"]'); return el ? [...el.querySelectorAll(".pol-ochip")] : []; };
  out(/\d+ questions? left/.test(strip()) && stripChips().length >= 4, "the simulation strip shows questions left, then the outcome counts: " + strip().slice(0, 160));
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
  out(/exceptions?/.test((($('[data-testid="policy-exceptions-count"]') || {}).textContent) || ""), "the policy header counts exceptions");
  // Mappings and Structure are part of the policy.
  await click($('[data-pol-tab="mappings"]'));
  out(!!$('[data-testid="policy-mappings"]') && !!$('[data-pol-concept="glossary_term"]'), "Mappings: concepts and sources");
  await click($('[data-pol-tab="rules"]'));

  // What's left: the Worklist of what no rule settled (AC-94.3).
  await click($('[data-step="questions"]'));
  const hero = Number((($('[data-testid="decisions-left"]') || {}).textContent || "").replace(/\D/g, ""));
  const counted = Number(lead.replace(/,/g, "").match(/\d+/)[0]);
  out(hero === counted, `the Worklist lists exactly the decisions counted (${hero} cards, ${counted} decisions)`);
  const heroSub = (($('[data-testid="decide-hero"]') || {}).textContent || "");
  out(/question/.test(heroSub) && /manual task/.test(heroSub), "the Worklist hero explains what's left, including manual tasks elsewhere: " + heroSub.replace(/\s+/g, " ").slice(0, 160));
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

  // By rule: each operation with why, and Make exception (AC-94.4). "Make a rule from
  // this" (above) leaves us on Policy (dtab=policy); go there explicitly either way.
  await click($('[data-step="policy"]'));
  await click($('[data-dtab="byrule"]'));
  const rb = $("[data-pol-byrule]");
  out(!!rb, "By rule lists the rules that apply");
  await click(rb);
  const rows = $$('[data-testid="policy-byrule"] tbody tr');
  out(rows.length > 0 && /Automatic|Decide|Ask|Later|Skip/.test(rows[0].textContent), `its operations, with why (${rows.length})`);
  out(rows.some((r) => /because .+ is /.test(r.textContent)), "why names the facts that matched (AC-92.9): " + ((rows.find((r) => /because/.test(r.textContent)) || {}).textContent || "").replace(/\s+/g, " ").slice(0, 120));

  // Explore: Hidden by policy and Decided by (AC-94.5).
  await click($('[data-step="plan"]'));
  const modeOps = $('[data-all-mode="ops"]');
  if (modeOps) await click(modeOps);
  out(!!$('[data-testid="chip-policy-hidden"]'), "All items offers Hidden by policy");
  await click($('[data-step="policy"]'));
  await click($('[data-dtab="rules"]'));
  out(!!$('[data-testid="policy-exceptions"]'), "Rules & views lists the exceptions to the policy");

  // Run: Approve settled by policy (N), with the digest (AC-92.6).
  await click($('[data-step="run"]'));
  const guided = $('[data-testid="run-guided"]');
  out(!!guided && /\d+ manual tasks? \(\d+ changes?\)/.test(guided.textContent), "Run lists guided work as manual tasks: " + (guided ? guided.textContent.replace(/\s+/g, " ").slice(0, 80) : "none"));
  const ap = $('[data-testid="approve-policy"]');
  out(!!ap && /Approve settled by policy \(\d+\)/.test(ap.textContent), "Run offers: " + (ap ? ap.textContent.trim() : "nothing"));
  if (ap && !ap.disabled) {
    await click(ap);
    const dlg = $('[data-testid="policy-approve-dialog"]');
    out(!!dlg && !!$('[data-testid="policy-low-on-own"]') && /Approval check/.test(dlg.textContent), "the dialog shows the digest by rule, Low on their own, and the set hash");
    await click($('[data-testid="policy-approve"]'));
    const msg = (t.traits.status || {}).message || "";
    out(/^Approved \d+ (operation|change)\(s\) settled by policy/.test(msg), "approved under my identity: " + msg.slice(0, 90));
    const sentA = t.sent.filter((m) => m.action === "policy_approve").pop() || {};
    out(!!sentA.digest, "the exact set shown is sent (its hash)");
  }
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

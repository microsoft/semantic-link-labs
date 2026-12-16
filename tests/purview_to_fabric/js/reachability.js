// Functional parity: every capability of the 7e87d445 build (the last build before the flow
// redesign, installed as post2026121406) must stay reachable by navigation in the new UI.
// Each route starts from a rail step, clicks its way in, and expects the action hooks.
// A "?" before a click marks a step that applies only in some states.
// Add a route when a capability is added; a failing route means a capability was lost.
const live = require("./live.js");
// UX v3: Plan's Changes, Purview objects, Governance concepts, Where it lands and Edit
// decisions in bulk are all Plan > Explore (lens, rows, node) and its Saved views presets.
const EXPLORE = ['[data-step="plan"]', '[data-dtab="all"]'];
const PLAN = [...EXPLORE, '[data-x-lens="source"]', '[data-x-rows="changes"]'];
const POLICY = ['[data-step="policy"]'];
const ROUTES = [
  // [7e87d445 location, capability, clicks, expected hooks]
  ["Overview", "journey and next step", ['[data-step="overview"]'], ['[data-testid="overview-journey"]', '[data-step="plan"]']],
  ["Overview", "top open decisions", ['[data-step="overview"]'], ['[data-testid="home-blockers"]']],
  ["Overview", "waiting on other work (prerequisites, guided setup)", ['[data-step="overview"]'], ['[data-testid="home-waiting"]']],
  ["Overview", "progress by Purview source, opening its drill-down", ['[data-step="overview"]'], ['[data-testid="home-progress"] [data-explore-path]']],
  ["Overview", "since your last visit", ['[data-step="overview"]'], ["[data-mark-seen]"]],
  ["Overview", "read-only assessment report", ['[data-step="overview"]'], ['[data-assessment="html"]', '[data-assessment="json"]', '[data-assessment="csv"]']],
  ["Connect", "connection form and sign-in methods", ['[data-step="connect"]', "[data-conn-change]"], ["[data-auth-mode]", "[data-connect]"]],
  ["Connect", "Fabric connections: create and refresh", ['[data-step="connect"]'], ['[data-testid="connect-create-connection"]', '[data-testid="connect-refresh-connections"]']],
  ["Connect", "permission preflight", ['[data-step="connect"]'], ["[data-preflight-run], [data-preflight]"]],
  ["Discover", "read Purview again", ['[data-step="discover"]'], ["[data-inventory]"]],
  ["Discover", "drill down by source and account", ['[data-step="discover"]'], ["[data-explore-path]", "[data-drill-queue]"]],
  ["Discover", "coverage, scopes read and diagnostics", ['[data-step="discover"]'], ['[data-testid="discover-tech"]', '[data-testid="capability-strip"]', "[data-diagnostics]"]],
  ["Discover", "kept for later: coming later and kept", ['[data-step="discover"]'], ['[data-testid="discover-coming"] [data-discover-objects="concepts"]', '[data-testid="discover-kept"]']],
  ["Plan › Purview objects", "search, curation, moved, source, decided by, export", ['[data-step="discover"]', '[data-discover-objects="objects"]'], ["[data-obj-search]", "[data-obj-curation]", "[data-obj-moved]", "[data-obj-source]", "[data-obj-by]", '[data-export="objects"]', '[data-testid="object-row"] [data-detail]']],
  ["Plan › Governance concepts", "concepts by kind (Explore › By concept)", ['[data-step="discover"]', '[data-discover-objects="concepts"]'], ['[data-x-lens="concept"][aria-pressed="true"]', '[data-x-node="glossary_terms"]', "[data-obj-search]", '[data-testid="concept-row"] [data-detail]', "[data-obj-curation]"]],
  ["Plan › Items", "changes: outcome, kind, source, group by rule, decided by, export", PLAN, ["[data-obj-outcome]", "[data-obj-kind]", "[data-obj-source]", "[data-obj-search]", "[data-obj-group]", "[data-obj-by]", '[data-export="objects"]']],
  ["Plan › Edit decisions in bulk", "Saved views presets: queues, facets, hidden, sort, chips, select all, decide for a group", [...EXPLORE, "[data-views-toggle]", '[data-x-preset="needs"]'], ['[data-testid="x-preset-line"]', "[data-x-back]", "[data-queue]", "[data-decide-search]", "[data-facet]", "[data-show-hidden]", "[data-sort]", "[data-chip]", "[data-all-matching]", "[data-group-toggle], [data-group-decide]"]],
  ["Plan › Destinations", "choose, accounts, accept High, search (Explore › By destination › Review all destinations)", [...EXPLORE, '[data-x-lens="destination"]', "[data-x-where]"], ['[data-testid="x-tree"] [data-x-node]', "[data-dest-choose]", "[data-where-expand]", "[data-accept-preview]", "[data-dest-search]", "[data-dest-status]"]],
  ["Plan › Changes", "the change on its own line, who decided as a compact chip", PLAN, ['[data-testid="object-row"] .gl-ochg > .gl-kind', '[data-testid="object-row"] .gl-ochg .gl-by [data-testid="decision-source"]']],
  ["Plan › detail", "before → after, change, reset to rule, make a rule", [...PLAN, '[data-testid="object-row"] [data-detail]'], ["[data-insp-change]", "[data-pol-reset-op]", "[data-pol-op-rule]", "[data-detail-close]"]],
  ["Plan › detail", "why stack and every action, with a scroll cue", [...PLAN, '[data-testid="object-row"] [data-detail]'], ['[data-testid="decision-why-stack"]', '[data-testid="detail-ask"]', "[data-insp-change]", "[data-pol-reset-op]", "[data-pol-op-rule]", '.pv2fab-insp [data-testid="insp-more"]']],
  ["Plan › detail", "later until, skip with reason, wave, priority, assign", [...PLAN, '[data-testid="object-row"] [data-detail]', "[data-insp-change]"], ["[data-detail-until]", "[data-detail-defer]", "[data-detail-reason]", "[data-detail-exclude]", "[data-detail-wave]", "[data-detail-set]", "[data-detail-level]", "[data-detail-assignee]", "[data-detail-assign]", "[data-comments]"]],
  ["Plan › detail", "edit value, choose, connection input (shortcut)", [...PLAN, '[data-detail^="shortcut|"]', "[data-insp-change]"], ["[data-edit]", "[data-choice]", "[data-input]", "[data-input-save]", "[data-load-connections]", '[data-testid="cc-offer"] [data-cc-open]']],
  ["Plan › detail", "mirror tables and manual prerequisites", [...PLAN, '[data-detail^="mirror|"]', "[data-insp-change]"], ["[data-multi]", "[data-prereq]"]],
  ["Policy › Exceptions & views", "saved views", [...EXPLORE, '[data-x-lens="source"]', "[data-views-toggle]"], ["[data-view-name]", "[data-view-save]", "[data-x-preset]"]],
  ["Plan › Explore", "lenses, rows, lens tree and the node card", EXPLORE, ['[data-x-lens="source"]', '[data-x-lens="destination"]', '[data-x-lens="concept"]', '[data-x-rows="items"]', '[data-x-rows="changes"]', '[data-testid="x-tree"]', '[data-testid="x-card"]']],
  ["Plan › Explore", "a source node: change destination, ask", [...EXPLORE, '[data-x-lens="source"]', '[data-x-rows="items"]', '[data-testid="x-tree"] [data-x-node^="collection|"]'], ['[data-testid="x-card"][data-type="source"]', '[data-testid="x-change-dest"]', '[data-testid="x-ask-dest"]', "[data-x-expand]"]],
  ["Plan › Explore", "selection: decide, later, skip, assign, ask, rule, select all matching", [...EXPLORE, '[data-x-node=""]', "[data-x-pick-page]"], ['[data-testid="x-selbar"]', "[data-x-decide]", '[data-x-bulk="defer"]', "[data-x-skip]", "[data-x-assign]", "[data-x-ask]", "[data-x-rule]", "[data-x-clear]"]],
  ["Plan › Explore", "decide many: recommendation, shared answers, later, skip, bring back, remember", [...EXPLORE, "?[data-x-pick-page]:not(:checked)", "[data-x-decide]"], ['[data-testid="x-decide-modal"]', "[data-x-decide-opt]", '[data-testid="x-decide-apply"]', "[data-x-remember]", "[data-x-decide-cancel]"]],
  // UX v3 Hand off: proactive, from a selection, a destination, one change, or what is ready.
  ["Plan › Explore", "selection: hand off to run", ["?[data-x-decide-cancel]", ...EXPLORE, '[data-x-node=""]', "?[data-x-pick-page]:not(:checked)"], ['[data-testid="x-selbar"] [data-testid="x-hand"]']],
  ["Plan › Explore", "a destination node: hand off", ["?[data-x-clear]", ...EXPLORE, '[data-x-lens="destination"]', '[data-testid="x-tree"] [data-x-node]:not([data-x-node=""]):not([data-x-node="No place yet"])'], ['[data-testid="x-card"] [data-testid="x-hand-dest"]']],
  ["Plan › detail", "hand off one change to run", [...PLAN, '[data-testid="object-row"] [data-detail]'], ['[data-testid="detail-hand"], [data-testid="detail-ask-run"]']],
  ["Run › Approve", "hand off what is ready", ['[data-step="run"]', '[data-run-tab="approve"]'], ['[data-testid="run-hand-ready"]']],
  ["Policy › Rules", "rule on/off, outcome, why with sources, values", POLICY, ["[data-pol-enabled]", "[data-pol-outcome]", "[data-pol-why]", "[data-pol-param]"]],
  ["Policy › Rules", "switch profile", [...POLICY, "[data-pol-profiles]"], ["[data-pol-adopt]"]],
  ["Policy › Rules", "add a rule (what it is, fact), export, import, reset", [...POLICY, "[data-pol-add]"], ['[data-pol-new="type"]', "[data-pol-export]", "[data-pol-import]", "[data-pol-reset]"]],
  ["Policy", "later / hidden / exception counts", POLICY, ['[data-testid="policy-your-decisions"]', "[data-pol-open]"]],
  ["Policy › Structure", "template rules with preview", [...POLICY, '[data-pol-tab="structure"]'], ['[data-testid="structure-tree"]', "[data-structure-rule]", "[data-tpl]", "[data-tpl-reset]"]],
  ["Policy › Concepts and landing", "concepts and landing", [...POLICY, '[data-pol-tab="mappings"]'], ["[data-pol-concept]", "[data-pol-landing]"]],
  ["Policy › People and access", "role mappings", [...POLICY, '[data-pol-tab="people"]'], ["[data-pol-access]"]],
  ["Open decisions", "open decisions in focus and list, with its one-liner and the way to bulk edits", ['[data-step="plan"]', '[data-dtab="worklist"]'], ['[data-testid="wl-card"]', "[data-wl-pick]", '[data-q-mode="focus"]', '[data-q-mode="list"]', '[data-testid="open-decisions-oneliner"]', '[data-testid="open-decisions-explore"]']],
  ["Open decisions", "connections: per account, select all, one for all, keep for later", ['[data-step="plan"]', '[data-dtab="worklist"]', '[data-wl-pick^="conns"]'], ["[data-conns-pick]", "[data-conns-all]", "[data-q-confirm]", '[data-testid="conns-apply"]', '[data-testid="conns-one"]', '[data-testid="conns-defer"]', '[data-testid="conns-create"]', '[data-testid="cc-offer"]']],
  ["Open decisions", "ask someone, remember as a rule", ['[data-step="plan"]', '[data-dtab="worklist"]', '[data-wl-pick]:not([data-wl-type="conns"])'], ["[data-wl-ask]", "[data-q-remember], [data-pol-remember]"]],
  ["Open decisions", "concept kept for later, change it in Policy", ['[data-step="plan"]', '[data-dtab="worklist"]', '[data-wl-pick="defer.glossary_terms"]', "[data-q-later-change]"], ["[data-pol-concept]"]],
  ["Run", "four steps: approve, run, manual tasks, results", ['[data-step="run"]'], ['[data-testid="run-stepper"] [data-run-tab="approve"]', '[data-run-tab="run"]', '[data-run-tab="tasks"]', '[data-run-tab="results"]']],
  ["Run › Approve", "approve by source, choose", ['[data-step="run"]', '[data-run-tab="approve"]'], ["[data-approve-source], [data-approve]", "[data-run-choose]"]],
  ["Run › Run", "execute, pause, cancel, waves and the pre-run check", ['[data-step="run"]', '[data-run-tab="run"]'], ["[data-execute]", "[data-pause]", "[data-cancel]", '[data-testid="run-prerun"]']],
  ["Run", "by change type", ['[data-step="run"]', '[data-run-tab="approve"]'], ['[data-testid="run-by-kind"]']],
  ["Run", "approve settled by policy: preview, Low on their own, typed confirm", ['[data-step="run"]', '[data-run-tab="approve"]', '[data-testid="approve-policy"]'], ['[data-testid="policy-approve-dialog"]', "[data-pol-approve]", "[data-pol-approve-cancel]"]],
  ["Run", "choose changes to approve or hand off", ['[data-step="run"]', '[data-run-tab="approve"]', "[data-run-choose]"], ["[data-ready-pick]", "[data-approve-selected]", "[data-hand-ready-selected]"]],
  ["Run › Manual tasks", "manual tasks, to do / done / mine, open them in Plan", ['[data-step="run"]', '[data-run-tab="tasks"]'], ['[data-testid="run-guided"]', '[data-testid="run-guided-open"]', "[data-run-manual-show]"]],
  ["Run › Results", "landing readiness, created but not ready", ['[data-step="run"]', '[data-run-tab="results"]'], ["[data-readiness], [data-readiness-refresh]", '[data-testid="results-filter-not_ready"]']],
  ["Run › Organize", "assign, wave and priority", ['[data-step="run"]', '[data-run-tab="run"]', "?[data-run-organize]", "?[data-organize] summary"], ["[data-org-assign]", "[data-org-wave]", "[data-org-priority]", "[data-task-filter]"]],
  ["History", "activity log with filters, export, reassess", ['[data-step="history"]', '[data-hist-tab="activity"]'], ['[data-testid="history-timeline"]', "[data-h-type]", "[data-h-who]", "[data-h-when]", "[data-h-outcome]", "[data-act-export]", "[data-reassess]"]],
  ["History › Applied changes", "applied changes with undo", ['[data-step="history"]', '[data-hist-tab="applied"]'], ["[data-undo-plan]"]],
  ["Verify", "verdict, five gates with fix links, refresh", ['[data-step="verify"]'], ['[data-testid="verify-verdict"]', '[data-testid="verify-gates"]', "[data-readiness-refresh]"]],
  ["Verify › Coverage", "closeout per source, counts open Plan › Explore", ['[data-step="verify"]', '[data-verify-tab="coverage"]'], ["[data-closeout]"]],
  ["Verify › Outstanding work", "open work by owner, assign", ['[data-step="verify"]', '[data-verify-tab="outstanding"]'], ['[data-testid="verify-outstanding"]']],
  ["Verify › Sign-off", "continuity evidence, copy request", ['[data-step="verify"]', '[data-verify-tab="signoff"]'], ["[data-cont-save]", "[data-cont-status]", "[data-signoff-copy]"]],
  ["Verify › Report", "closeout, checklist download, past reports", ['[data-step="verify"]', '[data-verify-tab="report"]'], ["[data-readiness-download]", "[data-closeout]"]],
  ["Requests", "requests to decide or review", ['[data-step="requests"]'], ['[data-testid="requests"], [data-pane="tasks"] .slls-pv2fab-card']],
  // Last: it leaves the create form open.
  ["Open decisions", "create a connection: pre-filled form, Key Vault reference, help for anything unsupported", ["?[data-x-decide-cancel]", '[data-step="plan"]', '[data-dtab="worklist"]', '[data-wl-pick^="conns"]', '[data-testid="conns-create"]'], ['[data-testid="conn-create"]', '[data-cc-cred="KeyVault"]', '[data-testid="cc-help"] [data-load-connections]', '[data-testid="cc-create"]']],
];
(async () => {
  const t = await live();
  const { $, $$, click } = t;
  const doc = t.dom.window.document;
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  // Adopt the default profile once, as a user would on first visit.
  await click($('[data-step="policy"]'));
  if (!$("[data-pol-enabled]") && $("[data-pol-adopt]")) await click($("[data-pol-adopt]"));
  const lost = [];
  for (const [where, what, clicks, expect] of ROUTES) {
    let path = "";
    for (const step of clicks) {
      // A leading "?" marks a click that applies only in some states, such as adopting a policy once.
      const optional = step.startsWith("?"), sel = optional ? step.slice(1) : step;
      const n = $(sel);
      if (!n) { if (optional) continue; path = `cannot reach ${sel}`; break; }
      await click(n);
    }
    const missing = path ? [path] : expect.filter((sel) => !$(sel));
    console.log((missing.length ? "LOST " : "OK   ") + `${where}: ${what}${missing.length ? ` (missing ${missing.join(", ")})` : ""}`);
    if (missing.length) {
      lost.push(what);
      if (process.env.PV2FAB_REACH_DUMP) console.log("  hooks here: " + [...new Set($$("*").flatMap((e) => Object.keys(e.dataset)))].sort().join(" "));
    }
  }
  // The who-decided chip is one short word; the full source and rule name are its tooltip.
  for (const sel of PLAN) await click($(sel));
  const chips = $$('[data-testid="object-row"] [data-testid="decision-source"]');
  const longChip = chips.find((c) => !["You", "Rule", "Recommendation", "Nobody yet"].includes(c.textContent.trim()) || !c.title);
  console.log((chips.length && !longChip ? "OK   " : "LOST ") + `Plan › Changes: compact who-decided chips (${chips.length})${longChip ? `: "${longChip.textContent}"` : ""}`);
  if (!chips.length || longChip) lost.push("compact chips");
  const ruleChip = chips.find((c) => c.dataset.rulePolicy);
  if (ruleChip && !/:/.test(ruleChip.title)) { console.log("LOST Plan › Changes: a rule chip names its rule in the tooltip"); lost.push("rule tooltip"); }
  console.log(t.errors.length ? "ERRORS:\n" + t.errors.join("\n") : "no errors");
  t.close(); process.exit(!lost.length && !t.errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

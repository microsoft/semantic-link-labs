// UX regressions found in a real-Fabric pass (tour, '/', saved views, Undo, density,
// explore cells), checked against the real widget and controller.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, key, type, errors, W } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const plain = () => $(".slls-pv2fab-hint") || $(".slls-pv2fab-card");
  // 1. Tour: no longer opens on first draw; it opens from the command palette. Esc with
  // focus elsewhere in the tool, a click outside it, and a tab switch close it.
  out(!$(".ui-tour"), "the tour is not shown on first Home draw");
  await click($("[data-palette]")); const tourCmd0 = [...doc.querySelectorAll(".ui-pal-list li")].find((li) => /quick tour/.test(li.textContent)); await click(tourCmd0);
  out(!!$(".ui-tour"), "the tour opens from the command palette");
  await click(plain());
  out(doc.activeElement === t.el.querySelector(".slls-pv2fab"), "#2 a click on plain text focuses the tool (not the page body)");
  out(!$(".ui-tour"), "#1 a click outside the tour card closes it");
  await click($("[data-palette]")); const tourCmd = [...doc.querySelectorAll(".ui-pal-list li")].find((li) => /quick tour/.test(li.textContent)); await click(tourCmd);
  out(!!$(".ui-tour"), "the tour can be restarted from the command palette");
  await key(doc.activeElement === doc.body ? t.el.querySelector(".slls-pv2fab") : doc.activeElement, "Escape");
  out(!$(".ui-tour"), "#1 Esc closes the tour");
  await click($("[data-palette]")); await click([...doc.querySelectorAll(".ui-pal-list li")].find((li) => /quick tour/.test(li.textContent)));
  await click($('[data-step="plan"]'));
  out(!$(".ui-tour"), "#1 switching tabs closes the tour");
  await click($('[data-testid="plan-view-all"]'));
  out(!!$('[data-testid="object-row"]') || !!$("[data-obj-search]"), "Plan Changes lists changes first");
  // Edit decisions in bulk is a Saved views preset of Plan > Explore (UX v3).
  await click($("[data-views-toggle]")); await click($('[data-x-preset="needs"]'));
  // 2. "/" focuses the Decide search box and is not typed.
  await click($(".slls-pv2fab-rail .slls-pv2fab-railhead") || plain());
  const e2 = await key(doc.activeElement, "/");
  out(doc.activeElement === $("[data-decide-search]") && e2.defaultPrevented, "#2 '/' focuses Decide search and is not typed");
  await click($("[data-queue]"));
  const e3 = await key(doc.activeElement, "/");
  out(doc.activeElement === $("[data-decide-search]"), "#2 '/' after clicking a queue button");
  // 3. Saved views.
  if (!$('[data-testid="plan-saved-views"]')) await click($('[data-testid="plan-views-toggle"]'));
  await type($("[data-view-name]"), "P1 view"); await click($("[data-view-save]"));
  await type($("[data-view-name]"), "p1 VIEW "); await click($("[data-view-save]"));
  out($$("[data-view-open]").length === 1 && /Updated the view/.test(t.traits.status.message), "#3 saving an existing name updates it");
  await type($("[data-view-name]"), "FinalCheck view");
  t.apply({ status: { message: "a message arrives while typing", kind: "info" } }); await t.settle();
  out($("[data-view-name]").value === "FinalCheck view" && doc.activeElement === $("[data-view-name]"), "#3 typed text and focus survive a redraw");
  await click($("[data-view-save]"));
  out($$("[data-view-open]").length === 2 && $("[data-view-name]").value === "", "#3 a new name adds a row and clears the box (" + $$("[data-view-open]").map((b) => b.textContent).join(", ") + ")");
  await click($("[data-view-save]"));
  out(/Name the view first/.test(t.traits.status.message), "#3 an empty name says so");
  // 4. Defer then Undo.
  const hidden = () => Number((($('[data-queue="hidden"] .n') || {}).textContent || "0").replace(/\D/g, ""));
  await click($('[data-queue="needs"]'));
  const h0 = hidden();
  await click($("[data-group-toggle]")); await click($("[data-sub-expand]")); await click($("[data-detail]"));
  await click($("[data-detail-defer]"));
  const h1 = hidden(), msg1 = t.traits.status.message;
  await click($(".ui-toast-undo"));
  const h2 = hidden();
  out(h1 > h0 && h2 === h0, `#4 Defer then Undo: hidden ${h0} -> ${h1} -> ${h2}`);
  out(h1 - h0 === 1 || /wait for them are held/.test(msg1), "#4 the status explains work held with it: " + msg1);
  // 7. density
  const rootEl = t.el.querySelector(".slls-pv2fab");
  await click($("[data-density-toggle]")); const d1 = rootEl.getAttribute("data-density");
  await click($("[data-density-toggle]")); const d2 = rootEl.getAttribute("data-density");
  out(d1 !== d2, `#7 density toggles both ways (${d1} -> ${d2})`);
  await click($('[data-step="discover"]'));
  // Training findings: collections counted "later" on the tiles but "Kept" in the list.
  const keptRows = $$('[data-testid="discover-kept"]');
  out(keptRows.length > 0 && keptRows.every((r) => /Later/.test(r.textContent) && ![...r.querySelectorAll(".ui-chip, .slls-pv2fab-chip")].some((c) => c.textContent.trim() === "Kept")), "Discover's kept list uses the tiles' word: Later");
  const cell = $("[data-drill-queue]") || $("[data-explore-path]");
  out(cell && cell.tagName === "BUTTON", "#7 explore cells are buttons");
  if ($("[data-explore-path]")) { await click($("[data-explore-path]")); }
  const dc = $("[data-drill-queue]");
  out(dc && /in /.test(dc.getAttribute("aria-label") || ""), "#7 drill cell accessible name: " + (dc && dc.getAttribute("aria-label")));
  // Source-level drill-down: a visible chip, which clears the Source filter.
  await click($('[data-step="discover"]'));
  if ($("[data-explore-path='']") || !$("[data-drill-queue]")) await click($$("[data-explore-path]").find((b) => b.dataset.explorePath === "") || $("[data-explore-path]"));
  const top = $$("[data-drill-queue]").find((b) => !b.dataset.drillSub);
  if (top) {
    await click(top);
    out($$("[data-clear-scope]").length === 1 && (t.traits.decide.params || {}).source === top.dataset.drillSource, "a source-level drill-down shows a chip");
    await click($("[data-clear-scope]"));
    out(!(t.traits.decide.params || {}).source && !$("[data-clear-scope]"), "clearing it clears the Source filter");
  }
  // While the notebook works, the open detail panel stays (only locks and the status change).
  await click($('[data-queue="needs"]'));
  if (!$("[data-sub-expand]")) await click($("[data-group-toggle]"));
  if (!$("[data-detail]")) await click($("[data-sub-expand]"));
  await click($("[data-detail]"));
  const closeBtn = $("[data-detail-close]");
  t.apply({ busy: true, status: { message: "Recording the change", kind: "info" } }); await t.settle();
  const locks = $$(".slls-pv2fab-detail [data-busy-lock]");
  out(closeBtn.isConnected && !closeBtn.disabled && locks.length && locks.every((b) => b.disabled), "busy keeps the detail panel and locks only its actions");
  // The Undo toast waits for the notebook to finish the change.
  await click($("[data-detail-defer]"));
  t.apply({ busy: true }); await t.settle();
  await new Promise((r) => setTimeout(r, 9600));
  out(!!$(".ui-toast-undo"), "Undo stays while the change is still being recorded");
  t.apply({ busy: false }); await t.settle();
  out(locks.every((b) => !b.isConnected || !b.disabled), "the locks are released when the notebook is done");
  // Full screen exposes its state.
  const fs = $("[data-fullscreen]");
  const p0 = fs.getAttribute("aria-pressed"); await click(fs); const p1 = fs.getAttribute("aria-pressed"); await click(fs);
  out(p0 === "false" && p1 === "true" && fs.getAttribute("aria-pressed") === "false", "full screen has aria-pressed");
  out(!!$('[data-testid="journey-rail"]'), "the step rail has a test id");  // A drill-down chip shows at once, before the notebook answers.
  await click($('[data-step="discover"]'));
  const firstSource = $$('[data-pane="inventory"] tbody [data-explore-path]').find((b) => b.dataset.explorePath);
  if (firstSource) await click(firstSource);
  const drillCell = $("[data-drill-queue]");
  drillCell.dispatchEvent(new t.W.MouseEvent("click", { bubbles: true }));
  out($$('[data-testid="scope-chip"]').length === 1, "the scope chip shows before the notebook answers");
  await t.settle();
  const chip = $('[data-testid="scope-chip"]');
  out(chip && !chip.hasAttribute("data-pending") && /·/.test(chip.textContent), "and stays once it answers: " + (chip && chip.textContent));
  // Organize a whole group with a rule: Decide then lists what the rule covers.
  await click($('[data-clear-scope]'));
  await click($('[data-queue="needs"]'));
  await click($("[data-group-decide]"));
  const form = $("[data-group-form]");
  const aspect = form.querySelector("[data-group-aspect]");
  out(aspect && [...aspect.options].some((o) => o.value === "wave"), "the group form offers a wave");
  aspect.value = "wave"; aspect.dispatchEvent(new t.W.Event("change", { bubbles: true })); await t.settle();
  const f2 = $("[data-group-form]");
  f2.querySelector("[data-group-value]").value = "Wave 7";
  f2.querySelector("[data-rule-name]").value = "Into wave 7";
  await click(f2.querySelector("[data-rule-preview]"));
  await click($("[data-rule-save]"));
  out(/Plan lists them/.test($('[data-testid="status"]').textContent), "the status says where the covered operations are");
  out($$('[data-testid="scope-chip"]').some((c) => /Covered by rule: Into wave 7/.test(c.textContent)), "Decide is filtered to the rule");
  out($$('[data-testid="rule-covered"]').length >= 1 && $$('[data-testid="rule-chip"]').length >= 1, "groups show they are covered by a rule");
  if (!$("[data-sub-expand]")) await click($("[data-group-toggle]"));
  if (!$(".slls-pv2fab-items tr")) await click($("[data-sub-expand]"));
  out($$('[data-testid="rule-badge"]').some((b) => /Into wave 7/.test(b.textContent)), "operations carry the rule badge");  // A stable "finished" signal: data-state goes pending -> done with the request's seq.
  const statusEl = $('[data-testid="status"]');
  await click($('[data-queue="ready"]'));
  out(statusEl.dataset.state === "done" && statusEl.dataset.doneSeq === statusEl.dataset.seq, `status reports the request done (${statusEl.dataset.state} ${statusEl.dataset.seq}/${statusEl.dataset.doneSeq})`);
  const raw = $('[data-queue="needs"]');
  raw.dispatchEvent(new t.W.MouseEvent("click", { bubbles: true }));
  out(statusEl.dataset.state === "pending" && Number(statusEl.dataset.seq) > Number(statusEl.dataset.doneSeq), "and pending until the notebook answers");
  await t.settle();
  out(statusEl.dataset.state === "done", "then done");  // Without Purview access the saved snapshot is labeled as saved, with how to read Purview.
  await click($('[data-step="discover"]'));
  out(!$('[data-testid="saved-snapshot"]'), "no saved-snapshot banner while Purview can be read");
  t.apply({ connection: Object.assign({}, t.traits.connection, { source_access: { available: false, detail: "Use Service principal (Key Vault) or Sign in (device code)." } }) });
  await t.settle();
  const savedBanner = $('[data-testid="saved-snapshot"]');
  out(!!savedBanner && /Saved snapshot from .*not refreshed/.test(savedBanner.textContent) && /Key Vault/.test(savedBanner.textContent), "the saved snapshot is labeled and says how to read Purview");
  out(/\(saved\)/.test(t.el.textContent), "the snapshot status says (saved)");
  // Suggestions from other sessions: a focus check is sent quietly, and a notice offers them.
  t.apply({ connection: Object.assign({}, t.traits.connection, { source_access: { available: true } }) });
  await click($('[data-step="overview"]'));
  t.W.dispatchEvent(new t.W.Event("focus")); await t.settle();
  out(t.sent.some((a) => a.action === "poll_reviews" && a.seq === undefined) && !/Sent to the notebook/.test(($("[data-status]") || {}).textContent || ""), "a tab switch or focus checks for suggestions without a pending status");
  t.apply({ suggestions: Object.assign({}, t.traits.suggestions, { notice: { id: "n1", suggestions: 2, requests: 1, from: ["Test Agent"] } }) });
  await t.settle();
  const notice = $('[data-testid="review-notice"]');
  out(!!notice && /2 new suggestions from Test Agent and 1 new review request/.test(notice.textContent), "the notice says what is new and from whom");
  await click(notice.querySelector("[data-home-go]"));
  out(t.traits.tab === "decide" && !$('[data-testid="review-notice"]') && t.sent.some((a) => a.action === "view" && a.queue === "suggestions"), "Show opens the Agent suggestions queue and the notice goes away");
  // The real flow: another session proposes, the poll notices it and the notice shows.
  const realNow = Date.now; let skew = 0; Date.now = () => realNow() + skew;
  const noticeText = () => ($('[data-testid="review-notice"]') || {}).textContent || "";
  t.model.set("pending_action", { action: "__external_propose" }); await t.settle();
  skew += 20000; await click($('[data-step="overview"]'));
  out(/1 new suggestion from Test Agent/.test(noticeText()), "an external proposal is noticed by the poll on a tab switch: " + noticeText());
  await click($('[data-step="plan"]'));
  const hdr = $('[data-testid="header-notice"]');
  out(!$('[data-testid="review-notice"]') && !!hdr && !hdr.hidden, "on Plan the notice is a header indicator, not a page banner");
  await click($('[data-step="overview"]'));
  await click($("[data-notice-dismiss]"));
  await click($('[data-step="plan"]'));
  out($('[data-testid="header-notice"]').hidden && !$('[data-testid="review-notice"]'), "once dismissed it stays dismissed");
  // Seen on the tenant: an own action in between (a comment) read the suggestions again,
  // so the poll then found nothing new and showed no notice.
  t.model.set("pending_action", { action: "__external_propose" }); await t.settle();
  t.model.set("pending_action", { action: "comment", subject: "migration", text: "Looks fine." }); await t.settle();
  skew += 20000; await click($('[data-step="overview"]'));
  out(/1 new suggestion from Test Agent/.test(noticeText()), "a proposal read in by an own action in between is still noticed: " + noticeText());
  Date.now = realNow;
  // Decide redesign: the hero, the destination map, the picker and the planned create.
  await click($('[data-step="plan"]'));
  await click($('[data-testid="plan-view-worklist"]'));
  out(!!$('[data-testid="decisions-left"]') && /\d/.test($('[data-testid="decisions-left"]').textContent), "Decide shows the decisions-left hero");
  out(!!$('[data-testid="wl-rail"]') && !!$('[data-testid="wl-card"]'), "the Worklist is a rail of decisions plus one card");
  const outsideElements = [...doc.querySelectorAll('[data-pane="decide"] button, [data-pane="decide"] select, [data-pane="decide"] input, [data-pane="decide"] summary')].filter((e) => !e.closest('[data-testid="wl-card"]') && !e.closest(".slls-pv2fab-wl-rail") && !e.closest('[data-testid="decide-tabs"]') && !e.closest(".pv2fab-insp"));
  const outside = outsideElements.length;
  // Plan tabs and the shared inspector are separate from the question controls.
  out(outside <= 6, "the Worklist has at most 6 controls outside the card and the Decide views (" + outside + ": " + outsideElements.map(e => e.textContent.trim()).join("|") + ")");
  const railTab = [...doc.querySelectorAll(".slls-pv2fab-wl-row")].filter((b) => b.tabIndex === 0).length;
  out(railTab <= 1, "the rail is one tab stop");
  const railRows = $$("[data-wl-pick]");
  // Each rail row keeps its full label in the tooltip; its visible text is a question
  // (ends in "?") or a Later/Manual row (can wait / done by hand).
  const bad = railRows.filter((b) => {
    const textEl = b.querySelector(".t") || b.firstElementChild;
    const txt = (textEl.textContent || "").trim();
    const laterOrManual = b.closest('[data-testid="wl-later-sec"]') || b.closest('[data-testid="wl-manual-sec"]');
    return !(b.title && b.title.length) || !(laterOrManual || /\?$/.test(txt));
  });
  out(bad.length === 0, "rail labels hold the full label in title, full text in the tooltip" + (bad[0] ? ": " + bad[0].textContent : ""));
  let connRow = null;
  for (const b of railRows.slice(0, 30)) {
    if (!(b.title || "").includes(" · ")) continue;
    await click(b);
    if ($("[data-testid=\"wl-conn-list\"]") || $("[data-testid=\"wl-conn-status\"]")) { connRow = b; break; }
  }
  if (connRow) {
    const acct = connRow.title.slice(connRow.title.lastIndexOf(" · ") + 3).trim();
    out(!/List my connections/.test($('[data-testid="wl-card"]').textContent), "the connection card has no 'List my connections' step");
    out(t.sent.some((a) => a.action === "load_connections" && a.auto), "the connection card loads the connections by itself");
    t.apply({ connections: [{ id: "c-low", name: "Some other lake", type: "AzureDataLakeStorage", path: "https://other.dfs.core.windows.net/x" }, { id: "c-high", name: "Landing", type: "AzureDataLakeStorage", path: `https://${acct}.dfs.core.windows.net/landing` }, { id: "c-sql", name: "A SQL one", type: "SQL", path: "h;db" }] });
    await t.settle();
    const card = $('[data-testid="wl-card"]');
    if (/Data Lake|ADLS/i.test(connRow.title)) {
      out(/Recommended/.test($('[data-testid="wl-rec"]').textContent) && /Landing/.test($('[data-testid="wl-rec"]').textContent) && /High confidence/.test($('[data-testid="wl-rec"]').textContent), "an endpoint match is the High recommendation");
      const rowsTxt = $$(".slls-pv2fab-conn").map((b) => b.textContent);
      out(rowsTxt.length === 2 && !rowsTxt.some((x) => /A SQL one/.test(x)) && rowsTxt.some((x) => /endpoint/.test(x)) && rowsTxt.some((x) => /type/.test(x)), "the list shows only compatible connections, each with a match chip");
      out(!!card.querySelector("details[data-q-other] summary") && /Other answer/.test(card.querySelector("details[data-q-other] summary").textContent) && /Fabric connection ID/.test(card.querySelector("details[data-q-other] input[data-group-value]").getAttribute("placeholder") || ""), "a manual connection ID is inside the Other answer disclosure");
      await click($('[data-conn-pick="c-low"]'));
      out($('[data-conn-pick="c-low"]').getAttribute("aria-pressed") === "true" && $("[data-wl-apply][data-rec]").dataset.rec === "c-low", "choosing a Low match selects it for Apply, nothing is applied");
    }
  } else out(true, "no connection decision in this fixture (skipped)");
  // No raw workspace or lakehouse ID on a Worklist card; other decisions are plain links.
  const rawIds = () => $$('[data-testid="wl-card"] input, [data-testid="wl-card"] select').filter((e) => !e.closest("details:not([open])") && /workspace|lakehouse|connection id/i.test(`${e.getAttribute("aria-label") || ""} ${e.getAttribute("placeholder") || ""}`));
  let rawSeen = 0;
  for (const b of $$("[data-wl-pick]").slice(0, 40)) { await click(b); rawSeen += rawIds().length + (/Decide something else/.test(($('[data-testid="wl-card"]') || {}).textContent || "") ? 1 : 0); }
  out(rawSeen === 0, "no Worklist card shows a raw ID input or the 'Decide something else' select (" + rawSeen + ")");
  const dv0 = t.traits.decide, wl0 = dv0.worklist;
  const synth = { id: "g.synth", type: "group", stage: (wl0.rows[0] || {}).stage || "Connections", label: "Azure Data Lake Storage Gen2 · labscale", count: 3, ops: 3, group: "g", sub: "s", digest: "d", kind: "create_shortcut", reason: "", decisions: [{ intent: "input", aspect: "connection", label: "Fabric connection ID" }, { intent: "input", aspect: "lakehouse", label: "Target lakehouse ID" }, { intent: "input", aspect: "workspace", label: "Target workspace ID" }], lands: { gid: "collection|@lab-scale|*", label: "Lab-Scale", family: "shortcut", status: "assigned", entry: { workspace: "PV2Fab Demo", lakehouse: "lh_lab", domain: null } } };
  const withSynth = () => t.apply({ decide: Object.assign({}, dv0, { worklist: Object.assign({}, wl0, { rows: [synth].concat(wl0.rows) }) }) });
  await t.settle(); withSynth(); await t.settle();
  await click($('[data-wl-pick="g.synth"]'));
  withSynth(); await new Promise((r) => setTimeout(r, 30));
  const also = $('[data-testid="wl-also"]');
  out(rawIds().length === 0 && !!also && /Also needed for this source: where it lands/.test(also.textContent) && also.querySelectorAll("[data-wl-aspect-go]").length === 1, "the other decisions are plain links: " + (also && also.textContent));
  also.querySelector("[data-wl-aspect-go]").dispatchEvent(new t.W.MouseEvent("click", { bubbles: true }));
  await new Promise((r) => setTimeout(r, 30));
  const destDefault = $('[data-testid="wl-dest-default"]');
  out(!!destDefault && /Uses the Lab-Scale destination: .*PV2Fab Demo.*lh_lab/.test(destDefault.textContent) && !!destDefault.querySelector('[data-dest-choose="collection|@lab-scale|*"]') && /Change/.test(destDefault.textContent), "where it lands shows the inherited destination with Change…");
  out(rawIds().length === 0 && !$('[data-testid="wl-card"] [data-wl-apply]') && /connection/.test(($('[data-testid="wl-also"]') || {}).textContent || ""), "no workspace or lakehouse ID input, and the connection stays one click away");
  t.apply({ decide: dv0 });
  await t.settle();
  await click($('[data-wl-pick]'));
  const first = $('[data-wl-pick][aria-current="true"]');
  if ($('[data-wl-pick]:not([aria-current="true"])')) {
    await key(first || doc.body, "j");
    out(!!$('[data-wl-pick][aria-current="true"]') && $('[data-wl-pick][aria-current="true"]') !== first, "j moves to the next decision");
  }
  await click($('[data-testid="plan-view-all"]'));
  if (!$('[data-queue="needs"]')) { await click($("[data-views-toggle]")); await click($('[data-x-preset="needs"]')); }
  await click($('[data-queue="needs"]'));
  out(!!$('[data-queue="needs"]') && !!$("[data-decide-search]"), "All items holds the queues and the search");
  await click($('[data-testid="plan-view-all"]'));
  if (!$('[data-testid="plan-saved-views"]')) await click($('[data-testid="plan-views-toggle"]'));
  out(!!$('[data-testid="plan-saved-views"]') && !$('[data-testid="wl-card"]'), "Plan Changes holds the saved views");
  const whereBtn = $('[data-dtab="where"]');
  if (whereBtn) {
    await click(whereBtn);
    out(!!$('[data-testid="dest-row"]') && !!$("[data-dest-status]"), "'Where it goes' lists one row per source");
    out($$('[data-testid="dest-summary"] .slls-pv2fab-chip').length >= 4 && /sources/.test($('[data-testid="dest-summary"]').textContent) && !!$('[data-testid="dest-summary"] .slls-pv2fab-sharebar'), "the summary is a share bar plus chips");
    const choose = $("[data-dest-choose]");
    await click(choose);
    out(!!$('[data-testid="dest-picker"]'), "Choose opens the picker");
    await click($("[data-create-open]"));
    out(!!$('[data-create="name"]') && !!$('[data-create="capacity"]'), "create-new asks for a name and a capacity");
    await click($("[data-pick-close]"));
    out(!$('[data-testid="dest-picker"]'), "Close dismisses the picker");
    await click($("[data-accept-preview]"));
    out(!!$("[data-accept-apply]") || /No High-confidence/.test($(".slls-pv2fab-decide-main, .slls-pv2fab-pane.active").textContent), "accepting recommendations shows a preview first");
    await click($('[data-dtab="all"]'));
    out(!$('[data-testid="dest-row"]'), "All items leaves the map");
  } else out(true, "no destination groups in this estate (skipped)");
  // Opening in Fabric without a Purview sign-in: a neutral choice, never a red "Blocked".
  t.apply({ connection: { purview_account: "contoso", tenant_id: "t", blocked: true, purview_sign_in_needed: true, purview_auth_failure: "notebook_identity_unsupported", message: "A Purview access token could not be obtained", source_access: { available: false, detail: "x" } } });
  await t.settle();
  const choice = $('[data-testid="purview-sign-in-choice"]');
  const box = $("[data-connection]");
  out(!!choice && !box.querySelector(".slls-pv2fab-banner.error") && !/Blocked\./.test(box.textContent) && !/Purview not readable/.test(box.textContent), "needing a Purview sign-in is a neutral choice, not a red block");
  await click($('[data-testid="purview-sign-in-key-vault"]'));
  out($('[data-auth-mode="key_vault"]').classList.contains("active") && $("[data-kv]").style.display === "", "choosing Key Vault selects it and shows the secret-name fields");
  t.apply({ connection: Object.assign({}, t.traits.connection, { purview_sign_in_needed: false, message: "Migration 'x' was not found" }) });
  await t.settle();
  out(!!$("[data-connection] .slls-pv2fab-banner.error"), "a real connection problem is still a red block");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

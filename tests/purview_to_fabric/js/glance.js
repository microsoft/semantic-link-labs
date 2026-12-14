// At a glance: the Worklist tiers and mapping rows, deferring a concept, the picker
// and the object-centric All items, in the real widget against the happy-path estate.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, key, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="questions"]'));
  const tiers = $$('[data-testid^="wl-tier-"]').map((g) => g.dataset.testid);
  out(tiers[0] === "wl-tier-high" && tiers.indexOf("wl-tier-medium") < tiers.indexOf("wl-tier-low"), "the rail leads with Quick wins, then Medium, then Low: " + tiers.join(", "));
  out(/Quick wins/.test(text('[data-testid="decide-hero"]')), "the hero counts decisions by confidence");
  const card = () => $('[data-testid="wl-card"]');
  out(!!card().querySelector('[data-testid="mapping-row"]') && /In Purview/.test(card().textContent) && /In Fabric/.test(card().textContent), "the card shows what becomes what");
  out(card().querySelectorAll(".ui-crumb .c").length === 3 && /lh_sales/.test(card().querySelector(".ui-crumb").textContent), "and where: Domain › Workspace › Lakehouse");
  out(!!card().querySelector('[data-testid="wl-items"]') && !!card().querySelector('[data-testid="wl-travel"]'), "with its items and the curation that travels with them");
  out(!!card().querySelector("details.gl-why:not([open])"), "the explanation is collapsed");
  // A database's connection is recommended by its server, in the database's terms.
  await click($$("[data-wl-pick]").find((b) => /^SalesDB/.test(b.textContent)));
  out(/the SQL server of this database/.test(card().textContent) && !/storage account/.test(card().textContent), "a database's connection names its SQL server: " + (/Its endpoint is[^.]*\./.exec(card().textContent) || [""])[0]);
  // Keep the glossary for later: one click, no plan change, undoable.
  await click($('[data-wl-pick="defer.glossary_terms"]'));
  out(/Business glossary/.test(text('[data-testid="wl-glossary"]')) && /Customer/.test(text('[data-testid="wl-concepts"]')), "the glossary card shows each glossary with its terms");
  out(!/on \d+ assets?/.test(text('[data-testid="wl-concepts"]')), "terms show their own configuration, not asset counts");
  const revision = t.traits.plan.revision;
  await click($("[data-wl-defer]"));
  out(!!$('[data-testid="wl-deferred-band"]') && /Deferred — coming later/.test(text('[data-testid="wl-deferred-band"]')), "one click shows Deferred — coming later");
  out(t.traits.plan.revision === revision, "and the plan is unchanged");
  out(!!$('[data-wl-pick="defer.glossary_terms"].done'), "the rail marks it done");
  await click($("[data-wl-defer-undo]"));
  out(!$('[data-testid="wl-deferred-band"]') && !!$("[data-wl-defer]"), "Undo reopens it");
  // The picker: recommended first, the current choice in the footer, the keyboard.
  await click($('[data-wl-pick][data-i="0"]'));
  await click(card().querySelector("[data-dest-choose]"));
  out(!!$('[data-testid="dest-picker"]') && /Choose where Sales lands/.test(text('[data-testid="dest-picker"]')), "the picker says what it places");
  out(/lh_sales/.test(text('[data-testid="picker-recommended"]')) && !!$("[data-pick-userec]"), "the recommendation comes first, with Use recommended");
  out(/Sales.*Sales.*lh_sales/.test(text('[data-testid="picker-footer"]')), "the footer says where it lands: " + text('[data-testid="picker-footer"] .ui-crumb'));
  const wsOpts = $$('[data-testid="picker-col-workspace"] [data-pick-ws]');
  const ro = wsOpts.find((o) => /View only/.test(o.textContent));
  out(!!ro && ro.getAttribute("aria-disabled") !== "true" && /someone with write will need to run it/.test(ro.textContent), "a view-only workspace can be chosen, and says who runs it");
  out(wsOpts.indexOf(ro) === wsOpts.length - 1, "it is listed after the workspaces you can write to");
  await click(ro);
  out(/someone with write will need to run it/.test(text('[data-testid="picker-view-only"]')), "choosing it says so where it lands");
  const opts = $$('[data-testid="picker-col-domain"] .gl-opt');
  opts[0].focus();
  await key(opts[0], "ArrowDown");
  out(doc.activeElement === $$('[data-testid="picker-col-domain"] .gl-opt')[1], "arrow keys move within a column");
  await click($("[data-create-open]"));
  out(!!$('[data-testid="picker-new-workspace"]') && /New workspace in Sales \(planned\)/.test(text('[data-testid="picker-new-workspace"]')), "a new workspace is planned inline, in the domain");
  await click($("[data-create-cancel]"));
  const left = t.traits.decide.worklist.left;
  await click($("[data-pick-userec]"));
  out(!$('[data-testid="dest-picker"]') && t.traits.decide.worklist.left === left - 1, "Use recommended records the place and closes the picker");
  // All items: Purview objects with their curation; the drawer starts with the object.
  await click($('[data-step="plan"]'));
  await click($('[data-dtab="all"]'));
  out($$('[data-testid="object-row"]').length > 0 && /Glossary: Customer/.test(text(".gl-olist")), "All items lists objects with their curation");
  await click($('[data-testid="object-row"] [data-detail]'));
  out(!!$('[data-testid="detail-curation"]') && /Becomes/.test(text(".slls-p2f-detail")), "the drawer shows the object, what it becomes and its curation");
  await click($('[data-all-mode="concepts"]'));
  out(/Customer/.test(text(".gl-objmain")) && /A person or company/.test(text(".gl-objmain")) && /Kept for later/.test(text(".gl-objmain")), "governance concepts show their configuration");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

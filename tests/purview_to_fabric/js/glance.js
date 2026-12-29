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
  await click($('[data-step="plan"]'));
  // The rail is sectioned (no more confidence tiers): Questions, then Later, then Manual.
  const sections = $$('[data-testid="wl-rail"] > [data-testid]').map((g) => g.dataset.testid);
  out(sections.includes("wl-questions") && sections.indexOf("wl-later-sec") > sections.indexOf("wl-questions") && sections.indexOf("wl-manual-sec") > sections.indexOf("wl-later-sec"), "the rail lists Questions, then Later, then Manual: " + sections.join(", "));
  out(/open decisions?/i.test(text('[data-testid="decide-hero"]')) && /% decided/.test(text('[data-testid="decide-hero"]')), "the hero counts the open decisions and the percent decided");
  const card = () => $('[data-testid="wl-card"]');
  out(!!card().querySelector('[data-testid="mapping-row"]') && /In Purview/.test(card().textContent) && /In Fabric/.test(card().textContent), "the card shows what becomes what");
  out(card().querySelectorAll(".ui-crumb .c").length === 3 && /lh_sales/.test(card().querySelector(".ui-crumb").textContent), "and where: Domain › Workspace › Lakehouse");
  out(!!card().querySelector('[data-testid="wl-items"]') && !!card().querySelector('[data-testid="wl-travel"]'), "with its items and the curation that travels with them");
  out(!!card().querySelector("details.pv2fab-qwhy2:not([open])"), "the explanation is collapsed");
  // A database's connection is recommended by its server, in the database's terms.
  await click($$("[data-wl-pick]").find((b) => b.dataset.object === "SalesDB" || /SalesDB/.test(b.title || "")));
  out(/the SQL server of this database/.test(card().textContent) && !/storage account/.test(card().textContent), "a database's connection names its SQL server: " + (/Its endpoint is[^.]*\./.exec(card().textContent) || [""])[0]);
  // Keep the glossary for later: one click, no plan change, undoable.
  await click($('[data-wl-pick="defer.glossary_terms"]'));
  out(/Business glossary/.test(text('[data-testid="wl-glossary"]')) && /Customer/.test(text('[data-testid="wl-concepts"]')), "the glossary card shows each glossary with its terms");
  out(!/on \d+ assets?/.test(text('[data-testid="wl-concepts"]')), "terms show their own configuration, not asset counts");
  const revision = t.traits.plan.revision;
  await click($("[data-wl-defer]"));
  out(!!$('[data-testid="wl-deferred-band"]') && /Later — kept for when Fabric can receive them/.test(text('[data-testid="wl-deferred-band"]')), "one click shows Later — kept for when Fabric can receive them");
  out(t.traits.plan.revision === revision, "and the plan is unchanged");
  out(!!$('[data-wl-pick="defer.glossary_terms"].done'), "the rail marks it done");
  await click($("[data-wl-defer-undo]"));
  out(!$('[data-testid="wl-deferred-band"]') && !!$("[data-wl-defer]"), "Undo reopens it");
  // The picker: recommended first, the current choice in the footer, the keyboard.
  await click($('[data-wl-pick][data-i="0"]'));
  await click(card().querySelector("[data-dest-choose]:not([data-pick-ws])"));
  out(!!$('[data-testid="dest-picker"]') && /Choose where Sales lands/.test(text('[data-testid="dest-picker"]')), "the picker says what it places");
  out(/lh_sales/.test(text('[data-testid="picker-recommended"]')) && !!$("[data-pick-userec]"), "the recommendation comes first, with Use recommended");
  out(/Sales.*Sales.*lh_sales/.test(text('[data-testid="picker-footer"]')), "the footer says where it lands: " + text('[data-testid="picker-footer"] .ui-crumb'));
  const wsOpts = $$('[data-testid="picker-col-workspace"] [data-pick-ws]');
  out(wsOpts.length > 0 && wsOpts.every((o) => o.title === o.querySelector(".nm").textContent), "workspace options show the full name in a tooltip");
  const ro = wsOpts.find((o) => /View only/.test(o.textContent));
  out(!!ro && ro.getAttribute("aria-disabled") !== "true" && /someone with write will need to run it/.test(ro.textContent), "a view-only workspace can be chosen, and says who runs it");
  out(wsOpts.indexOf(ro) === wsOpts.length - 1, "it is listed after the workspaces you can write to");
  await click(ro);
  out(/someone with write will need to run it/.test(text('[data-testid="picker-view-only"]')), "choosing it says so where it lands");
  const opts = $$('[data-testid="picker-col-domain"] .gl-opt');
  opts[0].focus();
  await key(opts[0], "ArrowDown");
  out(doc.activeElement === $$('[data-testid="picker-col-domain"] .gl-opt')[1], "arrow keys move within a column");
  t.apply({ objects: { ...t.traits.objects } });
  await t.settle();
  const refreshed = $$('[data-testid="picker-col-domain"] .gl-opt');
  out(doc.activeElement === refreshed[1] && refreshed.filter(o => o.tabIndex === 0).length === 1,
    "background plan updates preserve the focused destination option");
  await click($("[data-create-open]"));
  out(!!$('[data-testid="picker-new-workspace"]') && /New workspace in Sales \(planned\)/.test(text('[data-testid="picker-new-workspace"]')), "a new workspace is planned inline, in the domain");
  await click($("[data-create-cancel]"));
  const left = t.traits.decide.worklist.left;
  await click($("[data-pick-userec]"));
  out(!$('[data-testid="dest-picker"]') && t.traits.decide.worklist.left === left - 1, "Use recommended records the place and closes the picker");
  // All items: Purview objects with their curation; the drawer starts with the object.
  await click($('[data-step="plan"]'));
  await click($('[data-dtab="all"]'));
  out(/of \d+ (items|changes)/.test(text('[data-testid="plan-range"]')) && $$('[data-testid="object-row"]').length > 0, "Plan > Explore lists the plan: " + text('[data-testid="plan-range"]'));
  await click($('[data-x-lens="destination"]'));
  await click($("[data-x-where]"));
  const sales = () => $$('[data-testid="dest-row"]').find((r) => r.querySelector('.nm[title="Sales"]'));
  await click(sales().querySelector("[data-dest-choose]"));
  await click($('[data-pick-item][data-name="lh_sales_archive"]'));
  await click($("[data-pick-confirm]"));
  out(/lh_sales_archive/.test(sales().textContent) && /Decided by: You/.test(sales().textContent) && sales().querySelector(".gl-conf").textContent === "Set", "a manually changed source destination shows its decision source alongside Set");
  await click(sales().querySelector("[data-dest-clear]"));
  out(!sales().querySelector('[data-testid="decision-source"]'), "clearing the source destination removes its attribution");
  await click($("[data-x-where]"));
  await click($('[data-x-rows="items"]'));
  await click($('[data-testid="plan-moved-all"]'));
  out($$('[data-testid="object-row"]').length > 0 && /Glossary: Customer/.test(text(".gl-olist")), "Purview objects list with their curation");
  await click($('[data-testid="object-row"] [data-detail]'));
  out(!!$('[data-testid="detail-curation"]') && /Becomes/.test(text(".slls-pv2fab-detail")), "the drawer shows the object, what it becomes and its curation");
  await click($('[data-x-lens="concept"]'));
  out(/Customer/.test(text(".gl-objmain")) && /A person or company/.test(text(".gl-objmain")) && /Kept for later/.test(text(".gl-objmain")), "governance concepts show their configuration");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

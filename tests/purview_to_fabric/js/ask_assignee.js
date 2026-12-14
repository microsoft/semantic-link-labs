// Ren opens the tool after Adi asked them to review where Sales lands.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="overview"]'));
  out(/1 decision was assigned to you/.test(text('[data-testid="home-asked"]')) && /adi@contoso.com/.test(text('[data-testid="home-asked"]')), "Home: " + text('[data-testid="home-asked"]').trim());
  await click($('[data-testid="home-asked"] [data-ask-open]'));
  const tiers = $$('[data-testid="wl-rail"] [role="group"]').map((g) => g.dataset.testid);
  out(tiers[0] === "wl-assigned-tier", "the rail leads with Assigned to me: " + tiers.slice(0, 2).join(", "));
  const asked = $('[data-testid="wl-asked"]');
  out(!!asked && /asked you to review their choice/.test(asked.textContent) && /Sales\s*\u203a\s*lh_sales/.test(asked.textContent), "the card shows the request and the choice");
  out(/Please confirm the Sales lakehouse/.test(asked ? asked.textContent : ""), "and the note");
  out(!!$("[data-wl-ask-confirm]"), "Confirm accepts the choice");
  await click($("[data-wl-ask-confirm]"));
  const sent = t.sent.filter((m) => m.action === "dest_set").pop() || {};
  out(!!sent.ask_id && sent.ask_action === "confirmed", "confirming records the answer with the decision");
  out(!$('[data-testid="wl-answered"]'), "answers by the people asked are activity, not questions");
  out(!$$('[data-testid="wl-assigned-tier"] [data-wl-pick^="dest."]').filter((b) => /^Sales/.test(b.textContent)).length, "the answered decision leaves Assigned to me");
  await click($('[data-step="history"]'));
  out(/ren@contoso.com confirmed/.test(text('[data-testid="history-asks"]')) && /Sales/.test(text('[data-testid="history-asks"]')), "History lists who asked whom and the answer, with who gave it: " + text('[data-testid="history-asks"]').trim().slice(0, 160));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

// Ren was asked to approve and run the Sales shortcuts Adi cannot write.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, click, errors, settle } = t;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  await click($('[data-step="overview"]'));
  out(/9 operations were handed to you to run/.test(text('[data-testid="home-run-asked"]')) && /adi@contoso.com/.test(text('[data-testid="home-run-asked"]')), "Home: " + text('[data-testid="home-run-asked"]').trim());
  out(!$(".ui-tour"), "no tour covers it");
  await click($('[data-testid="home-run-asked"] [data-home-go="execute"]'));
  const mine = $('[data-testid="run-asked"]');
  out(!!mine && /asked you to decide what is left, then approve and run 9 operations/.test(mine.textContent) && /4 ready for you/.test(mine.textContent) && /1 still needs your decision/.test(mine.textContent) && /please run these/.test(mine.textContent), "Run leads with what was asked, and the note");
  await click($("[data-ask-approve]"));
  out(/Approved 4 (operation|change)/.test((t.traits.status || {}).message || ""), "Ren approves them as himself: " + ((t.traits.status || {}).message || ""));
  await click($("[data-execute]"));
  for (let i = 0; i < 20 && (t.traits.execution || {}).running; i++) { const b = $("[data-execute]"); await settle(); }
  out(((t.traits.execution || {}).applied || 0) === 4, "and runs them: " + JSON.stringify((t.traits.execution || {}).applied));
  await click($('[data-step="questions"]'));
  out(/ran 4 operations in Sales: 4 applied, 5 still open/.test(text('[data-testid="wl-answered"]')), "the request is answered with the outcome: " + text('[data-testid="wl-answered"]').trim().slice(0, 120));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

// Adi cannot write to 'Sales' and its connection is still open: Run says what is left.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, click, type, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="run"]'));
  out(/9 operations in Sales need someone with write/.test(text('[data-testid="run-blocked"]')), "Run groups the Sales work: " + text('[data-testid="run-blocked"] b'));
  out(/5 still need a decision \(connection, guided setup\)/.test(text('[data-testid="run-left"]')) && /4 wait for those/.test(text('[data-testid="run-left"]')), "and says what is left: " + text('[data-testid="run-left"]'));
  await click($('[data-testid="run-ask"]'));
  const form = () => $('[data-ask-scrim] [data-testid="wl-ask-form"]');
  out(/decide what is still open \(connection, guided setup\), then approve and run 9/.test(text('[data-testid="ask-run-mode"]')), "the ask is to decide it and run it");
  await type(form().querySelector('[data-ask-field="person"]'), "Ren (ren@contoso.com)");
  await click(form().querySelector("[data-ask-send]"));
  const sent = t.sent.filter((m) => m.action === "ask").pop() || {};
  out(sent.mode === "run" && !!sent.run_ws, "it asks to run that workspace's work");
  out(/Waiting on Ren to run/.test(text('[data-testid="run-waiting"]')), "Run shows it waits on Ren");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

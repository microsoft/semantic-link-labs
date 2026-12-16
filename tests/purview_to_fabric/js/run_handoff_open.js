// Adi cannot write to 'Sales' and its connection is still open: Run says what is left,
// and the hand off asks who decides first.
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
  out(/9 changes in Sales need someone with write/.test(text('[data-testid="run-blocked"]')), "Run groups the Sales work: " + text('[data-testid="run-blocked"] b'));
  out(/5 still need a decision \(connection, manual setup\)/.test(text('[data-testid="run-left"]')) && /4 wait for those/.test(text('[data-testid="run-left"]')), "and says what is left: " + text('[data-testid="run-left"]'));
  await click($('[data-testid="run-ask"]'));
  const form = () => $('[data-ask-scrim] [data-testid="hand-form"]');
  out(/5 still need a decision/.test(text('[data-testid="hand-form"] .pv2fab-handdec')) && !!$('[data-testid="hand-decide-me"][aria-checked="true"]') && !$('[data-testid="hand-decide-them"][aria-checked="true"]'), "the hand off asks who decides first (I do, by default): " + text('[data-testid="hand-form"] .pv2fab-handdec'));
  const guid = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/i;
  out(/Sales/.test(text('[data-ask-scrim]')) && !guid.test(text('[data-ask-scrim]')), "the dialog names the workspace, never its ID: " + text('[data-testid="hand-ws"]').slice(0, 80));
  await type(form().querySelector('[data-ask-field="person"]'), "Ren (ren@contoso.com)");
  await click(form().querySelector("[data-ask-send]"));
  const sent = t.sent.filter((m) => m.action === "ask").pop() || {};
  out(sent.mode === "run" && !!sent.run_ws && sent.decide === "me", "it hands off that workspace's work, Adi deciding first by default: " + sent.decide);
  out(/Waiting on Ren to run/.test(text('[data-testid="run-waiting"]')), "Run shows it waits on Ren");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

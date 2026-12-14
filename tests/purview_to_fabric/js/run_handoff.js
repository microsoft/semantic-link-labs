// Adi cannot write to 'Sales': its ready shortcuts are handed to Ren from the Run tab.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, type, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="run"]'));
  const block = $('[data-testid="run-blocked"]');
  out(!!block && /9 operations in Sales need someone with write/.test(block.textContent) && /4 ready to run/.test(block.textContent) && /You have Viewer there/.test(block.textContent), "Run says what Adi cannot run and why: " + (block ? block.textContent.trim().slice(0, 120) : ""));
  out(/Can write there: Ren/.test(block ? block.textContent : ""), "and who can");
  out(!/Approve [1-9]/.test(text("[data-approve]")) || !/4/.test(text("[data-approve]")), "they are not in what Adi approves: " + text("[data-approve]").trim());
  await click($('[data-testid="run-ask"]'));
  const form = () => $('[data-ask-scrim] [data-testid="wl-ask-form"]');
  out(!!form() && /approve and run 9 operation/.test(text('[data-testid="ask-run-mode"]')), "Ask someone opens the form to approve and run");
  out(/can write on Sales/.test(form().innerHTML) && /no write on Sales/.test(form().innerHTML), "the picker marks who can write there");
  await type(form().querySelector('[data-ask-field="person"]'), "Ren (ren@contoso.com)");
  await click(form().querySelector("[data-ask-send]"));
  const sent = t.sent.filter((m) => m.action === "ask").pop() || {};
  out(sent.mode === "run" && !!sent.run_ws, "it asks to run that workspace's work");
  out(/Waiting on Ren to run/.test(text('[data-testid="run-waiting"]')), "Run shows it waits on Ren");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

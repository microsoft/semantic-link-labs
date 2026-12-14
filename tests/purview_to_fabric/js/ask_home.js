// Ren opens the tool on Home before any plan is loaded: the saved plan's summary and
// what was asked of them load on their own, and no tour covers them.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, settle } = t;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  await click($('[data-step="overview"]'));
  for (let i = 0; i < 20 && !$('[data-testid="home-asked"]'); i++) await settle();
  out(!t.sent.some((m) => m.action === "plan"), "no plan is built to show Home");
  out(t.sent.some((m) => m.action === "home_summary"), "Home asks for the saved plan's summary");
  out(/1 decision was assigned to you/.test(text('[data-testid="home-asked"]')), "what was asked shows on Home: " + text('[data-testid="home-asked"]').trim());
  out(!!$(".p2f-journey") && /From the saved plan/.test(text('[data-testid="home-saved"]')), "the journey card shows from the saved plan");
  out(!$(".ui-tour"), "no tour covers Home for someone arriving to answer a request");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

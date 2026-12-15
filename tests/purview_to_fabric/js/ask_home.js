// Ren opens the tool on Home before any plan is loaded: the saved plan's summary and
// what was asked of them load on their own, and no tour covers them.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, settle } = t;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  // Home is drawn from the saved summary first; the saved revision may then load in the
  // background (never a new build), so what Home showed first is recorded as it renders.
  let savedNote = false;
  const watch = new t.W.MutationObserver(() => { if (!savedNote && $(".p2f-journey") && /From the saved plan/.test(text('[data-testid="home-saved"]'))) savedNote = true; });
  watch.observe(t.el, { childList: true, subtree: true, characterData: true });
  await click($('[data-step="overview"]'));
  for (let i = 0; i < 20 && !$('[data-testid="home-asked"]'); i++) await settle();
  watch.disconnect();
  out(!t.sent.some((m) => m.action === "plan" && !m.saved), "no plan is built to show Home (only the saved revision is loaded)");
  const at = (a) => t.sent.findIndex((m) => m.action === a);
  out(at("home_summary") >= 0 && (at("plan") < 0 || at("home_summary") < at("plan")), "Home asks for the saved plan's summary first");
  out(/1 decision was assigned to you/.test(text('[data-testid="home-asked"]')), "what was asked shows on Home: " + text('[data-testid="home-asked"]').trim());
  out(savedNote, "the journey card shows from the saved plan");
  out(!$(".ui-tour"), "no tour covers Home for someone arriving to answer a request");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

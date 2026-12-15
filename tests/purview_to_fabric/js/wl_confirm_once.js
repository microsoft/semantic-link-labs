// Demo take: after one Confirm, focus mode said "Decision 2 of 5" beside "Open
// decisions 4", and two identical "Applied to 1 change(s)" toasts stacked.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "").replace(/\s+/g, " ");
  const doc = t.dom.window.document;
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="plan"]'));
  // A decision whose Confirm records a group answer: the Sales administrators.
  const pick = [...doc.querySelectorAll("[data-wl-pick]")].find((b) => /Who should administer/.test(b.textContent));
  if (pick) await click(pick);
  const c = $("[data-q-confirm]");
  const found = c && !c.disabled && c.hasAttribute("data-wl-apply") ? c : $("[data-wl-apply][data-rec]");
  out(!!found, "a decision confirmed with a group answer");
  if (found) {
    const before = (/Decision (\d+) of (\d+)/.exec(text(".p2f-qcount")) || []).slice(1).map(Number);
    out(before[0] >= 1 && before[1] >= 1, "focus mode counts the open decisions: " + text(".p2f-qcount"));
    const sentBefore = t.sent.filter((m) => m.action === "bulk").length;
    // A double click and Enter on the same answer.
    found.click(); found.click();
    await wait(50); await t.settle();
    const c2 = $("[data-q-confirm]");
    if (c2 && c2.dataset.scope === found.dataset.scope) c2.click();
    await wait(300); await t.settle();
    const bulk = t.sent.filter((m) => m.action === "bulk").length - sentBefore;
    out(bulk === 1, `one Confirm records once (${bulk} sent)`);
    const toasts = $$(".ui-toast").filter((x) => /Applied to/.test(x.textContent));
    out(toasts.length === 1, `one toast, not a stack (${toasts.length})`);
    const pos = /Decision (\d+) of (\d+)( · (\d+) answered)?/.exec(text(".p2f-qcount"));
    const tab = Number((/Open decisions\s*(\d+)/.exec(text('[data-dtab="worklist"]')) || [])[1]);
    out(!!pos && Number(pos[2]) === tab && pos[4] === "1", `the position counts what is open now, as the tab does: ${text(".p2f-qcount")} / tab ${tab}`);
  }
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

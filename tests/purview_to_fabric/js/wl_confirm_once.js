// Focus mode counts open decisions, records each Confirm once, and combines
// successive confirmations into one toast whose Undo targets the latest answer.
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
    const before = (/Decision (\d+) of (\d+)/.exec(text(".pv2fab-qcount")) || []).slice(1).map(Number);
    out(before[0] >= 1 && before[1] >= 1, "focus mode counts the open decisions: " + text(".pv2fab-qcount"));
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
    const pos = /Decision (\d+) of (\d+)( · (\d+) answered)?/.exec(text(".pv2fab-qcount"));
    const tab = Number((/Open decisions\s*(\d+)/.exec(text('[data-dtab="worklist"]')) || [])[1]);
    out(!!pos && Number(pos[2]) === tab && pos[4] === "1", `the position counts what is open now, as the tab does: ${text(".pv2fab-qcount")} / tab ${tab}`);
    const toast = toasts[0];
    out(!!toast && toast.textContent.includes("Applied to 1 change · Undo"), "one change uses the singular");
    for (const question of [/Who should certify/, /Use the existing Fabric domain/]) {
      const row = $$("[data-wl-pick]").find((b) => question.test(b.textContent));
      out(!!row, `another group decision: ${question}`);
      if (!row) break;
      await click(row);
      if (!$("[data-q-confirm][data-wl-apply]:enabled") && $("[data-q-opt]")) await click($("[data-q-opt]"));
      const next = $("[data-q-confirm][data-wl-apply]:enabled");
      out(!!next, "another answer can be confirmed");
      if (!next) break;
      await click(next);
    }
    const combined = $$(".ui-toast").filter((x) => /Applied to/.test(x.textContent));
    out(combined.length === 1 && combined[0] === toast && toast.textContent.includes("Applied to 3 changes · Undo"), "three changes update the original toast");
    const answers = t.sent.filter((m) => m.action === "bulk" && m.op === "set");
    if (combined.length) await click(combined[0].querySelector(".ui-toast-undo"));
    const undos = t.sent.filter((m) => m.action === "bulk" && m.op === "unset");
    out(answers.length === 3 && undos.length === 1 && undos[0].selection.undo_key === answers[2].undo_key, "Undo sends only the latest answer's undo key");
  }
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

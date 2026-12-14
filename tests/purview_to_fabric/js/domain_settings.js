// Domain settings (FR-88): administrators are recommended from Purview owners and
// granted only when the person applies that exact recommendation.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="questions"]'));
  const pick = [...doc.querySelectorAll("[data-wl-pick]")].find((b) => /Who should administer/.test(b.textContent));
  out(!!pick, "the rail lists the Sales administrators decision");
  await click(pick);
  const card = text('[data-testid="wl-card"]');
  out(/Purview domain owners/.test(card) && /Fabric domain administrators/.test(card), "the card maps owners to domain administrators");
  out(/Ana Ruiz/.test(card) && /only after you approve/.test(card), "it names who and that nothing is granted yet");
  out(/gov-sales-admins/.test(card), "it says a gov-sales-admins group is preferred");
  const apply = $("[data-wl-apply][data-rec]");
  out(!!apply, "the recommendation can be applied in one click");
  await click(apply);
  const sent = t.sent.filter((m) => m.action === "bulk").pop() || {};
  out(sent.aspect === "grant" && sent.value === "grant:oid-ana", "applying records exactly those principals: " + JSON.stringify([sent.aspect, sent.value]));
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

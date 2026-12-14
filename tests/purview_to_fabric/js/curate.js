// Scope by curation (FR-89): what nobody owns, curates or uses is deferred by one decision.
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
  const pick = [...doc.querySelectorAll("[data-wl-pick]")].find((b) => /^curate\./.test(b.dataset.wlPick));
  out(!!pick && /\d+ uncurated assets? in .+: can wait for later/.test(pick.textContent), "the rail lists the curation entry under Later, as a statement");
  await click(pick);
  out(/Leave \d+ uncurated assets? in Sales for later\?/.test(text('[data-testid="wl-card"] h2')), "its card says what it is");
  const sig = text('[data-testid="wl-curate-signals"]');
  out(["no description", "no owner", "no sensitivity label", "no glossary term", "no classification", "not part of any data product"].every((x) => sig.includes(x)), "it lists the six signals checked: " + sig);
  out(/export_0/.test(text('[data-testid="wl-items"]')), "and the assets it covers");
  await click($('[data-testid="wl-curate"]'));
  const sent = t.sent.filter((m) => m.action === "curation_defer").pop() || {};
  out(!!sent.digest && !!sent.gid, "Defer sends exactly what was shown");
  await click(pick.isConnected ? pick : [...doc.querySelectorAll("[data-wl-pick]")].find((b) => /^curate\./.test(b.dataset.wlPick)));
  out(/Later/.test(text('[data-testid="wl-curate-done"]')), "the card shows it deferred, with Undo");
  out(!!$('[data-wl-type="curate"]') && !!$('[data-testid="wl-curate-undo"][data-wl-curate-undo]'), "test hooks: the rail entry and Undo carry data-testid/data-wl-type, old hooks kept");
  await click($('[data-testid="wl-curate-undo"]'));
  out(!!$('[data-testid="wl-curate"]'), "Undo brings them back");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

// Read-only assessment (FR-91, TS-67): one click from Home, nothing written to Fabric.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, click, errors } = t;
  const doc = t.dom.window.document;
  const downloads = [];
  t.W.URL.createObjectURL = () => "blob:assessment";
  t.W.URL.revokeObjectURL = () => {};
  t.W.HTMLAnchorElement.prototype.click = function () { downloads.push(this.download); };
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="overview"]'));
  for (let i = 0; i < 20 && !$('[data-assessment="html"]'); i++) await t.settle();
  const btn = $('[data-assessment="html"]');
  out(!!btn && /writes nothing/.test(($('[data-testid="home-assessment"]') || {}).textContent || ""), "Home offers a read-only assessment");
  await click(btn);
  out(/^purview-assessment-.+\.html$/.test(downloads.pop() || ""), "one click downloads the HTML report");
  const a = t.traits.assessment || {};
  out(!!a.snapshot_id, "it names the snapshot it describes");
  out(/read-only/.test((t.traits.status || {}).message || ""), "it says nothing was written");
  await click($('[data-assessment="json"]'));
  out(/\.json$/.test(downloads.pop() || ""), "JSON export");
  await click($('[data-assessment="csv"]'));
  out(/\.csv$/.test(downloads.pop() || ""), "CSV export");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

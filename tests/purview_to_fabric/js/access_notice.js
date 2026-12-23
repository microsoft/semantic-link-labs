// Scopes denied by the identity's permissions are a limit, not a failure: Explore shows an
// amber "incomplete" notice with the role hint, and the denied rows stay listed.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="discover"]'));
  const box = $('[data-testid="visibility-banner"]');
  out(!!box && box.dataset.severity === "access", "the visibility notice is an access limit");
  out(!!box && !!box.querySelector(".slls-pv2fab-banner.warn") && !box.querySelector(".slls-pv2fab-banner.error"), "shown amber, not red");
  out(!!box && /Read everything this identity can access/.test(box.textContent) && /incomplete/.test(box.textContent), "it says what was read and that visibility is incomplete: " + (box ? box.textContent.trim().slice(0, 120) : ""));
  out(!!$('[data-testid="scopes-access-hint"]') && /Global Catalog Readers/.test($('[data-testid="scopes-access-hint"]').textContent), "the scopes table hints at the role that grants access");
  const denied = $$("table tr").filter((r) => /denied/.test(r.textContent));
  const named = ["glossary terms", "critical data elements", "data products", "data assets", "objectives"];
  out(named.every((n) => denied.some((r) => r.textContent.includes(n))), `the denied scopes stay listed (${denied.length} rows)`);
  out(!$$(".slls-pv2fab-banner.error").length, "nothing on the page is red");
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

// Connect in a fresh notebook: choosing an existing workspace and lakehouse in the
// searchable pickers sends their IDs to Python, never the picker's {value, label} option.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, key, errors, sent } = t;
  const doc = t.dom.window.document;
  t.W.HTMLElement.prototype.scrollIntoView = function () {};
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  const picker = (mount) => $(`${mount} .slls-ss-btn`);
  const optionsOf = (mount) => $$(`${mount} .slls-ss-opt`);
  const last = (action) => [...sent].reverse().find((a) => a.action === action);

  // The workspace by keyboard: open, search, Enter.
  await key(picker("[data-ws]"), "ArrowDown");
  const search = $("[data-ws] .slls-ss-search");
  search.value = "Finance";
  search.dispatchEvent(new t.W.Event("input", { bubbles: true }));
  await key(search, "Enter");
  const load = last("load_lakehouses");
  out(!!load && typeof load.workspace_id === "string" && /^[0-9a-f-]{36}$/.test(load.workspace_id), "choosing a workspace asks Python for its lakehouses by ID: " + JSON.stringify(load && load.workspace_id));
  out(/Finance Reporting/.test(picker("[data-ws]").textContent), "the workspace picker shows the chosen workspace");

  // The existing lakehouse by mouse.
  await click(picker("[data-lh]"));
  const existing = optionsOf("[data-lh]").find((o) => o.textContent === "lh_finance_reporting");
  out(!!existing, "the existing lakehouse is listed");
  await click(existing);
  out(/lh_finance_reporting/.test(picker("[data-lh]").textContent), "the lakehouse picker keeps the chosen lakehouse instead of resetting");

  const connectBox = $("[data-connect-box]");
  let reviewClosedOnConnect = false;
  const review = new t.W.MutationObserver(() => {
    if (t.traits.connection?.migration_id && !connectBox.open) reviewClosedOnConnect = true;
  });
  review.observe(connectBox, { attributes: true, attributeFilter: ["open"] });
  await click($("[data-connect]"));
  review.disconnect();
  const form = (last("connect") || {}).form || {};
  out(typeof form.workspace_id === "string" && form.workspace_id === load.workspace_id, "Connect sends the workspace ID string");
  out(typeof form.lakehouse_id === "string" && /^[0-9a-f-]{36}$/.test(form.lakehouse_id) && form.lakehouse_name === "lh_finance_reporting", "Connect sends the lakehouse ID string and its name: " + JSON.stringify([form.lakehouse_id, form.lakehouse_name]));
  const received = t.traits.form || {};
  out(received.lakehouse_id === form.lakehouse_id && typeof received.lakehouse_id === "string", "Python received the lakehouse ID string");
  out(!/There's no item|\{'value'/.test(JSON.stringify(t.traits.status || {})), "no 'no item' error from an option object: " + JSON.stringify((t.traits.status || {}).message || ""));
  const active = $("[data-pane].active");
  out(!!active && active.dataset.view === "connect" && connectBox.open && !reviewClosedOnConnect && !!$('[data-testid="permission-disclosure"]'), "after Connect the pane shows the connection review without a click");
  if (t.traits.expected_migration_id) {
    out(t.traits.connection.migration_id === t.traits.expected_migration_id && !!t.traits.snapshot.snapshot_id, "a second notebook opens the same migration and its saved inventory");
  }
  const tech = $('[data-testid="connect-tech"]');
  out(!!tech && /Tenant ID/.test(tech.textContent) && /contoso\.com/.test(tech.textContent), "the ID and sign-in domain are available immediately");
  out(!last("load_tenant_name") && !/Name unavailable/.test(tech.textContent), "Connect neither requests a tenant name nor displays a placeholder");
  tech.open = true;
  for (let i = 0; i < 4 && !last("load_tenant_name"); i++) await t.settle();
  await t.settle();
  out(!!last("load_tenant_name") && t.traits.connection.notebook_tenant.name === "Contoso", "opening Technical details loads the name");
  out($('[data-testid="connect-tech"]').open && /Contoso/.test($('[data-testid="connect-tech"]').textContent), "the name appears without collapsing Technical details");

  if (!t.traits.expected_migration_id) {
    // While the first discovery is still running, Plan says so instead of asking for one.
    const press = (n) => { n.dispatchEvent(new t.W.MouseEvent("click", { bubbles: true })); return new Promise((r) => setTimeout(r, 30)); };
    await click($('[data-step="discover"]'));
    await press($("[data-inventory]"));
    await press($('[data-step="plan"]'));
    out(/Discovery is still running/.test(($('[data-testid="plan-discovering"]') || {}).textContent || ""), "Plan says discovery is still running while it runs");
    await t.settle();
    await click($('[data-step="plan"]'));
    out(!$('[data-testid="plan-discovering"]'), "after discovery, Plan no longer says it is running");
  }
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

// Create a Fabric connection in the notebook (FR-82, amended): the form is pre-filled
// from Purview, the secret goes to the notebook only in a one-shot message (never a
// widget trait or an action), the new connection is chosen for the account and listed
// in History with Delete; unsupported sources get the "create it in Fabric" help.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, errors, W } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const settle = async () => { await wait(60); await t.settle(); await wait(30); await t.settle(); };
  const change = async (n, value) => { n.value = value; n.dispatchEvent(new W.Event("change", { bubbles: true })); await settle(); };
  const dlg = () => $('[data-testid="conn-create"]');
  const text = (s) => (($(s) || {}).textContent || "").replace(/\s+/g, " ");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="policy"]'));
  await click($$('[data-testid="policy-adopt"]').find((b) => /Use Microsoft default/.test(b.textContent)));
  await click($('[data-step="plan"]'));
  await click($('[data-wl-pick="conns"]'));
  out(/create one here/.test(text(".pv2fab-qlead")) && !/never creates connections/.test(text(".pv2fab-qlead")), "the connections question offers creating one: " + text(".pv2fab-qlead").slice(0, 120));
  out(!!$('[data-testid="cc-offer"]') && /create it in Fabric/.test(text('[data-testid="cc-offer"]')), "next to the pickers: Create connection, or create it in Fabric and refresh");
  const createRow = $('[data-testid="conns-create"]');
  out(!!createRow, "each account row has Create\u2026");
  await click(createRow);
  await settle();
  out(!!dlg() && dlg().getAttribute("role") === "dialog" && dlg().getAttribute("aria-modal") === "true", "the create form opens as a modal dialog");
  const params = $$("[data-cc-param]").map((x) => x.value);
  out(/^https:\/\/.+\.dfs\.core\.windows\.net$/.test(params[0] || ""), "pre-filled from Purview: " + params.join(", "));
  out(/From Purview/.test(text('[data-testid="conn-create"] .pv2fab-cc-sec h4')), "the source is marked From Purview");
  const creds = $$("[data-cc-cred]").map((b) => b.dataset.ccCred);
  out(creds[0] === "WorkspaceIdentity" && creds[1] === "KeyVault" && creds.includes("ServicePrincipal"), "sign-in methods, safest first: " + creds.join(", "));
  out(/Manage connections \(docs\)/.test(text('[data-testid="cc-help"]')) && !!$('[data-testid="cc-help"] a[href="https://learn.microsoft.com/en-us/fabric/data-factory/data-source-management"]') && !!$('[data-testid="cc-help"] a[href="https://learn.microsoft.com/en-us/power-bi/connect-data/service-gateway-data-sources"]'), "the form links the Fabric docs for anything not supported here");
  // Key Vault: no secret input at all; a reference and a secret name instead.
  await click($('[data-cc-cred="KeyVault"]'));
  out(!$('[data-testid="conn-create"] input[type="password"]') && !!$('[data-testid="cc-kv-secret"]') && !!($('[data-testid="cc-kv-id"]') || $('[data-testid="cc-kv"]')), "Key Vault reference: no secret enters the notebook");
  // Service principal: plain IDs and a masked secret.
  await click($('[data-cc-cred="ServicePrincipal"]'));
  const secretInput = $('[data-testid="conn-create"] input[type="password"]');
  out(!!secretInput && secretInput.getAttribute("autocomplete") === "new-password", "the client secret is a masked input");
  const SECRET = "s3cr3t-Value-" + Date.now();
  $$("[data-cc-field]").forEach((x) => { x.value = x.dataset.ccField === "tenantId" ? "11111111-2222-3333-4444-555555555555" : "66666666-7777-8888-9999-000000000000"; });
  secretInput.value = SECRET;
  const sentBefore = t.sent.length;
  await click($('[data-testid="cc-create"]'));
  await settle();
  const secretMsgs = t.customs.filter((m) => m && m.type === "pv2fab_secret");
  out(secretMsgs.length === 1 && JSON.stringify(secretMsgs[0].values).includes(SECRET), "the secret went in one one-shot message");
  out(!JSON.stringify(t.sent.slice(sentBefore)).includes(SECRET), "no action carries the secret");
  out(!JSON.stringify(t.traits).includes(SECRET), "no widget trait holds the secret");
  out(!JSON.stringify([...doc.querySelectorAll("input")].map((x) => x.value)).includes(SECRET), "the masked input was cleared");
  const created = (t.traits.conn_create || {}).created || {};
  out(!!created.id && !dlg(), "created and the form closed: " + (created.name || JSON.stringify(t.traits.conn_create || {}).slice(0, 160)));
  out(/Fabric tested it/.test((t.traits.status || {}).message || ""), "status: " + ((t.traits.status || {}).message || "").slice(0, 120));
  out(created.chosen >= 1 && (t.traits.connections || [])[0] && t.traits.connections[0].id === created.id, "it is chosen for the account and listed first");
  out([...doc.querySelectorAll(".ui-toast")].some((x) => /Others who run the plan need access/.test(x.textContent)), "the toast says others need access, with Undo");
  // History: the connection and its Delete (undo).
  await click($('[data-step="history"]'));
  await settle();
  out([...doc.querySelectorAll('[data-testid="history-timeline"] b')].some((b) => /Connection created/.test(b.textContent)), "the activity log shows Connection created");
  await click($('[data-hist-tab="applied"]'));
  out($$('[data-testid="history-connection"]').length === 1 && /Service principal/.test(text('[data-testid="history-connection"]')), "History lists the connection you created: " + text('[data-testid="history-connection"]').slice(0, 120));
  out(!JSON.stringify(t.traits.history || {}).includes(SECRET) && !doc.body.innerHTML.includes(SECRET), "History and the page never show the secret");
  // Delete (undo) asks first, then deletes and puts the accounts back to their earlier decision.
  await click($('[data-testid="history-connection-undo"]'));
  out(!!$('[data-testid="history-connection-undo-confirm"]'), "Delete asks for confirmation first");
  await click($('[data-testid="history-connection-undo-confirm"]'));
  await settle();
  out(!!$('[data-testid="history-connection-deleted"]') && /Deleted ADLS contosofin; 2 change/.test((t.traits.status || {}).message || ""), "then deletes it and restores the earlier decisions: " + ((t.traits.status || {}).message || "").slice(0, 120));
  // Unsupported source: the help to create it in Fabric and Refresh connections.
  const btn = doc.createElement("button");
  btn.setAttribute("data-cc-open", ""); btn.dataset.ccSource = "SQL Server"; btn.dataset.ccAccount = "sql01.contoso.local"; btn.textContent = "probe";
  t.el.querySelector(".slls-pv2fab").appendChild(btn);
  await click(btn);
  await settle();
  out(!!$('[data-testid="cc-unsupported"]') && /SQL Server connections can't be created here/.test(text('[data-testid="cc-unsupported"]')), "an unsupported source explains it can't be created here");
  out(/Manage connections and gateways/.test(text('[data-testid="cc-help"]')) && !!$('[data-testid="cc-help"] [data-load-connections]'), "and to create it in Fabric, then Refresh connections");
  await t.key(dlg(), "Escape");
  out(!dlg(), "Esc closes the form");
  btn.remove();
  // Connect page: create a connection without a source chooses the type first.
  await click($('[data-step="connect"]'));
  const fromConnect = $('[data-testid="connect-create-connection"]');
  out(!!fromConnect, "the Connect page offers Create connection");
  if (fromConnect) {
    await click(fromConnect);
    await settle();
    const kind = $('[data-testid="cc-kind"]');
    out(!!kind, "without a source the type is chosen first");
    if (kind) { await change(kind, "adls"); out(!!$('[data-cc-cred="KeyVault"]'), "then the form for that type opens"); }
    await t.key(dlg(), "Escape");
  }
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

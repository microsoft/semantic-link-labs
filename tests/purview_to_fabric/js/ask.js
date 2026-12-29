// Asking someone else (FR-44): Adi asks Ren to review where Sales lands, from the card.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, type, errors } = t;
  const doc = t.dom.window.document;
  const results = [];
  const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
  const text = (s) => (($(s) || {}).textContent || "");
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  await click($('[data-step="plan"]'));
  out(!!$('[data-testid="wl-card"] [data-testid="wl-ask"]'), "every card offers Ask someone…");
  await click($('[data-wl-pick="defer.glossary_terms"]'));
  out(!!$('[data-testid="wl-card"] [data-testid="wl-ask"]'), "a deferral card too");
  await click($('[data-wl-pick][data-i="0"]'));
  out(/Sales/.test(text('[data-testid="wl-card"] h2')), "the Sales card is open");
  await click($('[data-testid="wl-ask"]'));
  const form = () => $('[data-testid="wl-ask-form"]');
  out(!!form(), "Ask someone opens a small form");
  const who = () => form().querySelector('[data-ask-field="person"]');
  out(who().getAttribute("role") === "combobox" && !form().querySelector("datalist"), "the person field is a type-ahead combobox, not a datalist");
  await type(who(), "Ren");
  const opts = () => [...form().querySelectorAll('[role="listbox"] [role="option"]')];
  out(who().getAttribute("aria-expanded") === "true" && opts().length >= 1 && opts().every((o) => /ren/i.test(o.textContent)), "typing Ren filters the people: " + opts().map((o) => o.textContent.trim()).join(" | "));
  out(/Ren/.test((opts()[0].querySelector("b") || {}).textContent || "") && /ren@contoso\.com/.test(opts()[0].textContent), "each suggestion shows the name, with the email as secondary text");
  out(who().getAttribute("aria-activedescendant") === opts()[0].id, "the first suggestion is active");
  await t.key(who(), "Enter");
  out(/^Ren \u00b7 ren@contoso\.com$/.test(who().value) && who().getAttribute("aria-expanded") === "false", "Enter picks it: " + who().value);
  const picked = who().value;
  await type(form().querySelector('[data-ask-field="note"]'), "Please confirm the Sales lakehouse with your team.");
  await click(form().querySelector('[data-ask-mode="review"]'));
  out(/Your choice:\s*Sales\s*\u203a\s*lh_sales/.test(text('[data-testid="wl-ask-choice"]')), "Review my choice shows the choice: " + text('[data-testid="wl-ask-choice"]'));
  out(form().querySelector('[data-ask-field="person"]').value === picked, "what was picked survives the redraw");
  const revision = t.traits.plan.revision;
  await click(form().querySelector("[data-ask-send]"));
  const sent = t.sent.filter((m) => m.action === "ask").pop() || {};
  out(sent.mode === "review" && sent.value && sent.value.kind === "dest" && sent.note.startsWith("Please confirm"), "it sends the person, the note and the choice");
  out(!form(), "the form closes");
  const band = $('[data-testid="wl-waiting"]');
  out(!!band && /Waiting on Ren/.test(band.textContent) && /just now|min ago/.test(band.textContent), "the card says who it waits on: " + (band ? band.textContent.trim().slice(0, 80) : ""));
  out(/Please confirm the Sales lakehouse/.test(band ? band.textContent : ""), "with the note");
  out(!!$('[data-wl-pick][aria-current="true"] [data-testid="wl-waiting-chip"]'), "the rail row shows Ren's initials");
  out(t.traits.plan.revision === revision + 1, "the assignment is recorded as one plan revision");
  // Decided work: the deferral, once done, can still be reviewed (no "Decide it").
  await click($('[data-wl-pick="defer.glossary_terms"]'));
  await click($("[data-wl-defer]"));
  await click($('[data-wl-pick="defer.glossary_terms"]'));
  await click($('[data-testid="wl-card"] [data-testid="wl-ask"]'));
  out(!!form() && !form().querySelector('[data-ask-mode="decide"]') && /Already decided/.test(form().textContent), "a decided card offers Ask for review only");
  await click(form().querySelector("[data-ask-cancel]"));
  // A destination already chosen, from Plan > Destinations.
  await click($('[data-step="plan"]'));
  await click($('[data-dtab="all"]'));
  await click($('[data-x-lens="destination"]'));
  await click($("[data-x-where]"));
  if (!$('[data-testid="dest-ask"]') && $("[data-dest-use]")) await click($("[data-dest-use]"));
  const destAsk = $('[data-testid="dest-ask"]');
  out(!!destAsk, "Where it goes offers Ask… on a chosen destination");
  if (destAsk) {
    await click(destAsk);
    out(!!$('[data-ask-scrim] [data-testid="wl-ask-form"]') && /Decided:/.test(text('[data-testid="wl-ask-choice"]')), "it opens the same form, to review");
    await click($("[data-ask-cancel]"));
  }
  console.log(errors.length ? "ERRORS:\n" + errors.join("\n") : "no errors");
  t.close(); process.exit(results.every(Boolean) && !errors.length ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

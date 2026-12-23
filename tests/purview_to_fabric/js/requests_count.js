// Live round 2: Ren's rail said "2 waiting for you" while Requests said "Nothing is
// waiting for you": the hand off (stored by a picked label) never matched him, and
// the rail also counted things Requests does not list.
const live = require("./live.js");
const results = [];
const out = (ok, what) => { results.push(ok); console.log((ok ? "OK   " : "BUG  ") + what); };
const railCount = ($) => {
  const pill = $('[data-step="requests"] .pv2fab-step-n');
  return pill ? Number(pill.textContent.replace(/[^\d]/g, "")) : 0;
};

(async () => {
  const t = await live();
  const { $, click, errors, settle } = t;
  const doc = t.dom.window.document;
  t.W.HTMLElement.prototype.scrollIntoView = () => {};
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  try {
    // Opened for the hand off: Your requests lists it, and the rail counts it.
    await click($('[data-step="requests"]'));
    await settle();
    const yours = doc.body;
    out(!!yours && /handed you \d+ changes? to run/.test(yours.textContent), "Your requests lists the hand off");
    out(railCount($) === 1, `run view: rail says ${railCount($)} request(s) for you`);

    // The full tool: the rail's "waiting for you" is what Asked of you lists.
    await click($('[data-run-full]'));
    await settle();
    if ($('[data-run-full-yes]')) { await click($('[data-run-full-yes]')); await settle(); }
    await click($('[data-step="requests"]'));
    await settle();
    const text = doc.body.textContent;
    const title = [...doc.querySelectorAll("[data-testid=requests] *")].filter((e) => /^Asked of you/.test(e.textContent.trim()) && e.children.length === 0)[0];
    const header = title && title.textContent.match(/Asked of you \u00b7 (\d+)/);
    const listedN = header ? Number(header[1]) : 0;
    out(railCount($) > 0 && railCount($) === listedN, `full tool: rail says ${railCount($)} waiting; Asked of you lists ${listedN}`);
    out(/operations in Sales/.test(text), "Asked of you lists the hand off");
    out(/\d+ review requests? from agents/.test(text), "Asked of you lists the review request");
    out(!errors.length, `no errors ${errors.join(" | ")}`);
  } finally {
    t.close();
  }
  process.exit(results.every(Boolean) ? 0 : 1);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

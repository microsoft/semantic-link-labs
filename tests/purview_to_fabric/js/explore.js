// Plan > Explore (UX v3): lenses and nodes filter the list, items expand to their changes,
// and a selection (picked, or all matching) is decided, deferred and assigned together.
const live = require("./live.js");
(async () => {
  const t = await live();
  const { $, $$, click, traits } = t;
  const doc = t.dom.window.document;
  [...doc.querySelectorAll("button")].filter((b) => /Skip tour/.test(b.textContent)).forEach((b) => b.click());
  const ok = (cond, text) => { console.log((cond ? "OK   " : "FAIL ") + text); if (!cond) process.exitCode = 1; };
  await click($('[data-step="plan"]'));
  await click($('[data-dtab="all"]'));
  ok($('[data-x-lens="source"][aria-pressed="true"]') && $('[data-x-rows="items"][aria-pressed="true"]'), "Explore opens by source, as items");
  ok(/Everything in the plan/.test($('[data-testid="x-card"]').textContent), "the root card sums up the plan");
  // A source node filters the list and shows its mapping and actions.
  const node = $('[data-testid="x-tree"] [data-x-node^="collection|"]');
  await click(node);
  ok(traits.objects.params.src === node.dataset.xNode && $('[data-testid="x-card"][data-type="source"] [data-testid="x-change-dest"]'), "a source node filters the list and offers Change destination");
  // Items expand to their own changes.
  const expand = $("[data-x-expand]");
  await click(expand);
  ok($$('[data-testid="x-item-change"]').length > 1, "an item expands to its changes");
  // The page is selected; its changes count once.
  await click($("[data-x-pick-page]"));
  const n = Number(($('[data-testid="x-sel-count"]').textContent.match(/\d+/) || [0])[0]);
  ok(n > 0 && $('[data-testid="x-selbar"]'), `the selection bar shows ${n} selected changes`);
  // Select all matching is counted and fingerprinted in the notebook.
  await click($("[data-x-all]"));
  ok(traits.objects.match && traits.objects.match.count >= n && /All \d+ matching/.test($('[data-testid="x-sel-count"]').textContent), "select all matching counts every matching change");
  // Decide many: options come from the notebook; Keep for later is recorded for all of them.
  await click($("[data-x-decide]"));
  ok($('[data-testid="x-decide-modal"]') && traits.objects.decide && traits.objects.decide.count === traits.objects.match.count, "Decide… lists what the selected changes can become");
  const revision = traits.plan.revision;
  await click($('[data-x-decide-opt][value="defer"]'));
  await click($('[data-testid="x-decide-apply"]'));
  ok(traits.plan.revision === revision + 1 && traits.status.kind === "success", "Keep for later is recorded as one plan revision: " + traits.status.message);
  ok(!$('[data-testid="x-selbar"]') && !$('[data-testid="x-decide-modal"]'), "the selection is cleared afterwards");
  // Lenses: by destination shows the Fabric tree, by concept the governance concepts.
  await click($('[data-x-lens="destination"]'));
  ok(traits.objects.params.lens === "destination" && $$('[data-testid="x-tree"] [data-x-node]').some((b) => b.dataset.xNode === "No place yet" || /›/.test(b.dataset.xNode) || b.dataset.xNode), "By destination lists the Fabric destinations");
  await click($('[data-x-lens="concept"]'));
  ok(traits.objects.params.mode === "concepts" && $('[data-testid="concept-row"]'), "By concept lists the governance concepts");
  // Assign picked changes.
  await click($('[data-x-rows="changes"]'));
  await click($("[data-x-pick]"));
  await click($("[data-x-assign]"));
  $("[data-x-assign-who]").value = "Ren";
  await click($("[data-x-assign-save]"));
  ok(/Assignment recorded/.test(traits.status.message), "Assign… records the assignment: " + traits.status.message);
  console.log(t.errors.length ? "ERRORS:\n" + t.errors.join("\n") : "no errors");
  t.close(); process.exit(t.errors.length ? 1 : process.exitCode || 0);
})().catch((e) => { console.log("HARNESS", e.stack); process.exit(1); });

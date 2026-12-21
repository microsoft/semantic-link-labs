const icons = __ICONS__;

function render({ model, el }) {
    const initial = model.get("initial");
    const root = document.createElement("div");
    root.className = "slls-load";
    el.appendChild(root);
    const $ = selector => root.querySelector(selector);
    const field = key => $(`[name="${key}"]`);
    const button = key => $(`[data-btn="${key}"]`);
    const number = (name, label, value, min = 0, title = "") =>
        `<label${title ? ` title="${title}"` : ""}>${label}<input type="number" name="${name}" value="${value}" min="${min}" step="1" required></label>`;
    const pathHint = "Enter a Resources filename, /lakehouse/default/Files/ path or abfss:// URL.";
    root.innerHTML = `__HEADER__
        <div class="lt-notice" role="alert" hidden></div>
        <section class="lt-monitor" hidden>
            <button class="lt-btn lt-back" data-btn="edit" title="Return to the test setup to change it or run it again" hidden>${icons.arrow_left}Back to setup</button>
            <div class="lt-row">
                <span class="lt-status-head"><strong class="lt-phase" role="status"></strong><span class="lt-run-name"></span></span>
                <span class="lt-time"></span>
                <button class="lt-btn lt-stop" data-btn="stop">${icons.stop}Stop test</button>
            </div>
            <progress max="100" value="0" aria-label="Test progress"></progress>
            <div class="lt-metrics"></div>
            <div class="lt-trends"></div>
            <div class="lt-info"></div>
            <div class="lt-run-probe"></div>
            <div class="lt-results"></div>
        </section>
        <form>
            <fieldset>
                <section class="lt-card lt-picker" hidden>
                    <div class="lt-row">
                        <div>
                            <strong>${icons.semantic_model}Connect to a semantic model</strong>
                            <p>Select the workspace and semantic model to load test.</p>
                        </div>
                        <button type="button" class="sl-reload-btn" title="Reload workspaces and semantic models"
                            aria-label="Reload workspaces and semantic models" data-btn="reload">${icons.refresh}</button>
                    </div>
                    <div class="lt-target">
                        <div class="lt-field" data-picker="workspace"><span class="lt-label">${icons.workspace}Workspace</span></div>
                        <div class="lt-field" data-picker="dataset"><span class="lt-label">${icons.semantic_model}Semantic model</span></div>
                    </div>
                    <div class="lt-picker-actions">
                        <button class="lt-btn" data-btn="cancel_pick">Cancel</button>
                        <button class="lt-btn lt-primary" data-btn="pick">Select</button>
                    </div>
                </section>
                <div class="lt-columns">
                    <div class="lt-card">
                        <div class="lt-row"><strong>${icons.code}Workload</strong>
                            <button class="lt-link lt-run-all" data-btn="run_all"></button>
                        </div>
                        <div class="lt-segments" role="group" aria-label="Query source">
                            <button data-mode="dax" title="Type or paste DAX queries. Run each one to check it before the test.">Write DAX</button>
                            <button data-mode="monitoring" title="Pick from the DAX queries workspace monitoring recorded for this model, such as its slowest recent queries. Workspace monitoring must be enabled on the workspace.">Workspace monitoring</button>
                            <button data-mode="report" title="Capture the DAX queries a report's visuals send: each selected report is opened out of sight and every page is viewed.">Report</button>
                            <button data-mode="upload" title="Upload a Power BI Performance Analyzer export, a JSON array of DAX queries, or a Profiler trace (JSONL) with QueryEnd events.">Upload</button>
                            <button data-mode="file" title="Read the queries from a JSON or JSONL file in notebook Resources, the default lakehouse (/lakehouse/default/Files/) or an abfss:// path.">File path</button>
                            <button data-mode="auto" title="Use the only JSON or JSONL file in notebook Resources, excluding the users file.">Auto-detect</button>
                        </div>
                        <div data-source="dax">
                            <div class="lt-queries"></div>
                            <button class="lt-link" data-btn="add">${icons.plus}Add query</button>
                        </div>
                        <div data-source="monitoring" hidden>
                            <div class="lt-wm"></div>
                            <p>Each virtual user runs the selected queries in order, slowest first.</p>
                        </div>
                        <div data-source="report" hidden>
                            <div class="lt-rc"></div>
                            <p>Each virtual user runs the selected queries in the order the reports sent them, like viewing their pages.</p>
                        </div>
                        <div data-source="upload" hidden>
                            <label class="lt-drop">${icons.upload}Choose a JSON or JSONL file
                                <input type="file" accept=".json,.jsonl" name="upload">
                                <span class="lt-file"></span>
                            </label>
                            <p>Use a Power BI Performance Analyzer export, a JSON array of queries, or a Profiler trace with QueryEnd events.</p>
                        </div>
                        <div data-source="file" hidden>
                            <label>Query file<input name="queries_file" placeholder="PerformanceAnalyzer.json"></label>
                            <p>${pathHint}</p>
                        </div>
                        <p data-source="auto" hidden>Use the only JSON or JSONL file in notebook Resources, excluding the selected users file. Preview to verify the match.</p>
                        <div class="lt-run-results" role="status" hidden></div>
                    </div>
                    <div class="lt-card lt-profile">
                        <div class="lt-row"><strong>${icons.sliders}Load profile</strong>
                            <select name="preset" aria-label="Load preset" title="Standard: 25 users for 60 seconds, ramping up over 15 seconds. Quick check: 1 user for 10 seconds, to confirm the workload runs. Changing a setting switches to Custom.">
                                <option value="default">Standard</option><option value="smoke">Quick check</option>
                                <option value="custom">Custom</option>
                            </select>
                        </div>
                        <div class="lt-grid">
                            ${number("concurrent_users", "Virtual users", 25, 1, "How many simulated report users run the queries at the same time. Each user repeats the full list of queries until the test ends.")}
                            ${number("duration_seconds", "Duration (s)", 60, 1, "How long the test runs, in seconds, including the ramp-up. Queries already running finish before it stops.")}
                            ${number("user_ramp_time_sec", "Ramp-up (s)", 15, 0, "Seconds over which the virtual users start, evenly spaced. 0 starts every user at once. It can't be longer than the duration.")}
                            ${number("pause_between_iterations_ms", "Pause per pass (ms)", 10000, 0, "How long each user waits after running the full list of queries before starting it again, like a user reading a report page. 0 repeats the list back to back.")}
                        </div>
                        <div class="lt-ramp" role="img"><div></div></div>
                        <div class="lt-caption"></div>
                        <details>
                            <summary>Advanced settings</summary>
                            <div class="lt-grid">
                                ${number("concurrent_queries_per_user", "Parallel queries/user", 1, 1, "Connections each user runs queries on at the same time. 1 runs the queries one after another; up to 6 simulates a report page loading several visuals at once.")}
                                ${number("pause_between_queries_ms", "Pause per query (ms)", 0, 0, "How long a connection waits after a successful query before running the next one.")}
                                <label title="Primary runs the queries on the model's read-write replica. Read-only sends them to the read-only replicas, when query scale-out is enabled for the model.">Replica<select name="replica"><option value="">Primary</option><option value="readonly">Read-only</option></select></label>
                                <label title="Continue records failed queries and keeps going. Abort test stops the whole test at the first failed query.">On query error<select name="policy"><option value="continue">Continue</option><option value="abort">Abort test</option></select></label>
                            </div>
                            <label class="lt-toggle" title="Trace the model over XMLA during the test to chart the engine's CPU use and capacity throttling. Needs permission to trace the model.">
                                <span>Capture XMLA trace for CPU and throttling</span>
                                <input type="checkbox" role="switch" class="slls-switch" name="tracing" checked></label>
                            <label class="lt-toggle" title="Run each query without reading its result rows. Reduces the notebook's own work under heavy load, but row counts aren't recorded.">
                                <span>Skip result parsing</span>
                                <input type="checkbox" role="switch" class="slls-switch" name="skip_results"></label>
                            <p>Each user repeats the full list. Set parallel queries to 1 for serial execution, or up to 6 to simulate a report page.</p>
                        </details>
                    </div>
                </div>
                <details class="lt-card">
                    <summary>${icons.users}Identities &amp; row-level security<span class="lt-identity"></span></summary>
                    <div class="lt-row">
                        <label>Run as<select name="identity">
                            <option value="current">Notebook user</option><option value="inline">Specific identities</option><option value="file">Users file</option>
                        </select></label>
                        <span class="lt-probe-one">${number("user_number", "Identity to check (1-based)", 1, 1)}</span>
                        <button class="lt-btn" data-btn="probe">${icons.shield_check}Check identity</button>
                    </div>
                    <div class="lt-inline" hidden>
                        <div class="lt-ids-head" aria-hidden="true"><span>Effective user name</span><span>Custom data</span><span>Roles</span><span></span></div>
                        <div class="lt-ids"></div>
                        <div class="lt-row">
                            <button class="lt-link" data-btn="add_identity">${icons.plus}Add identity</button>
                            <span class="lt-id-actions">
                                <button class="lt-link" data-btn="import_users" title="Fill the list from a users JSON file">${icons.upload}Import users file</button>
                                <button class="lt-link" data-btn="save_users" title="Download these identities as a users JSON file">${icons.download}Save as users file</button>
                            </span>
                        </div>
                        <input type="file" name="user_upload" accept=".json" hidden>
                        <p class="lt-roles-note" hidden></p>
                        <p>Leave a field blank to not set it. Virtual users take the identities in order, repeating the list as needed.</p>
                    </div>
                    <div class="lt-users-file" hidden>
                        <div class="lt-file-row">
                            <label>Users file<input name="users_file" placeholder="users.json"></label>
                            <button class="lt-btn" data-btn="upload_users">${icons.upload}Upload file</button>
                            <input type="file" name="users_upload" accept=".json" hidden>
                        </div>
                        <div class="lt-users-chosen" hidden>
                            <span class="lt-chip">${icons.file}<span></span>
                                <button class="lt-link" data-btn="clear_users" title="Remove the uploaded file" aria-label="Remove the uploaded users file">✕</button></span>
                        </div>
                        <p>${pathHint} Or upload a JSON array of user principal names, or of objects with effectiveUserName, customData and roles.</p>
                    </div>
                    <p>Check the effective identity and roles with a single query. An administrator may bypass RLS.</p>
                    <div class="lt-probe"></div>
                </details>
                <details class="lt-card">
                    <summary>${icons.database}Results &amp; logs<span class="lt-storage"></span></summary>
                    <div class="lt-dest-pick">
                        <label class="lt-toggle">
                            <span><b>Save run history to a lakehouse</b>
                                <small>Writes the LoadTests, LoadTestRuns, Queries, QueryVisuals, QueryExecutions and TraceEvents Delta tables. Query text and user information may be included.</small></span>
                            <input type="checkbox" role="switch" class="slls-switch" name="save">
                        </label>
                        <div class="lt-lake" hidden>
                            <div class="lt-field" data-picker="destination"><span class="lt-label">${icons.workspace}Workspace</span></div>
                            <div class="lt-field" data-picker="lakehouse"><span class="lt-label">${icons.database}Lakehouse</span></div>
                            <div class="lt-field" data-picker="schema" hidden><span class="lt-label">${icons.layers}Schema</span></div>
                            <label class="lt-schema-name" hidden>New schema name<input name="schema_name" placeholder="loadtests" maxlength="128"></label>
                        </div>
                        <p class="lt-lake-note" hidden></p>
                    </div>
                    <div class="lt-grid">
                        <label>Log folder (optional)<input name="log_folder" placeholder="Driver temporary storage"></label>
                        <label>Execution CSV (optional)<input name="log_file" placeholder="Automatic filename"></label>
                    </div>
                    <p>Use a local folder for live output, or abfss:// to copy logs and traces after the test. When run history is saved to a lakehouse, copies default to its Files/run-logs folder.</p>
                </details>
                <div class="lt-footer">
                    <label>Test name<input name="name" value="Baseline" required></label>
                    <button class="lt-btn" data-btn="save" title="Includes DAX and any inline user identities">${icons.download}Save setup</button>
                    <button class="lt-btn" data-btn="open">${icons.upload}Open setup</button>
                    <input type="file" name="config" accept=".json" hidden>
                    <button class="lt-btn lt-primary" data-btn="start">${icons.play}Start test</button>
                </div>
                <p class="lt-summary"></p>
            </fieldset>
        </form>
        <div class="lt-busy" role="status"></div>
        <div class="lt-overlay" hidden>
            <div class="lt-dialog" role="dialog" aria-modal="true" aria-label="Add queries to the DAX editor">
                <strong class="lt-dialog-title"></strong>
                <p class="lt-dialog-text"></p>
                <div class="lt-dialog-actions">
                    <button class="lt-btn" data-btn="place_cancel">Cancel</button>
                    <button class="lt-btn" data-btn="place_replace" title="Remove the queries in the DAX editor and use only the selected ones">Replace</button>
                    <button class="lt-btn lt-primary" data-btn="place_append" title="Keep the queries in the DAX editor and add the selected ones after them">Append</button>
                </div>
            </div>
        </div>
        __CREDIT__`;
    root.querySelectorAll("button").forEach(b => b.type = "button");
    const form = $("form");
    const theme = $("#load-theme"), full = $("#load-full"), change = $("#load-picker");
    for (const control of [theme, full, change]) control.removeAttribute("id");
    function applyTheme() {
        const dark = model.get("dark_mode");
        root.classList.toggle("dark", dark);
        theme.innerHTML = dark ? icons.sun : icons.moon;
        theme.title = `Switch to ${dark ? "light" : "dark"} mode`;
        theme.setAttribute("aria-label", theme.title);
    }
    theme.onclick = () => {
        model.set("dark_mode", !model.get("dark_mode"));
        model.save_changes();
    };
    model.on("change:dark_mode", applyTheme);
    applyTheme();
    sllsSetupFullscreen(root, full, "load-fullscreen", icons.fullscreen, icons.fullscreen_exit);
    // "About this tool", just left of the full-screen button.
    const about = document.createElement("button");
    about.type = "button";
    about.className = "sl-theme-btn";
    about.innerHTML = icons.info;
    about.title = "About the DAX Load Test";
    full.before(about);
    sllsSetupInfoDialog(root, about, {
        title: "DAX Load Test", icon: icons.activity,
        intro: "Simulate many report users querying a semantic model at the same time, to see how the model and its capacity "
            + "hold up under load. Runs in the notebook with nothing else to install; the load engine is based on FabricDaxLoadTest.",
        features: [
            { icon: icons.code, title: "Write or import queries",
                text: "Write DAX with syntax coloring and DAX Formatter, or import a Performance Analyzer export, a JSON list of queries or a Profiler trace." },
            { icon: icons.activity, title: "Workspace monitoring",
                text: "Pick from the model's slowest recent queries recorded by workspace monitoring, with their run counts and failures." },
            { icon: icons.camera, title: "Report capture",
                text: "Capture the DAX queries a report's visuals send by viewing every page of the selected reports out of sight." },
            { icon: icons.play, title: "Run queries first",
                text: "Run one query or all of them once to check they succeed and see row counts and durations, and cancel at any time." },
            { icon: icons.sliders, title: "Realistic load",
                text: "Set virtual users, ramp-up, pauses, parallel queries per user, the read-only replica and what happens when a query fails." },
            { icon: icons.shield_check, title: "Identities and row-level security",
                text: "Run as the notebook user or as effective identities with roles and custom data, and check which user and roles each identity runs with." },
            { icon: icons.cpu, title: "Live metrics and engine trace",
                text: "Watch queries per second, latency percentiles and driver CPU as the test runs, and chart engine CPU and capacity throttling." },
            { icon: icons.history, title: "Results and history",
                text: "Download logs and summaries, save run history to lakehouse Delta tables, reopen earlier runs and save setups to run again." },
        ],
    });

    let source = "dax", upload = {}, pending = false, timer, restore = null, stopping = false;
    // Queries run once outside a load test: the latest run's status, polled while active.
    // `ranQueries` holds the DAX each editor ran, so edited queries drop their stale status.
    // `cancelling_` holds query keys (or "*") whose cancel was requested.
    let queryRun = null, previousRun = null, queryTimer, ranQueries = new Map();
    // A run started from one query window is stopped there, not from Run all.
    let runSingle = false;
    const cancelling_ = new Set();
    const RUN_ALL_TITLE = "Run each query in the workload once, one at a time, as the first identity, "
        + "to check that it succeeds and see its row count and duration";
    const QUERY_STATUS = {
        starting: "Starting…", queued: "Queued", running: "Running…", cancelling: "Cancelling…",
        succeeded: "Succeeded", failed: "Failed", cancelled: "Cancelled",
    };
    // Captured queries for the chosen model, collected on request.
    function pickMessage() {
        return source === "monitoring" ? "Select at least one query from workspace monitoring."
            : "Capture queries from a report and select at least one.";
    }
    const editAction = {
        label: "Edit in DAX editor", icon: icons.code,
        title: "Copy the selected queries into the DAX editor to change them. "
            + "If it already has queries, choose whether to append to them or replace them.",
        onClick: rows => copyToEditor(rows),
    };
    // Copies queries into the DAX editor, asking whether to append to or
    // replace the queries already there.
    async function copyToEditor(rows) {
        const existing = editors().filter(e => e.value.trim()).length;
        const mode = existing ? await askPlacement(rows.length, existing) : "replace";
        if (!mode) return;
        if (mode === "replace") $(".lt-queries").replaceChildren();
        // Appending drops blank editors so no empty query is left in the list.
        else editors().filter(e => !e.value.trim()).forEach(e => e.closest(".lt-query").remove());
        rows.forEach(row => addQuery(row.query));
        source = "dax";
        refresh();
    }
    let placing = null;
    function askPlacement(count, existing) {
        const queries = n => `${n.toLocaleString()} ${n === 1 ? "query" : "queries"}`;
        $(".lt-dialog-title").textContent = "Add the selected queries to the DAX editor";
        $(".lt-dialog-text").textContent = `The DAX editor already has ${queries(existing)}. `
            + `Append the ${queries(count)} selected after them, or replace them?`;
        const overlay = $(".lt-overlay"), dialog = $(".lt-dialog");
        // Open next to the button that asked, so it's in view in a tall widget.
        const anchor = document.activeElement?.closest?.(".slls-load") === root ? document.activeElement : null;
        const top = anchor ? anchor.getBoundingClientRect().top - root.getBoundingClientRect().top : 0;
        dialog.style.marginTop = `${Math.max(24, top - 60)}px`;
        overlay.hidden = false;
        button("place_append").focus();
        return new Promise(resolve => { placing = resolve; });
    }
    function placed(mode) {
        $(".lt-overlay").hidden = true;
        const resolve = placing;
        placing = null;
        resolve?.(mode);
    }
    button("place_append").onclick = () => placed("append");
    button("place_replace").onclick = () => placed("replace");
    button("place_cancel").onclick = () => placed(null);
    $(".lt-overlay").addEventListener("click", e => { if (e.target === e.currentTarget) placed(null); });
    $(".lt-overlay").addEventListener("keydown", e => { if (e.key === "Escape") { e.stopPropagation(); placed(null); } });
    const monitoring = sllsCreateWorkspaceMonitoring({ onLoad: loadMonitoring, actions: [editAction] });
    $(".lt-wm").appendChild(monitoring.el);
    // Finished runs (the kernel's past_runs) open from a menu on the header's history button.
    const runsBtn = $("#load-history");
    runsBtn.removeAttribute("id");
    // Sit beside the model picker button in the title row.
    change.after(runsBtn);
    runsBtn.setAttribute("aria-haspopup", "menu");
    const runsMenu = document.createElement("div");
    runsMenu.className = "lt-runs-menu";
    runsMenu.setAttribute("role", "menu");
    runsMenu.setAttribute("aria-label", "Previous runs");
    runsMenu.hidden = true;
    root.appendChild(runsMenu);
    function usersLabel(count) {
        return `${count} ${count === 1 ? "user" : "users"}`;
    }
    function listRuns() {
        const runs = model.get("past_runs") || [];
        runsBtn.hidden = !runs.length;
        runsBtn.title = `Previous runs (${runs.length}): open the results of a test run earlier in this session`;
        runsBtn.setAttribute("aria-label", `Previous runs (${runs.length})`);
        const head = document.createElement("div");
        head.className = "lt-runs-head";
        head.textContent = "Previous runs";
        runsMenu.replaceChildren(head);
        for (const run of runs) {
            const item = document.createElement("button");
            item.type = "button";
            item.className = "lt-runs-item";
            item.setAttribute("role", "menuitem");
            const top = document.createElement("span"), name = document.createElement("b"), phase = document.createElement("span");
            top.className = "lt-runs-top";
            name.textContent = run.name;
            phase.className = `lt-runs-phase lt-runs-${String(run.phase).toLowerCase()}`;
            phase.textContent = run.phase;
            top.append(name, phase);
            const meta = document.createElement("span");
            meta.className = "lt-runs-meta";
            meta.textContent = `${run.dataset} · ${usersLabel(run.users)} · ${new Date(run.finishedAt).toLocaleString()}`;
            item.append(top, meta);
            item.onclick = () => {
                closeRuns();
                send("run_view", { runId: run.runId });
            };
            runsMenu.appendChild(item);
        }
        if (!runs.length) closeRuns();
    }
    function openRuns() {
        const at = runsBtn.getBoundingClientRect(), origin = root.getBoundingClientRect();
        runsMenu.style.top = `${at.bottom - origin.top + 6}px`;
        runsMenu.style.left = `${Math.max(8, at.left - origin.left)}px`;
        runsMenu.hidden = false;
        runsBtn.setAttribute("aria-expanded", "true");
        runsMenu.querySelector(".lt-runs-item")?.focus();
    }
    function closeRuns() {
        runsMenu.hidden = true;
        runsBtn.setAttribute("aria-expanded", "false");
    }
    runsBtn.onclick = () => (runsMenu.hidden ? openRuns() : closeRuns());
    function closeRunsOutside(e) {
        if (!runsMenu.hidden && !runsMenu.contains(e.target) && !runsBtn.contains(e.target)) closeRuns();
    }
    document.addEventListener("pointerdown", closeRunsOutside);
    runsMenu.addEventListener("keydown", e => {
        if (e.key === "Escape") {
            closeRuns();
            runsBtn.focus();
        }
    });
    model.on("change:past_runs", listRuns);
    listRuns();
    // Report capture: the model whose reports are listed, the running capture's
    // payload and the checkpoint awaiting the kernel.
    let captureDataset = null, capturePayload = null, checkpointWaiter = null, captureError = "";
    const capture = sllsCreateReportCapture({
        actions: [editAction],
        onStart: reports => {
            capturePayload = null;
            captureError = "";
            send("capture_start", { workspace: chosen.workspace, dataset: chosen.dataset, reports });
        },
        onCheckpoint: report => new Promise((resolve, reject) => {
            checkpointWaiter = { resolve, reject };
            send("capture_checkpoint", { nonce: capturePayload.nonce, report_name: report.name });
        }),
        onFinish: ({ error }) => {
            captureError = error;
            send("capture_finish", { dataset: chosen?.dataset });
        },
    });
    $(".lt-rc").appendChild(capture.el);
    function loadReports() {
        if (!chosen || captureDataset === chosen.dataset) return;
        captureDataset = chosen.dataset;
        send("capture_reports", { workspace: chosen.workspace, dataset: chosen.dataset, workspace_name: chosen.workspaceName });
    }
    function receiveCapture(r) {
        if (r.action === "capture_checkpoint") {
            const waiter = checkpointWaiter;
            checkpointWaiter = null;
            return r.error ? waiter?.reject(new Error(r.error)) : waiter?.resolve(r);
        }
        if (r.error) {
            notice(r.action === "capture_reports" ? `Couldn't list the model's reports: ${r.error}` : r.error);
            if (r.action === "capture_reports") {
                captureDataset = null;
                capture.setReports([]);
            } else capture.fail();
            return;
        }
        if (r.action === "capture_reports") {
            if (r.dataset === chosen?.dataset) capture.setReports(r.reports);
        } else if (r.action === "capture_start") {
            capturePayload = r.payload;
            capture.capture(r.payload);
        } else if (r.action === "capture_finish") {
            if (r.dataset === chosen?.dataset) capture.setResult(r.rows);
            else capture.fail();
            if (captureError) notice(`Report capture ended early: ${captureError}`);
        }
    }
    function loadMonitoring(params = monitoring.params()) {
        if (!chosen) {
            picking(true);
            return notice("Select a workspace and semantic model.");
        }
        if (pending) return;
        monitoring.setLoading(true);
        send("monitoring", { workspace: chosen.workspace, dataset: chosen.dataset, dataset_name: chosen.datasetName, ...params });
    }
    let usersUpload = {}, modelRoles = { dataset: null, roles: null, error: "" };
    const options = items => items.map(({ id, name }) => ({ value: id, label: name }));
    const pickers = {};
    for (const [key, label] of Object.entries({
        workspace: "workspace", dataset: "semantic model", destination: "workspace", lakehouse: "lakehouse", schema: "schema"
    })) {
        const picker = createSearchSelect({
            placeholder: `Select ${label}`, ariaLabel: label, emptyLabel: `No ${label}s found`,
            onChange: () => {
                if (key === "workspace") {
                    pickers.dataset.setOptions([]);
                    reload();
                } else if (key === "destination") {
                    pickers.lakehouse.setOptions([]);
                    loadLakehouses();
                } else if (key === "lakehouse") {
                    loadSchemas();
                }
                refresh();
            }
        });
        pickers[key] = picker;
        $(`[data-picker="${key}"]`).appendChild(picker.el);
    }
    function populate(p, rows, id) {
        p.setOptions(options(rows), id || (rows.length === 1 ? rows[0].id : ""));
    }
    let models = [];
    function lists(info, selection) {
        models = info.models;
        populate(pickers.workspace, info.workspaces, selection.workspace);
        populate(pickers.destination, info.workspaces, selection.destination || initial.workspace);
        populate(pickers.dataset, info.models, selection.dataset);
        if (info.lakehouses) populate(pickers.lakehouse, info.lakehouses, selection.lakehouse_id);
    }
    lists(initial, initial);
    function reload() {
        send("list", {
            workspace: pickers.workspace.value,
            destination: field("save").checked ? pickers.destination.value : ""
        });
    }
    function loadLakehouses() {
        lake = null;
        send("lakehouses", { destination: pickers.destination.value });
    }
    // Schema details of the selected lakehouse: { schemaEnabled, defaultSchema, schemas }.
    const NEW_SCHEMA = "\u0000new";
    let lake = null, wantedSchema;
    function loadSchemas() {
        lake = null;
        pickers.schema.setOptions([]);
        if (pickers.lakehouse.value) send("lakehouse_info", { destination: pickers.destination.value, lakehouse_id: pickers.lakehouse.value });
        else refresh();
    }
    function showSchemas(info) {
        lake = info;
        let value = wantedSchema || (info.schemas.includes("dbo") ? "dbo" : info.defaultSchema);
        if (wantedSchema && !info.schemas.includes(wantedSchema)) {
            field("schema_name").value = wantedSchema;
            value = NEW_SCHEMA;
        }
        wantedSchema = undefined;
        pickers.schema.setOptions([...info.schemas.map(name => ({ value: name, label: name })), { value: NEW_SCHEMA, label: "New schema…" }], value);
    }
    function schema() {
        if (!lake) return null;
        if (!lake.schemaEnabled) return "";
        return pickers.schema.value === NEW_SCHEMA ? field("schema_name").value.trim() : pickers.schema.value;
    }
    button("reload").onclick = reload;
    // The model under test. The picker edits a pending choice until Select.
    let chosen = null;
    const selection = () => ({
        workspace: pickers.workspace.value, dataset: pickers.dataset.value,
        destination: pickers.destination.value, lakehouse_id: pickers.lakehouse.value
    });
    function destinationLabel() {
        const name = schema();
        return pickers.lakehouse.label + (name ? `.${name}` : "");
    }
    function subtitle() {
        const sub = $(".sl-subtitle");
        change.hidden = !chosen;
        if (!chosen) {
            sub.textContent = "No semantic model selected";
            return;
        }
        sub.innerHTML = `<span class="lt-sub" title="Semantic model">${icons.semantic_model}<b></b></span>`
            + `<span class="sl-sep">·</span><span class="lt-sub" title="Workspace">${icons.workspace}<span></span></span>`;
        sub.querySelector("b").textContent = chosen.datasetName;
        sub.querySelector(".lt-sub:last-child span").textContent = chosen.workspaceName;
    }
    function picking(open) {
        root.classList.toggle("lt-picking", open);
        $(".lt-picker").hidden = !open;
        button("cancel_pick").hidden = !chosen;
        if (open) notice();
    }
    function choose() {
        const previous = chosen?.dataset;
        chosen = {
            workspace: pickers.workspace.value, dataset: pickers.dataset.value,
            workspaceName: pickers.workspace.label, datasetName: pickers.dataset.label,
        };
        picking(false);
        // Queries captured for or run against another model don't apply.
        if (chosen.dataset !== previous) {
            monitoring.reset();
            if (!queryRun?.active) queryRun = null;
            captureDataset = null;
            capture.reset();
            if (source === "report") loadReports();
        }
        refresh();
    }
    change.onclick = () => picking(true);
    button("pick").onclick = () => {
        if (!pickers.dataset.value) return notice("Select a semantic model.");
        choose();
        ensureRoles();
    };
    // Reloads the lists for a saved selection and applies it once they arrive.
    function restoreSelection(saved) {
        pickers.dataset.setOptions([]);
        if (saved.save) pickers.lakehouse.setOptions([]);
        restore = saved;
        send("list", { workspace: saved.workspace, destination: saved.save ? saved.destination : "" });
    }
    button("cancel_pick").onclick = () => {
        picking(false);
        if (pickers.workspace.value === chosen.workspace) {
            pickers.dataset.setOptions(options(models), chosen.dataset);
            refresh();
        } else restoreSelection({ workspace: chosen.workspace, dataset: chosen.dataset });
    };
    if (initial.dataset && pickers.dataset.value === initial.dataset) choose();
    else picking(true);
    function notice(message = "") {
        $(".lt-notice").hidden = !message;
        $(".lt-notice").textContent = message;
        if (message) $(".lt-notice").scrollIntoView({ block: "nearest" });
    }
    function queries() {
        return editors().map(editor => editor.value);
    }
    const escapeHtml = text => text.replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
    // Spans may lag behind typing; color the prefix they still describe.
    function colorize(text, spans = []) {
        let html = "", at = 0;
        for (const span of spans || []) {
            if (text.substr(at, span.text.length) !== span.text) break;
            const part = escapeHtml(span.text);
            html += span.kind ? `<span class="lt-tk-${span.kind}">${part}</span>` : part;
            at += span.text.length;
        }
        return html + escapeHtml(text.slice(at));
    }
    function grow(editor) {
        if (!editor.offsetParent) return;
        editor.style.height = "auto";
        editor.style.height = `${editor.scrollHeight + 2}px`;
    }
    function paint(editor) {
        editor.overlay.innerHTML = colorize(editor.value, editor.spans) + "\n";
        editor.closest(".lt-query").querySelector('[data-action="format"]').disabled = !editor.value.trim();
        showRun(editor);
        grow(editor);
    }
    let editorKey = 0, highlightSeq = 0, highlightTimer;
    const stale = new Set();
    function highlight(editor) {
        stale.add(editor);
        clearTimeout(highlightTimer);
        highlightTimer = setTimeout(() => {
            const items = {};
            for (const e of stale) if (e.isConnected) items[e.dataset.key] = e.value;
            stale.clear();
            model.set("highlight_request", { seq: ++highlightSeq, items });
            model.save_changes();
        }, 150);
    }
    function receiveHighlights() {
        const items = model.get("highlights")?.items || {};
        for (const editor of editors()) {
            if (!(editor.dataset.key in items)) continue;
            editor.spans = items[editor.dataset.key];
            paint(editor);
        }
    }
    model.on("change:highlights", receiveHighlights);
    function editors() {
        return Array.from(root.querySelectorAll(".lt-queries textarea"));
    }
    // Each DAX editor is a transparent textarea over a colored copy of its text.
    function addQuery(text) {
        const row = document.createElement("div");
        row.className = "lt-query";
        row.innerHTML = `<div class="lt-query-head"><b></b><span class="lt-query-status" role="status"></span>
                <button type="button" class="lt-icon-btn lt-run" data-action="run"></button>
                <button type="button" class="lt-icon-btn lt-daxformat" data-action="format"
                    title="Format the DAX query using DAX Formatter by SQLBI" aria-label="Format DAX with DAX Formatter">${icons.daxformatter}</button>
                <button type="button" class="lt-icon-btn" data-action="remove" title="Remove query" aria-label="Remove query">${icons.trash}</button>
            </div>
            <div class="lt-editor"><pre aria-hidden="true"></pre><textarea rows="5" spellcheck="false" placeholder="EVALUATE …"></textarea></div>`;
        const editor = row.querySelector("textarea");
        const format = row.querySelector('[data-action="format"]');
        format.onclick = () => {
            if (!editor.value.trim()) return notice("Enter DAX to format.");
            format.classList.add("lt-loading");
            send("format", { queries: [editor.value], index: editors().indexOf(editor) });
        };
        row.querySelector('[data-action="run"]').onclick = () => {
            if (queryBusy(editor)) return cancelRun(runKey(editor));
            if (!editor.value.trim()) return notice("Enter DAX to run.");
            runQueries([editor], true);
        };
        editor.overlay = row.querySelector("pre");
        editor.dataset.key = String(++editorKey);
        editor.value = text;
        editor.oninput = () => {
            paint(editor);
            highlight(editor);
        };
        editor.onscroll = () => { editor.overlay.scrollTop = editor.scrollTop; };
        editor.onkeydown = e => {
            if (e.key !== "Enter" || !(e.ctrlKey || e.metaKey) || e.altKey || e.shiftKey) return;
            // Ctrl+Enter (Cmd+Enter on a Mac) runs the query instead of adding a line.
            e.preventDefault();
            if (queryRun?.active) return;
            if (!editor.value.trim()) return notice("Enter DAX to run.");
            runQueries([editor], true);
        };
        row.querySelector('[data-action="remove"]').onclick = () => {
            if (queryBusy(editor)) cancelRun(runKey(editor));
            row.remove();
            refresh();
        };
        $(".lt-queries").appendChild(row);
        paint(editor);
        if (text) highlight(editor);
        return editor;
    }
    function runKey(editor) {
        return `e${editor.dataset.key}`;
    }
    function runItem(key) {
        return queryRun?.items.find(item => item.key === key);
    }
    const PENDING = ["starting", "queued", "running"];
    function queryBusy(editor) {
        const item = queryRun?.active && runItem(runKey(editor));
        return !!item && PENDING.includes(item.status);
    }
    // The status to show: a requested cancel shows at once, before the kernel confirms it.
    function shownStatus(item) {
        const cancelling = queryRun?.active && (cancelling_.has("*") || cancelling_.has(item.key));
        return cancelling && PENDING.includes(item.status) ? "cancelling" : item.status;
    }
    function elapsed(ms) {
        return ms < 1000 ? `${Math.round(ms).toLocaleString()} ms` : `${(ms / 1000).toFixed(ms < 10000 ? 2 : 1)} s`;
    }
    function outcome(item) {
        const status = shownStatus(item);
        const parts = [QUERY_STATUS[status] || status];
        if (status === "succeeded") parts.push(`${item.rows.toLocaleString()} ${item.rows === 1 ? "row" : "rows"}`);
        if (item.durationMs != null) parts.push(elapsed(item.durationMs));
        return parts.join(" · ");
    }
    // Runs the given DAX editors, or the whole workload of the current source.
    function runQueries(targets, single = false) {
        if (queryRun?.active) return;
        if (!chosen) {
            picking(true);
            return notice("Select a workspace and semantic model.");
        }
        const data = config();
        if (targets) {
            data.items = targets.filter(e => e.value.trim()).map(e => ({
                key: runKey(e), label: e.closest(".lt-query").querySelector("b").textContent, query: e.value,
            }));
            if (!data.items.length) return notice("Enter DAX to run.");
        } else if (source === "upload" && !data.content) return notice("Choose a query file to upload.");
        else if ((data.monitoring || data.report_queries)?.length === 0) return notice(pickMessage());
        ranQueries = new Map((data.items || []).map(item => [item.key, item.query]));
        // Show the run straight away; the kernel's reply replaces this placeholder.
        runSingle = single;
        previousRun = queryRun;
        cancelling_.clear();
        queryRun = {
            active: true, starting: true,
            items: (data.items || []).map((item, i) => ({ key: item.key, label: item.label, status: i ? "queued" : "starting" })),
        };
        renderRun();
        send("query_run", data);
    }
    function cancelRun(key) {
        cancelling_.add(key || "*");
        renderRun();
        // A run that hasn't started yet is cancelled once the kernel confirms it.
        if (!queryRun?.starting) send("query_cancel", key ? { key } : {});
    }
    function showRun(editor) {
        const row = editor.closest(".lt-query"), btn = row.querySelector('[data-action="run"]');
        const busy = queryBusy(editor), item = runItem(runKey(editor));
        const status = item ? shownStatus(item) : "none";
        btn.innerHTML = busy ? icons.stop : icons.play;
        btn.title = !busy ? "Run this query once (Ctrl+Enter)" : status === "cancelling" ? "Cancelling…" : "Cancel this query";
        btn.setAttribute("aria-label", btn.title);
        btn.classList.toggle("lt-cancel", busy);
        // One run at a time: other queries wait until it finishes or is cancelled.
        btn.disabled = busy ? status === "cancelling" : !!queryRun?.active || !editor.value.trim();
        const line = row.querySelector(".lt-query-status");
        const current = item && (busy || ranQueries.get(item.key) === editor.value);
        line.className = `lt-query-status lt-st-${current ? status : "none"}`;
        line.textContent = current ? outcome(item) : "";
        line.title = current && item.error ? item.error : "";
    }
    function renderRun() {
        editors().forEach(showRun);
        const running = !!queryRun?.active, all = button("run_all");
        const stopping = running && cancelling_.has("*");
        // Run all becomes Cancel only for its own runs; a query run from its
        // window is stopped with that window's button.
        const bulk = running && !runSingle;
        all.innerHTML = bulk ? `${icons.stop}<span>${stopping ? "Cancelling…" : "Cancel"}</span>` : `${icons.play}<span>Run all</span>`;
        all.title = bulk ? "Cancel the running and queued queries"
            : running ? "A query is running. Stop it with the button in its query window." : RUN_ALL_TITLE;
        all.setAttribute("aria-label", all.title);
        all.classList.toggle("lt-cancel", bulk);
        all.disabled = stopping || (running && runSingle);
        const panel = $(".lt-run-results"), items = queryRun?.items || [];
        panel.hidden = !items.length && !queryRun?.starting;
        panel.replaceChildren();
        if (panel.hidden) return;
        const counts = {};
        for (const item of items) counts[shownStatus(item)] = (counts[shownStatus(item)] || 0) + 1;
        const head = document.createElement("div");
        head.className = "lt-run-head";
        const title = document.createElement("strong");
        title.textContent = queryRun.starting ? "Starting queries…" : running ? "Running queries…" : "Query results";
        const tally = document.createElement("span");
        tally.textContent = ["succeeded", "failed", "cancelled", "cancelling", "running", "starting", "queued"]
            .filter(key => counts[key]).map(key => `${counts[key]} ${QUERY_STATUS[key].replace("…", "").toLowerCase()}`).join(" · ");
        head.append(title, tally);
        const list = document.createElement("ul");
        for (const item of items) {
            const entry = document.createElement("li");
            entry.className = `lt-st-${shownStatus(item)}`;
            const label = document.createElement("b");
            label.textContent = item.label;
            const state = document.createElement("span");
            state.textContent = outcome(item);
            entry.append(label, state);
            if (item.error) {
                const error = document.createElement("p");
                error.textContent = item.error;
                entry.appendChild(error);
            }
            list.appendChild(entry);
        }
        panel.append(head, list);
    }
    function receiveRun(r) {
        clearTimeout(queryTimer);
        if (r.error) {
            // The kernel didn't start the run: drop the placeholder.
            if (r.action === "query_run") {
                queryRun = previousRun;
                cancelling_.clear();
                renderRun();
            }
            return notice(r.error);
        }
        if (r.warning) notice(r.warning);
        const started = r.action === "query_run";
        queryRun = r.queryRun;
        if (started && r.queryRun.active) {
            // Send the cancels requested while the run was starting.
            for (const key of cancelling_) send("query_cancel", key === "*" ? {} : { key });
        }
        if (!queryRun.active) cancelling_.clear();
        renderRun();
        if (queryRun.active) queryTimer = setTimeout(() => send("query_poll"), 400);
    }
    addQuery('EVALUATE ROW("ping", 1)');

    // Identities: one row per effective identity; roles come from the model.
    const splitRoles = value => (Array.isArray(value) ? value : String(value || "").split(","))
        .map(role => String(role).trim()).filter(Boolean);
    function rowRoles(row) {
        return row.dataset.mode === "picker" ? row.rolesPicker.values : splitRoles(row.rolesText.value);
    }
    function showRoles(row, values) {
        const listed = Array.isArray(modelRoles.roles);
        row.dataset.mode = listed ? "picker" : "text";
        row.rolesPicker.el.hidden = !listed;
        row.rolesText.hidden = listed;
        if (listed) row.rolesPicker.setOptions(modelRoles.roles.map(role => ({ value: role, label: role })), values);
        else row.rolesText.value = values.join(", ");
    }
    function addIdentity(user = {}) {
        const row = document.createElement("div");
        row.className = "lt-id";
        row.innerHTML = `<input class="lt-id-user" placeholder="user@contoso.com" aria-label="Effective user name" spellcheck="false">
            <input class="lt-id-custom" placeholder="Optional" aria-label="Custom data" spellcheck="false">
            <div class="lt-id-roles"><input class="lt-id-roles-text" placeholder="Role1, Role2" aria-label="Roles" spellcheck="false"></div>
            <span class="lt-id-tools">
                <button type="button" class="lt-icon-btn" data-action="check" title="Check this identity" aria-label="Check this identity">${icons.shield_check}</button>
                <button type="button" class="lt-icon-btn" data-action="remove" title="Remove identity" aria-label="Remove identity">${icons.trash}</button>
            </span>`;
        row.querySelector(".lt-id-user").value = user.effectiveUserName || "";
        row.querySelector(".lt-id-custom").value = user.customData || "";
        row.rolesText = row.querySelector(".lt-id-roles-text");
        row.rolesPicker = createMultiSelect({ placeholder: "No roles", ariaLabel: "Roles", emptyLabel: "This model has no roles", onChange: refresh });
        row.querySelector(".lt-id-roles").prepend(row.rolesPicker.el);
        showRoles(row, splitRoles(user.roles));
        row.querySelector('[data-action="remove"]').onclick = () => {
            row.remove();
            if (!$(".lt-ids").children.length) addIdentity();
            refresh();
        };
        row.querySelector('[data-action="check"]').onclick = () => {
            const index = identities(true).indexOf(row);
            if (index < 0) return notice("Enter an effective user name, custom data or roles for this identity.");
            field("user_number").value = index + 1;
            request("probe");
        };
        $(".lt-ids").appendChild(row);
        return row;
    }
    // The entered identities (blank rows are skipped), or their rows.
    function identities(rows = false) {
        const entries = [];
        for (const row of $(".lt-ids").children) {
            const user = {
                effectiveUserName: row.querySelector(".lt-id-user").value.trim(),
                customData: row.querySelector(".lt-id-custom").value.trim(),
                roles: rowRoles(row),
            };
            if (user.effectiveUserName || user.customData || user.roles.length) entries.push(rows ? row : user);
        }
        return entries;
    }
    function setIdentities(users) {
        $(".lt-ids").replaceChildren();
        (users.length ? users : [{}]).forEach(addIdentity);
        refresh();
    }
    // Same shapes as a users file: user principal names or objects.
    function parseUsers(text) {
        const list = JSON.parse(text.replace(/^\uFEFF/, ""));
        if (!Array.isArray(list)) throw Error("A users file must contain a JSON array.");
        return list.map(item => {
            if (typeof item === "string") return { effectiveUserName: item.trim() };
            const lower = Object.fromEntries(Object.entries(item || {}).map(([k, v]) => [k.toLowerCase(), v]));
            return { effectiveUserName: lower.effectiveusername || "", customData: lower.customdata || "", roles: splitRoles(lower.roles) };
        });
    }
    function usersFile() {
        return identities().map(user => Object.fromEntries(Object.entries(user).filter(([, v]) => v.length)));
    }
    function ensureRoles() {
        if (pending || field("identity").value !== "inline" || !chosen || modelRoles.dataset === chosen.dataset) return;
        modelRoles = { dataset: chosen.dataset, roles: null, error: "" };
        send("roles", { workspace: chosen.workspace, dataset: chosen.dataset });
    }
    function applyRoles(reply) {
        const rows = Array.from($(".lt-ids").children), values = rows.map(rowRoles);
        modelRoles = { dataset: reply.dataset, roles: reply.roles, error: reply.rolesError || "" };
        rows.forEach((row, i) => showRoles(row, values[i]));
        const note = $(".lt-roles-note");
        note.hidden = Array.isArray(reply.roles);
        note.textContent = "The model's roles couldn't be listed (this needs write permission on the model), so enter role names separated by commas.";
    }
    addIdentity();
    button("add_identity").onclick = () => { addIdentity().querySelector("input").focus(); refresh(); };
    button("import_users").onclick = () => field("user_upload").click();
    button("save_users").onclick = () => {
        const users = usersFile();
        if (!users.length) return notice("Enter at least one identity to save.");
        download("users.json", users);
    };
    button("upload_users").onclick = () => field("users_upload").click();
    button("clear_users").onclick = () => { usersUpload = {}; refresh(); };
    field("identity").onchange = () => { refresh(); ensureRoles(); };
    button("add").onclick = () => { addQuery("").focus(); refresh(); };
    root.querySelectorAll("[data-mode]").forEach(b => b.onclick = () => {
        source = b.dataset.mode;
        refresh();
        // Listing the reports is cheap; capturing their queries waits for the user.
        if (source === "report") loadReports();
    });
    field("preset").onchange = () => {
        const preset = field("preset").value;
        if (preset === "custom") return;
        const values = preset === "smoke" ? [1, 10, 0, 1000, 1, 0] : [25, 60, 15, 10000, 1, 0];
        $(".lt-profile").querySelectorAll("input[type=number]").forEach((input, i) => input.value = values[i]);
        refresh();
    };
    function refresh() {
        $(".lt-probe").replaceChildren();
        subtitle();
        button("pick").disabled = !pickers.dataset.value;
        root.querySelectorAll("[data-mode]").forEach(b => b.setAttribute("aria-pressed", String(b.dataset.mode === source)));
        root.querySelectorAll("[data-source]").forEach(p => p.hidden = p.dataset.source !== source);
        // Query tables need the full width of the form.
        $(".lt-columns").classList.toggle("lt-wide", source === "monitoring" || source === "report");
        $(".lt-file").textContent = upload.filename || "";
        const rows = $(".lt-queries").children;
        Array.from(rows).forEach((row, i) => {
            const label = `Query ${i + 1}`;
            row.querySelector("b").textContent = label;
            row.querySelector("textarea").setAttribute("aria-label", label);
            row.querySelector('[data-action="remove"]').hidden = rows.length === 1;
            grow(row.querySelector("textarea"));
        });
        renderRun();
        const identity = field("identity");
        const count = identities().length;
        $(".lt-identity").textContent = identity.value === "inline" ? `${count} ${count === 1 ? "identity" : "identities"}`
            : identity.value === "file" && usersUpload.users_filename ? usersUpload.users_filename : identity.selectedOptions[0].textContent;
        $(".lt-inline").hidden = identity.value !== "inline";
        $(".lt-users-file").hidden = identity.value !== "file";
        $(".lt-probe-one").hidden = identity.value !== "file";
        button("probe").hidden = identity.value === "inline";
        $(".lt-users-chosen").hidden = !usersUpload.users_filename;
        $(".lt-users-chosen .lt-chip > span").textContent = usersUpload.users_filename || "";
        field("users_file").disabled = !!usersUpload.users_filename;
        $(".lt-lake").hidden = !field("save").checked;
        const schemas = !!lake?.schemaEnabled;
        $('[data-picker="schema"]').hidden = !schemas;
        $(".lt-schema-name").hidden = !schemas || pickers.schema.value !== NEW_SCHEMA;
        $(".lt-lake-note").hidden = !field("save").checked || !lake || schemas;
        $(".lt-lake-note").textContent = "This lakehouse doesn't use schemas, so the tables are saved under Tables/.";
        $(".lt-storage").textContent = field("save").checked && pickers.lakehouse.value ? destinationLabel() : "Files only";
        const users = +field("concurrent_users").value, duration = +field("duration_seconds").value;
        const ramp = +field("user_ramp_time_sec").value;
        $(".lt-ramp div").style.setProperty("--ramp", `${Math.min(100, ramp * 100 / (duration || 1))}%`);
        const description = ramp ? `Ramp to ${users} users over ${ramp}s` : `Start all ${users} users together`;
        $(".lt-caption").textContent = `${description} · ${duration}s total`;
        $(".lt-ramp").setAttribute("aria-label", description);
        $(".lt-summary").textContent = `${users} users × ${field("concurrent_queries_per_user").value} connections for ${duration}s. `
            + "Uses live capacity. Only test models you’re authorized to load test.";
    }
    form.oninput = e => {
        if (e.target.type === "number" && e.target.closest(".lt-profile")) field("preset").value = "custom";
        refresh();
    };
    form.onsubmit = e => e.preventDefault();
    field("save").onchange = () => {
        if (field("save").checked && !pickers.lakehouse.value) loadLakehouses();
        refresh();
    };
    function config() {
        const data = { source, queries: queries(), ...upload };
        for (const input of form.querySelectorAll("[name]")) {
            if (input.type !== "file") data[input.name] = input.type === "checkbox" ? input.checked :
                input.type === "number" ? input.valueAsNumber : input.value.trim();
        }
        data.workspace = chosen?.workspace || "";
        data.dataset = chosen?.dataset || "";
        data.destination = pickers.destination.value;
        data.lakehouse_id = pickers.lakehouse.value;
        data.lakehouse = pickers.lakehouse.label;
        data.schema = data.save ? schema() : null;
        delete data.schema_name;
        data.users_json = data.identity === "inline" ? JSON.stringify(identities()) : "";
        if (data.identity === "file") Object.assign(data, usersUpload);
        if (data.identity === "current") data.user_number = 1;
        if (source === "monitoring") data.monitoring = monitoring.selected().map(({ query, visualId }) => ({ query, visualId }));
        if (source === "report") data.report_queries = capture.selected().map(({ query }) => ({ query, visualId: "" }));
        return data;
    }
    function download(name, data) {
        const link = document.createElement("a");
        link.download = name;
        link.href = URL.createObjectURL(data instanceof Blob ? data : new Blob([JSON.stringify(data, null, 2)], { type: "application/json" }));
        link.click();
        setTimeout(() => URL.revokeObjectURL(link.href), 1000);
    }
    button("save").onclick = () => {
        const data = config();
        const picked = data.monitoring || data.report_queries;
        if (picked) {
            // Monitoring history and reports change, so save the selected queries themselves.
            if (!picked.length) return notice(pickMessage());
            Object.assign(data, { source: "dax", queries: picked.map(item => item.query) });
            delete data.monitoring;
            delete data.report_queries;
        }
        if (data.source !== "upload") { delete data.content; delete data.filename; }
        if (data.source !== "dax") data.queries = [""];
        download(`${data.name}.json`, { format: "slls-load-1", data });
    };
    button("open").onclick = () => field("config").click();
    function loadSetup(text) {
        const { format, data } = JSON.parse(text);
        if (format !== "slls-load-1" || !Array.isArray(data?.queries) || !data.queries.length ||
            !["dax", "upload", "file", "auto"].includes(data.source) ||
            !["current", "inline", "file"].includes(data.identity)) throw Error("Choose a saved load test setup.");
        for (const input of form.querySelectorAll("[name]")) {
            if (input.type === "file" || !(input.name in data)) continue;
            if (input.type === "checkbox") input.checked = data[input.name];
            else input.value = data[input.name];
        }
        source = data.source;
        upload = source === "upload" ? { filename: data.filename, content: data.content } : {};
        usersUpload = data.users_content ? { users_filename: data.users_filename, users_content: data.users_content } : {};
        setIdentities(data.identity === "inline" && data.users_json ? parseUsers(data.users_json) : []);
        modelRoles = { dataset: null, roles: null, error: "" };
        $(".lt-queries").replaceChildren();
        data.queries.forEach(addQuery);
        restoreSelection(data);
    }
    for (const key of ["upload", "user_upload", "users_upload", "config"]) {
        field(key).onchange = async e => {
            const file = e.target.files[0];
            if (!file) return;
            e.target.value = "";
            notice();
            try {
                const text = await file.text();
                if (key === "config") loadSetup(text);
                if (key === "user_upload") setIdentities(parseUsers(text));
                if (key === "users_upload") {
                    parseUsers(text);
                    usersUpload = { users_filename: file.name, users_content: text };
                }
                if (key === "upload") upload = { filename: file.name, content: text };
                refresh();
            } catch (error) { notice(error.message); }
        };
    }
    function request(action) {
        const data = config();
        if (!chosen) {
            picking(true);
            return notice("Select a workspace and semantic model.");
        }
        if (action === "start" && data.save) {
            const fail = message => {
                $(".lt-lake").closest("details").open = true;
                return notice(message);
            };
            if (!data.lakehouse_id || !data.destination) return fail("Choose the workspace and lakehouse for the run history.");
            if (lake?.schemaEnabled && !data.schema) return fail("Enter a schema name.");
            if (data.schema && /[\\/.:\s]/.test(data.schema)) return fail("Schema names can't contain spaces, slashes, periods or colons.");
        }
        if (action !== "probe" && source === "upload" && !data.content) return notice("Choose a query file to upload.");
        if (action !== "probe" && (data.monitoring || data.report_queries)?.length === 0) return notice(pickMessage());
        if (data.identity === "inline" && !identities().length) return notice("Enter at least one identity, or run as the notebook user.");
        if (data.identity === "file" && !data.users_content && !data.users_file) return notice("Upload a users file or enter its path.");
        if (action === "start" && data.user_ramp_time_sec > data.duration_seconds) return notice("Ramp-up cannot be longer than the test.");
        if (action === "start" && source === "dax" && data.queries.some(q => !q.trim())) return notice("Enter DAX in each query or remove blank queries.");
        if (!form.checkValidity()) {
            form.querySelector("input:invalid")?.closest("details")?.setAttribute("open", "");
            form.reportValidity();
            return;
        }
        send(action, data);
    }
    for (const action of ["probe", "start"]) button(action).onclick = () => request(action);
    button("run_all").onclick = () => {
        if (queryRun?.active) return runSingle ? undefined : cancelRun();
        runQueries(source === "dax" ? editors() : null);
    };
    button("edit").onclick = () => {
        $(".lt-monitor").hidden = true;
        form.hidden = false;
        change.disabled = false;
        notice();
    };
    button("stop").onclick = () => {
        stopping = true;
        clearTimeout(timer);
        button("stop").disabled = true;
        if (!pending) send("stop");
    };
    function send(action, data = {}) {
        // Query runs and report captures work in the background and leave the form usable.
        if (action.startsWith("query_") || action.startsWith("capture_")) {
            if (action === "query_run") notice();
            model.set("pending_action", { action, data });
            model.set("run", model.get("run") + 1);
            model.save_changes();
            return;
        }
        pending = true;
        if (action !== "poll" && action !== "download") notice();
        $("fieldset").disabled = true;
        button("reload").classList.toggle("sl-spinning", action === "list");
        $(".lt-busy").textContent = ({
            start: "Preparing the workload…",
            probe: "Checking identity…", list: "Loading models…", format: "Formatting DAX…",
            lakehouses: "Loading lakehouses…", lakehouse_info: "Loading schemas…", roles: "Loading roles…", stop: "Stopping…", download: "Downloading…",
            monitoring: "Reading workspace monitoring…", run_view: "Opening the run…"
        })[action] || "";
        model.set("pending_action", { action, data });
        model.set("run", model.get("run") + 1);
        model.save_changes();
    }
    function block(parent, title, data, open = false, spans = null) {
        const details = document.createElement("details");
        details.open = open;
        const label = document.createElement("summary");
        label.textContent = title;
        const content = document.createElement("pre");
        const text = typeof data === "string" ? data : JSON.stringify(data, null, 2);
        if (spans) content.innerHTML = colorize(text, spans);
        else content.textContent = text;
        details.append(label, content);
        parent.appendChild(details);
    }
    function probe(parent, info) {
        parent.replaceChildren();
        const admin = info.activeRoles?.includes("*");
        const title = info.ok ? `Connected as ${info.userPrincipalName || "(blank)"}${admin ? " · Administrator: RLS not applied" : ""}` :
            `Identity check failed: ${info.error}`;
        const roles = info.modelRoles?.map(name => name.toLowerCase());
        const missing = String(info.configured?.roles || "").split(",").map(name => name.trim())
            .filter(name => name && roles && !roles.includes(name.toLowerCase()));
        const lines = [
            `Configured: ${JSON.stringify(info.configured || {})}`,
            `Custom data: ${info.customData || "(blank)"}`,
            `Active roles: ${info.activeRoles?.join(", ") || info.activeRolesError || "(none)"}`,
            `Model roles: ${info.modelRoles?.join(", ") || info.modelRolesError || "(none)"}`,
        ];
        if (info.connectMs != null) lines.push(`Connection: ${info.connectMs} ms`);
        if (missing.length) lines.push(`Roles not found in this model: ${missing.join(", ")}`);
        block(parent, title, lines.join("\n"), !info.ok || missing.length || parent.classList.contains("lt-probe"));
    }
    const history = [];
    let peak = 0;
    function trends(m) {
        if (m.elapsed == null || history.at(-1)?.elapsed === m.elapsed) return;
        history.push(m);
        if (history.length > 60) history.shift();
        peak = Math.max(peak, m.qps || 0);
        const panel = $(".lt-trends");
        panel.replaceChildren();
        for (const [key, label, about] of [
            ["qps", `Queries/s · peak ${peak}`, "Queries completed per second over the last 5 seconds, for about the last minute. "
                + "Peak is the highest rate so far in this run. Throughput that stops rising as users are added means the model or capacity is saturated."],
            ["durationMsP95", "P95 (ms)", "95th percentile query duration over the last 5 seconds: 95% of the queries that finished in that window "
                + "took this long or less. A rising line means queries slow down as the load builds."],
            ["driverCpuPct", "Driver CPU (%)", "CPU use of the notebook's driver, which sends the queries. Near 100%, the notebook itself limits the load, "
                + "so the results understate what the model can handle. Needs the psutil package."],
        ]) {
            const group = document.createElement("section");
            const title = document.createElement("span");
            title.className = "lt-trend-title";
            title.textContent = label;
            title.title = about;
            group.appendChild(title);
            const bars = document.createElement("div");
            const scale = Math.max(1, ...history.map(sample => sample[key] || 0));
            for (const sample of history) {
                const bar = document.createElement("i");
                bar.style.height = `${100 * (sample[key] || 0) / scale}%`;
                bar.title = `${sample.elapsed.toFixed(1)}s: ${sample[key] ?? "—"}`;
                bars.appendChild(bar);
            }
            group.appendChild(bars);
            panel.appendChild(group);
        }
    }
    function metrics(m, summary) {
        const values = summary ? {
            "Successful": summary.successfulExecutions, "Failed": summary.failedExecutions, "Queries/s": summary.qps,
            "Mean (ms)": summary.duration?.mean, "P95 (ms)": summary.duration?.p95, "P99 (ms)": summary.duration?.p99
        } : {
            "Users": m.activeUsers, "In flight": m.inFlight, "Successful": m.successful, "Failed": m.failed, "Queries/s": m.qps,
            "P50 (ms)": m.durationMsP50, "P95 (ms)": m.durationMsP95, "P99 (ms)": m.durationMsP99,
            "Driver CPU (%)": m.driverCpuPct, "Memory (%)": m.driverMemPct
        };
        const icon = {
            "Users": "users", "In flight": "activity", "Successful": "check_circle", "Failed": "error_circle",
            "Queries/s": "zap", "Mean (ms)": "history", "P50 (ms)": "history", "P95 (ms)": "flame", "P99 (ms)": "flame",
            "Driver CPU (%)": "cpu", "Memory (%)": "server",
        };
        $(".lt-metrics").replaceChildren();
        for (const [key, value] of Object.entries(values)) {
            const tile = document.createElement("div");
            tile.dataset.metric = icon[key];
            const label = document.createElement("span");
            label.className = "lt-metric-label";
            label.innerHTML = icons[icon[key]] || "";
            label.append(key);
            tile.appendChild(label);
            const count = document.createElement("b");
            count.textContent = value?.toLocaleString() ?? "—";
            tile.appendChild(count);
            $(".lt-metrics").appendChild(tile);
        }
    }
    const compact = v => Math.abs(v) >= 10000 ? `${Math.round(v / 1000)}k` : Math.abs(v) >= 1000 ? `${(v / 1000).toFixed(1)}k`
        : (Math.round(v * 10) / 10).toLocaleString();
    const highest = values => Math.max(0, ...(values || []).filter(v => v != null));
    function charts(parent, data, summary) {
        const grid = document.createElement("div");
        grid.className = "lt-charts";
        parent.appendChild(grid);
        const axis = { x: data.time, bucket: data.bucketSeconds, format: compact };
        sllsTimeChart(grid, {
            ...axis, title: "Query duration (ms)",
            subtitle: summary?.duration ? `mean ${compact(summary.duration.mean)} · p95 ${compact(summary.duration.p95)}` : "",
            series: [
                { name: "Min – max", type: "band", low: data.minMs, high: data.maxMs, color: "accent" },
                { name: "Mean", type: "line", values: data.meanMs, color: "accent" },
                { name: "Max", type: "line", values: data.maxMs, color: "chart-4", width: 1.25, dashed: true },
            ],
        });
        const failed = data.errorQps.some(v => v > 0);
        sllsTimeChart(grid, {
            ...axis, title: "Queries per second",
            subtitle: summary ? `${compact(summary.qps)} average` : "",
            series: [
                { name: "Successful", type: "bar", values: data.successQps, color: "accent", stack: "qps" },
                ...(failed ? [{ name: "Failed", type: "bar", values: data.errorQps, color: "danger", stack: "qps" }] : []),
            ],
        });
        sllsTimeChart(grid, {
            ...axis, title: "Active users", subtitle: `peak ${compact(highest(data.activeUsers))}`,
            series: [{ name: "Active users", type: "area", values: data.activeUsers, color: "chart-2" }],
        });
        if (data.cpu) {
            const throttle = data.cpu.throttlePerSecond;
            sllsTimeChart(grid, {
                x: data.cpu.time, bucket: data.cpu.bucketSeconds, format: compact,
                title: "Engine CPU (CPU-seconds per second)",
                subtitle: `peak ${compact(data.cpu.peak)} · average ${compact(data.cpu.average)}`,
                series: [
                    { name: "Engine CPU", type: "bar", values: data.cpu.cpuPerSecond, color: "chart-3" },
                    ...(throttle ? [{ name: "Capacity throttling (queued s/s)", type: "line", values: throttle, color: "chart-4" }] : []),
                ],
            });
        }
    }
    let chunks = [];
    function report(info) {
        const results = $(".lt-results");
        if (info.error || info.warnings.length) notice([info.error, ...info.warnings].filter(Boolean).join("\n"));
        const location = document.createElement("p");
        location.textContent = `Run ${info.runId || "—"} · Files: ${info.directory}` + (info.archive ? ` · Logs: ${info.archive}` : "");
        results.appendChild(location);
        const files = document.createElement("div");
        files.className = "lt-files";
        for (const name of info.files) {
            const link = document.createElement("button");
            link.className = "lt-link";
            link.textContent = name;
            link.title = "Download " + name;
            link.onclick = () => {
                if (pending) return;
                chunks = [];
                button("edit").disabled = true;
                send("download", {runId: info.runId, name, offset: 0});
            };
            files.appendChild(link);
        }
        results.appendChild(files);
        if (info.delta) block(results, `Saved ${info.delta.executions_written} executions to Delta`, info.delta);
        if (info.charts) charts(results, info.charts, info.summary);
        if (info.summary) {
            const { sampleErrors, perUser, timeline, ...stats } = info.summary;
            if (sampleErrors?.length) block(results, "Sample errors", sampleErrors, true);
            block(results, "Run statistics", stats);
            if (perUser) block(results, "Per-user details", perUser);
            if (timeline) block(results, "Timeline", timeline);
            const save = document.createElement("button");
            save.className = "lt-btn";
            save.innerHTML = icons.download;
            save.append("Download summary");
            save.title = "Download the run statistics, per-user details and timeline as JSON";
            save.onclick = () => download(`${info.runId}.json`, info.summary);
            results.appendChild(save);
        }
    }
    // The run view, for a test that's starting or one that finished earlier.
    function openMonitor(info, identity, title) {
        stopping = false;
        history.length = 0;
        peak = 0;
        $(".lt-trends").replaceChildren();
        form.hidden = true;
        change.disabled = true;
        $(".lt-monitor").hidden = false;
        $(".lt-results").replaceChildren();
        $(".lt-info").textContent = info;
        $(".lt-run-name").textContent = title;
        $(".lt-run-probe").replaceChildren();
        if (identity) probe($(".lt-run-probe"), identity);
    }
    function showPastRun(view) {
        const start = view.start || {}, summary = view.report.summary;
        openMonitor(start.queries == null ? ""
            : `${start.queries} queries · ${start.visuals} visual bindings · ${start.identities} identities · ${start.source}.`,
            start.probe,
            `${view.name} · ${view.dataset} · ${usersLabel(view.users)} · finished ${new Date(view.finishedAt).toLocaleString()}`);
        const elapsed = summary ? summary.totalDurationMs / 1000 : 0;
        $(".lt-phase").textContent = view.report.phase;
        $(".lt-time").textContent = `${elapsed.toFixed(1)}s / ${view.durationSeconds}s`;
        $("progress").value = view.report.phase === "Completed" ? 100 : Math.min(100, elapsed / view.durationSeconds * 100);
        metrics({}, summary);
        button("stop").hidden = true;
        button("edit").hidden = false;
        button("edit").disabled = false;
        report(view.report);
    }
    function receive() {
        const r = model.get("reply");
        if (r.action?.startsWith("query_")) return receiveRun(r);
        if (r.action?.startsWith("capture_")) return receiveCapture(r);
        pending = false;
        $("fieldset").disabled = r.running;
        // A previous run can only be opened between tests.
        runsBtn.disabled = !!r.running;
        $(".lt-busy").textContent = "";
        button("reload").classList.remove("sl-spinning");
        monitoring.setLoading(false);
        root.querySelectorAll(".lt-icon-btn.lt-loading").forEach(b => b.classList.remove("lt-loading"));
        const saved = restore;
        restore = null;
        if (r.error) {
            button("edit").disabled = false;
            notice(r.error);
        } else if (r.action === "download") {
            chunks.push(Uint8Array.from(atob(r.chunk), c => c.charCodeAt(0)));
            if (!r.done) send("download", {runId: r.runId, name: r.name, offset: r.offset});
            else {
                download(r.name, new Blob(chunks));
                chunks = [];
                button("edit").disabled = false;
            }
        } else if (r.action === "list") {
            lists(r, saved || selection());
            if (saved?.dataset) pickers.dataset.value === saved.dataset ? choose() : picking(true);
            if (saved?.save && pickers.lakehouse.value) {
                wantedSchema = saved.schema || undefined;
                loadSchemas();
            } else refresh();
        } else if (r.action === "lakehouses") {
            populate(pickers.lakehouse, r.lakehouses);
            if (pickers.lakehouse.value) loadSchemas();
            else refresh();
        } else if (r.action === "roles") {
            if (r.dataset === chosen?.dataset) applyRoles(r);
        } else if (r.action === "monitoring") {
            if (r.dataset === chosen?.dataset) monitoring.setResult(r.monitoring);
        } else if (r.action === "lakehouse_info") {
            showSchemas(r);
            refresh();
        } else if (r.action === "format") {
            const targets = r.index == null ? editors() : [editors()[r.index]];
            targets.forEach((editor, i) => {
                if (!editor) return;
                editor.value = r.queries[i];
                editor.spans = r.tokens[i];
                paint(editor);
            });
        } else if (r.action === "probe") probe($(".lt-probe"), r.probe);
        else if (r.action === "start") {
            openMonitor(`${r.queries} queries · ${r.visuals} visual bindings · ${r.identities} identities · ${r.source}. `
                + `Keep this output open until the test finishes. ${r.warning}`, r.probe,
                `${field("name").value} · ${chosen?.datasetName || ""}`);
            // The engine checks the first identity while it prepares; the result comes with a poll.
            if (!r.probe) $(".lt-run-probe").innerHTML = '<p class="lt-probe-pending">Checking the first identity…</p>';
        } else if (r.action === "run_view") showPastRun(r.view);
        if (r.running || r.report) {
            const m = r.metrics || {}, summary = r.report?.summary;
            if (m.probe && $(".lt-probe-pending")) probe($(".lt-run-probe"), m.probe);
            const elapsed = summary ? summary.totalDurationMs / 1000 : m.elapsed || 0;
            const duration = +field("duration_seconds").value;
            $(".lt-phase").textContent = r.report?.phase || (stopping || r.stopping ? "Draining queries…" : m.phase || "Starting…");
            $(".lt-time").textContent = `${elapsed.toFixed(1)}s / ${duration}s`;
            $("progress").value = r.report?.phase === "Completed" ? 100 : Math.min(100, elapsed / duration * 100);
            metrics(m, summary);
            trends(m);
            button("edit").hidden = r.running;
            button("stop").hidden = !r.running;
            button("stop").disabled = stopping || !!r.stopping;
            if (r.report) report(r.report);
            if (r.running) {
                if (stopping && !r.stopping && !r.error) send("stop");
                else timer = setTimeout(() => send("poll"), 900);
            }
        }
        if (!r.running) ensureRoles();
    }
    model.on("change:reply", receive);
    refresh();
    if (model.get("reply")?.running) {
        form.hidden = true;
        change.disabled = true;
        $(".lt-monitor").hidden = false;
        send("poll");
    } else if (model.get("reply")?.queryRun?.active) send("query_poll");
    return () => {
        clearTimeout(timer);
        clearTimeout(queryTimer);
        model.off("change:reply", receive);
        model.off("change:past_runs", listRuns);
        document.removeEventListener("pointerdown", closeRunsOutside);
        model.off("change:highlights", receiveHighlights);
        model.off("change:dark_mode", applyTheme);
    };
}

export default { render };

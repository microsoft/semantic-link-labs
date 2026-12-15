const icons = __ICONS__;

function render({ model, el }) {
    const initial = model.get("initial");
    const root = document.createElement("div");
    root.className = "slls-load";
    el.appendChild(root);
    const $ = selector => root.querySelector(selector);
    const field = key => $(`[name="${key}"]`);
    const button = key => $(`[data-btn="${key}"]`);
    const number = (name, label, value, min = 0) =>
        `<label>${label}<input type="number" name="${name}" value="${value}" min="${min}" step="1" required></label>`;
    const pathHint = "Enter a Resources filename, /lakehouse/default/Files/ path or abfss:// URL.";
    root.innerHTML = `__HEADER__
        <div class="lt-notice" role="alert" hidden></div>
        <section class="lt-monitor" hidden>
            <div class="lt-row">
                <strong class="lt-phase" role="status"></strong>
                <span class="lt-time"></span>
                <button class="lt-btn lt-stop" data-btn="stop">${icons.stop}Stop test</button>
            </div>
            <progress max="100" value="0" aria-label="Test progress"></progress>
            <div class="lt-metrics"></div>
            <div class="lt-trends"></div>
            <div class="lt-info"></div>
            <div class="lt-run-probe"></div>
            <div class="lt-results"></div>
            <button class="lt-btn" data-btn="edit" hidden>Back to setup</button>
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
                            <button class="lt-link" data-btn="preview">Preview queries</button>
                        </div>
                        <div class="lt-segments" role="group" aria-label="Query source">
                            <button data-mode="dax">Write DAX</button>
                            <button data-mode="upload">Upload</button>
                            <button data-mode="file">File path</button>
                            <button data-mode="auto">Auto-detect</button>
                        </div>
                        <div data-source="dax">
                            <div class="lt-queries"></div>
                            <button class="lt-link" data-btn="add">${icons.plus}Add query</button>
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
                        <div class="lt-preview" hidden></div>
                    </div>
                    <div class="lt-card">
                        <div class="lt-row"><strong>${icons.sliders}Load profile</strong>
                            <select name="preset" aria-label="Load preset">
                                <option value="default">Standard</option><option value="smoke">Quick check</option>
                                <option value="custom">Custom</option>
                            </select>
                        </div>
                        <div class="lt-grid">
                            ${number("concurrent_users", "Virtual users", 25, 1)}
                            ${number("duration_seconds", "Duration (s)", 60, 1)}
                            ${number("user_ramp_time_sec", "Ramp-up (s)", 15)}
                            ${number("pause_between_iterations_ms", "Pause per pass (ms)", 10000)}
                        </div>
                        <div class="lt-ramp" role="img"><div></div></div>
                        <div class="lt-caption"></div>
                        <details>
                            <summary>Advanced settings</summary>
                            <div class="lt-grid">
                                ${number("concurrent_queries_per_user", "Parallel queries/user", 1, 1)}
                                ${number("pause_between_queries_ms", "Pause per query (ms)", 0)}
                                <label>Replica<select name="replica"><option value="">Primary</option><option value="readonly">Read-only</option></select></label>
                                <label>On query error<select name="policy"><option value="continue">Continue</option><option value="abort">Abort test</option></select></label>
                            </div>
                            <label class="lt-check"><input type="checkbox" name="tracing" checked>Capture XMLA trace for CPU and throttling</label>
                            <label class="lt-check"><input type="checkbox" name="skip_results">Skip result parsing</label>
                            <p>Each user repeats the full list. Set parallel queries to 1 for serial execution, or up to 6 to simulate a report page.</p>
                        </details>
                    </div>
                </div>
                <details class="lt-card">
                    <summary>${icons.users}Identities &amp; row-level security<span class="lt-identity"></span></summary>
                    <div class="lt-row">
                        <label>Run as<select name="identity">
                            <option value="current">Notebook user</option><option value="inline">Identity list</option><option value="file">Users file</option>
                        </select></label>
                        ${number("user_number", "Identity to check (1-based)", 1, 1)}
                        <button class="lt-btn" data-btn="probe">Check identity</button>
                    </div>
                    <div class="lt-inline" hidden>
                        <label>Identities (JSON)<textarea name="users_json" spellcheck="false" rows="4"
                            placeholder='[{"effectiveUserName":"user@example.com","customData":"West","roles":["Sales"]}]'></textarea></label>
                        <label>Or import a user list<input type="file" name="user_upload" accept=".json"></label>
                        <p>Enter an array of user principal names or objects with effectiveUserName, customData and roles. The pool repeats in order to fill all slots.</p>
                    </div>
                    <div class="lt-users-file" hidden>
                        <label>Users file<input name="users_file" placeholder="users.json"></label>
                        <p>${pathHint}</p>
                    </div>
                    <p>Check the effective identity and roles with a single query. An administrator may bypass RLS.</p>
                    <div class="lt-probe"></div>
                </details>
                <details class="lt-card">
                    <summary>${icons.database}Results &amp; logs<span class="lt-storage"></span></summary>
                    <label class="lt-check"><input type="checkbox" name="save">Save run history to six Delta tables</label>
                    <div class="lt-lake" hidden>
                        <div class="lt-grid">
                            <div class="lt-field" data-picker="destination">Destination workspace</div>
                            <div class="lt-field" data-picker="lakehouse">Lakehouse</div>
                            <label>Schema<select name="schema_mode">
                                <option value="auto">Auto-detect</option><option value="flat">Flat (no schema)</option>
                                <option value="custom">Named schema</option>
                            </select></label>
                            <label hidden>Schema name<input name="schema_name" placeholder="dbo"></label>
                        </div>
                        <p>Writes LoadTests, LoadTestRuns, Queries, QueryVisuals, QueryExecutions and TraceEvents. Query text and user information may be included.</p>
                    </div>
                    <div class="lt-grid">
                        <label>Log folder (optional)<input name="log_folder" placeholder="Driver temporary storage"></label>
                        <label>Execution CSV (optional)<input name="log_file" placeholder="Automatic filename"></label>
                    </div>
                    <p>Use a local folder for live output, or abfss:// to copy logs and traces after the test. With Delta enabled, copies default to Files/run-logs.</p>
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

    let source = "dax", upload = {}, pending = false, timer, restore = null, stopping = false;
    const options = items => items.map(({ id, name }) => ({ value: id, label: name }));
    const pickers = {};
    for (const [key, label] of Object.entries({
        workspace: "workspace", dataset: "semantic model", destination: "destination workspace", lakehouse: "lakehouse"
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
        send("lakehouses", { destination: pickers.destination.value });
    }
    button("reload").onclick = reload;
    // The model under test. The picker edits a pending choice until Select.
    let chosen = null;
    const selection = () => ({
        workspace: pickers.workspace.value, dataset: pickers.dataset.value,
        destination: pickers.destination.value, lakehouse_id: pickers.lakehouse.value
    });
    function subtitle() {
        const sub = $(".sl-subtitle");
        sub.title = "";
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
        chosen = {
            workspace: pickers.workspace.value, dataset: pickers.dataset.value,
            workspaceName: pickers.workspace.label, datasetName: pickers.dataset.label
        };
        picking(false);
        refresh();
    }
    change.onclick = () => picking(true);
    button("pick").onclick = () => pickers.dataset.value ? choose() : notice("Select a semantic model.");
    button("cancel_pick").onclick = () => {
        picking(false);
        if (pickers.workspace.value === chosen.workspace) {
            pickers.dataset.setOptions(options(models), chosen.dataset);
            refresh();
        } else {
            restore = { ...selection(), workspace: chosen.workspace, dataset: chosen.dataset };
            send("list", { workspace: chosen.workspace, destination: "" });
        }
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
        row.innerHTML = `<div class="lt-query-head"><b></b>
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
        editor.overlay = row.querySelector("pre");
        editor.dataset.key = String(++editorKey);
        editor.value = text;
        editor.oninput = () => {
            paint(editor);
            highlight(editor);
        };
        editor.onscroll = () => { editor.overlay.scrollTop = editor.scrollTop; };
        row.querySelector('[data-action="remove"]').onclick = () => {
            row.remove();
            refresh();
        };
        $(".lt-queries").appendChild(row);
        paint(editor);
        if (text) highlight(editor);
        return editor;
    }
    addQuery('EVALUATE ROW("ping", 1)');
    button("add").onclick = () => { addQuery("").focus(); refresh(); };
    root.querySelectorAll("[data-mode]").forEach(b => b.onclick = () => {
        source = b.dataset.mode;
        refresh();
    });
    field("preset").onchange = () => {
        const preset = field("preset").value;
        if (preset === "custom") return;
        const values = preset === "smoke" ? [1, 10, 0, 1000, 1, 0] : [25, 60, 15, 10000, 1, 0];
        $(".lt-columns").querySelectorAll("input[type=number]").forEach((input, i) => input.value = values[i]);
        refresh();
    };
    function refresh() {
        $(".lt-preview").hidden = true;
        $(".lt-probe").replaceChildren();
        subtitle();
        button("pick").disabled = !pickers.dataset.value;
        root.querySelectorAll("[data-mode]").forEach(b => b.setAttribute("aria-pressed", String(b.dataset.mode === source)));
        root.querySelectorAll("[data-source]").forEach(p => p.hidden = p.dataset.source !== source);
        $(".lt-file").textContent = upload.filename || "";
        const rows = $(".lt-queries").children;
        Array.from(rows).forEach((row, i) => {
            const label = `Query ${i + 1}`;
            row.querySelector("b").textContent = label;
            row.querySelector("textarea").setAttribute("aria-label", label);
            row.querySelector('[data-action="remove"]').hidden = rows.length === 1;
            grow(row.querySelector("textarea"));
        });
        const identity = field("identity");
        $(".lt-identity").textContent = identity.selectedOptions[0].textContent;
        $(".lt-inline").hidden = identity.value !== "inline";
        $(".lt-users-file").hidden = identity.value !== "file";
        const save = field("save").checked;
        $(".lt-storage").textContent = save ? "Delta history" : "Files only";
        $(".lt-lake").hidden = !save;
        field("schema_name").parentElement.hidden = field("schema_mode").value !== "custom";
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
        if (e.target.type === "number" && e.target.closest(".lt-columns")) field("preset").value = "custom";
        refresh();
    };
    form.onsubmit = e => e.preventDefault();
    field("save").onchange = () => { if (field("save").checked) loadLakehouses(); };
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
        data.schema = data.schema_mode === "auto" ? null : data.schema_mode === "flat" ? "" : data.schema_name;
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
        if (source !== "upload") { delete data.content; delete data.filename; }
        if (source !== "dax") data.queries = [""];
        if (data.identity !== "inline") data.users_json = "";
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
        $(".lt-queries").replaceChildren();
        data.queries.forEach(addQuery);
        pickers.dataset.setOptions([]);
        pickers.lakehouse.setOptions([]);
        restore = data;
        send("list", { workspace: data.workspace, destination: data.save ? data.destination : "" });
    }
    for (const key of ["upload", "user_upload", "config"]) {
        field(key).onchange = async e => {
            const file = e.target.files[0];
            if (!file) return;
            e.target.value = "";
            notice();
            try {
                const text = await file.text();
                if (key === "config") loadSetup(text);
                if (key === "user_upload") field("users_json").value = text;
                if (key === "upload") upload = { filename: file.name, content: text };
                refresh();
            } catch (error) { notice(error.message); }
        };
    }
    function request(action) {
        const data = config();
        if (action !== "preview" && !chosen) {
            picking(true);
            return notice("Select a workspace and semantic model.");
        }
        if (action === "start" && data.save && (!data.lakehouse || !data.destination)) return notice("Choose a destination workspace and lakehouse.");
        if (action === "start" && data.save && data.schema_mode === "custom" && !data.schema) return notice("Enter a schema name.");
        if (action !== "probe" && source === "upload" && !data.content) return notice("Choose a query file to upload.");
        if (action === "start" && data.user_ramp_time_sec > data.duration_seconds) return notice("Ramp-up cannot be longer than the test.");
        if (action === "start" && source === "dax" && data.queries.some(q => !q.trim())) return notice("Enter DAX in each query or remove blank queries.");
        if (action !== "preview" && !form.checkValidity()) {
            form.querySelector("input:invalid")?.closest("details")?.setAttribute("open", "");
            form.reportValidity();
            return;
        }
        send(action, data);
    }
    for (const action of ["preview", "probe", "start"]) button(action).onclick = () => request(action);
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
        pending = true;
        if (action !== "poll" && action !== "download") notice();
        $("fieldset").disabled = true;
        button("reload").classList.toggle("sl-spinning", action === "list");
        $(".lt-busy").textContent = ({
            start: "Preparing the workload and checking the first identity…",
            probe: "Checking identity…", preview: "Reading queries…", list: "Loading models…", format: "Formatting DAX…",
            lakehouses: "Loading lakehouses…", stop: "Stopping…", download: "Downloading…"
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
        for (const [key, label] of [["qps", `Queries/s · peak ${peak}`], ["durationMsP95", "P95 (ms)"], ["driverCpuPct", "Driver CPU (%)"]]) {
            const group = document.createElement("section");
            group.textContent = label;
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
        $(".lt-metrics").replaceChildren();
        for (const [key, value] of Object.entries(values)) {
            const tile = document.createElement("div");
            tile.textContent = key;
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
                send("download", {name, offset: 0});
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
            save.textContent = "Download summary";
            save.onclick = () => download(`${info.runId}.json`, info.summary);
            results.appendChild(save);
        }
    }
    function receive() {
        const r = model.get("reply");
        pending = false;
        $("fieldset").disabled = r.running;
        $(".lt-busy").textContent = "";
        button("reload").classList.remove("sl-spinning");
        root.querySelectorAll(".lt-icon-btn.lt-loading").forEach(b => b.classList.remove("lt-loading"));
        const saved = restore;
        restore = null;
        if (r.error) {
            button("edit").disabled = false;
            notice(r.error);
        } else if (r.action === "download") {
            chunks.push(Uint8Array.from(atob(r.chunk), c => c.charCodeAt(0)));
            if (!r.done) send("download", {name: r.name, offset: r.offset});
            else {
                download(r.name, new Blob(chunks));
                chunks = [];
                button("edit").disabled = false;
            }
        } else if (r.action === "list") {
            lists(r, saved || selection());
            if (saved?.dataset) pickers.dataset.value === saved.dataset ? choose() : picking(true);
            refresh();
        } else if (r.action === "lakehouses") {
            populate(pickers.lakehouse, r.lakehouses);
            refresh();
        } else if (r.action === "preview") {
            const preview = $(".lt-preview");
            preview.hidden = false;
            preview.replaceChildren();
            block(preview, `${r.count} queries · ${r.visuals} visual bindings · ${r.source}`, r.sample, true, r.tokens);
            if (r.warning) {
                const warning = document.createElement("p");
                warning.textContent = r.warning;
                preview.appendChild(warning);
            }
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
            stopping = false;
            history.length = 0;
            peak = 0;
            $(".lt-trends").replaceChildren();
            form.hidden = true;
            change.disabled = true;
            $(".lt-monitor").hidden = false;
            $(".lt-results").replaceChildren();
            $(".lt-info").textContent = `${r.queries} queries · ${r.visuals} visual bindings · ${r.identities} identities · ${r.source}. Keep this output open until the test finishes. ${r.warning}`;
            probe($(".lt-run-probe"), r.probe);
        }
        if (r.running || r.report) {
            const m = r.metrics || {}, summary = r.report?.summary;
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
    }
    model.on("change:reply", receive);
    refresh();
    if (model.get("reply")?.running) {
        form.hidden = true;
        change.disabled = true;
        $(".lt-monitor").hidden = false;
        send("poll");
    }
    return () => {
        clearTimeout(timer);
        model.off("change:reply", receive);
        model.off("change:highlights", receiveHighlights);
        model.off("change:dark_mode", applyTheme);
    };
}

export default { render };

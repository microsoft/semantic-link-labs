// Workspace Monitoring query picker shared by interactive tools.
// See sempy_labs._workspace_monitoring_ui for the host contract.
function sllsCreateWorkspaceMonitoring(options = {}) {
    const ICON = {
        search: `__SLLS_ICON_SEARCH__`, activity: `__SLLS_ICON_ACTIVITY__`,
        info: `__SLLS_ICON_INFO__`, link: `__SLLS_ICON_EXTERNAL_LINK__`,
        ok: `__SLLS_ICON_CHECK_CIRCLE__`, failed: `__SLLS_ICON_ERROR_CIRCLE__`,
    };
    const DOCS = "https://learn.microsoft.com/fabric/fundamentals/enable-workspace-monitoring";
    const RANGES = [["15m", "Last 15 minutes"], ["1h", "Last hour"], ["4h", "Last 4 hours"], ["12h", "Last 12 hours"],
        ["1d", "Last 24 hours"], ["3d", "Last 3 days"], ["7d", "Last 7 days"], ["30d", "Last 30 days"]];
    const el = document.createElement("div");
    el.className = "slls-wm";
    el.innerHTML = `
        <div class="slls-wm-bar">
            <label class="slls-wm-field">Range<select data-wm="range" aria-label="Time range">
                ${RANGES.map(([value, label]) => `<option value="${value}">${label}</option>`).join("")}</select></label>
            <label class="slls-wm-field">Top<input type="number" data-wm="top" min="1" max="200" step="1" aria-label="Number of queries"></label>
            <label class="slls-wm-switch"><input type="checkbox" role="switch" class="slls-switch" data-wm="grouped">
                <span>Group identical queries</span></label>
            <button type="button" class="slls-wm-load" data-wm="load"
                title="Read the slowest queries in the range from workspace monitoring">${ICON.activity}<span>Collect queries</span></button>
        </div>
        <div class="slls-wm-tools" hidden>
            <label class="slls-wm-search">${ICON.search}<input type="search" data-wm="search"
                placeholder="Search queries, users, reports or status" aria-label="Search monitoring queries"></label>
            <span class="slls-wm-count" role="status"></span>
            <span class="slls-wm-actions"></span>
        </div>
        <div class="slls-wm-body"></div>`;
    const part = key => el.querySelector(`[data-wm="${key}"]`);
    const body = el.querySelector(".slls-wm-body");
    part("range").value = options.range || "1d";
    part("top").value = options.top || 50;
    part("grouped").checked = options.grouped !== false;
    // Keep the picker's own inputs from reaching host form handlers.
    for (const type of ["input", "change"]) el.addEventListener(type, e => e.stopPropagation());

    let result = null, selected = new Set(), sort = null, visible = [];
    const widths = new Map();
    const actions = (options.actions || []).map(action => {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "slls-wm-action";
        btn.innerHTML = action.icon || "";
        btn.append(action.label);
        if (action.title) btn.title = action.title;
        btn.onclick = () => action.onClick(selectedRows());
        el.querySelector(".slls-wm-actions").appendChild(btn);
        return btn;
    });

    function params() {
        const top = Math.min(200, Math.max(1, Math.round(+part("top").value || 50)));
        part("top").value = top;
        return { range: part("range").value, top, grouped: part("grouped").checked };
    }
    function load() {
        options.onLoad?.(params());
    }
    // Queries are only collected when the user asks, never on option changes.
    part("load").onclick = load;
    part("search").addEventListener("input", render);

    const escapeHtml = text => text.replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
    function colorize(text, spans) {
        let html = "", at = 0;
        for (const span of spans || []) {
            if (text.substr(at, span.text.length) !== span.text) break;
            const piece = escapeHtml(span.text);
            html += span.kind ? `<span class="slls-wm-tk-${span.kind}">${piece}</span>` : piece;
            at += span.text.length;
        }
        return html + escapeHtml(text.slice(at));
    }
    function columns() {
        const grouped = result?.grouped;
        return [
            { key: "query", label: "Query", width: 360 },
            { key: "failures", label: "Status", status: true, width: 112,
                title: grouped ? "Whether any run of the query failed" : "Whether the query succeeded" },
            ...(grouped ? [{ key: "executions", label: "Runs", num: true, width: 64, title: "Runs in the selected range" }] : []),
            { key: "durationMs", label: grouped ? "Max (ms)" : "Duration (ms)", num: true, width: grouped ? 86 : 108 },
            ...(grouped ? [{ key: "avgMs", label: "Avg (ms)", num: true, width: 86 }] : []),
            { key: "cpuMs", label: "CPU (ms)", num: true, width: 86, title: grouped ? "CPU time of the slowest run" : "" },
            { key: "timestamp", label: grouped ? "Last run" : "Time", time: true, width: 160 },
            { key: "user", label: "User", width: 170, title: grouped ? "User of the slowest run" : "" },
            { key: "report", label: "Report", width: 150 },
        ];
    }
    const value = (row, key) => key === "report" ? row.report || row.reportId : row[key];
    function status(row) {
        const failed = row.failures || 0;
        if (!failed) return { failed: false, label: "Succeeded", title: "" };
        if (!result.grouped) return { failed: true, label: "Failed", title: "" };
        return {
            failed: true, label: `${failed.toLocaleString()} failed`,
            title: row.executions ? `${failed.toLocaleString()} of ${Math.round(row.executions).toLocaleString()} runs failed` : "",
        };
    }
    function display(row, column) {
        const v = value(row, column.key);
        if (v == null || v === "") return "";
        if (column.num) return Math.round(v).toLocaleString();
        if (column.time) {
            const date = new Date(v);
            return Number.isNaN(date.getTime()) ? String(v) : date.toLocaleString();
        }
        return String(v);
    }
    function shown() {
        const rows = result?.rows || [];
        const term = part("search").value.trim().toLowerCase();
        let indexes = rows.map((_, i) => i);
        if (term) indexes = indexes.filter(i => ["query", "user", "report", "reportId"]
            .some(key => String(rows[i][key] || "").toLowerCase().includes(term))
            || status(rows[i]).label.toLowerCase().includes(term));
        if (sort) {
            const column = columns().find(c => c.key === sort.key);
            if (!column) return indexes;
            const key = i => {
                const v = value(rows[i], sort.key);
                if (column.time) return Date.parse(v) || -Infinity;
                return column.num || column.status ? (v ?? -Infinity) : String(v || "").toLowerCase();
            };
            indexes.sort((a, b) => {
                const x = key(a), y = key(b);
                return sort.dir * (x === y ? 0 : x < y ? -1 : 1);
            });
        }
        return indexes;
    }
    function selectedRows() {
        return [...selected].sort((a, b) => a - b).map(i => result.rows[i]);
    }
    function hint(icon, title, text, link) {
        const box = document.createElement("div");
        box.className = "slls-wm-empty";
        box.innerHTML = icon;
        const strong = document.createElement("strong");
        strong.textContent = title;
        const span = document.createElement("span");
        span.textContent = text;
        box.append(strong, span);
        if (link) {
            const a = document.createElement("a");
            a.href = DOCS;
            a.target = "_blank";
            a.rel = "noopener noreferrer";
            a.innerHTML = `How to enable workspace monitoring${ICON.link}`;
            box.appendChild(a);
        }
        body.replaceChildren(box);
    }
    function sync() {
        const total = result?.rows.length || 0;
        for (const tr of body.querySelectorAll("tbody tr")) {
            const on = selected.has(+tr.dataset.index);
            tr.classList.toggle("slls-wm-picked", on);
            tr.querySelector("input").checked = on;
        }
        const all = body.querySelector("thead input");
        if (all) {
            const picked = visible.filter(i => selected.has(i)).length;
            all.checked = visible.length > 0 && picked === visible.length;
            all.indeterminate = picked > 0 && picked < visible.length;
        }
        const filtered = visible.length < total ? ` · ${visible.length} shown` : "";
        el.querySelector(".slls-wm-count").textContent = `${selected.size} of ${total} selected${filtered}`;
        actions.forEach(btn => btn.disabled = !selected.size);
        options.onChange?.(selectedRows());
    }
    function toggle(indexes, on) {
        indexes.forEach(i => on ? selected.add(i) : selected.delete(i));
        sync();
    }
    function render() {
        const rows = result?.rows || [];
        el.querySelector(".slls-wm-tools").hidden = !(result?.enabled && rows.length);
        visible = [];
        if (!result) {
            hint(ICON.activity, "Collect the queries captured for this model",
                "Choose a time range and how many queries to show, then select Collect queries. Workspace monitoring must be enabled on the model's workspace.");
        } else if (!result.enabled) {
            hint(ICON.info, "Workspace monitoring is not enabled",
                "This workspace has no monitoring database. Enable workspace monitoring in the workspace settings to capture query history.", true);
        } else if (!rows.length) {
            hint(ICON.info, "No queries found", "No DAX queries were captured for this model in the selected range.");
        } else {
            const previous = body.querySelector(".slls-wm-scroll");
            const scroll = previous ? [previous.scrollTop, previous.scrollLeft] : [0, 0];
            const cols = columns();
            visible = shown();
            const wrap = document.createElement("div");
            wrap.className = "slls-wm-scroll";
            const table = document.createElement("table");
            table.className = "slls-wm-table";
            const head = table.createTHead().insertRow();
            const pick = document.createElement("th");
            pick.dataset.columnWidth = "40";
            const all = document.createElement("input");
            all.type = "checkbox";
            all.setAttribute("aria-label", "Select all shown queries");
            all.onchange = () => toggle(visible, all.checked);
            pick.appendChild(all);
            head.appendChild(pick);
            for (const column of cols) {
                const th = document.createElement("th");
                th.textContent = column.label;
                th.dataset.columnWidth = String(column.width);
                if (column.title) th.title = column.title;
                if (column.num) th.className = "slls-wm-num";
                const first = column.num || column.time || column.status ? -1 : 1;
                th.setAttribute("aria-sort", sort?.key !== column.key ? "none" : sort.dir > 0 ? "ascending" : "descending");
                th.onclick = e => {
                    if (e.target.closest(".slls-column-resizer")) return;
                    // Default direction, then reversed, then the query order.
                    sort = sort?.key !== column.key ? { key: column.key, dir: first }
                        : sort.dir === first ? { key: column.key, dir: -first } : null;
                    render();
                };
                head.appendChild(th);
            }
            const tbody = table.createTBody();
            for (const index of visible) {
                const row = rows[index], tr = tbody.insertRow();
                tr.dataset.index = String(index);
                const box = document.createElement("input");
                box.type = "checkbox";
                box.setAttribute("aria-label", "Select query");
                box.onchange = () => toggle([index], box.checked);
                tr.insertCell().appendChild(box);
                for (const column of cols) {
                    const td = tr.insertCell();
                    if (column.key === "query") {
                        const pre = document.createElement("pre");
                        pre.className = "slls-wm-query";
                        pre.innerHTML = colorize(row.query, row.tokens);
                        td.appendChild(pre);
                        continue;
                    }
                    if (column.status) {
                        const info = status(row), pill = document.createElement("span");
                        pill.className = `slls-wm-status ${info.failed ? "slls-wm-failed" : "slls-wm-ok"}`;
                        pill.innerHTML = info.failed ? ICON.failed : ICON.ok;
                        pill.append(info.label);
                        if (info.title) pill.title = info.title;
                        td.appendChild(pill);
                        continue;
                    }
                    td.textContent = display(row, column);
                    if (column.num) td.className = "slls-wm-num";
                    if (column.key === "report" && (row.reportId || row.visualId)) {
                        td.title = [row.reportId && `Report ID: ${row.reportId}`, row.visualId && `Visual ID: ${row.visualId}`]
                            .filter(Boolean).join("\n");
                    }
                }
                tr.onclick = e => {
                    if (e.target === box || String(window.getSelection?.() || "")) return;
                    toggle([index], !selected.has(index));
                };
            }
            wrap.appendChild(table);
            body.replaceChildren(wrap);
            if (!visible.length) {
                const none = document.createElement("p");
                none.className = "slls-wm-none";
                none.textContent = "No queries match the search.";
                body.appendChild(none);
            }
            if (typeof sllsInstallColumnResizers === "function") {
                sllsInstallColumnResizers(table, { widths, key: result.grouped ? "grouped" : "runs" });
            }
            [wrap.scrollTop, wrap.scrollLeft] = scroll;
        }
        sync();
    }
    render();
    return {
        el,
        params,
        selected: selectedRows,
        get loaded() { return result !== null; },
        setLoading(flag) {
            const button = part("load");
            button.classList.toggle("slls-wm-loading", !!flag);
            button.disabled = !!flag;
            button.querySelector("span").textContent = flag ? "Collecting…" : "Collect queries";
        },
        // Payload of sempy_labs._workspace_monitoring_ui.read_monitoring_queries.
        setResult(next) {
            result = next ? { ...next, rows: next.rows || [] } : null;
            selected = new Set();
            sort = null;
            if (next) {
                part("range").value = next.range || part("range").value;
                part("grouped").checked = !!next.grouped;
            }
            render();
        },
        reset() { this.setResult(null); },
    };
}

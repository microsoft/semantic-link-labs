// Selectable query table shared by interactive tools (workspace monitoring,
// report capture, ...). See sempy_labs._query_picker_ui for the row format.
function sllsCreateQueryPicker(options = {}) {
    const ICON = {
        search: `__SLLS_ICON_SEARCH__`, link: `__SLLS_ICON_EXTERNAL_LINK__`,
        ok: `__SLLS_ICON_CHECK_CIRCLE__`, failed: `__SLLS_ICON_ERROR_CIRCLE__`,
    };
    const el = document.createElement("div");
    el.className = "slls-qp";
    el.innerHTML = `
        <div class="slls-qp-tools" hidden>
            <label class="slls-qp-search">${ICON.search}<input type="search" data-qp="search"
                placeholder="${options.searchPlaceholder || "Search queries, users, reports or status"}"
                aria-label="Search queries"></label>
            <span class="slls-qp-count" role="status"></span>
            <span class="slls-qp-actions"></span>
        </div>
        <div class="slls-qp-body"></div>`;
    const body = el.querySelector(".slls-qp-body"), search = el.querySelector('[data-qp="search"]');
    // Keep the picker's own inputs from reaching host form handlers.
    for (const type of ["input", "change"]) el.addEventListener(type, e => e.stopPropagation());

    let rows = [], grouped = true, selected = new Set(), sort = null, visible = [];
    const widths = new Map();
    const actions = (options.actions || []).map(action => {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "slls-qp-action";
        btn.innerHTML = action.icon || "";
        btn.append(action.label);
        if (action.title) btn.title = action.title;
        btn.onclick = () => action.onClick(selectedRows());
        el.querySelector(".slls-qp-actions").appendChild(btn);
        return btn;
    });
    search.addEventListener("input", render);

    const escapeHtml = text => text.replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
    function colorize(text, spans) {
        let html = "", at = 0;
        for (const span of spans || []) {
            if (text.substr(at, span.text.length) !== span.text) break;
            const piece = escapeHtml(span.text);
            html += span.kind ? `<span class="slls-qp-tk-${span.kind}">${piece}</span>` : piece;
            at += span.text.length;
        }
        return html + escapeHtml(text.slice(at));
    }
    const value = (row, key) => key === "report" ? row.report || row.reportId : row[key];
    // Optional columns are shown only when some row has a value for them.
    function columns() {
        const has = key => rows.some(row => { const v = value(row, key); return v != null && v !== ""; });
        return [
            { key: "query", label: "Query", width: 360 },
            { key: "failures", label: "Status", status: true, width: 112,
                title: grouped ? "Whether any run of the query failed" : "Whether the query succeeded" },
            { key: "executions", label: "Runs", num: true, width: 64, title: "Runs of the query" },
            { key: "durationMs", label: grouped ? "Max (ms)" : "Duration (ms)", num: true, width: grouped ? 86 : 108 },
            { key: "avgMs", label: "Avg (ms)", num: true, width: 86 },
            { key: "cpuMs", label: "CPU (ms)", num: true, width: 86, title: grouped ? "CPU time of the slowest run" : "" },
            { key: "timestamp", label: grouped ? "Last run" : "Time", time: true, width: 160 },
            { key: "user", label: "User", width: 170, title: grouped ? "User of the slowest run" : "" },
            { key: "report", label: "Report", width: 150 },
        ].filter(column => column.key === "query" || has(column.key));
    }
    function status(row) {
        const failed = row.failures || 0;
        if (!failed) return { failed: false, label: "Succeeded", title: "" };
        if (!grouped) return { failed: true, label: "Failed", title: "" };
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
        const term = search.value.trim().toLowerCase();
        let indexes = rows.map((_, i) => i);
        if (term) indexes = indexes.filter(i => ["query", "user", "report", "reportId"]
            .some(key => String(rows[i][key] || "").toLowerCase().includes(term))
            || (rows[i].failures != null && status(rows[i]).label.toLowerCase().includes(term)));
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
        return [...selected].sort((a, b) => a - b).map(i => rows[i]);
    }
    function sync() {
        for (const tr of body.querySelectorAll("tbody tr")) {
            const on = selected.has(+tr.dataset.index);
            tr.classList.toggle("slls-qp-picked", on);
            tr.querySelector("input").checked = on;
        }
        const all = body.querySelector("thead input");
        if (all) {
            const picked = visible.filter(i => selected.has(i)).length;
            all.checked = visible.length > 0 && picked === visible.length;
            all.indeterminate = picked > 0 && picked < visible.length;
        }
        const filtered = visible.length < rows.length ? ` · ${visible.length} shown` : "";
        el.querySelector(".slls-qp-count").textContent = `${selected.size} of ${rows.length} selected${filtered}`;
        actions.forEach(btn => btn.disabled = !selected.size);
        options.onChange?.(selectedRows());
    }
    function toggle(indexes, on) {
        indexes.forEach(i => on ? selected.add(i) : selected.delete(i));
        sync();
    }
    function render() {
        el.querySelector(".slls-qp-tools").hidden = !rows.length;
        visible = [];
        if (!rows.length) return sync();
        const previous = body.querySelector(".slls-qp-scroll");
        const scroll = previous ? [previous.scrollTop, previous.scrollLeft] : [0, 0];
        const cols = columns();
        visible = shown();
        const wrap = document.createElement("div");
        wrap.className = "slls-qp-scroll";
        const table = document.createElement("table");
        table.className = "slls-qp-table";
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
            if (column.num) th.className = "slls-qp-num";
            const first = column.num || column.time || column.status ? -1 : 1;
            th.setAttribute("aria-sort", sort?.key !== column.key ? "none" : sort.dir > 0 ? "ascending" : "descending");
            th.onclick = e => {
                if (e.target.closest(".slls-column-resizer")) return;
                // Default direction, then reversed, then the original order.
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
                    pre.className = "slls-qp-query";
                    pre.innerHTML = colorize(row.query, row.tokens);
                    td.appendChild(pre);
                    continue;
                }
                if (column.status) {
                    if (row.failures == null) continue;
                    const info = status(row), pill = document.createElement("span");
                    pill.className = `slls-qp-status ${info.failed ? "slls-qp-failed" : "slls-qp-ok"}`;
                    pill.innerHTML = info.failed ? ICON.failed : ICON.ok;
                    pill.append(info.label);
                    if (info.title) pill.title = info.title;
                    td.appendChild(pill);
                    continue;
                }
                td.textContent = display(row, column);
                if (column.num) td.className = "slls-qp-num";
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
            none.className = "slls-qp-none";
            none.textContent = "No queries match the search.";
            body.appendChild(none);
        }
        if (typeof sllsInstallColumnResizers === "function") {
            sllsInstallColumnResizers(table, { widths, key: cols.map(c => c.key).join() });
        }
        [wrap.scrollTop, wrap.scrollLeft] = scroll;
        sync();
    }
    function hint({ icon = "", title = "", text = "", link = null } = {}) {
        const box = document.createElement("div");
        box.className = "slls-qp-empty";
        box.innerHTML = icon;
        const strong = document.createElement("strong");
        strong.textContent = title;
        const span = document.createElement("span");
        span.textContent = text;
        box.append(strong, span);
        if (link) {
            const a = document.createElement("a");
            a.href = link.href;
            a.target = "_blank";
            a.rel = "noopener noreferrer";
            a.innerHTML = ICON.link;
            a.prepend(link.label);
            box.appendChild(a);
        }
        body.replaceChildren(box);
    }
    return {
        el,
        selected: selectedRows,
        // Rows to pick from; `select: true` selects all of them.
        setRows(next, { grouped: isGrouped = true, select = false } = {}) {
            rows = next || [];
            grouped = isGrouped;
            selected = new Set(select ? rows.map((_, i) => i) : []);
            sort = null;
            render();
        },
        // A message shown instead of the table (clears the rows).
        setHint(message) {
            rows = [];
            selected = new Set();
            sort = null;
            render();
            hint(message);
        },
    };
}

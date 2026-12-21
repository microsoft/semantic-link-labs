// Workspace Monitoring query picker shared by interactive tools: collection
// controls on top of sllsCreateQueryPicker. See sempy_labs._workspace_monitoring_ui.
function sllsCreateWorkspaceMonitoring(options = {}) {
    const ICON = { activity: `__SLLS_ICON_ACTIVITY__`, info: `__SLLS_ICON_INFO__` };
    const DOCS = "https://learn.microsoft.com/fabric/fundamentals/enable-workspace-monitoring";
    const RANGES = [["15m", "Last 15 minutes"], ["1h", "Last hour"], ["4h", "Last 4 hours"], ["12h", "Last 12 hours"],
        ["1d", "Last 24 hours"], ["3d", "Last 3 days"], ["7d", "Last 7 days"], ["30d", "Last 30 days"]];
    const el = document.createElement("div");
    el.className = "slls-wm";
    el.innerHTML = `
        <div class="slls-wm-bar">
            <label class="slls-wm-field" title="Only queries that finished in this period are listed.">Range<select data-wm="range" aria-label="Time range">
                ${RANGES.map(([value, label]) => `<option value="${value}">${label}</option>`).join("")}</select></label>
            <label class="slls-wm-field" title="How many queries to list, slowest first (up to 200).">Top<input type="number" data-wm="top" min="1" max="200" step="1" aria-label="Number of queries"></label>
            <label class="slls-wm-switch" title="Fold repeated runs of the same query into one row with its run count, failures and average duration. Turn off to list every run separately."><input type="checkbox" role="switch" class="slls-switch" data-wm="grouped">
                <span>Group identical queries</span></label>
            <button type="button" class="slls-wm-load" data-wm="load"
                title="Read the slowest queries in the range from workspace monitoring">${ICON.activity}<span>Collect queries</span></button>
        </div>`;
    const part = key => el.querySelector(`[data-wm="${key}"]`);
    part("range").value = options.range || "1d";
    part("top").value = options.top || 50;
    part("grouped").checked = options.grouped !== false;
    // Keep the picker's own inputs from reaching host form handlers.
    for (const type of ["input", "change"]) el.addEventListener(type, e => e.stopPropagation());
    const picker = sllsCreateQueryPicker({ actions: options.actions, onChange: options.onChange });
    el.appendChild(picker.el);
    let result = null;

    function params() {
        const top = Math.min(200, Math.max(1, Math.round(+part("top").value || 50)));
        part("top").value = top;
        return { range: part("range").value, top, grouped: part("grouped").checked };
    }
    // Queries are only collected when the user asks, never on option changes.
    part("load").onclick = () => options.onLoad?.(params());

    function render() {
        if (!result) {
            picker.setHint({
                icon: ICON.activity, title: "Collect the queries captured for this model",
                text: "Choose a time range and how many queries to show, then select Collect queries. "
                    + "Workspace monitoring must be enabled on the model's workspace.",
            });
        } else if (!result.enabled) {
            picker.setHint({
                icon: ICON.info, title: "Workspace monitoring is not enabled",
                text: "This workspace has no monitoring database. Enable workspace monitoring in the workspace settings to capture query history.",
                link: { href: DOCS, label: "How to enable workspace monitoring" },
            });
        } else if (!result.rows.length) {
            picker.setHint({ icon: ICON.info, title: "No queries found", text: "No DAX queries were captured for this model in the selected range." });
        } else picker.setRows(result.rows, { grouped: result.grouped });
    }
    render();
    return {
        el,
        params,
        selected: picker.selected,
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
            if (next) {
                part("range").value = next.range || part("range").value;
                part("grouped").checked = !!next.grouped;
            }
            render();
        },
        reset() { this.setResult(null); },
    };
}

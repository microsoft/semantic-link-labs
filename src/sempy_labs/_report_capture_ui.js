// Report query capture shared by interactive tools: embeds the chosen reports in
// a hidden frame, cycles their pages and lets the kernel collect the DAX queries
// they send (as in the DAX Perf Optimizer). See sempy_labs._report_capture_ui.
function sllsCreateReportCapture(options = {}) {
    const ICON = { camera: `__SLLS_ICON_CAMERA__`, report: `__SLLS_ICON_REPORT__`, info: `__SLLS_ICON_INFO__`, stop: `__SLLS_ICON_STOP__` };
    const el = document.createElement("div");
    el.className = "slls-rc";
    el.innerHTML = `
        <div class="slls-rc-bar">
            <div class="slls-rc-reports" title="Reports bound to this semantic model, from any workspace. Select one or more."></div>
            <button type="button" class="slls-rc-capture" data-rc="capture"
                title="Open the selected reports out of sight, view every page and collect the DAX queries their visuals send">
                ${ICON.camera}<span>Capture queries</span></button>
            <button type="button" class="slls-rc-cancel" data-rc="cancel" title="Stop capturing" hidden>${ICON.stop}<span>Stop</span></button>
        </div>
        <p class="slls-rc-progress" role="status" hidden></p>`;
    const part = key => el.querySelector(`[data-rc="${key}"]`);
    for (const type of ["input", "change"]) el.addEventListener(type, e => e.stopPropagation());
    let reports = [], loaded = false, busy = false, cancelled = false, captured = false;
    const select = createMultiSelect({
        placeholder: "Select reports", ariaLabel: "Reports", emptyLabel: "No reports use this semantic model",
        onChange: () => sync(),
    });
    el.querySelector(".slls-rc-reports").appendChild(select.el);
    const picker = sllsCreateQueryPicker({ actions: options.actions, onChange: options.onChange, searchPlaceholder: "Search queries or reports" });
    el.appendChild(picker.el);
    // The Power BI client runs in its own frame so its globals can't clash with the host page.
    const frame = document.createElement("iframe");
    frame.className = "slls-rc-host";
    frame.setAttribute("aria-hidden", "true");
    frame.setAttribute("tabindex", "-1");
    frame.title = "Report query capture";
    el.appendChild(frame);

    function progress(text) {
        const line = el.querySelector(".slls-rc-progress");
        line.hidden = !text;
        line.textContent = text || "";
    }
    function sync() {
        select.setDisabled(busy || !reports.length);
        part("capture").disabled = busy || !select.values.length;
        part("capture").hidden = busy;
        part("cancel").hidden = !busy;
        part("cancel").disabled = cancelled;
    }
    function hint() {
        if (captured) return;
        picker.setHint(!loaded ? { icon: ICON.report, title: "Loading reports…", text: "" }
            : reports.length ? {
                icon: ICON.camera, title: "Capture the queries a report sends",
                text: "Select one or more reports that use this semantic model, then select Capture queries. "
                    + "Each report is opened out of sight and every page is viewed, so its visuals send their DAX queries.",
            } : {
                icon: ICON.info, title: "No reports use this semantic model",
                text: "Create a report on this model, or choose another source.",
            });
    }
    part("capture").onclick = () => {
        if (!select.values.length || busy) return;
        busy = true;
        cancelled = false;
        captured = false;
        progress("Starting the trace…");
        picker.setHint({
            icon: ICON.camera, title: "Capturing queries…",
            text: "Keep this output open while the reports are viewed. The queries appear here when every page has been viewed.",
        });
        sync();
        options.onStart?.(select.values);
    };
    part("cancel").onclick = () => {
        // A capture that's still starting unwinds once the kernel's payload arrives.
        cancelled = true;
        progress("Stopping…");
        sync();
    };

    let clientPromise = null, running = false;
    function frameContext() {
        const win = frame.contentWindow, doc = frame.contentDocument;
        if (!win || !doc) return null;
        let host = doc.getElementById("report-capture-host");
        if (!host) {
            for (const node of [doc.documentElement, doc.body]) {
                node.style.width = "100%";
                node.style.height = "100%";
            }
            doc.body.style.margin = "0";
            host = doc.createElement("div");
            host.id = "report-capture-host";
            host.style.width = "100%";
            host.style.height = "100%";
            doc.body.appendChild(host);
        }
        return { win, doc, host };
    }
    function resolveClient(context) {
        const client = context.win["powerbi-client"];
        const models = client?.models;
        if (!models) return null;
        let powerbi = context.win.powerbi;
        if (client?.service?.Service && client?.factories) {
            powerbi = new client.service.Service(client.factories.hpmFactory, client.factories.wpmpFactory, client.factories.routerFactory);
        }
        return powerbi?.embed && powerbi?.reset ? { models, powerbi, host: context.host } : null;
    }
    function powerBiClient() {
        if (clientPromise) return clientPromise;
        clientPromise = new Promise((resolve, reject) => {
            const context = frameContext();
            if (!context) return reject(new Error("The report capture frame is unavailable"));
            const ready = resolveClient(context);
            if (ready) return resolve(ready);
            context.doc.querySelector('script[data-slls-powerbi-client="true"]')?.remove();
            const script = context.doc.createElement("script");
            script.dataset.sllsPowerbiClient = "true";
            script.src = "https://cdn.jsdelivr.net/npm/powerbi-client@2.23.1/dist/powerbi.min.js";
            script.async = true;
            script.onload = () => {
                const client = resolveClient(context);
                client ? resolve(client) : reject(new Error("The Power BI client did not initialize correctly"));
            };
            script.onerror = () => {
                script.remove();
                reject(new Error("Failed to load the Power BI client"));
            };
            context.doc.head.appendChild(script);
        }).catch(error => {
            clientPromise = null;
            throw error;
        });
        return clientPromise;
    }
    // Views each page in turn: the next page opens 1.8s after a page renders
    // (30s at most per page, 2 minutes per report) or as soon as capture stops.
    async function cyclePages(embedUrl, accessToken) {
        const { models, powerbi, host } = await powerBiClient();
        powerbi.reset(host);
        const report = powerbi.embed(host, {
            type: "report", tokenType: models.TokenType.Embed, accessToken, embedUrl,
            permissions: models.Permissions.Read, viewMode: models.ViewMode.View,
            settings: { panes: { filters: { visible: false }, pageNavigation: { visible: false } } },
        });
        await new Promise(resolve => {
            let pages = [], index = 0, started = false, done = false, pageTimer = 0;
            const finishReport = () => {
                if (done) return;
                done = true;
                window.clearTimeout(pageTimer);
                window.clearTimeout(overallTimer);
                window.clearInterval(stopWatch);
                resolve();
            };
            const overallTimer = window.setTimeout(finishReport, 120000);
            const stopWatch = window.setInterval(() => { if (cancelled) finishReport(); }, 200);
            const activateNext = () => {
                if (done) return;
                if (index >= pages.length) return finishReport();
                const page = pages[index++];
                progress(`${current} · page ${index} of ${pages.length}`);
                window.clearTimeout(pageTimer);
                pageTimer = window.setTimeout(activateNext, 30000);
                Promise.resolve(page.setActive()).catch(activateNext);
            };
            report.on("loaded", () => {
                report.getPages().then(value => {
                    pages = value;
                    started = true;
                    activateNext();
                }).catch(finishReport);
            });
            report.on("rendered", () => {
                if (!started || done) return;
                window.clearTimeout(pageTimer);
                pageTimer = window.setTimeout(activateNext, 1800);
            });
            report.on("error", finishReport);
        });
        powerbi.reset(host);
    }
    let current = "";
    function finish(error, stopped) {
        running = false;
        progress(stopped ? "Collecting the queries captured so far…" : "Collecting captured queries…");
        options.onFinish?.({ error, cancelled: stopped });
    }
    sync();
    hint();
    return {
        el,
        selected: picker.selected,
        // [{ id, name, workspace }] from list_capture_reports.
        setReports(next) {
            reports = next || [];
            loaded = true;
            const many = new Set(reports.map(r => r.workspace)).size > 1;
            select.setOptions(reports.map(r => ({ value: r.id, label: many && r.workspace ? `${r.name} · ${r.workspace}` : r.name })),
                select.values.filter(id => reports.some(r => r.id === id)));
            sync();
            hint();
        },
        get loaded() { return loaded; },
        get busy() { return busy; },
        // Payload of ReportQueryCapture.start: cycles each report, then checkpoints it.
        async capture(payload) {
            if (cancelled) return finish("", true);
            running = true;
            let error = "";
            try {
                const list = payload.reports || [];
                for (let i = 0; i < list.length && !cancelled; i++) {
                    current = `${list[i].name} (${i + 1} of ${list.length})`;
                    progress(`Opening ${current}…`);
                    await cyclePages(list[i].embedUrl, payload.token);
                    progress(`Collecting queries from ${current}…`);
                    await options.onCheckpoint?.(list[i], i);
                }
            } catch (failure) {
                error = failure?.message || String(failure);
            }
            finish(error, cancelled);
        },
        // Captured rows (ReportQueryCapture.finish); all are selected.
        setResult(rows) {
            busy = false;
            cancelled = false;
            captured = true;
            progress("");
            picker.setRows(rows || [], { grouped: true, select: true });
            if (!rows?.length) {
                picker.setHint({
                    icon: ICON.info, title: "No queries were captured",
                    text: "The selected reports may have no data visuals, or their visuals didn't send any queries.",
                });
            }
            sync();
        },
        // The kernel couldn't start or finish the capture.
        fail() {
            busy = false;
            cancelled = false;
            running = false;
            progress("");
            sync();
            hint();
        },
        reset() {
            reports = [];
            loaded = false;
            captured = false;
            busy = false;
            select.setOptions([], []);
            progress("");
            sync();
            hint();
        },
    };
}

"""Live suite wiring: opt-in gate, one test per test-kit case, and a per-area summary.

    set PV2FAB_LIVE=1
    pytest -s tests/purview_to_fabric/live --pv2fab-manifest <kit>/.state/<config>/manifest.json

Without ``PV2FAB_LIVE=1`` every live test is skipped, so CI collects and skips them.
"""

import json
import os
import time

import pytest

_RESULTS = []


def pytest_addoption(parser):
    parser.addoption(
        "--pv2fab-manifest",
        default=None,
        help="Test-kit manifest for the live Purview to Fabric suite.",
    )
    parser.addoption(
        "--pv2fab-area",
        default=None,
        help="Only run live cases of these areas, comma-separated (e.g. standard,revert).",
    )
    parser.addoption(
        "--pv2fab-skip-passed",
        default=None,
        help="Comma-separated progress.jsonl files; cases that passed there are not rerun.",
    )


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "live: runs against a real Fabric and Purview tenant (PV2FAB_LIVE=1)"
    )


def _enabled():
    return os.environ.get("PV2FAB_LIVE") == "1"


def _live_config(config):
    from tests.purview_to_fabric.live.harness import LiveConfig

    return LiveConfig.load(config.getoption("--pv2fab-manifest", None))


def pytest_generate_tests(metafunc):
    if "live_case" not in metafunc.fixturenames:
        return
    if not _enabled():
        metafunc.parametrize("live_case", [None], ids=["live-disabled"])
        return
    live = _live_config(metafunc.config)
    area = metafunc.config.getoption("--pv2fab-area", None) or os.environ.get(
        "PV2FAB_LIVE_AREA"
    )
    cases = [
        c
        for c in live.cases()
        if area is None or c["area"] in {a.strip() for a in area.split(",")}
    ]
    passed = _passed(metafunc.config.getoption("--pv2fab-skip-passed", None))
    # A state chain runs as a whole: its later cases undo what earlier ones left in place.
    rerun_states = {
        c["spec"].get("state")
        for c in cases
        if c["spec"].get("state") and (c["area"], c["case"]) not in passed
    }
    cases = [
        c
        for c in cases
        if (c["area"], c["case"]) not in passed
        or c["spec"].get("state") in rerun_states
    ]
    metafunc.parametrize(
        "live_case", cases, ids=[f"{c['area']}::{c['case']}" for c in cases]
    )


def _passed(files):
    """Cases whose latest recorded run passed.

    Records are ordered by ``finished_at``; older records without it take their
    file's modification time and line order.
    """

    paths = [p.strip() for p in (files or "").split(",") if p.strip()]
    records = []
    for path in (p for p in paths if os.path.exists(p)):
        written = os.path.getmtime(path)
        with open(path, encoding="utf-8") as handle:
            for line_no, line in enumerate(handle):
                record = json.loads(line)
                records.append(
                    ((record.get("finished_at") or written, line_no), record)
                )
    latest = {}
    for _, record in sorted(records, key=lambda entry: entry[0]):
        latest[(record["area"], record["case"])] = not record.get(
            "failures"
        ) and not record.get("error")
    return {case for case, ok in latest.items() if ok}


@pytest.fixture(scope="session")
def live_config(request):
    if not _enabled():
        pytest.skip(
            "Live suite: set PV2FAB_LIVE=1 and --pv2fab-manifest (or PV2FAB_LIVE_MANIFEST)."
        )
    return _live_config(request.config)


@pytest.fixture(scope="session")
def live_run(live_config):
    from tests.purview_to_fabric.live.runner import LiveRun

    run = LiveRun(live_config)
    run.start()
    yield run
    # Undo anything a state's last case left in place, and record that it was undone.
    _RESULTS.extend(run.finish())


@pytest.fixture
def live_results():
    return _RESULTS


def pytest_sessionfinish(session, exitstatus):
    if not _RESULTS:
        return
    folder = os.environ.get("PV2FAB_LIVE_REPORT") or os.path.join(
        os.getcwd(), "pv2fab-live-report"
    )
    os.makedirs(folder, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    with open(
        os.path.join(folder, f"live-{stamp}.json"), "w", encoding="utf-8"
    ) as handle:
        json.dump(_RESULTS, handle, indent=1, default=str)
    lines = [
        "# Purview to Fabric live run",
        "",
        "| Area | Cases | Passed | Failed | Writes |",
        "|---|---|---|---|---|",
    ]
    by_area = {}
    for r in _RESULTS:
        by_area.setdefault(r["area"], []).append(r)
    for area, results in by_area.items():
        failed = [r for r in results if r["failures"]]
        lines.append(
            f"| {area} | {len(results)} | {len(results) - len(failed)} | {len(failed)} | {sum(r.get('writes', 0) for r in results)} |"
        )
    lines += ["", "## Failures", ""]
    for r in _RESULTS:
        for failure in r["failures"]:
            lines.append(f"- `{r['area']}::{r['case']}` ({r['persona']}): {failure}")
    with open(
        os.path.join(folder, f"live-{stamp}.md"), "w", encoding="utf-8"
    ) as handle:
        handle.write("\n".join(lines) + "\n")

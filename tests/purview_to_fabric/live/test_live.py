"""One live test per test-kit case (``expected[area][case]``); see ``runner`` for the contract."""

import json
import os
import time
import traceback

import pytest

pytestmark = pytest.mark.live


def _progress(result):
    # One line per finished case, so a long run can be followed and triaged while it runs.
    folder = os.environ.get("PV2FAB_LIVE_REPORT") or os.path.join(
        os.getcwd(), "pv2fab-live-report"
    )
    os.makedirs(folder, exist_ok=True)
    result = dict(result, finished_at=round(time.time(), 1))
    with open(os.path.join(folder, "progress.jsonl"), "a", encoding="utf-8") as handle:
        handle.write(json.dumps(result, default=str) + "\n")


def test_live_case(live_case, live_run, live_results):
    from tests.purview_to_fabric.live import runner

    started = time.time()
    try:
        result = runner.run_case(
            live_run, live_case["area"], live_case["case"], live_case["spec"]
        )
    except Exception:
        _progress(
            {
                "area": live_case["area"],
                "case": live_case["case"],
                "error": traceback.format_exc()[-3000:],
                "seconds": round(time.time() - started),
            }
        )
        raise
    result["seconds"] = round(time.time() - started)
    live_results.append(result)
    _progress(result)
    assert not result["failures"], "\n".join(result["failures"])

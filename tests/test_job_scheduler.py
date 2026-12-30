from types import SimpleNamespace

import pytest

import sempy_labs._helper_functions as hf
import sempy_labs._job_scheduler as js

JOB_ID = "aaaaaaaa-1111-2222-3333-dddddddddddd"
JOB_URL = f"/v1/workspaces/w/items/i/jobs/instances/{JOB_ID}"
ACCEPTED = SimpleNamespace(
    status_code=202,
    headers={"Location": f"https://api.fabric.microsoft.com{JOB_URL}"},
)


def _job(status):
    return SimpleNamespace(json=lambda: {"id": JOB_ID, "status": status})


@pytest.fixture
def no_wait(monkeypatch):
    """Fails instead of waiting forever if polling goes on after the job ended."""
    sleeps = []

    def fake_sleep(seconds):
        sleeps.append(seconds)
        assert len(sleeps) < 5, "still polling after the job has ended"

    monkeypatch.setattr(hf.time, "sleep", fake_sleep)


@pytest.mark.parametrize("status", ["Completed", "Failed", "Cancelled", "Deduped"])
def test_lro_returns_when_job_ends(monkeypatch, no_wait, status):
    polls = iter(["NotStarted", "InProgress"])
    monkeypatch.setattr(hf, "_base_api", lambda **kw: _job(next(polls, status)))
    monkeypatch.setattr(js, "_base_api", lambda **kw: _job(status))

    df = hf.lro(None, ACCEPTED, job_scheduler=True)

    assert df["Status"].tolist() == [status]


@pytest.mark.parametrize(
    "status, message",
    [
        ("Cancelled", "has been cancelled"),
        ("Deduped", "was skipped"),
    ],
)
def test_cancel_item_job_instance_returns(
    monkeypatch, capsys, no_wait, status, message
):
    polls = iter(["NotStarted"])

    def fake_base_api(**kwargs):
        if kwargs.get("method") == "post":
            return ACCEPTED
        return _job(next(polls, status))

    monkeypatch.setattr(js, "_base_api", fake_base_api)
    monkeypatch.setattr(js, "resolve_workspace_id", lambda w: "w")
    monkeypatch.setattr(js, "resolve_item_name_and_id", lambda **kw: ("My Item", "i"))

    js.cancel_item_job_instance("My Item", JOB_ID, type="Notebook")

    assert message in capsys.readouterr().out

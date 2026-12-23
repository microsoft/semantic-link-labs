from types import SimpleNamespace

import pytest

import sempy_labs.data_agent._feedback as feedback

AGENT_URL = "/v1/workspaces/ws-id/dataAgents/agent-id"


def _record(feedback_id, submitted):
    return {
        "id": feedback_id,
        "submittedDateTime": submitted,
        "feedbackType": "Frown",
        "submitter": {
            "id": "user-id",
            "displayName": "Alex",
            "type": "User",
            "userDetails": {"userPrincipalName": "alex@example.com"},
        },
        "aiContext": {
            "prompt": "Q",
            "responseMessage": "A",
            "chatHistory": [{"user": "User", "message": "Q"}],
        },
        "hasAttachments": True,
    }


@pytest.fixture(autouse=True)
def _resolve_agent(monkeypatch):
    monkeypatch.setattr(
        feedback, "_resolve_data_agent", lambda *_args: ("Agent", AGENT_URL)
    )


def test_search_follows_continuation_with_post_and_no_body(monkeypatch):
    calls = []
    pages = [
        {
            "value": [_record("fb:1", "2026-07-15T14:32:10Z")],
            "continuationToken": "tok/+=",
        },
        {"value": [_record("fb:2", "2026-07-14T09:05:44.123Z")]},
    ]

    def fake_base_api(**kwargs):
        calls.append(kwargs)
        page = pages[len(calls) - 1]
        return SimpleNamespace(json=lambda: page)

    monkeypatch.setattr(feedback, "_base_api", fake_base_api)

    df = feedback.search_feedback(
        "Agent", feedback_types="Frown", channels=["Fabric"], page_size=10
    )

    assert calls[0]["request"] == f"{AGENT_URL}/feedback/search?beta=True&pageSize=10"
    assert calls[0]["method"] == "post"
    assert calls[0]["payload"]["filter"] == {
        "channels": ["Fabric"],
        "feedbackTypes": ["Frown"],
    }
    assert calls[1] == {
        "request": f"{AGENT_URL}/feedback/search?beta=True&continuationToken=tok%2F%2B%3D",
        "method": "post",
        "client": "fabric",
    }
    assert df["Feedback Id"].tolist() == ["fb:1", "fb:2"]
    assert df["Submitted Date Time"].notna().all()
    assert df["Submitter User Principal Name"].iloc[0] == "alex@example.com"


def test_get_feedback_includes_chat_history(monkeypatch):
    monkeypatch.setattr(
        feedback,
        "_base_api",
        lambda **_kwargs: SimpleNamespace(
            json=lambda: _record("fb:1", "2026-07-15T14:32:10Z")
        ),
    )

    df = feedback.get_feedback("Agent", "fb:1")

    assert df["Chat History"].iloc[0] == [{"user": "User", "message": "Q"}]
    assert bool(df["Has Attachments"].iloc[0]) is True


def test_download_requires_acknowledgement():
    with pytest.raises(ValueError, match="allow_download_without_sensitivity_label"):
        feedback.download_attachments("Agent", "fb:1")


def test_download_saves_zip_with_safe_name(monkeypatch, tmp_path):
    (tmp_path / "Files").mkdir()
    requests = []

    def fake_base_api(**kwargs):
        requests.append(kwargs["request"])
        return SimpleNamespace(
            content=b"zip-bytes",
            headers={
                "Content-Disposition": 'attachment; filename="feedback-fb:1-attachments.zip"'
            },
        )

    monkeypatch.setattr(feedback, "_base_api", fake_base_api)
    monkeypatch.setattr(
        feedback, "resolve_workspace_name_and_id", lambda _ws: ("WS", "ws-id")
    )
    monkeypatch.setattr(
        feedback, "resolve_lakehouse_name_and_id", lambda **_kwargs: ("LH", "lh-id")
    )
    monkeypatch.setattr(feedback, "_mount", lambda **_kwargs: str(tmp_path))

    path = feedback.download_attachments(
        "Agent", "fb:1", allow_download_without_sensitivity_label=True, language="fr"
    )

    assert requests == [
        f"{AGENT_URL}/feedback/fb:1/attachments?beta=True&allowDownloadWithoutSensitivityLabel=True&language=fr"
    ]
    assert path == "Files/feedback-fb_1-attachments.zip"
    assert (tmp_path / path).read_bytes() == b"zip-bytes"

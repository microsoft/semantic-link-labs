import base64
import json

import pytest

import sempy_labs.playbook._items as items

SECTIONS = ["Onboarding", "Onboarding/New Hires", "Research"]


@pytest.fixture
def api_calls(monkeypatch):
    calls = []
    monkeypatch.setattr(items, "resolve_workspace_id", lambda _ws: "ws-id")
    monkeypatch.setattr(items, "resolve_item_id", lambda **_kwargs: "pb-id")
    monkeypatch.setattr(
        items, "resolve_workspace_name_and_id", lambda _ws: ("WS", "ws-id")
    )
    monkeypatch.setattr(
        items, "resolve_item_name_and_id", lambda **_kwargs: ("PB", "pb-id")
    )

    def fake_base_api(**kwargs):
        calls.append(kwargs)
        payload = base64.b64encode(json.dumps({"sections": SECTIONS}).encode()).decode()
        return {
            "definition": {"parts": [{"path": "PlaybookV1.json", "payload": payload}]}
        }

    monkeypatch.setattr(items, "_base_api", fake_base_api)
    return calls


@pytest.mark.parametrize("definition", [SECTIONS, {"sections": SECTIONS}])
def test_update_definition_encodes_sections(api_calls, definition):
    items.update_playbook_definition("PB", definition)

    call = api_calls[0]
    assert call["request"] == "/v1/workspaces/ws-id/playbooks/pb-id/updateDefinition"
    part = call["payload"]["definition"]["parts"][0]
    assert call["payload"]["definition"]["format"] == "PlaybookV1"
    assert part["path"] == "PlaybookV1.json"
    assert json.loads(base64.b64decode(part["payload"])) == {"sections": SECTIONS}


def test_get_definition_round_trips_to_update(api_calls):
    definition = items.get_playbook_definition("PB")

    assert definition == {"sections": SECTIONS}
    items.update_playbook_definition("PB", definition)
    assert (
        api_calls[1]["payload"]["definition"]["parts"][0]["path"] == "PlaybookV1.json"
    )


@pytest.mark.parametrize("definition", ["Onboarding", {"parts": []}, [1, 2]])
def test_invalid_definition_raises(definition):
    with pytest.raises(ValueError, match="section paths"):
        items._playbook_definition_payload(definition)

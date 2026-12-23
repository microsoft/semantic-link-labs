from types import SimpleNamespace

import pytest

import sempy_labs.playbook._groups as groups

SECTIONS_URL = "/v1/workspaces/ws-id/playbooks/pb-id/sections"


@pytest.fixture
def api_calls(monkeypatch):
    calls = []
    responses = []
    monkeypatch.setattr(
        groups,
        "_resolve_playbook",
        lambda *_args: ("WS", "My Playbook", SECTIONS_URL),
    )

    def fake_base_api(**kwargs):
        calls.append(kwargs)
        body = responses.pop(0) if responses else {}
        return SimpleNamespace(status_code=201, json=lambda: body)

    monkeypatch.setattr(groups, "_base_api", fake_base_api)
    return calls, responses


def test_list_groups_encodes_path_and_follows_continuation(api_calls):
    calls, responses = api_calls
    responses.extend(
        [
            {
                "children": {
                    "value": [
                        {"type": "group", "path": "My Playbook/Sales/_context/Pricing"}
                    ],
                    "continuationToken": "tok",
                }
            },
            {
                "children": {
                    "value": [
                        {"type": "group", "path": "My Playbook/Sales/_context/Rates"}
                    ]
                }
            },
        ]
    )

    df = groups.list_groups("PB", section="/Sales/")

    assert (
        calls[0]["request"]
        == f"{SECTIONS_URL}/My%20Playbook/Sales/_context?resource=contextRoot"
    )
    assert calls[1]["request"].endswith("?resource=contextRoot&continuationToken=tok")
    assert df["Group Name"].tolist() == ["Pricing", "Rates"]


def test_get_group_lists_context_names(api_calls):
    calls, responses = api_calls
    responses.append(
        {
            "description": "Pricing group.",
            "children": {
                "value": [
                    {"type": "context", "path": "My Playbook/_context/Pricing/list.md"}
                ]
            },
        }
    )

    df = groups.get_group("PB", "Pricing")

    assert (
        calls[0]["request"]
        == f"{SECTIONS_URL}/My%20Playbook/_context/Pricing?resource=group"
    )
    assert df["Description"].iloc[0] == "Pricing group."
    assert df["Contexts"].iloc[0] == ["list.md"]


def test_rename_group_sends_encoded_source_header_without_body(api_calls):
    calls, _ = api_calls

    groups.create_or_update_group(
        "PB", "Rates & Fees", section="Sales", rename_from="Pricing"
    )

    call = calls[0]
    assert call["method"] == "put"
    assert (
        call["request"]
        == f"{SECTIONS_URL}/My%20Playbook/Sales/_context/Rates%20%26%20Fees?resource=group"
    )
    assert call["headers"] == {
        "x-ms-rename-source": "My%20Playbook/Sales/_context/Pricing"
    }
    assert call["payload"] is None


def test_create_group_sends_description(api_calls):
    calls, _ = api_calls

    groups.create_or_update_group("PB", "Pricing", description="Prices")

    assert calls[0]["headers"] is None
    assert calls[0]["payload"] == {"description": "Prices"}


def test_delete_group_recursive(api_calls):
    calls, _ = api_calls

    groups.delete_group("PB", "Pricing", section="Sales", recursive=True)

    assert calls[0]["method"] == "delete"
    assert (
        calls[0]["request"]
        == f"{SECTIONS_URL}/My%20Playbook/Sales/_context/Pricing?resource=group&recursive=true"
    )


@pytest.mark.parametrize("group", ["", "  ", "a/b"])
def test_invalid_group_name_raises(group):
    with pytest.raises(ValueError, match="group name"):
        groups.get_group("PB", group)

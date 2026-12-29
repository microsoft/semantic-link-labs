from types import SimpleNamespace

import pytest

import sempy_labs.playbook._user_preference as user_preference

WS_ID = "11111111-1111-1111-1111-111111111111"
PB_ID = "22222222-2222-2222-2222-222222222222"


@pytest.fixture
def api_calls(monkeypatch):
    calls = []

    def fake_base_api(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(json=lambda: {"active": False, "lockState": "Unlocked"})

    def no_lookup(**_kwargs):
        raise AssertionError("IDs must not be resolved through the workspace/item APIs")

    monkeypatch.setattr(user_preference, "_base_api", fake_base_api)
    monkeypatch.setattr(user_preference, "resolve_item_id", no_lookup)
    monkeypatch.setattr(user_preference, "resolve_workspace_id", no_lookup)
    return calls


def test_get_user_preference_uses_ids_without_lookups(api_calls):
    df = user_preference.get_user_preference(PB_ID, workspace=WS_ID)

    assert (
        api_calls[0]["request"]
        == f"/v1/workspaces/{WS_ID}/playbooks/{PB_ID}/userPreference"
    )
    assert df.to_dict("records") == [{"Active": False, "Lock State": "Unlocked"}]


def test_update_user_preference_patches_active(api_calls):
    user_preference.update_user_preference(PB_ID, active=False, workspace=WS_ID)

    assert api_calls[0]["method"] == "patch"
    assert api_calls[0]["payload"] == {"active": False}


def test_update_user_preference_rejects_non_bool():
    with pytest.raises(ValueError, match="active"):
        user_preference.update_user_preference(PB_ID, active="false", workspace=WS_ID)

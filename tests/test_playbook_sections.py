from types import SimpleNamespace

import pytest

import sempy_labs.playbook._sections as sections

SECTIONS_URL = "/v1/workspaces/ws-id/playbooks/pb-id/sections"


@pytest.fixture
def api_calls(monkeypatch):
    calls = []
    responses = []
    monkeypatch.setattr(
        sections,
        "_resolve_playbook",
        lambda *_args: ("WS", "My Playbook", SECTIONS_URL),
    )

    def fake_base_api(**kwargs):
        calls.append(kwargs)
        body = responses.pop(0) if responses else {}
        return SimpleNamespace(status_code=201, json=lambda: body)

    monkeypatch.setattr(sections, "_base_api", fake_base_api)
    return calls, responses


def test_get_root_section_lists_child_sections_only(api_calls):
    calls, responses = api_calls
    responses.append(
        {
            "description": "Root.",
            "children": {
                "value": [
                    {"type": "contextRoot", "path": "My Playbook/_context"},
                    {"type": "section", "path": "My Playbook/Sales"},
                ]
            },
        }
    )

    df = sections.get_section("PB")

    assert calls[0]["request"] == f"{SECTIONS_URL}/My%20Playbook?resource=section"
    assert df["Section Name"].iloc[0] == "My Playbook"
    assert df["Child Sections"].iloc[0] == ["Sales"]


@pytest.mark.parametrize(
    "section, source",
    [
        ("Sales Team", "My%20Playbook/Sales"),
        ("Regions/EMEA North", "My%20Playbook/Regions/Sales"),
    ],
)
def test_rename_section_uses_source_under_same_parent(api_calls, section, source):
    calls, _ = api_calls

    sections.create_or_update_section("PB", section, rename_from="Sales")

    call = calls[0]
    assert call["method"] == "put"
    assert call["headers"] == {"x-ms-rename-source": source}
    assert call["payload"] is None


def test_create_section_sends_description(api_calls):
    calls, _ = api_calls

    sections.create_or_update_section("PB", "/Sales/EMEA/", description="Europe")

    assert (
        calls[0]["request"]
        == f"{SECTIONS_URL}/My%20Playbook/Sales/EMEA?resource=section"
    )
    assert calls[0]["headers"] is None
    assert calls[0]["payload"] == {"description": "Europe"}


def test_delete_section_recursive(api_calls):
    calls, _ = api_calls

    sections.delete_section("PB", "Sales", recursive=True)

    assert calls[0]["method"] == "delete"
    assert (
        calls[0]["request"]
        == f"{SECTIONS_URL}/My%20Playbook/Sales?resource=section&recursive=true"
    )


@pytest.mark.parametrize("section", [None, "", "/"])
def test_root_section_cannot_be_deleted(section):
    with pytest.raises(ValueError, match="root section"):
        sections.delete_section("PB", section)


def test_rename_from_cannot_be_a_path():
    with pytest.raises(ValueError, match="rename_from"):
        sections.create_or_update_section("PB", "Sales", rename_from="Old/Sales")


WS_ID = "cfafbeb1-8037-4d0c-896e-a46fb27ff229"
PB_ID = "5b218778-e7a5-4d73-8187-f10824047715"


@pytest.fixture
def no_lookups(monkeypatch):
    def fail(*_args, **_kwargs):
        raise AssertionError("unexpected workspace/item lookup")

    for name in [
        "resolve_workspace_name_and_id",
        "resolve_item_id",
        "resolve_item_name_and_id",
    ]:
        monkeypatch.setattr(sections, name, fail)


def test_resolve_playbook_with_ids_and_name_skips_lookups(no_lookups):
    assert sections._resolve_playbook(PB_ID, WS_ID, "Contoso") == (
        WS_ID,
        "Contoso",
        f"/v1/workspaces/{WS_ID}/playbooks/{PB_ID}/sections",
    )


def test_resolve_playbook_uses_notebook_workspace_without_lookup(
    no_lookups, monkeypatch
):
    monkeypatch.setattr(sections, "_get_fabric_context_setting", lambda name: WS_ID)

    assert (
        sections._resolve_playbook(PB_ID, None, "Contoso")[2]
        == f"/v1/workspaces/{WS_ID}/playbooks/{PB_ID}/sections"
    )


def test_section_role_user_can_call_group_api_with_ids(no_lookups, monkeypatch):
    import sempy_labs.playbook._groups as groups

    calls = []
    monkeypatch.setattr(
        groups,
        "_base_api",
        lambda **kwargs: calls.append(kwargs) or SimpleNamespace(json=lambda: {}),
    )

    groups.get_group(
        PB_ID, "Pricing", section="Sales", workspace=WS_ID, playbook_name="Contoso"
    )

    assert (
        calls[0]["request"]
        == f"/v1/workspaces/{WS_ID}/playbooks/{PB_ID}/sections/Contoso/Sales/_context/Pricing?resource=group"
    )


def test_resolve_playbook_id_without_name_falls_back_to_lookup(monkeypatch):
    monkeypatch.setattr(
        sections, "resolve_item_name_and_id", lambda **_kwargs: ("Contoso", PB_ID)
    )

    assert sections._resolve_playbook(PB_ID, WS_ID)[1] == "Contoso"


def test_resolve_playbook_by_name_uses_name_as_root(monkeypatch):
    monkeypatch.setattr(sections, "resolve_item_id", lambda **_kwargs: PB_ID)

    assert sections._resolve_playbook("Contoso", WS_ID)[1:] == (
        "Contoso",
        f"/v1/workspaces/{WS_ID}/playbooks/{PB_ID}/sections",
    )


def test_resolve_playbook_rejects_mismatched_name():
    with pytest.raises(ValueError, match="does not match"):
        sections._resolve_playbook("Contoso", WS_ID, "Fabrikam")

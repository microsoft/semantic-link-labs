from types import SimpleNamespace

import pytest

import sempy_labs.playbook._section_role_assignments as role_assignments

SECTIONS_URL = "/v1/workspaces/ws-id/playbooks/pb-id/sections"
PRINCIPAL_ID = "8e5a1b2c-1234-4d5e-9f01-2a3b4c5d6e7f"


@pytest.fixture
def api_calls(monkeypatch):
    calls = []
    monkeypatch.setattr(
        role_assignments,
        "_resolve_playbook",
        lambda *_args: ("WS", "My Playbook", SECTIONS_URL),
    )

    def fake_base_api(**kwargs):
        calls.append(kwargs)
        if kwargs.get("uses_pagination"):
            return [
                {
                    "value": [
                        {
                            "principal": {"id": PRINCIPAL_ID, "type": "User"},
                            "role": "Curator",
                        }
                    ]
                }
            ]
        return SimpleNamespace(json=lambda: {})

    monkeypatch.setattr(role_assignments, "_base_api", fake_base_api)
    return calls


def test_list_uses_role_assignments_path(api_calls):
    df = role_assignments.list_section_role_assignments("PB", section="Sales/EMEA")

    assert (
        api_calls[0]["request"]
        == f"{SECTIONS_URL}/roleAssignments/My%20Playbook/Sales/EMEA"
    )
    assert df[["Principal Id", "Principal Type", "Role"]].values.tolist() == [
        [PRINCIPAL_ID, "User", "Curator"]
    ]


def test_add_normalizes_role_and_principal_type(api_calls):
    role_assignments.add_section_role_assignment(
        "PB", PRINCIPAL_ID, principal_type="serviceprincipal", role="curator"
    )

    assert api_calls[0]["request"] == f"{SECTIONS_URL}/roleAssignments/My%20Playbook"
    assert api_calls[0]["payload"] == {
        "principal": {"id": PRINCIPAL_ID, "type": "ServicePrincipal"},
        "role": "Curator",
    }


def test_update_and_delete_pass_principal_id(api_calls):
    role_assignments.update_section_role_assignment(
        "PB", PRINCIPAL_ID, "User", section="Sales"
    )
    role_assignments.delete_section_role_assignment("PB", PRINCIPAL_ID, section="Sales")

    expected = (
        f"{SECTIONS_URL}/roleAssignments/My%20Playbook/Sales?principalId={PRINCIPAL_ID}"
    )
    assert [c["request"] for c in api_calls] == [expected, expected]
    assert [c["method"] for c in api_calls] == ["patch", "delete"]
    assert api_calls[0]["payload"] == {"role": "User"}


@pytest.mark.parametrize(
    "kwargs, match",
    [
        (
            {
                "principal_id": "alex@contoso.com",
                "principal_type": "User",
                "role": "User",
            },
            "principal_id",
        ),
        (
            {"principal_id": PRINCIPAL_ID, "principal_type": "User", "role": "Admin"},
            "Invalid role",
        ),
        (
            {"principal_id": PRINCIPAL_ID, "principal_type": "App", "role": "User"},
            "principal_type",
        ),
    ],
)
def test_add_rejects_invalid_input(kwargs, match):
    with pytest.raises(ValueError, match=match):
        role_assignments.add_section_role_assignment("PB", **kwargs)

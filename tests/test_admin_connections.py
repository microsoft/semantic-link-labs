from types import SimpleNamespace

import pandas as pd
import pytest

import sempy_labs.admin._connections as admin_connections

CONNECTION_ID = "f3a2e6af-d048-4f85-94d9-b3d16140df05"
PRINCIPAL_ID = "6a002b3d-e4ec-43df-8c08-e8eb7547d9dd"


def _mock_base_api(monkeypatch, response=None):
    calls = []

    def fake_base_api(**kwargs):
        calls.append(kwargs)
        return response if response is not None else SimpleNamespace()

    monkeypatch.setattr(admin_connections, "_base_api", fake_base_api)
    return calls


def test_add_connection_role_assignment_normalizes_case(monkeypatch):
    calls = _mock_base_api(monkeypatch)

    admin_connections.add_connection_role_assignment(
        CONNECTION_ID, PRINCIPAL_ID, principal_type="serviceprincipal", role="owner"
    )

    assert (
        calls[0]["request"] == f"/v1/admin/connections/{CONNECTION_ID}/roleAssignments"
    )
    assert calls[0]["method"] == "post"
    assert calls[0]["status_codes"] == 201
    assert calls[0]["payload"] == {
        "principal": {"id": PRINCIPAL_ID, "type": "ServicePrincipal"},
        "role": "Owner",
    }


@pytest.mark.parametrize("principal_type, role", [("Group", "Owner"), ("User", "User")])
def test_add_connection_role_assignment_rejects_unsupported_options(
    monkeypatch, principal_type, role
):
    calls = _mock_base_api(monkeypatch)

    with pytest.raises(ValueError):
        admin_connections.add_connection_role_assignment(
            CONNECTION_ID, PRINCIPAL_ID, principal_type=principal_type, role=role
        )

    assert calls == []


def test_list_connections_parses_recency_and_missing_details(monkeypatch):
    _mock_base_api(
        monkeypatch,
        response=[
            {
                "value": [
                    {
                        "id": CONNECTION_ID,
                        "displayName": "Conn1",
                        "connectivityType": "ShareableCloud",
                        "connectionDetails": {"type": "Web", "path": "https://x"},
                        "credentialDetails": {"skipTestConnection": True},
                        "connectionRecency": {
                            "createdDateTime": "2023-05-23T16:22:20Z",
                            "lastBoundDateTime": "2023-05-26T16:22:20.1234567Z",
                        },
                    },
                    {
                        "id": PRINCIPAL_ID,
                        "displayName": "Conn2",
                        "connectivityType": "StreamingVirtualNetworkGateway",
                    },
                ]
            }
        ],
    )

    df = admin_connections.list_connections()

    assert list(df["Connection Name"]) == ["Conn1", "Conn2"]
    assert list(df["Skip Test Connection"]) == [True, False]
    assert df["Created Date Time"].iloc[0] == pd.Timestamp("2023-05-23T16:22:20Z")
    assert df["Last Bound Date Time"].notna().iloc[0]
    assert df["Created Date Time"].isna().iloc[1]


def test_delete_connection_resolves_name(monkeypatch):
    monkeypatch.setattr(
        admin_connections,
        "list_connections",
        lambda: pd.DataFrame(
            {"Connection Name": ["Conn1"], "Connection Id": [CONNECTION_ID]}
        ),
    )
    calls = _mock_base_api(monkeypatch)

    admin_connections.delete_connection("Conn1")

    assert calls[0]["request"] == f"/v1/admin/connections/{CONNECTION_ID}"
    assert calls[0]["method"] == "delete"

    with pytest.raises(ValueError):
        admin_connections.delete_connection("Missing")


def test_delete_connection_rejects_ambiguous_name(monkeypatch):
    monkeypatch.setattr(
        admin_connections,
        "list_connections",
        lambda: pd.DataFrame(
            {
                "Connection Name": ["Production", "Production"],
                "Connection Id": [CONNECTION_ID, PRINCIPAL_ID],
            }
        ),
    )
    calls = _mock_base_api(monkeypatch)

    with pytest.raises(ValueError, match="connection ID"):
        admin_connections.delete_connection("Production")

    assert calls == []


def test_get_connection_role_assignment(monkeypatch):
    response = SimpleNamespace(
        json=lambda: {
            "id": PRINCIPAL_ID,
            "principal": {
                "id": PRINCIPAL_ID,
                "displayName": "Jacob",
                "type": "User",
            },
            "role": "PendingOwner",
        }
    )
    calls = _mock_base_api(monkeypatch, response=response)

    df = admin_connections.get_connection_role_assignment(CONNECTION_ID, PRINCIPAL_ID)

    assert (
        calls[0]["request"]
        == f"/v1/admin/connections/{CONNECTION_ID}/roleAssignments/{PRINCIPAL_ID}"
    )
    assert df.iloc[0].to_dict() == {
        "Connection Role Assignment Id": PRINCIPAL_ID,
        "Principal Id": PRINCIPAL_ID,
        "Principal Name": "Jacob",
        "Principal Type": "User",
        "Role": "PendingOwner",
    }

import pytest
from uuid import UUID

from sempy_labs.onelake import _catalog


class _Response:
    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data


def test_search_catalog_paginates_with_token_and_flattens_hierarchy(monkeypatch):
    pages = [
        {
            "value": [
                {
                    "id": "rep-1",
                    "type": "Report",
                    "catalogEntryType": "FabricItem",
                    "displayName": "Sales",
                    "hierarchy": {"workspace": {"id": "ws-1", "displayName": "WS"}},
                },
                {
                    "id": "ws-1",
                    "type": "Workspace",
                    "catalogEntryType": "Workspace",
                    "displayName": "WS",
                },
            ],
            "continuationToken": "tok",
        },
        {
            "value": [
                {
                    "id": "lh-1_abc",
                    "type": "Table",
                    "catalogEntryType": "Object",
                    "displayName": "FactSales",
                    "hierarchy": {
                        "workspace": {"id": "ws-1"},
                        "item": {"id": "lh-1", "type": "Lakehouse"},
                        "object": {
                            "id": "lh-1_s",
                            "displayName": "dbo",
                            "type": "Schema",
                        },
                    },
                }
            ]
        },
    ]
    payloads = []

    def fake_base_api(**kwargs):
        payloads.append(kwargs["payload"])
        return _Response(pages[len(payloads) - 1])

    monkeypatch.setattr(_catalog, "_base_api", fake_base_api)
    monkeypatch.setattr(_catalog, "resolve_workspace_id", lambda w: f"id-{w}")

    df = _catalog.search_catalog(
        search="sales", item_types=["Report", "Table"], workspaces="WS", page_size=2
    )

    assert payloads == [
        {
            "pageSize": 2,
            "search": "sales",
            "filter": "(Type eq 'Report' or Type eq 'Table') and (WorkspaceId eq 'id-WS')",
        },
        {"continuationToken": "tok"},
    ]
    assert df["Id"].tolist() == ["rep-1", "ws-1", "lh-1_abc"]
    table = df.iloc[2]
    assert table["Parent Item Type"] == "Lakehouse"
    assert table["Parent Object Name"] == "dbo"
    assert df.iloc[1]["Workspace Id"] is None


def test_build_catalog_filter_uses_workspace_ids_without_resolving(monkeypatch):
    resolved = []

    def fake_resolve(w):
        resolved.append(w)
        return f"id-{w}"

    monkeypatch.setattr(_catalog, "resolve_workspace_id", fake_resolve)
    ws_id = "5B218778-E7A5-4D73-8187-F10824047715"

    result = _catalog._build_catalog_filter(workspaces=[ws_id, UUID(ws_id), "WS"])

    assert resolved == ["WS"]
    assert result == (
        f"WorkspaceId eq '{ws_id.lower()}' or WorkspaceId eq '{ws_id.lower()}'"
        " or WorkspaceId eq 'id-WS'"
    )


def test_search_catalog_rejects_invalid_page_size():
    with pytest.raises(ValueError):
        _catalog.search_catalog(page_size=0)

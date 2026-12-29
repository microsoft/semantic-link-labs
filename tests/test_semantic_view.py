import pandas as pd

from sempy_labs.semantic_model import _semantic_view


def _patch(monkeypatch, responses):
    calls = []

    def _base_api(**kwargs):
        calls.append(kwargs)
        return responses

    monkeypatch.setattr(_semantic_view, "_base_api", _base_api)
    monkeypatch.setattr(
        _semantic_view,
        "resolve_workspace_name_and_id",
        lambda workspace: ("Workspace", "ws-id"),
    )
    monkeypatch.setattr(
        _semantic_view,
        "resolve_lakehouse_name_and_id",
        lambda lakehouse, workspace: ("Lakehouse", "lh-id"),
    )
    return calls


def test_list_semantic_views_returns_every_page(monkeypatch):
    calls = _patch(
        monkeypatch,
        [
            {"value": [{"name": "sales_overview"}], "continuationToken": "t"},
            {"value": [{"name": "finance_monthly"}]},
        ],
    )

    df = _semantic_view.list_semantic_views(lakehouse="Lakehouse", workspace="WS")

    assert calls == [
        {
            "request": "/v1/workspaces/ws-id/lakehouses/lh-id/semanticViews?beta=True",
            "uses_pagination": True,
            "client": "fabric_sp",
        }
    ]
    assert df["Semantic View Name"].tolist() == ["sales_overview", "finance_monthly"]


def test_list_semantic_views_without_views(monkeypatch):
    _patch(monkeypatch, [{"value": []}])

    df = _semantic_view.list_semantic_views()

    assert isinstance(df, pd.DataFrame)
    assert df.empty
    assert list(df.columns) == ["Semantic View Name"]

import pytest
from uuid import UUID

from sempy_labs.onelake import _metadata

WS = "11111111-1111-1111-1111-111111111111"
LH = "22222222-2222-2222-2222-222222222222"


class _Response:
    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data


@pytest.fixture
def calls(monkeypatch):
    calls = []

    def fake_base_api(**kwargs):
        calls.append(kwargs)
        return _Response(kwargs.get("payload") or {"description": "d"})

    monkeypatch.setattr(_metadata, "_base_api", fake_base_api)
    monkeypatch.setattr(_metadata, "resolve_workspace_id", lambda w: WS)
    monkeypatch.setattr(_metadata, "resolve_item_id", lambda item, type, workspace: LH)
    monkeypatch.setattr(
        _metadata, "resolve_lakehouse_id", lambda lakehouse, workspace: LH
    )
    return calls


def test_get_table_metadata_url_encodes_schema_and_table(calls):
    result = _metadata.get_table_metadata(table="my table/1", schema="s s", item=LH)

    assert result == {"description": "d"}
    assert calls[0]["client"] == "onelake_common"
    assert calls[0]["request"] == (
        f"{WS}/{LH}/schemas/s%20s/tables/my%20table%2F1/additionalMetadata"
    )


def test_set_table_metadata_posts_only_specified_fields(calls):
    columns = [{"columnName": "customer_id", "description": "Customer identifier."}]

    result = _metadata.set_table_metadata(
        table="sales", description="Sales.", columns=columns
    )

    assert calls[0]["method"] == "post"
    assert calls[0]["payload"] == {"description": "Sales.", "columns": columns}
    assert result == calls[0]["payload"]


def test_set_table_metadata_requires_column_name(calls):
    with pytest.raises(ValueError):
        _metadata.set_table_metadata(table="sales", columns=[{"description": "x"}])
    assert calls == []


def test_item_required_for_non_lakehouse_type(calls):
    with pytest.raises(ValueError):
        _metadata.get_table_metadata(table="sales", type="Warehouse")


@pytest.mark.parametrize("as_type", [str, UUID])
@pytest.mark.parametrize("function", ["get_table_metadata", "set_table_metadata"])
def test_ids_are_used_without_resolving(calls, monkeypatch, function, as_type):
    def fail(*args, **kwargs):
        raise AssertionError("IDs must not be resolved.")

    for resolver in ("resolve_workspace_id", "resolve_item_id", "resolve_lakehouse_id"):
        monkeypatch.setattr(_metadata, resolver, fail)
    ws_id = "5b218778-e7a5-4d73-8187-f10824047715"
    item_id = "cfafbeb1-8037-4d0c-896e-a46fb27ff229"

    getattr(_metadata, function)(
        table="sales", item=as_type(item_id), workspace=as_type(ws_id)
    )

    assert [c["request"] for c in calls] == [
        f"{ws_id}/{item_id}/schemas/dbo/tables/sales/additionalMetadata"
    ]


def test_names_are_resolved(calls):
    _metadata.get_table_metadata(table="sales", item="LH", workspace="WS")

    assert calls[0]["request"].startswith(f"{WS}/{LH}/")

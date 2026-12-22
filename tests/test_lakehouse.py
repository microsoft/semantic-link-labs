import pandas as pd

import sempy_labs.lakehouse._lakehouse as lakehouse


class _TqdmMock:
    def __init__(self, iterable):
        self._iterable = iterable

    def __iter__(self):
        return iter(self._iterable)

    def set_description(self, *_args, **_kwargs):
        return None


def _patch_lakehouse(monkeypatch):
    monkeypatch.setattr(
        lakehouse,
        "_collect_tables",
        lambda **_kwargs: pd.DataFrame(
            [{"Table Name": "test_table", "Schema Name": "test_schema"}]
        ),
    )
    monkeypatch.setattr(
        lakehouse,
        "tqdm",
        lambda iterable, **_kwargs: _TqdmMock(iterable),
    )

    captured = {}

    def _mock_run_table_maintenance(**kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(lakehouse, "run_table_maintenance", _mock_run_table_maintenance)

    return captured


def test_vacuum_lakehouse_tables_zero_pads_retention_hours(monkeypatch):
    captured = _patch_lakehouse(monkeypatch)

    lakehouse.vacuum_lakehouse_tables(retain_n_hours=49)

    assert captured["retention_period"] == "2:01:00:00"


def test_vacuum_lakehouse_tables_default_retention_hours(monkeypatch):
    captured = _patch_lakehouse(monkeypatch)

    lakehouse.vacuum_lakehouse_tables()

    assert captured["retention_period"] is None


def _list_blobs(monkeypatch, xml: str) -> pd.DataFrame:
    import xml.etree.ElementTree as ET

    import sempy_labs.lakehouse._blobs as blobs

    monkeypatch.setattr(blobs, "resolve_workspace_id", lambda *_a, **_k: "ws")
    monkeypatch.setattr(blobs, "resolve_lakehouse_id", lambda *_a, **_k: "lh")
    monkeypatch.setattr(
        blobs, "_request_blob_api", lambda **_kwargs: [ET.fromstring(xml)]
    )

    return blobs.list_blobs()


def test_list_blobs_handles_a_page_with_no_blobs(monkeypatch):
    # An empty XML element parses to None, which used to raise
    # "'NoneType' object has no attribute 'get'".
    df = _list_blobs(monkeypatch, "<EnumerationResults><Blobs /></EnumerationResults>")

    assert df.empty


def test_list_blobs_handles_a_blob_without_properties(monkeypatch):
    df = _list_blobs(
        monkeypatch,
        "<EnumerationResults><Blobs><Blob><Name>Tables/sales/part-0.parquet</Name>"
        "<Properties /></Blob></Blobs></EnumerationResults>",
    )

    assert list(df["Blob Name"]) == ["Tables/sales/part-0.parquet"]


def _blob_xml(name, deleted=False, deletion_id="", deleted_time="", directory=False):
    extra = (
        f"<Deleted>true</Deleted><DeletionId>{deletion_id}</DeletionId>"
        if deleted
        else ""
    )
    props = f"<DeletedTime>{deleted_time}</DeletedTime>" if deleted_time else ""
    if directory:
        props += "<ResourceType>directory</ResourceType>"
    return f"<Blob><Name>lh/{name}</Name>{extra}<Properties>{props}</Properties></Blob>"


def _recover(
    monkeypatch,
    blobs_xml,
    path,
    failing=(),
    missing_folders=(),
    created=None,
    live=(),
    **kwargs,
):
    """Recovers ``path`` against a listing of ``blobs_xml``; returns the
    undelete requests made, as (url, x-ms-undelete-source) pairs.

    Undeletes in ``missing_folders`` fail until the folder is created (and
    added to ``created``); the paths in ``live`` exist."""

    import xml.etree.ElementTree as ET
    from types import SimpleNamespace

    from urllib.parse import quote

    import sempy_labs.lakehouse._blobs as blobs
    from sempy.fabric.exceptions import FabricHTTPException

    xml = (
        f"<EnumerationResults><Blobs>{''.join(blobs_xml)}</Blobs></EnumerationResults>"
    )
    undeletes = []
    folders = created if created is not None else []

    def _request(request, method="get", headers=None, uses_pagination=False, **_k):
        if method == "get":
            return [ET.fromstring(xml)]
        undeletes.append((request, (headers or {}).get("x-ms-undelete-source")))
        if any(request.startswith(f"ws/lh/{f}?") for f in failing):
            raise FabricHTTPException(
                SimpleNamespace(
                    reason="Not Found", text="", status_code=404, headers={}, url=""
                )
            )
        folder = next(
            (f for f in missing_folders if request.startswith(f"ws/lh/{quote(f)}/")),
            None,
        )
        if folder is not None and folder not in folders:
            raise FabricHTTPException(
                SimpleNamespace(
                    reason="Not Found",
                    text="<Error><Code>DestinationParentDirectoryNotFound</Code></Error>",
                    status_code=404,
                    headers={"x-ms-error-code": "DestinationParentDirectoryNotFound"},
                    url="",
                )
            )

    monkeypatch.setattr(blobs, "resolve_workspace_id", lambda *_a, **_k: "ws")
    monkeypatch.setattr(blobs, "resolve_lakehouse_id", lambda *_a, **_k: "lh")
    monkeypatch.setattr(blobs, "_request_blob_api", _request)
    monkeypatch.setattr(
        blobs, "_create_directory", lambda ws, lh, folder: folders.append(folder)
    )
    monkeypatch.setattr(blobs, "_path_exists", lambda ws, lh, p: p in live)
    blobs.recover_lakehouse_object(path, **kwargs)
    return undeletes


def test_recover_restores_the_latest_deletion_of_a_context_folder_and_its_files(
    monkeypatch,
):
    view = "Context/Semantic Views/sales"
    undeletes = _recover(
        monkeypatch,
        [
            # The folder was deleted twice; the file in it on its own.
            _blob_xml(view, True, "1", "Mon, 07 Dec 2026 10:00:00 GMT", True),
            _blob_xml(view, True, "2", "Tue, 08 Dec 2026 10:00:00 GMT", True),
            _blob_xml(f"{view}/sales.yaml", True, "3", "Mon, 07 Dec 2026 09:00:00 GMT"),
            _blob_xml("Context/Semantic Views/other/other.yaml"),
        ],
        view,
        raise_errors=True,
    )

    assert undeletes == [
        (
            "ws/lh/Context/Semantic%20Views/sales?comp=undelete",
            "lh/Context/Semantic%20Views/sales?deletionid=2",
        ),
        (
            "ws/lh/Context/Semantic%20Views/sales/sales.yaml?comp=undelete",
            "lh/Context/Semantic%20Views/sales/sales.yaml?deletionid=3",
        ),
    ]


def test_recover_ignores_files_the_recovered_folder_brought_back(monkeypatch):
    undeletes = _recover(
        monkeypatch,
        [
            _blob_xml("SystemContext/views", True, "1", directory=True),
            _blob_xml("SystemContext/views/model.tmdl", True, "2"),
        ],
        "SystemContext/views",
        failing=("SystemContext/views/model.tmdl",),
        live=("SystemContext/views/model.tmdl",),
        raise_errors=True,
    )

    assert [url for url, _ in undeletes] == [
        "ws/lh/SystemContext/views?comp=undelete",
        "ws/lh/SystemContext/views/model.tmdl?comp=undelete",
    ]


def test_recover_reports_a_file_its_folder_did_not_bring_back(monkeypatch):
    import pytest
    from sempy.fabric.exceptions import FabricHTTPException

    with pytest.raises(FabricHTTPException):
        _recover(
            monkeypatch,
            [
                _blob_xml("Files/f", True, "1", directory=True),
                _blob_xml("Files/f/independent.csv", True, "2"),
            ],
            "Files/f",
            failing=("Files/f/independent.csv",),
            raise_errors=True,
        )


def test_recovering_the_tables_container_leaves_vacuumed_files(monkeypatch):
    undeletes = _recover(
        monkeypatch,
        [_blob_xml("Tables/sales/vacuumed.parquet", True, "1")],
        "Tables/",
    )

    assert undeletes == []


def test_recover_reports_an_object_whose_deleted_versions_were_replaced(
    monkeypatch,
):
    import pytest

    with pytest.raises(ValueError, match="not deleted"):
        _recover(
            monkeypatch,
            [
                _blob_xml("SystemContext/model.tmdl"),
                _blob_xml("SystemContext/model.tmdl", True, "1"),
            ],
            "SystemContext/model.tmdl",
            raise_errors=True,
        )


def test_recover_restores_a_table_without_its_vacuumed_files(monkeypatch):
    undeletes = _recover(
        monkeypatch,
        [
            _blob_xml("Tables/sales", True, "1", directory=True),
            _blob_xml("Tables/sales/old-part.parquet", True, "2"),
        ],
        "Tables/sales",
    )

    assert undeletes == [
        ("ws/lh/Tables/sales?comp=undelete", "lh/Tables/sales?deletionid=1")
    ]


def test_recover_undeletes_the_path_as_given_when_it_is_not_listed(monkeypatch):
    undeletes = _recover(monkeypatch, [], "Files/raw/data.csv")

    assert undeletes == [("ws/lh/Files/raw/data.csv?comp=undelete", None)]


def test_recover_creates_the_folder_of_files_deleted_with_it(monkeypatch):
    # OneLake lists the files of a folder deleted with its contents as
    # deleted, but not the folder itself.
    view = "Context/Semantic Views/blah"
    created = []
    undeletes = _recover(
        monkeypatch,
        [
            _blob_xml(f"{view}/blah_semantic_view.yaml", True, "1"),
            _blob_xml(f"{view}/more.yaml", True, "2"),
        ],
        view,
        missing_folders=(view,),
        created=created,
        raise_errors=True,
    )

    assert created == [view]
    assert [url for url, _ in undeletes] == [
        "ws/lh/Context/Semantic%20Views/blah/blah_semantic_view.yaml?comp=undelete",
        "ws/lh/Context/Semantic%20Views/blah/blah_semantic_view.yaml?comp=undelete",
        "ws/lh/Context/Semantic%20Views/blah/more.yaml?comp=undelete",
    ]

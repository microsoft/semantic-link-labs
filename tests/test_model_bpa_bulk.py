import ast
import datetime
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import List, Optional
from uuid import UUID

import pandas as pd

SOURCE_PATH = Path(__file__).parents[1] / "src" / "sempy_labs" / "_model_bpa_bulk.py"


def _run(monkeypatch, workspaces, **kwargs):
    """Runs run_model_bpa_bulk against fake workspaces.

    ``workspaces`` maps a name to its semantic models and lakehouses.
    Returns the (workspace, model) pairs that were analyzed.
    """
    module = ast.parse(SOURCE_PATH.read_text(encoding="utf-8"))
    function = next(
        node
        for node in module.body
        if isinstance(node, ast.FunctionDef) and node.name == "run_model_bpa_bulk"
    )
    function.decorator_list = []
    analyzed = []

    def bpa(dataset, workspace, **_kwargs):
        analyzed.append((workspace, dataset))
        return pd.DataFrame([{"Rule Name": "rule"}])

    for name, attribute, value in (
        ("sempy_labs.lakehouse._schemas", "is_schema_enabled", lambda: False),
        ("sempy_labs.semantic_model._bpa", "bpa", bpa),
    ):
        fake = ModuleType(name)
        setattr(fake, attribute, value)
        monkeypatch.setitem(sys.modules, name, fake)

    def list_items(workspace):
        models, lakehouses = workspaces[workspace]
        rows = [(m, "SemanticModel") for m in models]
        rows += [(lakehouse, "Lakehouse") for lakehouse in lakehouses]
        return pd.DataFrame(rows, columns=["Display Name", "Type"])

    columns = [
        "Capacity Name",
        "Capacity Id",
        "Workspace Name",
        "Workspace Id",
        "Dataset Name",
        "Dataset Id",
        "Configured By",
        "Rule Name",
        "RunId",
        "Timestamp",
    ]
    namespace = {
        "Optional": Optional,
        "List": List,
        "UUID": UUID,
        "pd": pd,
        "datetime": datetime,
        "icons": SimpleNamespace(
            bpa_schema=dict.fromkeys(columns, "string"),
            red_dot="",
            green_dot="",
            yellow_dot="",
            in_progress="",
        ),
        "lakehouse_attached": lambda: True,
        "get_lakehouse_tables": lambda: pd.DataFrame(columns=["Table Name"]),
        "resolve_workspace_capacity": lambda workspace: ("id", "capacity"),
        "save_as_delta_table": lambda **_kwargs: None,
        "fabric": SimpleNamespace(
            list_workspaces=lambda _filter: pd.DataFrame(
                [(name, name) for name in workspaces], columns=["Name", "Id"]
            ),
            list_datasets=lambda workspace, mode: pd.DataFrame(
                [(m, m, "user") for m in workspaces[workspace][0]],
                columns=["Dataset Name", "Dataset Id", "Configured By"],
            ),
            list_items=list_items,
        ),
    }
    exec(
        compile(ast.Module(body=[function], type_ignores=[]), "bpa_bulk", "exec"),
        namespace,
    )
    namespace["run_model_bpa_bulk"](**kwargs)
    return analyzed


def test_skip_models_in_workspace_may_list_only_some_workspaces(monkeypatch):
    analyzed = _run(
        monkeypatch,
        {"A": (["Keep", "Skip"], []), "B": (["Skip"], [])},
        skip_models_in_workspace={"A": ["Skip"]},
    )

    assert analyzed == [("A", "Keep"), ("B", "Skip")]


def test_default_models_are_skipped_only_in_their_own_workspace(monkeypatch):
    analyzed = _run(
        monkeypatch,
        {"A": (["Sales"], ["Sales"]), "B": (["Sales"], [])},
    )

    assert analyzed == [("B", "Sales")]


def test_skip_models_argument_is_not_modified(monkeypatch):
    skip_models = ["Skip"]

    analyzed = _run(monkeypatch, {"A": (["Keep", "Skip"], [])}, skip_models=skip_models)

    assert analyzed == [("A", "Keep")]
    assert skip_models == ["Skip"]


def test_skip_models_may_be_none(monkeypatch):
    analyzed = _run(monkeypatch, {"A": (["Keep", "ModelBPA"], [])}, skip_models=None)

    assert analyzed == [("A", "Keep")]

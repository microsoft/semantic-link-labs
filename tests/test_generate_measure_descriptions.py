import ast
from pathlib import Path
from types import SimpleNamespace
from typing import List, Optional

import pandas as pd

SOURCE_PATH = Path(__file__).parents[1] / "src" / "sempy_labs" / "tom" / "_model.py"


def _load_method(namespace):
    module = ast.parse(SOURCE_PATH.read_text(encoding="utf-8"))
    method = next(
        node
        for node in ast.walk(module)
        if isinstance(node, ast.FunctionDef)
        and node.name == "generate_measure_descriptions"
    )
    exec(
        compile(ast.Module(body=[method], type_ignores=[]), SOURCE_PATH, "exec"),
        namespace,
    )
    return namespace[method.name]


def test_each_measure_is_described_once():
    sent = []

    def base_api(request, client, method, payload):
        items = payload["scenarioDefinition"]["generateModelItemDescriptions"][
            "modelItems"
        ]
        sent.append([item["name"] for item in items])
        described = [
            {"name": item["name"], "description": f"About {item['name']}"}
            for item in items
        ]
        return SimpleNamespace(json=lambda: {"modelItems": described})

    table = SimpleNamespace(Name="Sales")
    measures = {
        name: SimpleNamespace(Name=name, Parent=table, Expression="1", Description="")
        for name in ["A", "B", "C"]
    }
    table.Measures = measures
    wrapper = SimpleNamespace(
        _workspace_id="ws-id",
        all_measures=lambda: list(measures.values()),
        model=SimpleNamespace(Tables={"Sales": table}),
    )
    generate = _load_method(
        {
            "Optional": Optional,
            "List": List,
            "pd": pd,
            "icons": SimpleNamespace(sll_tags=[]),
            "_create_dataframe": lambda columns: pd.DataFrame(columns=list(columns)),
            "_base_api": base_api,
        }
    )

    df = generate(wrapper)

    assert sent == [["A"], ["B"], ["C"]]
    assert list(df["Measure Name"]) == ["A", "B", "C"]
    assert list(df["Description"]) == ["About A", "About B", "About C"]

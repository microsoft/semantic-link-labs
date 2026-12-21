"""Shipped PV2Fab files use fictional identities and no preview-only install sources."""

import json
import os
import re

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
SHIPPED = [
    os.path.join("src", "sempy_labs", "migration", "_purview_to_fabric"),
    os.path.join("tests", "purview_to_fabric"),
    os.path.join("notebooks", "Purview to Fabric Migration.ipynb"),
    os.path.join("notebooks", "Purview to Fabric Migration - AI agents.md"),
]
FORBIDDEN = {
    "a real Microsoft tenant ID": r"72f988bf-86f1-41af-91ab-2d7cd011db47",
    "a Microsoft corporate address": r"[\w.+-]+@microsoft\.com",
    "a non-fictional Entra domain": r"\b(?!contoso\b|fabrikam\b)[\w-]+\.onmicrosoft\.com",
    "a preview package index": r"\.github\.io|--extra-index-url",
    "a lab resource name": r"p2flab|p2fsadls|fabricpm",
}


def _files():
    for entry in SHIPPED:
        path = os.path.join(ROOT, entry)
        if os.path.isfile(path):
            yield path
            continue
        for folder, _, names in os.walk(path):
            for name in names:
                if name.endswith((".py", ".js", ".md", ".ipynb", ".json")):
                    yield os.path.join(folder, name)


@pytest.mark.parametrize("what,pattern", sorted(FORBIDDEN.items()))
def test_shipped_files_contain_no_real_identities_or_preview_sources(what, pattern):
    here = os.path.abspath(__file__)
    found = []
    for path in _files():
        if os.path.abspath(path) == here:
            continue
        with open(path, encoding="utf-8", errors="replace") as handle:
            for number, line in enumerate(handle, 1):
                if re.search(pattern, line, re.IGNORECASE):
                    found.append(f"{os.path.relpath(path, ROOT)}:{number}")
    assert not found, f"{what} in: {found[:10]}"


def test_starter_notebook_installs_the_released_package():
    """The preview build rewrites exactly this line, so it stays the only install."""

    path = os.path.join(ROOT, "notebooks", "Purview to Fabric Migration.ipynb")
    with open(path, encoding="utf-8") as handle:
        cells = json.load(handle)["cells"]
    code = ["".join(c["source"]) for c in cells if c["cell_type"] == "code"]
    assert len(code) == 2
    assert code[0].strip() == "%pip install semantic-link-labs"
    assert not any("%pip" in source for source in code[1:])

"""Every interactive tool and subtool has an info button describing it.

The button (``sl-info-btn``, ``ICONS["info"]``) opens a popup with the tool's
purpose, what it does and when to use it. Its content has one source: the
launcher's ``_app._TOOLS`` entry, or ``sempy_labs._tool_info.TOOL_INFO`` for
subtools and tools not in the launcher (see ``sempy_labs._ui_components``).
These tests fail when a new tool or subtool is added without one.
"""

import re
from pathlib import Path

import pytest

from sempy_labs import _app
from sempy_labs._tool_info import TOOL_INFO
from sempy_labs._ui_components import render_header_html, tool_info, tool_info_js

ROOT = Path(__file__).parents[1] / "src" / "sempy_labs"
EXPLORER = ROOT / "semantic_model" / "_explorer.py"


def _interactive_tools():
    """Every module rendering an interactive UI (an anywidget or a header)."""

    return sorted(
        str(path.relative_to(ROOT))
        for path in ROOT.rglob("*.py")
        if path.name not in ("_ui_components.py", "_tool_info.py")
        and re.search(
            r"anywidget\.AnyWidget|_ui_render_header_html\(|render_header_html\(",
            path.read_text(encoding="utf-8"),
        )
    )


def test_every_interactive_tool_is_found():
    # A sanity check on the discovery itself.
    assert len(_interactive_tools()) >= 16


@pytest.mark.parametrize("tool", _interactive_tools())
def test_every_interactive_tool_shows_its_info(tool):
    source = (ROOT / tool).read_text(encoding="utf-8")

    # Its content, and a header button opening the shared popup.
    assert re.search(r"tool_info_(js|script)\(", source), tool
    assert re.search(
        r"sllsToolInfoButton\(|sllsShowToolInfo\(|info_btn_id=", source
    ), tool


def _entries():
    entries = {tool["key"]: tool for tool in _app._TOOLS}
    entries.update(TOOL_INFO)
    return entries


def test_tool_info_keys_are_unique():
    assert not set(_app._TOOLS_BY_KEY) & set(TOOL_INFO)


@pytest.mark.parametrize("key", sorted(_entries()))
def test_every_tool_and_subtool_describes_its_purpose_features_and_use_cases(key):
    info = tool_info(key)

    assert info["name"] and info["description"]
    assert len(info["does"]) >= 2 and len(info["when"]) >= 1
    assert all(
        item.strip().endswith((".", ")")) for item in info["does"] + info["when"]
    )


def _menu_labels(array: str):
    source = EXPLORER.read_text(encoding="utf-8")
    block = source[source.index(f"const {array} = [") :]
    block = block[: block.index("];")]
    return re.findall(r'label: "([^"]+)"', block)


@pytest.mark.parametrize(
    "kind, label",
    [("model", label) for label in _menu_labels("TOOLS")]
    + [("view", label) for label in _menu_labels("VIEW_TOOLS")],
)
def test_every_explorer_subtool_has_info_shown_in_its_window(kind, label):
    source = EXPLORER.read_text(encoding="utf-8")

    assert f"semantic_explorer.{kind}.{label}" in TOOL_INFO
    # The explorer finds a window's info by its title, so the window (or
    # sidebar) a menu entry opens has the entry's label as its title.
    title = re.escape(json_str(label))
    assert re.search(
        rf"(toolWindow|modal|subtoolInfo)\({title}|title: {title}", source
    ), label


def json_str(value: str) -> str:
    return '"' + value + '"'


def test_the_explorer_editors_have_their_own_info():
    # The header's info button shows the open editor's entry (by key).
    model, view = (
        TOOL_INFO["semantic_explorer.model"],
        TOOL_INFO["semantic_explorer.view"],
    )

    assert model["name"] == "Semantic model editor"
    assert view["name"] == "Semantic view editor"
    assert model["does"] != view["does"]


def test_the_header_renders_the_info_button_before_full_screen_and_theme():
    html = render_header_html(
        "T", theme_btn_id="t", fullscreen_btn_id="f", info_btn_id="i"
    )

    assert html.index('id="i"') < html.index('id="f"') < html.index('id="t"')
    assert 'class="sl-info-btn"' in html


def test_the_info_js_carries_the_tools_content():
    js = tool_info_js("lakehouse_manager")

    assert "function sllsShowToolInfo(root, info)" in js
    assert '"name": "Lakehouse Manager"' in js

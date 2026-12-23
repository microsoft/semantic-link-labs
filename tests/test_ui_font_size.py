"""Every interactive tool offers the regular and a slightly larger text size.

The text-size header button (``sl-font-btn``, ``ICONS["text_size"]``) sets
``--ui-font-scale`` on the tool's root, and the tool's px font sizes are made to
follow it by ``scale_font_sizes`` (applied by ``display_widget``). These tests
fail when a tool is added without the button or bypasses the scaling.
"""

import re
from pathlib import Path

import pytest

from sempy_labs import _ui_components as ui

ROOT = Path(__file__).parents[1] / "src" / "sempy_labs"
SCALED = "calc({}px * var(--ui-font-scale, 1))"


def _interactive_tools():
    return sorted(
        str(path.relative_to(ROOT))
        for path in ROOT.rglob("*.py")
        if path.name not in ("_ui_components.py", "_tool_info.py")
        and re.search(
            r"anywidget\.AnyWidget|_ui_render_header_html\(|render_header_html\(",
            path.read_text(encoding="utf-8"),
        )
    )


@pytest.mark.parametrize("tool", _interactive_tools())
def test_every_interactive_tool_shows_the_text_size_button(tool):
    source = (ROOT / tool).read_text(encoding="utf-8")

    # A static header gets it beside its info button (render_header_html).
    assert re.search(r"sllsFontSizeButton(Html)?\(|info_btn_id=", source), tool
    # Inline sizes set from JS would not follow the setting.
    assert not re.search(r"\.fontSize\s*=\s*[\"'`]\d", source), tool


def test_px_font_sizes_follow_the_text_size_setting():
    css = (
        ".a { font-size: 12px; } .b { font-size:12.5px !important; } "
        ".c { font: 600 13px/1 inherit; } .d { font-size: 0.9em; } .e { font: inherit; }"
    )

    scaled = ui.scale_font_sizes(css)

    assert f"font-size: {SCALED.format(12)};" in scaled
    assert f"font-size:{SCALED.format(12.5)} !important" in scaled
    assert f"font: 600 {SCALED.format(13)}/1 inherit" in scaled
    # Relative sizes follow their (scaled) parent; nothing else changes.
    assert ".d { font-size: 0.9em; } .e { font: inherit; }" in scaled
    assert ui.scale_font_sizes(scaled) == scaled


def test_display_widget_scales_the_widget_and_its_children(monkeypatch):
    anywidget = pytest.importorskip("anywidget")
    ipywidgets = pytest.importorskip("ipywidgets")
    import IPython.display

    monkeypatch.setattr(IPython.display, "display", lambda *_: None)

    class _Tool(anywidget.AnyWidget):
        _esm = 'export default { render() {} }; const CSS = "font-size: 11px";'
        _css = ".x { font-size: 13px; }"

    tool = _Tool()
    ui.display_widget(ipywidgets.VBox([tool]))

    assert tool._css == f".x {{ font-size: {SCALED.format(13)}; }}"
    assert SCALED.format(11) in tool._esm


def test_static_headers_show_the_text_size_button_beside_the_info_button():
    header = ui.render_header_html("Tool", info_btn_id="info-1")

    assert header.index("data-sl-font-toggle") < header.index('id="info-1"')
    assert "data-sl-font-toggle" not in ui.render_header_html("Tool")
    # tool_info_script wires it.
    assert "sllsApplyFontSize(root);" in ui.tool_info_script(
        "info-1", ".root", "vertipaq_analyzer"
    )

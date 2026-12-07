"""Tests that the interactive UIs add nothing but the widget to the notebook.

Anything printed by a widget (prints, warnings, log records, native output, the
kernel's "No such comm" warnings) is appended to the cell, shows around the UI
and is saved with the notebook, growing it towards its size limit.
"""

import importlib.util
import logging
import os
import re
import sys
import warnings
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "src" / "sempy_labs"


@pytest.fixture
def ui():
    spec = importlib.util.spec_from_file_location(
        "_ui_components_silence_test", SRC / "_ui_components.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_silence_output_discards_everything_printed(ui, capfd):
    handler = logging.StreamHandler(sys.stderr)
    logger = logging.getLogger("slls-silence-test")
    logger.addHandler(handler)
    logger.propagate = False
    try:
        with ui.silence_output():
            print("printed")
            sys.stderr.write("stderr\n")
            warnings.warn("warned")
            logger.warning("logged")
            os.write(1, b"native out\n")
            os.write(2, b"native err\n")
        assert capfd.readouterr() == ("", "")

        # Everything is restored afterwards.
        print("after")
        logger.warning("logged after")
        os.write(2, b"native after\n")
        out, err = capfd.readouterr()
        assert out == "after\n"
        assert "logged after" in err and "native after" in err
        assert ui._MUTE_FILTER not in handler.filters
    finally:
        logger.removeHandler(handler)


def test_silence_output_nests(ui, capfd):
    with ui.silence_output():
        with ui.silence_output():
            print("inner")
        print("outer")
    print("after")
    assert capfd.readouterr().out == "after\n"
    assert ui._silence_depth == 0


def test_no_such_comm_warnings_are_dropped(ui, caplog):
    ui.silence_comm_warnings()
    comm_logger = logging.getLogger("Comm")
    with caplog.at_level(logging.WARNING, logger="Comm"):
        comm_logger.warning("No such comm: %s", "d95d9467f9a8472c9059a6fdff2910df")
        comm_logger.warning("Something else")
    messages = [r.getMessage() for r in caplog.records]
    assert messages == ["Something else"]


def test_display_widget_silences_widget_callbacks(ui, monkeypatch, capfd):
    import IPython.display

    shown = []
    monkeypatch.setattr(IPython.display, "display", shown.append)

    class _Comm:
        callback = None

        def on_msg(self, callback):
            self.callback = callback

    class _Widget:
        def __init__(self):
            self.comm = _Comm()
            self.messages = []

        def _handle_msg(self, msg):
            self.messages.append(msg)
            print("noise")
            raise RuntimeError("unhandled")

    widget = _Widget()
    ui.display_widget(widget)

    assert shown == [widget]
    widget.comm.callback({"content": {}})
    assert widget.messages == [{"content": {}}]
    assert capfd.readouterr() == ("", "")


def test_display_widget_covers_box_children(ui, monkeypatch):
    import IPython.display

    monkeypatch.setattr(IPython.display, "display", lambda *_: None)

    class _Comm:
        callback = None

        def on_msg(self, callback):
            self.callback = callback

    class _Leaf:
        def __init__(self):
            self.comm = _Comm()

        def _handle_msg(self, msg):
            pass

    leaf = _Leaf()

    class _Box(_Leaf):
        children = (leaf,)

    ui.display_widget(_Box())
    assert leaf.comm.callback is not None


TOOL_MODULES = [
    SRC / "_app.py",
    SRC / "_delta_analyzer.py",
    SRC / "lakehouse" / "_lakehouse_manager.py",
    SRC / "semantic_model" / "_bpa.py",
    SRC / "semantic_model" / "_convert.py",
    SRC / "semantic_model" / "_dax_perf.py",
    SRC / "semantic_model" / "_direct_lake_manager.py",
    SRC / "semantic_model" / "_direct_lake_migration.py",
    SRC / "semantic_model" / "_explorer.py",
    SRC / "semantic_model" / "_find_unused_objects.py",
    SRC / "semantic_model" / "_lineage_view.py",
    SRC / "semantic_model" / "_mini_model_manager.py",
    SRC / "semantic_model" / "_model_comparison.py",
    SRC / "semantic_model" / "_perspective_editor.py",
    SRC / "semantic_model" / "_refresh_manager.py",
    SRC / "semantic_model" / "_vertipaq_analyzer.py",
]


@pytest.mark.parametrize("path", TOOL_MODULES, ids=lambda p: p.name)
def test_tools_display_their_widget_silently(path):
    source = path.read_text(encoding="utf-8")
    assert re.search(r"^\s+display_widget\((widget|shell)\)$", source, re.M)
    assert not re.search(r"^\s+display\((widget|shell)\)$", source, re.M)
    assert "@silent_ui" in source or "with silence_output():" in source

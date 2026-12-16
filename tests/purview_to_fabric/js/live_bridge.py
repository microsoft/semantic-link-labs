"""Python end of the live browser check: a real controller on the offline fakes, driven
over stdin/stdout by ``live.js`` (protocol lines start with ``@@``)."""

import builtins
import json
import os
import sys
import atexit
import uuid

_print = builtins.print
# Keep stdout for the protocol.
builtins.print = lambda *a, **k: _print(*a, **dict(k, file=sys.stderr))

from tests.purview_to_fabric.test_decide import _controller  # noqa: E402
from sempy_labs.migration._purview_to_fabric import _widget  # noqa: E402


class Recorder:
    """The widget's traits, recording which ones each action changed."""

    def __init__(self, values):
        object.__setattr__(self, "changed", set())
        for key, value in values.items():
            object.__setattr__(self, key, value)

    def __setattr__(self, name, value):
        self.changed.add(name)
        object.__setattr__(self, name, value)


def emit(message):
    sys.stdout.write("@@" + json.dumps(message, default=str) + "\n")
    sys.stdout.flush()


def _make_controller():
    """The offline fakes, or ``PV2FAB_LIVE_FACTORY=path/to/file.py:function`` (for example a
    controller over a copy of a real migration state)."""

    spec = os.environ.get("PV2FAB_LIVE_FACTORY")
    if not spec:
        return _controller()
    import importlib.util

    path, _, name = spec.rpartition(":")
    module_spec = importlib.util.spec_from_file_location("pv2fab_live_factory", path)
    module = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(module)
    return getattr(module, name)()


def _external_propose(session):
    """Another session (an AI agent) proposes a wave on the same migration state."""

    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession
    from tests.purview_to_fabric import fakes

    other, _ = fakes.make_session(
        store=session.store,
        fabric=session.fabric,
        migration_id=session.state.migration["migration_id"],
        fabric_assets=True,
    )
    other.connect()
    agent = PurviewToFabricSession(other, agent="Test Agent")
    ready = agent.query("operations", filters={"status": "ready"})["rows"][0]
    agent.propose(
        [{"intent": "wave", "op_id": ready["op_id"], "value": "Wave 9"}],
        rationale="Board report first.",
    )


def main():
    # The protocol is UTF-8 JSON whatever the platform's default encoding.
    sys.stdin.reconfigure(encoding="utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
    controller, widget, *_ = _make_controller()
    recorder = Recorder({k: v for k, v in vars(widget).items() if k != "sent"})
    controller.widget = recorder
    controller.handle({"action": "view", "view": "groups", "queue": "needs"})
    traits = {k: v for k, v in vars(recorder).items() if k != "changed"}
    traits["tab"] = "connect"
    cache = os.path.join(".agent_cache", "js-live")
    os.makedirs(cache, exist_ok=True)
    path = os.path.abspath(os.path.join(cache, f"widget-{uuid.uuid4().hex}.mjs"))
    atexit.register(lambda: os.path.exists(path) and os.remove(path))
    with open(path, "w", encoding="utf-8") as f:
        f.write(_widget._WIDGET_JS)
    emit({"type": "esm", "path": path})
    emit({"type": "traits", "traits": traits})
    for line in sys.stdin:
        recorder.changed.clear()
        data = json.loads(line)
        if data.get("action") == "__custom":
            controller.on_custom_message(None, data.get("content"), None)
        elif data.get("action") == "__external_propose":
            _external_propose(controller.session)
        else:
            controller.handle(data)
        emit(
            {
                "type": "traits",
                "traits": {k: getattr(recorder, k) for k in recorder.changed},
            }
        )


if __name__ == "__main__":
    main()

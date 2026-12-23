import base64
import io
import json
import zipfile
from types import SimpleNamespace

import pytest

import sempy_labs.playbook._contexts as contexts

SECTIONS_URL = "/v1/workspaces/ws-id/playbooks/pb-id/sections"
CONTEXT_URL = f"{SECTIONS_URL}/My%20Playbook/Sales/_context/Pricing/discount-policy.md"
WS_ID = "9a2f6c1e-4b7d-4e2a-8f3c-5d6e7f8a9b0c"
ITEM_ID = "5b218778-e7a5-4d73-8187-f10824047715"


def _zip(files: dict) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        for name, data in files.items():
            z.writestr(name, data)
    return buffer.getvalue()


@pytest.fixture
def api(monkeypatch):
    state = SimpleNamespace(
        calls=[],
        response=SimpleNamespace(status_code=201, content=b"", json=lambda: {}),
    )
    monkeypatch.setattr(
        contexts,
        "_resolve_playbook",
        lambda *_args: ("WS", "My Playbook", SECTIONS_URL),
    )

    def fake_base_api(**kwargs):
        state.calls.append(kwargs)
        return state.response

    monkeypatch.setattr(contexts, "_base_api", fake_base_api)
    return state


def _create(**kwargs):
    contexts.create_or_update_context(
        "PB",
        "Pricing",
        "discount-policy.md",
        "Discount thresholds.",
        section="Sales",
        **kwargs,
    )


def test_create_with_markdown_text(api):
    _create(content="# Discount policy\n")

    call = api.calls[0]
    assert call["request"] == f"{CONTEXT_URL}?resource=context"
    assert call["method"] == "put"
    assert call["payload"]["content"]["type"] == "text/markdown"
    assert (
        base64.b64decode(call["payload"]["content"]["data"]) == b"# Discount policy\n"
    )


def test_create_infers_zip_content_type(api):
    _create(content=_zip({"SKILL.md": "# Guide"}))

    assert api.calls[0]["payload"]["content"]["type"] == "application/zip"


def test_create_reference_fills_source_type_and_resolves_names(api, monkeypatch):
    monkeypatch.setattr(contexts, "resolve_workspace_id", lambda ws: WS_ID)
    resolved = []

    def fake_resolve_item_id(item, type, workspace):
        resolved.append((item, type, workspace))
        return ITEM_ID

    monkeypatch.setattr(contexts, "resolve_item_id", fake_resolve_item_id)

    _create(
        reference={
            "itemType": "SemanticModel",
            "identifiers": {"workspaceId": "Sales WS", "itemId": "Revenue Model"},
        }
    )

    assert api.calls[0]["payload"]["reference"] == {
        "itemType": "SemanticModel",
        "sourceType": "FabricIQ",
        "identifiers": {"workspaceId": WS_ID, "itemId": ITEM_ID},
    }
    assert resolved == [("Revenue Model", "SemanticModel", WS_ID)]


def test_create_reference_with_ids_skips_lookups(api, monkeypatch):
    monkeypatch.setattr(
        contexts, "resolve_item_id", lambda **_kwargs: pytest.fail("unexpected lookup")
    )
    monkeypatch.setattr(
        contexts, "resolve_workspace_id", lambda _ws: pytest.fail("unexpected lookup")
    )

    _create(
        reference={
            "itemType": "Report",
            "identifiers": {"workspaceId": WS_ID, "itemId": ITEM_ID},
        }
    )

    assert api.calls[0]["payload"]["reference"]["sourceType"] == "FabricIQ"


@pytest.mark.parametrize(
    "kwargs, match",
    [
        (
            {"content": "x", "reference": {"itemType": "Chat", "identifiers": {}}},
            "cannot both",
        ),
        ({"content": b"\xff\xfe", "content_type": "text/plain"}, "UTF-8"),
        (
            {"reference": {"itemType": "Unknown", "identifiers": {}}},
            "Unknown reference",
        ),
        ({"content_type": "text/plain"}, "requires the 'content'"),
    ],
)
def test_create_rejects_invalid_input(api, kwargs, match):
    with pytest.raises(ValueError, match=match):
        _create(**kwargs)
    assert api.calls == []


def test_summary_byte_limit():
    with pytest.raises(ValueError, match="2048 bytes"):
        contexts.update_context("PB", "Pricing", "a.md", "é" * 1025)


@pytest.mark.parametrize("as_base64_json", [False, True])
def test_get_context_content_returns_files(api, as_base64_json):
    package = _zip({"discount-policy.md": "# Discount policy", "img.bin": b"\xff\x00"})
    if as_base64_json:
        encoded = base64.b64encode(package).decode()
        api.response = SimpleNamespace(
            content=json.dumps(encoded).encode(), json=lambda: encoded
        )
    else:
        api.response = SimpleNamespace(
            content=package, json=lambda: pytest.fail("not JSON")
        )

    files = contexts.get_context_content(
        "PB", "Pricing", "discount-policy.md", section="Sales"
    )

    assert api.calls[0]["request"] == f"{CONTEXT_URL}?resource=content"
    assert files == {"discount-policy.md": "# Discount policy", "img.bin": b"\xff\x00"}


def test_get_context_with_reference(api):
    api.response = SimpleNamespace(
        json=lambda: {
            "summary": "Revenue model.",
            "reference": {
                "sourceType": "FabricIQ",
                "itemType": "SemanticModel",
                "identifiers": {"itemId": ITEM_ID},
            },
        }
    )

    df = contexts.get_context("PB", "Pricing", "discount-policy.md", section="Sales")

    assert api.calls[0]["request"] == f"{CONTEXT_URL}?resource=context"
    assert df["Reference Item Type"].iloc[0] == "SemanticModel"
    assert df["Reference Identifiers"].iloc[0] == {"itemId": ITEM_ID}


def test_update_and_delete_context(api):
    contexts.update_context(
        "PB", "Pricing", "discount-policy.md", "New summary.", section="Sales"
    )
    contexts.delete_context("PB", "Pricing", "discount-policy.md", section="Sales")

    assert [(c["method"], c["request"]) for c in api.calls] == [
        ("patch", f"{CONTEXT_URL}?resource=context"),
        ("delete", f"{CONTEXT_URL}?resource=context"),
    ]
    assert api.calls[0]["payload"] == {"summary": "New summary."}

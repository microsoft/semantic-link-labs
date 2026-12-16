"""Interactive Purview sign-in with the device code flow (fallback when the notebook identity
cannot obtain Purview tokens)."""

import json
from types import SimpleNamespace

import pytest

from sempy_labs.migration._purview_to_fabric import _widget
from sempy_labs.migration._purview_to_fabric._auth import (
    NOTEBOOK_IDENTITY_UNSUPPORTED,
    PurviewTokenUnavailable,
    default_token_provider,
    device_code_token_provider,
)
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.test_widget import _stand_in

USER_CODE = "P2FT-ESTC"
SIGN_IN = "https://microsoft.com/devicelogin"


class _FakeDeviceCredential:
    """Stands in for azure.identity.DeviceCodeCredential."""

    instances = []

    def __init__(self, user="adi@contoso.com", oid="oid-adi", fail=False, **options):
        self.options = options
        self.requests = []
        self.token = fakes.fake_jwt(
            {"tid": fakes.TENANT, "upn": user, "oid": oid, "exp": 4102444800}
        )
        self.fail = fail
        _FakeDeviceCredential.instances.append(self)

    def get_token(self, *scopes):
        self.requests.append(scopes)
        self.options["prompt_callback"](SIGN_IN, USER_CODE, "2026-11-29T00:15:00+00:00")
        if self.fail:
            raise RuntimeError(
                "AADSTS53003: Access has been blocked by Conditional Access policies."
            )
        return SimpleNamespace(token=self.token, expires_on=4102444800)


class _NotebookIdentity:
    """The notebook identity as it behaves in Fabric today (verified live)."""

    description = "notebook identity"

    def __call__(self, force_refresh=False):
        raise PurviewTokenUnavailable(
            "The notebook identity cannot obtain a Purview token (INTERNAL_ERROR).",
            NOTEBOOK_IDENTITY_UNSUPPORTED,
        )

    def identity(self):
        return self()


def test_the_device_code_provider_prompts_once_and_keeps_the_token_in_memory():
    prompts = []
    provider = device_code_token_provider(
        fakes.TENANT, prompts.append, credential_factory=_FakeDeviceCredential
    )
    credential = _FakeDeviceCredential.instances[-1]
    assert credential.options["tenant_id"] == fakes.TENANT
    token = provider()
    assert provider() == token and len(credential.requests) == 1
    assert credential.requests[0] == ("https://purview.azure.net/.default",)
    assert prompts == [
        {
            "verification_uri": SIGN_IN,
            "user_code": USER_CODE,
            "expires_on": "2026-11-29T00:15:00+00:00",
        }
    ]
    assert provider.interactive_user is True
    assert provider.identity()["object_id"] == "oid-adi"


def test_default_provider_uses_device_code_when_asked(monkeypatch):
    import azure.identity

    monkeypatch.setattr(azure.identity, "DeviceCodeCredential", _FakeDeviceCredential)
    provider = default_token_provider(
        purview_auth="device_code", tenant_id=fakes.TENANT, prompt=lambda info: None
    )
    assert provider.description == "device code sign-in" and provider.interactive_user


def _controller(device_options=None):
    widget = _stand_in()
    store, fabric = MemoryStateStore(), fakes.FakeFabric()

    def factory(form):
        session, _ = fakes.make_session(
            store=store, fabric=fabric, token=_NotebookIdentity(), fabric_assets=True
        )
        return session

    def device(tenant, prompt):
        return device_code_token_provider(
            tenant,
            prompt,
            credential_factory=lambda **o: _FakeDeviceCredential(
                **(device_options or {}), **o
            ),
        )

    controller = _widget.MigrationController(
        widget, factory, lambda: [], lambda ws: [], device_code_provider=device
    )
    return controller, widget, store


def test_sign_in_is_offered_when_the_notebook_identity_is_refused_and_then_works():
    controller, widget, store = _controller()
    form = {
        "purview_account": fakes.ACCOUNT,
        "lakehouse_id": "lh",
        "auth_mode": "default",
    }
    controller.handle({"action": "connect", "form": form})
    assert widget.connection["blocked"]
    assert widget.connection["purview_auth_failure"] == NOTEBOOK_IDENTITY_UNSUPPORTED
    assert "Sign in to Purview" in _widget._WIDGET_JS

    controller.handle({"action": "device_sign_in", "form": form})
    assert widget.device_code == {
        "state": "signed_in"
    }  # the code is not kept once used
    assert not widget.connection["blocked"]
    assert widget.connection["purview_auth"] == "device code sign-in"
    assert widget.connection["purview_identity"] == "adi@contoso.com"
    controller.handle({"action": "inventory"})
    assert widget.snapshot["status"] == "complete"
    # The token and the user code never reach the state, report, diagnostics or traits.
    token = _FakeDeviceCredential.instances[-1].token
    traits = json.dumps(vars(widget), default=str)
    for text in (
        json.dumps(store.documents, default=str),
        widget.report_md,
        widget.diagnostics,
        traits,
    ):
        assert token not in text and USER_CODE not in text


def test_the_widget_shows_the_code_while_waiting():
    controller, widget, _ = _controller()
    shown = []

    def device(tenant, prompt):
        def record(info):
            prompt(info)
            shown.append(dict(widget.device_code))

        return device_code_token_provider(
            tenant, record, credential_factory=_FakeDeviceCredential
        )

    controller.device_code_provider = device
    form = {
        "purview_account": fakes.ACCOUNT,
        "lakehouse_id": "lh",
        "auth_mode": "device_code",
    }
    controller.handle({"action": "connect", "form": form})
    assert shown == [
        {
            "verification_uri": SIGN_IN,
            "user_code": USER_CODE,
            "expires_on": "2026-11-29T00:15:00+00:00",
            "state": "waiting",
        }
    ]
    assert not widget.connection["blocked"]


def test_signing_in_as_another_user_than_the_fabric_session_is_blocked():
    controller, widget, _ = _controller(
        {"user": "mallory@contoso.com", "oid": "oid-mallory"}
    )
    form = {
        "purview_account": fakes.ACCOUNT,
        "lakehouse_id": "lh",
        "auth_mode": "device_code",
    }
    controller.handle({"action": "connect", "form": form})
    assert widget.connection["blocked"]
    assert "signed in to Purview as mallory@contoso.com" in widget.connection["message"]
    assert "adi@contoso.com" in widget.connection["message"]


def test_a_blocked_device_code_sign_in_is_explained():
    controller, widget, _ = _controller({"fail": True})
    form = {
        "purview_account": fakes.ACCOUNT,
        "lakehouse_id": "lh",
        "auth_mode": "device_code",
    }
    controller.handle({"action": "connect", "form": form})
    assert widget.device_code["state"] == "failed"
    assert "Conditional Access" in widget.device_code["message"]
    assert "Key Vault" in _widget._WIDGET_JS


def test_a_failed_sign_in_leaves_nothing_on_screen_once_a_sign_in_succeeds(caplog):
    import logging

    class Declined(_FakeDeviceCredential):
        def get_token(self, *scopes):
            # As azure-identity does: a warning, then the error.
            logging.getLogger("azure.identity._internal.interactive").warning(
                "DeviceCodeCredential.get_token failed: AADSTS700171: End-user declined"
            )
            raise RuntimeError("AADSTS700171: End-user declined the sign-in.")

    controller, widget, _ = _controller()
    attempts = iter([Declined, _FakeDeviceCredential])
    controller.device_code_provider = lambda tenant, prompt: device_code_token_provider(
        tenant, prompt, credential_factory=lambda **o: next(attempts)(**o)
    )
    form = {
        "purview_account": fakes.ACCOUNT,
        "lakehouse_id": "lh",
        "auth_mode": "device_code",
    }
    with caplog.at_level(logging.WARNING):
        controller.handle({"action": "connect", "form": form})
    assert widget.device_code["state"] == "failed"
    # The tool explains it; azure-identity's own line is not printed below the widget.
    assert not [r for r in caplog.records if r.name.startswith("azure.identity")]
    controller.handle({"action": "device_sign_in", "form": form})
    assert not widget.connection["blocked"]
    assert widget.device_code.get("state") != "failed"
    assert widget.status["kind"] == "success"
    assert "AADSTS700171" not in json.dumps(
        [widget.status, widget.device_code, widget.connection], default=str
    )
    # Running the cell again (a new widget on the same migration state) shows none
    # of it either: nothing about the failed sign-in was saved.
    again, widget2, _ = _controller()
    again.session_factory = controller.session_factory
    again.handle(
        {"action": "connect", "form": dict(form, auth_mode="default"), "auto": True}
    )
    assert "AADSTS" not in json.dumps(
        [widget2.status, widget2.device_code, widget2.connection], default=str
    )
    assert "AADSTS" not in json.dumps(
        controller.session.state.to_document(), default=str
    )


def test_purview_auth_accepts_only_known_values():
    with pytest.raises(ValueError):
        _widget.purview_to_fabric(purview_account="x", purview_auth="password")


def test_the_sign_in_link_is_limited_to_microsoft_sign_in_pages():
    js = _widget._WIDGET_JS
    assert (
        "const SIGN_IN_URL = /^https:\\/\\/(www\\.)?microsoft\\.com\\/devicelogin" in js
    )
    assert 'rel="noopener noreferrer"' in js


def _render_device_code(device_code, connection):
    """Run the widget's device-code banner code in node with the given traits."""

    import re
    import shutil
    import subprocess

    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed")
    js = _widget._WIDGET_JS
    start = js.index("    const SIGN_IN_URL")
    end = js.index("    function deviceCodeCard()")
    snippet = js[start:end]
    assert re.search(r"function drawDeviceCode\(\)", snippet)
    program = (
        "const traits = "
        + json.dumps({"device_code": device_code, "connection": connection})
        + ";\n"
        "const model = { get: (k) => traits[k] };\n"
        "const esc = (v) => String(v ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;');\n"
        'const banner = (kind, icon, html) => `<div class="${kind}">${html}</div>`;\n'
        "const I = { shield: '', alert: '' };\n"
        "const slot = { innerHTML: '' };\n"
        "const $ = (sel) => { if (sel !== '[data-device-code]') throw new Error(sel); return slot; };\n"
        + snippet
        + "\ndrawDeviceCode(); process.stdout.write(slot.innerHTML);\n"
    )
    done = subprocess.run(
        [node, "-e", program], capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr
    return done.stdout


def test_a_device_code_connect_shows_the_code_before_any_connection_exists():
    """Seen in Fabric: choosing device code and clicking Connect never showed the code,
    because the code was drawn only inside the Connection card, which is empty then."""

    controller, widget, _ = _controller()
    rendered = []

    def device(tenant, prompt):
        def record(info):
            prompt(info)
            assert widget.connection == {}  # what the browser has at this moment
            rendered.append(
                _render_device_code(dict(widget.device_code), dict(widget.connection))
            )

        return device_code_token_provider(
            tenant, record, credential_factory=_FakeDeviceCredential
        )

    controller.device_code_provider = device
    form = {
        "purview_account": fakes.ACCOUNT,
        "lakehouse_id": "lh",
        "auth_mode": "device_code",
    }
    controller.handle({"action": "connect", "form": form})
    assert len(rendered) == 1
    assert USER_CODE in rendered[0] and SIGN_IN in rendered[0]
    assert not widget.connection["blocked"]
    js = _widget._WIDGET_JS
    # Drawn on every render, outside the tab panes and the Connection card.
    assert "drawStatus(); drawDeviceCode();" in js
    assert js.index("<div data-device-code></div>") < js.index("${TABS.map(")


# -- Opening the tool: the last Purview sign-in is remembered, the notebook identity is
# not tried in Fabric, and needing a sign-in is a choice rather than an error. ---------


class _CountedNotebookIdentity(_NotebookIdentity):
    notebook_identity = True

    def __init__(self):
        self.calls = 0

    def __call__(self, force_refresh=False):
        self.calls += 1
        return super().__call__(force_refresh)


def _opening(store, actor="adi@contoso.com", monkeypatch=None):
    """A controller as the tool builds it in Fabric: the default mode is the notebook
    identity, Key Vault yields a working service principal."""

    from sempy_labs.migration._purview_to_fabric import _auth

    if monkeypatch is not None:
        monkeypatch.setattr(_auth, "_in_fabric_notebook", lambda: True)
    widget = _stand_in()
    fabric = fakes.FakeFabric(actor=actor)
    seen = {"forms": [], "notebook": []}

    def factory(form):
        seen["forms"].append(dict(form))
        if form.get("auth_mode") == "key_vault":
            token = fakes.FakeTokenProvider()
        else:
            token = _CountedNotebookIdentity()
            seen["notebook"].append(token)
        session, _ = fakes.make_session(
            store=store,
            fabric=fabric,
            token=token,
            migration_id=form.get("migration_id") or None,
            fabric_assets=True,
        )
        return session

    def device(tenant, prompt):
        return device_code_token_provider(
            tenant, prompt, credential_factory=_FakeDeviceCredential
        )

    controller = _widget.MigrationController(
        widget, factory, lambda: [], lambda ws: [], device_code_provider=device
    )
    return controller, widget, seen


KEY_VAULT_FORM = {
    "auth_mode": "key_vault",
    "key_vault_uri": "https://pv2fab-vault.vault.azure.net/",
    "key_vault_tenant_id": "pv2fab-tenant",
    "key_vault_client_id": "pv2fab-client",
    "key_vault_client_secret": "pv2fab-secret",
}
OPEN = {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh", "auth_mode": "default"}


def _auth_decisions(store):
    return [
        d
        for doc in store.documents.values()
        for d in (doc.get("decisions") or [])
        if d.get("choice") == "auth"
    ]


def test_opening_a_new_migration_in_fabric_offers_the_sign_in_choice_without_an_error(
    monkeypatch,
):
    controller, widget, seen = _opening(MemoryStateStore(), monkeypatch=monkeypatch)
    controller.handle({"action": "connect", "form": OPEN, "auto": True})
    # Not tried: Fabric does not issue Purview tokens for the notebook identity.
    assert [t.calls for t in seen["notebook"]] == [0]
    assert widget.connection["blocked"] and widget.connection["purview_sign_in_needed"]
    assert widget.status["kind"] == "info"
    assert "Choose how to sign in to Purview" in widget.status["message"]


def test_the_way_to_connect_is_shown_before_the_migration_state_opens(monkeypatch):
    controller, widget, _ = _opening(MemoryStateStore(), monkeypatch=monkeypatch)
    seen = []
    real = controller.session_factory

    def factory(form):
        session = real(form)
        connect = session.connect

        def connecting(**kwargs):
            seen.append(dict(widget.connection))  # what the browser shows meanwhile
            return connect(**kwargs)

        session.connect = connecting
        return session

    controller.session_factory = factory
    controller.handle({"action": "connect", "form": OPEN, "auto": True})
    assert seen and seen[0]["purview_sign_in_needed"] and seen[0]["opening"]
    assert not widget.connection.get("opening")


def test_default_connect_in_fabric_shows_device_code_before_reading_state(monkeypatch):
    class FreshStateStore(MemoryStateStore):
        def list_migrations(self):
            order.append("read")
            return super().list_migrations()

    order = []
    controller, widget, seen = _opening(FreshStateStore(), monkeypatch=monkeypatch)
    real = controller.device_code_provider

    def device(tenant, prompt):
        def record(info):
            prompt(info)
            assert widget.device_code["state"] == "waiting"
            assert widget.device_code["user_code"] == USER_CODE
            assert widget.form["auth_mode"] == "device_code"
            order.append("prompt")

        return real(tenant, record)

    controller.device_code_provider = device
    controller.handle({"action": "connect", "form": OPEN})
    assert order == ["prompt", "read"]
    assert all(t.calls == 0 for t in seen["notebook"])
    assert widget.device_code["state"] == "signed_in"
    assert not widget.connection["blocked"]
    assert not widget.connection.get("purview_sign_in_needed")


def test_opening_a_saved_migration_opens_it_and_remembers_the_device_code_choice(
    monkeypatch,
):
    store = MemoryStateStore()
    first, widget, _ = _opening(store, monkeypatch=monkeypatch)
    first.handle({"action": "connect", "form": OPEN, "auto": True})
    first.handle({"action": "device_sign_in", "form": OPEN})
    assert not widget.connection["blocked"]
    assert [d["destination"]["value"] for d in _auth_decisions(store)] == [
        {"auth_mode": "device_code"}
    ]

    prompts = len(_FakeDeviceCredential.instances)
    again, widget, seen = _opening(store, monkeypatch=monkeypatch)
    again.handle({"action": "connect", "form": OPEN, "auto": True})
    assert [t.calls for t in seen["notebook"]] == [0]
    # The saved work opens; the remembered sign-in is preselected but not started.
    assert not widget.connection["blocked"]
    assert widget.connection["purview_sign_in_needed"]
    assert widget.form["auth_mode"] == "device_code"
    assert widget.device_code.get("state") != "waiting"
    assert len(_FakeDeviceCredential.instances) == prompts
    assert widget.status["kind"] == "info"
    assert "Opened the saved migration" in widget.status["message"]


def test_a_remembered_key_vault_sign_in_is_used_on_opening_with_secret_names_only(
    monkeypatch,
):
    store = MemoryStateStore()
    first, widget, _ = _opening(store, monkeypatch=monkeypatch)
    first.handle({"action": "connect", "form": dict(OPEN, **KEY_VAULT_FORM)})
    assert widget.connection["source_access"]["available"]
    remembered = [d["destination"]["value"] for d in _auth_decisions(store)]
    assert remembered == [KEY_VAULT_FORM]  # the mode and secret names, nothing else
    # Connecting again the same way records nothing new.
    first.handle({"action": "connect", "form": dict(OPEN, **KEY_VAULT_FORM)})
    assert len(_auth_decisions(store)) == 1

    again, widget, seen = _opening(store, monkeypatch=monkeypatch)
    again.handle({"action": "connect", "form": OPEN, "auto": True})
    assert seen["forms"][-1]["auth_mode"] == "key_vault"
    assert widget.form["key_vault_client_secret"] == "pv2fab-secret"
    assert widget.connection["source_access"]["available"]
    assert not widget.connection.get("purview_sign_in_needed")
    assert widget.status["kind"] == "success"


def test_a_sign_in_remembered_with_a_clear_tenant_is_keyed_and_still_used(
    monkeypatch,
):  # AC-42.10
    from sempy_labs.migration._purview_to_fabric._contract import identity_key

    store = MemoryStateStore()
    first, _, _ = _opening(store, monkeypatch=monkeypatch)
    first.handle({"action": "connect", "form": dict(OPEN, **KEY_VAULT_FORM)})
    # As earlier releases saved it: the tenant in clear inside the subject.
    (record,) = _auth_decisions(store)
    assert record["source_key"].startswith(f"auth|{identity_key(fakes.TENANT)}|")
    record["source_key"] = record["source_key"].replace(
        identity_key(fakes.TENANT), fakes.TENANT
    )

    again, widget, seen = _opening(store, monkeypatch=monkeypatch)
    again.handle({"action": "connect", "form": OPEN, "auto": True})
    assert seen["forms"][-1]["auth_mode"] == "key_vault"
    assert not any(fakes.TENANT in d["source_key"] for d in _auth_decisions(store))
    assert len(_auth_decisions(store)) == 1  # re-keyed, not remembered again


def test_another_person_does_not_get_someone_elses_sign_in(monkeypatch):
    store = MemoryStateStore()
    first, _, _ = _opening(store, monkeypatch=monkeypatch)
    first.handle({"action": "connect", "form": dict(OPEN, **KEY_VAULT_FORM)})

    other, widget, seen = _opening(store, "ren@contoso.com", monkeypatch)
    other.handle({"action": "connect", "form": OPEN, "auto": True})
    assert [f["auth_mode"] for f in seen["forms"]] == ["default"]
    assert widget.form["auth_mode"] == "default"
    assert widget.connection["purview_sign_in_needed"]


def test_real_connection_problems_stay_blocking_errors_on_opening(monkeypatch):
    controller, widget, _ = _opening(MemoryStateStore(), monkeypatch=monkeypatch)
    controller.handle(
        {"action": "connect", "form": dict(OPEN, migration_id="missing"), "auto": True}
    )
    assert widget.connection["blocked"]
    assert not widget.connection["purview_sign_in_needed"]
    assert "was not found" in widget.connection["message"]
    assert widget.status["kind"] == "error"


def test_the_sign_in_choice_is_a_neutral_card_with_both_ways():
    js = _widget._WIDGET_JS
    start = js.index("    function deviceCodeCard()")
    card = js[start : js.index("    function drawConnection()")]  # noqa: E203
    assert 'data-testid="purview-sign-in-choice"' in card
    assert 'banner("info"' in card and 'banner("error"' not in card
    assert "data-device-sign-in" in card and "data-choose-key-vault" in card
    assert "c.blocked && !c.purview_sign_in_needed" in js
    assert 'dispatch("connect", { form: Object.assign({}, s.form), auto: true })' in js

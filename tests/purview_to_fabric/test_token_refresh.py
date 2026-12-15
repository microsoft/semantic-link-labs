"""A token that expires mid-run is refreshed, never a stopped run (demo: 2 of 5 runs of
about 3.5 minutes stopped with "Fabric refused the notebook's sign-in")."""

import pytest
import requests

from sempy_labs.migration._purview_to_fabric import _fabric
from sempy_labs.migration._purview_to_fabric._fabric import (
    FabricOperationError,
    SemanticLinkFabricAdapter,
    retry_on_expired_token,
)
from tests.purview_to_fabric import fakes


class ExpiringCredential:
    """The notebook credential: each request asks it for a token; after ``lifetime``
    requests the token it hands out has expired once (Fabric answers 401), and the
    next request gets a fresh one. ``refuse`` makes every token refused for writes."""

    def __init__(self, lifetime, expire_on_write=None):
        self.lifetime = lifetime
        self.expire_on_write = expire_on_write
        self.requests = 0
        self.writes = 0
        self.issued = 1
        self.refused = 0
        self.refuse = False
        self.stale = False

    def send(self, name=""):
        self.requests += 1
        write = name.startswith(_fabric._WRITE_PREFIXES)
        self.writes += write
        if self.stale:
            # The request after a refusal asks again and gets a fresh token.
            self.stale = False
            self.issued += 1
        if (
            (self.refuse and write)
            or self.requests == self.lifetime
            or (write and self.writes == self.expire_on_write)
        ):
            self.refused += 1
            self.stale = True
            response = requests.Response()
            response.status_code = 401
            error = requests.HTTPError(
                '401 {"error": {"code": "TokenExpired", "message": "Access token has '
                'expired."}}',
                response=response,
            )
            error.status_code = 401
            raise error


class ExpiringFabric(fakes.FakeFabric):
    """Every Fabric call is a request made with the credential's current token, through
    the same wrapper the Semantic Link adapter uses for every REST call."""

    _PLAIN = {"actor", "tenant_id", "is_service_principal", "credential"}

    def __getattribute__(self, name):
        attr = super().__getattribute__(name)
        if name.startswith("_") or name in ExpiringFabric._PLAIN or not callable(attr):
            return attr
        credential = super().__getattribute__("credential")

        def request(*args, **kwargs):
            def send():
                credential.send(name)
                return attr(*args, **kwargs)

            return SemanticLinkFabricAdapter._call(send, write=True)

        return request


@pytest.fixture(autouse=True)
def _no_pause(monkeypatch):
    monkeypatch.setattr(_fabric, "AUTH_RETRY_DELAY_SECONDS", 0)


def _session(fabric):
    session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
    session.connect()
    session.inventory()
    session.plan()
    session.approve()
    return session


def test_a_token_that_expires_mid_run_is_refreshed_and_the_run_finishes():
    clean = _session(fakes.FakeFabric())
    expected = clean.execute()
    assert expected["applied"] and not expected["stopped"]

    fabric = ExpiringFabric()
    fabric.credential = ExpiringCredential(lifetime=10**9)
    session = _session(fabric)
    # The token expires in the middle of the run: once while re-checking the approved
    # changes, and once on the run's third write (create_domain is retried as is).
    fabric.credential.lifetime = fabric.credential.requests + 15
    fabric.credential.expire_on_write = 3
    summary = session.execute()
    assert fabric.credential.refused == 2 and fabric.credential.issued == 3
    assert summary["stopped"] is None and not summary["failed"]
    assert len(summary["applied"]) == len(expected["applied"])


def test_a_fresh_token_that_is_refused_too_stops_the_run_with_the_sign_in_message():
    fabric = ExpiringFabric()
    fabric.credential = ExpiringCredential(lifetime=10**9)
    session = _session(fabric)
    fabric.credential.refuse = True
    summary = session.execute()
    assert summary["stopped"] == "auth"
    assert fabric.credential.refused == 2  # the request, and once with a fresh token


def test_only_a_refused_sign_in_is_retried_once():
    calls = []

    def denied():
        calls.append(1)
        response = requests.Response()
        response.status_code = 403
        error = requests.HTTPError("403 Forbidden", response=response)
        error.status_code = 403
        raise error

    with pytest.raises(requests.HTTPError):
        retry_on_expired_token(denied, sleep=lambda s: None)
    assert len(calls) == 1
    attempts = iter([FabricOperationError("auth", "x", 401), None])

    def flaky():
        error = next(attempts)
        if error:
            raise requests.HTTPError("401 TokenExpired", response=None)
        return "ok"

    assert retry_on_expired_token(flaky, sleep=lambda s: None) == "ok"

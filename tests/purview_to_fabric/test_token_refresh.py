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
    monkeypatch.setattr(_fabric, "AUTH_RETRY_DELAYS", (0, 0, 0))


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
    # The request, then three more tries, each with the cached tokens forgotten.
    assert fabric.credential.refused == 4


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


def _jwt(exp, nonce):
    import base64
    import json

    def part(d):
        return base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")

    return f"{part({'alg': 'none'})}.{part({'exp': exp, 'n': nonce})}.sig"


def _refused(status=401, text='{"error": {"code": "TokenExpired"}}'):
    response = requests.Response()
    response.status_code = status
    error = requests.HTTPError(f"{status} {text}", response=response)
    error.status_code = status
    return error


def test_the_retry_forgets_a_kept_token_instead_of_offering_it_again():
    import time

    from sempy_labs.migration._purview_to_fabric._auth import CachedTokenProvider

    issued = iter([_jwt(time.time() + 3600, 1), _jwt(time.time() + 3600, 2)])
    # Valid for an hour by its expiry, so without forgetting it would be kept.
    provider = CachedTokenProvider(lambda: (next(issued), None), "test")
    first = provider()

    def call():
        if provider() == first:
            raise _refused()
        return "ok"

    assert retry_on_expired_token(call, sleep=lambda s: None) == "ok"


def test_a_refused_sign_in_names_the_service_the_status_and_the_stale_token():
    import time

    stale = _jwt(time.time() - 40, 1)
    calls = []

    def call():
        calls.append(1)
        raise _refused()

    with pytest.raises(FabricOperationError) as raised:
        SemanticLinkFabricAdapter._call(call, write=True)
    assert len(calls) == 4
    with pytest.raises(requests.HTTPError) as raw:
        retry_on_expired_token(call, sleep=lambda s: None, token=lambda: stale)
    diagnosis = raw.value.pv2fab_auth_diagnosis
    assert "Fabric REST API, HTTP 401, TokenExpired" in diagnosis
    assert "the next token had already expired" in diagnosis
    assert "the credential handed out the same token again" in diagnosis
    error = _fabric.classify_fabric_error(raw.value, True)
    assert error.kind == "auth" and "Fabric REST API, HTTP 401" in error.technical
    assert any(
        e["audience"] == "Fabric REST API" and e["status"] == 401
        for e in _fabric.AUTH_EVENTS
    )
    assert raised.value.kind == "auth"


def test_a_graph_refusal_inside_a_fabric_call_is_named_graph_and_retried_once_over():
    calls = []

    def graph(method, request, body=None):
        calls.append(request)
        raise _refused(text='{"error": {"code": "InvalidAuthenticationToken"}}')

    send = _fabric._fresh_token_retry(graph, _fabric.GRAPH_AUDIENCE)
    with pytest.raises(FabricOperationError) as raised:
        SemanticLinkFabricAdapter._call(lambda: send("post", "$batch"))
    # Four tries in all: the outer retry only, never four times four.
    assert len(calls) == 4
    assert raised.value.kind == "auth"
    assert raised.value.detail.startswith("Microsoft Graph refused the sign-in")
    assert "InvalidAuthenticationToken" in raised.value.technical


@pytest.mark.parametrize(
    "status,text",
    [
        (403, "token has expired"),
        (429, "TokenExpired"),
        (400, "AADSTS7000215: Invalid client secret provided."),
    ],
)
def test_a_denial_a_throttle_or_a_rejected_connection_credential_is_not_a_sign_in(
    status, text
):
    calls = []

    def call():
        calls.append(1)
        raise _refused(status, text)

    with pytest.raises(requests.HTTPError) as raised:
        retry_on_expired_token(call, sleep=lambda s: None)
    assert len(calls) == 1
    assert _fabric.classify_fabric_error(raised.value, True).kind != "auth"

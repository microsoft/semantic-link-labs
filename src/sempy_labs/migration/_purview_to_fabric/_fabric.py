"""Fabric side of the migration: identity, workspace scope and permission preflight.

The default adapter reuses Semantic Link Labs' own Fabric functions and
``_base_api`` (with Service Principal support), rather than a separate HTTP
stack. Where an existing Semantic Link Labs wrapper cannot return what a
safeguard needs (a created ID, a tag's scope, per-item label results), the
same documented endpoint is called through ``_base_api``.
"""

import collections
import contextlib
import hashlib
import json
import logging
import re
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric._auth import (
    forget_cached_tokens,
    identity_from_claims,
    jwt_claims,
)
from sempy_labs.migration._purview_to_fabric._contract import (
    AUTHORIZED,
    DENIED_PERMISSION,
    UNKNOWN,
)
from sempy_labs.migration._purview_to_fabric._redaction import safe_detail
from sempy_labs.migration._purview_to_fabric._quiet import quiet_output

DOMAIN_NAME_LIMIT = 40
DESCRIPTION_LIMIT = 256
TAG_NAME_LIMIT = 40
TAGS_PER_ITEM = 10
TENANT_TAG_LIMIT = 10000
LABEL_BATCH_LIMIT = 2000
# Fabric's "no default label" value for a domain's defaultLabelId.
EMPTY_LABEL_ID = "00000000-0000-0000-0000-000000000000"


class Unverifiable(Exception):
    """A destination fact cannot be established through a documented read."""


class FabricOperationError(Exception):
    """A classified Fabric failure.

    ``kind`` is one of ``"denied"`` (401/403), ``"unsupported"`` (the item API
    refuses this item type), ``"throttled"`` (429, with
    ``retry_after`` seconds), ``"not_found"``, ``"conflict"``, ``"invalid"``,
    ``"uncertain"`` (timeout, transport error or 5xx on a write: the change may
    have been applied), ``"auth"`` (the identity's sign-in was refused or expired:
    nothing reached Fabric; ``technical`` keeps the service's text) or ``"failed"``.
    """

    def __init__(
        self,
        kind: str,
        detail: str,
        status: Optional[int] = None,
        retry_after: Optional[float] = None,
    ):
        super().__init__(detail)
        self.kind = kind
        self.status = status
        self.retry_after = retry_after
        self.detail = detail
        self.technical: Optional[str] = None


AUTH_FAILURE_TEXT = (
    "Fabric refused the notebook's sign-in (the session's token expired or was "
    "revoked). Nothing was changed. Restart the session, sign in again, and run "
    "Execute again."
)
# Sign-in failures: Entra ID errors (AADSTS...), and azure-identity's token errors.
_AUTH_FAILURE = re.compile(
    r"AADSTS\d+|ClientAuthenticationError|CredentialUnavailableError|"
    r"AuthenticationRequiredError|InvalidAuthenticationToken|TokenExpired|"
    r"token (?:has )?expired|access pass could not be found",
    re.I,
)


def is_auth_failure(exc: BaseException) -> bool:
    """Whether a call failed because the identity's sign-in was refused or expired
    (not a missing permission): no request reached Fabric's data. A 403 or a 429 is
    never one, whatever its text says."""

    status = http_status_of(exc)
    if status is not None and status not in (400, 401):
        return False
    text = f"{type(exc).__name__}: {exc}"
    if status == 400 and not _CREDENTIAL_ERROR.search(type(exc).__name__):
        # A 400 from the service itself (for example a connection's own credential
        # rejected with AADSTS...) is about the request, not this session's sign-in.
        return False
    return bool(_AUTH_FAILURE.search(text))


_CREDENTIAL_ERROR = re.compile(
    r"ClientAuthenticationError|CredentialUnavailableError|AuthenticationRequiredError",
    re.I,
)

# Pauses before asking for a fresh token again once a token was refused (seen in the
# demo: a 3.5-minute run stopped on a refused notebook token, and running again a few
# times finished it; with a Temporary Access Pass the token service also answers
# AADSTS130507 for a few seconds). A refusal changes nothing, so retrying is safe.
AUTH_RETRY_DELAYS: Tuple[float, ...] = (1.0, 5.0, 15.0)
FABRIC_AUDIENCE = "Fabric REST API"
GRAPH_AUDIENCE = "Microsoft Graph"
# The latest refusals and refreshes in this process (audience, HTTP status, error
# code, the next token's remaining lifetime), for the run summary and diagnostics.
AUTH_EVENTS: "collections.deque[Dict[str, Any]]" = collections.deque(maxlen=200)
_auth_logger = logging.getLogger("sempy_labs.migration.purview_to_fabric.auth")
_TENANT_LOOKUP_TIMEOUT = 5.0
_RETRYING = threading.local()
_AUTH_CODE = re.compile(
    r"AADSTS\d+|TokenExpired|ExpiredAuthenticationToken|InvalidAuthenticationToken|"
    r"AuthenticationRequiredError|CredentialUnavailableError|ClientAuthenticationError|"
    r"access pass could not be found",
    re.I,
)


def _sign_in_domain(claims: Dict[str, Any]) -> Optional[str]:
    """The verified domain of the signed-in user's name (the part after the last @),
    which names the tenant the token was issued in, also for guests
    (``alice_contoso.com#EXT#@fabrikam.onmicrosoft.com``)."""

    for key in ("upn", "unique_name", "preferred_username"):
        value = str(claims.get(key) or "")
        domain = value.rpartition("@")[2].strip().lower()
        if "@" in value and "." in domain:
            return domain
    return None


def _notebook_fabric_token() -> Optional[str]:
    """The token the next Fabric request will use: the service principal's, or the
    notebook identity's from ``notebookutils``."""

    from sempy_labs._authentication import token_provider

    service_principal = token_provider.get()
    if service_principal is not None:
        return service_principal.get_token("pbi").token
    import notebookutils

    return notebookutils.credentials.getToken("pbi")


def _tag(exc: BaseException, audience: str, token: Optional[Callable[[], Any]]):
    # The innermost call names the audience (a Graph request inside a Fabric call).
    if getattr(exc, "pv2fab_audience", None) is None:
        try:
            exc.pv2fab_audience = audience  # type: ignore[attr-defined]
            exc.pv2fab_token = token  # type: ignore[attr-defined]
        except Exception:
            pass


def _token_facts(token: Optional[Callable[[], Any]]) -> Dict[str, Any]:
    if token is None:
        return {}
    try:
        value = token()
    except Exception as exc:
        return {"token_error": safe_detail(f"{type(exc).__name__}: {exc}", 200)}
    if not value:
        return {"token_error": "no token was returned"}
    exp = jwt_claims(value).get("exp")
    return {
        "fingerprint": hashlib.sha256(value.encode("utf-8")).hexdigest()[:12],
        "expires_in": int(float(exp) - time.time()) if exp else None,
    }


def describe_auth_event(event: Dict[str, Any]) -> str:
    """One line: which service refused which sign-in, and what the next token was."""

    parts = [event.get("audience") or FABRIC_AUDIENCE]
    status = event.get("status")
    parts.append(f"HTTP {status}" if status else "no HTTP response (token request)")
    if event.get("code"):
        parts.append(str(event["code"]))
    text = ", ".join(parts)
    left = event.get("expires_in")
    if event.get("token_error"):
        text += f"; the next token could not be read ({event['token_error']})"
    elif left is not None:
        text += (
            f"; the next token had already expired {-left} s ago"
            if left <= 0
            else f"; the next token is valid for {left} s"
        )
    if event.get("same_token"):
        text += "; the credential handed out the same token again"
    return text


def _record_auth_event(event: Dict[str, Any]) -> None:
    from sempy_labs.migration._purview_to_fabric._timings import message

    event["at"] = time.time()
    AUTH_EVENTS.append(event)
    line = f"sign-in {event['outcome']} (try {event['attempt']}): {describe_auth_event(event)}"
    _auth_logger.warning("Purview to Fabric: %s", line)
    message(line)


def retry_on_expired_token(
    fn: Callable[[], Any],
    sleep=None,
    audience: str = FABRIC_AUDIENCE,
    token: Optional[Callable[[], Any]] = None,
) -> Any:
    """Call ``fn``; when the sign-in is refused (an expired or revoked token, or HTTP
    401) forget every token kept in this process and call it again, after the pauses
    in ``AUTH_RETRY_DELAYS``. Each call asks the credential for its token again (the
    notebook credential, a service principal or the Purview sign-in). A refusal is
    answered before anything is changed, so repeating a write is safe. Each refusal is
    recorded (audience, HTTP status, code, the next token's lifetime, and whether the
    credential handed out the same token again); the last refusal is raised with that
    diagnosis in ``pv2fab_auth_diagnosis``. A retry inside another retry (a Graph request
    inside a Fabric call) only names its audience and leaves retrying to the outer one.
    """

    if getattr(_RETRYING, "active", False):
        try:
            return fn()
        except Exception as exc:
            _tag(exc, audience, token)
            raise
    _RETRYING.active = True
    try:
        previous = None
        refusals: List[Dict[str, Any]] = []
        for attempt in range(1, len(AUTH_RETRY_DELAYS) + 2):
            try:
                result = fn()
            except Exception as exc:
                _tag(exc, audience, token)
                if not (is_auth_failure(exc) or http_status_of(exc) == 401):
                    raise
                text = f"{type(exc).__name__}: {exc}"
                code = _AUTH_CODE.search(text)
                facts = _token_facts(getattr(exc, "pv2fab_token", token))
                last = attempt > len(AUTH_RETRY_DELAYS)
                event = {
                    "audience": getattr(exc, "pv2fab_audience", None) or audience,
                    "status": http_status_of(exc),
                    "code": code.group(0) if code else type(exc).__name__,
                    "attempt": attempt,
                    "outcome": "refused" if last else "retrying",
                    "expires_in": facts.get("expires_in"),
                    "token_error": facts.get("token_error"),
                    "same_token": bool(
                        previous and previous == facts.get("fingerprint")
                    ),
                }
                previous = facts.get("fingerprint")
                refusals.append(event)
                _record_auth_event(event)
                if last:
                    try:
                        exc.pv2fab_auth_diagnosis = "; then ".join(  # type: ignore[attr-defined]
                            dict.fromkeys(describe_auth_event(e) for e in refusals)
                        )
                    except Exception:
                        pass
                    raise
                from sempy_labs.migration._purview_to_fabric._timings import note

                note("auth.token_refreshed")
                forget_cached_tokens()
                (sleep or time.sleep)(AUTH_RETRY_DELAYS[attempt - 1])
                continue
            if refusals:
                _record_auth_event(
                    dict(refusals[-1], outcome="refreshed", attempt=attempt)
                )
            return result
    finally:
        _RETRYING.active = False


def _fresh_token_retry(
    send: Callable[..., Any],
    audience: str = FABRIC_AUDIENCE,
    token: Optional[Callable[[], Any]] = None,
) -> Callable[..., Any]:
    """``send`` repeated with a fresh token when its token was refused."""

    def sending(*args, **kwargs):
        return retry_on_expired_token(
            lambda: send(*args, **kwargs), audience=audience, token=token
        )

    return sending


def classify_fabric_error(exc: BaseException, write: bool) -> FabricOperationError:
    if isinstance(exc, FabricOperationError):
        return exc
    if is_auth_failure(exc):
        diagnosis = getattr(exc, "pv2fab_auth_diagnosis", None)
        audience = getattr(exc, "pv2fab_audience", None) or FABRIC_AUDIENCE
        text = AUTH_FAILURE_TEXT
        if audience != FABRIC_AUDIENCE:
            text = text.replace(
                "Fabric refused the notebook's sign-in",
                f"{audience} refused the sign-in",
                1,
            )
        error = FabricOperationError("auth", text, http_status_of(exc))
        error.technical = safe_detail(
            (f"Refused: {diagnosis}. " if diagnosis else f"Refused: {audience}. ")
            + f"{type(exc).__name__}: {exc}",
            2000,
        )
        error.diagnosis = diagnosis or audience
        return error
    status = http_status_of(exc)
    service = service_message(exc)
    detail = safe_detail(service, 600) if service else safe_detail(str(exc), 300)
    if status in (401, 403):
        if "FeatureNotAvailable" in str(exc):
            # Seen live: Get/Update Item refuse some item types (e.g. Dashboard).
            return FabricOperationError(
                "unsupported",
                "The Fabric item API does not support this item type "
                f"(FeatureNotAvailable). {detail}",
                status,
            )
        if "ItemHasProtectedLabel" in str(exc):
            # Seen live: items under a protected default label refuse API reads.
            detail = (
                "The item has a protected sensitivity label, so its details cannot be read "
                f"or changed through the API with your access (ItemHasProtectedLabel). {detail}"
            )
        return FabricOperationError("denied", detail, status)
    if status == 429:
        response = getattr(exc, "response", None)
        headers = getattr(response, "headers", None) or {}
        try:
            retry_after = float(headers.get("Retry-After") or 60)
        except (TypeError, ValueError):
            retry_after = 60.0
        return FabricOperationError("throttled", detail, status, retry_after)
    if status == 404:
        return FabricOperationError("not_found", detail, status)
    if status == 409:
        return FabricOperationError("conflict", detail, status)
    if status is not None and 400 <= status < 500:
        return FabricOperationError("invalid", detail, status)
    # 5xx, timeouts and transport errors: a write may have been applied.
    return FabricOperationError("uncertain" if write else "failed", detail, status)


def service_message(exc: BaseException) -> Optional[str]:
    """Fabric's own explanation of a failed call: ``errorCode: message`` plus its
    ``moreDetails`` (seen live: a 400 whose message was cut off mid-'errorCode' while
    'Shortcut name cannot contain ...' sat in moreDetails). None when there is none."""

    body: Any = None
    response = getattr(exc, "response", None)
    if response is not None:
        try:
            body = response.json()
        except Exception:
            body = None
    if not isinstance(body, dict):
        text = str(exc)
        start, end = text.find("{"), text.rfind("}")
        if 0 <= start < end:
            try:
                body = json.loads(text[start : end + 1])  # noqa: E203
            except ValueError:
                body = None
    if not isinstance(body, dict):
        return None
    error = body.get("error") if isinstance(body.get("error"), dict) else body
    code, message = error.get("errorCode") or error.get("code"), error.get("message")
    if not (code or message):
        return None
    details = [
        str(d.get("message"))
        for d in error.get("moreDetails") or []
        if isinstance(d, dict) and d.get("message") and d.get("message") != message
    ]
    text = ": ".join(str(x) for x in (code, message) if x)
    return text + (f" ({'; '.join(details)})" if details else "")


def graph_problem(exc: "FabricOperationError", via: str) -> str:
    """Why a Microsoft Graph group lookup failed: the identity tried, the kind and
    HTTP status, Graph's message and what would help (FR-88)."""

    if exc.kind == "token":
        return f"{via} could not get a Microsoft Graph token: {exc.detail}"
    status = f", HTTP {exc.status}" if exc.status else ""
    hint = ""
    if exc.kind == "denied":
        hint = (
            "; a service principal needs the Microsoft Graph application permission "
            "Group.Read.All, and a person's account needs to be allowed to read groups"
        )
    return (
        f"Microsoft Graph refused the group lookup with {via} ({exc.kind}{status}: "
        f"{safe_detail(exc.detail, 200)}){hint}"
    )


def http_status_of(exc: BaseException) -> Optional[int]:
    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(exc, "status", None)
    return status if isinstance(status, int) else None


def check_from_probe(probe, denied_statuses=(401, 403)) -> Tuple[str, Optional[str]]:
    """Run a read probe and map its result to authorized / denied / unknown."""

    try:
        probe()
        return AUTHORIZED, None
    except Exception as exc:
        status = http_status_of(exc)
        if status in denied_statuses:
            return DENIED_PERMISSION, f"HTTP {status}"
        return UNKNOWN, safe_detail(str(exc), 200)


class FabricReadCache:
    """Fabric reads made while planning, reused by later plans of the same identity.

    Planning reads the same items, tags and domains every time; with a cache a
    re-plan does not repeat dozens of requests. Entries expire after
    ``ttl_seconds`` and the whole cache is cleared by :meth:`invalidate`, which
    sessions call after every execution, undo, inventory and connect. Writes never
    rely on it: each write re-reads its destination first.

    Parameters
    ----------
    ttl_seconds : float, default=120
        How long a read is reused; 0 or less turns reuse off.
    keep_seconds : float, default=0
        How long reads are kept for a re-plan that only a recorded decision caused
        (see :meth:`reusing`): nothing in Fabric changed, so the reads of the last plan
        stand, as an incremental re-plan reuses them.
    """

    # Outcomes that do not change by asking again soon; others are retried.
    _CACHED_ERRORS = ("denied", "not_found", "unsupported", "invalid")

    def __init__(
        self, ttl_seconds: float = 120.0, clock=None, keep_seconds: float = 0.0
    ):
        import time

        self.ttl_seconds = float(ttl_seconds)
        self.keep_seconds = float(keep_seconds)
        self._clock = clock or time.monotonic
        self._entries: Dict[Any, Tuple[float, bool, Any]] = {}
        self._reuse = 0
        self.hits = 0
        self.misses = 0

    @contextlib.contextmanager
    def reusing(self):
        """Reuse reads up to ``keep_seconds`` old meanwhile (a re-plan for a decision)."""

        self._reuse += 1
        try:
            yield
        finally:
            self._reuse -= 1

    def invalidate(self, ids=None) -> None:
        """Forget cached reads; with ``ids``, only tenant-wide reads and reads of those IDs."""

        if ids is None:
            self._entries.clear()
            return
        wanted = {str(i).lower() for i in ids if i}
        for key in list(self._entries):
            # An entry is about its most specific ID: the item of get_item(ws, item).
            found = _GUID_TEXT.findall((key[1] + key[2]).lower())
            if key[0] in _TENANT_READS or (found and found[-1] in wanted):
                del self._entries[key]

    def get(self, key: Any, read):
        import copy

        now = self._clock()
        if self.ttl_seconds <= 0 and self.keep_seconds <= 0:
            return read()
        limit = self.ttl_seconds
        if self._reuse and self.keep_seconds > limit:
            limit = self.keep_seconds
        entry = self._entries.get(key)
        if entry is None or limit <= 0 or now - entry[0] > limit:
            self.misses += 1
            try:
                entry = (now, True, read())
            except Unverifiable as exc:
                entry = (now, False, exc)
            except FabricOperationError as exc:
                if exc.kind not in self._CACHED_ERRORS:
                    raise
                entry = (now, False, exc)
            self._entries[key] = entry
        else:
            self.hits += 1
        if not entry[1]:
            raise entry[2]
        return copy.deepcopy(entry[2])


# Reads whose answer only changes through writes; mirroring status is polled, so not cached.
CACHED_READS = frozenset(
    {
        "list_workspaces",
        "workspace_roles",
        "get_item",
        "list_workspace_items",
        "find_items_by_name",
        "list_domains",
        "get_workspace_domain",
        "list_tags",
        "list_labels",
        "get_item_label",
        "get_domain_default_label",
        "workspace_name",
        "list_domain_workspaces",
        "list_tag_assignments",
        "get_connection",
        "list_lakehouse_tables",
        "list_mirrored_databases",
        "get_mirror_definition",
        "list_databricks_catalogs",
        "get_shortcut",
        "list_shortcuts",
        "find_groups",
    }
)
# The tenant's admin item list, reused briefly by tag-use scans (see _scan_tag_uses).
_ADMIN_ITEMS: Dict[str, Any] = {}
# Tenant-wide reads that any write may change.
_GUID_TEXT = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_TENANT_READS = frozenset(
    {
        "list_domains",
        "list_tags",
        "list_labels",
        "list_tag_assignments",
        "list_domain_workspaces",
        "get_domain_default_label",
        "list_databricks_catalogs",
        "workspace_roles",
    }
)


class CachedReadsFabric:
    """A Fabric adapter whose planning reads go through a :class:`FabricReadCache`.

    Any write call is passed through and clears the cache first.
    """

    def __init__(self, fabric: "FabricAdapter", cache: FabricReadCache):
        self._fabric = fabric
        self._cache = cache
        # Entra groups the session's saved plan resolved, by name (casefolded): used
        # when groups cannot be looked up now (see find_groups).
        self.remembered_groups: Dict[str, Dict[str, Any]] = {}

    def find_groups(self, names):
        """Groups by name. When they cannot be looked up now (a kernel without the
        Purview sign-in has no Graph credential), the groups the saved plan resolved
        are used, so the same inventory plans the same domain settings in every kernel
        (a second kernel deferred a domain role the first had recommended)."""

        key = ("find_groups", repr((names,)), repr([]))
        found = self._cache.get(key, lambda: self._fabric.find_groups(names))
        if found is None and self.remembered_groups:
            from sempy_labs.migration._purview_to_fabric._timings import note

            note("groups.remembered")
            return [
                dict(self.remembered_groups[str(n).casefold()])
                for n in names
                if str(n).casefold() in self.remembered_groups
            ]
        return found

    def __getattr__(self, name: str):
        attr = getattr(self._fabric, name)
        if not callable(attr):
            return attr
        if name in CACHED_READS:

            def cached(*args, **kwargs):
                key = (name, repr(args), repr(sorted(kwargs.items())))
                return self._cache.get(key, lambda: attr(*args, **kwargs))

            return cached

        if not name.startswith(_WRITE_PREFIXES):
            return attr

        def passthrough(*args, **kwargs):
            self._cache.invalidate()
            return attr(*args, **kwargs)

        return passthrough


_WRITE_PREFIXES = (
    "create_",
    "update_",
    "assign_",
    "unassign_",
    "set_",
    "apply_",
    "unapply_",
    "delete_",
    "start_",
    "stop_",
)


def workspace_principal(assignment: Dict[str, Any]) -> Dict[str, Any]:
    """One Workspaces - List Workspace Role Assignments entry as an assignee row.

    ``object_id`` is the principal's object in the Fabric tenant (for a B2B guest,
    the guest object), which is the ``oid`` of that person's Fabric token.
    """

    principal = assignment.get("principal") or {}
    kind = principal.get("type") or "User"
    upn = (principal.get("userDetails") or {}).get("userPrincipalName")
    return {
        "object_id": str(principal.get("id") or assignment.get("id") or ""),
        "type": kind,
        "name": principal.get("displayName") or upn or principal.get("id"),
        "upn": upn,
        "role": assignment.get("role"),
        "assignment_id": assignment.get("id"),
    }


class FabricAdapter:
    """Interface of the Fabric side; replaced by a fake in tests and previews."""

    def tenant_id(self) -> Optional[str]:
        raise NotImplementedError

    def actor(self) -> Dict[str, Optional[str]]:
        """Non-secret identity of the current user or service principal."""

        raise NotImplementedError

    def resolve_workspace(self, workspace: Optional[str]) -> Tuple[str, str]:
        raise NotImplementedError

    def list_workspaces(self) -> List[Dict[str, str]]:
        """Workspaces the current identity can access."""

        raise NotImplementedError

    def list_workspace_principals(self, workspace_id: str) -> List[Dict[str, Any]]:
        """Principals with a role on a workspace (see :func:`workspace_principal`)."""

        raise NotImplementedError

    def notebook_session_timeout(self) -> Optional[int]:
        """Idle minutes before the notebook's Spark session stops (None if unknown)."""

        return None

    def probe_admin_domains(self) -> None:
        """Read tenant domains (requires Fabric administrator); raise on failure."""

        raise NotImplementedError

    def probe_tags(self) -> None:
        """Read tenant tags; raise on failure."""

        raise NotImplementedError

    # -- Phase 2 reads (raise FabricOperationError or Unverifiable) ----------
    def is_service_principal(self) -> bool:
        """Whether writes run as a service principal rather than a user."""

        return False

    def get_item(self, workspace_id: str, item_id: str) -> Optional[Dict[str, Any]]:
        """``{id, type, displayName, description, workspaceId, tags}`` or None if absent."""

        raise NotImplementedError

    def list_workspace_items(self, workspace_id: str) -> List[Dict[str, Any]]:
        raise NotImplementedError

    def find_items_by_name(self, name: str) -> List[Dict[str, Any]]:
        """Items with this display name in the workspaces the identity can access."""

        raise NotImplementedError

    def list_domains(self) -> List[Dict[str, Any]]:
        """``{id, displayName, description, parentDomainId}`` for every Fabric domain."""

        raise NotImplementedError

    def get_workspace_domain(self, workspace_id: str) -> Optional[str]:
        """The workspace's current domain ID (None when unassigned)."""

        raise NotImplementedError

    def list_tags(self) -> List[Dict[str, Any]]:
        """``{id, displayName, scope: {type, domainId}}`` for every Fabric tag."""

        raise NotImplementedError

    def list_labels(self) -> List[Dict[str, Any]]:
        """``{id, name, priority}`` of the tenant's sensitivity labels."""

        raise Unverifiable("Sensitivity labels cannot be listed.")

    def get_item_label(self, workspace_id: str, item_id: str) -> Optional[str]:
        """The item's current sensitivity label ID (None when unlabeled)."""

        raise Unverifiable("The item's current label cannot be read.")

    def get_domain_default_label(self, domain_id: str) -> Optional[str]:
        """The domain's default sensitivity label ID (None when not set)."""

        raise Unverifiable("The domain's default sensitivity label cannot be read.")

    # -- Phase 2 writes (raise FabricOperationError) ----------------------------
    def create_domain(
        self, name: str, description: Optional[str], parent_id: Optional[str]
    ) -> Dict[str, Any]:
        raise NotImplementedError

    def update_domain_description(self, domain_id: str, description: str) -> None:
        raise NotImplementedError

    def list_domain_role_assignments(self, domain_id: str) -> List[str]:
        """The domain's role assignments as ``"<role>|<principal id>"`` keys
        (Fabric administrator); raise when they cannot be read."""

        raise Unverifiable("Domain role assignments cannot be read.")

    # -- domain settings (FR-88) ---------------------------------------------------------
    # Why Entra groups could not be listed last time, for the person (or None).
    groups_problem: Optional[str] = None
    # A credential for Microsoft Graph when Semantic Link Labs has no service
    # principal (the Purview sign-in; see use_graph_credential).
    graph_credential: Any = None
    # How the Purview sign-in was made, to name it in messages ("device code
    # sign-in", "service principal (Azure Key Vault)", "notebook identity", ...).
    graph_credential_kind: Optional[str] = None

    def use_graph_credential(self, credential: Any, kind: Optional[str] = None) -> None:
        """Look up Entra groups with ``credential`` (kept in memory only)."""

        self.graph_credential = credential
        self.graph_credential_kind = kind

    def find_groups(self, names: List[str]) -> Optional[List[Dict[str, Any]]]:
        """Entra groups with exactly these display names (``{"id", "name"}``); None
        when groups cannot be listed (``groups_problem`` says why). Nothing is
        created."""

        self.groups_problem = "this Fabric connection does not look up Entra groups"
        return None

    def resolve_people(self, identities: List[str]) -> List[Dict[str, Any]]:
        """Resolve contact IDs to display names, UPNs or mail; unresolved IDs are omitted."""

        return []

    def list_group_members(self, group_id: str) -> Optional[List[Dict[str, Any]]]:
        """Readable direct Entra group members, or None when unavailable."""

        return None

    def resolve_access_principals(self, identities: List[str]) -> List[Dict[str, Any]]:
        """Resolve governance role holders, including groups where Graph permits."""

        return self.resolve_people(identities)

    def resolve_directory_names(
        self, identities: List[str]
    ) -> Dict[str, Dict[str, Any]]:
        """Display names of Entra users and groups by object ID, for display only.

        Returns ``{id: {"name", "upn", "type"}}``; an ID that cannot be named maps to
        ``{"problem": why}`` (for example the Microsoft Graph permission it needs).
        The real adapter reads Microsoft Graph in batches and caches what it read."""

        wanted = [str(i) for i in dict.fromkeys(identities or []) if i]
        found: Dict[str, Dict[str, Any]] = {}
        try:
            for p in self.resolve_access_principals(wanted) or []:
                name = (
                    p.get("name")
                    or p.get("displayName")
                    or p.get("userPrincipalName")
                    or p.get("mail")
                )
                if p.get("id") and name and str(name) != str(p["id"]):
                    found[str(p["id"]).casefold()] = {
                        "name": str(name),
                        "upn": p.get("userPrincipalName") or p.get("mail"),
                        "type": p.get("type") or "User",
                    }
        except Exception:
            pass
        why = {"problem": "Microsoft Graph is not available to name it"}
        return {i: found.get(i.casefold()) or dict(why) for i in wanted}

    def resolve_user_names(self, upns: List[str]) -> Dict[str, Dict[str, Any]]:
        """Display names of people by user principal name (as an actor is recorded),
        for display only: ``{upn: {"name", "upn", "type"}}`` or ``{"problem": why}``."""

        why = {"problem": "Microsoft Graph is not available to name it"}
        return {str(u): dict(why) for u in dict.fromkeys(upns or []) if u}

    def notebook_user_name(self, upn: str) -> Optional[str]:
        """Resolve a sender using the current notebook identity, when available."""
        return None

    def search_people(self, text: str, limit: int = 8) -> Dict[str, Any]:
        """People in Microsoft Entra whose name or user principal name starts with
        ``text``: ``{"people": [{object_id, type, name, upn}], "problem": why}``."""

        return {
            "people": [],
            "problem": "Microsoft Entra people search is not available here",
        }

    def find_managed_identity(self, name: str) -> Dict[str, Any]:
        """The managed identity (an Entra service principal) named ``name``, such as
        an Azure SQL server's system-assigned identity: ``{"object_id", "name"}``, or
        ``{"problem": why}`` when it cannot be found exactly once."""

        return {"problem": "Microsoft Graph is not available to find it"}

    def add_workspace_role(
        self, workspace_id: str, role: str, principal: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Add a new assignment; never update an existing assignment."""

        raise NotImplementedError

    def remove_workspace_role(self, workspace_id: str, assignment_id: str) -> None:
        raise NotImplementedError

    def assign_domain_role(self, domain_id, role, principals) -> None:
        raise NotImplementedError

    def unassign_domain_role(self, domain_id, role, principals) -> None:
        raise NotImplementedError

    def set_domain_default_label(self, domain_id, label_id) -> None:
        raise NotImplementedError

    def workspace_roles(self) -> Optional[Dict[str, str]]:
        """``{workspace_id: "write" | "read"}`` for the identity's own workspaces
        (``write``: Admin, Member or Contributor; ``read``: Viewer); a workspace not
        listed has no role. None when it cannot be told (nothing is then blocked
        before running; Fabric still refuses a write without access)."""

        return None

    # -- Destination picker reads and creates (additive) -------------------------------
    def list_workspaces_detailed(self) -> List[Dict[str, Any]]:
        """``{id, name, domainId, role, capacityId}`` of workspaces the identity can use.

        ``role`` is None when unknown; ``domainId`` is None when unassigned or not visible.
        """

        return [
            {"id": w["id"], "name": w["name"], "domainId": None, "role": None}
            for w in self.list_workspaces()
        ]

    def list_visible_domains(self) -> List[Dict[str, Any]]:
        """Domains the identity can see (non-admin); falls back to the admin list."""

        return self.list_domains()

    def list_capacities(self) -> List[Dict[str, Any]]:
        """``{id, displayName, sku, region}`` of capacities the identity may assign."""

        return []

    def search_catalog(
        self,
        query: str,
        types: Optional[List[str]] = None,
        workspace_id: Optional[str] = None,
        token: Optional[str] = None,
    ) -> Dict[str, Any]:
        """``{"items": [...], "token": next or None, "source": "catalog"|"listing"}``."""

        items: List[Dict[str, Any]] = []
        wanted = {t.casefold() for t in types or []}
        workspaces = (
            [{"id": workspace_id, "name": ""}]
            if workspace_id
            else self.list_workspaces()
        )
        needle = str(query or "").casefold()
        for ws in workspaces:
            for i in self.list_workspace_items(ws["id"]):
                if wanted and str(i.get("type")).casefold() not in wanted:
                    continue
                if needle and needle not in str(i.get("displayName")).casefold():
                    continue
                items.append(
                    {
                        "id": i.get("id"),
                        "type": i.get("type"),
                        "displayName": i.get("displayName"),
                        "description": i.get("description"),
                        "workspaceId": ws["id"],
                        "workspaceName": ws.get("name"),
                    }
                )
        return {"items": items, "token": None, "source": "listing"}

    def create_workspace(self, name: str, capacity_id: str) -> Dict[str, Any]:
        raise NotImplementedError

    def create_lakehouse(self, workspace_id: str, name: str) -> Dict[str, Any]:
        raise NotImplementedError

    def assign_workspace_domain(self, domain_id: str, workspace_id: str) -> None:
        raise NotImplementedError

    def set_item_description(
        self, workspace_id: str, item_id: str, description: str
    ) -> None:
        raise NotImplementedError

    def create_tag(self, name: str, domain_id: Optional[str]) -> Dict[str, Any]:
        raise NotImplementedError

    def apply_tags(
        self, workspace_id: str, item_id: str, item_type: str, tag_ids: List[str]
    ) -> None:
        raise NotImplementedError

    def set_label(self, label_id: str, items: List[Dict[str, str]]) -> Dict[str, str]:
        """Assign a label; returns ``{item_id: "Succeeded" | other status}`` per item."""

        raise NotImplementedError

    # -- Phase 3: names, dependency reads and reversals ------------------------------
    def workspace_name(self, workspace_id: str) -> Optional[str]:
        """The workspace's display name, or None when it cannot be read."""

        return None

    def list_domain_workspaces(self, domain_id: str) -> List[str]:
        """IDs of the workspaces assigned to a domain."""

        raise NotImplementedError

    def list_tag_assignments(
        self, tag_ids: List[str]
    ) -> Dict[str, List[Dict[str, str]]]:
        """``{tag_id: [{workspace_id, item_id, name}]}``: every item each tag is applied to.

        Raises
        ------
        Unverifiable
            When the tenant-wide assignments cannot be established.
        """

        raise Unverifiable("The items a tag is applied to cannot be listed.")

    def delete_domain(self, domain_id: str) -> None:
        raise NotImplementedError

    def unassign_workspace_domain(self, domain_id: str, workspace_id: str) -> None:
        raise NotImplementedError

    def unapply_tags(
        self, workspace_id: str, item_id: str, item_type: str, tag_ids: List[str]
    ) -> None:
        raise NotImplementedError

    def delete_tag(self, tag_id: str) -> None:
        raise NotImplementedError

    # -- Phase 4: connections, mirrors, shortcuts (FR-21..FR-24) -------------------------
    def list_connections(self) -> List[Dict[str, Any]]:
        """``[{id, name, type, path}]`` of the connections the identity can use."""

        return []

    def get_connection(self, connection_id: str) -> Dict[str, Any]:
        """``{id, displayName, connectivityType, connectionDetails: {type, path}}``.

        Raises ``FabricOperationError`` (``denied`` / ``not_found``) when the
        current identity cannot use it (AC-21.1).
        """

        raise NotImplementedError

    # Creating connections from the notebook (FR-82 as amended): only on the person's
    # request, with credentials they enter or reference.
    def create_connection(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Connections - Create Connection; returns the created connection."""

        raise NotImplementedError

    def delete_connection(self, connection_id: str) -> None:
        raise NotImplementedError

    def supported_credential_types(self, connection_type: str) -> Optional[List[str]]:
        """Credential types Fabric supports for a connection type, or None when unknown."""

        return None

    def list_gateways(self) -> List[Dict[str, Any]]:
        """``[{id, name, type}]`` of the gateways the identity can use."""

        return []

    def list_lakehouse_tables(self, workspace_id: str, lakehouse_id: str) -> List[str]:
        raise NotImplementedError

    def list_mirrored_databases(self, workspace_id: str) -> List[Dict[str, Any]]:
        """``{id, displayName}`` of the workspace's mirrored databases."""

        raise NotImplementedError

    def list_databricks_catalogs(self) -> List[Dict[str, Any]]:
        """``{id, displayName, workspaceId, catalogName}`` of every visible mirrored
        Azure Databricks catalog item (AC-07.2: existing representations are reused)."""

        return []

    def get_mirror_definition(self, workspace_id: str, item_id: str) -> Dict[str, Any]:
        """The decoded ``mirroring.json`` part of a mirrored database."""

        raise NotImplementedError

    def create_mirrored_database(
        self, workspace_id: str, name: str, definition: Dict[str, Any]
    ) -> Dict[str, Any]:
        raise NotImplementedError

    def update_mirror_definition(
        self, workspace_id: str, item_id: str, definition: Dict[str, Any]
    ) -> None:
        raise NotImplementedError

    def start_mirroring(self, workspace_id: str, item_id: str) -> None:
        raise NotImplementedError

    def stop_mirroring(self, workspace_id: str, item_id: str) -> None:
        raise NotImplementedError

    def get_mirroring_status(self, workspace_id: str, item_id: str) -> Dict[str, Any]:
        """``{status, error}`` of a mirrored database."""

        raise NotImplementedError

    def get_tables_mirroring_status(
        self, workspace_id: str, item_id: str
    ) -> List[Dict[str, Any]]:
        """``[{schema, table, status, error}]``."""

        raise NotImplementedError

    def delete_mirrored_database(self, workspace_id: str, item_id: str) -> None:
        raise NotImplementedError

    def get_shortcut(
        self, workspace_id: str, lakehouse_id: str, path: str, name: str
    ) -> Optional[Dict[str, Any]]:
        """The shortcut ``{path, name, target}`` or None when it does not exist."""

        raise NotImplementedError

    def list_shortcuts(
        self, workspace_id: str, lakehouse_id: str
    ) -> List[Dict[str, Any]]:
        """Every shortcut ``{path, name, target}`` of a lakehouse, in one listing.

        Planning reads this once per lakehouse instead of one :meth:`get_shortcut`
        per planned shortcut (seen in Fabric: thousands of reads, minutes).
        """

        raise NotImplementedError

    def create_shortcut(
        self,
        workspace_id: str,
        lakehouse_id: str,
        path: str,
        name: str,
        target: Dict[str, Any],
        overwrite: bool = False,
    ) -> Dict[str, Any]:
        raise NotImplementedError

    def delete_shortcut(
        self, workspace_id: str, lakehouse_id: str, path: str, name: str
    ) -> None:
        """Delete the shortcut object only; the target's content is never touched."""

        raise NotImplementedError


class SemanticLinkFabricAdapter(FabricAdapter):
    """Fabric adapter built on Semantic Link Labs functions."""

    def notebook_tenant(self) -> Dict[str, str]:
        """Display-only tenant ID and sign-in domain, without a Graph lookup."""
        try:
            import notebookutils

            claims = jwt_claims(notebookutils.credentials.getToken("pbi"))
        except Exception as exc:
            _auth_logger.debug(
                "Cannot read the notebook tenant: %s", type(exc).__name__
            )
            return {}
        tenant = claims.get("tid")
        if not tenant:
            return {}
        result = {"id": tenant}
        domain = _sign_in_domain(claims)
        if domain:
            result["domain"] = domain
        return result

    def notebook_tenant_name(self, tenant: str) -> Optional[str]:
        """Look up the tenant name only on demand, with one bounded Graph attempt."""
        from sempy_labs._authentication import token_provider

        # Don't ask notebookutils for a Graph token: acquiring it can stall the
        # notebook. Use only a credential already available to the tool.
        credential = token_provider.get() or self.graph_credential
        if credential is None:
            return None
        name = None

        def lookup() -> None:
            nonlocal name
            try:
                found = self._send_graph(
                    self._graph_token(credential),
                    f"organization/{tenant}?$select=displayName",
                    timeout=_TENANT_LOOKUP_TIMEOUT,
                )
                if isinstance(found, dict):
                    name = found.get("displayName")
            except Exception as exc:
                status = http_status_of(exc)
                _auth_logger.debug(
                    "Cannot resolve the tenant name: %s",
                    f"HTTP {status}" if status else type(exc).__name__,
                )

        # An HTTP timeout alone cannot bound token acquisition. A late reply
        # is discarded; only the kernel thread publishes widget traits.
        worker = threading.Thread(target=lookup, daemon=True, name="pv2fab-tenant")
        worker.start()
        worker.join(_TENANT_LOOKUP_TIMEOUT)
        if worker.is_alive():
            _auth_logger.debug("Tenant name lookup exceeded the time limit")
            return None
        return name

    def tenant_id(self) -> Optional[str]:
        from sempy_labs._helper_functions import get_tenant_id

        try:
            tenant = get_tenant_id()
        except Exception:
            tenant = None
        return tenant or self.actor().get("tenant_id")

    def _fabric_token(self) -> Optional[str]:
        from sempy_labs._authentication import token_provider

        service_principal = token_provider.get()
        if service_principal is not None:
            return service_principal.get_token("pbi").token
        try:
            import notebookutils

            return notebookutils.credentials.getToken("pbi")
        except Exception:
            return None

    def actor(self) -> Dict[str, Optional[str]]:
        token = self._fabric_token()
        return identity_from_claims(jwt_claims(token)) if token else {}

    def resolve_workspace(self, workspace: Optional[str]) -> Tuple[str, str]:
        from sempy_labs._helper_functions import resolve_workspace_name_and_id

        name, workspace_id = resolve_workspace_name_and_id(workspace)
        return name, str(workspace_id)

    def list_workspaces(self) -> List[Dict[str, str]]:
        from sempy_labs._helper_functions import _base_api

        responses = _base_api(
            request="/v1/workspaces", uses_pagination=True, client="fabric_sp"
        )
        return [
            {"id": str(v.get("id")), "name": str(v.get("displayName") or "")}
            for response in responses
            for v in response.get("value", [])
            if v.get("id")
        ]

    def notebook_session_timeout(self) -> Optional[int]:
        """Idle minutes after which this notebook's workspace stops a Spark session.

        Workspace Settings - Get Spark Settings (``job.sessionTimeoutInMinutes``);
        None when it cannot be read (not in a notebook, or no access).
        """

        from sempy_labs._helper_functions import _base_api

        try:
            import sempy.fabric as fabric

            workspace_id = fabric.get_notebook_workspace_id()
            settings = _base_api(
                request=f"/v1/workspaces/{workspace_id}/spark/settings",
                client="fabric_sp",
            ).json()
            minutes = (settings.get("job") or {}).get("sessionTimeoutInMinutes")
            return int(minutes) if minutes else None
        except Exception:
            return None

    def list_workspace_principals(self, workspace_id):
        from sempy_labs._helper_functions import _base_api

        try:
            responses = self._call(
                lambda: _base_api(
                    request=f"/v1/workspaces/{workspace_id}/roleAssignments",
                    uses_pagination=True,
                    client="fabric_sp",
                )
            )
        except FabricOperationError as exc:
            # Listing role assignments needs Member or higher; a Fabric administrator
            # (for example a Viewer of the workspace) reads them with Workspaces - List
            # Workspace Access Details (admin) instead.
            if exc.kind != "denied":
                raise
            try:
                payload = self._call(
                    lambda: _base_api(
                        request=f"/v1/admin/workspaces/{workspace_id}/users",
                        client="fabric_sp",
                    ).json()
                )
            except FabricOperationError:
                raise exc
            return [
                workspace_principal(
                    {
                        # A workspace role assignment's ID is its principal's ID.
                        "id": (a.get("principal") or {}).get("id"),
                        "principal": a.get("principal") or {},
                        "role": (a.get("workspaceAccessDetails") or {}).get(
                            "workspaceRole"
                        ),
                    }
                )
                for a in (payload or {}).get("accessDetails") or []
            ]
        return [
            workspace_principal(v)
            for response in responses
            for v in response.get("value", [])
        ]

    def probe_admin_domains(self) -> None:
        from sempy_labs.admin import list_domains

        list_domains()

    def probe_tags(self) -> None:
        from sempy_labs._tags import list_tags

        list_tags()

    # -- Phase 2 -------------------------------------------------------------
    @staticmethod
    def _call(fn, write: bool = False):
        try:
            with quiet_output():
                return retry_on_expired_token(fn, token=_notebook_fabric_token)
        except FabricOperationError:
            raise
        except Exception as exc:
            raise classify_fabric_error(exc, write) from exc

    def is_service_principal(self) -> bool:
        from sempy_labs._authentication import token_provider

        return token_provider.get() is not None

    @staticmethod
    def _item_record(item: Dict[str, Any]) -> Dict[str, Any]:
        # Items - Get/List Items omit "tags" when no tag is applied (as with
        # "folderId" and "sensitivityLabel"); a successful read is definitive.
        if isinstance(item, dict) and item.get("id"):
            item.setdefault("tags", [])
        return item

    def get_item(self, workspace_id, item_id):
        from sempy_labs._helper_functions import _base_api

        try:
            return self._item_record(
                self._call(
                    lambda: _base_api(
                        request=f"/v1/workspaces/{workspace_id}/items/{item_id}",
                        client="fabric_sp",
                    ).json()
                )
            )
        except FabricOperationError as exc:
            if exc.kind == "not_found":
                return None
            raise

    def get_item_label(self, workspace_id, item_id):
        # Get Item returns "sensitivityLabel": {"id"} and omits it when unlabeled.
        item = self.get_item(workspace_id, item_id)
        if item is None:
            raise Unverifiable("The item cannot be read, so its label is unknown.")
        return (item.get("sensitivityLabel") or {}).get("id")

    def list_workspace_items(self, workspace_id):
        from sempy_labs._helper_functions import _base_api

        responses = self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/items",
                uses_pagination=True,
                client="fabric_sp",
            )
        )
        return [self._item_record(v) for r in responses for v in r.get("value", [])]

    def find_items_by_name(self, name):
        if not hasattr(self, "_item_index"):
            import concurrent.futures

            index: Dict[str, List[Dict[str, Any]]] = {}

            def items_of(workspace):
                try:
                    return self.list_workspace_items(workspace["id"])
                except FabricOperationError:
                    return []

            workspaces = self.list_workspaces()
            # A few workspaces at a time (one at a time, the first plan after opening
            # the tool spent 9 s here in Fabric); few enough not to be throttled.
            with concurrent.futures.ThreadPoolExecutor(4) as pool:
                listed = list(pool.map(items_of, workspaces))
            for workspace, items in zip(workspaces, listed):
                for item in items:
                    item.setdefault("workspaceId", workspace["id"])
                    key = str(item.get("displayName") or "").casefold()
                    index.setdefault(key, []).append(item)
            self._item_index = index
        return list(self._item_index.get(str(name or "").casefold(), []))

    def list_domains(self):
        from sempy_labs.admin import list_domains

        frame = self._call(list_domains)
        return [
            {
                "id": row["Domain ID"],
                "displayName": row["Domain Name"],
                "description": row["Description"],
                "parentDomainId": row["Parent Domain ID"],
            }
            for _, row in frame.iterrows()
        ]

    def get_workspace_domain(self, workspace_id):
        from sempy_labs._helper_functions import _base_api

        payload = self._call(
            lambda: _base_api(
                request=f"/v1/admin/workspaces/{workspace_id}", client="fabric_sp"
            ).json()
        )
        # Workspaces - Get Workspace (admin) omits "domainId" when the workspace is
        # in no domain; only a response that is not a workspace record is unknown.
        if not isinstance(payload, dict) or not payload.get("id"):
            raise Unverifiable(
                "The workspace's domain is not returned by the admin API."
            )
        return payload.get("domainId")

    def list_domain_role_assignments(self, domain_id):
        from sempy_labs._helper_functions import _base_api

        # Domains - List Role Assignments (admin).
        responses = self._call(
            lambda: _base_api(
                request=f"/v1/admin/domains/{domain_id}/roleAssignments",
                uses_pagination=True,
                client="fabric_sp",
            )
        )
        return sorted(
            f"{a.get('role')}|{str((a.get('principal') or {}).get('id') or '').lower()}"
            for r in responses
            for a in r.get("value", [])
        )

    def get_domain_default_label(self, domain_id):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.admin.list_domains does not return defaultLabelId. Get Domain
        # omits it when the domain has no default label (verified live).
        payload = self._call(
            lambda: _base_api(
                request=f"/v1/admin/domains/{domain_id}", client="fabric_sp"
            ).json()
        )
        if not isinstance(payload, dict) or not payload.get("id"):
            raise Unverifiable("The domain is not returned by the admin API.")
        label = payload.get("defaultLabelId")
        return None if not label or label == EMPTY_LABEL_ID else str(label)

    def list_tags(self):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.list_tags drops each tag's scope, which tag safeguards need.
        responses = self._call(
            lambda: _base_api(
                request="/v1/tags", uses_pagination=True, client="fabric_sp"
            )
        )
        return [v for r in responses for v in r.get("value", [])]

    def find_groups(self, names):
        from sempy_labs._authentication import token_provider

        # Semantic Link Labs reaches Microsoft Graph only through a service
        # principal; the notebook identity gets no Graph token. The Purview sign-in
        # (for example a device code sign-in) is used instead when there is one.
        kind = self.graph_credential_kind or "Purview sign-in"
        if token_provider.get() is not None:
            get = self._graph_by_sll
            via = "the service principal of service_principal_authentication"
        elif self.graph_credential is not None:
            get, via = self._graph_by_credential, f"the Purview {kind}"
        else:
            if self.graph_credential_kind == "notebook identity":
                who = (
                    "the notebook identity, which is also the Purview sign-in, gets "
                    "no Microsoft Graph token in a notebook"
                )
            elif self.graph_credential_kind:
                who = (
                    "Microsoft Graph is not available to the notebook identity, and "
                    f"the Purview sign-in ({self.graph_credential_kind}) offers no "
                    "credential for it"
                )
            else:
                who = "Microsoft Graph is not available to the notebook identity"
            self.groups_problem = (
                who + "; sign in to Purview with a device code or a service principal "
                "(with Group.Read.All) so groups can be looked up"
            )
            return None
        found = []
        try:
            for name in names:
                text = str(name).replace("'", "''")
                payload = self._call(
                    lambda: get(
                        f"groups?$filter=displayName eq '{text}'&$select=id,displayName"
                    )
                )
                found.extend(
                    {"id": g["id"], "name": g.get("displayName") or name}
                    for g in (payload or {}).get("value", [])
                    if g.get("id")
                )
        except FabricOperationError as exc:
            self.groups_problem = graph_problem(exc, via)
            return None
        self.groups_problem = None
        return found

    @staticmethod
    def _graph_by_sll(request):
        from sempy_labs._helper_functions import _base_api

        return _base_api(request=f"/v1.0/{request}", client="graph").json()

    def resolve_people(self, identities):
        from urllib.parse import quote
        from sempy_labs._authentication import token_provider

        if token_provider.get() is not None:
            get = self._graph_by_sll
        elif self.graph_credential is not None:
            get = self._graph_by_credential
        else:
            return []
        found = []
        for identity in identities:
            try:
                person = self._call(
                    lambda: get(
                        f"users/{quote(str(identity), safe='')}?"
                        "$select=id,displayName,userPrincipalName,mail"
                    )
                )
            except FabricOperationError:
                continue
            if isinstance(person, dict):
                found.append(dict(person, id=identity))
        return found

    def _graph_by_credential(self, request, method="get", body=None):
        return self._send_graph(
            self._graph_token(self.graph_credential), request, method, body
        )

    @staticmethod
    def _graph_token(credential) -> str:
        options = {}
        if hasattr(credential, "_disable_automatic_authentication"):
            # An interactive sign-in (device code) reuses its sign-in silently; it
            # never shows a second code in the middle of planning.
            options["_allow_prompt"] = False
        from sempy_labs.migration._purview_to_fabric._quiet import (
            quiet_identity_logs,
        )

        try:
            with quiet_identity_logs():
                return credential.get_token(
                    "https://graph.microsoft.com/.default", **options
                ).token
        except Exception as exc:
            raise FabricOperationError(
                "token",
                f"no Microsoft Graph token ({type(exc).__name__}: "
                f"{safe_detail(str(exc), 200)})",
            ) from exc

    @staticmethod
    def _send_graph(token, request, method="get", body=None, *, timeout=30):
        import requests

        url = f"https://graph.microsoft.com/v1.0/{request}"
        headers = {"Authorization": f"Bearer {token}", "ConsistencyLevel": "eventual"}
        if method.lower() == "get":
            response = requests.get(url, headers=headers, timeout=timeout)
        else:
            response = requests.post(url, headers=headers, json=body, timeout=timeout)
        if response.status_code >= 400:
            error = requests.HTTPError(
                f"{response.status_code} {response.text[:300]}", response=response
            )
            error.status_code = response.status_code
            raise error
        return response.json()

    def assign_domain_role(self, domain_id, role, principals):
        self._domain_roles(domain_id, role, principals, "bulkAssign")

    # -- Entra names (display only) ---------------------------------------------------
    # How long a name Graph could not read is remembered before it is asked again (a
    # permission granted meanwhile is then used); names read are kept.
    _NAME_RETRY_SECONDS = 300.0

    def notebook_user_name(self, upn: str) -> Optional[str]:
        from urllib.parse import quote

        from sempy_labs.migration._purview_to_fabric._timings import message, phase

        cache = self.__dict__.setdefault("_notebook_user_names", {})
        key = upn.casefold()
        name, retry_at = cache.get(key, (None, 0))
        if name or time.monotonic() < retry_at:
            return name

        try:
            import notebookutils

            with phase("names.entra_notebook_sender"):
                token = notebookutils.credentials.getToken(
                    "https://graph.microsoft.com"
                )
                person = self._send_graph(
                    token,
                    f"users/{quote(upn, safe='')}?$select=displayName",
                )
                name = (person or {}).get("displayName")
                if not name:
                    message(
                        "Microsoft Graph notebook sender lookup returned no display name."
                    )
        except Exception as exc:
            status = http_status_of(exc)
            reason = f"HTTP {status}" if status else type(exc).__name__
            message(f"Microsoft Graph notebook sender lookup failed: {reason}.")
        cache[key] = (name, time.monotonic() + self._NAME_RETRY_SECONDS)
        return name

    def _graph_route(self):
        """``(send, via)`` to call Microsoft Graph, or ``(None, why)`` when no
        identity here can reach it. ``send(method, request, body)`` returns JSON."""

        from sempy_labs._authentication import token_provider

        if token_provider.get() is not None:

            def send(method, request, body=None):
                from sempy_labs._helper_functions import _base_api

                return _base_api(
                    request=f"/v1.0/{request}",
                    client="graph",
                    method=method,
                    payload=body,
                    status_codes=200,
                    headers={"ConsistencyLevel": "eventual"},
                ).json()

            return (
                _fresh_token_retry(
                    send,
                    GRAPH_AUDIENCE,
                    lambda: token_provider.get()
                    .get_token("https://graph.microsoft.com/.default")
                    .token,
                ),
                "the service principal of service_principal_authentication",
            )
        if self.graph_credential is not None:

            def send(method, request, body=None):
                return self._graph_by_credential(request, method=method, body=body)

            def graph_token():
                options = (
                    {"_allow_prompt": False}
                    if hasattr(
                        self.graph_credential, "_disable_automatic_authentication"
                    )
                    else {}
                )
                return self.graph_credential.get_token(
                    "https://graph.microsoft.com/.default", **options
                ).token

            kind = self.graph_credential_kind or "sign-in"
            return (
                _fresh_token_retry(
                    send, f"{GRAPH_AUDIENCE} (Purview {kind})", graph_token
                ),
                f"the Purview {kind}",
            )
        return None, (
            "no Microsoft Graph token here: the notebook identity gets none; sign in "
            "to Purview with a device code or a service principal (with "
            "User.ReadBasic.All) to see names"
        )

    def resolve_user_names(self, upns):
        from urllib.parse import quote

        wanted = [str(u) for u in dict.fromkeys(upns or []) if u and "@" in str(u)]
        cache = self.__dict__.setdefault("_user_names", {})
        todo = [u for u in wanted if u.casefold() not in cache]
        if todo:
            send, via = self._graph_route()
            got = (
                self._graph_batch(
                    send,
                    {
                        u: f"/users/{quote(u, safe='')}?$select=id,displayName,userPrincipalName,mail"
                        for u in todo
                    },
                )
                if send is not None
                else {}
            )
            for u in todo:
                status, body = got.get(u, (0, None))
                entry = (
                    self._directory_entry(
                        dict(body, **{"@odata.type": "#microsoft.graph.user"})
                    )
                    if status == 200 and body
                    else None
                )
                cache[u.casefold()] = entry or {
                    "problem": (
                        via
                        if send is None
                        else (
                            "needs User.ReadBasic.All"
                            if status in (401, 403)
                            else "Microsoft Graph could not name it"
                        )
                    )
                }
        return {u: dict(cache[u.casefold()]) for u in wanted}

    def resolve_directory_names(self, identities):
        import time

        wanted = [str(i) for i in dict.fromkeys(identities or []) if i]
        cache = self.__dict__.setdefault("_directory_names", {})
        now = time.monotonic()
        todo = [
            i
            for i in wanted
            if i.casefold() not in cache
            or (
                "problem" in cache[i.casefold()][1]
                and now - cache[i.casefold()][0] > self._NAME_RETRY_SECONDS
            )
        ]
        if todo:
            for identity, entry in self._read_directory(todo).items():
                cache[identity.casefold()] = (now, entry)
        return {i: dict(cache[i.casefold()][1]) for i in wanted}

    @staticmethod
    def _directory_entry(obj: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        kind = str(obj.get("@odata.type") or "").rsplit(".", 1)[-1]
        name = obj.get("displayName") or obj.get("userPrincipalName") or obj.get("mail")
        if not name:
            return None
        return {
            "name": str(name),
            "upn": obj.get("userPrincipalName") or obj.get("mail"),
            "type": {"group": "Group", "servicePrincipal": "ServicePrincipal"}.get(
                kind, "User" if obj.get("userPrincipalName") else kind or "User"
            ),
        }

    def _read_directory(self, ids: List[str]) -> Dict[str, Dict[str, Any]]:
        """Names of ``ids`` from Microsoft Graph: one ``directoryObjects/getByIds``
        call per 1,000 IDs (Directory.Read.All), else ``$batch`` reads of
        ``users/{id}`` and ``groups/{id}`` (User.ReadBasic.All, GroupMember.Read.All),
        20 per request."""

        from urllib.parse import quote

        send, via = self._graph_route()
        if send is None:
            return {i: {"problem": via} for i in ids}
        out: Dict[str, Dict[str, Any]] = {}
        try:
            for start in range(0, len(ids), 1000):
                chunk = ids[start:][:1000]
                payload = self._call(
                    lambda: send(
                        "post",
                        "directoryObjects/getByIds",
                        {"ids": chunk, "types": ["user", "group", "servicePrincipal"]},
                    )
                )
                for obj in (payload or {}).get("value") or []:
                    entry = self._directory_entry(obj)
                    if entry and obj.get("id"):
                        out[str(obj["id"]).casefold()] = entry
            gone = "not found in Microsoft Entra ID (deleted, or in another tenant)"
            return {i: out.get(i.casefold()) or {"problem": gone} for i in ids}
        except FabricOperationError as exc:
            if exc.kind not in ("denied", "invalid"):
                why = graph_problem(exc, via).replace("group lookup", "name lookup")
                return {i: {"problem": why} for i in ids}
        # No Directory.Read.All: read each object on its own, batched.
        users = self._graph_batch(
            send,
            {
                i: f"/users/{quote(i, safe='')}?$select=id,displayName,userPrincipalName,mail"
                for i in ids
            },
        )
        rest = [i for i in ids if users.get(i, (0, None))[0] != 200]
        groups = self._graph_batch(
            send,
            {i: f"/groups/{quote(i, safe='')}?$select=id,displayName" for i in rest},
        )
        result: Dict[str, Dict[str, Any]] = {}
        for i in ids:
            status, body = users.get(i, (0, None))
            if status == 200 and body:
                result[i] = self._directory_entry(
                    dict(body, **{"@odata.type": "#microsoft.graph.user"})
                ) or {"problem": "Microsoft Graph returned no name"}
                continue
            g_status, g_body = groups.get(i, (0, None))
            if g_status == 200 and g_body:
                result[i] = self._directory_entry(
                    dict(g_body, **{"@odata.type": "#microsoft.graph.group"})
                ) or {"problem": "Microsoft Graph returned no name"}
            elif status in (401, 403) or g_status in (401, 403):
                needs = (
                    "User.ReadBasic.All"
                    if status in (401, 403) and g_status not in (401, 403)
                    else (
                        "GroupMember.Read.All"
                        if g_status in (401, 403) and status not in (401, 403)
                        else "User.ReadBasic.All (people) or GroupMember.Read.All "
                        "(groups)"
                    )
                )
                result[i] = {
                    "problem": f"Microsoft Graph refused to read it with {via}: "
                    f"needs {needs}"
                }
            elif status == 404 and g_status == 404:
                result[i] = {
                    "problem": "not found in Microsoft Entra ID (deleted, or in "
                    "another tenant)"
                }
            else:
                detail = body if isinstance(body, str) else g_body
                result[i] = {
                    "problem": "Microsoft Graph could not be read"
                    + (f" ({safe_detail(str(detail), 160)})" if detail else "")
                }
        return result

    def _graph_batch(self, send, requests_by_id: Dict[str, str]):
        """``{id: (status, body)}`` of GET requests sent as JSON batches of 20; a
        batch that cannot be sent gives its requests status 0 and the reason."""

        out: Dict[str, Tuple[int, Any]] = {}
        items = list(requests_by_id.items())
        for start in range(0, len(items), 20):
            chunk = items[start:][:20]
            body = {
                "requests": [
                    {"id": str(n), "method": "GET", "url": url}
                    for n, (_, url) in enumerate(chunk)
                ]
            }
            try:
                payload = self._call(lambda: send("post", "$batch", body))
            except FabricOperationError as exc:
                for identity, _ in chunk:
                    out[identity] = (exc.status or 0, exc.detail)
                continue
            for response in (payload or {}).get("responses") or []:
                try:
                    identity = chunk[int(response.get("id"))][0]
                except (TypeError, ValueError, IndexError):
                    continue
                out[identity] = (int(response.get("status") or 0), response.get("body"))
        return out

    def search_people(self, text: str, limit: int = 8) -> Dict[str, Any]:
        """People and groups whose name or user principal name starts with ``text``
        (Microsoft Graph ``$search``), for the person picker: ``{"people": [...],
        "problem": why | None}``."""

        text = str(text or "").strip().replace('"', "")
        if len(text) < 2:
            return {"people": [], "problem": None}
        send, via = self._graph_route()
        if send is None:
            return {"people": [], "problem": via}
        found = []
        try:
            users = self._call(
                lambda: send(
                    "get",
                    f'users?$search="displayName:{text}" OR "userPrincipalName:{text}"'
                    f"&$select=id,displayName,userPrincipalName,mail&$top={int(limit)}",
                )
            )
            found += [
                {
                    "object_id": u["id"],
                    "type": "User",
                    "name": u.get("displayName") or u.get("userPrincipalName"),
                    "upn": u.get("userPrincipalName") or u.get("mail"),
                }
                for u in (users or {}).get("value") or []
                if u.get("id")
            ]
        except FabricOperationError as exc:
            return {
                "people": [],
                "problem": graph_problem(exc, via)
                .replace("group lookup", "people search")
                .replace("Group.Read.All", "User.ReadBasic.All"),
            }
        return {"people": found[:limit], "problem": None}

    def find_managed_identity(self, name):
        from urllib.parse import quote

        name = str(name or "").strip().replace("'", "''")
        if not name:
            return {"problem": "No source server name is known"}
        send, via = self._graph_route()
        if send is None:
            return {"problem": via}
        try:
            found = self._call(
                lambda: send(
                    "get",
                    "servicePrincipals?$filter="
                    + quote(
                        f"servicePrincipalType eq 'ManagedIdentity' and displayName eq '{name}'",
                        safe="'=",
                    )
                    + "&$select=id,displayName&$count=true",
                )
            )
        except FabricOperationError as exc:
            return {
                "problem": graph_problem(exc, via)
                .replace("group lookup", "managed identity lookup")
                .replace("Group.Read.All", "Application.Read.All")
            }
        rows = [r for r in (found or {}).get("value") or [] if r.get("id")]
        if len(rows) != 1:
            return {
                "problem": (
                    f"No managed identity named '{name}' was found in Microsoft Entra"
                    if not rows
                    else f"{len(rows)} managed identities are named '{name}'"
                )
            }
        return {"object_id": rows[0]["id"], "name": rows[0].get("displayName") or name}

    def resolve_access_principals(self, identities):
        from urllib.parse import quote
        from sempy_labs._authentication import token_provider

        get = (
            self._graph_by_sll
            if token_provider.get() is not None
            else (
                self._graph_by_credential if self.graph_credential is not None else None
            )
        )
        found = {}
        if get is not None:
            for identity in identities:
                try:
                    group = self._call(
                        lambda: get(
                            f"groups/{quote(str(identity), safe='')}?$select=id,displayName"
                        )
                    )
                    if group.get("id"):
                        found[identity] = {
                            "id": identity,
                            "name": group.get("displayName") or identity,
                            "type": "Group",
                        }
                except FabricOperationError:
                    continue
        for person in self.resolve_people([i for i in identities if i not in found]):
            found[person["id"]] = dict(person, type="User")
        return [found[i] for i in identities if i in found]

    def list_group_members(self, group_id):
        from urllib.parse import quote
        from sempy_labs._authentication import token_provider

        get = (
            self._graph_by_sll
            if token_provider.get() is not None
            else (
                self._graph_by_credential if self.graph_credential is not None else None
            )
        )
        if get is None:
            return None
        request = (
            f"groups/{quote(str(group_id), safe='')}/members?$select=id,displayName"
        )
        found, seen = [], set()
        try:
            while request and request not in seen and len(seen) < 100:
                seen.add(request)
                response = self._call(lambda: get(request))
                found.extend(
                    {"id": m["id"], "name": m.get("displayName") or m["id"]}
                    for m in response.get("value", [])
                    if m.get("id")
                )
                link = response.get("@odata.nextLink")
                if link and not link.startswith("https://graph.microsoft.com/v1.0/"):
                    return None
                request = (
                    link.removeprefix("https://graph.microsoft.com/v1.0/")
                    if link
                    else None
                )
            return None if request else found
        except FabricOperationError:
            return None

    def add_workspace_role(self, workspace_id, role, principal):
        from sempy_labs._helper_functions import _base_api

        # Workspaces - Add Workspace Role Assignment (Core).
        return self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/roleAssignments",
                method="post",
                payload={"role": role, "principal": principal},
                status_codes=201,
                client="fabric_sp",
            ).json(),
            write=True,
        )

    def remove_workspace_role(self, workspace_id, assignment_id):
        from sempy_labs._helper_functions import _base_api

        # Workspaces - Delete Workspace Role Assignment (Core).
        self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/roleAssignments/{assignment_id}",
                method="delete",
                status_codes=200,
                client="fabric_sp",
            ),
            write=True,
        )

    def unassign_domain_role(self, domain_id, role, principals):
        self._domain_roles(domain_id, role, principals, "bulkUnassign")

    def _domain_roles(self, domain_id, role, principals, action):
        from sempy_labs._helper_functions import _base_api

        # Domains - Role Assignments Bulk Assign / Unassign (admin).
        self._call(
            lambda: _base_api(
                request=f"/v1/admin/domains/{domain_id}/roleAssignments/{action}",
                method="post",
                payload={
                    "type": role,
                    "principals": [
                        {"id": p["id"], "type": p.get("type") or "User"}
                        for p in principals
                    ],
                },
                status_codes=[200],
                client="fabric_sp",
            ),
            write=True,
        )

    def set_domain_default_label(self, domain_id, label_id):
        from sempy_labs._helper_functions import _base_api

        # Domains - Update Domain (admin, preview): an empty ID removes the label.
        self._call(
            lambda: _base_api(
                request=f"/v1/admin/domains/{domain_id}?preview=false",
                method="patch",
                payload={"defaultLabelId": label_id or EMPTY_LABEL_ID},
                status_codes=[200],
                client="fabric_sp",
            ),
            write=True,
        )

    def workspace_roles(self):
        try:
            workspaces = self.list_workspaces_detailed()
        except Exception:
            return None
        return {
            w["id"]: "write" if w["role"] != "Viewer" else "read" for w in workspaces
        }

    def list_workspaces_detailed(self):
        from sempy_labs._helper_functions import _base_api

        # Two listings: every workspace the identity has a role in (a Viewer sees its
        # workspaces and their items too), and those the roles filter says it can write
        # to; Viewer is the difference. A Viewer may still decide where data lands.
        def listing(request):
            responses = self._call(
                lambda: _base_api(
                    request=request, uses_pagination=True, client="fabric_sp"
                )
            )
            return [v for r in responses for v in r.get("value", []) if v.get("id")]

        writable = {
            str(v["id"])
            for v in listing("/v1/workspaces?roles=Admin,Member,Contributor")
        }
        return [
            {
                "id": str(v["id"]),
                "name": str(v.get("displayName") or ""),
                "domainId": v.get("domainId"),
                "capacityId": v.get("capacityId"),
                # Contributor or higher: the filter does not tell which.
                "role": "Contributor" if str(v["id"]) in writable else "Viewer",
            }
            for v in listing("/v1/workspaces")
        ]

    def list_visible_domains(self):
        from sempy_labs._helper_functions import _base_api

        try:
            responses = self._call(
                lambda: _base_api(
                    request="/v1/domains", uses_pagination=True, client="fabric_sp"
                )
            )
            return [
                {
                    "id": v["id"],
                    "displayName": v.get("displayName"),
                    "description": v.get("description"),
                    "parentDomainId": v.get("parentDomainId"),
                }
                for r in responses
                for v in r.get("value", [])
            ]
        except FabricOperationError:
            return self.list_domains()

    def list_capacities(self):
        from sempy_labs._helper_functions import _base_api

        responses = self._call(
            lambda: _base_api(
                request="/v1/capacities", uses_pagination=True, client="fabric_sp"
            )
        )
        return [
            {
                "id": v["id"],
                "displayName": v.get("displayName"),
                "sku": v.get("sku"),
                "region": v.get("region"),
            }
            for r in responses
            for v in r.get("value", [])
            if v.get("id") and str(v.get("state") or "Active") == "Active"
        ]

    def search_catalog(self, query, types=None, workspace_id=None, token=None):
        # Catalog - Search (preview): 50 calls/minute; it filters on Type and
        # WorkspaceId only. When it is unavailable, list items instead.
        from sempy_labs._helper_functions import _base_api

        flt = []
        if types:
            flt.append("(" + " or ".join(f"Type eq '{t}'" for t in types) + ")")
        if workspace_id:
            flt.append(f"WorkspaceId eq '{workspace_id}'")
        payload: Dict[str, Any] = {"search": query or "", "pageSize": 50}
        if flt:
            payload["filter"] = " and ".join(flt)
        if token:
            payload["continuationToken"] = token
        try:
            body = self._call(
                lambda: _base_api(
                    request="/v1/catalog/search",
                    method="post",
                    payload=payload,
                    client="fabric_sp",
                ).json()
            )
        except FabricOperationError:
            # The search itself failed: say so (the listing is a fallback here).
            return dict(
                super().search_catalog(query, types, workspace_id, token),
                fallback=True,
            )
        items = [
            {
                "id": v.get("id"),
                "type": v.get("type"),
                "displayName": v.get("displayName"),
                "description": v.get("description"),
                "workspaceId": (v.get("hierarchy") or {})
                .get("workspace", {})
                .get("id"),
                "workspaceName": (v.get("hierarchy") or {})
                .get("workspace", {})
                .get("displayName"),
            }
            for v in body.get("value", [])
        ]
        return {
            "items": items,
            "token": body.get("continuationToken"),
            "source": "catalog",
        }

    def create_workspace(self, name, capacity_id):
        from sempy_labs._helper_functions import _base_api

        return self._call(
            lambda: _base_api(
                request="/v1/workspaces",
                method="post",
                payload={"displayName": name, "capacityId": capacity_id},
                status_codes=201,
                client="fabric_sp",
            ).json(),
            write=True,
        )

    def create_lakehouse(self, workspace_id, name):
        from sempy_labs._helper_functions import _base_api

        return self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/lakehouses",
                method="post",
                payload={"displayName": name},
                lro_return_json=True,
                status_codes=[201, 202],
                client="fabric_sp",
            ),
            write=True,
        )

    def create_domain(self, name, description, parent_id):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.admin.create_domain does not return the created domain's ID.
        payload = {"displayName": name}
        if description:
            payload["description"] = description
        if parent_id:
            payload["parentDomainId"] = parent_id
        return self._call(
            lambda: _base_api(
                request="/v1/admin/domains",
                method="post",
                payload=payload,
                status_codes=201,
                client="fabric_sp",
            ).json(),
            write=True,
        )

    def update_domain_description(self, domain_id, description):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.admin.update_domain rejects contributors_scope=None and always resends displayName.
        self._call(
            lambda: _base_api(
                request=f"/v1/admin/domains/{domain_id}",
                method="patch",
                payload={"description": description},
                client="fabric_sp",
            ),
            write=True,
        )

    def assign_workspace_domain(self, domain_id, workspace_id):
        from sempy_labs.admin import assign_domain_workspaces

        self._call(
            lambda: assign_domain_workspaces(domain_id, [workspace_id]), write=True
        )

    def set_item_description(self, workspace_id, item_id, description):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.update_item resolves items by name and always renames them.
        self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/items/{item_id}",
                method="patch",
                payload={"description": description},
                client="fabric_sp",
            ),
            write=True,
        )

    def create_tag(self, name, domain_id):
        from sempy_labs._helper_functions import _base_api

        # Documented path; sempy_labs.admin.create_tags posts to another URL and
        # supports neither domain scope nor returning the created tag IDs.
        payload: Dict[str, Any] = {"createTagsRequest": [{"displayName": name}]}
        payload["scope"] = (
            {"type": "Domain", "domainId": domain_id}
            if domain_id
            else {"type": "Tenant"}
        )
        response = self._call(
            lambda: _base_api(
                request="/v1/admin/tags/bulkCreateTags",
                method="post",
                payload=payload,
                status_codes=201,
                client="fabric_sp",
            ).json(),
            write=True,
        )
        tags = response.get("tags") or []
        if len(tags) != 1:
            raise FabricOperationError(
                "uncertain", "The tag creation response is not definitive."
            )
        return tags[0]

    def apply_tags(self, workspace_id, item_id, item_type, tag_ids):
        from sempy_labs._tags import apply_tags

        self._call(
            lambda: apply_tags(
                item=item_id, type=item_type, tags=list(tag_ids), workspace=workspace_id
            ),
            write=True,
        )

    def set_label(self, label_id, items):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.admin.bulk_set_labels discards the per-item results (AC-27.4).
        response = self._call(
            lambda: _base_api(
                request="/v1/admin/items/bulkSetLabels",
                method="post",
                payload={
                    "items": [{"id": i["id"], "type": i["type"]} for i in items],
                    "labelId": label_id,
                    "assignmentMethod": "Standard",
                },
            ).json(),
            write=True,
        )
        return {
            str(s.get("id")): str(s.get("status") or "Unknown")
            for s in (response or {}).get("itemsChangeLabelStatus", [])
        }

    # -- Phase 3 -------------------------------------------------------------
    def workspace_name(self, workspace_id):
        from sempy_labs._helper_functions import resolve_workspace_name

        if not hasattr(self, "_workspace_names"):
            self._workspace_names: Dict[str, Optional[str]] = {}
        if workspace_id not in self._workspace_names:
            try:
                self._workspace_names[workspace_id] = resolve_workspace_name(
                    workspace_id
                )
            except Exception:
                self._workspace_names[workspace_id] = None
        return self._workspace_names[workspace_id]

    def list_domain_workspaces(self, domain_id):
        from sempy_labs.admin import list_domain_workspaces

        frame = self._call(lambda: list_domain_workspaces(domain_id))
        return [str(w) for w in frame["Workspace ID"]]

    def list_tag_assignments(self, tag_ids):
        from sempy_labs._helper_functions import _base_api

        # The admin item APIs do not return item tags (verified live); Items - List
        # Items does, and the admin metadata scan covers workspaces it cannot read.
        # A tag is only proven unused when every workspace is accounted for.
        try:
            pages = self._call(
                lambda: _base_api(
                    request="/v1/admin/workspaces",
                    uses_pagination=True,
                    client="fabric_sp",
                )
            )
        except FabricOperationError as exc:
            raise Unverifiable(
                f"The tenant's workspaces cannot be listed ({exc.kind})."
            ) from exc
        wanted = set(tag_ids)
        result: Dict[str, List[Dict[str, str]]] = {t: [] for t in tag_ids}
        unreadable: List[str] = []
        for page in pages:
            for workspace in page.get("workspaces", page.get("value", [])):
                if workspace.get("state") not in (None, "Active"):
                    continue
                workspace_id = str(workspace.get("id"))
                for tag in workspace.get("tags") or []:
                    if tag.get("id") in wanted:
                        result[tag["id"]].append(
                            {
                                "workspace_id": workspace_id,
                                "item_id": None,
                                "name": f"workspace {workspace.get('name') or workspace_id}",
                            }
                        )
                try:
                    items = self.list_workspace_items(workspace_id)
                except FabricOperationError:
                    unreadable.append(
                        (workspace_id, str(workspace.get("name") or workspace_id))
                    )
                    continue
                for item in items:
                    for tag in item.get("tags") or []:
                        if tag.get("id") in wanted:
                            result[tag["id"]].append(
                                {
                                    "workspace_id": workspace_id,
                                    "item_id": str(item.get("id")),
                                    "name": str(item.get("displayName") or ""),
                                }
                            )
        unscanned = self._scan_tag_uses([w for w, _ in unreadable], wanted, result)
        if unscanned:
            names = sorted(n for w, n in unreadable if w.lower() in unscanned)
            shown = ", ".join(names[:5])
            raise Unverifiable(
                f"{len(names)} workspace(s) cannot be read with your access "
                f"({shown}{', ...' if len(names) > 5 else ''}), so other uses of "
                "the tag are unknown."
            )
        return result

    def _scan_tag_uses(self, workspace_ids, wanted, result) -> set:
        """Tag uses in workspaces the Items API cannot read, from the admin metadata scan.

        Fabric administrators can scan any workspace; the scan lists each item's tag
        IDs (verified live to match Items - List Items). A workspace counts as read
        only when every item the admin item list reports is in its scan. Returns the
        workspaces that could not be established.
        """

        from sempy_labs._helper_functions import _base_api
        from sempy_labs.admin import scan_workspaces

        unknown = {w.lower() for w in workspace_ids}
        listed: Optional[Dict[str, set]] = None
        for start in range(0, len(workspace_ids), 100):
            chunk = workspace_ids[start:][:100]
            try:
                scan = self._call(lambda c=chunk: scan_workspaces(workspace=list(c)))
            except FabricOperationError:
                continue
            if listed is None:
                # One tenant-wide listing (the per-workspace filter is throttled quickly),
                # reused for 15 minutes: it only checks the scan's item coverage, while
                # tags always come from a fresh scan.
                cached = _ADMIN_ITEMS.get("tenant")
                if cached is not None and time.monotonic() - cached[0] < 900:
                    listed = cached[1]
            if listed is None:
                try:
                    pages = self._call(
                        lambda: _base_api(
                            request="/v1/admin/items",
                            uses_pagination=True,
                            client="fabric_sp",
                        )
                    )
                except FabricOperationError:
                    return unknown
                listed = {}
                for page in pages:
                    for i in page.get("itemEntities", []):
                        listed.setdefault(str(i.get("workspaceId")).lower(), set()).add(
                            str(i.get("id")).lower()
                        )
                _ADMIN_ITEMS["tenant"] = (time.monotonic(), listed)
            for workspace in scan.get("workspaces") or []:
                workspace_id = str(workspace.get("id")).lower()
                scanned: Dict[str, Dict[str, Any]] = {}
                for value in workspace.values():
                    if isinstance(value, list):
                        for item in value:
                            if isinstance(item, dict) and item.get("id"):
                                scanned[str(item["id"]).lower()] = item
                if not listed.get(workspace_id, set()) <= set(scanned):
                    continue
                for item_id, item in scanned.items():
                    for tag_id in item.get("tags") or []:
                        if tag_id in wanted:
                            result[tag_id].append(
                                {
                                    "workspace_id": workspace_id,
                                    "item_id": item_id,
                                    "name": str(
                                        item.get("name")
                                        or item.get("displayName")
                                        or ""
                                    ),
                                }
                            )
                unknown.discard(workspace_id.lower())
        return unknown

    def delete_domain(self, domain_id):
        from sempy_labs.admin import delete_domain

        self._call(lambda: delete_domain(domain_id), write=True)

    def unassign_workspace_domain(self, domain_id, workspace_id):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.admin.unassign_domain_workspaces accepts workspace names only.
        self._call(
            lambda: _base_api(
                request=f"/v1/admin/domains/{domain_id}/unassignWorkspaces",
                method="post",
                payload={"workspacesIds": [workspace_id]},
                client="fabric_sp",
            ),
            write=True,
        )

    def unapply_tags(self, workspace_id, item_id, item_type, tag_ids):
        from sempy_labs._tags import unapply_tags

        self._call(
            lambda: unapply_tags(
                item=item_id, type=item_type, tags=list(tag_ids), workspace=workspace_id
            ),
            write=True,
        )

    def delete_tag(self, tag_id):
        from sempy_labs.admin import delete_tag

        self._call(lambda: delete_tag(tag_id), write=True)

    # -- Phase 4 -------------------------------------------------------------
    def list_connections(self):
        """Connections the current identity can use (for choosing one; read only)."""

        from sempy_labs.connection import list_connections

        frame = self._call(list_connections)
        return [
            {
                "id": str(row.get("Connection Id")),
                "name": row.get("Connection Name"),
                "type": row.get("Connection Type"),
                "path": row.get("Connection Path"),
            }
            for row in frame.to_dict(orient="records")
        ]

    def get_connection(self, connection_id):
        from sempy_labs._helper_functions import _base_api

        # Semantic Link Labs has no single-connection read; a connection the
        # identity cannot use is reported as denied or not found (AC-21.1).
        return self._call(
            lambda: _base_api(
                request=f"/v1/connections/{connection_id}", client="fabric_sp"
            ).json()
        )

    def create_connection(self, payload):
        from sempy_labs._helper_functions import _base_api

        # Posted directly: Semantic Link Labs' create_*_connection helpers take the
        # secret as an argument of a logged function, print, and cannot use a
        # workspace identity or a Key Vault reference.
        return self._call(
            lambda: _base_api(
                request="/v1/connections",
                method="post",
                payload=payload,
                status_codes=201,
                client="fabric_sp",
            ).json(),
            write=True,
        )

    def delete_connection(self, connection_id):
        from sempy_labs.connection import delete_connection

        self._call(lambda: delete_connection(connection_id), write=True)

    def supported_credential_types(self, connection_type):
        from sempy_labs._helper_functions import _base_api

        cache = self.__dict__.setdefault("_credential_types", {})
        if connection_type not in cache:
            try:
                responses = self._call(
                    lambda: _base_api(
                        request="/v1/connections/supportedConnectionTypes",
                        client="fabric_sp",
                        uses_pagination=True,
                    )
                )
            except FabricOperationError:
                return None
            for r in responses:
                for v in r.get("value", []):
                    cache[v.get("type")] = list(v.get("supportedCredentialTypes") or [])
            cache.setdefault(connection_type, None)
        return cache.get(connection_type)

    def list_gateways(self):
        from sempy_labs.gateway import list_gateways

        frame = self._call(list_gateways)
        return [
            {
                "id": str(row.get("Gateway Id")),
                "name": row.get("Gateway Name"),
                "type": row.get("Type"),
            }
            for row in frame.to_dict(orient="records")
        ]

    def list_lakehouse_tables(self, workspace_id, lakehouse_id):
        from sempy_labs._helper_functions import _base_api

        responses = self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/lakehouses/{lakehouse_id}/tables",
                uses_pagination=True,
                client="fabric_sp",
            )
        )
        return [str(t.get("name")) for r in responses for t in r.get("data", [])]

    def list_databricks_catalogs(self):
        from sempy_labs.mirrored_azure_databricks_catalog import (
            list_mirrored_azure_databricks_catalogs,
        )

        if not hasattr(self, "_databricks_catalogs"):
            self.find_items_by_name("")  # builds the item index once
            workspaces = {
                item["workspaceId"]
                for items in self._item_index.values()
                for item in items
                if str(item.get("type")).lower() == "mirroredazuredatabrickscatalog"
            }
            found = []
            for workspace_id in sorted(workspaces):
                try:
                    frame = self._call(
                        lambda w=workspace_id: list_mirrored_azure_databricks_catalogs(
                            workspace=w
                        )
                    )
                except FabricOperationError:
                    continue
                found += [
                    {
                        "id": row["Mirrored Azure Databricks Catalog Id"],
                        "displayName": row["Mirrored Azure Databricks Catalog Name"],
                        "workspaceId": workspace_id,
                        "catalogName": row["Catalog Name"],
                    }
                    for _, row in frame.iterrows()
                ]
            self._databricks_catalogs = found
        return list(self._databricks_catalogs)

    def list_mirrored_databases(self, workspace_id):
        from sempy_labs.mirrored_database import list_mirrored_databases

        frame = self._call(lambda: list_mirrored_databases(workspace=workspace_id))
        return [
            {
                "id": row["Mirrored Database Id"],
                "displayName": row["Mirrored Database Name"],
            }
            for _, row in frame.iterrows()
        ]

    def get_mirror_definition(self, workspace_id, item_id):
        import base64
        import json

        from sempy_labs._helper_functions import _base_api

        result = self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/mirroredDatabases/{item_id}/getDefinition",
                method="post",
                lro_return_json=True,
                status_codes=None,
                client="fabric_sp",
            )
        )
        for part in (result.get("definition") or {}).get("parts", []):
            if part.get("path") == "mirroring.json":
                return json.loads(base64.b64decode(part["payload"]).decode("utf-8"))
        raise Unverifiable("The mirror definition has no mirroring.json part.")

    @staticmethod
    def _definition_parts(definition):
        import base64
        import json

        payload = base64.b64encode(json.dumps(definition).encode("utf-8")).decode(
            "utf-8"
        )
        return {
            "parts": [
                {
                    "path": "mirroring.json",
                    "payload": payload,
                    "payloadType": "InlineBase64",
                }
            ]
        }

    def create_mirrored_database(self, workspace_id, name, definition):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.mirrored_database.create_mirrored_database takes no definition
        # and does not return the created item.
        return self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/mirroredDatabases",
                method="post",
                payload={
                    "displayName": name,
                    "definition": self._definition_parts(definition),
                },
                lro_return_json=True,
                status_codes=[201, 202],
                client="fabric_sp",
            ),
            write=True,
        )

    def update_mirror_definition(self, workspace_id, item_id, definition):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.mirrored_database.update_mirrored_database_definition base64-encodes a dict and
        # uses an undocumented part path (mirroredDatabase.json instead of mirroring.json).
        self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/mirroredDatabases/{item_id}/updateDefinition",
                method="post",
                payload={"definition": self._definition_parts(definition)},
                lro_return_status_code=True,
                status_codes=None,
                client="fabric_sp",
            ),
            write=True,
        )

    def start_mirroring(self, workspace_id, item_id):
        from sempy_labs.mirrored_database import start_mirroring

        self._call(lambda: start_mirroring(item_id, workspace=workspace_id), write=True)

    def stop_mirroring(self, workspace_id, item_id):
        from sempy_labs.mirrored_database import stop_mirroring

        self._call(lambda: stop_mirroring(item_id, workspace=workspace_id), write=True)

    def get_mirroring_status(self, workspace_id, item_id):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.mirrored_database.get_mirroring_status prints the error and drops it.
        response = self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/mirroredDatabases/{item_id}/getMirroringStatus",
                method="post",
                client="fabric_sp",
            ).json()
        )
        error = response.get("error")
        return {
            "status": response.get("status"),
            "error": (
                safe_detail(str(error.get("message") or error), 300) if error else None
            ),
        }

    def get_tables_mirroring_status(self, workspace_id, item_id):
        from sempy_labs.mirrored_database import get_tables_mirroring_status

        frame = self._call(
            lambda: get_tables_mirroring_status(item_id, workspace=workspace_id)
        )

        def text(value):
            # The wrapper casts columns to str, which turns a missing error into "None".
            value = None if value is None else str(value).strip()
            return (
                None if not value or value.lower() in ("none", "nan", "<na>") else value
            )

        return [
            {
                "schema": text(row["Source Schema Name"]),
                "table": text(row["Source Table Name"]),
                "status": text(row["Status"]),
                "error": text(row["Error Message"]),
            }
            for _, row in frame.iterrows()
        ]

    def delete_mirrored_database(self, workspace_id, item_id):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.mirrored_database.delete_mirrored_database looks the item up first, so an
        # already-deleted mirror fails as a lookup error instead of the 404 undo treats as done.
        self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/mirroredDatabases/{item_id}",
                method="delete",
                client="fabric_sp",
            ),
            write=True,
        )

    def get_shortcut(self, workspace_id, lakehouse_id, path, name):
        from sempy_labs._helper_functions import _base_api

        try:
            return self._call(
                lambda: _base_api(
                    request=f"/v1/workspaces/{workspace_id}/items/{lakehouse_id}/shortcuts/{path}/{name}",
                    client="fabric_sp",
                ).json()
            )
        except FabricOperationError as exc:
            if exc.kind == "not_found":
                return None
            raise

    def list_shortcuts(self, workspace_id, lakehouse_id):
        from sempy_labs._helper_functions import _base_api

        responses = self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/items/{lakehouse_id}/shortcuts",
                uses_pagination=True,
                client="fabric_sp",
            )
        )
        return [v for response in responses for v in response.get("value", [])]

    def create_shortcut(
        self, workspace_id, lakehouse_id, path, name, target, overwrite=False
    ):
        from sempy_labs._helper_functions import _base_api

        # sempy_labs.lakehouse.create_shortcut supports only Tables, ADLS/S3, alters
        # the name and has no conflict policy; the documented call is used instead.
        policy = "CreateOrOverwrite" if overwrite else "Abort"
        return self._call(
            lambda: _base_api(
                request=f"/v1/workspaces/{workspace_id}/items/{lakehouse_id}/shortcuts"
                f"?shortcutConflictPolicy={policy}",
                method="post",
                payload={"path": path, "name": name, "target": target},
                status_codes=[200, 201],
                client="fabric_sp",
            ).json(),
            write=True,
        )

    def delete_shortcut(self, workspace_id, lakehouse_id, path, name):
        from sempy_labs.lakehouse import delete_shortcut

        self._call(
            lambda: delete_shortcut(
                shortcut_name=name,
                shortcut_path=path,
                lakehouse=lakehouse_id,
                workspace=workspace_id,
            ),
            write=True,
        )


# ---------------------------------------------------------------------------
# Permission preflight (FR-02)
# ---------------------------------------------------------------------------
def run_preflight(
    fabric: FabricAdapter,
    destination_workspace_id: Optional[str],
    purview_experiences: Dict[str, Dict[str, Any]],
) -> Dict[str, Any]:
    """Report the permissions and prerequisites for each proposed operation.

    Only reads are attempted. Where authorization for a write cannot be
    established without attempting the write, the result is ``unknown``,
    never ``authorized`` (AC-02.2). Services remain authoritative at execution.
    """

    import concurrent.futures

    checks: List[Dict[str, Any]] = []
    capacities: List[Any] = []
    accessible: List[Dict[str, str]] = []
    # The probes are independent reads: run at once (one after another they took
    # about 4 s of opening the tool in Fabric).
    probes = {
        "domains": fabric.probe_admin_domains,
        "capacities": lambda: capacities.extend(fabric.list_capacities()),
        "tags": fabric.probe_tags,
        "workspaces": lambda: accessible.extend(fabric.list_workspaces()),
    }
    with concurrent.futures.ThreadPoolExecutor(len(probes)) as pool:
        futures = {k: pool.submit(check_from_probe, f) for k, f in probes.items()}
        probed = {k: f.result() for k, f in futures.items()}

    for experience, info in purview_experiences.items():
        state = info.get("state")
        result = {"present": AUTHORIZED, "absent": AUTHORIZED}.get(state, UNKNOWN)
        if info.get("reason") == "ACCESS_DENIED":
            result = DENIED_PERMISSION
        checks.append(
            {
                "operation": f"Inventory Purview {experience.replace('_', ' ').title()}",
                "requires": "Purview reader role on the scopes to inventory",
                "result": result,
                "detail": (
                    "Not present for this account."
                    if state == "absent"
                    else None if state == "present" else info.get("reason")
                ),
            }
        )

    domains, domains_detail = probed["domains"]
    checks.append(
        {
            "operation": "Read Fabric domains",
            "requires": "Fabric administrator",
            "result": domains,
            "detail": domains_detail,
        }
    )
    checks.append(
        {
            "operation": "Create or update Fabric domains",
            "requires": "Fabric administrator",
            "result": DENIED_PERMISSION if domains == DENIED_PERMISSION else UNKNOWN,
            "detail": (
                "Blocked: the current identity cannot read tenant domains, so it lacks the "
                "Fabric administrator authority needed to create them."
                if domains == DENIED_PERMISSION
                else "Read access confirmed; create permission is only verified by the "
                "service when an approved operation runs."
            ),
        }
    )
    capacity_result, capacity_detail = probed["capacities"]
    if capacity_result == AUTHORIZED and not capacities:
        capacity_result = DENIED_PERMISSION
        capacity_detail = (
            "No active capacity can be assigned by this identity, so no new "
            "workspace can be created."
        )
    checks.append(
        {
            "operation": "Create Fabric workspaces",
            "requires": "Permission to create workspaces and assign them to a capacity "
            "(capacity contributor)",
            "result": capacity_result,
            "detail": capacity_detail
            or "Creation is only verified by the service when an approved operation runs.",
        }
    )
    checks.append(
        {
            "operation": "Assign workspaces to a domain",
            # Domains - Assign Domain Workspaces By Ids (admin API): no workspace role.
            "requires": "Fabric administrator",
            "result": DENIED_PERMISSION if domains == DENIED_PERMISSION else UNKNOWN,
            "detail": (
                "Blocked: the current identity cannot read tenant domains, so it is not "
                "a Fabric administrator."
                if domains == DENIED_PERMISSION
                else "Checked by the service when an approved operation runs."
            ),
        }
    )
    tags, tags_detail = probed["tags"]
    checks.append(
        {
            "operation": "Read Fabric tags",
            "requires": "Fabric tag read access",
            "result": tags,
            "detail": tags_detail,
        }
    )
    checks.append(
        {
            "operation": "Apply tags, descriptions and labels to Fabric items",
            "requires": "Contributor (or higher) on each target workspace and item; "
            "label usage rights for labels",
            "result": UNKNOWN,
            "detail": "Write permission is per item and cannot be proven without writing; "
            "it is checked again when each approved operation runs.",
        }
    )

    workspaces_result, workspaces_detail = probed["workspaces"]
    destination_visible = (
        any(w["id"] == destination_workspace_id for w in accessible)
        if destination_workspace_id
        else None
    )
    checks.append(
        {
            "operation": "Access the migration workspace",
            "requires": "Workspace role on the migration workspace",
            "result": (
                AUTHORIZED
                if destination_visible
                else (
                    DENIED_PERMISSION
                    if destination_visible is False and workspaces_result == AUTHORIZED
                    else UNKNOWN
                )
            ),
            "detail": workspaces_detail,
        }
    )
    return {
        "checks": checks,
        "workspaces": {
            "result": workspaces_result,
            "accessible_count": len(accessible),
            "accessible": accessible[:500],
            "statement": (
                f"The current identity can access {len(accessible)} workspace(s). Other "
                "workspaces are inaccessible to it and are not evidence of absence."
                if workspaces_result == AUTHORIZED
                else "Accessible workspaces could not be listed."
            ),
        },
    }

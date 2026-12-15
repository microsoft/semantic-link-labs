"""Read-only HTTP client and paginators for the Purview data planes.

Ported from PV2FAB (``pv2fab/core.py``): retries with Retry-After, one token
refresh on 401, a sliding-window rate limiter, strict response-shape checks and
one paginator per documented contract. The client only ever reads: anything
other than a GET, or one of the documented read-only query POSTs, is refused
before a request is built (spec assumption A-03, source reads are
non-mutating).
"""

import email.utils
import random
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

from sempy_labs.migration._purview_to_fabric._redaction import (
    safe_detail,
    sanitize_url,
)

MAX_RETRY_AFTER_SECONDS = 900
MAX_BACKOFF_SECONDS = 60
MAX_PAGES_GUARD = 10000

# Documented POST operations that read: Data Map search and Unified Catalog
# Data Columns query. Matched on the exact path.
READ_ONLY_POST_PATHS = (
    "/datamap/api/search/query",
    "/datagovernance/catalog/dataColumns/query",
)

# Documented per-family limits (requests, window seconds) from Learn.
RATE_LIMITS: Dict[str, Tuple[int, int]] = {
    "uc_list": (100, 20),
    "uc_data_assets": (150, 20),
    "uc_data_columns": (100, 20),
    "uc_policies": (100, 20),
}


class ApiError(Exception):
    """An HTTP error answered by a Purview service."""

    def __init__(
        self,
        status: int,
        body: Any,
        url: str,
        method: str = "GET",
        request_id: Optional[str] = None,
    ):
        self.status = status
        self.url = sanitize_url(url)
        self.method = method
        self.request_id = request_id
        self.error_class = classify_http_error(status)
        self.detail = safe_detail(body)
        super().__init__(
            f"{method} {self.url} -> HTTP {status} [{self.error_class}] {self.detail}"
        )


class PolicyError(Exception):
    """A request was refused before being sent because it could modify Purview."""


class ContractError(Exception):
    """A response does not have the documented shape."""


def classify_http_error(status: int) -> str:
    """Map an HTTP status to a stable error class."""

    return {
        0: "NETWORK",
        400: "INVALID_REQUEST",
        401: "AUTHENTICATION",
        403: "AUTHORIZATION",
        404: "NOT_FOUND",
        409: "CONFLICT",
        429: "THROTTLED",
    }.get(status, "SERVER_ERROR" if status >= 500 else f"HTTP_{status}")


def is_permission_error(exc: BaseException) -> bool:
    """Whether an exception means the caller is not allowed to see the resource."""

    return isinstance(exc, ApiError) and exc.status in (401, 403)


class RateLimiter:
    """Sliding-window limiter per endpoint family."""

    def __init__(
        self,
        limits: Optional[Dict[str, Tuple[int, int]]] = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.limits = dict(RATE_LIMITS if limits is None else limits)
        self._calls: Dict[str, List[float]] = {}
        self._sleep = sleep
        self._clock = clock

    def acquire(self, family: str) -> None:
        limit = self.limits.get(family)
        if not limit:
            return
        max_calls, window = limit
        now = self._clock()
        calls = [t for t in self._calls.get(family, []) if now - t < window]
        if len(calls) >= max_calls:
            wait = window - (now - calls[0]) + 0.05
            if wait > 0:
                self._sleep(wait)
                now = self._clock()
                calls = [t for t in calls if now - t < window]
        calls.append(now)
        self._calls[family] = calls


def _retry_after_seconds(headers: Dict[str, Any]) -> Optional[float]:
    value = headers.get("Retry-After") or headers.get("retry-after")
    if value is None or str(value).strip() == "":
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        pass
    try:
        when = email.utils.parsedate_to_datetime(str(value))
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError, IndexError):
        return None


def _retry_delay(headers: Dict[str, Any], attempt: int) -> float:
    retry_after = _retry_after_seconds(headers)
    if retry_after is not None:
        return retry_after
    return min(2**attempt, MAX_BACKOFF_SECONDS) * (0.5 + 0.5 * random.random())


def _safe_json(response: Any) -> Any:
    try:
        return response.json()
    except Exception:
        return getattr(response, "text", "")


class PurviewClient:
    """Read-only REST client for the Purview Data Map and Unified Catalog.

    Parameters
    ----------
    session : typing.Any
        Any object with ``request(method, url, headers=, json=, params=,
        timeout=)`` returning an object with ``status_code``, ``headers``,
        ``text`` and ``json()`` (a ``requests.Session`` in a notebook, a fake
        in tests).
    token_provider : typing.Callable
        ``token_provider(force_refresh=False) -> str`` returning a Purview
        access token.
    """

    def __init__(
        self,
        session: Any,
        token_provider: Callable[..., str],
        rate_limiter: Optional[RateLimiter] = None,
        max_retries: int = 5,
        timeout: int = 120,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.session = session
        self.token_provider = token_provider
        self.rate_limiter = rate_limiter or RateLimiter()
        self.max_retries = max_retries
        self.timeout = timeout
        self._sleep = sleep
        self._lock = threading.RLock()
        self.stats: Dict[str, int] = {"reads": 0, "refused": 0, "retries": 0}

    def enforce_read_only(self, method: str, url: str) -> None:
        """Refuse any request that could modify the source catalog."""

        method = method.upper()
        if method == "GET":
            return
        path = urllib.parse.urlparse(url).path or ""
        if method == "POST" and path in READ_ONLY_POST_PATHS:
            return
        with self._lock:
            self.stats["refused"] += 1
        raise PolicyError(
            f"{method} {path or url} was refused: the migration never modifies Purview."
        )

    def request(
        self,
        method: str,
        url: str,
        family: str = "purview",
        params: Optional[Dict[str, Any]] = None,
        json_body: Any = None,
    ) -> Any:
        """Send a read request and return the parsed JSON payload."""

        method = method.upper()
        self.enforce_read_only(method, url)
        refreshed = False
        attempt = 0
        last_status, last_body, request_id = 0, "no response", None
        while attempt <= self.max_retries:
            attempt += 1
            with self._lock:
                self.rate_limiter.acquire(family)
            token = self.token_provider(force_refresh=False)
            headers = {
                "Authorization": "Bearer " + token,
                "Content-Type": "application/json",
            }
            try:
                response = self.session.request(
                    method,
                    url,
                    headers=headers,
                    json=json_body,
                    params=params,
                    timeout=self.timeout,
                )
            except Exception as exc:
                # Transport failure: every request this client sends is a read,
                # so repeating it is harmless.
                last_status, last_body = 0, f"transport error: {type(exc).__name__}"
                if attempt > self.max_retries:
                    break
                with self._lock:
                    self.stats["retries"] += 1
                self._sleep(_retry_delay({}, attempt))
                continue

            status = getattr(response, "status_code", 0)
            response_headers = getattr(response, "headers", {}) or {}
            request_id = response_headers.get(
                "x-ms-request-id"
            ) or response_headers.get("RequestId")
            last_status = status
            if status == 401 and not refreshed:
                refreshed = True
                from sempy_labs.migration._purview_to_fabric._fabric import (
                    AUTH_EVENTS,
                    _auth_logger,
                )

                AUTH_EVENTS.append(
                    {
                        "audience": "Microsoft Purview",
                        "status": 401,
                        "code": "refreshed with force_refresh",
                        "attempt": 1,
                        "outcome": "retrying",
                        "at": time.time(),
                    }
                )
                _auth_logger.warning(
                    "Purview to Fabric: Microsoft Purview refused the token (HTTP 401); "
                    "asking the credential for a new one"
                )
                self.token_provider(force_refresh=True)
                continue
            if status == 429 or status >= 500:
                last_body = str(getattr(response, "text", ""))[:1000]
                if attempt > self.max_retries:
                    break
                delay = _retry_delay(response_headers, attempt)
                if delay > MAX_RETRY_AFTER_SECONDS:
                    raise ApiError(
                        status,
                        f"the service asked to wait {delay:.0f} s; run the inventory again later",
                        url,
                        method,
                        request_id,
                    )
                with self._lock:
                    self.stats["retries"] += 1
                self._sleep(delay)
                continue
            if status >= 400:
                raise ApiError(status, _safe_json(response), url, method, request_id)
            with self._lock:
                self.stats["reads"] += 1
            if status == 204 or not getattr(response, "text", ""):
                return None
            return _safe_json(response)
        raise ApiError(last_status, last_body, url, method, request_id)

    def get(self, url: str, family: str = "purview", params=None) -> Any:
        return self.request("GET", url, family=family, params=params)

    def post(
        self, url: str, json_body: Any, family: str = "purview", params=None
    ) -> Any:
        return self.request(
            "POST", url, family=family, params=params, json_body=json_body
        )


# ---------------------------------------------------------------------------
# Response validation
# ---------------------------------------------------------------------------
@dataclass
class PageResult:
    items: List[Any]
    pages: int
    mechanism: str
    truncated: bool = False


def collection_of(
    payload: Any, key: str, where: str, bare_list_ok: bool = False
) -> List[Dict[str, Any]]:
    """Return the ``key`` collection of a list response; every element must be an object.

    A missing body or collection raises :class:`ContractError` so an unreadable
    page is never mistaken for an empty one.
    """

    if isinstance(payload, list) and bare_list_ok:
        items = payload
    elif isinstance(payload, dict):
        if key not in payload:
            raise ContractError(
                f"{where}: the response has no '{key}' collection (keys: {sorted(payload)[:8]})"
            )
        items = payload[key]
        if not isinstance(items, list):
            raise ContractError(f"{where}: '{key}' must be a list")
    else:
        raise ContractError(
            f"{where}: expected a JSON object, got {type(payload).__name__}"
        )
    for index, item in enumerate(items):
        if not isinstance(item, dict):
            raise ContractError(f"{where}: {key}[{index}] must be a JSON object")
    return items


def next_link_of(
    payload: Any, origin: str, where: str, key: str = "nextLink"
) -> Optional[str]:
    """A documented absolute next link on the same host, or None at the end.

    A link to another host is refused: following it would send the bearer token
    there.
    """

    link = payload.get(key) if isinstance(payload, dict) else None
    if link in (None, ""):
        return None
    if not isinstance(link, str):
        raise ContractError(f"{where}: {key} must be a string")
    parsed, start = urllib.parse.urlparse(link), urllib.parse.urlparse(origin)
    if (
        parsed.scheme != "https"
        or not parsed.netloc
        or parsed.netloc.lower() != start.netloc.lower()
    ):
        raise ContractError(f"{where}: malformed or foreign {key}")
    return link


def validated_items(
    items: Sequence[Dict[str, Any]], id_keys: Sequence[str], where: str
) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Items with a unique identity, plus the problems found.

    Items repeated across pages are counted once (AC-04.1); items without an
    identity are reported so the extraction is marked partial rather than
    silently short.
    """

    valid, seen, missing, duplicates = [], set(), 0, 0
    for item in items:
        ident = next(
            (item.get(k) for k in id_keys if item.get(k) not in (None, "")), None
        )
        if not isinstance(ident, (str, int)):
            missing += 1
            continue
        if ident in seen:
            duplicates += 1
            continue
        seen.add(ident)
        valid.append(item)
    problems = []
    if missing:
        problems.append(f"{missing} {where} item(s) without {'/'.join(id_keys)}")
    if duplicates:
        problems.append(f"{duplicates} repeated {where} item(s) were counted once")
    return valid, problems


# ---------------------------------------------------------------------------
# Paginators (one per documented contract)
# ---------------------------------------------------------------------------
def paginate_limit_offset(
    client: PurviewClient,
    url: str,
    api_version: str,
    page_size: int = 500,
    extra_params: Optional[Dict[str, Any]] = None,
    family: str = "purview_datamap",
) -> PageResult:
    """Atlas lists: ``limit`` + ``offset``, response is a bare JSON list."""

    items: List[Any] = []
    offset, pages = 0, 0
    while pages < MAX_PAGES_GUARD:
        params = dict(extra_params or {})
        params.update(
            {"limit": page_size, "offset": offset, "api-version": api_version}
        )
        payload = client.get(url, family=family, params=params)
        batch = collection_of(payload, "value", "Atlas list", bare_list_ok=True)
        pages += 1
        items.extend(batch)
        if len(batch) < page_size:
            return PageResult(items, pages, "limit_offset")
        offset += page_size
    return PageResult(items, pages, "limit_offset", truncated=True)


def paginate_next_link(
    client: PurviewClient, url: str, family: str, origin: Optional[str] = None
) -> PageResult:
    """Absolute ``nextLink`` listing, guarded against cycles and foreign hosts."""

    origin = origin or url
    items: List[Any] = []
    pages, seen = 0, set()
    next_url: Optional[str] = url
    while next_url and pages < MAX_PAGES_GUARD:
        if next_url in seen:
            return PageResult(items, pages, "next_link", truncated=True)
        seen.add(next_url)
        payload = client.get(next_url, family=family)
        items.extend(
            collection_of(payload, "value", "nextLink listing", bare_list_ok=True)
        )
        pages += 1
        next_url = next_link_of(payload, origin, "nextLink listing")
    return PageResult(items, pages, "next_link", truncated=bool(next_url))


def paginate_skip_top(
    client: PurviewClient,
    url: str,
    api_version: str,
    page_size: int = 100,
    extra_params: Optional[Dict[str, Any]] = None,
    family: str = "uc_list",
    on_page: Optional[Callable[[int, int], None]] = None,
) -> PageResult:
    """Unified Catalog lists: ``skip`` + ``top``, switching to ``nextLink`` if offered."""

    items: List[Any] = []
    skip, pages = 0, 0
    while pages < MAX_PAGES_GUARD:
        params = dict(extra_params or {})
        params.update({"api-version": api_version, "skip": skip, "top": page_size})
        payload = client.get(url, family=family, params=params)
        batch = collection_of(
            payload, "value", "Unified Catalog list", bare_list_ok=True
        )
        link = next_link_of(payload, url, "Unified Catalog list")
        pages += 1
        items.extend(batch)
        if on_page is not None:
            on_page(pages, len(items))
        if link:
            rest = paginate_next_link(client, link, family, origin=url)
            return PageResult(
                items + rest.items,
                pages + rest.pages,
                "skip_top+next_link",
                rest.truncated,
            )
        if len(batch) < page_size:
            return PageResult(items, pages, "skip_top")
        skip += page_size
    return PageResult(items, pages, "skip_top", truncated=True)


def paginate_skip_token(
    client: PurviewClient, url: str, api_version: str, family: str = "purview_account"
) -> PageResult:
    """``$skipToken`` listing (Purview account data plane: collections)."""

    items: List[Any] = []
    pages, token, seen = 0, None, set()
    while pages < MAX_PAGES_GUARD:
        params: Dict[str, Any] = {"api-version": api_version}
        if token:
            params["$skipToken"] = token
        payload = client.get(url, family=family, params=params)
        items.extend(
            collection_of(payload, "value", "skipToken listing", bare_list_ok=True)
        )
        pages += 1
        link = next_link_of(payload, url, "skipToken listing")
        if not link:
            return PageResult(items, pages, "skip_token")
        query = urllib.parse.parse_qs(urllib.parse.urlparse(link).query)
        next_token = (query.get("$skipToken") or query.get("skipToken") or [None])[0]
        if not next_token:
            raise ContractError("skipToken listing: nextLink carries no $skipToken")
        if next_token in seen:
            return PageResult(items, pages, "skip_token", truncated=True)
        seen.add(next_token)
        token = next_token
    return PageResult(items, pages, "skip_token", truncated=True)


def paginate_values_skip_token(
    client: PurviewClient, url: str, api_version: str, family: str = "uc_policies"
) -> PageResult:
    """Unified Catalog Policies - List: ``values`` collection and ``skipToken``."""

    items: List[Any] = []
    pages, token, seen = 0, None, set()
    while pages < MAX_PAGES_GUARD:
        params: Dict[str, Any] = {"api-version": api_version}
        if token:
            params["skipToken"] = token
        payload = client.get(url, family=family, params=params)
        items.extend(collection_of(payload, "values", "Policies - List"))
        pages += 1
        token = payload.get("skipToken") or None
        if not token:
            return PageResult(items, pages, "skip_token")
        if token in seen:
            return PageResult(items, pages, "skip_token", truncated=True)
        seen.add(token)
    return PageResult(items, pages, "skip_token", truncated=True)


def paginate_search_datamap(
    client: PurviewClient,
    url: str,
    api_version: str,
    page_size: int = 1000,
    on_page: Optional[Callable[[int, int], None]] = None,
) -> PageResult:
    """Data Map ``search/query``: POST with ``continuationToken`` in body and response.

    ``on_page(pages, items)`` is called after every page (progress reporting).
    """

    items: List[Any] = []
    pages, token, seen = 0, None, set()
    while pages < MAX_PAGES_GUARD:
        body: Dict[str, Any] = {"keywords": None, "limit": page_size}
        if token:
            body["continuationToken"] = token
        payload = client.post(
            url,
            json_body=body,
            family="purview_datamap",
            params={"api-version": api_version},
        )
        batch = collection_of(payload, "value", "Data Map search/query")
        pages += 1
        items.extend(batch)
        if on_page is not None:
            on_page(pages, len(items))
        token = payload.get("continuationToken") or None
        if not batch or not token:
            return PageResult(items, pages, "search_continuation")
        if token in seen:
            return PageResult(items, pages, "search_continuation", truncated=True)
        seen.add(token)
    return PageResult(items, pages, "search_continuation", truncated=True)


def parallel_map(
    fn: Callable[[Any], Any], items: Sequence[Any], workers: int
) -> Iterator[Tuple[Any, bool, Any]]:
    """Yield ``(item, ok, value_or_exception)`` in the order of ``items``.

    Independent Purview reads overlap in a small pool; with one worker this is
    a plain loop. Only Purview HTTP reads run in the pool (no sempy calls), so
    it is safe inside a Fabric PySpark notebook.
    """

    def capture(item):
        try:
            return True, fn(item)
        except Exception as exc:
            return False, exc

    items = list(items)
    if workers <= 1 or len(items) <= 1:
        for item in items:
            ok, value = capture(item)
            yield item, ok, value
        return
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for item, (ok, value) in zip(items, pool.map(capture, items)):
            yield item, ok, value

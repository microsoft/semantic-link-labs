"""Live end-to-end harness for the Purview to Fabric migration tool (not run in CI).

The live suite runs only with ``PV2FAB_LIVE=1`` and a test-kit manifest
(``PV2FAB_LIVE_MANIFEST=<path>`` or ``pytest --pv2fab-manifest <path>``). The manifest is
written by the tenant-agnostic test kit (``p2f-test-kit``): ``resources`` (what the
kit created), ``facts`` (tenant settings the suite needs) and ``expected[area][case]``
(the outcomes the tool must produce). See ``docs`` in this module's README section of
the test strategy for the case contract. No tenant identifiers live in this package.

Safety: :func:`write_guard` wraps every HTTP request made by this process. Reads are
allowed; a write is sent only when it matches ``facts.write_scope``; deletes only target
resources this run created. Purview is never written. :func:`snapshot` records the
in-scope Fabric state so each case can prove it restored it.
"""

import contextlib
import importlib
import json
import os
import re
import tempfile
import time
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional

FABRIC = "https://api.fabric.microsoft.com"
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
# Public client ID of the Azure CLI; used for username/password personas.
AZURE_CLI_CLIENT_ID = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"
# Evolution mutates the source and the destination, so it runs after every other area.
AREAS = ("standard", "scale", "delegation", "revert", "gap")
LAST_AREAS = ("evolution",)
# Fabric reads that are POSTs: they change nothing and are allowed anywhere.
READ_POSTS = (
    "/getMirroringStatus",
    "/getTablesMirroringStatus",
    "/getDefinition",
    "/admin/workspaces/getInfo",
)


class GuardError(RuntimeError):
    """A request outside the configured write scope was refused before it was sent."""


# -- manifest ---------------------------------------------------------------------------------
class LiveConfig:
    """The test-kit manifest, read for the live suite.

    ``facts`` keys used: ``tenant_id``, ``purview_account``, ``state``
    (``{"workspace_id", "lakehouse"}``), ``operator`` (persona name), ``personas``
    (``{name: {"kind", ...}}``), ``write_scope`` and optionally ``credential_factory``
    (``"module:function"`` returning ``{persona: TokenCredential}``) and ``mutate_command``.
    """

    def __init__(self, document: Dict[str, Any], path: Optional[str] = None):
        self.document, self.path = document, path
        self.facts = document.get("facts") or {}
        for key in ("tenant_id", "purview_account", "operator", "write_scope"):
            if key not in self.facts:
                raise ValueError(f"The test-kit manifest has no facts.{key}.")
        self._credentials: Dict[str, Any] = {}
        self._state_roles: Dict[str, Optional[str]] = {}
        factory = self.facts.get("credential_factory") or os.environ.get(
            "PV2FAB_LIVE_CREDENTIALS"
        )
        if factory:
            module, _, name = factory.partition(":")
            build = getattr(importlib.import_module(module), name)
            try:
                made = build(path) if path else build()
            except TypeError:
                made = build()
            self._credentials.update(
                {name: CachingCredential(cred) for name, cred in made.items()}
            )

    @classmethod
    def load(cls, path: Optional[str] = None) -> "LiveConfig":
        path = path or os.environ.get("PV2FAB_LIVE_MANIFEST")
        if not path or not os.path.exists(path):
            raise FileNotFoundError(
                "Set PV2FAB_LIVE_MANIFEST (or --pv2fab-manifest) to the test-kit manifest."
            )
        with open(path, encoding="utf-8") as handle:
            return cls(json.load(handle), path)

    def cases(self) -> List[Dict[str, Any]]:
        """Every ``expected[area][case]``, ordered: areas 1-6, then ``feature:<name>``."""

        expected = self.document.get("expected") or {}
        order = {a: i for i, a in enumerate(AREAS)}
        last = {a: len(AREAS) + 1 + i for i, a in enumerate(LAST_AREAS)}

        def rank(area):
            return (last.get(area, order.get(area, len(AREAS))), area)

        found = []
        for area in sorted(expected, key=rank):
            for case, spec in sorted(
                expected[area].items(), key=lambda kv: (kv[1].get("order", 0), kv[0])
            ):
                found.append({"area": area, "case": case, "spec": spec})
        return found

    def resource(self, kind: str, name: str) -> Optional[Dict[str, Any]]:
        return next(
            (
                r
                for r in self.document.get("resources") or []
                if r["kind"] == kind and r["name"] == name
            ),
            None,
        )

    # -- credentials ---------------------------------------------------------------------
    def credential(self, persona: str):
        """An ``azure.identity``-compatible credential (anything with ``get_token``)."""

        if persona in self._credentials:
            return self._credentials[persona]
        spec = (self.facts.get("personas") or {}).get(persona)
        if spec is None:
            raise KeyError(f"Persona '{persona}' is not in facts.personas.")
        self._credentials[persona] = CachingCredential(self._build(spec))
        return self._credentials[persona]

    def persona_has_purview(self, persona: str) -> bool:
        return (self.facts.get("personas") or {}).get(persona, {}).get("purview", True)

    def state_writable(self, persona: str) -> bool:
        """Whether ``persona``'s role on the migration-state workspace allows updates.

        The live run keeps state in local files, so the real lakehouse permission is
        read (as the operator) and modelled: Viewer, or no role, reads but cannot save.
        """

        if persona == self.facts["operator"]:
            return True
        workspace = (self.facts.get("state") or {}).get("workspace_id")
        upn = str(
            (self.facts.get("personas") or {}).get(persona, {}).get("upn") or ""
        ).casefold()
        if not workspace or not upn:
            return True
        if persona not in self._state_roles:
            import requests

            token = (
                self.credential(self.facts["operator"])
                .get_token("https://api.fabric.microsoft.com/.default")
                .token
            )
            response = requests.get(
                f"https://api.fabric.microsoft.com/v1/workspaces/{workspace}/roleAssignments",
                headers={"Authorization": f"Bearer {token}"},
                timeout=60,
            )
            response.raise_for_status()
            self._state_roles[persona] = next(
                (
                    a.get("role")
                    for a in response.json().get("value") or []
                    if str(
                        ((a.get("principal") or {}).get("userDetails") or {}).get(
                            "userPrincipalName"
                        )
                        or ""
                    ).casefold()
                    == upn
                ),
                None,
            )
        return self._state_roles[persona] in ("Admin", "Member", "Contributor")

    def _build(self, spec: Dict[str, Any]):
        from azure.identity import (
            AzureCliCredential,
            ClientSecretCredential,
            UsernamePasswordCredential,
        )

        tenant = self.facts["tenant_id"]
        kind = spec.get("kind", "azure_cli")
        if kind == "azure_cli":
            if spec.get("config_dir"):
                return ConfigDirCliCredential(tenant, spec["config_dir"])
            return AzureCliCredential(tenant_id=tenant, process_timeout=60)
        if kind == "password_from_key_vault":
            return UsernamePasswordCredential(
                AZURE_CLI_CLIENT_ID,
                spec["upn"],
                self.secret(spec["key_vault"], spec["password_secret"]),
                tenant_id=tenant,
            )
        if kind == "service_principal":
            vault = spec["key_vault"]
            return ClientSecretCredential(
                self.secret(vault, spec["tenant_secret"]),
                self.secret(vault, spec["client_id_secret"]),
                self.secret(vault, spec["client_secret_secret"]),
            )
        raise ValueError(f"Unknown persona kind '{kind}'.")

    def secret(self, vault: str, name: str) -> str:
        import requests

        token = (
            self.credential(self.facts["operator"])
            .get_token("https://vault.azure.net/.default")
            .token
        )
        response = requests.get(
            f"https://{vault}.vault.azure.net/secrets/{name}",
            params={"api-version": "7.4"},
            headers={"Authorization": f"Bearer {token}"},
            timeout=60,
        )
        response.raise_for_status()
        return response.json()["value"]


class CachingCredential:
    """Reuses a token until five minutes before it expires.

    Azure CLI credentials start an ``az`` process per call (about 1.5 s), and Semantic
    Link asks for a token on every request; in a notebook the token comes from memory.
    """

    def __init__(self, inner):
        self.inner = inner
        self._tokens: Dict[Any, Any] = {}

    def get_token(self, *scopes, **kwargs):
        key = (scopes, kwargs.get("tenant_id"), kwargs.get("claims"))
        token = self._tokens.get(key)
        if token is None or token.expires_on - time.time() < 300:
            token = self._tokens[key] = self.inner.get_token(*scopes, **kwargs)
        return token


class ConfigDirCliCredential:
    """Azure CLI credential bound to one ``AZURE_CONFIG_DIR`` (one signed-in user)."""

    def __init__(self, tenant_id: str, config_dir: str):
        self.tenant_id, self.config_dir = tenant_id, config_dir

    def get_token(self, *scopes, **kwargs):
        from azure.identity import AzureCliCredential

        previous = os.environ.get("AZURE_CONFIG_DIR")
        os.environ["AZURE_CONFIG_DIR"] = self.config_dir
        try:
            return AzureCliCredential(
                tenant_id=self.tenant_id, process_timeout=60
            ).get_token(*scopes, **kwargs)
        finally:
            if previous is None:
                os.environ.pop("AZURE_CONFIG_DIR", None)
            else:
                os.environ["AZURE_CONFIG_DIR"] = previous


# -- sessions ---------------------------------------------------------------------------------
@contextlib.contextmanager
def as_persona(config: LiveConfig, persona: str) -> Iterator[Any]:
    """Run Semantic Link Labs Fabric calls as ``persona`` (no notebookutils needed)."""

    import sys

    sys.modules.setdefault("notebookutils", type(sys)("notebookutils"))
    import sempy_labs._authentication as sll_auth

    cred = config.credential(persona)
    token = sll_auth.token_provider.set(sll_auth.ServicePrincipalTokenProvider(cred))
    try:
        yield cred
    finally:
        sll_auth.token_provider.reset(token)


class ReadOnlyStore:
    """A persona's view of the shared state when its workspace role cannot update it."""

    def __init__(self, store):
        self.store = store
        self.description = store.description

    def __getattr__(self, name):
        return getattr(self.store, name)

    def save(self, state) -> None:
        raise PermissionError(
            "403 This request is not authorized to perform this operation"
        )

    def claim(self, *args, **kwargs):
        from sempy_labs.migration._purview_to_fabric._state import (
            LeaseUnavailableError,
        )

        raise LeaseUnavailableError(
            "The lease table cannot be updated with your access."
        )


def make_session(
    config: LiveConfig, persona: str, state_dir: str, read_cache: Any = None
):
    """A MigrationSession for ``persona`` with a local JSON state store shared by ``state_dir``.

    ``read_cache`` (a ``FabricReadCache``) is shared by the persona's sessions in a run.
    """

    from sempy_labs.migration._purview_to_fabric._auth import credential_token_provider
    from sempy_labs.migration._purview_to_fabric._engine import MigrationSession
    from sempy_labs.migration._purview_to_fabric._fabric import (
        SemanticLinkFabricAdapter,
    )
    from sempy_labs.migration._purview_to_fabric._state import JsonFileStateStore

    if config.persona_has_purview(persona):
        provider: Callable[..., str] = credential_token_provider(
            config.credential(persona), f"live persona {persona}"
        )
    else:

        def provider(*_args, **_kwargs):
            raise RuntimeError("This persona has no Purview access in this run.")

        provider.description = f"live persona {persona} (no Purview)"  # type: ignore[attr-defined]
    store = JsonFileStateStore(state_dir)
    if not config.state_writable(persona):
        store = ReadOnlyStore(store)
    return MigrationSession(
        config.facts["purview_account"],
        store,
        SemanticLinkFabricAdapter(),
        provider,
        workspace=(config.facts.get("state") or {}).get("workspace_id"),
        fabric_read_cache=read_cache,
    )


def new_state_dir() -> str:
    return tempfile.mkdtemp(prefix="pv2fab-live-")


# -- write guard -------------------------------------------------------------------------------
class WriteScope:
    """What a live run may change, from ``facts.write_scope``."""

    def __init__(self, scope: Dict[str, Any]):
        self.workspaces = set(scope.get("workspace_ids") or [])
        self.landing = set(scope.get("landing_workspace_ids") or [])
        self.domain_names = set(scope.get("create_domain_names") or [])
        self.tag_names = set(scope.get("create_tag_names") or [])
        self.labels = set(scope.get("label_ids") or [])
        self.connections = set(scope.get("connection_ids") or [])
        self.created: Dict[str, set] = {"domain": set(), "tag": set(), "mirror": set()}
        # Names that existed before the run: never created again, even when listed.
        self.protected_domains: set = set()
        self.protected_tags: set = set()
        self.log: List[Dict[str, Any]] = []
        self.refused: List[str] = []

    def protect(self, domain_names, tag_names) -> None:
        self.protected_domains = {str(n).casefold() for n in domain_names}
        self.protected_tags = {str(n).casefold() for n in tag_names}

    def may_create_domain(self, name) -> bool:
        return (
            name in self.domain_names
            and str(name).casefold() not in self.protected_domains
        )

    def may_create_tag(self, name) -> bool:
        return (
            name in self.tag_names and str(name).casefold() not in self.protected_tags
        )

    def writes(self, since: int = 0) -> List[Dict[str, Any]]:
        # Purview is only read; its search and query POSTs are not writes, nor are
        # Fabric's POST reads (mirroring status, item definitions).
        return [
            e
            for e in self.log[since:]
            if e["method"] != "GET"
            and "purview" not in e.get("url", "")
            and not e.get("url", "").endswith(READ_POSTS)
        ]

    def allowed(self, method: str, url: str, body: Any) -> bool:
        if "login.microsoft" in url or "vault.azure.net" in url:
            return True
        if "purview" in url:
            # The tool only reads Purview; search and query are read-only POSTs.
            return method == "GET" or url.split("?")[0].endswith(
                ("/search/query", "/query")
            )
        if method == "GET":
            return True
        if method == "POST" and url.split("?")[0].endswith(READ_POSTS):
            return True
        path = "/" + re.sub(r"/+", "/", url.split("?")[0].replace(FABRIC, "")).lstrip(
            "/"
        )
        body = body if isinstance(body, dict) else {}
        match = re.match(r"^/v1/workspaces/([^/]+)/", path)
        ws_id = match.group(1) if match else None
        if method == "PATCH" and re.match(r"^/v1/workspaces/[^/]+/items/[^/]+$", path):
            return ws_id in self.workspaces | self.landing and set(body) <= {
                "description"
            }
        if method == "POST" and path.endswith(("/applyTags", "/unapplyTags")):
            return ws_id in self.workspaces | self.landing
        if method == "POST" and path == "/v1/admin/tags/bulkCreateTags":
            names = {t.get("displayName") for t in body.get("createTagsRequest") or []}
            return bool(names) and all(self.may_create_tag(n) for n in names)
        if method == "DELETE" and path.startswith("/v1/admin/tags/"):
            return path.rsplit("/", 1)[1] in self.created["tag"]
        if method == "POST" and path == "/v1/admin/domains":
            return self.may_create_domain(body.get("displayName"))
        if method == "PATCH" and re.match(r"^/v1/admin/domains/[^/]+$", path):
            return path.rsplit("/", 1)[1] in self.created["domain"] and set(body) <= {
                "description"
            }
        if method == "DELETE" and path.startswith("/v1/admin/domains/"):
            return path.rsplit("/", 1)[1] in self.created["domain"]
        if method == "POST" and path.endswith(
            ("/assignWorkspaces", "/unassignWorkspaces")
        ):
            ids = set(body.get("workspacesIds") or [])
            return bool(ids) and ids <= self.workspaces | self.landing
        if method == "POST" and path in (
            "/v1/admin/items/bulkSetLabels",
            "/v1/admin/items/bulkRemoveLabels",
        ):
            items = body.get("items") or []
            label_ok = (
                path.endswith("bulkRemoveLabels") or body.get("labelId") in self.labels
            )
            return (
                label_ok
                and bool(items)
                and all(
                    i.get("workspaceId") in self.workspaces | self.landing
                    for i in items
                )
            )
        if ws_id in self.landing:
            if method == "POST" and re.search(
                r"/mirroredDatabases(/[^/]+/(updateDefinition|startMirroring|stopMirroring))?$",
                path,
            ):
                return not self.connections or _connection_of(
                    body
                ) in self.connections | {None}
            if method == "DELETE" and re.search(r"/mirroredDatabases/[^/]+$", path):
                return path.rsplit("/", 1)[1] in self.created["mirror"]
            if "/shortcuts" in path and method in ("POST", "DELETE"):
                return True
        return False

    def record(self, method: str, url: str, response) -> None:
        path = url.split("?")[0]
        if method == "POST" and response.status_code in (200, 201):
            try:
                answer = response.json() if response.content else None
            except ValueError:
                answer = None
            if isinstance(answer, dict):
                if path.endswith("/v1/admin/domains") and answer.get("id"):
                    self.created["domain"].add(answer["id"])
                if path.endswith("bulkCreateTags"):
                    self.created["tag"] |= {
                        t.get("id") for t in answer.get("tags") or []
                    }
                if path.endswith("/mirroredDatabases") and answer.get("id"):
                    self.created["mirror"].add(answer["id"])
        self.log.append(
            {
                "at": time.strftime("%H:%M:%S"),
                "method": method,
                "url": path,
                "status": response.status_code,
            }
        )


def _connection_of(body: Dict[str, Any]) -> Optional[str]:
    text = json.dumps(body)
    found = re.search(r'"connection(?:Id)?"\s*:\s*"([0-9a-fA-F-]{36})"', text)
    return found.group(1) if found else None


@contextlib.contextmanager
def write_guard(
    config: LiveConfig, scope: Optional[WriteScope] = None
) -> Iterator[WriteScope]:
    import requests

    scope = scope or WriteScope(config.facts["write_scope"])
    original = requests.Session.request

    def guarded(self, method, url, *args, **kwargs):
        method = method.upper()
        body = kwargs.get("json")
        if body is None and isinstance(kwargs.get("data"), (str, bytes)):
            try:
                body = json.loads(kwargs["data"])
            except ValueError:
                body = None
        if not scope.allowed(method, url, body):
            scope.refused.append(f"{method} {url.split('?')[0]}")
            raise GuardError(
                f"Refused by the live write guard: {method} {url.split('?')[0]}"
            )
        response = original(self, method, url, *args, **kwargs)
        if "login.microsoft" not in url and "vault.azure.net" not in url:
            scope.record(method, url, response)
        return response

    requests.Session.request = guarded
    try:
        yield scope
    finally:
        requests.Session.request = original


# -- snapshots ---------------------------------------------------------------------------------
class LockSet:
    """Cross-process locks on what a state chain changes, so live lanes can run in parallel.

    Keys are ``item:<id>``, ``tag:<name>``, ``landing`` and ``domains``. A chain takes all
    its keys at once (or none), so lanes never wait while holding a partial set.
    """

    def __init__(self, folder: Optional[str] = None):
        self.folder = (
            folder
            or os.environ.get("PV2FAB_LIVE_LOCKS")
            or os.path.join(tempfile.gettempdir(), "p2f-live-locks")
        )
        os.makedirs(self.folder, exist_ok=True)
        self.held: set = set()

    def _path(self, key: str) -> str:
        import hashlib

        return os.path.join(
            self.folder, hashlib.sha1(key.lower().encode()).hexdigest() + ".lock"
        )

    @staticmethod
    def _alive(pid: int) -> bool:
        try:
            import psutil  # type: ignore

            return psutil.pid_exists(pid)
        except ImportError:
            import subprocess

            out = subprocess.run(
                ["tasklist", "/FI", f"PID eq {pid}"], capture_output=True, text=True
            ).stdout
            return str(pid) in out

    def _try(self, key: str) -> bool:
        path = self._path(key)
        try:
            handle = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except (FileExistsError, PermissionError):
            try:
                with open(path, encoding="utf-8") as existing:
                    owner = json.load(existing)
                if not self._alive(int(owner["pid"])):
                    os.remove(path)  # left by a lane that stopped
            except (OSError, ValueError, KeyError):
                pass
            return False
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            json.dump({"pid": os.getpid(), "key": key}, stream)
        return True

    def acquire(self, keys: Iterable[str], timeout: float = 3600) -> None:
        wanted = sorted(set(keys) - self.held)
        deadline = time.time() + timeout
        while wanted:
            got = []
            for key in wanted:
                if not self._try(key):
                    break
                got.append(key)
            else:
                self.held |= set(got)
                return
            for key in got:
                self._drop(key)
            if time.time() > deadline:
                raise TimeoutError(f"Live lock wait timed out for {wanted[:5]}")
            time.sleep(10)

    def _drop(self, key: str) -> None:
        try:
            os.remove(self._path(key))
        except OSError:
            pass

    def release(self, keys: Optional[Iterable[str]] = None) -> None:
        for key in list(self.held if keys is None else set(keys) & self.held):
            self._drop(key)
            self.held.discard(key)


def restrict(taken: Dict[str, Any], keys: Iterable[str], landing=()) -> Dict[str, Any]:
    """The part of a snapshot that a state holding ``keys`` may change."""

    keys = {k.lower() for k in keys}
    items = {k.split(":", 1)[1] for k in keys if k.startswith("item:")}
    tags = {k.split(":", 1)[1] for k in keys if k.startswith("tag:")}
    landing = {w.lower() for w in landing} if "landing" in keys else set()
    result: Dict[str, Any] = {
        "tags": [
            t
            for t in taken.get("tags") or []
            if str(t.get("name") or t.get("displayName") or "").lower() in tags
        ],
        "workspaces": {},
    }
    if "domains" in keys:
        result["domains"] = taken.get("domains")
        result["domain_workspaces"] = taken.get("domain_workspaces")
    for ws, entry in (taken.get("workspaces") or {}).items():
        if ws.lower() in landing:
            result["workspaces"][ws] = entry
            continue
        kept = {
            i: v for i, v in (entry.get("items") or {}).items() if i.lower() in items
        }
        result["workspaces"][ws] = {"items": kept}
        if "domains" in keys:
            result["workspaces"][ws]["domain"] = entry.get("domain")
    return result


def snapshot(
    config: LiveConfig, workspaces: Optional[Iterable[str]] = None
) -> Dict[str, Any]:
    """The Fabric state a run may touch, read by the operator with independent GETs.

    ``workspaces`` limits the per-workspace part to those workspaces (default: every
    workspace in the write scope); tenant domains and tags are always read.
    """

    import requests

    token = config.credential(config.facts["operator"]).get_token(FABRIC_SCOPE).token
    headers = {"Authorization": f"Bearer {token}"}

    def get(path):
        for _ in range(8):
            response = requests.get(FABRIC + path, headers=headers, timeout=120)
            if response.status_code != 429:
                break
            time.sleep(min(float(response.headers.get("Retry-After") or 30), 120))
        response.raise_for_status()
        return response.json()

    def pages(path, key):
        found, url = [], path
        while url:
            page = get(url)
            found += page.get(key) or []
            more = page.get("continuationToken")
            url = (
                f"{path}{'&' if '?' in path else '?'}continuationToken={more}"
                if more
                else None
            )
        return found

    scope = config.facts["write_scope"]
    domains = sorted(
        (
            {
                k: d.get(k)
                for k in ("id", "displayName", "description", "parentDomainId")
            }
            for d in get("/v1/admin/domains").get("domains", [])
        ),
        key=lambda d: d["id"],
    )
    state: Dict[str, Any] = {
        "domains": domains,
        "domain_workspaces": {
            d["id"]: sorted(
                w["id"]
                for w in pages(f"/v1/admin/domains/{d['id']}/workspaces", "value")
            )
            for d in domains
        },
        "tags": sorted(
            (
                {"id": t["id"], "name": t["displayName"], "scope": t.get("scope")}
                for t in pages("/v1/admin/tags", "value")
            ),
            key=lambda t: t["id"],
        ),
        "workspaces": {},
    }
    in_scope = set(scope.get("workspace_ids") or []) | set(
        scope.get("landing_workspace_ids") or []
    )
    for ws in sorted(in_scope if workspaces is None else set(workspaces) & in_scope):
        items = pages(f"/v1/workspaces/{ws}/items", "value")
        entry: Dict[str, Any] = {
            "domain": get(f"/v1/admin/workspaces/{ws}").get("domainId"),
            "items": {
                i["id"]: {
                    "type": i["type"],
                    "name": i["displayName"],
                    "description": i.get("description"),
                    "tags": sorted(t["id"] for t in i.get("tags") or []),
                    "label": (i.get("sensitivityLabel") or {}).get("id"),
                }
                for i in items
            },
            "shortcuts": {},
        }
        for item in items:
            if item["type"] == "Lakehouse":
                entry["shortcuts"][item["id"]] = sorted(
                    f"{s.get('path')}/{s.get('name')}"
                    for s in pages(
                        f"/v1/workspaces/{ws}/items/{item['id']}/shortcuts", "value"
                    )
                )
        state["workspaces"][ws] = entry
    return state


def differences(before: Dict[str, Any], after: Dict[str, Any]) -> List[str]:
    """Human-readable differences between two snapshots (empty when identical)."""

    found: List[str] = []

    def walk(a, b, path):
        if isinstance(a, dict) and isinstance(b, dict):
            for key in sorted(set(a) | set(b), key=str):
                walk(a.get(key, "<absent>"), b.get(key, "<absent>"), f"{path}.{key}")
        elif a != b:
            found.append(
                f"{path}: {json.dumps(a, default=str)[:200]} -> {json.dumps(b, default=str)[:200]}"
            )

    walk(before, after, "fabric")
    return found

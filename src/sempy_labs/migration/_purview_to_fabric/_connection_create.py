"""Creating a Fabric connection from the notebook (FR-82, AC-82.3 as amended).

Only the person creates a connection, from the form, with credentials they enter or
reference: the tool never reuses Purview or source credentials, and never creates a
connection automatically. Phase 1 covers shareable cloud connections and virtual
network gateway connections of the source types below; anything else is created in
Fabric (Settings > Manage connections and gateways) and then chosen here.

Secrets (passwords, keys, tokens, client secrets) never enter widget state: the
browser sends them in a one-shot message that :class:`SecretInbox` keeps in memory
until the create request uses them, and they are dropped right after. Nothing here
logs, stores or reports them; :func:`scrub` removes them from any text shown.
"""

import re
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

DOCS_URL = (
    "https://learn.microsoft.com/en-us/fabric/data-factory/data-source-management"
)
GATEWAY_DOCS_URL = "https://learn.microsoft.com/en-us/power-bi/connect-data/service-gateway-data-sources"
KEY_VAULT_DOCS_URL = "https://learn.microsoft.com/en-us/fabric/data-factory/azure-key-vault-reference-configure"
MANAGE_URL = "https://app.fabric.microsoft.com/groups/me/gateways"
UNSUPPORTED_HELP = (
    "For anything this form does not support (on-premises gateways, other source "
    "types or sign-in methods), create the connection in Fabric: Settings > Manage "
    "connections and gateways. Then choose Refresh connections and pick it here."
)
SHARE_NOTE = (
    "Other people who run this plan need access to the connection. Add them as "
    "users of the connection in Manage connections and gateways."
)
SCOPE_HELP = (
    "Creating connections needs the Connection.ReadWrite.All permission. A service "
    "principal also needs the tenant setting 'Service principals can create "
    "workspaces, connections, and deployment pipelines'."
)

# What the person sees for each Fabric credential type, and its fields. ``secret``
# fields go through the one-shot message, never widget state.
CREDENTIALS: Dict[str, Dict[str, Any]] = {
    "WorkspaceIdentity": {
        "label": "Workspace identity",
        "hint": "No secret to manage. The workspace's identity needs access to the source.",
        "fields": [],
    },
    "ServicePrincipal": {
        "label": "Service principal",
        "hint": "An app registration with access to the source.",
        "fields": [
            ("tenantId", "Tenant ID", False),
            ("servicePrincipalClientId", "Client ID", False),
            ("servicePrincipalSecret", "Client secret", True),
        ],
    },
    "Basic": {
        "label": "User name and password",
        "hint": "A database or service account.",
        "fields": [("username", "User name", False), ("password", "Password", True)],
    },
    "Key": {
        "label": "Account key",
        "hint": "The storage account key or access token.",
        "fields": [("key", "Key", True)],
    },
    "SharedAccessSignature": {
        "label": "Shared access signature",
        "hint": "A SAS token scoped to the account or container.",
        "fields": [("token", "SAS token", True)],
    },
}
# The Key Vault reference field that replaces each credential type's secret.
_REFERENCE = {
    "servicePrincipalSecret": "servicePrincipalSecretReference",
    "password": "passwordReference",
    "key": "keyReference",
    "token": "tokenReference",
}
KEY_VAULT = "KeyVault"

# Source types the form creates (phase 1), with their Fabric connection type, creation
# method, parameters (name, label, template from the Purview account) and credential
# types, safest first. The Fabric service's supported credential types narrow these
# when they can be read.
KINDS: Dict[str, Dict[str, Any]] = {
    "adls": {
        "label": "Azure Data Lake Storage Gen2",
        "match": r"data lake storage gen ?2|adls",
        "type": "AzureDataLakeStorage",
        "method": "AzureDataLakeStorage",
        "params": [
            ("server", "Account URL", "https://{dfs}"),
            ("path", "Container or folder (optional)", ""),
        ],
        "credentials": [
            "WorkspaceIdentity",
            "ServicePrincipal",
            "Key",
            "SharedAccessSignature",
        ],
        "short": "ADLS",
    },
    "blob": {
        "label": "Azure Blob Storage",
        "match": r"blob storage",
        "type": "AzureBlobs",
        "method": "AzureBlobs",
        "params": [
            ("account", "Storage account", "{account}"),
            ("domain", "Domain", "blob.core.windows.net"),
        ],
        "credentials": [
            "WorkspaceIdentity",
            "ServicePrincipal",
            "Key",
            "SharedAccessSignature",
        ],
        "short": "Blob",
    },
    "sql": {
        "label": "Azure SQL Database",
        "match": r"azure sql database",
        "type": "SQL",
        "method": "SQL",
        "params": [("server", "Server", "{host}"), ("database", "Database", "")],
        "credentials": ["WorkspaceIdentity", "ServicePrincipal", "Basic"],
        "short": "Azure SQL",
    },
    "s3": {
        "label": "Amazon S3",
        "match": r"amazon s3|\bs3\b",
        "type": "AmazonS3",
        "method": "AmazonS3",
        "params": [("url", "Bucket URL", "https://{host}")],
        "credentials": ["Basic"],
        "credential_labels": {
            "Basic": ("Access key", "Access key ID", "Secret access key")
        },
        "short": "S3",
    },
    "snowflake": {
        "label": "Snowflake",
        "match": r"snowflake",
        "type": "Snowflake",
        "method": "Snowflake",
        "params": [
            ("server", "Account server", "{host}"),
            ("warehouse", "Warehouse", ""),
        ],
        "credentials": ["Basic"],
        "short": "Snowflake",
    },
    "databricks": {
        "label": "Azure Databricks",
        "match": r"databricks",
        # The same type and creation method as Semantic Link Labs'
        # sempy_labs.connection.create_databricks_connection.
        "type": "Databricks",
        "method": "Databricks.Catalogs",
        "params": [
            ("host", "Server host name", "{host}"),
            ("httpPath", "HTTP path", ""),
        ],
        "credentials": ["Key"],
        "credential_labels": {"Key": ("Personal access token", None, "Token")},
        "short": "Databricks",
    },
}
_NAME = re.compile(r"^[^\x00-\x1f]{1,200}$")
_GUID = re.compile(r"^[0-9a-fA-F]{8}-([0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$")


class ConnectionFormError(ValueError):
    """The form cannot be sent to Fabric as entered."""


def kind_of(source: Optional[str]) -> Optional[str]:
    """The form kind of a Purview source type, or None when it is not supported here."""

    text = str(source or "").lower()
    if "managed instance" in text or "on-prem" in text or "sql server" in text:
        return None
    for key, kind in KINDS.items():
        if re.search(kind["match"], text):
            return key
    return None


def _host_parts(account: str) -> Dict[str, str]:
    host = re.sub(r"^[a-z0-9+.\-]+://", "", str(account or "").strip(), flags=re.I)
    host = host.split("/", 1)[0].lower()
    name = host.split(".", 1)[0]
    dfs = host if ".dfs." in host else (f"{name}.dfs.core.windows.net" if name else "")
    return {"host": host, "account": name, "dfs": dfs}


def suggested_name(kind: str, account: str, taken: List[str]) -> str:
    base = (
        f"{KINDS[kind]['short']} {_host_parts(account)['account'] or account}".strip()
    )
    names = {str(n).casefold() for n in taken}
    name, n = base[:190], 2
    while name.casefold() in names:
        name = f"{base[:185]} ({n})"
        n += 1
    return name


def form_for(
    source: Optional[str],
    account: Optional[str],
    connections: List[Dict[str, Any]],
    supported: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """The create form for one source account, pre-filled from Purview (no secrets)."""

    kind = kind_of(source)
    base = {
        "source": source,
        "account": account,
        "help": UNSUPPORTED_HELP,
        "docs": DOCS_URL,
        "gateway_docs": GATEWAY_DOCS_URL,
        "key_vault_docs": KEY_VAULT_DOCS_URL,
        "manage": MANAGE_URL,
        "share_note": SHARE_NOTE,
        "kinds": [{"key": k, "label": v["label"]} for k, v in KINDS.items()],
    }
    if kind is None:
        return dict(base, supported=False, kind=None)
    spec = KINDS[kind]
    parts = _host_parts(account or "")
    credentials = [
        c for c in spec["credentials"] if supported is None or c in supported
    ] or list(spec["credentials"])
    labels = spec.get("credential_labels", {})
    options = []
    for c in credentials:
        info = CREDENTIALS[c]
        names = labels.get(c)
        fields = [
            {
                "name": f,
                "label": ((names[1] if not secret else names[2]) if names else label)
                or label,
                "secret": secret,
            }
            for f, label, secret in info["fields"]
        ]
        options.append(
            {
                "key": c,
                "label": names[0] if names else info["label"],
                "hint": info["hint"],
                "fields": fields,
            }
        )
    referencable = [o for o in options if any(f["secret"] for f in o["fields"])]
    if referencable:
        # Azure Key Vault secret reference: the secret stays in the vault (second safest).
        at = 1 if options and options[0]["key"] == "WorkspaceIdentity" else 0
        options.insert(
            at,
            {
                "key": KEY_VAULT,
                "label": "Azure Key Vault secret",
                "hint": "The secret stays in your key vault; Fabric reads it through a Key Vault reference.",
                "fields": [],
                "secret_kinds": [
                    {
                        "key": o["key"],
                        "label": o["label"],
                        "fields": [f for f in o["fields"] if not f["secret"]],
                    }
                    for o in referencable
                ],
            },
        )
    return dict(
        base,
        supported=True,
        kind=kind,
        label=spec["label"],
        type=spec["type"],
        params=[
            {"name": n, "label": label, "value": template.format(**parts)}
            for n, label, template in spec["params"]
        ],
        credentials=options,
        name=suggested_name(kind, account or "", [c.get("name") for c in connections]),
    )


def build_payload(
    spec: Dict[str, Any], secrets: Optional[Dict[str, str]] = None
) -> Dict[str, Any]:
    """The Connections - Create Connection request for a filled-in form.

    ``spec`` holds only what the person may see again (names, IDs, the Key Vault
    reference); ``secrets`` the values from the one-shot message.
    """

    secrets = dict(secrets or {})
    kind = spec.get("kind")
    if kind not in KINDS:
        raise ConnectionFormError(
            "This source type cannot be created here. " + UNSUPPORTED_HELP
        )
    meta = KINDS[kind]
    name = str(spec.get("name") or "").strip()
    if not _NAME.match(name):
        raise ConnectionFormError("Enter a connection name (up to 200 characters).")
    values = spec.get("params") or {}
    parameters = []
    for param, label, _ in meta["params"]:
        value = str(values.get(param) or "").strip()
        if not value and "optional" not in label:
            raise ConnectionFormError(f"Enter the {label.lower()}.")
        if value:
            parameters.append({"dataType": "Text", "name": param, "value": value})
    credential = spec.get("credential")
    allowed = set(meta["credentials"]) | (
        {KEY_VAULT} if credential == KEY_VAULT else set()
    )
    if credential not in allowed:
        raise ConnectionFormError("Choose how Fabric signs in to the source.")
    plain = {k: str(v).strip() for k, v in (spec.get("fields") or {}).items() if v}
    if credential == KEY_VAULT:
        kind_key = spec.get("secret_kind")
        if kind_key not in meta["credentials"] or not any(
            s for _, _, s in CREDENTIALS[kind_key]["fields"]
        ):
            raise ConnectionFormError("Choose what the Key Vault secret is.")
        ref = spec.get("key_vault") or {}
        if not _GUID.match(str(ref.get("connection_id") or "")):
            raise ConnectionFormError(
                "Choose the Azure Key Vault reference (its connection ID)."
            )
        if not str(ref.get("secret_name") or "").strip():
            raise ConnectionFormError("Enter the name of the secret in the key vault.")
        credentials: Dict[str, Any] = {"credentialType": kind_key}
        for field, label, secret in CREDENTIALS[kind_key]["fields"]:
            if secret:
                reference = {
                    "connectionId": ref["connection_id"],
                    "secretName": str(ref["secret_name"]).strip(),
                }
                credentials[_REFERENCE[field]] = reference
            elif plain.get(field):
                credentials[field] = plain[field]
            else:
                raise ConnectionFormError(f"Enter the {label.lower()}.")
    else:
        credentials = {"credentialType": credential}
        for field, label, secret in CREDENTIALS[credential]["fields"]:
            value = secrets.get(field) if secret else plain.get(field)
            if not value:
                raise ConnectionFormError(
                    f"Enter the {label.lower()}."
                    if not secret
                    else f"Enter the {label.lower()} again; it is never kept."
                )
            credentials[field] = value
    payload: Dict[str, Any] = {
        "connectivityType": "ShareableCloud",
        "displayName": name,
        "connectionDetails": {
            "type": meta["type"],
            "creationMethod": meta["method"],
            "parameters": parameters,
        },
        "privacyLevel": spec.get("privacy") or "Organizational",
        "credentialDetails": {
            "singleSignOnType": "None",
            "connectionEncryption": "NotEncrypted",
            # Fabric tests the connection before creating it (there is no separate
            # test call); a refused sign-in creates nothing.
            "skipTestConnection": False,
            "credentials": credentials,
        },
    }
    if spec.get("network") == "vnet":
        gateway = str(spec.get("gateway_id") or "")
        if not _GUID.match(gateway):
            raise ConnectionFormError("Choose the virtual network gateway.")
        payload["connectivityType"] = "VirtualNetworkGateway"
        payload["gatewayId"] = gateway
    return payload


def credential_text(spec: Dict[str, Any]) -> str:
    """How the connection signs in, for receipts and History (never a value)."""

    credential = spec.get("credential")
    if credential == KEY_VAULT:
        kind = CREDENTIALS.get(spec.get("secret_kind") or "", {}).get("label", "secret")
        return f"Azure Key Vault secret ({kind.lower()})"
    return CREDENTIALS.get(credential or "", {}).get("label", str(credential or ""))


def scrub(text: Any, secrets: Optional[Dict[str, str]]) -> str:
    """``text`` with every secret value replaced, for anything shown or kept."""

    out = str(text if text is not None else "")
    for value in sorted((secrets or {}).values(), key=lambda v: -len(str(v))):
        value = str(value or "")
        if len(value) >= 3:
            out = out.replace(value, "\u2022\u2022\u2022")
    return out


class SecretInbox:
    """Secrets from the browser's one-shot message, in memory only, each used once.

    Never logged or saved; an unused entry is dropped after ``ttl`` seconds.
    """

    def __init__(self, ttl: float = 300.0, limit: int = 4):
        self._items: Dict[str, Tuple[float, Dict[str, str]]] = {}
        self._lock = threading.Lock()
        self.ttl = ttl
        self.limit = limit

    def put(self, token: Any, values: Any) -> bool:
        if not isinstance(token, str) or not token or not isinstance(values, dict):
            return False
        clean = {
            str(k): str(v)
            for k, v in values.items()
            if isinstance(v, (str, int, float)) and str(v)
        }
        with self._lock:
            self._expire()
            while len(self._items) >= self.limit:
                self._items.pop(next(iter(self._items)))
            self._items[token] = (time.monotonic(), clean)
        return True

    def take(self, token: Any) -> Dict[str, str]:
        with self._lock:
            self._expire()
            found = self._items.pop(token, None) if isinstance(token, str) else None
        return found[1] if found else {}

    def clear(self) -> None:
        with self._lock:
            self._items.clear()

    def __len__(self) -> int:
        return len(self._items)

    def _expire(self) -> None:
        now = time.monotonic()
        for key in [k for k, (at, _) in self._items.items() if now - at > self.ttl]:
            self._items.pop(key, None)

    def __repr__(self) -> str:
        return f"SecretInbox({len(self._items)} pending)"


def error_text(exc: BaseException, secrets: Optional[Dict[str, str]]) -> str:
    """A plain reason the connection was not created, without any secret."""

    kind = getattr(exc, "kind", None)
    raw = scrub(f"{getattr(exc, 'detail', None) or exc}", secrets)
    if "DuplicateConnectionName" in raw:
        return "A connection with this name already exists. Choose another name."
    if "IncorrectCredentials" in raw:
        return (
            "Fabric tested the connection and the source refused the credentials. "
            "Nothing was created."
        )
    if "InvalidCredentialDetails" in raw or "InvalidConnectionDetails" in raw:
        return (
            "Fabric did not accept these connection details. Check them, or create "
            "the connection in Fabric and pick it here. " + raw[:240]
        )
    if kind == "denied" or getattr(exc, "status", None) in (401, 403):
        return f"Your sign-in cannot create connections. {SCOPE_HELP}"
    if kind == "auth":
        return (
            "Fabric refused the notebook's sign-in. Restart the session and try again."
        )
    return f"The connection was not created: {raw[:300]}"

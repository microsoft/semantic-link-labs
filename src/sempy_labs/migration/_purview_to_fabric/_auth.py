"""Authentication for the Purview data planes.

Fabric calls reuse Semantic Link Labs' own authentication (``_base_api``).
Purview needs a token for ``https://purview.azure.net``, which is not one of
the documented ``notebookutils.credentials.getToken`` audiences, so the source
of that token is pluggable:

1. an explicit ``azure.core.credentials.TokenCredential`` (any azure-identity
   credential, e.g. a service principal or an interactive login),
2. an active :func:`sempy_labs.service_principal_authentication` context,
3. a service principal whose details are read from Azure Key Vault,
4. the notebook identity through ``notebookutils``. Verified live: Fabric does
   not issue Purview tokens for it today, so the tool then offers
5. an interactive device code sign-in (``azure.identity.DeviceCodeCredential``),
   which some tenants block with Conditional Access.

Tokens are kept in memory only; they are never written to the migration state,
reports or logs.
"""

import base64
import json
import re
import threading
import time
import weakref
from typing import Any, Callable, Dict, Optional, Tuple

from sempy_labs.migration._purview_to_fabric._contract import identity_key

PURVIEW_RESOURCE = "https://purview.azure.net"
PURVIEW_SCOPE = PURVIEW_RESOURCE + "/.default"
REFRESH_MARGIN_SECONDS = 300
FALLBACK_LIFETIME_SECONDS = 900

# Every token this process keeps between requests (a ``forget_token()`` method). When
# a service refuses a token, all of them are forgotten before the retry, so the retry
# really asks the credential again instead of offering the refused token a second time.
_TOKEN_CACHES: "weakref.WeakSet[Any]" = weakref.WeakSet()


def register_token_cache(cache: Any) -> Any:
    _TOKEN_CACHES.add(cache)
    return cache


def forget_cached_tokens() -> int:
    """Drop every token kept in this process; the next request fetches a new one."""

    forgotten = 0
    for cache in list(_TOKEN_CACHES):
        try:
            cache.forget_token()
            forgotten += 1
        except Exception:
            pass
    return forgotten


def jwt_claims(token: str) -> Dict[str, Any]:
    """Read the claims of a JWT without validating it.

    Only identity claims (tenant, object id, user name) are used, to show who is
    connected and to detect a tenant mismatch. Returns an empty dict if the
    token is not a JWT.
    """

    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        claims = json.loads(base64.urlsafe_b64decode(payload.encode("ascii")))
        return claims if isinstance(claims, dict) else {}
    except Exception:
        return {}


def identity_from_claims(claims: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """The non-secret identity facts of a token."""

    return {
        "tenant_id": claims.get("tid"),
        "object_id": claims.get("oid"),
        # A person's name as Microsoft Entra shows it ("Adi Rao"), for display only.
        # Some user tokens (the notebook's, a Temporary Access Pass) carry no 'upn'.
        "display_name": (
            claims.get("name")
            if claims.get("upn")
            or claims.get("unique_name")
            or claims.get("preferred_username")
            or claims.get("idtyp") == "user"
            else None
        ),
        "name": claims.get("upn")
        or claims.get("unique_name")
        or claims.get("preferred_username")
        or claims.get("app_displayname")
        # A service principal without a display name: its client ID only as a key.
        or (
            f"Service principal {identity_key(claims['appid'])}"
            if claims.get("appid")
            else None
        ),
    }


class CachedTokenProvider:
    """Caches a token until shortly before it expires.

    Parameters
    ----------
    fetch : typing.Callable
        Returns ``(token, expires_on_epoch_seconds or None)``.
    description : str
        How the token is obtained, for display.
    """

    def __init__(
        self,
        fetch: Callable[[], Tuple[str, Optional[float]]],
        description: str,
        clock: Callable[[], float] = time.time,
    ):
        self._fetch = fetch
        self.description = description
        self._clock = clock
        self._token: Optional[str] = None
        self._expires_on = 0.0
        self._lock = threading.Lock()
        # True when a person signs in interactively: the Purview identity must then
        # be the same user as the Fabric session (AC-01.2).
        self.interactive_user = False
        # True for the notebook identity (see notebook_identity_known_to_fail).
        self.notebook_identity = False
        register_token_cache(self)

    def forget_token(self) -> None:
        with self._lock:
            self._token = None
            self._expires_on = 0.0

    def __call__(self, force_refresh: bool = False) -> str:
        if force_refresh:
            # A credential that keeps its own tokens (see _agent._ReusedTokens) would
            # otherwise hand the refused token back.
            forget = getattr(getattr(self, "credential", None), "forget_token", None)
            if callable(forget):
                forget()
        with self._lock:
            if (
                force_refresh
                or self._token is None
                or self._expires_on <= self._clock() + REFRESH_MARGIN_SECONDS
            ):
                token, expires_on = self._fetch()
                if not token:
                    raise RuntimeError(
                        f"No Purview token was returned by the {self.description}."
                    )
                exp = expires_on or jwt_claims(token).get("exp")
                self._token = token
                self._expires_on = (
                    float(exp) if exp else self._clock() + FALLBACK_LIFETIME_SECONDS
                )
            return self._token

    def identity(self) -> Dict[str, Optional[str]]:
        return identity_from_claims(jwt_claims(self()))


NOTEBOOK_IDENTITY_UNSUPPORTED = "notebook_identity_unsupported"
DEVICE_CODE = "device_code"


class PurviewTokenUnavailable(RuntimeError):
    """No Purview token could be obtained; ``reason`` says why (for the UI)."""

    def __init__(self, message: str, reason: str):
        super().__init__(message)
        self.reason = reason


def credential_token_provider(credential: Any, description: str) -> CachedTokenProvider:
    """Token provider over any ``TokenCredential`` (``get_token(scope)``)."""

    def fetch():
        from sempy_labs.migration._purview_to_fabric._quiet import (
            quiet_identity_logs,
        )

        with quiet_identity_logs():
            access = credential.get_token(PURVIEW_SCOPE)
        return access.token, getattr(access, "expires_on", None)

    provider = CachedTokenProvider(fetch, description)
    # Kept in memory so other audiences (Microsoft Graph for Entra groups) can use
    # the same sign-in when Semantic Link Labs has no service principal.
    provider.credential = credential
    return provider


NOTEBOOK_TOKEN_TIMEOUT_SECONDS = 20.0
NOTEBOOK_FAILURE_MEMORY_SECONDS = 600.0
# Process-wide: the widget builds a new provider for every Connect, so a failure
# remembered per provider was asked again (and waited again) on the next click.
_NOTEBOOK_FAILURE: Dict[str, Any] = {}
_NOTEBOOK_LOCK = threading.Lock()


def notebook_token_provider(
    timeout: float = NOTEBOOK_TOKEN_TIMEOUT_SECONDS,
    clock: Callable[[], float] = time.monotonic,
) -> CachedTokenProvider:
    """Token provider using the notebook identity through ``notebookutils``.

    The request is bounded by ``timeout`` seconds: seen live, the Purview audience
    can hang for more than 45 seconds before failing, which would freeze the UI.
    A failure is remembered in this process for ten minutes, and no new request
    starts while an earlier one is still running, so no Connect waits for it twice.
    """

    def remembered():
        error, at = _NOTEBOOK_FAILURE.get("error"), _NOTEBOOK_FAILURE.get("at", 0.0)
        worker = _NOTEBOOK_FAILURE.get("worker")
        if error is not None and (
            clock() - at < NOTEBOOK_FAILURE_MEMORY_SECONDS
            or (worker is not None and worker.is_alive())
        ):
            return error
        return None

    def fetch():
        with _NOTEBOOK_LOCK:
            error = remembered()
            if error is not None:
                raise error
            outcome: Dict[str, Any] = {}

            def request():
                try:
                    import notebookutils

                    outcome["token"] = notebookutils.credentials.getToken(
                        PURVIEW_RESOURCE
                    )
                except BaseException as exc:  # noqa: B902 - reported to the caller
                    outcome["error"] = exc

            worker = threading.Thread(
                target=request, name="pv2fab-notebook-token", daemon=True
            )
            worker.start()
            worker.join(timeout)
            if worker.is_alive():
                error = PurviewTokenUnavailable(
                    notebook_token_failure(
                        TimeoutError(f"no answer within {int(timeout)} seconds")
                    ),
                    NOTEBOOK_IDENTITY_UNSUPPORTED,
                )
            elif "error" in outcome:
                error = PurviewTokenUnavailable(
                    notebook_token_failure(outcome["error"]),
                    NOTEBOOK_IDENTITY_UNSUPPORTED,
                )
            else:
                _NOTEBOOK_FAILURE.clear()
                return outcome["token"], None
            _NOTEBOOK_FAILURE.update(error=error, at=clock(), worker=worker)
            raise error

    provider = CachedTokenProvider(fetch, "notebook identity")
    provider.notebook_identity = True
    return provider


def _in_fabric_notebook() -> bool:
    import importlib.util

    try:
        return importlib.util.find_spec("notebookutils") is not None
    except (ImportError, ValueError):
        return False


def notebook_identity_known_to_fail(
    provider: Any, *, include_cached_failure: bool = True
) -> bool:
    """True when ``provider`` is the notebook identity and it cannot get Purview tokens.

    Verified live: Fabric notebooks do not issue Purview tokens for the notebook
    identity. Automatic reopen also checks for a cached failure so it can skip
    the unavailable credential without starting a sign-in.
    """

    if not getattr(provider, "notebook_identity", False):
        return False
    return (
        include_cached_failure and _NOTEBOOK_FAILURE.get("error") is not None
    ) or _in_fabric_notebook()


def purview_sign_in_needed_provider() -> CachedTokenProvider:
    """A provider that asks the person to choose how to sign in to Purview.

    Used instead of the notebook identity when that is known to fail, so opening
    the tool does not wait for (or report as an error) a request that cannot work.
    """

    def fetch():
        raise PurviewTokenUnavailable(
            "Choose how to sign in to Purview: Fabric notebooks do not issue Purview "
            "tokens for the notebook identity, so it was not tried.",
            NOTEBOOK_IDENTITY_UNSUPPORTED,
        )

    return CachedTokenProvider(fetch, "no Purview sign-in chosen yet")


def notebook_token_failure(exc: BaseException) -> str:
    """A short, actionable explanation of a failed notebook-identity Purview token.

    Verified live: ``notebookutils.credentials.getToken`` does not issue Purview
    tokens. The error varies by environment and over time (for example
    ``INTERNAL_ERROR`` or ``USER_PBI_DEPENDENCYUSERERROR_NONRETRIABLE``, after the
    call has hung for more than 45 seconds), and the raw text is a long Java stack
    trace, so only the error code is shown.
    """

    text = str(exc)
    codes = re.findall(r'"code"\s*:\s*"([A-Za-z_]+)"', text)
    reason = codes[0] if codes else type(exc).__name__
    return (
        f"The notebook identity cannot obtain a Purview token ({reason}); Fabric "
        "notebooks do not issue tokens for Purview. Use a service principal whose "
        "details are in Azure Key Vault (choose it under Purview authentication), wrap "
        "the call in sempy_labs.service_principal_authentication, or pass "
        "purview_credential."
    )


def key_vault_token_provider(
    key_vault_uri: str,
    key_vault_tenant_id: str,
    key_vault_client_id: str,
    key_vault_client_secret: str,
) -> CachedTokenProvider:
    """Service-principal token provider whose details are read from Azure Key Vault.

    The arguments are Key Vault secret *names*, as for
    :func:`sempy_labs.service_principal_authentication`.
    """

    from sempy_labs._authentication import ServicePrincipalTokenProvider

    credential = ServicePrincipalTokenProvider.from_azure_key_vault(
        key_vault_uri=key_vault_uri,
        key_vault_tenant_id=key_vault_tenant_id,
        key_vault_client_id=key_vault_client_id,
        key_vault_client_secret=key_vault_client_secret,
    )
    return credential_token_provider(credential, "service principal (Azure Key Vault)")


def device_code_token_provider(
    tenant_id: Optional[str],
    prompt: Optional[Callable[[Dict[str, Any]], None]] = None,
    timeout: Optional[int] = None,
    credential_factory: Optional[Callable[..., Any]] = None,
) -> CachedTokenProvider:
    """Interactive Purview sign-in with the device code flow.

    ``prompt`` receives ``{"verification_uri", "user_code", "expires_on"}`` to
    show to the person signing in; the first token request then waits until the
    sign-in completes. The token stays in memory only. Some tenants block the
    device code flow with Conditional Access; a service principal from Azure Key
    Vault is then the way to read Purview.
    """

    if credential_factory is None:
        from azure.identity import DeviceCodeCredential as credential_factory

    def callback(verification_uri, user_code, expires_on):
        info = {
            "verification_uri": str(verification_uri),
            "user_code": str(user_code),
            "expires_on": str(expires_on),
        }
        if prompt is not None:
            prompt(info)
        else:
            print(
                f"To sign in to Purview, open {info['verification_uri']} and enter {info['user_code']}."
            )

    options: Dict[str, Any] = {"prompt_callback": callback}
    if tenant_id:
        options["tenant_id"] = tenant_id
    if timeout:
        options["timeout"] = timeout
    provider = credential_token_provider(
        credential_factory(**options), "device code sign-in"
    )
    provider.interactive_user = True
    return provider


def default_token_provider(
    credential: Optional[Any] = None,
    purview_auth: Optional[str] = None,
    tenant_id: Optional[str] = None,
    prompt: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> CachedTokenProvider:
    """Pick the Purview token source (see the module docstring for the order).

    ``purview_auth="device_code"`` signs in interactively with the device code
    flow (see :func:`device_code_token_provider`) instead of the notebook identity.
    """

    if purview_auth == DEVICE_CODE and credential is None:
        return device_code_token_provider(tenant_id, prompt)
    if credential is not None:
        if callable(credential) and not hasattr(credential, "get_token"):
            return CachedTokenProvider(
                lambda: (credential(), None), "supplied token function"
            )
        return credential_token_provider(credential, "supplied credential")
    from sempy_labs._authentication import token_provider

    service_principal = token_provider.get()
    if service_principal is not None:
        return credential_token_provider(
            service_principal, "service principal (service_principal_authentication)"
        )
    return notebook_token_provider()

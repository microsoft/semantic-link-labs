"""Secret redaction and untrusted-metadata handling (spec FR-36, NFR-05).

Source metadata is untrusted data: it is preserved byte-for-byte in the
migration state (FR-05), escaped whenever it is displayed, and never executed.
Secret values, on the other hand, are never persisted, logged or exported.
"""

import json
import re
from typing import Any, Optional, Tuple

REDACTED = "<redacted>"

# Normalized (lower-case, alphanumeric only) key names whose scalar values are
# always secrets.
_SECRET_KEYS = {
    "password",
    "pwd",
    "secret",
    "clientsecret",
    "token",
    "accesstoken",
    "refreshtoken",
    "idtoken",
    "authorization",
    "apikey",
    "accountkey",
    "sastoken",
    "sharedaccesskey",
    "sharedaccesssignature",
    "connectionstring",
    "privatekey",
    "sig",
    "signature",
}
_SECRET_KEY_SUFFIXES = (
    "password",
    "secret",
    "accesstoken",
    "refreshtoken",
    "apikey",
    "accountkey",
    "sastoken",
    "connectionstring",
    "privatekey",
)

# A JSON Web Token (every Microsoft Entra access token is one).
_JWT_PATTERN = re.compile(r"eyJ[A-Za-z0-9_\-]{6,}\.[A-Za-z0-9_\-]{6,}\.[A-Za-z0-9_\-]*")
_BEARER_PATTERN = re.compile(r"(?i)bearer\s+[A-Za-z0-9._\-~+/=]+")
# key=value secrets inside connection strings, SAS URLs and error bodies.
_INLINE_SECRET_PATTERN = re.compile(
    r"(?i)\b(password|pwd|accountkey|sharedaccesskey|sharedaccesssignature|"
    r"client_secret|clientsecret|access_token|refresh_token|apikey|api_key|sig)"
    r"(\"?\s*[:=]\s*\"?)([^\"\s;,&}]+)"
)


def is_secret_key(key: Any) -> bool:
    """Whether a property name designates a secret value."""

    if not isinstance(key, str):
        return False
    normalized = re.sub(r"[^a-z0-9]", "", key.lower())
    if not normalized:
        return False
    return normalized in _SECRET_KEYS or normalized.endswith(_SECRET_KEY_SUFFIXES)


def redact_text(text: str) -> Tuple[str, int]:
    """Redact bearer tokens, JWTs and inline ``key=value`` secrets in a string.

    Returns
    -------
    tuple[str, int]
        The redacted text and the number of redactions made.
    """

    count = 0

    def _sub(pattern, replacement, value):
        nonlocal count
        value, n = pattern.subn(replacement, value)
        count += n
        return value

    text = _sub(_BEARER_PATTERN, "Bearer " + REDACTED, text)
    text = _sub(_JWT_PATTERN, REDACTED, text)
    text = _sub(_INLINE_SECRET_PATTERN, r"\1\2" + REDACTED, text)
    return text, count


def redact(value: Any) -> Tuple[Any, int]:
    """Return a copy of ``value`` with every secret removed, and the count.

    Dictionaries and lists are walked recursively. A scalar stored under a
    secret-like key is replaced entirely; other strings keep their content but
    lose embedded tokens and inline secrets. Everything else (unknown keys,
    Unicode, markup) is preserved exactly as received.
    """

    if isinstance(value, dict):
        total = 0
        result = {}
        for key, item in value.items():
            if is_secret_key(key) and not isinstance(item, (dict, list)):
                if item in (None, ""):
                    result[key] = item
                else:
                    result[key] = REDACTED
                    total += 1
                continue
            result[key], n = redact(item)
            total += n
        return result, total
    if isinstance(value, list):
        total = 0
        result_list = []
        for item in value:
            redacted, n = redact(item)
            result_list.append(redacted)
            total += n
        return result_list, total
    if isinstance(value, str):
        return redact_text(value)
    return value, 0


def sanitize_url(url: str) -> str:
    """Remove signature-like query parameters from a URL."""

    return re.sub(
        r"(?i)([?&](sig|code|token|skoid|sktid)=)[^&]+", r"\1" + REDACTED, url
    )


def safe_detail(body: Any, limit: int = 400) -> str:
    """A short, secret-free description of a service response body.

    Redaction happens before truncation, so a token cut in half by the limit
    cannot slip past the patterns.
    """

    if isinstance(body, str):
        text = body
    else:
        redacted, _ = redact(body)
        text = json.dumps(redacted, ensure_ascii=False, default=str)
    text, _ = redact_text(text)
    return text[:limit]


_JAVA_MARKERS = re.compile(
    r"(org\.apache\.|py4j|java\.lang\.|An error occurred while calling o\d+|"
    r"\bTrace:|MetaException|HiveException)"
)


_SIGN_IN_FAILURE = re.compile(r"AADSTS\d+")


def plain_detail(text: Optional[str]) -> Optional[str]:
    """An outcome detail without Java or Spark internals: the part before them, with a
    note that technical details are left out (they stay in the log)."""

    if not text:
        return text
    if re.match(r"Reversed by undo\|\S+$", text):
        # Recorded by an earlier release with the undo operation's internal key.
        return "Reversed by undo."
    if _SIGN_IN_FAILURE.search(text):
        # Recorded by an earlier release: the sign-in failure in plain words.
        return (
            "Fabric refused the notebook's sign-in (the session's token expired or was "
            "revoked). Restart the session, sign in again, and run Execute again."
        )
    found = _JAVA_MARKERS.search(text)
    if not found:
        return text
    head = text[: found.start()].rstrip(" :;,(-")
    return (head or "A Spark error occurred") + " (technical details are in the log)."

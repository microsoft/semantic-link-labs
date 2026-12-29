import base64
import binascii
import io
import zipfile
import pandas as pd
from typing import Literal, Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    resolve_workspace_id,
    resolve_item_id,
    _base_api,
    _build_url,
    _is_valid_uuid,
)
from sempy_labs.playbook._sections import (
    _resolve_playbook,
    _encode_path,
    _section_label,
)
from sempy_labs.playbook._groups import _group_path, _validate_group_name
import sempy_labs._icons as icons

_CONTENT_TYPES = ["text/markdown", "text/plain", "application/zip"]
_MAX_CONTENT_BYTES = 5 * 1024 * 1024
_MAX_SUMMARY_BYTES = 2048

# Maps each reference item type to the source family it belongs to.
_REFERENCE_SOURCE_TYPES = {
    "Report": "FabricIQ",
    "SemanticModel": "FabricIQ",
    "DataAgent": "FabricIQ",
    "Ontology": "FabricIQ",
    "Person": "WorkIQ",
    "Mail": "WorkIQ",
    "Meeting": "WorkIQ",
    "Chat": "WorkIQ",
    "Channel": "WorkIQ",
    "File": "WorkIQ",
    "Site": "WorkIQ",
    "KnowledgeBase": "FoundryIQ",
    "ConnectorItem": "ConnectorIQ",
    "WebIQItem": "WebIQ",
}

_context_columns = {
    "Context Name": "string",
    "Context Path": "string",
    "Summary": "string",
    "Content Type": "string",
    "Reference Source Type": "string",
    "Reference Item Type": "string",
    "Reference Identifiers": "dict",
    "Reference Locator": "string",
}


def _validate_context_name(context: str):

    if not context or not context.strip() or "/" in context:
        raise ValueError(
            f"{icons.red_dot} The 'context' parameter must be a non-empty context name without '/' (i.e. 'discount-policy.md')."
        )


def _validate_summary(summary: str):

    if not isinstance(summary, str) or not summary.strip():
        raise ValueError(
            f"{icons.red_dot} The 'summary' parameter must not be empty or whitespace only."
        )
    if len(summary.encode("utf-8")) > _MAX_SUMMARY_BYTES:
        raise ValueError(
            f"{icons.red_dot} The 'summary' parameter can contain at most {_MAX_SUMMARY_BYTES} bytes in UTF-8."
        )


def _context_url(
    playbook: str | UUID,
    group: str,
    context: str,
    section: Optional[str],
    workspace: Optional[str | UUID],
    playbook_name: Optional[str] = None,
):

    _validate_group_name(group)
    _validate_context_name(context)

    workspace_name, playbook_name, sections_url = _resolve_playbook(
        playbook, workspace, playbook_name
    )
    path = _group_path(playbook_name, section, group, context)

    return workspace_name, playbook_name, path, f"{sections_url}/{_encode_path(path)}"


def _build_content(content: str | bytes, content_type: Optional[str]) -> dict:

    data = content.encode("utf-8") if isinstance(content, str) else bytes(content)
    if content_type is None:
        content_type = (
            "application/zip" if data[:4] == b"PK\x03\x04" else "text/markdown"
        )
    if content_type not in _CONTENT_TYPES:
        raise ValueError(
            f"{icons.red_dot} Invalid content_type '{content_type}'. Valid options: {_CONTENT_TYPES}."
        )
    if not 1 <= len(data) <= _MAX_CONTENT_BYTES:
        raise ValueError(
            f"{icons.red_dot} The content must be between 1 byte and 5 MiB."
        )
    if content_type != "application/zip":
        try:
            data.decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError(
                f"{icons.red_dot} Markdown and plain-text content must be valid UTF-8."
            )

    return {"type": content_type, "data": base64.b64encode(data).decode("utf-8")}


def _build_reference(reference: dict) -> dict:

    if not isinstance(reference, dict) or not reference.get("itemType"):
        raise ValueError(
            f"{icons.red_dot} The 'reference' parameter must be a dictionary with at least the 'itemType' and 'identifiers' keys."
        )

    reference = {**reference, "identifiers": dict(reference.get("identifiers") or {})}
    item_type = reference["itemType"]
    source_type = _REFERENCE_SOURCE_TYPES.get(item_type)
    if "sourceType" not in reference:
        if source_type is None:
            raise ValueError(
                f"{icons.red_dot} Unknown reference itemType '{item_type}'. Specify the 'sourceType' or use one of: {list(_REFERENCE_SOURCE_TYPES)}."
            )
        reference["sourceType"] = source_type

    # Fabric items may be specified by name; the API requires IDs.
    if reference["sourceType"] == "FabricIQ":
        identifiers = reference["identifiers"]
        workspace = identifiers.get("workspaceId")
        item = identifiers.get("itemId")
        if workspace is not None and not _is_valid_uuid(str(workspace)):
            identifiers["workspaceId"] = str(resolve_workspace_id(workspace))
        if item is not None and not _is_valid_uuid(str(item)):
            identifiers["itemId"] = str(
                resolve_item_id(
                    item=item, type=item_type, workspace=identifiers.get("workspaceId")
                )
            )

    return reference


def _context_to_row(context: str, path: str, v: dict) -> dict:

    reference = v.get("reference") or {}
    return {
        "Context Name": context,
        "Context Path": path,
        "Summary": v.get("summary"),
        "Content Type": (v.get("content") or {}).get("type"),
        "Reference Source Type": reference.get("sourceType"),
        "Reference Item Type": reference.get("itemType"),
        "Reference Identifiers": reference.get("identifiers"),
        "Reference Locator": reference.get("locator"),
    }


def _response_to_zip_bytes(response) -> bytes:

    raw = response.content
    if raw[:4] == b"PK\x03\x04":
        return raw
    # The package may also be returned as a base64-encoded (JSON) string.
    try:
        text = response.json()
    except ValueError:
        text = raw.decode("utf-8")
    try:
        return base64.b64decode(text.strip().strip('"'), validate=True)
    except (binascii.Error, AttributeError):
        raise ValueError(
            f"{icons.red_dot} The context content could not be read as a ZIP package."
        )


@log
def get_context(
    playbook: str | UUID,
    group: str,
    context: str,
    section: Optional[str] = None,
    include_content: bool = False,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
) -> pd.DataFrame:
    """
    Shows a context held by a group within a section of the specified Playbook.

    This is a wrapper function for the following API: `Contexts - Get Context <https://learn.microsoft.com/rest/api/fabric/playbook/contexts/get-context>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    group : str
        The name of the group holding the context.
    context : str
        The name of the context (i.e. 'discount-policy.md'). Context names are case-sensitive.
    section : str, default=None
        The path of the section containing the group, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        Defaults to None which resolves to the root section of the Playbook.
    include_content : bool, default=False
        If True, adds a 'Content' column with the stored ZIP package (bytes) of an uploaded-content context.
        Reference and summary-only contexts have no content. Use :func:`get_context_content` to read the files in the package.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the context.
        'Content Type' is only populated when include_content is True.
    """

    _, _, path, url = _context_url(
        playbook, group, context, section, workspace, playbook_name
    )

    params = {"resource": "context"}
    if include_content:
        params["include"] = "content"

    response = _base_api(request=_build_url(url, params), client="fabric_sp").json()

    row = _context_to_row(context, path, response)
    columns = list(_context_columns.keys())
    if include_content:
        data = (response.get("content") or {}).get("data")
        row["Content"] = base64.b64decode(data) if data else None
        columns.append("Content")

    return pd.DataFrame([row], columns=columns)


@log
def get_context_content(
    playbook: str | UUID,
    group: str,
    context: str,
    section: Optional[str] = None,
    decode: bool = True,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
) -> dict | bytes:
    """
    Downloads the stored content of an uploaded-content context held by a group within a section of the specified Playbook.

    Uploaded Markdown and plain text are stored as ZIP packages, so the content is always a ZIP package.
    Reference and summary-only contexts have no downloadable content.

    This is a wrapper function for the following API: `Contexts - Get Context Content <https://learn.microsoft.com/rest/api/fabric/playbook/contexts/get-context-content>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    group : str
        The name of the group holding the context.
    context : str
        The name of the context (i.e. 'discount-policy.md'). Context names are case-sensitive.
    section : str, default=None
        The path of the section containing the group, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        Defaults to None which resolves to the root section of the Playbook.
    decode : bool, default=True
        If True, returns the files in the ZIP package as a dictionary of file path to content
        (text for UTF-8 files, bytes otherwise). If False, returns the ZIP package as bytes.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.

    Returns
    -------
    dict | bytes
        The files in the context's ZIP package, or the ZIP package itself if decode is set to False.
    """

    _, _, _, url = _context_url(
        playbook, group, context, section, workspace, playbook_name
    )

    response = _base_api(request=f"{url}?resource=content", client="fabric_sp")
    package = _response_to_zip_bytes(response)

    if not decode:
        return package

    files = {}
    with zipfile.ZipFile(io.BytesIO(package)) as z:
        for name in z.namelist():
            if name.endswith("/"):
                continue
            data = z.read(name)
            try:
                files[name] = data.decode("utf-8")
            except UnicodeDecodeError:
                files[name] = data

    return files


@log
def create_or_update_context(
    playbook: str | UUID,
    group: str,
    context: str,
    summary: str,
    section: Optional[str] = None,
    content: Optional[str | bytes] = None,
    content_type: Optional[
        Literal["text/markdown", "text/plain", "application/zip"]
    ] = None,
    reference: Optional[dict] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Creates a context in a group within a section of the specified Playbook, or replaces an existing context entirely.

    A context holds either uploaded content (Markdown, plain text or a ZIP package), a reference to an external knowledge source,
    or only a summary. The section and group must already exist.

    This is a wrapper function for the following API: `Contexts - Create Or Update Context <https://learn.microsoft.com/rest/api/fabric/playbook/contexts/create-or-update-context>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    group : str
        The name of the group holding the context.
    context : str
        The name of the context (i.e. 'discount-policy.md'). Context names are case-sensitive.
    summary : str
        What the context holds. Must not be empty and can contain at most 2,048 bytes in UTF-8.
    section : str, default=None
        The path of the section containing the group, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        Defaults to None which resolves to the root section of the Playbook.
    content : str | bytes, default=None
        The content to upload (1 byte to 5 MiB). Strings are uploaded as UTF-8 text.
        Cannot be combined with 'reference'.
    content_type : typing.Literal["text/markdown", "text/plain", "application/zip"], default=None
        The media type of the content. Defaults to None which resolves to 'application/zip' for ZIP packages
        and 'text/markdown' otherwise.
    reference : dict, default=None
        A reference to an external knowledge source, in the format of the API's
        `context reference <https://learn.microsoft.com/rest/api/fabric/playbook/contexts/create-or-update-context#definitions>`_
        (i.e. {"itemType": "SemanticModel", "identifiers": {"workspaceId": "...", "itemId": "..."}}).
        The 'sourceType' is filled in from the 'itemType' if omitted. For Fabric items (Report, SemanticModel, DataAgent, Ontology),
        the 'workspaceId' and 'itemId' identifiers may also be names. Cannot be combined with 'content'.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID of the Playbook.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.
    """

    _validate_summary(summary)
    if content is not None and reference is not None:
        raise ValueError(
            f"{icons.red_dot} The 'content' and 'reference' parameters cannot both be specified."
        )
    if content_type is not None and content is None:
        raise ValueError(
            f"{icons.red_dot} The 'content_type' parameter requires the 'content' parameter."
        )

    payload = {"summary": summary}
    if content is not None:
        payload["content"] = _build_content(content, content_type)
    if reference is not None:
        payload["reference"] = _build_reference(reference)

    workspace_name, playbook_name, _, url = _context_url(
        playbook, group, context, section, workspace, playbook_name
    )

    response = _base_api(
        request=f"{url}?resource=context",
        method="put",
        payload=payload,
        status_codes=[200, 201],
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{context}' context has been {'created' if response.status_code == 201 else 'replaced'} in the '{group}' group "
        f"within the {_section_label(section)} of the '{playbook_name}' Playbook within the '{workspace_name}' workspace."
    )


@log
def update_context(
    playbook: str | UUID,
    group: str,
    context: str,
    summary: str,
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Updates the summary of a context held by a group within a section of the specified Playbook.
    The context's uploaded content or external reference is unchanged.

    This is a wrapper function for the following API: `Contexts - Update Context <https://learn.microsoft.com/rest/api/fabric/playbook/contexts/update-context>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    group : str
        The name of the group holding the context.
    context : str
        The name of the context (i.e. 'discount-policy.md'). Context names are case-sensitive.
    summary : str
        The replacement summary. Must not be empty and can contain at most 2,048 bytes in UTF-8.
    section : str, default=None
        The path of the section containing the group, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        Defaults to None which resolves to the root section of the Playbook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.
    """

    _validate_summary(summary)

    workspace_name, playbook_name, _, url = _context_url(
        playbook, group, context, section, workspace, playbook_name
    )

    _base_api(
        request=f"{url}?resource=context",
        method="patch",
        payload={"summary": summary},
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The summary of the '{context}' context in the '{group}' group within the {_section_label(section)} "
        f"of the '{playbook_name}' Playbook within the '{workspace_name}' workspace has been updated."
    )


@log
def delete_context(
    playbook: str | UUID,
    group: str,
    context: str,
    section: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    playbook_name: Optional[str] = None,
):
    """
    Deletes a context held by a group within a section of the specified Playbook. The section and group remain unchanged.

    This is a wrapper function for the following API: `Contexts - Delete Context <https://learn.microsoft.com/rest/api/fabric/playbook/contexts/delete-context>`_.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    playbook : str | uuid.UUID
        The name or ID of the Playbook.
    group : str
        The name of the group holding the context.
    context : str
        The name of the context (i.e. 'discount-policy.md'). Context names are case-sensitive.
    section : str, default=None
        The path of the section containing the group, excluding the Playbook name (i.e. 'Onboarding/New Hires').
        Defaults to None which resolves to the root section of the Playbook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    playbook_name : str, default=None
        The display name of the Playbook (the root of section paths). Only used when 'playbook' is an ID.
        Specify it, with the Playbook and workspace as IDs, to skip workspace and item lookups; this is required
        when the caller only has a role on a section of the Playbook (no workspace role).
        Defaults to None which looks up the Playbook name.
    """

    workspace_name, playbook_name, _, url = _context_url(
        playbook, group, context, section, workspace, playbook_name
    )

    _base_api(
        request=f"{url}?resource=context",
        method="delete",
        client="fabric_sp",
    )

    print(
        f"{icons.green_dot} The '{context}' context has been deleted from the '{group}' group within the {_section_label(section)} "
        f"of the '{playbook_name}' Playbook within the '{workspace_name}' workspace."
    )

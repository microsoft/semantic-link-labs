from sempy_labs._helper_functions import (
    resolve_workspace_id,
    resolve_lakehouse_id,
    _xml_to_dict,
    _create_dataframe,
    _update_dataframe_datatypes,
    _base_api,
)
from sempy._utils._log import log
from uuid import UUID
from typing import Optional, List, Tuple
from email.utils import parsedate_to_datetime
from urllib.parse import quote
import sempy_labs._icons as icons
import xml.etree.ElementTree as ET
import pandas as pd
from sempy.fabric.exceptions import FabricHTTPException


@log
def _request_blob_api(
    request: str,
    method: str = "get",
    payload: Optional[dict] = None,
    status_codes: int | List[int] = 200,
    uses_pagination: bool = False,
    headers: Optional[dict] = None,
):

    if isinstance(status_codes, int):
        status_codes = [status_codes]

    results = []
    full_url = request

    while True:
        response = _base_api(
            request=full_url,
            client="blob",
            method=method.upper(),
            payload=payload,
            headers=headers,
        )

        if not uses_pagination:
            return response

        # Parse XML to find blobs and NextMarker
        root = ET.fromstring(response.content)
        results.append(root)

        next_marker = root.findtext(".//NextMarker")
        if not next_marker:
            break  # No more pages

        # Append the marker to the original request (assuming query string format)
        delimiter = "&" if "?" in request else "?"
        full_url = f"{request}{delimiter}marker={next_marker}"

    return results


@log
def list_blobs(
    lakehouse: Optional[str | UUID] = None,
    workspace: Optional[str | UUID] = None,
    container: Optional[str] = None,
) -> pd.DataFrame:
    """
    Returns a list of blobs for a given lakehouse.

    This function leverages the following API: `List Blobs <https://learn.microsoft.com/rest/api/storageservices/list-blobs?tabs=microsoft-entra-id>`_.

    Parameters
    ----------
    lakehouse : str | uuid.UUID, default=None
        The Fabric lakehouse name or ID.
        Defaults to None which resolves to the lakehouse attached to the notebook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID used by the lakehouse.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    container : str, default=None
        The container name to list blobs from. If None, lists all blobs in the lakehouse.
        Valid values are "Tables" or "Files". If not specified, the function will list all blobs in the lakehouse.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing a list of blobs in the lakehouse.
    """

    workspace_id = resolve_workspace_id(workspace)
    lakehouse_id = resolve_lakehouse_id(lakehouse, workspace_id)

    if container is None:
        path_prefix = f"{workspace_id}/{lakehouse_id}"
    else:
        if container not in ["Tables", "Files"]:
            raise ValueError(
                f"{icons.red_dot} Invalid container '{container}' within the file_path parameter. Expected 'Tables' or 'Files'."
            )
        path_prefix = f"{workspace_id}/{lakehouse_id}/{container}"

    columns = {
        "Blob Name": "str",
        "Is Deleted": "bool",
        "Deletion Id": "str",
        "Creation Time": "datetime",
        "Last Modified": "datetime",
        "Expiry Time": "datetime",
        "Etag": "str",
        "Resource Type": "str",
        "Content Length": "int",
        "Content Type": "str",
        "Content Encoding": "str",
        "Content Language": "str",
        "Content CRC64": "str",
        "Content MD5": "str",
        "Cache Control": "str",
        "Content Disposition": "str",
        "Blob Type": "str",
        "Access Tier": "str",
        "Access Tier Inferred": "str",
        "Server Encrypted": "bool",
        "Deleted Time": "str",
        "Remaining Retention Days": "str",
    }

    df = _create_dataframe(columns=columns)

    url = f"{path_prefix}?restype=container&comp=list&include=deleted"

    responses = _request_blob_api(
        request=url,
        uses_pagination=True,
    )

    rows = []
    for root in responses:
        response_json = _xml_to_dict(root)

        # An empty XML element parses to None, so a page holding no blobs (or a
        # blob with no properties) must not be walked with .get().
        results = response_json.get("EnumerationResults") or {}
        blobs = (results.get("Blobs") or {}).get("Blob") or []

        if isinstance(blobs, dict):
            blobs = [blobs]

        for blob in blobs:
            p = blob.get("Properties") or {}
            rows.append(
                {
                    "Blob Name": blob.get("Name"),
                    "Is Deleted": blob.get("Deleted", False),
                    "Deletion Id": blob.get("DeletionId"),
                    "Creation Time": p.get("Creation-Time"),
                    "Last Modified": p.get("Last-Modified"),
                    "Expiry Time": p.get("Expiry-Time"),
                    "Etag": p.get("Etag"),
                    "Resource Type": p.get("ResourceType"),
                    # Directory markers and some deleted entries carry no
                    # length; the column is typed as an int, which has no NA.
                    "Content Length": p.get("Content-Length") or 0,
                    "Content Type": p.get("Content-Type"),
                    "Content Encoding": p.get("Content-Encoding"),
                    "Content Language": p.get("Content-Language"),
                    "Content CRC64": p.get("Content-CRC64"),
                    "Content MD5": p.get("Content-MD5"),
                    "Cache Control": p.get("Cache-Control"),
                    "Content Disposition": p.get("Content-Disposition"),
                    "Blob Type": p.get("BlobType"),
                    "Access Tier": p.get("AccessTier"),
                    "Access Tier Inferred": p.get("AccessTierInferred"),
                    "Server Encrypted": p.get("ServerEncrypted"),
                    "Deleted Time": p.get("DeletedTime"),
                    "Remaining Retention Days": p.get("RemainingRetentionDays"),
                }
            )

    if rows:
        df = pd.DataFrame(rows, columns=list(columns.keys()))
        _update_dataframe_datatypes(dataframe=df, column_map=columns)

    return df


@log
def recover_lakehouse_object(
    file_path: str,
    lakehouse: Optional[str | UUID] = None,
    workspace: Optional[str | UUID] = None,
    raise_errors: bool = False,
):
    """
    Recovers an object (i.e. table, file, folder) in a lakehouse from a deleted state. Only `soft-deleted objects <https://learn.microsoft.com/fabric/onelake/onelake-disaster-recovery#soft-delete-for-onelake-files>`_ can be recovered (deleted for less than 7 days).

    The object's most recent deletion is recovered. Recovering a folder in Files, Context or
    SystemContext also recovers the files in it which were deleted on their own.

    Parameters
    ----------
    file_path : str
        The file path of the object to restore. For example: "Tables/my_delta_table".
        Must start with "Tables", "Files", "Context" or "SystemContext".
    lakehouse : str | uuid.UUID, default=None
        The Fabric lakehouse name or ID.
        Defaults to None which resolves to the lakehouse attached to the notebook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID used by the lakehouse.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    raise_errors : bool, default=False
        If True, re-raises the error when the recover request fails instead of only printing it.
    """

    workspace_id = resolve_workspace_id(workspace)
    lakehouse_id = resolve_lakehouse_id(lakehouse, workspace_id)

    file_path = file_path.strip("/")
    blob_name = f"{lakehouse_id}/{file_path}"

    container = file_path.split("/")[0]
    if container not in ["Tables", "Files", "Context", "SystemContext"]:
        raise ValueError(
            f"{icons.red_dot} Invalid container '{container}' within the file_path parameter. Expected 'Tables', 'Files', 'Context' or 'SystemContext'."
        )

    print(f"{icons.in_progress} Attempting to recover the '{blob_name}' blob...")

    try:
        targets, found = _soft_deleted_blobs(workspace_id, lakehouse_id, file_path)
    except Exception:
        # Without the listing, undelete the path as given.
        targets, found = [], False
    if found and not targets:
        message = f"The '{blob_name}' blob is not deleted (any deleted versions of it have been replaced); nothing was recovered."
        if raise_errors:
            raise ValueError(f"{icons.red_dot} {message}")
        print(f"{icons.warning} {message}")
        return
    if not targets:
        targets = [(file_path, "")]

    restored: List[str] = []
    failed = 0
    for path, deletion_id in targets:
        # A folder recovered before it brings it back too.
        inside_restored = any(path.startswith(f"{r}/") for r in restored)
        # OneLake has a hierarchical namespace, where a path may have been
        # deleted several times (Context and SystemContext files are rewritten
        # on every save): the deletion to restore is named by its ID.
        headers = (
            {
                "x-ms-undelete-source": f"{quote(f'{lakehouse_id}/{path}')}?deletionid={deletion_id}"
            }
            if deletion_id
            else None
        )
        request = f"{workspace_id}/{lakehouse_id}/{quote(path)}?comp=undelete"
        try:
            try:
                _request_blob_api(request=request, method="put", headers=headers)
            except FabricHTTPException as e:
                # A folder deleted with its contents isn't listed as deleted,
                # only its files are: the folder is created again for them.
                if not _is_missing_parent(e):
                    raise
                _create_directory(workspace_id, lakehouse_id, path.rpartition("/")[0])
                _request_blob_api(request=request, method="put", headers=headers)
            restored.append(path)
        except FabricHTTPException as e:
            # Its folder's recovery may have brought it back already; any
            # other failure is reported.
            if inside_restored and _path_exists(workspace_id, lakehouse_id, path):
                continue
            failed += 1
            if raise_errors:
                raise
            if e.status_code == 404:
                print(
                    f"{icons.warning} The '{lakehouse_id}/{path}' blob was not found. No action taken."
                )
            else:
                print(
                    f"{icons.red_dot} An error occurred while recovering the '{lakehouse_id}/{path}' blob: {e}"
                )

    if restored and failed:
        print(
            f"{icons.warning} The '{blob_name}' blob was partially recovered: {failed} of its deleted objects could not be recovered."
        )
    elif restored:
        print(
            f"{icons.green_dot} The '{blob_name}' blob recover attempt was successful."
        )


def _path_exists(workspace_id: str, lakehouse_id: str, path: str) -> bool:
    """Whether a live file or folder is at ``path`` in a lakehouse (False when
    that can't be told)."""

    import notebookutils
    import requests

    try:
        token = notebookutils.credentials.getToken("storage")
        response = requests.head(
            f"https://onelake.dfs.fabric.microsoft.com/{workspace_id}/{lakehouse_id}/{quote(path)}",
            headers={"Authorization": f"Bearer {token}"},
            timeout=120,
        )
    except Exception:
        return False
    return response.status_code == 200


def _is_missing_parent(error: FabricHTTPException) -> bool:
    """Whether an undelete failed because the blob's folder no longer exists."""

    response = getattr(error, "response", None)
    code = (getattr(response, "headers", None) or {}).get("x-ms-error-code")
    return (
        code == "DestinationParentDirectoryNotFound"
        or "DestinationParentDirectoryNotFound" in str(error)
    )


def _create_directory(workspace_id: str, lakehouse_id: str, path: str) -> None:
    """Creates a folder (and its missing parent folders) in a lakehouse with the
    OneLake DFS API; an existing folder is left as it is."""

    import notebookutils
    import requests

    token = notebookutils.credentials.getToken("storage")
    response = requests.put(
        f"https://onelake.dfs.fabric.microsoft.com/{workspace_id}/{lakehouse_id}/{quote(path)}",
        params={"resource": "directory"},
        headers={"Authorization": f"Bearer {token}", "If-None-Match": "*"},
        timeout=120,
    )
    # 409: it exists already.
    if response.status_code not in (200, 201, 409):
        raise FabricHTTPException(response)


def _soft_deleted_blobs(
    workspace_id: str, lakehouse_id: str, file_path: str
) -> Tuple[List[Tuple[str, str]], bool]:
    """
    The soft-deleted blobs which recovering ``file_path`` restores, as
    ``(path, deletion id)`` pairs (paths relative to the lakehouse), parents
    first, and whether any soft-deleted blob was found at or under it.

    Each path's most recent deletion is restored, unless the path has a live
    blob again. Under a folder of Files, Context or SystemContext, the files
    deleted on their own (not with the folder) are restored too; a table's
    deleted files are not, as they are the ones its maintenance removed.
    """

    df = list_blobs(lakehouse=lakehouse_id, workspace=workspace_id)
    prefix = f"{lakehouse_id}/".lower()
    # By its container: "Tables" itself holds the tables' vacuumed files too.
    with_descendants = file_path.split("/")[0] != "Tables"

    live = set()
    latest: dict = {}
    for row in df.to_dict("records"):
        path = str(row.get("Blob Name") or "").lstrip("/")
        if path.lower().startswith(prefix):
            path = path.split("/", 1)[1]
        if path != file_path and not path.startswith(f"{file_path}/"):
            continue
        if not row.get("Is Deleted"):
            live.add(path)
            continue
        try:
            deleted_at = parsedate_to_datetime(str(row.get("Deleted Time"))).timestamp()
        except (TypeError, ValueError):
            deleted_at = 0.0
        if path not in latest or deleted_at >= latest[path][0]:
            latest[path] = (deleted_at, str(row.get("Deletion Id") or ""))

    targets = sorted(
        (
            (path, deletion_id)
            for path, (_, deletion_id) in latest.items()
            if path not in live and (with_descendants or path == file_path)
        ),
        key=lambda target: (target[0].count("/"), target[0]),
    )
    return targets, bool(latest)

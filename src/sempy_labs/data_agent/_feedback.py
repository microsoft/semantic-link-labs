import re
import pandas as pd
from datetime import datetime, timezone
from typing import List, Literal, Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._helper_functions import (
    resolve_workspace_name_and_id,
    resolve_lakehouse_name_and_id,
    _base_api,
    _build_url,
    _create_dataframe,
    _mount,
)
from sempy_labs.data_agent._published import _resolve_data_agent
import sempy_labs._icons as icons

_feedback_columns = {
    "Feedback Id": "string",
    "Submitted Date Time": "datetime",
    "Feedback Type": "string",
    "Feedback Sub Type": "string",
    "Comment": "string",
    "App": "string",
    "Channel": "string",
    "Platform": "string",
    "Product": "string",
    "Submitter Id": "string",
    "Submitter Name": "string",
    "Submitter Type": "string",
    "Submitter User Principal Name": "string",
    "Prompt": "string",
    "Response Message": "string",
    "Has Attachments": "bool",
}


def _feedback_to_row(v: dict) -> dict:

    submitter = v.get("submitter") or {}
    ai_context = v.get("aiContext") or {}
    return {
        "Feedback Id": v.get("id"),
        "Submitted Date Time": v.get("submittedDateTime"),
        "Feedback Type": v.get("feedbackType"),
        "Feedback Sub Type": v.get("feedbackSubType"),
        "Comment": v.get("comment"),
        "App": v.get("app"),
        "Channel": v.get("channel"),
        "Platform": v.get("platform"),
        "Product": v.get("product"),
        "Submitter Id": submitter.get("id"),
        "Submitter Name": submitter.get("displayName"),
        "Submitter Type": submitter.get("type"),
        "Submitter User Principal Name": (submitter.get("userDetails") or {}).get(
            "userPrincipalName"
        ),
        "Prompt": ai_context.get("prompt"),
        "Response Message": ai_context.get("responseMessage"),
        "Has Attachments": bool(v.get("hasAttachments")),
    }


def _feedback_rows_to_dataframe(rows: list, columns: dict) -> pd.DataFrame:

    if not rows:
        return _create_dataframe(columns=columns)

    df = pd.DataFrame(rows, columns=list(columns.keys()))
    # Timestamps may or may not include fractional seconds, so parse as ISO 8601 rather than inferring a single format.
    df["Submitted Date Time"] = pd.to_datetime(
        df["Submitted Date Time"], format="ISO8601", utc=True, errors="coerce"
    )

    return df


def _format_submitted_date_time(value: Optional[str | datetime]) -> Optional[str]:

    if value is None or isinstance(value, str):
        return value
    # The API requires an explicit offset; treat naive datetimes as UTC.
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)

    return value.isoformat()


@log
def search_feedback(
    data_agent: str | UUID,
    workspace: Optional[str | UUID] = None,
    search: Optional[str] = None,
    start_submitted_date_time: Optional[str | datetime] = None,
    end_submitted_date_time: Optional[str | datetime] = None,
    channels: Optional[str | List[str]] = None,
    products: Optional[str | List[str]] = None,
    platforms: Optional[str | List[str]] = None,
    feedback_types: Optional[str | List[str]] = None,
    sort_order: Literal["Ascending", "Descending"] = "Descending",
    page_size: Optional[int] = None,
) -> pd.DataFrame:
    """
    Shows the feedback submitted for the specified data agent, filtered and sorted by submission time.

    Only feedback that the submitter agreed to share with the creators of the data agent is returned.
    Feedback can contain personal information, including comments, prompts, responses and details about the submitter.
    All pages of results are retrieved.

    This is a wrapper function for the following APIs:
        `Feedback - Search Feedback (beta) <https://learn.microsoft.com/rest/api/fabric/dataagent/feedback/search-feedback(beta)>`_.
        `Feedback - Search Feedback Next (beta) <https://learn.microsoft.com/rest/api/fabric/dataagent/feedback/search-feedback-next(beta)>`_.

    Parameters
    ----------
    data_agent : str | uuid.UUID
        The name or ID of the data agent.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    search : str, default=None
        A free-text search term (maximum 200 characters). Searches the feedback comment, feedback ID, submitter email and submitter user ID.
    start_submitted_date_time : str | datetime.datetime, default=None
        The inclusive lower bound for the feedback submission time. Strings must be RFC 3339 timestamps with 'Z' or a numeric UTC offset, for example '2026-07-01T00:00:00Z'.
        Datetimes without a timezone are treated as UTC.
    end_submitted_date_time : str | datetime.datetime, default=None
        The inclusive upper bound for the feedback submission time. Strings must be RFC 3339 timestamps with 'Z' or a numeric UTC offset, for example '2026-08-01T00:00:00Z'.
        Datetimes without a timezone are treated as UTC.
    channels : str | List[str], default=None
        The feedback channels to include (i.e. 'Fabric').
    products : str | List[str], default=None
        The feedback products to include (i.e. 'DataAgent').
    platforms : str | List[str], default=None
        The feedback platforms to include (i.e. 'Web').
    feedback_types : str | List[str], default=None
        The feedback types to include (i.e. 'Smile', 'Frown').
    sort_order : typing.Literal["Ascending", "Descending"], default="Descending"
        The order in which the feedback is sorted by submission time.
    page_size : int, default=None
        The number of feedback records retrieved per request (1-9999). Defaults to None which resolves to the API default of 50.

    Returns
    -------
    pandas.DataFrame
        A pandas dataframe showing the feedback submitted for the specified data agent.
    """

    sort_orders = ["Ascending", "Descending"]
    if sort_order not in sort_orders:
        raise ValueError(
            f"{icons.red_dot} Invalid sort_order. Valid options: {sort_orders}."
        )
    if page_size is not None and not 1 <= page_size <= 9999:
        raise ValueError(
            f"{icons.red_dot} The page_size must be an integer between 1 and 9999."
        )

    _, agent_url = _resolve_data_agent(data_agent, workspace)
    search_url = f"{agent_url}/feedback/search"

    filters = {}
    for key, value in {
        "channels": channels,
        "products": products,
        "platforms": platforms,
        "feedbackTypes": feedback_types,
    }.items():
        if value:
            filters[key] = [value] if isinstance(value, str) else list(value)

    payload = {"sortBy": "SubmittedDateTime", "sortOrder": sort_order}
    if search:
        payload["search"] = search
    if start_submitted_date_time is not None:
        payload["startSubmittedDateTime"] = _format_submitted_date_time(
            start_submitted_date_time
        )
    if end_submitted_date_time is not None:
        payload["endSubmittedDateTime"] = _format_submitted_date_time(
            end_submitted_date_time
        )
    if filters:
        payload["filter"] = filters

    params = {"beta": "True"}
    if page_size is not None:
        params["pageSize"] = page_size

    result = _base_api(
        request=_build_url(search_url, params),
        method="post",
        payload=payload,
        client="fabric",
    ).json()

    rows = []
    while True:
        rows.extend(_feedback_to_row(v) for v in result.get("value", []))
        continuation_token = result.get("continuationToken")
        if not continuation_token:
            break
        # Next pages must be requested with POST and without a body or page size; the API reuses the original query.
        result = _base_api(
            request=_build_url(
                search_url, {"beta": "True", "continuationToken": continuation_token}
            ),
            method="post",
            client="fabric",
        ).json()

    return _feedback_rows_to_dataframe(rows, _feedback_columns)


@log
def get_feedback(
    data_agent: str | UUID,
    feedback_id: str,
    workspace: Optional[str | UUID] = None,
    return_dataframe: bool = True,
) -> pd.DataFrame | dict:
    """
    Shows a feedback record of the specified data agent, including its AI context and chat history.

    Only feedback that the submitter agreed to share with the creators of the data agent is returned.
    The feedback record can contain personal information, including comments, prompts, responses and details about the submitter.

    This is a wrapper function for the following API: `Feedback - Get Feedback (beta) <https://learn.microsoft.com/rest/api/fabric/dataagent/feedback/get-feedback(beta)>`_.

    Parameters
    ----------
    data_agent : str | uuid.UUID
        The name or ID of the data agent.
    feedback_id : str
        The ID of the feedback record, exactly as returned by :meth:`sempy_labs.data_agent.search_data_agent_feedback`.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    return_dataframe : bool, default=True
        If True, returns a pandas dataframe. If False, returns the API response as a dictionary.

    Returns
    -------
    pandas.DataFrame | dict
        A pandas dataframe showing the feedback record, or a dictionary if return_dataframe is set to False.
        The 'Chat History' column contains a list of dictionaries with 'user' and 'message' keys.
    """

    _, agent_url = _resolve_data_agent(data_agent, workspace)

    response = _base_api(
        request=f"{agent_url}/feedback/{feedback_id}?beta=True",
        client="fabric",
    ).json()

    if not return_dataframe:
        return response

    row = _feedback_to_row(response)
    row["Chat History"] = (response.get("aiContext") or {}).get("chatHistory") or []

    return _feedback_rows_to_dataframe(
        [row], {**_feedback_columns, "Chat History": "list"}
    )


@log
def download_attachments(
    data_agent: str | UUID,
    feedback_id: str,
    allow_download_without_sensitivity_label: bool = False,
    workspace: Optional[str | UUID] = None,
    language: Optional[str] = None,
    file_name: Optional[str] = None,
    lakehouse: Optional[str | UUID] = None,
    lakehouse_workspace: Optional[str | UUID] = None,
) -> str:
    """
    Downloads the attachments (i.e. screenshots) of a feedback record of the specified data agent as a .zip file to the Files section of a lakehouse.

    Only attachments of feedback that the submitter agreed to share with the creators of the data agent are returned.
    Attachments can contain personal information. If the original attachments have expired, the .zip file contains only a README.txt file explaining their unavailability.

    This is a wrapper function for the following API: `Feedback - Download Attachments (beta) <https://learn.microsoft.com/rest/api/fabric/dataagent/feedback/download-attachments(beta)>`_.

    Parameters
    ----------
    data_agent : str | uuid.UUID
        The name or ID of the data agent.
    feedback_id : str
        The ID of the feedback record, exactly as returned by :meth:`sempy_labs.data_agent.search_data_agent_feedback`.
    allow_download_without_sensitivity_label : bool, default=False
        Must be set to True to acknowledge that the downloaded attachments don't preserve Microsoft sensitivity labels or protections.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID of the data agent.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    language : str, default=None
        The language of the retention notice in README.txt as a BCP 47 language tag (i.e. 'en', 'en-US').
        Defaults to None which resolves to 'en'.
    file_name : str, default=None
        The name of the .zip file to save. Do not include the file extension.
        Defaults to None which resolves to the file name provided by the API ('feedback-{feedback_id}-attachments').
    lakehouse : str | uuid.UUID, default=None
        The name or ID of the lakehouse in which the .zip file is saved.
        Defaults to None which resolves to the lakehouse attached to the notebook.
    lakehouse_workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID used by the lakehouse.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    str
        The path of the saved .zip file relative to the lakehouse (i.e. 'Files/feedback-{feedback_id}-attachments.zip').
    """

    if allow_download_without_sensitivity_label is not True:
        raise ValueError(
            f"{icons.red_dot} Downloaded attachments don't preserve Microsoft sensitivity labels or protections. "
            "Set 'allow_download_without_sensitivity_label' to True to acknowledge this and download the attachments."
        )

    data_agent_name, agent_url = _resolve_data_agent(data_agent, workspace)
    workspace_name, _ = resolve_workspace_name_and_id(workspace)
    lakehouse_workspace_name, lakehouse_workspace_id = resolve_workspace_name_and_id(
        lakehouse_workspace
    )
    lakehouse_name, lakehouse_id = resolve_lakehouse_name_and_id(
        lakehouse=lakehouse, workspace=lakehouse_workspace_id
    )

    params = {"beta": "True", "allowDownloadWithoutSensitivityLabel": "True"}
    if language:
        params["language"] = language

    response = _base_api(
        request=_build_url(f"{agent_url}/feedback/{feedback_id}/attachments", params),
        client="fabric",
    )

    if file_name is None:
        match = re.search(
            r'filename="?([^";]+)"?', response.headers.get("Content-Disposition", "")
        )
        file_name = match.group(1) if match else f"feedback-{feedback_id}-attachments"
    # Feedback IDs can contain ':', which isn't valid in lakehouse file names.
    file_name = re.sub(r'[\\/:*?"<>|]', "_", file_name.removesuffix(".zip")) + ".zip"

    local_path = _mount(lakehouse=lakehouse_id, workspace=lakehouse_workspace_id)
    with open(f"{local_path}/Files/{file_name}", "wb") as file:
        file.write(response.content)

    print(
        f"{icons.green_dot} The attachments of the '{feedback_id}' feedback of the '{data_agent_name}' data agent within the '{workspace_name}' workspace "
        f"have been saved as the '{file_name}' file in the '{lakehouse_name}' lakehouse within the '{lakehouse_workspace_name}' workspace."
    )

    return f"Files/{file_name}"

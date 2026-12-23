from datetime import datetime
from types import SimpleNamespace

import pandas as pd
import pytest

import sempy_labs.share._policies as policies

SHARE_URL = "/v1/workspaces/ws-id/shares/share-id"
POLICY_ID = "e5f60718-2934-4a5b-8c6d-7e8f90112233"
POLICY = {
    "id": POLICY_ID,
    "type": "ShareExpiration",
    "properties": {"expirationDateTime": "2026-12-31T23:59:59Z"},
}


@pytest.fixture
def api(monkeypatch):
    state = SimpleNamespace(calls=[], result=None)
    monkeypatch.setattr(
        policies,
        "_resolve_share",
        lambda *_args: ("WS", "ws-id", "Sales Share", SHARE_URL),
    )

    def fake_base_api(**kwargs):
        state.calls.append(kwargs)
        return state.result

    monkeypatch.setattr(policies, "_base_api", fake_base_api)
    return state


def test_list_share_policies(api):
    api.result = [{"value": [POLICY]}]

    df = policies.list_share_policies("Sales Share")

    assert api.calls[0]["request"] == f"{SHARE_URL}/sharePolicies?beta=True"
    assert df["Policy Id"].tolist() == [POLICY_ID]
    assert df["Expiration Date Time"].iloc[0] == pd.Timestamp("2026-12-31T23:59:59Z")


def test_add_expiration_policy(api):
    api.result = {"value": [POLICY]}

    df = policies.add_share_policies(
        "Sales Share", expiration_date_time=datetime(2026, 12, 31, 23, 59, 59)
    )

    assert api.calls[0]["request"] == f"{SHARE_URL}/sharePolicies/bulkAdd?beta=True"
    assert api.calls[0]["payload"] == {
        "sharePolicies": [{k: v for k, v in POLICY.items() if k != "id"}]
    }
    assert df["Policy Id"].tolist() == [POLICY_ID]


def test_add_requires_a_policy():
    with pytest.raises(ValueError, match="expiration_date_time"):
        policies.add_share_policies("Sales Share")


def test_remove_accepts_single_id(api):
    policies.remove_share_policies("Sales Share", POLICY_ID)

    assert api.calls[0]["request"] == f"{SHARE_URL}/sharePolicies/bulkRemove?beta=True"
    assert api.calls[0]["payload"] == {"sharePolicyIds": [POLICY_ID]}


def test_remove_rejects_non_uuid():
    with pytest.raises(ValueError, match="Invalid: \\['expiration'\\]"):
        policies.remove_share_policies("Sales Share", [POLICY_ID, "expiration"])


def test_update_sends_full_policy_with_matching_id(api):
    api.result = {
        **POLICY,
        "properties": {"expirationDateTime": "2027-03-31T23:59:59Z"},
    }

    df = policies.update_share_policy("Sales Share", POLICY_ID, "2027-03-31T23:59:59Z")

    assert (
        api.calls[0]["request"]
        == f"{SHARE_URL}/sharePolicies/{POLICY_ID}/update?beta=True"
    )
    assert api.calls[0]["payload"] == {
        "id": POLICY_ID,
        "type": "ShareExpiration",
        "properties": {"expirationDateTime": "2027-03-31T23:59:59Z"},
    }
    assert df["Expiration Date Time"].iloc[0] == pd.Timestamp("2027-03-31T23:59:59Z")

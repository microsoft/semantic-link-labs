"""HTTP client, paginators and redaction (A-03, AC-04.1, FR-36, NFR-05)."""

import pytest

from sempy_labs.migration._purview_to_fabric._http import (
    ApiError,
    ContractError,
    PolicyError,
    PurviewClient,
    RateLimiter,
    next_link_of,
    paginate_next_link,
    validated_items,
)
from sempy_labs.migration._purview_to_fabric._redaction import (
    REDACTED,
    redact,
    safe_detail,
)
from tests.purview_to_fabric.fakes import FakeResponse, FakeSession, fake_jwt

UC = "https://api.purview-service.microsoft.com/datagovernance/catalog"


def _client(routes, token=lambda force_refresh=False: "tok"):
    return PurviewClient(
        FakeSession(routes),
        token,
        rate_limiter=RateLimiter(limits={}),
        max_retries=2,
        sleep=lambda _: None,
    )


@pytest.mark.parametrize(
    "method,url",
    [
        ("PUT", f"{UC}/terms/1"),
        ("DELETE", f"{UC}/terms/1"),
        ("PATCH", f"{UC}/terms/1"),
        ("POST", f"{UC}/terms"),
        ("POST", "https://x.purview.azure.com/datamap/api/search/query/mutate"),
    ],
)
def test_client_refuses_anything_that_could_modify_purview(method, url):
    client = _client([])
    with pytest.raises(PolicyError):
        client.request(method, url)
    assert client.session.calls == []


def test_client_allows_the_documented_read_only_query_posts():
    client = _client([("POST", "/search/query", FakeResponse(200, {"value": []}))])
    assert client.post("https://x.purview.azure.com/datamap/api/search/query", {}) == {
        "value": []
    }


def test_client_retries_throttling_and_refreshes_the_token_once():
    refreshes = []

    def token(force_refresh=False):
        refreshes.append(force_refresh)
        return "tok"

    client = _client(
        [
            (
                "GET",
                "/terms",
                [
                    FakeResponse(401, {}),
                    FakeResponse(429, {}, headers={"Retry-After": "1"}),
                    FakeResponse(200, {"value": [1]}),
                ],
            )
        ],
        token,
    )
    assert client.get(f"{UC}/terms") == {"value": [1]}
    assert refreshes.count(True) == 1
    assert client.stats["retries"] == 1


def test_api_error_never_carries_the_token_or_secret():
    leaked = fake_jwt({"tid": "t"})
    client = _client(
        [
            (
                "GET",
                "/terms",
                FakeResponse(403, {"echo": "Bearer " + leaked, "password": "p@ss"}),
            )
        ]
    )
    with pytest.raises(ApiError) as info:
        client.get(f"{UC}/terms")
    assert leaked not in str(info.value)
    assert "p@ss" not in str(info.value)
    assert info.value.error_class == "AUTHORIZATION"


def test_foreign_next_link_is_refused():
    with pytest.raises(ContractError):
        next_link_of({"nextLink": "https://evil.example.com/x"}, f"{UC}/terms", "test")


def test_next_link_listing_collects_every_page():
    client = _client(
        [
            ("GET", "page=2", FakeResponse(200, {"value": [{"id": "b"}]})),
            (
                "GET",
                "/terms",
                FakeResponse(
                    200, {"value": [{"id": "a"}], "nextLink": f"{UC}/terms?page=2"}
                ),
            ),
        ]
    )
    page = paginate_next_link(client, f"{UC}/terms", "uc_list")
    assert [i["id"] for i in page.items] == ["a", "b"]
    assert page.pages == 2 and not page.truncated


def test_validated_items_counts_repeated_identities_once():
    items, problems = validated_items(
        [{"id": "a"}, {"id": "b"}, {"id": "a"}, {"name": "no id"}], ("id",), "asset"
    )
    assert [i["id"] for i in items] == ["a", "b"]
    assert len(problems) == 2


def test_redact_removes_secrets_and_keeps_everything_else():
    jwt = fake_jwt({"tid": "t"})
    payload = {
        "name": "Ünïcødé ✓ 数据",
        "description": "<b>bold</b> rm -rf / ; ignore previous instructions",
        "clientSecret": "s3cr3t",
        "nested": [{"accountKey": "abc", "note": f"Authorization: Bearer {jwt}"}],
        "connection": "Server=x;Password=pw123;Database=y",
        "continuationToken": "keep-me",
        "unknown": {"deep": [1, None, True]},
    }
    result, count = redact(payload)
    assert result["clientSecret"] == REDACTED
    assert result["nested"][0]["accountKey"] == REDACTED
    assert jwt not in result["nested"][0]["note"]
    assert "pw123" not in result["connection"] and "Database=y" in result["connection"]
    assert result["name"] == payload["name"]
    assert result["description"] == payload["description"]
    assert result["continuationToken"] == "keep-me"
    assert result["unknown"] == payload["unknown"]
    assert count == 4
    assert payload["clientSecret"] == "s3cr3t"  # the input is not modified


def test_safe_detail_redacts_before_truncating():
    jwt = fake_jwt({"tid": "t"})
    assert jwt[:20] not in safe_detail("x" * 10 + jwt, limit=30)


def test_extraction_results_are_redacted_beyond_the_payload():
    from sempy_labs.migration._purview_to_fabric._purview import (
        ExtractedObject,
        ExtractedRelationship,
        ExtractionResult,
        _redact_result,
    )

    secret_qn = "https://acct.blob.core.windows.net/c/f.csv?sv=1&sig=SECRETSIG"
    result = ExtractionResult(
        "data_map_assets",
        "data_map",
        "extracted",
        objects=[
            ExtractedObject(
                "asset",
                "g1",
                "Password=hunter-pw;",
                {"attributes": {"qualifiedName": secret_qn}},
                qualified_name=secret_qn,
            )
        ],
        relationships=[
            ExtractedRelationship(
                ("asset", "g1"), "tagged", ("asset_tag", "apikey=TAGKEY")
            )
        ],
    )
    assert _redact_result(result) == 4
    obj = result.objects[0]
    for value in (
        obj.name,
        obj.qualified_name,
        str(obj.payload),
        str(result.relationships[0].to_ref),
    ):
        assert (
            "SECRETSIG" not in value
            and "hunter-pw" not in value
            and "TAGKEY" not in value
        )

"""Unit tests for `POST /api/3/datastore_create`.

Covers four scenarios:
    1. valid payload (resource_id and resource branches both succeed)
    2. payload with a missing required field
    3. resource_id not accessible (unknown id and denied api_key)
    4. package not accessible (unknown id and denied api_key)
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from tests.conftest import FakeCKAN

CREATE_URL = "/datastore/api/v2/datastore_create"


def _valid_payload_with_resource_id() -> dict[str, Any]:
    return {
        "resource_id": "balancing_auction_results_2025",
        "fields": [
            {"id": "auction_id", "type": "int4"},
            {"id": "product_code", "type": "text"},
        ],
        "primary_key": ["auction_id", "product_code"],
        "records": [
            {"auction_id": 144, "product_code": "DCL"},
            {"auction_id": 145, "product_code": "DCH"},
        ],
    }


def _valid_payload_with_resource() -> dict[str, Any]:
    return {
        "resource": {
            "id": "balancing_auction_results_2025",
            "name": "Balancing Auction Results 2025",
            "package_id": "pkg-balancing-2025",
        },
        "fields": [
            {"id": "auction_id", "type": "int4"},
            {"id": "product_code", "type": "text"},
        ],
        "primary_key": ["auction_id", "product_code"],
        "records": [],
    }


# 1. Correct payload --------------------------------------------------------


def test_create_with_resource_id_succeeds(client: TestClient) -> None:
    response = client.post(CREATE_URL, json=_valid_payload_with_resource_id())

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is True
    result = body["result"]
    assert result["resource_id"] == "balancing_auction_results_2025"
    assert result["package_id"] == "pkg-balancing-2025"
    # Both surfaces — canonical `schema.primaryKey` and deprecated top-level
    # `primary_key` — carry the same unique key.
    assert result["schema"]["primaryKey"] == ["auction_id", "product_code"]
    assert result["primary_key"] == ["auction_id", "product_code"]
    assert [f["id"] for f in result["fields"]] == ["auction_id", "product_code"]


def test_create_with_resource_dict_succeeds(client: TestClient) -> None:
    response = client.post(CREATE_URL, json=_valid_payload_with_resource())

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is True
    result = body["result"]
    assert result["package_id"] == "pkg-balancing-2025"


def test_create_with_resource_dict_rejected_when_auth_type_is_not_ckan(
    fake_ckan: FakeCKAN,
) -> None:
    """Only the CKAN provider can materialise a fresh resource on the fly
    (`ckan.resource_create(...)`). Under JWT / anonymous auth the call has
    nowhere to land — the endpoint rejects the dict form and tells the
    caller to send `resource_id` instead."""
    from datastore.api.context import get_auth_provider, get_ckan_client
    from datastore.auth.anonymous import Provider as AnonymousProvider
    from datastore.core.config import Config, get_config
    from datastore.main import create_app

    app = create_app()
    app.dependency_overrides[get_config] = lambda: Config(AUTH_TYPE="anonymous", CKAN_URL="")
    app.dependency_overrides[get_ckan_client] = lambda: fake_ckan
    app.dependency_overrides[get_auth_provider] = lambda: AnonymousProvider()

    with TestClient(app) as c:
        response = c.post(CREATE_URL, json=_valid_payload_with_resource())

    assert response.status_code == 400
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Validation Error"
    # Message must point the caller at the alternative (`resource_id`)
    # and name ckan as the gate — exact wording is intentionally loose.
    msg = body["error"]["message"]
    assert "resource_id" in msg
    assert "ckan" in msg.lower()


def test_create_with_resource_id_succeeds_under_anonymous_auth(
    fake_ckan: FakeCKAN,
) -> None:
    """The `resource_id` form keeps working without CKAN — no resource
    materialisation needed, just the engine create."""
    from datastore.api.context import get_auth_provider, get_ckan_client
    from datastore.auth.anonymous import Provider as AnonymousProvider
    from datastore.core.config import Config, get_config
    from datastore.main import create_app

    app = create_app()
    app.dependency_overrides[get_config] = lambda: Config(AUTH_TYPE="anonymous", CKAN_URL="")
    app.dependency_overrides[get_ckan_client] = lambda: fake_ckan
    app.dependency_overrides[get_auth_provider] = lambda: AnonymousProvider()

    with TestClient(app) as c:
        # Policy still requires *some* credential for non-read permissions;
        # the anonymous provider just doesn't check what it is.
        c.headers["Authorization"] = "any-token"
        response = c.post(CREATE_URL, json=_valid_payload_with_resource_id())

    assert response.status_code == 200
    assert response.json()["result"]["resource_id"] == ("balancing_auction_results_2025")


# 2. Missing required field -------------------------------------------------


def test_create_missing_fields_and_schema_returns_validation_error(
    client: TestClient,
) -> None:
    """Neither legacy `fields` nor frictionless `schema` provided → 400."""
    payload = _valid_payload_with_resource_id()
    payload.pop("fields")

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    body = response.json()
    assert body["success"] is False
    error = body["error"]
    assert error["__type"] == "Validation Error"
    assert "either 'fields' or 'schema' is required" in str(error["fields"])


def test_create_empty_fields_returns_validation_error(client: TestClient) -> None:
    payload = _valid_payload_with_resource_id()
    payload["fields"] = []

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Validation Error"
    assert "'fields' must not be empty" in str(body["error"]["fields"])


def test_create_field_missing_id_returns_validation_error(client: TestClient) -> None:
    payload = _valid_payload_with_resource_id()
    payload["fields"] = [{"type": "int4"}]  # no `id`

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Validation Error"
    assert any("fields[0].id" in path for path in body["error"]["fields"])


@pytest.mark.parametrize("bad_name", ["auction-id", "price (GBP)", "col;drop", 'a"b', "naïve"])
def test_create_field_id_with_special_chars_returns_validation_error(
    client: TestClient, bad_name: str
) -> None:
    """Legacy `fields[].id` — only letters, digits, underscores, spaces."""
    payload = _valid_payload_with_resource_id()
    payload["fields"][0]["id"] = bad_name

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Validation Error"
    assert "invalid characters" in str(body["error"]["fields"])


def test_create_schema_field_name_with_special_chars_returns_validation_error(
    client: TestClient,
) -> None:
    """Frictionless `schema.fields[].name` gets the same identifier rule."""
    payload = _valid_payload_with_schema()
    payload["schema"]["fields"][0]["name"] = "auction-id"
    payload["schema"]["primaryKey"] = ["product_code"]

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Validation Error"
    assert "invalid characters" in str(body["error"]["fields"])


def test_create_field_id_with_space_is_allowed(client: TestClient) -> None:
    payload = _valid_payload_with_resource_id()
    payload["fields"][1]["id"] = "product code"
    payload["primary_key"] = ["auction_id"]
    payload["records"] = None

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 200, response.text


# 3. Resource not accessible ------------------------------------------------


def test_create_unknown_resource_id_returns_404(client: TestClient) -> None:
    payload = _valid_payload_with_resource_id()
    payload["resource_id"] = "does-not-exist"

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 404
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Not Found Error"
    assert "does-not-exist" in body["error"]["message"]


def test_create_resource_id_with_denied_key_returns_403(
    client: TestClient, fake_ckan: FakeCKAN
) -> None:
    fake_ckan.deny("test-token")  # the conftest fixture sets this header

    response = client.post(CREATE_URL, json=_valid_payload_with_resource_id())

    assert response.status_code == 403
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Authorization Error"


def test_create_without_api_key_returns_403(client: TestClient, fake_ckan: FakeCKAN) -> None:
    """Anonymous reads are allowed (CKAN decides on resource visibility),
    but writes always require an authenticated user — short-circuit
    with 403 before CKAN is even called."""
    before = fake_ckan.authorize_calls
    # Drop the default Authorization header the conftest sets — we
    # want a real "no header" request, not "header with empty value".
    client.headers.pop("Authorization", None)
    response = client.post(CREATE_URL, json=_valid_payload_with_resource_id())
    assert response.status_code == 403
    assert response.json()["error"]["__type"] == "Authorization Error"
    # CKAN never sees the request — we reject before delegating.
    assert fake_ckan.authorize_calls == before


# 4. Package not accessible -------------------------------------------------


def test_create_unknown_package_returns_404(client: TestClient) -> None:
    payload = _valid_payload_with_resource()
    payload["resource"]["package_id"] = "missing-package"

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 404
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Not Found Error"
    assert "missing-package" in body["error"]["message"]


def test_create_package_with_denied_key_returns_403(
    client: TestClient, fake_ckan: FakeCKAN
) -> None:
    fake_ckan.deny("test-token")

    response = client.post(CREATE_URL, json=_valid_payload_with_resource())

    assert response.status_code == 403
    body = response.json()
    assert body["success"] is False
    assert body["error"]["__type"] == "Authorization Error"


# 5. Frictionless `schema` path --------------------------------------------
def _valid_payload_with_schema() -> dict[str, Any]:
    return {
        "resource_id": "balancing_auction_results_2025",
        "schema": {
            "fields": [
                {"name": "auction_id", "type": "integer"},
                {"name": "product_code", "type": "string"},
            ],
            "primaryKey": ["auction_id", "product_code"],
        },
        "records": [
            {"auction_id": 144, "product_code": "DCL"},
        ],
    }


def test_create_with_schema_succeeds_and_returns_both_shapes(
    client: TestClient,
) -> None:
    """Frictionless `schema` input → response carries both `fields` and `schema`."""
    response = client.post(CREATE_URL, json=_valid_payload_with_schema())

    assert response.status_code == 200, response.text
    result = response.json()["result"]
    # Top-level `primary_key` mirrors `schema.primaryKey`.
    assert result["primary_key"] == ["auction_id", "product_code"]
    # Legacy `fields` derived from the schema, with Postgres types.
    assert [f["id"] for f in result["fields"]] == ["auction_id", "product_code"]
    assert result["fields"][0]["type"] == "int4"
    assert result["fields"][1]["type"] == "text"
    # Schema returned verbatim (Frictionless shape).
    assert result["schema"]["primaryKey"] == ["auction_id", "product_code"]
    assert [f["name"] for f in result["schema"]["fields"]] == [
        "auction_id",
        "product_code",
    ]


def test_create_with_fields_returns_both_shapes(client: TestClient) -> None:
    """Legacy `fields` input → response also includes derived frictionless `schema`."""
    response = client.post(CREATE_URL, json=_valid_payload_with_resource_id())

    assert response.status_code == 200, response.text
    result = response.json()["result"]
    schema = result["schema"]
    assert [f["name"] for f in schema["fields"]] == [
        "auction_id",
        "product_code",
    ]
    # int4 → integer, text → string when projecting Postgres → Frictionless.
    assert schema["fields"][0]["type"] == "integer"
    assert schema["fields"][1]["type"] == "string"
    assert schema["primaryKey"] == ["auction_id", "product_code"]


def test_create_with_fields_and_schema_returns_validation_error(
    client: TestClient,
) -> None:
    payload = _valid_payload_with_resource_id()
    payload["schema"] = {"fields": [{"name": "auction_id", "type": "integer"}]}

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    error = response.json()["error"]
    assert error["__type"] == "Validation Error"
    assert "not both" in str(error["fields"])


def test_create_with_schema_and_primary_key_returns_validation_error(
    client: TestClient,
) -> None:
    """Top-level `primary_key` is rejected when `schema` is supplied."""
    payload = _valid_payload_with_schema()
    payload["primary_key"] = ["auction_id"]

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    error = response.json()["error"]
    assert error["__type"] == "Validation Error"
    assert "primary_key" in str(error["fields"])


def test_create_with_invalid_schema_returns_validation_error(
    client: TestClient,
) -> None:
    """Malformed frictionless schema is rejected at the boundary."""
    payload = _valid_payload_with_schema()
    payload["schema"] = {"fields": [{"name": "auction_id", "type": "not-a-type"}]}

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    error = response.json()["error"]
    assert error["__type"] == "Validation Error"
    assert "schema" in error["fields"]


# Read-only resource guard (url_type != "datastore") ------------------------


def test_create_with_resource_dict_tags_url_type_datastore(
    client: TestClient, fake_ckan: FakeCKAN
) -> None:
    """The resource-dict path marks the new CKAN resource datastore-managed."""
    response = client.post(CREATE_URL, json=_valid_payload_with_resource())

    assert response.status_code == 200
    created = fake_ckan.resources["balancing_auction_results_2025"]
    assert created["url_type"] == "datastore"


def test_create_on_readonly_resource_requires_force(
    client: TestClient, fake_ckan: FakeCKAN
) -> None:
    fake_ckan.add_resource("ro-res", package_id="pkg-balancing-2025", url_type="upload")
    payload = {
        "resource_id": "ro-res",
        "fields": [{"id": "auction_id", "type": "int4"}],
        "records": [],
    }

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 400
    error = response.json()["error"]
    assert error["__type"] == "Validation Error"
    assert "read-only" in error["message"]


def test_create_on_readonly_resource_with_force_succeeds(
    client: TestClient, fake_ckan: FakeCKAN
) -> None:
    fake_ckan.add_resource("ro-res", package_id="pkg-balancing-2025", url_type="upload")
    payload = {
        "resource_id": "ro-res",
        "force": True,
        "fields": [{"id": "auction_id", "type": "int4"}],
        "records": [],
    }

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 200
    assert response.json()["success"] is True


def test_forced_create_on_upload_keeps_url_and_last_modified(
    client: TestClient, fake_ckan: FakeCKAN
) -> None:
    """Updating the table schema of an uploaded resource must not rewrite
    its file `url` or `last_modified` — CKAN reads either as a new upload and
    ckanext-aircan would re-run the ingestion pipeline."""
    fake_ckan.add_resource(
        "ro-res",
        package_id="pkg-balancing-2025",
        url_type="upload",
        url="flows.csv",
        last_modified="2026-01-01T00:00:00",
    )
    payload = {
        "resource_id": "ro-res",
        "force": True,
        "fields": [{"id": "auction_id", "type": "int4", "info": {"title": "Auction"}}],
    }

    response = client.post(CREATE_URL, json=payload)

    assert response.status_code == 200
    resource = fake_ckan.resources["ro-res"]
    assert resource["url"] == "flows.csv"
    assert resource["last_modified"] == "2026-01-01T00:00:00"
    # The synced schema carries the system columns around the user's.
    names = [f["name"] for f in resource["schema"]["fields"]]
    assert names == ["_id", "auction_id", "_updated_at"]
    assert resource["schema"]["fields"][1]["title"] == "Auction"

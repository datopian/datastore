"""Unit tests for the read service.

`search_datastore` is exercised directly with a fake context — no HTTP,
no FastAPI. Faster than the TestClient suite and isolates engine call,
format dispatch, envelope assembly, and pagination link building from
the request-plumbing layer.

The BigQuery placeholder is used as-is: it returns an empty `SearchResult`
unless `fields` is supplied (then it echoes the column ids with `type:any`).
That's enough to pin envelope structure and routing; row-shape edge cases
live in `test_datastore_search.py` where a mocked engine yields real rows.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest
from datastore.core.config import Config
from datastore.core.exceptions import ValidationError
from datastore.infrastructure.engines.base import InfoResult
from datastore.infrastructure.engines.bigquery import BigQueryBackend
from datastore.services.read import (
    _build_pagination_links,
    dump_sql_datastore,
    enrich_schema,
    info_datastore,
    search_datastore,
)


def _ctx() -> SimpleNamespace:
    return SimpleNamespace(config=Config())


def _data_dict(**overrides: Any) -> dict[str, Any]:
    """Expand schema defaults into a plain dict — the endpoint builds this
    via `params.model_dump()`; here we do it by hand for direct calls."""
    base: dict[str, Any] = dict(
        resource_id="res-1",
        filters=None,
        q=None,
        distinct=False,
        plain=True,
        language="english",
        limit=100,
        offset=0,
        fields=None,
        sort=None,
        include_total=True,
        records_format="objects",
    )
    base.update(overrides)
    return base


def _call(
    *,
    data_dict_overrides: dict[str, Any] | None = None,
    request_url: str = "http://test/datastore/api/v2/datastore_search?resource_id=res-1",
) -> dict[str, Any]:
    """Run `search_datastore`, drain its iterator, and parse the JSON body."""
    body_iter: Iterator[bytes] = asyncio.run(
        search_datastore(
            _ctx(),
            _data_dict(**(data_dict_overrides or {})),
            request_url=request_url,
        )
    )
    body = b"".join(body_iter)
    return json.loads(body)


# --- search_datastore: envelope structure ---------------------------------


def test_returns_valid_json_envelope() -> None:
    body = _call()
    assert body["success"] is True
    assert "help" in body
    assert "result" in body


def test_help_field_equals_request_url() -> None:
    """The envelope's `help` field is the request URL passed in."""
    url = "http://test/datastore/api/v2/datastore_search?resource_id=res-1&limit=10"
    body = _call(request_url=url)
    assert body["help"] == url


def test_resource_id_round_trips() -> None:
    body = _call(data_dict_overrides={"resource_id": "auctions"})
    assert body["result"]["resource_id"] == "auctions"


def test_limit_and_offset_round_trip() -> None:
    body = _call(data_dict_overrides={"limit": 50, "offset": 20})
    assert body["result"]["limit"] == 50
    assert body["result"]["offset"] == 20


def test_include_total_true_emits_total_records() -> None:
    """`include_total=True` surfaces the row count under the `total_records`
    wire key (v2 rename from legacy `total`)."""
    body = _call(data_dict_overrides={"include_total": True})
    # Placeholder engine yields total=0 when include_total=True.
    assert body["result"]["total_records"] == 0
    assert "total" not in body["result"]  # old key must not leak back in


def test_include_total_false_omits_total_records() -> None:
    body = _call(data_dict_overrides={"include_total": False})
    assert "total_records" not in body["result"]
    assert "total" not in body["result"]


# --- search_datastore: format dispatch -------------------------------------


def test_objects_format_records_is_array() -> None:
    body = _call(data_dict_overrides={"records_format": "objects"})
    assert isinstance(body["result"]["records"], list)


def test_lists_format_records_is_array() -> None:
    body = _call(data_dict_overrides={"records_format": "lists"})
    assert isinstance(body["result"]["records"], list)


def test_csv_format_records_is_string() -> None:
    """records_format=csv — `records` is a JSON string, not an array."""
    body = _call(data_dict_overrides={"records_format": "csv"})
    assert isinstance(body["result"]["records"], str)


def test_tsv_format_records_is_string() -> None:
    body = _call(data_dict_overrides={"records_format": "tsv"})
    assert isinstance(body["result"]["records"], str)


def test_csv_records_string_is_empty_when_engine_yields_no_rows() -> None:
    """No header row in CSV records — column names live on `result.fields`.
    Placeholder engine yields nothing, so the records string is empty."""
    body = _call(
        data_dict_overrides={
            "records_format": "csv",
            "fields": "auction_id,product_code",
        }
    )
    assert body["result"]["records"] == ""
    # But the column metadata is echoed on `result.fields`.
    assert [f["id"] for f in body["result"]["fields"]] == [
        "auction_id",
        "product_code",
    ]


def test_tsv_records_string_is_empty_when_engine_yields_no_rows() -> None:
    body = _call(
        data_dict_overrides={
            "records_format": "tsv",
            "fields": "auction_id,product_code",
        }
    )
    assert body["result"]["records"] == ""
    assert [f["id"] for f in body["result"]["fields"]] == [
        "auction_id",
        "product_code",
    ]


# --- search_datastore: pagination links ------------------------------------


def test_links_present_on_every_format() -> None:
    """Placeholder engine returns total=0 → no rows on the page.
    `page` / `total_pages` come through as explicit `null` so clients
    can distinguish "no current page" from "field missing".
    `page_size` is always present when `limit > 0`."""
    for fmt in ("objects", "lists", "csv", "tsv"):
        body = _call(data_dict_overrides={"records_format": fmt})
        links = body["result"]["_links"]
        assert set(links) == {"start", "page_size", "page", "total_pages"}, fmt
        assert links["page_size"] == 100  # default limit
        assert links["page"] is None
        assert links["total_pages"] is None


# --- _build_pagination_links: URL surgery + presence rules -----------------


def test_links_bare_path_url() -> None:
    """Bare path input → bare path output (no scheme/host to preserve).
    With a known `total > offset + limit`, `next` is emitted."""
    links = _build_pagination_links(
        "/datastore/api/v2/datastore_search",
        limit=100,
        offset=0,
        total=500,
    )
    assert links["start"] == "/datastore/api/v2/datastore_search"
    assert links["next"] == "/datastore/api/v2/datastore_search?offset=100"


def test_links_strip_offset_from_start() -> None:
    """`start` always drops `offset` (it defaults to 0); `prev` lands
    at `max(0, offset - limit)`; `next` advances by `limit`."""
    links = _build_pagination_links(
        "/datastore/api/v2/datastore_search?resource_id=res-1&offset=50",
        limit=10,
        offset=50,
        total=200,
    )
    assert "offset" not in links["start"]
    assert "resource_id=res-1" in links["start"]
    assert "offset=40" in links["prev"]
    assert "offset=60" in links["next"]


def test_links_preserve_other_query_params() -> None:
    """filters, sort, fields ride along on every emitted URL. Page
    counters travel as ints and don't carry params."""
    url = (
        "/datastore/api/v2/datastore_search"
        "?resource_id=res-1&filters=%7B%22a%22%3A1%7D"
        "&sort=created+desc&fields=a,b"
    )
    links = _build_pagination_links(url, limit=20, offset=20, total=100)
    assert set(links) == {
        "start",
        "prev",
        "next",
        "page_size",
        "page",
        "total_pages",
    }
    for v in links.values():
        if not isinstance(v, str):
            continue  # `page_size` / `page` / `total_pages` are ints
        assert "filters=" in v
        assert "sort=" in v
        assert "fields=" in v
        assert "resource_id=res-1" in v
    assert links["page_size"] == 20
    assert links["page"] == 2
    assert links["total_pages"] == 5


def test_links_preserve_scheme_and_host_from_full_url() -> None:
    """Full URL input → full URL output (scheme + host carried through)."""
    links = _build_pagination_links(
        "http://example.com/datastore/api/v2/datastore_search?limit=100",
        limit=100,
        offset=0,
        total=500,
    )
    assert links["start"].startswith("http://example.com/datastore/api/v2/datastore_search")
    assert links["next"].startswith("http://example.com/datastore/api/v2/datastore_search")
    assert "offset=100" in links["next"]


def test_links_omit_next_when_total_reached() -> None:
    """On the last page (`offset + limit >= total`), `next` is dropped."""
    links = _build_pagination_links(
        "/path",
        limit=10,
        offset=90,
        total=100,
    )
    assert "next" not in links
    assert "prev" in links  # offset > 0


def test_links_omit_next_when_total_unknown() -> None:
    """`include_total=False` → can't tell if a next page exists; drop
    `next` and `total_pages` rather than guess. Clients detect end via
    an empty `records` array. `page` + `page_size` stay since position
    is meaningful for single-page pickers."""
    links = _build_pagination_links(
        "/path",
        limit=10,
        offset=0,
        total=None,
    )
    assert set(links) == {"start", "page_size", "page"}
    assert links["page_size"] == 10
    assert links["page"] == 1
    assert "total_pages" not in links
    assert "next" not in links


def test_links_omit_prev_at_first_page() -> None:
    """`offset == 0` → no previous page exists, so `prev` is dropped."""
    links = _build_pagination_links(
        "/path",
        limit=10,
        offset=0,
        total=100,
    )
    assert "prev" not in links
    assert "next" in links


def test_links_null_page_counters_on_empty_resource() -> None:
    """Empty resource → `page` / `total_pages` are explicit `null`
    (not omitted). `page_size` and `start` are present as usual."""
    links = _build_pagination_links(
        "/path",
        limit=10,
        offset=0,
        total=0,
    )
    assert set(links) == {"start", "page_size", "page", "total_pages"}
    assert links["page_size"] == 10
    assert links["page"] is None
    assert links["total_pages"] is None


def test_links_null_page_counters_when_offset_past_total() -> None:
    """Caller paged past the end (`offset >= total`) → counters would
    lie about position, so they're emitted as explicit `null`. `prev`
    remains so the UI can walk back to a real page."""
    links = _build_pagination_links(
        "/path",
        limit=100,
        offset=400,
        total=302,
    )
    assert links["page"] is None
    assert links["total_pages"] is None
    assert "prev" in links  # offset > 0
    assert "next" not in links  # nothing past the end


def test_links_keep_page_counters_on_real_page() -> None:
    """Within total → page + total_pages reflect a real position."""
    links = _build_pagination_links(
        "/path",
        limit=100,
        offset=200,
        total=302,
    )
    assert links["page"] == 3
    assert links["total_pages"] == 4


def test_links_prev_clamps_to_zero_on_partial_first_page() -> None:
    """Paging back from `offset < limit` must land at offset=0, not a
    negative offset."""
    links = _build_pagination_links(
        "/path",
        limit=50,
        offset=20,
        total=100,
    )
    assert "offset=0" in links["prev"]


# --- dump_sql_datastore ----------------------------------------------------


def test_dump_sql_service_rejects_disallowed_functions() -> None:
    """The same allow-list gate as `search_sql_datastore` runs before
    any engine work in download mode."""
    with pytest.raises(ValidationError, match="pg_read_file"):
        asyncio.run(
            dump_sql_datastore(
                _ctx(),
                {
                    "sql": "SELECT pg_read_file('/x') LIMIT 1",
                    "fmt": "csv",
                    "resource_ids": [],
                    "function_names": ["pg_read_file"],
                },
            )
        )


def test_dump_sql_service_forwards_args_and_returns_urls() -> None:
    """No LIMIT clamp, no reshaping — the service forwards the parsed
    SQL facts to the engine and returns its signed URLs as-is."""
    captured: dict[str, Any] = {}

    async def fake(
        self: BigQueryBackend,
        sql: str,
        fmt: str,
        *,
        resource_ids: list[str],
        function_names: list[str],
        filename_prefix: str | None = None,
    ) -> list[str]:
        captured.update(
            sql=sql,
            fmt=fmt,
            resource_ids=resource_ids,
            function_names=function_names,
            filename_prefix=filename_prefix,
        )
        return ["https://signed/1"]

    with patch.object(BigQueryBackend, "dump_sql", fake):
        urls = asyncio.run(
            dump_sql_datastore(
                _ctx(),
                {
                    "sql": "SELECT * FROM r1 LIMIT 50000",
                    "fmt": "ndjson",
                    "resource_ids": ["r1"],
                    "function_names": ["count"],
                    "filename_prefix": "Flows_filtered",
                },
            )
        )

    assert urls == ["https://signed/1"]
    assert captured == {
        "sql": "SELECT * FROM r1 LIMIT 50000",
        "fmt": "ndjson",
        "resource_ids": ["r1"],
        "function_names": ["count"],
        "filename_prefix": "Flows_filtered",
    }


# ── info_datastore: CKAN schema override ───────────────────────────────────
#
# Under AUTH_TYPE=ckan the authorized resource record's `schema` wins over
# the engine's stored copy. `meta.primary_key` has to follow the same
# descriptor — otherwise the response advertises CKAN's columns beside the
# engine's key.

_ENGINE_SCHEMA: dict[str, Any] = {
    "fields": [{"name": "auction_id", "type": "integer"}],
    "primaryKey": ["auction_id"],
}
_CKAN_SCHEMA: dict[str, Any] = {
    "fields": [
        {"name": "auction_id", "type": "integer", "title": "Auction ID"},
        {"name": "product_code", "type": "string"},
    ],
    "primaryKey": ["auction_id", "product_code"],
}


def _info(
    *,
    auth_type: str,
    resource: dict[str, Any] | None,
    engine_schema: dict[str, Any] | None = None,
    engine_meta: dict[str, Any] | None = None,
) -> Any:
    ctx = SimpleNamespace(config=Config(AUTH_TYPE=auth_type, CKAN_URL="http://ckan.test"))
    result = InfoResult(
        schema=engine_schema if engine_schema is not None else _ENGINE_SCHEMA,
        meta=engine_meta
        if engine_meta is not None
        else {"resource_id": "res-1", "total_records": 7, "primary_key": ["auction_id"]},
    )

    def fake(self: BigQueryBackend, resource_id: str) -> InfoResult:
        return result

    data_dict: dict[str, Any] = {"resource_id": "res-1"}
    if resource is not None:
        data_dict["resource"] = resource
    with patch.object(BigQueryBackend, "info", fake):
        return asyncio.run(info_datastore(ctx, data_dict))


def _user_fields(schema: dict[str, Any]) -> list[dict[str, Any]]:
    return [f for f in schema["fields"] if f["name"] not in ("_id", "_updated_at")]


def test_enrich_schema_uses_default_dictionary_for_system_columns() -> None:
    """A CKAN schema that lists `_id` with blank properties must not
    blank out the service's dictionary on search responses."""
    engine = {"fields": [{"name": "_id", "type": "integer"}]}
    resource = {"schema": {"fields": [{"name": "_id", "title": "", "type": "integer"}]}}

    out = enrich_schema(engine, resource)

    assert out["fields"][0]["title"] == "Record Identifier"


def test_info_adds_system_columns_around_the_user_fields() -> None:
    """`_id` first, `_updated_at` last, on both `schema` and `fields`,
    carrying the same docs `datastore_search` attaches to them."""
    out = _info(auth_type="ckan", resource={"schema": _CKAN_SCHEMA})

    names = [f["name"] for f in out.schema["fields"]]
    assert names == ["_id", "auction_id", "product_code", "_updated_at"]
    assert out.schema["fields"][0]["type"] == "integer"
    assert out.schema["fields"][0]["title"] == "Record Identifier"
    assert out.schema["fields"][-1]["type"] == "datetime"
    assert out.fields[0]["info"]["title"] == "Record Identifier"
    assert out.fields[-1]["info"]["title"] == "Last Updated Timestamp"
    # The caller's schema dict is not mutated.
    assert [f["name"] for f in _CKAN_SCHEMA["fields"]] == ["auction_id", "product_code"]


def test_info_ckan_schema_overrides_fields_and_primary_key() -> None:
    """CKAN's schema wins → `schema`, `fields`, and `meta.primary_key`
    all describe the same descriptor."""
    out = _info(auth_type="ckan", resource={"schema": _CKAN_SCHEMA})

    assert _user_fields(out.schema) == _CKAN_SCHEMA["fields"]
    assert [f["id"] for f in out.fields] == ["_id", "auction_id", "product_code", "_updated_at"]
    assert out.meta["primary_key"] == ["auction_id", "product_code"]
    # Untouched engine metadata survives the override.
    assert out.meta["total_records"] == 7


def test_info_ckan_schema_without_primary_key_clears_engine_key() -> None:
    """A CKAN schema that declares no `primaryKey` means the resource has
    none — the engine's stale key must not leak through."""
    out = _info(
        auth_type="ckan",
        resource={"schema": {"fields": [{"name": "auction_id", "type": "integer"}]}},
    )

    assert out.meta["primary_key"] == []


def test_info_falls_back_to_engine_schema_when_ckan_has_none() -> None:
    """No `schema` on the CKAN record → engine schema + engine key."""
    out = _info(auth_type="ckan", resource={"id": "res-1"})

    assert _user_fields(out.schema) == _ENGINE_SCHEMA["fields"]
    assert out.meta["primary_key"] == ["auction_id"]


def test_info_non_ckan_auth_ignores_resource_schema() -> None:
    """Under JWT / anonymous the engine is the only source of truth."""
    out = _info(auth_type="anonymous", resource={"schema": _CKAN_SCHEMA})

    assert _user_fields(out.schema) == _ENGINE_SCHEMA["fields"]
    assert out.meta["primary_key"] == ["auction_id"]


def test_info_engine_meta_without_primary_key_stays_absent() -> None:
    """Engines that don't report a key don't get one synthesised."""
    out = _info(
        auth_type="ckan",
        resource={"schema": _CKAN_SCHEMA},
        engine_meta={"resource_id": "res-1", "total_records": 7},
    )

    assert "primary_key" not in out.meta

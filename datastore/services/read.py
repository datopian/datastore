from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from datastore.core.constants import SYSTEM_FIELD_INFO
from datastore.core.exceptions import ValidationError
from datastore.infrastructure.engines import get_datastore_engine
from datastore.infrastructure.engines.registry import get_allowed_sql_functions
from datastore.schemas.responses import DatastoreInfoResponse
from datastore.schemas.validators import (
    frictionless_schema_to_fields,
    rewrite_sql_offset,
    to_csv_list,
    to_json_object,
    to_str_or_json_object,
)
from datastore.services.sql_labels import rename_generic_sql_labels
from datastore.services.streaming import (
    stream_csv,
    stream_lists,
    stream_objects,
    stream_tsv,
)

if TYPE_CHECKING:
    from datastore.api.context import RequestContext


_WRITERS = {
    "csv": stream_csv,
    "tsv": stream_tsv,
    "lists": stream_lists,
    "objects": stream_objects,
}


async def search_datastore(
    context: RequestContext,
    data_dict: dict[str, Any],
    *,
    request_url: str,
    warnings: list[str] | None = None,
) -> Iterator[bytes]:
    """Run the search and return a lazy `bytes` iterator over the JSON
    response body.

    All four `records_format` writers emit the same CKAN envelope and
    Content-Type (`application/json`); only the shape of `records` inside
    differs, so the endpoint hardcodes the media type and just wraps the
    returned iterator in a `StreamingResponse`.

    `data_dict` is the auth result merged with `params.model_dump()`, so
    every schema field is present with its default. `request_url` is
    passed in as a string because services can't import Starlette — we
    parse it with `urllib.parse` to build the relative `_links`.

    The returned iterator pulls rows from the engine one at a time;
    peak memory ≈ 1 row regardless of result size.
    """
    max_limit = context.config.SEARCH_RESULT_ROWS_MAX
    if data_dict["limit"] > max_limit:
        raise ValidationError(
            f"limit greater than {max_limit} is not allowed; "
            "paginate with `offset` to fetch more rows",
            fields={"limit": [f"must be <= {max_limit}"]},
        )

    engine = get_datastore_engine(context, mode="ro")
    # Off the event loop — `engine.search` submits the BigQuery query
    # and fetches the first page. The streaming writer below is a sync
    # generator that Starlette runs in its threadpool, so subsequent
    # page fetches also happen off the loop.
    result = await asyncio.to_thread(
        engine.search,
        resource_id=data_dict["resource_id"],
        filters=to_json_object(data_dict["filters"]),
        q=to_str_or_json_object(data_dict["q"]),
        fields=to_csv_list(data_dict["fields"]),
        distinct=data_dict["distinct"],
        plain=data_dict["plain"],
        language=data_dict["language"],
        limit=data_dict["limit"],
        offset=data_dict["offset"],
        sort=data_dict["sort"],
        include_total=data_dict["include_total"],
    )

    schema = enrich_schema(result.schema, data_dict.get("resource"))
    fields, _ = frictionless_schema_to_fields(schema)

    envelope_kwargs = dict(
        help_url=request_url,
        resource_id=data_dict["resource_id"],
        schema=schema,
        fields=fields,
        records=result.records,
        limit=data_dict["limit"],
        offset=data_dict["offset"],
        total=result.total,
        include_total=data_dict["include_total"],
        links=_build_pagination_links(
            request_url,
            limit=data_dict["limit"],
            offset=data_dict["offset"],
            total=result.total,
        ),
        warnings=warnings,
    )

    return _WRITERS[data_dict["records_format"]](**envelope_kwargs)


async def search_sql_datastore(
    context: RequestContext,
    data_dict: dict[str, Any],
    *,
    request_url: str,
    warnings: list[str] | None = None,
) -> Iterator[bytes]:
    """Run a vetted SELECT and stream the result.

    `data_dict` carries `sql` + `function_names` + the `limit` /
    `offset` parsed out of the SQL itself (LIMIT is required by the
    request schema; OFFSET defaults to 0). The service:

      - rejects function calls outside the engine's allow-list,
      - clamps LIMIT against `Config.SEARCH_RESULT_ROWS_MAX`,
      - dispatches to the read-only engine (mode="ro" — RO credentials
        are the load-bearing safety),
      - builds CKAN-style pagination links by rewriting the SQL's
        OFFSET so callers can follow `_links.next` / `prev` without
        re-editing their SQL.
    """
    _ensure_allowed_sql_functions(context, data_dict.get("function_names", []))

    limit = data_dict["limit"]
    offset = data_dict["offset"]
    max_limit = context.config.SEARCH_RESULT_ROWS_MAX
    if limit > max_limit:
        raise ValidationError(
            f"LIMIT greater than {max_limit} is not allowed; "
            "paginate with OFFSET to fetch more rows",
            fields={"sql": [f"LIMIT must be <= {max_limit}"]},
        )

    engine = get_datastore_engine(context, mode="ro")
    # Off the event loop — submitting the query + fetching the first
    # page blocks; streaming writer below picks up the rest in threadpool.
    result = await asyncio.to_thread(
        engine.search_sql,
        sql=data_dict["sql"],
        limit=limit,
    )
    schema = enrich_schema(result.schema, data_dict.get("resources"))
    # BigQuery labels unaliased aggregates `f0_`, `f1_`, …; CKAN clients
    # expect `count` / `sum` / `avg` / `min` / `max` for the same SQL, so
    # the rename runs on both the Frictionless `schema.fields` (key=name)
    # and the legacy-shaped `fields` sibling (key=id).
    schema = {
        **schema,
        "fields": rename_generic_sql_labels(
            schema.get("fields") or [], data_dict["sql"], key="name"
        ),
    }
    fields, _ = frictionless_schema_to_fields(schema)

    return stream_objects(
        help_url=request_url,
        resource_id="",
        schema=schema,
        fields=fields,
        records=result.records,
        limit=limit,
        offset=offset,
        total=result.total,
        include_total=result.total is not None,
        links=_build_sql_pagination_links(
            request_url,
            sql=data_dict["sql"],
            limit=limit,
            offset=offset,
            total=result.total,
        ),
        # Echo the original SQL on the response so callers can confirm
        # what actually ran (especially after `_links.next` rewrites
        # the OFFSET on follow-up requests).
        sql=data_dict["sql"],
        warnings=warnings,
    )


async def dump_sql_datastore(context: RequestContext, data_dict: dict[str, Any]) -> list[str]:
    """Export a vetted SELECT's result via the engine; return signed URLs.

    The download-mode sibling of `search_sql_datastore`: same function
    allow-list gate, but **no LIMIT clamp** — the result lands in GCS as
    a file, not in a streamed JSON envelope, so a LIMIT in the SQL is
    honored as written and its absence means the full result set.

    Dispatches on the read-only engine; the EXPORT-side elevation to rw
    credentials is engine-internal (BigQuery writes shards under the rw
    identity).
    """
    _ensure_allowed_sql_functions(context, data_dict.get("function_names", []))
    engine = get_datastore_engine(context, mode="ro")
    # `dump_sql` is a native coroutine (its blocking calls are offloaded
    # internally) — await it directly, no `to_thread`.
    return await engine.dump_sql(
        data_dict["sql"],
        data_dict["fmt"],
        resource_ids=data_dict["resource_ids"],
        function_names=data_dict["function_names"],
        filename_prefix=data_dict.get("filename_prefix"),
    )


def enrich_schema(
    table_schema: dict[str, Any],
    resources: dict[str, Any] | list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Overlay publisher + system-column metadata onto the engine schema.
    Publisher wins on everything except `type`/`format`. `_id` and
    `_updated_at` always get the service-provided docs. On name
    collisions across multiple resources, first-match wins (FROM order).
    """
    if isinstance(resources, dict):
        resources = [resources]
    sources: dict[str, dict[str, Any]] = {}
    for resource in resources or ():
        for src in (resource.get("schema") or {}).get("fields") or ():
            name = src.get("name")
            if name:
                sources.setdefault(name, src)
    # System columns always carry the service's own dictionary — a CKAN
    # schema may list them too, typically with every property blank.
    sources.update(SYSTEM_FIELD_INFO)

    merged_fields: list[dict[str, Any]] = []
    for field in table_schema.get("fields") or ():
        src = sources.get(field.get("name"))
        if src is None:
            merged_fields.append(field)
            continue
        merged_fields.append({**src, **{k: field[k] for k in ("type", "format") if k in field}})
    return {**table_schema, "fields": merged_fields}


_SYSTEM_FIELD_TYPES = {"_id": "integer", "_updated_at": "datetime"}


def with_system_fields(schema: dict[str, Any], *, include_updated_at: bool) -> dict[str, Any]:
    """`schema` with the engine-managed columns listed where reads put
    them: `_id` first, `_updated_at` (when the engine adds it) last.
    """
    fields = [f for f in schema.get("fields") or () if isinstance(f, dict)]
    user = [f for f in fields if f.get("name") not in SYSTEM_FIELD_INFO]
    if not user:
        return schema

    def system(name: str) -> dict[str, Any]:
        # Always the service's own dictionary: an entry the schema already
        # carries for a system column (often a bare `{name, type}`) is dropped.
        return {**SYSTEM_FIELD_INFO[name], "type": _SYSTEM_FIELD_TYPES[name]}

    tail = [system("_updated_at")] if include_updated_at else []
    return {**schema, "fields": [system("_id"), *user, *tail]}


def _ensure_allowed_sql_functions(
    context: RequestContext,
    function_names: list[str],
) -> None:
    """Reject SQL that calls functions outside the engine's allow-list.

    Shared by `search_sql_datastore` and `dump_sql_datastore` so both
    entry points enforce the identical gate.
    """
    allowed = get_allowed_sql_functions(
        context.config.DATASTORE_ENGINE,
        override_path=context.config.SQL_FUNCTIONS_ALLOW_FILE,
    )
    disallowed = sorted(set(function_names) - allowed)
    if disallowed:
        raise ValidationError(
            f"sql uses disallowed function(s): {', '.join(disallowed)}",
            fields={"sql": [f"disallowed: {', '.join(disallowed)}"]},
        )


async def info_datastore(
    context: RequestContext, data_dict: dict[str, Any]
) -> DatastoreInfoResponse.Result:
    """Look up table metadata for a single `resource_id`.

    Endpoint authorizes the caller first (same gate as `search`). This
    service just asks the read-only engine for its `InfoResult` and
    re-shapes it as the response's typed `Result`. No streaming —
    `info` responses are small enough for the standard `_success_response`
    path.
    """
    engine = get_datastore_engine(context, mode="ro")
    result = await asyncio.to_thread(
        engine.info,
        resource_id=data_dict["resource_id"],
    )

    schema = result.schema
    meta = result.meta
    if context.config.AUTH_TYPE == "ckan":
        ckan_schema = (data_dict.get("resource") or {}).get("schema")
        if ckan_schema:
            schema = ckan_schema
    schema = with_system_fields(schema, include_updated_at=context.config.INCLUDE_UPDATED_AT)
    fields, primary_key = frictionless_schema_to_fields(schema)

    if "primary_key" in meta and primary_key != meta["primary_key"]:
        meta = {**meta, "primary_key": primary_key}
    return DatastoreInfoResponse.Result(
        meta=meta,
        schema=schema,
        fields=fields,
    )


def _build_pagination_links(
    url: str,
    *,
    limit: int,
    offset: int,
    total: int | None = None,
) -> dict[str, Any]:
    """CKAN-style pagination links + page counters.

    URL keys:
      - ``start`` — always emitted, with ``offset`` stripped (defaults to 0).
      - ``prev``  — only when a previous page exists (``offset > 0``);
        lands at ``max(0, offset - limit)`` so paging back from a partial
        first page clamps to 0 rather than going negative.
      - ``next``  — only when a next page exists (``total`` known and
        ``offset + limit < total``). When ``total`` is None (caller
        didn't ask for `include_total`, or this is a raw-SQL call) we
        can't tell, so ``next`` is omitted; the client detects end-of-
        data via an empty `records` array.

    Counter keys (added alongside the URL keys, 1-indexed):
      - ``page_size``   — rows per page = ``limit``; emitted whenever
        ``limit > 0`` (a UI can always render it, even on empty pages).
      - ``page``        — current page = ``offset // limit + 1``, or
        ``null`` when the current page has no rows (empty resource or
        ``offset >= total``). Reporting ``page=5 / total_pages=4``
        would be incoherent, so we emit explicit `null` instead — UI
        can distinguish "no current page" from "field missing".
      - ``total_pages`` — ``ceil(total / limit)``, or ``null`` in the
        same no-rows case. Omitted entirely when ``total`` is unknown
        (``include_total=False``) so we don't fabricate a count.

    All non-`offset` query params ride along on every emitted URL.

    Scheme + host are preserved from the input URL when present, so
    `http://host/path?x=1` produces `http://host/path?...` links and
    a bare `/path?x=1` produces bare-path links. `urllib.parse` is
    used instead of Starlette's `URL` helpers because services don't
    import Starlette (CLAUDE.md §3 layer rule).
    """
    parsed = urlparse(url)
    pairs = parse_qsl(parsed.query, keep_blank_values=True)
    base_pairs = [(k, v) for k, v in pairs if k != "offset"]

    def _qs(pairs: list[tuple[str, str]]) -> str:
        return urlunparse(
            (
                parsed.scheme,
                parsed.netloc,
                parsed.path,
                "",
                urlencode(pairs),
                "",
            )
        )

    out: dict[str, Any] = {"start": _qs(base_pairs)}
    if offset > 0:
        prev_offset = max(0, offset - limit)
        out["prev"] = _qs(base_pairs + [("offset", str(prev_offset))])
    has_next = limit > 0 and total is not None and offset + limit < total
    if has_next:
        out["next"] = _qs(base_pairs + [("offset", str(offset + limit))])
    if limit > 0:
        out["page_size"] = limit
    # `total is None` → unknown, assume there might be rows → real ints.
    # Empty resource / past-end → emit explicit `null` so clients can
    # distinguish "no current page exists" from "field forgotten".
    has_rows_on_page = total is None or (total > 0 and offset < total)
    if limit > 0:
        if has_rows_on_page:
            out["page"] = offset // limit + 1
            if total is not None:
                out["total_pages"] = (total + limit - 1) // limit  # ceil div
        elif total is not None:
            out["page"] = None
            out["total_pages"] = None
    return out


def _build_sql_pagination_links(
    url: str,
    *,
    sql: str,
    limit: int,
    offset: int,
    total: int | None,
) -> dict[str, Any]:
    """Pagination links for `datastore_search_sql`.

    Same presence rules as `_build_pagination_links`, but the LIMIT /
    OFFSET live inside the user's SQL — so we can't just bump the
    `offset` query param. Each emitted URL carries a rewritten copy
    of `sql` with a new OFFSET literal (LIMIT is preserved exactly).
    """
    parsed = urlparse(url)
    base_pairs = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k != "sql"]

    def _link_for(target_offset: int) -> str:
        new_sql = rewrite_sql_offset(sql, target_offset)
        pairs = base_pairs + [("sql", new_sql)]
        return urlunparse(
            (
                parsed.scheme,
                parsed.netloc,
                parsed.path,
                "",
                urlencode(pairs),
                "",
            )
        )

    out: dict[str, Any] = {"start": _link_for(0)}
    if offset > 0:
        out["prev"] = _link_for(max(0, offset - limit))
    has_next = limit > 0 and total is not None and offset + limit < total
    if has_next:
        out["next"] = _link_for(offset + limit)
    if limit > 0:
        out["page_size"] = limit
    has_rows_on_page = total is None or (total > 0 and offset < total)
    if limit > 0:
        if has_rows_on_page:
            out["page"] = offset // limit + 1
            if total is not None:
                out["total_pages"] = (total + limit - 1) // limit
        elif total is not None:
            out["page"] = None
            out["total_pages"] = None
    return out

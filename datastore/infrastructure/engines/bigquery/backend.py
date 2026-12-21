"""BigQuery backend.

Public surface is `BigQueryBackend` — the `DatastoreBackend` ABC.
File layout (top to bottom):

  1. Lifecycle (`__init__`, `initialize`).
  2. Low-level client wrappers (`_data_table_ref`, `_run_query`) —
     every BigQuery call is routed through `_run_query` so transport /
     SQL errors surface as `ServerError` with `resource_id` + operation
     name baked in, never as raw `google.api_core` exceptions.
  3. Write helpers — `_build_dml` (builder SQL; ValueError → 400) and
     `_write_rows` (run a `@rows` write; BQ errors → 400). The DDL /
     DML helpers (`_create_table_sql`, `_alter_data_table`,
     `_insert_records` / `_merge_records` / `_update_records`) and the
     create branches (`_apply_new_resource` / `_apply_existing_resource`)
     build on those two.
  4. CKAN action methods (`create`, `upsert`, `search`, `search_sql`,
     `delete`, `info`, `get_columns`, `healthcheck`).

Downloads (`dump` / `dump_sql` — the cache → export → compose → sign
pipeline) live in [export.py](export.py); the methods here are one-line
delegates into that module.
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any

from datastore.core.config import Config
from datastore.core.exceptions import (
    APIError,
    NotFoundError,
    ServerError,
    ValidationError,
)
from datastore.infrastructure.engines.base import (
    DatastoreBackend,
    InfoResult,
    SearchResult,
    WriteResult,
)
from datastore.infrastructure.engines.bigquery import chunked_write
from datastore.infrastructure.engines.bigquery import export as bq_export
from datastore.infrastructure.engines.bigquery.lib import (
    PK_CONFLICT_SENTINEL,
    SYSTEM_COLUMN_NAMES,
    alter_clauses,
    column_defs,
    default_order_by,
    delete_sql,
    drop_columns_sql,
    insert_guarded_sql,
    insert_sql,
    legacy_geo_columns,
    merge_column_types,
    merge_sql,
    normalize_pk,
    qualify_table_refs,
    referenced_table_names,
    reject_unsupported_type_changes,
    schema_diff,
    set_table_options_sql,
    storage_schema,
    strip_limit_offset,
    table_options_clause,
    table_to_schema,
    unfiltered_table_name,
    unserialisable_numbers_as_text,
    update_sql,
)

log = logging.getLogger(__name__)


# BigQuery reasons that mean "the caller sent something bad" rather than
# "we are broken": an unknown column, a filter value that will not parse
# as the column's type. Those are 400s.
_CLIENT_ERROR_REASONS = frozenset({"invalidQuery", "invalid", "notFound"})

_CLIENT_ERROR_MESSAGE = (
    "the query could not be executed; check column names, filter values "
    "and types against the resource schema"
)


def _bq_error_reason(e: Exception) -> str:
    """Pull BigQuery's machine-readable `reason`.

    `google.api_core` exposes it inside the `errors` list, *not* as an
    attribute - `BadRequest.reason` is `None`. Reading the attribute
    alone silently classifies every error as a server fault.
    """
    for err in getattr(e, "errors", None) or ():
        if isinstance(err, dict) and err.get("reason"):
            return str(err["reason"])
    return ""


# BigQuery's wording for a query that references a dropped / never
# created table: "Not found: Table proj:dataset.<table> was not found in
# location EU". The captured group is the bare table name, i.e. the CKAN
# resource_id.
_TABLE_NOT_FOUND_RE = re.compile(r"Not found: Table [^\s:]+:[^\s.]+\.([^\s]+) was not found")


def _missing_table(e: Exception) -> str | None:
    """Return the resource_id of the missing table, or `None`."""
    if _bq_error_reason(e) != "notFound":
        return None
    match = _TABLE_NOT_FOUND_RE.search(str(e))
    return match.group(1).strip("`") if match else None


def _classify_bq_error(e: Exception, op: str, resource_id: str | None = None) -> APIError:
    """Map a BigQuery exception to the right side of the 4xx/5xx line.

    A query against a table that does not exist (e.g. `datastore_delete`
    dropped it) is a `NotFoundError` naming the resource, matching
    `datastore_search` / `datastore_info`. Other caller mistakes become
    `ValidationError`; everything else stays `ServerError`. Either way
    the upstream text - engine name, region, job id - rides in
    `detail`, which is logged and never serialised.
    """
    where = f" for resource {resource_id!r}" if resource_id else ""
    detail = f"BigQuery {op} failed{where}: {e}"
    missing = _missing_table(e)
    if missing:
        return NotFoundError(f"resource {missing!r} not found.", detail=detail)
    if _bq_error_reason(e) in _CLIENT_ERROR_REASONS:
        return ValidationError(_CLIENT_ERROR_MESSAGE, detail=detail)
    return ServerError("internal error", detail=detail)


_HEALTHCHECK_TTL_SECONDS = 15.0
_HEALTHCHECK_TIMEOUT_SECONDS = 5.0


class BigQueryBackend(DatastoreBackend):
    # ----- lifecycle ------------------------------------------------------

    def __init__(
        self,
        *,
        context: Any = None,
        config: Config | None = None,
        mode: str = "rw",
    ) -> None:
        self.mode = mode
        self.context = context
        self.config = config
        self.client: Any = None
        self._health: tuple[float, bool] | None = None
        # In-flight fire-and-forget cleanup tasks (compose part deletion,
        # revision GC) — tracked so tests can await them deterministically.
        self._cleanup_tasks: set[Any] = set()
        # resource_id → columns that are not physically GEOGRAPHY,
        # refreshed by every `_read_schema`. Lets the SQL builders keep
        # treating `geopoint` / `geojson` columns of pre-GEOGRAPHY tables
        # as the STRING / JSON they are (see `_storage_schema`).
        self._legacy_geo: dict[str, frozenset[str]] = {}

    def initialize(self) -> None:
        """Build the BigQuery client when project + dataset are configured.

        Missing config logs a warning and leaves `client=None` so the
        app still boots — `/ready` returns 503 until configured.
        """
        if self.config is None or not self.config.BIGQUERY_PROJECT.strip():
            log.warning(
                "BigQueryBackend: BIGQUERY_PROJECT unset (mode=%s); client "
                "not built — /ready will return 503 until configured.",
                self.mode,
            )
            return
        if not self.config.BIGQUERY_DATASET.strip():
            log.warning(
                "BigQueryBackend: BIGQUERY_DATASET unset (mode=%s); client "
                "not built — /ready will return 503 until configured.",
                self.mode,
            )
            return
        from datastore.infrastructure.engines.bigquery.client import build_client

        self.client = build_client(self.config, self.mode)
        log.info(
            "BigQuery client initialised: project=%s mode=%s",
            self.config.BIGQUERY_PROJECT,
            self.mode,
        )

    def _read_schema(self, resource_id: str) -> dict | None:
        """Return Frictionless schema for `resource_id`, or `None` when absent.

        Uses `tables.get` (REST, no query job, ~200ms). Wraps
        non-`NotFound` errors as `ServerError`. Caller must ensure
        `self.client` is set.
        """
        from google.api_core.exceptions import NotFound

        ref = f"{self.config.BIGQUERY_PROJECT}.{self.config.BIGQUERY_DATASET}.{resource_id}"
        try:
            table = self.client.get_table(ref)
        except NotFound:
            self._legacy_geo.pop(resource_id, None)
            return None
        except Exception as e:
            raise ServerError(
                "internal error",
                detail=f"BigQuery tables.get failed for resource {resource_id!r}: {e}",
            ) from e
        self._legacy_geo[resource_id] = legacy_geo_columns(table)
        return table_to_schema(table)

    def _storage_schema(self, resource_id: str, schema: dict[str, Any]) -> dict[str, Any]:
        """`schema` as the SQL builders must see it: geo fields whose
        column predates GEOGRAPHY are retyped to their physical storage.
        Internal only — never return this to a client."""
        return storage_schema(schema, self._legacy_geo.get(resource_id, frozenset()))

    # ----- table refs + low-level client wrappers ------------------------

    @property
    def _include_updated_at(self) -> bool:
        """Read the `_updated_at` system-column toggle from config.

        Defaults to `True` when no config is attached (test scaffolds
        that build the backend directly without `initialize()`).
        """
        return getattr(self.config, "INCLUDE_UPDATED_AT", True)

    def _data_table_ref(self, resource_id: str) -> str:
        """Backtick-quoted `project.dataset.<resource_id>` for SQL.

        Backticks make resource_ids with hyphens (CKAN UUIDs) parse
        without further escaping.
        """
        return f"`{self.config.BIGQUERY_PROJECT}.{self.config.BIGQUERY_DATASET}.{resource_id}`"

    def _read_job_config(self, params: list | None = None) -> Any:
        """QueryJobConfig for SELECT paths — honours `BIGQUERY_USE_QUERY_CACHE`.

        BQ's 24h results cache makes identical SELECTs free + fast on
        hit. Writes don't go through this; BQ's cache only applies to
        SELECT anyway.
        """
        from google.cloud import bigquery

        return bigquery.QueryJobConfig(
            query_parameters=params or [],
            use_query_cache=getattr(
                self.config,
                "BIGQUERY_USE_QUERY_CACHE",
                True,
            ),
        )

    def _run_query(
        self,
        sql: str,
        *,
        op: str,
        resource_id: str,
        job_config: Any = None,
    ) -> Any:
        """Submit `sql`, wait for completion, return the QueryJob.

        Wraps any `client.query` exception as `ServerError` carrying
        `op` + `resource_id`. Returning the job lets callers grab
        rows (`job.result()`) or DML counts (`num_dml_affected_rows`).
        """
        try:
            job = self.client.query(sql, job_config=job_config)
            job.result()
            return job
        except Exception as e:
            raise ServerError(
                "internal error",
                detail=f"BigQuery {op} failed for resource {resource_id!r}: {e}",
            ) from e

    # ----- create helpers (DDL + records + branch orchestration) --------
    def _create_table_sql(self, resource_id: str, schema: dict) -> str | None:
        """Render the `CREATE TABLE … OPTIONS(...)` DDL."""
        cols = column_defs(schema, include_updated_at=self._include_updated_at)
        if not cols:
            log.warning(
                "BigQueryBackend.create: schema for %r has no fields; skipping CREATE TABLE.",
                resource_id,
            )
            return None
        return (
            f"CREATE TABLE {self._data_table_ref(resource_id)} "
            f"({', '.join(cols)}){table_options_clause(schema)}"
        )

    def _refresh_table_options(self, resource_id: str, schema: dict) -> None:
        """Issue `ALTER TABLE … SET OPTIONS(...)` to rewrite the
        table-level metadata block.
        """
        sql = set_table_options_sql(
            self._data_table_ref(resource_id),
            schema,
        )
        self._run_query(
            sql,
            op="ALTER TABLE SET OPTIONS",
            resource_id=resource_id,
        )

    def _alter_data_table(self, resource_id: str, old_schema: dict, new_schema: dict) -> None:
        """Apply the schema diff as DDL.

        Added columns → `ADD COLUMN IF NOT EXISTS`. Widened types →
        `ALTER COLUMN SET DATA TYPE` (unsupported widenings raise
        `ConflictError` before any DDL runs). Removed columns are
        logged and kept (dropping would lose user data).

        Always follows up with `SET OPTIONS` to refresh the
        table-level metadata, even when no column actions ran.
        """
        added, type_changes, removed = schema_diff(old_schema, new_schema)
        reject_unsupported_type_changes(type_changes)

        if removed:
            log.info(
                "BigQueryBackend.alter: columns %s dropped from schema "
                "for %r — keeping BigQuery columns to preserve rows.",
                removed,
                resource_id,
            )

        clauses = alter_clauses(added, type_changes, new_schema)
        if clauses:
            sql = f"ALTER TABLE {self._data_table_ref(resource_id)} {', '.join(clauses)}"
            self._run_query(sql, op="ALTER TABLE", resource_id=resource_id)
            log.info(
                "BigQuery table altered: %s (added=%s, type_changes=%s)",
                resource_id,
                added,
                type_changes,
            )

        # Refresh the table-level metadata even when no column actions
        # ran — `primaryKey` or the per-column type hints may have
        # changed without a column add/alter (e.g. user re-declares
        # `primaryKey` on the same column set).
        self._refresh_table_options(resource_id, new_schema)

    def _rows_job_config(self, records: list) -> Any:
        """`QueryJobConfig` carrying `@rows` as a JSON-array string param."""
        import orjson
        from google.cloud import bigquery

        return bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "rows",
                    "STRING",
                    orjson.dumps(records).decode("utf-8"),
                ),
            ]
        )

    def _build_dml(self, builder: Any, resource_id: str, schema: dict) -> str:
        """Render a DML builder's SQL, surfacing its `ValueError` as 400."""
        schema = self._storage_schema(resource_id, schema)
        try:
            return builder(
                self._data_table_ref(resource_id),
                schema,
                include_updated_at=self._include_updated_at,
            )
        except ValueError as e:
            raise ValidationError(str(e)) from e

    def _write_rows(
        self, resource_id: str, sql: str, *, op: str, action: str, records: list
    ) -> Any:
        """Run a `@rows`-parameterised write; map BQ write errors to 400s.

        `MAX(_id)` and `CURRENT_TIMESTAMP()` are inlined in the SQL, so
        each write is a single round-trip. Returns the job for callers
        that need `num_dml_affected_rows`.
        """
        # Records too big for one request go in chunks inside a transaction.
        try:
            chunked = chunked_write.write_if_oversized(
                self, resource_id, sql, op=op, records=records
            )
        except ServerError as e:
            raise _translate_bigquery_error(e, resource_id, action) from e
        if chunked is not None:
            return chunked

        try:
            job = self._run_query(
                sql,
                op=op,
                resource_id=resource_id,
                job_config=self._rows_job_config(records),
            )
        except ServerError as e:
            raise _translate_bigquery_error(e, resource_id, action) from e
        log.info("BigQuery %s: %s (%d row(s))", op, resource_id, len(records))
        return job

    def _insert_records(self, resource_id: str, schema: dict, records: list) -> None:
        """DML `INSERT` for `records` (empty → no-op).

        When the resource declares a `primaryKey`, the INSERT is wrapped
        in a single guarded script (`insert_guarded_sql`) that rejects
        the whole batch with `ValidationError` — nothing written — if any
        row would duplicate a key (against an existing table row or
        another row in the same batch). BigQuery doesn't enforce keys, so
        a plain INSERT would silently duplicate them; the guard runs the
        conflict check and the INSERT in *one* job, so the `@rows` batch
        is serialised + uploaded only once. PK-less resources keep the
        plain INSERT.
        """
        if not records:
            return
        # PK declared → guarded script (conflict check + atomic INSERT in
        # one job). No PK → skip the check entirely; plain atomic INSERT.
        if normalize_pk(schema):
            builder = insert_guarded_sql
        else:
            builder = insert_sql
        sql = self._build_dml(builder, resource_id, schema)
        self._write_rows(
            resource_id,
            sql,
            op="INSERT",
            action="insert",
            records=records,
        )

    def _merge_records(self, resource_id: str, schema: dict, records: list) -> None:
        """`MERGE` keyed on `schema.primaryKey` (empty → no-op)."""
        if not records:
            return
        sql = self._build_dml(merge_sql, resource_id, schema)
        self._write_rows(
            resource_id,
            sql,
            op="MERGE",
            action="upsert",
            records=records,
        )

    def _update_records(self, resource_id: str, schema: dict, records: list) -> None:
        """DML `UPDATE` keyed on `schema.primaryKey` (empty → no-op).

        DML UPDATE silently no-ops on PK misses, so any unmatched row
        (affected < input count) is reported as `NotFoundError`.
        """
        if not records:
            return
        sql = self._build_dml(update_sql, resource_id, schema)
        job = self._write_rows(
            resource_id,
            sql,
            op="UPDATE",
            action="update",
            records=records,
        )
        affected = job.num_dml_affected_rows or 0
        if affected < len(records):
            missing = len(records) - affected
            raise NotFoundError(
                f"datastore_update: {missing} of {len(records)} row(s) "
                f"had no matching primary key in resource {resource_id!r}; "
                "use method='upsert' to insert missing rows"
            )

    def _apply_new_resource(self, resource_id: str, schema: dict, records: list) -> None:
        """First-time create: CREATE TABLE (+ INSERT) as one BQ script.

        Empty `records` collapses to a standalone CREATE.
        """
        create_sql = self._create_table_sql(resource_id, schema)
        if create_sql is None:
            return

        if not records:
            self._run_query(
                create_sql,
                op="CREATE TABLE",
                resource_id=resource_id,
            )
            log.info("BigQuery table created: %s", resource_id)
            return

        # DDL cannot run inside a transaction, so for records too big for
        # one request the table is created first.
        if chunked_write.is_oversized(self.config, records):
            self._run_query(create_sql, op="CREATE TABLE", resource_id=resource_id)
            log.info("BigQuery table created: %s", resource_id)
            self._insert_records(resource_id, schema, records)
            return

        # `;` joins the DDL + DML into one BigQuery script — one job
        # submission, shared `@rows`. The INSERT's `MAX(_id)` subquery
        # sees the just-created empty table, so `_id` starts at 1.
        # With a primaryKey, the guarded INSERT runs its conflict probe
        # against the just-created (empty) table — existing-row hits are
        # impossible, but intra-batch duplicate keys still RAISE before
        # any row lands.
        builder = insert_guarded_sql if normalize_pk(schema) else insert_sql
        script = f"{create_sql};\n{self._build_dml(builder, resource_id, schema)}"
        self._write_rows(
            resource_id,
            script,
            op="CREATE TABLE + INSERT",
            action="insert",
            records=records,
        )

    def _apply_existing_resource(
        self,
        resource_id: str,
        old_schema: dict,
        new_schema: dict,
        records: list,
    ) -> None:
        """Re-declare: ALTER (diff + refresh OPTIONS) then INSERT.

        ALTER first so the reader sees the new schema consistently
        even if INSERT fails.
        """
        self._alter_data_table(resource_id, old_schema, new_schema)
        self._insert_records(resource_id, new_schema, records)

    # ----- CKAN action methods -------------------------------------------
    def create(
        self,
        resource_id: str,
        schema: dict,
        records: list | None,
        include_total: bool,
    ) -> WriteResult:
        """Declare a resource, optionally seeding it with rows.

        Always reads existing schema first so column adds / type
        widens apply on re-declares — even when `records` is empty.
        Dispatches to `_apply_new_resource` (table absent) or
        `_apply_existing_resource` (table present). Placeholder mode
        (no client) is an echo.
        """
        if self.client is not None:
            existing = self._read_schema(resource_id)
            rows = unserialisable_numbers_as_text(schema, records or [])
            if existing is None:
                self._apply_new_resource(resource_id, schema, rows)
            else:
                self._apply_existing_resource(resource_id, existing, schema, rows)

        return {
            "schema": schema,
            "records": records,
            "include_total": include_total,
            "total": len(records or []) if include_total else None,
        }

    def upsert(
        self,
        resource_id: str,
        records: list,
        method: str,
        include_total: bool,
    ) -> WriteResult:
        """Insert / update / upsert records into an existing resource.

        `method="upsert"` → `MERGE` keyed on `schema.primaryKey`;
        `method="insert"` → DML INSERT; when a `primaryKey` is declared,
        a row that would duplicate a key (existing or in-batch) is
        rejected with `ValidationError`;
        `method="update"` → DML UPDATE (missing PK raises
        `NotFoundError`). Resource must already exist
        (`datastore_create` first). Placeholder mode is an echo.
        """
        if self.client is None:
            # Placeholder mode — echo (matches the create() pattern).
            return {
                "resource_id": resource_id,
                "records": records,
                "method": method,
                "include_total": include_total,
                "total": len(records or []),
            }

        schema = self._read_schema(resource_id)
        if schema is None:
            raise NotFoundError(f"resource {resource_id!r} not found.")

        rows = unserialisable_numbers_as_text(schema, records or [])
        if method == "insert":
            self._insert_records(resource_id, schema, rows)
        elif method == "upsert":
            self._merge_records(resource_id, schema, rows)
        elif method == "update":
            self._update_records(resource_id, schema, rows)
        else:
            raise ValidationError(
                f"unknown upsert method {method!r}; expected one of 'upsert', 'insert', 'update'"
            )

        return {
            "resource_id": resource_id,
            "records": records,
            "method": method,
            "include_total": include_total,
            "total": len(rows) if include_total else None,
        }

    def search(
        self,
        resource_id: str,
        filters: dict | None,
        q: str | dict | None,
        distinct: bool,
        plain: bool,
        language: str,
        limit: int,
        offset: int,
        fields: list | None,
        sort: str | None,
        include_total: bool,
    ) -> SearchResult:
        """Parameterised SELECT against the data table, returning a tuple iterator.

        Fires the data query and the (optional) count query in
        parallel — wall time ≈ max(both). Unfiltered totals come from
        free `INFORMATION_SCHEMA` metadata instead of COUNT(*).
        `plain` / `language` are accepted for CKAN compatibility but
        ignored (BQ's `SEARCH()` tokenises uniformly). Placeholder
        mode (no client) returns an empty result.
        """
        from datastore.infrastructure.engines.bigquery.search import (
            build_count,
            build_search,
            needs_count_query,
        )

        if self.client is None:
            # Placeholder mode (no GCP creds) — echo the requested
            # field shape so the unit suite can exercise the streaming
            # writer + envelope plumbing without a real backend.
            stub_schema = {
                "fields": [{"name": c, "type": "any"} for c in (fields or [])],
            }
            return SearchResult(
                schema=stub_schema,
                records=iter([]),
                total=0 if include_total else None,
                records_truncated=False,
            )

        schema = self._read_schema(resource_id)
        if schema is None:
            raise NotFoundError(f"resource {resource_id!r} not found.")

        declared = schema
        schema = self._storage_schema(resource_id, declared)
        try:
            sql, params, projected = build_search(
                table_ref=self._data_table_ref(resource_id),
                schema=schema,
                include_updated_at=self._include_updated_at,
                fields=fields,
                filters=filters,
                q=q,
                distinct=distinct,
                sort=sort,
                limit=limit,
                offset=offset,
            )
        except ValueError as e:
            raise ValidationError(str(e)) from e
        if schema is not declared:
            # Report the declared types, not the storage view's.
            by_name = {f.get("name"): f for f in declared.get("fields", [])}
            projected = {
                **projected,
                "fields": [by_name.get(f.get("name"), f) for f in projected["fields"]],
            }

        # Read-path configs use the query-results cache (see
        # _read_job_config). Identical search params hit a 24h cache
        # entry — free + fast on the second call.
        job_config = self._read_job_config(params=params)

        # Fire both jobs before waiting on either: BigQuery's
        # `client.query()` is non-blocking, so the count and the page
        # query run in parallel — wall time ≈ max(both).
        count_cfg = None
        count_sql = ""
        if include_total and needs_count_query(
            filters=filters,
            q=q,
            distinct=distinct,
        ):
            count_sql, count_params = build_count(
                table_ref=self._data_table_ref(resource_id),
                schema=schema,
                include_updated_at=self._include_updated_at,
                fields=fields,
                filters=filters,
                q=q,
                distinct=distinct,
            )
            count_cfg = self._read_job_config(params=count_params)

        # Submit both jobs before waiting on either, so the COUNT and the
        # page query run in parallel. The submits sit inside the try too —
        # submit-time failures (auth, quota, bad config) map to ServerError
        # just like a result() failure, never a raw google exception.
        count_job = None
        try:
            if count_cfg is not None:
                count_job = self.client.query(count_sql, job_config=count_cfg)
            search_job = self.client.query(sql, job_config=job_config)
            row_iter = search_job.result()
        except Exception as e:
            raise _classify_bq_error(e, "search", resource_id) from e

        total: int | None = None
        if include_total:
            if count_job is None:
                # Unfiltered + non-distinct → metadata row_count (free).
                total = self._count_rows(resource_id)
            else:
                try:
                    rows = list(count_job.result())
                except Exception as e:
                    raise _classify_bq_error(e, "search COUNT", resource_id) from e
                total = int(rows[0]["n"]) if rows else 0

        return SearchResult(
            schema=projected,
            records=(tuple(row.values()) for row in row_iter),
            total=total,
            records_truncated=False,
        )

    def search_sql(self, sql: str, limit: int) -> SearchResult:
        """Execute a vetted SELECT/WITH, stream tuples, bounded by `limit`.

        Safety relies on upstream layers (schema rejects non-SELECT,
        endpoint authorises tables, service checks function allow-list).
        The load-bearing guard is `mode="ro"` — read-only IAM
        physically refuses any DML/DDL. Total comes from a free
        unfiltered `COUNT(*)` for plain SELECTs, else
        `COUNT(*) FROM (...)`; COUNT failures are non-fatal.
        """
        if self.client is None:
            return SearchResult(
                schema={"fields": []},
                records=iter([]),
                records_truncated=False,
            )

        if self.mode != "ro":
            raise ServerError(
                "datastore_search_sql must run on a read-only engine; got mode=" + repr(self.mode)
            )

        try:
            return self._run_search_sql(sql, limit)
        except ValidationError:
            # BigQuery refused the query. Postgres would have coerced a
            # quoted literal to the column's type (`"Zone" = '10'`,
            # `"date_col" >= '2026-11-01T00:00:00'`); retry once with the
            # table schemas in hand so the translator can do the same.
            # Only rejected queries pay for the schema lookup.
            retried = self._retry_search_sql_with_column_types(sql, limit)
            if retried is None:
                raise
            return retried

    def _retry_search_sql_with_column_types(self, sql: str, limit: int) -> SearchResult | None:
        """Re-run a rejected query with schema-aware translation.

        Returns `None` when there is nothing new to try - translation is
        off, the schemas are unavailable, they do not change the SQL - or
        when the retry is rejected as well, so the caller re-raises the
        original error.
        """
        if not self.config.BIGQUERY_TRANSLATE_PG_SQL:
            return None
        try:
            column_types = self._column_types(referenced_table_names(sql))
            if not column_types:
                return None
            plain = self._qualify_search_sql(sql)
            typed = self._qualify_search_sql(sql, column_types)
            if typed == plain:
                return None
            result = self._run_search_sql(sql, limit, column_types)
        except Exception as e:
            log.debug("search_sql schema-aware retry did not help: %s", e)
            return None
        log.info("search_sql succeeded after coercing literals to column types: %r", sql)
        return result

    def _column_types(self, table_names: list[str]) -> dict[str, str]:
        """BigQuery type per column name across `table_names` (one `tables.get` each)."""
        prefix = f"{self.config.BIGQUERY_PROJECT}.{self.config.BIGQUERY_DATASET}"
        return merge_column_types(self.client.get_table(f"{prefix}.{name}") for name in table_names)

    def _qualify_search_sql(self, sql: str, column_types: dict[str, str] | None = None) -> str:
        return qualify_table_refs(
            sql,
            project=self.config.BIGQUERY_PROJECT,
            dataset=self.config.BIGQUERY_DATASET,
            translate=self.config.BIGQUERY_TRANSLATE_PG_SQL,
            column_types=column_types,
        )

    def _run_search_sql(
        self, sql: str, limit: int, column_types: dict[str, str] | None = None
    ) -> SearchResult:
        """Qualify, translate and execute one attempt of `search_sql`."""
        from itertools import islice

        from datastore.infrastructure.engines.bigquery.types import (
            frictionless_type_from_bigquery,
        )

        # User refers to tables by their CKAN resource_id; BigQuery
        # needs a fully-qualified `project.dataset.table` reference
        # with backticks. The qualifier walks the AST, prepends the
        # configured project + dataset to every non-CTE table ref,
        # and re-emits as BigQuery dialect.
        try:
            qualified_sql = self._qualify_search_sql(sql, column_types)
        except Exception as e:
            raise ServerError(
                "the SQL could not be prepared for execution",
                detail=f"failed to qualify table references in SQL: {e}",
            ) from e

        count_sql, count_params = self._search_sql_count_query(qualified_sql)

        data_sql = default_order_by(qualified_sql)

        # Submit COUNT first (non-blocking) so it runs in parallel with
        # the data query. A COUNT failure is non-fatal — log and degrade
        # `total` to None; a data-query failure is the user's primary
        # request, so it propagates as ServerError.
        count_job = None
        if count_sql:
            try:
                count_cfg = self._read_job_config(params=count_params)
                count_job = self.client.query(count_sql, job_config=count_cfg)
            except Exception as e:
                log.warning("search_sql COUNT submit failed: %s", e)

        try:
            data_job = self.client.query(
                data_sql,
                job_config=self._read_job_config(),
            )
            row_iter = data_job.result()
        except Exception as e:
            raise _classify_bq_error(e, "search_sql") from e

        total: int | None = None
        if count_job is not None:
            try:
                count_rows = list(count_job.result())
                total = int(count_rows[0]["n"]) if count_rows else 0
            except Exception as e:
                log.warning("search_sql COUNT failed: %s", e)

        schema_fields = [
            {
                "name": field.name,
                "type": frictionless_type_from_bigquery(field.field_type),
            }
            for field in (row_iter.schema or [])
        ]

        rows = (tuple(r.values()) for r in islice(row_iter, limit))
        return SearchResult(
            schema={"fields": schema_fields},
            records=rows,
            total=total,
            records_truncated=False,
        )

    def _search_sql_count_query(self, qualified_sql: str) -> tuple[str | None, list]:
        """Pick the cheapest `total` query for a vetted SELECT.

        Plain `SELECT cols FROM t [LIMIT/OFFSET]` counts the source
        table directly — an unfiltered `COUNT(*)` is a BigQuery metadata
        read (0 bytes scanned), so it's free and always fresh. Anything
        that filters/joins/aggregates wraps the LIMIT-stripped query in
        `COUNT(*)`. `RowIterator.total_rows` can't be used — it counts
        the post-LIMIT page, so pagination would always read "last
        page". Returns `(None, [])` if no COUNT can be built (non-fatal).
        """
        try:
            table = unfiltered_table_name(qualified_sql)
            if table is not None:
                # `INFORMATION_SCHEMA.TABLE_STORAGE` is region-scoped
                # (not dataset-scoped), so a `project.dataset.…` ref
                # 404s; a bare unfiltered COUNT(*) is just as cheap.
                return (
                    f"SELECT COUNT(*) AS n FROM {self._data_table_ref(table)}",
                    [],
                )
            inner = strip_limit_offset(qualified_sql)
            return f"SELECT COUNT(*) AS n FROM ({inner})", []
        except Exception as e:
            log.warning(
                "search_sql: could not build COUNT query (%s); total will be omitted",
                e,
            )
            return None, []

    def delete(
        self,
        resource_id: str,
        filters: dict[str, Any] | None,
        fields: list[str] | None = None,
    ) -> WriteResult:
        """Drop the table (both None), delete rows by `filters`, or
        drop columns by `fields`. Schema layer enforces mutual
        exclusivity."""
        if self.client is None:
            return WriteResult()

        schema = self._read_schema(resource_id)
        if schema is None:
            raise NotFoundError(f"resource {resource_id!r} is not declared; nothing to delete")

        if fields is not None:
            new_schema = self._drop_columns(resource_id, schema, fields)
            return WriteResult(schema=new_schema)

        if filters is None:
            # Metadata lives on the table itself, so DROP removes both.
            self._drop_data_table(resource_id)
            return WriteResult()

        self._delete_rows(resource_id, schema, filters)
        return WriteResult()

    def _drop_data_table(self, resource_id: str) -> None:
        """`DROP TABLE IF EXISTS` for the resource's data table."""
        sql = f"DROP TABLE IF EXISTS {self._data_table_ref(resource_id)}"
        self._run_query(sql, op="DROP TABLE", resource_id=resource_id)
        log.info("BigQuery table dropped: %s", resource_id)

    def _delete_rows(
        self,
        resource_id: str,
        schema: dict,
        filters: dict[str, Any],
    ) -> None:
        """Parameterised ``DELETE FROM … WHERE …`` from the filter map."""
        from google.cloud import bigquery

        try:
            sql, params = delete_sql(
                self._data_table_ref(resource_id),
                self._storage_schema(resource_id, schema),
                filters,
            )
        except ValueError as e:
            raise ValidationError(str(e)) from e

        job_config = bigquery.QueryJobConfig(query_parameters=params)
        try:
            self._run_query(
                sql,
                op="DELETE",
                resource_id=resource_id,
                job_config=job_config,
            )
        except ServerError as e:
            raise _translate_bigquery_error(e, resource_id, "delete") from e
        log.info(
            "BigQuery rows deleted: %s (filters=%s)",
            resource_id,
            sorted(filters.keys()) or "<all>",
        )

    def _drop_columns(
        self,
        resource_id: str,
        schema: dict[str, Any],
        fields: list[str],
    ) -> dict[str, Any]:
        """`ALTER TABLE DROP COLUMN …` + refresh table OPTIONS.

        Rejects system columns, unknown columns, and PK columns up front.
        Returns the resulting Frictionless schema (minus the dropped columns).
        """
        existing = {f["name"] for f in schema.get("fields", []) if f.get("name")}

        # System-column check first: `_id` / `_updated_at` aren't in
        # the stored schema, so the unknown-column check would shadow
        # them with a less specific error.
        reserved = [c for c in fields if c in SYSTEM_COLUMN_NAMES]
        if reserved:
            raise ValidationError(
                f"cannot drop engine-reserved system column(s): {sorted(reserved)}"
            )
        unknown = [c for c in fields if c not in existing]
        if unknown:
            raise ValidationError(f"cannot drop unknown column(s): {sorted(unknown)}")
        pk = set(normalize_pk(schema))
        pk_violations = [c for c in fields if c in pk]
        if pk_violations:
            raise ValidationError(
                f"cannot drop primary-key column(s): "
                f"{sorted(pk_violations)}; re-create the resource with "
                "a new primaryKey instead"
            )

        sql = drop_columns_sql(self._data_table_ref(resource_id), fields)
        self._run_query(sql, op="ALTER DROP COLUMN", resource_id=resource_id)

        drop_set = set(fields)
        new_schema: dict[str, Any] = {
            **schema,
            "fields": [f for f in schema.get("fields", []) if f.get("name") not in drop_set],
        }
        self._refresh_table_options(resource_id, new_schema)
        log.info(
            "BigQuery columns dropped: %s (%s)",
            resource_id,
            sorted(fields),
        )
        return new_schema

    def info(self, resource_id: str) -> InfoResult:
        """Return the table schema + row stats for a resource.

        Schema via `_read_schema` (single `tables.get` call — no SQL
        job); total via `COUNT(*)`. Placeholder mode (no client)
        returns a stub.
        """
        if self.client is None:
            return InfoResult(
                schema={"fields": []},
                meta={"resource_id": resource_id, "total_records": 0},
            )

        schema = self._read_schema(resource_id)
        if schema is None:
            raise NotFoundError(f"resource {resource_id!r} not found.")

        total = self._count_rows(resource_id)

        return InfoResult(
            schema=schema,
            meta={
                "resource_id": resource_id,
                "total_records": total,
                "primary_key": normalize_pk(schema),
            },
        )

    def _count_rows(self, resource_id: str) -> int:
        """`COUNT(*)` on the data table; logs + returns 0 on failure.

        A missing data table while metadata exists is inconsistent
        state — returning 0 keeps `datastore_info` informative
        instead of 500-ing the whole call.
        """
        sql = f"SELECT COUNT(*) AS n FROM {self._data_table_ref(resource_id)}"
        try:
            job = self._run_query(
                sql,
                op="COUNT",
                resource_id=resource_id,
                job_config=self._read_job_config(),
            )
            rows = list(job.result())
        except ServerError as e:
            log.warning(
                "COUNT(*) failed for resource %r; reporting total=0: %s",
                resource_id,
                e,
            )
            return 0
        if not rows:
            return 0
        return int(rows[0]["n"])

    # ----- downloads (pipeline lives in bigquery/export.py) ---------------

    async def dump(
        self, resource_id: str, fmt: str, *, filename_base: str | None = None
    ) -> list[str]:
        """Whole-table download → signed URL(s). See `export.py`."""
        return await bq_export.dump(self, resource_id, fmt, filename_base=filename_base)

    async def dump_sql(
        self,
        sql: str,
        fmt: str,
        *,
        resource_ids: list[str],
        function_names: list[str],
        filename_prefix: str | None = None,
    ) -> list[str]:
        """SQL-result download → signed URL(s). See `export.py`."""
        return await bq_export.dump_sql(
            self,
            sql,
            fmt,
            resource_ids=resource_ids,
            function_names=function_names,
            filename_prefix=filename_prefix,
        )

    def _build_bq_client(self, mode: str) -> Any:
        """Construct an on-demand BigQuery client for `mode` ("ro" / "rw").

        Used by the dump path's cache-miss branch to elevate to the rw
        SA for `EXPORT DATA` while keeping the rest of the engine on
        `self.client`. Tests stub this to inject mocks instead of
        patching `google.cloud.bigquery` globally.
        """
        from google.cloud import bigquery

        from datastore.infrastructure.engines.bigquery.client import (
            load_credentials,
        )

        creds = load_credentials(self.config, mode=mode)  # type: ignore[arg-type]
        kwargs: dict[str, Any] = {"project": self.config.BIGQUERY_PROJECT}
        if creds is not None:
            kwargs["credentials"] = creds
        return bigquery.Client(**kwargs)

    def _build_storage_client(self, mode: str) -> Any:
        """Construct an on-demand GCS client for `mode` ("ro" / "rw").

        Lazy import keeps `google-cloud-storage` an optional dep — only
        the dump path touches GCS, so test envs without the package
        don't need to install it. Tests stub this to inject mocks.
        """
        from google.cloud import storage

        from datastore.infrastructure.engines.bigquery.client import (
            load_credentials,
        )

        creds = load_credentials(self.config, mode=mode)  # type: ignore[arg-type]
        kwargs: dict[str, Any] = {"project": self.config.BIGQUERY_PROJECT}
        if creds is not None:
            kwargs["credentials"] = creds
        return storage.Client(**kwargs)

    def get_columns(self, resource_id: str) -> list[str]:
        """Return column names. Placeholder — returns `[]`."""
        return []

    def healthcheck(self) -> bool:
        """Probe BigQuery with a dry-run `SELECT 1`. Returns False on
        any failure so `/ready` can return 503 instead of crashing.
        """
        if self.client is None:
            return False
        now = time.monotonic()
        if self._health is not None and now - self._health[0] < _HEALTHCHECK_TTL_SECONDS:
            return self._health[1]

        from google.cloud import bigquery

        try:
            self.client.query(
                "SELECT 1",
                job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False),
                timeout=_HEALTHCHECK_TIMEOUT_SECONDS,
            )
            ok = True
        except Exception as e:
            ok = False
            log.warning("BigQuery healthcheck failed (mode=%s): %s", self.mode, e)
        self._health = (now, ok)
        return ok


def _translate_bigquery_error(exc: ServerError, resource_id: str, action: str) -> Exception:
    """Translate raw BQ write errors into actionable `ValidationError`s.

    Rewrites BQ messages whose literal text is unhelpful — e.g.
    *"Scalar subquery produced more than one element"* really means
    duplicate primary keys; *"Bad double value: jk"* means a non-numeric
    value for a `number` column. Handles: duplicate PKs, per-column
    type mismatches, out-of-range numerics, bad date/time literals.
    Other errors pass through unchanged.
    """
    import re

    from datastore.core.exceptions import ValidationError

    # A script failure (CREATE TABLE + INSERT) appends the statement's
    # position — `Invalid BIGNUMERIC value:  at [2:1]` — which is not part
    # of the offending value.
    msg = re.sub(r" at \[\d+:\d+\]", "", str(exc))

    # `insert_guarded_sql` RAISEs "<sentinel> <count>" when an INSERT would
    # duplicate a primary key. Rebuild the user-facing message here (the
    # digit run ends at BigQuery's trailing metadata, so no markers needed).
    m = re.search(rf"{PK_CONFLICT_SENTINEL} (\d+)", msg)
    if m:
        return ValidationError(
            f"Found {m.group(1)} row(s) that would duplicate the primary "
            "key. Use method='upsert' to update existing rows, or "
            "deduplicate the records"
        )

    if "Scalar subquery produced more than one element" in msg:
        return ValidationError(
            "Found duplicated rows with the same primary key. "
            f"Deduplicate the records and retry the {action} operation."
        )

    # `Failed to parse input string "<v>"` — PARSE_DATE on a `yearmonth`
    # value that doesn't match the field's format.
    m = re.search(r"Failed to parse input string ['\"](.+?)['\"]", msg)
    if m:
        return ValidationError(f"Value {m.group(1)!r} is not a valid yearmonth. Expected YYYY-MM.")

    # `ST_GeogPoint failed: Latitude must be between -90 and 90 …` /
    # `ST_GeogFromGeoJSON failed: GeoJSON reader accepts Geometry objects …`
    m = re.search(r"(ST_GeogPoint|ST_GeogFromGeoJSON) failed: (.+?)(?:;|\n|$)", msg)
    if m:
        kind = "geopoint" if m.group(1) == "ST_GeogPoint" else "geojson"
        return ValidationError(f"Invalid {kind} value: {m.group(2).strip()}")

    # `Bad int64 value: <v>` / `Invalid BIGNUMERIC value: <v>` — type-coercion
    # failure on CAST(JSON_VALUE). The value is empty when the record sent `""`.
    m = re.search(
        r"(?:Bad|Invalid) (int64|double|bool|numeric|bignumeric) value: (.*?)(?:;|\n|$)",
        msg,
        re.IGNORECASE,
    )
    if m:
        bq_type, bad_value = m.group(1).lower(), m.group(2).strip()
        if not bad_value:
            # Lead with the legacy CKAN datastore's wording for this case.
            return ValidationError(
                "The data was invalid (for example: a numeric value is out of "
                "range or was inserted into a text field). An empty string is "
                f"not a valid {_FRIENDLY_BQ_TYPE.get(bq_type, bq_type)}. "
                "Send null or omit the key for a missing value."
            )
        return ValidationError(
            f"Value {bad_value!r} is not a valid "
            f"{_FRIENDLY_BQ_TYPE.get(bq_type, bq_type)}. "
            "Check that each record's column values match the resource "
            "schema's declared types."
        )

    # `Could not cast literal "<v>" to type <BQ_TYPE>` /
    # `Could not parse '<v>' as <BQ_TYPE>` — alternative phrasings for
    # the same coercion failure, depending on BigQuery version / path.
    m = re.search(
        r"Could not (?:cast literal|parse) ['\"](.+?)['\"] "
        r"(?:to type|as) (\w+)",
        msg,
    )
    if m:
        bad_value, bq_type = m.group(1), m.group(2).lower()
        return ValidationError(
            f"Value {bad_value!r} is not a valid "
            f"{_FRIENDLY_BQ_TYPE.get(bq_type, bq_type)}. "
            "Check that each record's column values match the resource "
            "schema's declared types."
        )

    # `Value out of range for INT64: <v>` / `Numeric value … out of range` —
    # the value parsed but doesn't fit the column type's range.
    m = re.search(
        r"(?:Value )?out of range(?: for (\w+))?:? (.+?)(?:;|\n|$)",
        msg,
        re.IGNORECASE,
    )
    if m:
        bq_type = (m.group(1) or "").lower()
        bad_value = m.group(2).strip()
        friendly = _FRIENDLY_BQ_TYPE.get(bq_type, bq_type or "the column type")
        return ValidationError(
            f"Value {bad_value!r} is out of range for {friendly}. "
            "Use a wider type or check the input range."
        )

    # `Invalid date: <v>`, `Invalid timestamp: <v>`, `Invalid time: <v>` —
    # date/time literal that couldn't be parsed.
    m = re.search(
        r"Invalid (date|timestamp|datetime|time)(?: value)?: (.+?)(?:;|\n|$)",
        msg,
        re.IGNORECASE,
    )
    if m:
        friendly, bad_value = m.group(1).lower(), m.group(2).strip()
        return ValidationError(
            f"Value {bad_value!r} is not a valid {friendly}. "
            "Check that each record's column values match the resource "
            "schema's declared types."
        )

    return exc


# BigQuery column-type name → Frictionless / user-friendly name.
_FRIENDLY_BQ_TYPE: dict[str, str] = {
    "int64": "integer",
    "double": "number",
    "float64": "number",
    "numeric": "number",
    "bignumeric": "number",
    "bool": "boolean",
    "string": "string",
    "date": "date",
    "datetime": "datetime",
    "timestamp": "timestamp",
    "time": "time",
    "json": "object",
    "bytes": "string",
}

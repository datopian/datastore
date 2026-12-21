"""Unit tests for the BigQuery write paths — DDL, records insert,
MERGE/UPDATE, and the `upsert` action dispatch.

A mocked `bigquery.Client` is plugged into a backend whose
`initialize()` we skip — no real BigQuery is contacted. The tests
pin SQL shape, parameter binding, error wrapping, and the
metadata/DDL atomicity contract.
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock

import pytest
from datastore.core.exceptions import (
    ConflictError,
    NotFoundError,
    ServerError,
    ValidationError,
)
from datastore.infrastructure.engines.bigquery.backend import BigQueryBackend
from datastore.infrastructure.engines.bigquery.lib import (
    insert_conflict_count_sql,
    insert_guarded_sql,
    merge_sql,
    update_sql,
)
from datastore.infrastructure.engines.bigquery.types import (
    bigquery_type,
    can_widen,
)

# --- fixtures --------------------------------------------------------------


@pytest.fixture
def mock_client() -> MagicMock:
    client = MagicMock()
    # Default: every `client.query(...).result()` yields no rows.
    client.query.return_value.result.return_value = []
    return client


def _backend(client: MagicMock) -> BigQueryBackend:
    """Backend wired with a mocked client + config; skips `initialize()`."""
    b = BigQueryBackend(mode="rw")
    b.client = client
    b.config = MagicMock()
    b.config.BIGQUERY_PROJECT = "proj-1"
    b.config.BIGQUERY_DATASET = "ds-1"
    # Default cache flag — real bool so `QueryJobConfig.use_query_cache`
    # is True, not a MagicMock, in tests that inspect the job config.
    b.config.BIGQUERY_USE_QUERY_CACHE = True
    return b


# --- types.py --------------------------------------------------------------


def test_bigquery_type_resolves_canonical_and_falls_back_to_string() -> None:
    assert bigquery_type("integer") == "INT64"
    assert bigquery_type("datetime") == "TIMESTAMP"
    assert bigquery_type("object") == "JSON"
    assert bigquery_type("unknown-type") == "STRING"
    assert bigquery_type(None) == "STRING"


def test_can_widen_allows_supported_and_rejects_others() -> None:
    assert can_widen("INT64", "INT64") is True  # identity
    assert can_widen("INT64", "FLOAT64") is True  # supported widening
    assert can_widen("DATE", "TIMESTAMP") is True
    assert can_widen("INT64", "STRING") is False
    assert can_widen("FLOAT64", "INT64") is False  # narrowing


# --- DDL helpers -----------------------------------------------------------


def test_data_table_ref_uses_backticks(mock_client: MagicMock) -> None:
    """Backticks let CKAN UUID-like ids parse without further escaping."""
    assert _backend(mock_client)._data_table_ref("res-abc-123") == ("`proj-1.ds-1.res-abc-123`")


def test_create_table_sql_emits_ddl_with_options(
    mock_client: MagicMock,
) -> None:
    """`_create_table_sql` renders `CREATE TABLE` DDL carrying the
    table-level OPTIONS block with the user's full schema verbatim —
    `fields`, `primaryKey`, and any per-field keys (`title`,
    `description`, `unit`, custom extensions) all stored on the table
    itself rather than scattered across column descriptions."""
    backend = _backend(mock_client)
    sql = backend._create_table_sql(
        "res-1",
        {
            "fields": [
                {"name": "id", "type": "integer", "title": "ID"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )
    assert sql is not None
    assert "CREATE TABLE `proj-1.ds-1.res-1`" in sql
    # User columns (plain DDL, no per-column OPTIONS).
    assert "`id` INT64," in sql
    assert "`label` STRING" in sql
    assert " OPTIONS(" not in sql.split(") OPTIONS")[0]  # nothing pre-table-OPTIONS
    # System columns auto-prepended.
    assert "`_id` INT64" in sql
    assert "`_updated_at` TIMESTAMP" in sql
    # Table-level OPTIONS contains the full user schema, verbatim.
    assert '"title":"ID"' in sql
    assert '"primaryKey":["id"]' in sql
    assert sql.endswith(', labels = [("datastore_managed", "true")])')


def test_alter_adds_new_columns_widens_types_then_refreshes_options(
    mock_client: MagicMock,
) -> None:
    """`_alter_data_table` issues two statements: the column ADD / ALTER
    actions first, then `ALTER TABLE … SET OPTIONS(...)` to refresh the
    table-level metadata block (BQ refuses to mix the two in one
    statement)."""
    backend = _backend(mock_client)
    old = {"fields": [{"name": "a", "type": "integer"}]}
    new = {
        "fields": [
            {"name": "a", "type": "number"},  # widen INT64 → BIGNUMERIC
            {"name": "b", "type": "string"},  # add
        ]
    }

    backend._alter_data_table("res-1", old, new)

    assert mock_client.query.call_count == 2
    col_sql = mock_client.query.call_args_list[0].args[0]
    opts_sql = mock_client.query.call_args_list[1].args[0]
    assert "ALTER TABLE `proj-1.ds-1.res-1`" in col_sql
    assert "ADD COLUMN IF NOT EXISTS `b` STRING" in col_sql
    assert "ALTER COLUMN `a` SET DATA TYPE BIGNUMERIC" in col_sql
    assert opts_sql.startswith("ALTER TABLE `proj-1.ds-1.res-1` SET OPTIONS(")
    # Refreshed table OPTIONS carries the new schema verbatim.
    assert '"name":"a","type":"number"' in opts_sql
    assert '"name":"b","type":"string"' in opts_sql


def test_alter_refreshes_options_even_when_no_column_changes(
    mock_client: MagicMock,
) -> None:
    """Re-declaring the same schema (e.g. to change `primaryKey` on
    the same column set) still refreshes the table-level OPTIONS so
    the reader sees the new primaryKey on the next `tables.get`."""
    backend = _backend(mock_client)
    schema = {
        "fields": [{"name": "a", "type": "integer"}],
        "primaryKey": ["a"],
    }
    backend._alter_data_table("res-1", schema, schema)

    assert mock_client.query.call_count == 1
    sql = mock_client.query.call_args[0][0]
    assert sql.startswith("ALTER TABLE `proj-1.ds-1.res-1` SET OPTIONS(")
    assert '"primaryKey":["a"]' in sql


def test_alter_rejects_unsupported_type_change_before_any_ddl(
    mock_client: MagicMock,
) -> None:
    """`integer` → `string` isn't a BigQuery-allowed widening — raise
    ConflictError up front, never issue partial DDL."""
    backend = _backend(mock_client)
    with pytest.raises(ConflictError, match="Cannot change column type"):
        backend._alter_data_table(
            "res-1",
            {"fields": [{"name": "a", "type": "integer"}]},
            {"fields": [{"name": "a", "type": "string"}]},
        )
    mock_client.query.assert_not_called()


# --- records insert --------------------------------------------------------


def test_insert_records_issues_dml_insert_with_rows_param(
    mock_client: MagicMock,
) -> None:
    """`_insert_records` runs a DML `INSERT INTO ... SELECT FROM
    UNNEST(@rows)` — not the streaming `insert_rows_json` API — so
    rows go straight to storage and subsequent MERGE/UPDATE can touch
    them immediately."""
    backend = _backend(mock_client)
    schema = {
        "fields": [
            {"name": "auction_id", "type": "integer"},
            {"name": "bidder_metadata", "type": "object"},
        ]
    }
    records = [
        {"auction_id": 144, "bidder_metadata": {"unit_id": "X"}},
        {"auction_id": 145, "bidder_metadata": {"unit_id": "Y"}},
    ]

    backend._insert_records("res-1", schema, records)

    # No streaming insert.
    mock_client.insert_rows_json.assert_not_called()
    # Single DML statement — `MAX(_id)` is inlined as a scalar
    # subquery, so we don't pay a separate round-trip for the probe.
    assert mock_client.query.call_count == 1
    sql_arg, kwargs = mock_client.query.call_args
    sql = sql_arg[0]
    assert sql.startswith("INSERT INTO `proj-1.ds-1.res-1` ")
    assert "FROM UNNEST(JSON_QUERY_ARRAY(@rows)) AS r" in sql
    # JSON columns extracted via PARSE_JSON inside SQL.
    assert "PARSE_JSON(JSON_QUERY(r, '$.bidder_metadata'))" in sql
    # System columns auto-injected — `_id` from the inlined MAX subquery
    # + ROW_NUMBER(), `_updated_at` from CURRENT_TIMESTAMP().
    assert "`_id`, `_updated_at`" in sql
    assert ("(SELECT IFNULL(MAX(`_id`), 0) FROM `proj-1.ds-1.res-1`) + ROW_NUMBER() OVER ()") in sql
    assert "CURRENT_TIMESTAMP()" in sql
    # Only `@rows` is passed as a parameter now — no separate probe.
    params = {p.name: p.value for p in kwargs["job_config"].query_parameters}
    assert list(params.keys()) == ["rows"]
    assert json.loads(params["rows"]) == records


def test_insert_records_rejects_pk_conflict_and_writes_nothing(
    mock_client: MagicMock,
) -> None:
    """With a primary key declared, the guarded script RAISEs server-side
    when a row would duplicate a key. BigQuery wraps our marker-bracketed
    message; the backend recovers it as a `ValidationError`. The script
    aborts before the INSERT, so nothing is written."""
    backend = _backend(mock_client)
    schema = {
        "fields": [{"name": "id", "type": "integer"}],
        "primaryKey": ["id"],
    }
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 DATASTORE_PK_CONFLICT 2 at [1:120]; reason: invalidQuery"
    )

    with pytest.raises(ValidationError, match="duplicate the primary key"):
        backend._insert_records("res-1", schema, [{"id": 1}, {"id": 1}])

    # One guarded job — the conflict check and the INSERT share a single
    # submission (so `@rows` is uploaded once).
    assert mock_client.query.call_count == 1
    sql = mock_client.query.call_args[0][0]
    assert sql.startswith("BEGIN ")
    assert "RAISE USING MESSAGE" in sql
    assert "INSERT INTO `proj-1.ds-1.res-1`" in sql


def test_insert_records_with_pk_runs_guarded_insert_in_one_job(
    mock_client: MagicMock,
) -> None:
    """A clean batch runs the conflict check and the INSERT as a single
    `BEGIN … END` script — one `client.query`, so the `@rows` payload is
    serialised + uploaded only once."""
    backend = _backend(mock_client)
    schema = {
        "fields": [{"name": "id", "type": "integer"}],
        "primaryKey": ["id"],
    }

    backend._insert_records("res-1", schema, [{"id": 1}, {"id": 2}])

    assert mock_client.query.call_count == 1
    sql = mock_client.query.call_args[0][0]
    assert sql.startswith("BEGIN ")
    assert "SET _conflicts = (WITH _incoming AS (" in sql
    assert "INSERT INTO `proj-1.ds-1.res-1` " in sql
    # @rows rides on the one job only.
    params = mock_client.query.call_args.kwargs["job_config"].query_parameters
    assert [p.name for p in params] == ["rows"]


def test_insert_records_skips_guard_without_primary_key(
    mock_client: MagicMock,
) -> None:
    """No primary key → no guard; a single plain INSERT, today's
    behaviour (duplicates allowed)."""
    backend = _backend(mock_client)
    schema = {"fields": [{"name": "id", "type": "integer"}]}

    backend._insert_records("res-1", schema, [{"id": 1}, {"id": 1}])

    assert mock_client.query.call_count == 1
    assert mock_client.query.call_args[0][0].startswith("INSERT INTO ")


# --- error wrapping --------------------------------------------------------


def test_client_query_errors_surface_as_server_error_with_context(
    mock_client: MagicMock,
) -> None:
    """Raw BQ exceptions on `client.query` are wrapped as ServerError
    carrying op + resource_id — never leak as `RuntimeError`."""
    mock_client.query.return_value.result.side_effect = RuntimeError("Insufficient permissions")
    backend = _backend(mock_client)
    with pytest.raises(ServerError) as exc:
        backend._run_query(
            "CREATE TABLE foo (x INT64)",
            op="CREATE TABLE",
            resource_id="res-1",
        )
    assert "CREATE TABLE" in str(exc.value)
    assert "'res-1'" in str(exc.value)


# --- create() orchestration -----------------------------------------------


def test_create_new_resource_runs_combined_create_and_insert_script(
    mock_client: MagicMock,
) -> None:
    """New resource path: CREATE TABLE + INSERT INTO travel as a single
    multi-statement BigQuery script (one `client.query` submission,
    one polling cycle). Saves ~1s of job overhead vs running them
    separately."""
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    backend.create(
        "res-1",
        schema={"fields": [{"name": "a", "type": "integer"}]},
        records=[{"a": 1}],
        include_total=False,
    )

    assert mock_client.query.call_count == 1
    script = mock_client.query.call_args[0][0]
    assert script.startswith("CREATE TABLE ")
    # Table-level OPTIONS lives on the CREATE — no follow-up metadata write.
    assert ") OPTIONS(description = '" in script
    # The INSERT statement comes after the CREATE, separated by `;`.
    assert ";\nINSERT INTO " in script
    # `MAX(_id)` is inlined into the INSERT — no separate probe.
    assert "SELECT IFNULL(MAX(`_id`), 0)" in script
    # @rows parameter rides on the same job_config.
    params = mock_client.query.call_args.kwargs["job_config"].query_parameters
    assert [p.name for p in params] == ["rows"]


def test_create_new_resource_with_pk_guards_the_insert(
    mock_client: MagicMock,
) -> None:
    """New resource WITH a primaryKey: the INSERT half of the CREATE +
    INSERT script is the guarded block, so its conflict probe runs
    against the just-created (empty) table and catches intra-batch
    duplicate keys."""
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    backend.create(
        "res-1",
        schema={
            "fields": [{"name": "id", "type": "integer"}],
            "primaryKey": ["id"],
        },
        records=[{"id": 1}, {"id": 2}],
        include_total=False,
    )

    assert mock_client.query.call_count == 1
    script = mock_client.query.call_args[0][0]
    # CREATE first, then the guarded INSERT block (probe + RAISE + INSERT).
    assert script.startswith("CREATE TABLE ")
    assert ";\nBEGIN " in script
    assert "SET _conflicts = (WITH _incoming AS (" in script
    assert "RAISE USING MESSAGE = FORMAT('DATASTORE_PK_CONFLICT %d'" in script
    assert "INSERT INTO `proj-1.ds-1.res-1`" in script


def test_create_new_resource_with_pk_rejects_duplicate_records(
    mock_client: MagicMock,
) -> None:
    """Duplicate primary keys in the create batch are rejected: the
    guarded block RAISEs and BigQuery surfaces the sentinel, which maps
    to a ValidationError. Nothing is written."""
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 DATASTORE_PK_CONFLICT 1 at [2:80]; reason: invalidQuery"
    )

    with pytest.raises(ValidationError, match="duplicate the primary key"):
        backend.create(
            "res-1",
            schema={
                "fields": [{"name": "id", "type": "integer"}],
                "primaryKey": ["id"],
            },
            records=[{"id": 1}, {"id": 1}],
            include_total=False,
        )


def test_create_with_no_records_on_new_resource_runs_create_only(
    mock_client: MagicMock,
) -> None:
    """When `records` is empty and the resource is new, the engine
    issues just `CREATE TABLE` (no INSERT) — but it still reads the
    existing schema first so a re-declare with new columns on an
    existing table can ALTER them in (see the alter-path tests)."""
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    backend.create(
        "res-1",
        schema={"fields": [{"name": "a", "type": "integer"}]},
        records=None,
        include_total=False,
    )

    backend._read_schema.assert_called_once_with("res-1")
    assert mock_client.query.call_count == 1
    sql = mock_client.query.call_args[0][0]
    assert sql.startswith("CREATE TABLE ")
    assert "INSERT" not in sql


def test_create_with_no_records_on_existing_resource_alters_columns(
    mock_client: MagicMock,
) -> None:
    """Re-declaring an existing resource with NEW columns and no
    records still adds the columns — `_read_schema` runs unconditionally
    so the diff fires whether or not the caller had rows to insert."""
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(
        return_value={
            "fields": [{"name": "a", "type": "integer"}],
        }
    )

    backend.create(
        "res-1",
        schema={
            "fields": [
                {"name": "a", "type": "integer"},
                {"name": "b", "type": "string"},
            ]
        },
        records=None,
        include_total=False,
    )

    # Column ALTER + table-level SET OPTIONS, no INSERT.
    assert mock_client.query.call_count == 2
    col_sql = mock_client.query.call_args_list[0].args[0]
    opts_sql = mock_client.query.call_args_list[1].args[0]
    assert "ADD COLUMN IF NOT EXISTS `b` STRING" in col_sql
    assert opts_sql.startswith("ALTER TABLE `proj-1.ds-1.res-1` SET OPTIONS(")


def test_create_propagates_insert_failure_as_server_error(
    mock_client: MagicMock,
) -> None:
    """If the combined CREATE+INSERT script fails (e.g. type coercion
    error on a row), the error surfaces as `ServerError` carrying the
    resource_id. The CREATE half is idempotent, so a retry with fixed
    records re-runs the whole script and lands the table."""
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    fail_job = MagicMock()
    fail_job.result.side_effect = RuntimeError("insert failed")
    mock_client.query.return_value = fail_job

    with pytest.raises(ServerError):
        backend.create(
            "res-1",
            schema={"fields": [{"name": "a", "type": "integer"}]},
            records=[{"a": 1}],
            include_total=False,
        )


def test_create_placeholder_mode_skips_everything(
    mock_client: MagicMock,
) -> None:
    """No metadata store → no DDL, no metadata calls. Lets the unit
    suite run without GCP creds."""
    backend = _backend(mock_client)
    backend.client = None

    backend.create(
        "res-1",
        schema={"fields": [{"name": "a", "type": "integer"}]},
        records=[{"a": 1}],
        include_total=False,
    )
    mock_client.query.assert_not_called()


# --- merge_sql / update_sql (lib) ------------------------------------------


def test_merge_sql_renders_typed_extractors_on_match_update_no_match_insert() -> None:
    sql = merge_sql(
        "`p.d.r`",
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
                {"name": "meta", "type": "object"},
            ],
            "primaryKey": ["id"],
        },
    )
    assert sql.startswith("MERGE `p.d.r` T")
    assert "CAST(JSON_VALUE(r, '$.id') AS INT64) AS `id`" in sql
    assert "JSON_VALUE(r, '$.label') AS `label`" in sql
    assert "PARSE_JSON(JSON_QUERY(r, '$.meta')) AS `meta`" in sql
    # USING attaches ROW_NUMBER() as _rn for auto-`_id` on NOT MATCHED.
    # It's numbered per match-status partition (via a self-join probe
    # against the target on the PK) so unmatched rows are numbered
    # 1..k among themselves, not by position in the whole batch — a
    # batch of unmatched rows preceded by matched ones doesn't leave
    # gaps in the `_id` sequence.
    assert "LEFT JOIN `p.d.r` AS X ON S0.`id` = X.`id`" in sql
    assert "ROW_NUMBER() OVER (PARTITION BY X.`id` IS NULL) AS _rn" in sql
    assert "ON T.`id` = S.`id`" in sql
    # WHEN MATCHED only fires when some non-PK column actually differs
    # — `_updated_at` advances on real changes, not on no-op upserts.
    # Diff predicate uses IS DISTINCT FROM (NULL-safe) for scalars and
    # TO_JSON_STRING(...) wrap for JSON columns.
    assert (
        "WHEN MATCHED AND ("
        "T.`label` IS DISTINCT FROM S.`label` OR "
        "TO_JSON_STRING(T.`meta`) IS DISTINCT FROM TO_JSON_STRING(S.`meta`)"
        ")"
    ) in sql
    assert "T.`label` = S.`label`" in sql
    assert "T.`_updated_at` = CURRENT_TIMESTAMP()" in sql
    # NOT MATCHED inserts system columns + user columns. `_id` is
    # `(SELECT MAX(_id) FROM tbl) + S._rn` — inlined to avoid a
    # separate probe round-trip.
    assert ("WHEN NOT MATCHED THEN INSERT (`_id`, `_updated_at`, `id`, `label`, `meta`)") in sql
    assert ("(SELECT IFNULL(MAX(`_id`), 0) FROM `p.d.r`) + S._rn") in sql


def test_update_sql_renders_dml_update_keyed_on_primary_key() -> None:
    sql = update_sql(
        "`p.d.r`",
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )
    assert sql.startswith("UPDATE `p.d.r` T ")
    assert "T.`label` = S.`label`" in sql
    # `_updated_at` is always bumped, even when there are non-PK fields.
    assert "T.`_updated_at` = CURRENT_TIMESTAMP()" in sql
    assert "WHERE T.`id` = S.`id`" in sql
    assert "MERGE" not in sql  # plain DML, not MERGE


def test_merge_sql_numbers_unmatched_rows_within_their_own_partition() -> None:
    """Regression test: `_rn` must be independent per match-status
    partition so `_id = MAX(_id) + _rn` stays gap-free for unmatched
    rows even when a batch mixes them with already-present rows.

    Before this fix, `_rn` was a single `ROW_NUMBER() OVER ()` over
    the whole batch, so unmatched rows inherited their position among
    *all* incoming rows (matched no-ops included) rather than their
    position among just the unmatched ones — leaving permanent gaps
    in `_id` whenever a batch mixed unchanged rows with new ones.
    """
    sql = merge_sql(
        "`p.d.r`",
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )
    # _rn comes from a window partitioned on whether the row's PK was
    # found in a self-join against the target table — not a bare
    # ROW_NUMBER() OVER () spanning the whole incoming batch.
    assert "ROW_NUMBER() OVER () AS _rn" not in sql
    assert "PARTITION BY X.`id` IS NULL) AS _rn" in sql
    assert "LEFT JOIN `p.d.r` AS X ON S0.`id` = X.`id`" in sql
    # `_id` assignment for NOT MATCHED rows is unchanged: MAX + _rn.
    assert "(SELECT IFNULL(MAX(`_id`), 0) FROM `p.d.r`) + S._rn" in sql


def test_merge_and_update_sql_reject_missing_primary_key() -> None:
    schema = {"fields": [{"name": "id", "type": "integer"}]}
    with pytest.raises(ValueError, match="primaryKey"):
        merge_sql("`p.d.r`", schema)
    with pytest.raises(ValueError, match="primaryKey"):
        update_sql("`p.d.r`", schema)


def test_insert_conflict_count_sql_counts_batch_and_existing_dups() -> None:
    """The conflict probe extracts the PK from `@rows`, counts in-batch
    repeats (`SUM(_n - 1)`) plus rows whose key already exists in the
    table (a self-JOIN), and returns one `n` column."""
    sql = insert_conflict_count_sql(
        "`p.d.r`",
        {
            "fields": [
                {"name": "auction_id", "type": "integer"},
                {"name": "product_code", "type": "string"},
                {"name": "price", "type": "number"},
            ],
            "primaryKey": ["auction_id", "product_code"],
        },
    )
    # PK columns extracted from the JSON batch — non-PK `price` is not.
    assert "CAST(JSON_VALUE(r, '$.auction_id') AS INT64) AS `auction_id`" in sql
    assert "JSON_VALUE(r, '$.product_code') AS `product_code`" in sql
    assert "`price`" not in sql
    # In-batch repeats counted via GROUP BY + SUM(_n - 1).
    assert "GROUP BY `auction_id`, `product_code`" in sql
    assert "IFNULL(SUM(_n - 1), 0)" in sql
    # Existing-row collisions via a composite-key JOIN against the table.
    assert (
        "JOIN `p.d.r` T ON d.`auction_id` = T.`auction_id` AND d.`product_code` = T.`product_code`"
    ) in sql
    assert sql.rstrip().endswith("AS n")


def test_insert_conflict_count_sql_rejects_missing_primary_key() -> None:
    with pytest.raises(ValueError, match="primaryKey"):
        insert_conflict_count_sql("`p.d.r`", {"fields": [{"name": "id", "type": "integer"}]})


def test_insert_guarded_sql_wraps_check_and_insert_in_one_script() -> None:
    """The guarded builder emits a single `BEGIN … END` script: declare a
    counter, set it from the conflict probe, RAISE a marker-bracketed
    message if non-zero, else fall through to the INSERT — all sharing the
    one `@rows` parameter."""
    sql = insert_guarded_sql(
        "`p.d.r`",
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )
    assert sql.startswith("BEGIN ")
    assert sql.endswith(" END")
    # Conflict probe feeds the script variable.
    assert "SET _conflicts = (WITH _incoming AS (" in sql
    # Guard fires only when the count is positive.
    assert "IF _conflicts > 0 THEN" in sql
    # RAISE emits the sentinel + the count; the message is rebuilt Python-side.
    assert "RAISE USING MESSAGE = FORMAT('DATASTORE_PK_CONFLICT %d'" in sql
    # The real INSERT follows the guard, reading the same @rows batch.
    assert "INSERT INTO `p.d.r` " in sql
    assert sql.count("JSON_QUERY_ARRAY(@rows)") == 2  # probe + insert
    # No-partial-write invariant: exactly one (atomic) write statement,
    # and the guard precedes it so a conflict never reaches the INSERT.
    assert sql.count("INSERT INTO") == 1
    assert sql.index("END IF") < sql.index("INSERT INTO")


def test_insert_guarded_sql_rejects_missing_primary_key() -> None:
    with pytest.raises(ValueError, match="primaryKey"):
        insert_guarded_sql("`p.d.r`", {"fields": [{"name": "id", "type": "integer"}]})


# --- upsert() dispatch ----------------------------------------------------


def _backend_with_schema(mock_client: MagicMock, schema: dict[str, Any]) -> BigQueryBackend:
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=schema)
    return backend


def test_upsert_method_upsert_issues_merge_with_rows_param(
    mock_client: MagicMock,
) -> None:
    backend = _backend_with_schema(
        mock_client,
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )
    records = [{"id": 1, "label": "x"}, {"id": 2, "label": "y"}]

    backend.upsert("res-1", records, method="upsert", include_total=False)

    sql, kwargs = mock_client.query.call_args
    assert "MERGE `proj-1.ds-1.res-1` T" in sql[0]
    params = {p.name: p.value for p in kwargs["job_config"].query_parameters}
    assert json.loads(params["rows"]) == records


def test_upsert_method_insert_issues_dml_insert(
    mock_client: MagicMock,
) -> None:
    """`method='insert'` on a PK table runs the guarded `BEGIN … INSERT
    … END` script (DML INSERT, not the streaming insert API) in one job."""
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}], "primaryKey": ["id"]},
    )

    backend.upsert("res-1", [{"id": 1}], method="insert", include_total=False)

    mock_client.insert_rows_json.assert_not_called()
    assert mock_client.query.call_count == 1  # check + INSERT share one job
    sql = mock_client.query.call_args[0][0]
    assert sql.startswith("BEGIN ")
    assert "INSERT INTO `proj-1.ds-1.res-1` " in sql
    assert "FROM UNNEST(JSON_QUERY_ARRAY(@rows)) AS r" in sql


def test_upsert_method_insert_rejects_pk_conflict(
    mock_client: MagicMock,
) -> None:
    """`method='insert'` against a key that already exists is rejected
    with `ValidationError` (the caller should switch to `upsert`). The
    guarded script RAISEs the sentinel + count, which BigQuery surfaces in
    its error text."""
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}], "primaryKey": ["id"]},
    )
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 DATASTORE_PK_CONFLICT 1 at [1:120]"
    )

    with pytest.raises(ValidationError, match="method='upsert'"):
        backend.upsert("res-1", [{"id": 1}], method="insert", include_total=False)

    assert mock_client.query.call_count == 1  # single guarded job


def test_upsert_method_update_issues_dml_update(
    mock_client: MagicMock,
) -> None:
    backend = _backend_with_schema(
        mock_client,
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )
    mock_client.query.return_value.num_dml_affected_rows = 2

    backend.upsert(
        "res-1",
        [{"id": 1, "label": "x"}, {"id": 2, "label": "y"}],
        method="update",
        include_total=False,
    )

    sql = mock_client.query.call_args[0][0]
    assert sql.startswith("UPDATE `proj-1.ds-1.res-1` T ")
    assert "WHERE T.`id` = S.`id`" in sql


def test_upsert_method_update_raises_not_found_when_pk_missing(
    mock_client: MagicMock,
) -> None:
    """Affected-row count < input row count → some PKs didn't match.
    DML UPDATE silently no-ops on misses; we surface NotFoundError."""
    backend = _backend_with_schema(
        mock_client,
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )
    mock_client.query.return_value.num_dml_affected_rows = 1  # 2 missing

    with pytest.raises(NotFoundError, match="2 of 3"):
        backend.upsert(
            "res-1",
            [
                {"id": 1, "label": "x"},
                {"id": 2, "label": "y"},
                {"id": 3, "label": "z"},
            ],
            method="update",
            include_total=False,
        )


def test_upsert_undeclared_resource_raises_not_found(
    mock_client: MagicMock,
) -> None:
    """`upsert` before `create` → NotFoundError. Metadata store is the
    source of truth for whether a resource exists."""
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    with pytest.raises(NotFoundError, match="not found"):
        backend.upsert("ghost", [{"a": 1}], method="upsert", include_total=False)


def test_upsert_missing_primary_key_raises_validation(
    mock_client: MagicMock,
) -> None:
    """`upsert`/`update` need a primaryKey — ValueError from the SQL
    helpers is re-raised as ValidationError, never reaches BigQuery."""
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}]},  # no primaryKey
    )
    with pytest.raises(ValidationError, match="primaryKey"):
        backend.upsert("res-1", [{"id": 1}], method="upsert", include_total=False)
    mock_client.query.assert_not_called()


def test_upsert_unknown_method_raises_validation(
    mock_client: MagicMock,
) -> None:
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}], "primaryKey": ["id"]},
    )
    with pytest.raises(ValidationError, match="unknown upsert method"):
        backend.upsert(
            "res-1",
            [],
            method="merge",
            include_total=False,  # bogus
        )


def test_upsert_translates_bigquery_scalar_subquery_error_to_duplicate_pk(
    mock_client: MagicMock,
) -> None:
    """When `records` contain duplicate PK tuples, BigQuery's MERGE
    fails with 'Scalar subquery produced more than one element'. The
    backend translates that into a clear ValidationError naming the
    actual cause."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Scalar subquery produced more than one element; reason: invalidQuery, location: query"
    )
    backend = _backend_with_schema(
        mock_client,
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )

    with pytest.raises(ValidationError) as exc:
        backend.upsert(
            "res-1",
            [{"id": 1, "label": "x"}, {"id": 1, "label": "y"}],  # dup PK
            method="upsert",
            include_total=False,
        )

    msg = str(exc.value)
    assert "duplicated" in msg.lower()
    assert "primary key" in msg.lower()


def test_update_translates_bigquery_scalar_subquery_error_to_duplicate_pk(
    mock_client: MagicMock,
) -> None:
    """Same translation on the DML UPDATE path."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Scalar subquery produced more than one element"
    )
    backend = _backend_with_schema(
        mock_client,
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "label", "type": "string"},
            ],
            "primaryKey": ["id"],
        },
    )

    with pytest.raises(ValidationError, match="duplicate"):
        backend.upsert(
            "res-1",
            [{"id": 1, "label": "x"}, {"id": 1, "label": "y"}],
            method="update",
            include_total=False,
        )


def test_insert_translates_bigquery_bad_double_value_to_type_mismatch(
    mock_client: MagicMock,
) -> None:
    """BigQuery's `Bad double value: <v>` (raised when a record sends
    a non-numeric string for a `number` column) is translated to a
    clear ValidationError naming the bad value and the expected type.

    The create-flow runs CREATE TABLE + INSERT INTO as a single
    multi-statement script; BigQuery aborts the script on the INSERT
    statement and surfaces the type error to the single
    `client.query` caller.
    """
    fail_job = MagicMock()
    fail_job.result.side_effect = RuntimeError(
        "400 Bad double value: jk; reason: invalidQuery, location: query"
    )
    mock_client.query.return_value = fail_job
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    with pytest.raises(ValidationError) as exc:
        backend.create(
            "res-1",
            schema={"fields": [{"name": "price", "type": "number"}]},
            records=[{"price": "jk"}],
            include_total=False,
        )
    msg = str(exc.value)
    assert "'jk'" in msg
    assert "number" in msg


def test_upsert_translates_bigquery_bad_int64_value_to_type_mismatch(
    mock_client: MagicMock,
) -> None:
    """`Bad int64 value: …` on the MERGE path becomes a ValidationError
    that says 'integer'."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Bad int64 value: not-a-number; reason: invalidQuery"
    )
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}], "primaryKey": ["id"]},
    )

    with pytest.raises(ValidationError) as exc:
        backend.upsert(
            "res-1",
            [{"id": "not-a-number"}],
            method="upsert",
            include_total=False,
        )
    assert "'not-a-number'" in str(exc.value)
    assert "integer" in str(exc.value)


def test_translate_invalid_timestamp_value(mock_client: MagicMock) -> None:
    """`Invalid timestamp: …` → ValidationError mentioning 'timestamp'."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Invalid timestamp: 2025-99-99; reason: invalidQuery"
    )
    backend = _backend_with_schema(
        mock_client,
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "ts", "type": "datetime"},
            ],
            "primaryKey": ["id"],
        },
    )

    with pytest.raises(ValidationError) as exc:
        backend.upsert(
            "res-1",
            [{"id": 1, "ts": "2025-99-99"}],
            method="upsert",
            include_total=False,
        )
    assert "'2025-99-99'" in str(exc.value)
    assert "timestamp" in str(exc.value)


def test_translate_could_not_cast_literal_error(mock_client: MagicMock) -> None:
    """`Could not cast literal '...' to type <BQ_TYPE>` — alternative
    BigQuery phrasing for the same coercion failure as `Bad <type>
    value`. Should produce the same friendly message."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Could not cast literal 'jk' to type INT64; reason: invalidQuery"
    )
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}], "primaryKey": ["id"]},
    )
    with pytest.raises(ValidationError) as exc:
        backend.upsert(
            "res-1",
            [{"id": "jk"}],
            method="upsert",
            include_total=False,
        )
    msg = str(exc.value)
    assert "'jk'" in msg
    assert "integer" in msg


def test_translate_could_not_parse_as_type_error(
    mock_client: MagicMock,
) -> None:
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Could not parse 'abc' as FLOAT64; reason: invalidQuery"
    )
    backend = _backend_with_schema(
        mock_client,
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "price", "type": "number"},
            ],
            "primaryKey": ["id"],
        },
    )
    with pytest.raises(ValidationError) as exc:
        backend.upsert(
            "res-1",
            [{"id": 1, "price": "abc"}],
            method="upsert",
            include_total=False,
        )
    msg = str(exc.value)
    assert "'abc'" in msg
    assert "number" in msg


def test_translate_value_out_of_range(mock_client: MagicMock) -> None:
    """Numeric value that parses but exceeds the column type's range
    → ValidationError mentioning out-of-range."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Value out of range for INT64: 99999999999999999999; reason: invalidQuery"
    )
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}], "primaryKey": ["id"]},
    )
    with pytest.raises(ValidationError) as exc:
        backend.upsert(
            # Use string to avoid orjson's 64-bit int limit — the test
            # checks the BigQuery-side error, not orjson encoding.
            "res-1",
            [{"id": "99999999999999999999"}],
            method="upsert",
            include_total=False,
        )
    msg = str(exc.value)
    assert "out of range" in msg
    assert "integer" in msg


def test_translate_bad_numeric_value(mock_client: MagicMock) -> None:
    """NUMERIC / BIGNUMERIC (e.g., after widening INT64 → NUMERIC) get
    the same `number` friendly name."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Bad NUMERIC value: not-a-num; reason: invalidQuery"
    )
    backend = _backend_with_schema(
        mock_client,
        {
            "fields": [
                {"name": "id", "type": "integer"},
                {"name": "amount", "type": "number"},
            ],
            "primaryKey": ["id"],
        },
    )
    with pytest.raises(ValidationError) as exc:
        backend.upsert(
            "res-1",
            [{"id": 1, "amount": "not-a-num"}],
            method="upsert",
            include_total=False,
        )
    assert "'not-a-num'" in str(exc.value)
    assert "number" in str(exc.value)


# --- _updated_at toggle ---------------------------------------------------


def test_sql_helpers_omit_updated_at_when_flag_disabled() -> None:
    """`Config.INCLUDE_UPDATED_AT=False` drops `_updated_at` from every
    write path: CREATE TABLE, INSERT, MERGE (both branches), UPDATE."""
    schema = {
        "fields": [
            {"name": "id", "type": "integer"},
            {"name": "label", "type": "string"},
        ],
        "primaryKey": ["id"],
    }
    from datastore.infrastructure.engines.bigquery.lib import (
        column_defs,
        insert_sql,
        merge_sql,
        update_sql,
    )

    # CREATE TABLE
    cols = column_defs(schema, include_updated_at=False)
    assert "`_id` INT64" in cols
    assert not any("_updated_at" in c for c in cols)

    # INSERT
    ins = insert_sql("`p.d.r`", schema, include_updated_at=False)
    assert "`_id`, `id`, `label`" in ins  # no _updated_at in col list
    assert "CURRENT_TIMESTAMP()" not in ins
    assert "_updated_at" not in ins

    # MERGE — neither MATCHED nor NOT MATCHED touches `_updated_at`.
    mer = merge_sql("`p.d.r`", schema, include_updated_at=False)
    assert "_updated_at" not in mer
    assert "CURRENT_TIMESTAMP()" not in mer
    # The MATCHED branch still fires on real diffs, just without the
    # timestamp bump.
    assert "WHEN MATCHED AND (T.`label` IS DISTINCT FROM S.`label`)" in mer

    # UPDATE — SET only carries the user column edit.
    upd = update_sql("`p.d.r`", schema, include_updated_at=False)
    assert "_updated_at" not in upd
    assert "SET T.`label` = S.`label`" in upd


def test_update_sql_rejects_all_pk_schema_when_timestamp_disabled() -> None:
    """With `_updated_at` disabled, an all-PK schema has nothing to
    SET — raise so the backend can surface a clear ValidationError."""
    from datastore.infrastructure.engines.bigquery.lib import update_sql

    schema = {
        "fields": [
            {"name": "a", "type": "integer"},
            {"name": "b", "type": "string"},
        ],
        "primaryKey": ["a", "b"],
    }
    with pytest.raises(ValueError, match="nothing to SET"):
        update_sql("`p.d.r`", schema, include_updated_at=False)


def test_backend_propagates_config_flag_into_ddl(
    mock_client: MagicMock,
) -> None:
    """`BigQueryBackend._include_updated_at` reads `INCLUDE_UPDATED_AT`
    off the attached config; `_create_table_sql` honours it."""
    backend = _backend(mock_client)
    backend.config.INCLUDE_UPDATED_AT = False

    sql = backend._create_table_sql(
        "res-1",
        {"fields": [{"name": "id", "type": "integer"}]},
    )

    assert sql is not None
    assert "`_id` INT64" in sql
    assert "_updated_at" not in sql


# --- info() ---------------------------------------------------------------


def test_info_returns_stored_schema_total_and_primary_key(
    mock_client: MagicMock,
) -> None:
    """`info()` reads the Frictionless schema from `_table_metadata`
    and counts rows via `COUNT(*)` on the data table. `meta` exposes
    the schema's primaryKey under `primary_key`."""
    schema = {
        "fields": [
            {"name": "auction_id", "type": "integer"},
            {"name": "product_code", "type": "string"},
        ],
        "primaryKey": ["auction_id", "product_code"],
    }
    backend = _backend_with_schema(mock_client, schema)
    count_row = MagicMock()
    count_row.__getitem__.side_effect = lambda k: 18420 if k == "n" else None
    mock_client.query.return_value.result.return_value = [count_row]

    result = backend.info("balancing_auction_results_2025")

    sql = mock_client.query.call_args[0][0]
    assert sql == ("SELECT COUNT(*) AS n FROM `proj-1.ds-1.balancing_auction_results_2025`")
    assert result.schema == schema
    assert result.meta["resource_id"] == "balancing_auction_results_2025"
    assert result.meta["total_records"] == 18420
    assert result.meta["primary_key"] == ["auction_id", "product_code"]


def test_info_raises_not_found_for_undeclared_resource(
    mock_client: MagicMock,
) -> None:
    """No metadata row → NotFoundError. The data table may exist
    out-of-band but the engine treats `_table_metadata` as the
    declaration source of truth."""
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    with pytest.raises(NotFoundError, match="not found"):
        backend.info("ghost")
    # No COUNT runs when the resource isn't declared.
    mock_client.query.assert_not_called()


def test_info_returns_total_zero_when_count_fails(
    mock_client: MagicMock,
) -> None:
    """If the data table is missing while metadata exists (inconsistent
    state from manual cleanup), `info` reports total=0 rather than
    500-ing the call — the schema is still informative on its own."""
    schema = {
        "fields": [{"name": "id", "type": "integer"}],
        "primaryKey": ["id"],
    }
    backend = _backend_with_schema(mock_client, schema)
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "404 Not found: Table proj-1:ds-1.res-1"
    )

    result = backend.info("res-1")

    assert result.meta["total_records"] == 0
    assert result.schema == schema


def test_info_placeholder_mode_returns_stub(mock_client: MagicMock) -> None:
    """No metadata store → return an empty stub so the unit suite can
    exercise the call path without GCP creds."""
    backend = _backend(mock_client)
    backend.client = None

    result = backend.info("res-1")

    assert result.schema == {"fields": []}
    assert result.meta == {"resource_id": "res-1", "total_records": 0}
    mock_client.query.assert_not_called()


# --- search() SQL builders -------------------------------------------------


def test_parse_sort_validates_and_defaults_direction() -> None:
    from datastore.infrastructure.engines.bigquery.search import parse_sort

    pairs = parse_sort("a, b desc, c asc", {"a", "b", "c"})
    assert pairs == [("a", "ASC"), ("b", "DESC"), ("c", "ASC")]

    with pytest.raises(ValueError, match="unknown column 'ghost'"):
        parse_sort("ghost desc", {"a"})
    with pytest.raises(ValueError, match="direction"):
        parse_sort("a sideways", {"a"})


def test_build_search_renders_full_param_set() -> None:
    """Every CKAN datastore_search param lands in the rendered SQL —
    filters bind as parameters (no inlining), `q` becomes a row-wide
    `SEARCH`, sort + projection are validated identifiers, and limit /
    offset close the statement."""
    from datastore.infrastructure.engines.bigquery.search import build_search

    schema = {
        "fields": [
            {"name": "auction_id", "type": "integer"},
            {"name": "product_code", "type": "string"},
            {"name": "accepted", "type": "boolean"},
        ],
        "primaryKey": ["auction_id"],
    }

    sql, params, projected = build_search(
        table_ref="`p.d.r`",
        schema=schema,
        include_updated_at=True,
        fields=["auction_id", "product_code"],
        filters={"product_code": "DCL", "accepted": True},
        q="apple",
        distinct=False,
        sort="auction_id desc",
        limit=100,
        offset=25,
    )

    assert sql.startswith("SELECT `auction_id`, `product_code` FROM `p.d.r` AS _src")
    assert "WHERE `product_code` = @f0 AND `accepted` = @f1" in sql
    assert "SEARCH(_src, @f2)" in sql
    # ORDER BY references the underlying table column (`_src.<col>`) so the
    # FORMAT_TIMESTAMP projection alias for datetime columns doesn't shadow
    # the native value at sort time.
    assert "ORDER BY _src.`auction_id` DESC" in sql
    assert sql.rstrip().endswith("LIMIT 100 OFFSET 25")
    # Parameter types track the schema (STRING / BOOL / STRING for q).
    by_name = {p.name: p for p in params}
    assert by_name["f0"].type_ == "STRING"
    assert by_name["f0"].value == "DCL"
    assert by_name["f1"].type_ == "BOOL"
    assert by_name["f1"].value is True
    assert by_name["f2"].type_ == "STRING"
    assert by_name["f2"].value == "apple"
    # Result schema reflects the projection, in user-specified order.
    assert [f["name"] for f in projected["fields"]] == [
        "auction_id",
        "product_code",
    ]


def test_build_search_in_clause_for_list_filter() -> None:
    """Filter value as a list → `col IN UNNEST(@p)` with an ARRAY param."""
    from datastore.infrastructure.engines.bigquery.search import build_search

    schema = {"fields": [{"name": "id", "type": "integer"}]}
    sql, params, _ = build_search(
        table_ref="`p.d.r`",
        schema=schema,
        include_updated_at=False,
        fields=None,
        filters={"id": [1, 2, 3]},
        q=None,
        distinct=False,
        sort=None,
        limit=10,
        offset=0,
    )
    assert "`id` IN UNNEST(@f0)" in sql
    assert params[0].array_type == "INT64"
    assert params[0].values == [1, 2, 3]


def test_build_search_default_sort_is_id_asc() -> None:
    """No `sort` → `_id ASC`. `_id` is always projected by default so
    this is well-defined."""
    from datastore.infrastructure.engines.bigquery.search import build_search

    schema = {"fields": [{"name": "x", "type": "integer"}]}
    sql, _, _ = build_search(
        table_ref="`p.d.r`",
        schema=schema,
        include_updated_at=False,
        fields=None,
        filters=None,
        q=None,
        distinct=False,
        sort=None,
        limit=10,
        offset=0,
    )
    assert "ORDER BY _src.`_id` ASC" in sql


def test_build_search_rejects_unknown_columns() -> None:
    """`fields`, `sort`, `filters`, and dict-`q` all validate column
    names against the schema — closing the SQL-injection vector on the
    identifier-inlined slots."""
    from datastore.infrastructure.engines.bigquery.search import build_search

    schema = {"fields": [{"name": "a", "type": "integer"}]}
    kwargs = dict(
        table_ref="`p.d.r`",
        schema=schema,
        include_updated_at=False,
        filters=None,
        q=None,
        distinct=False,
        sort=None,
        limit=10,
        offset=0,
    )
    with pytest.raises(ValueError, match="fields references unknown"):
        build_search(fields=["ghost"], **kwargs)
    with pytest.raises(ValueError, match="sort references unknown"):
        build_search(fields=None, **{**kwargs, "sort": "ghost asc"})
    with pytest.raises(ValueError, match="filters references unknown"):
        build_search(fields=None, **{**kwargs, "filters": {"ghost": 1}})
    with pytest.raises(ValueError, match="q references unknown"):
        build_search(fields=None, **{**kwargs, "q": {"ghost": "x"}})


def test_build_search_rejects_filters_on_json_columns() -> None:
    """JSON/array/geojson columns have no clean equality in BQ — reject
    early so the caller gets a 400 rather than a 500 from BigQuery."""
    from datastore.infrastructure.engines.bigquery.search import build_search

    schema = {"fields": [{"name": "blob", "type": "object"}]}
    with pytest.raises(ValueError, match="JSON/array/geojson"):
        build_search(
            table_ref="`p.d.r`",
            schema=schema,
            include_updated_at=False,
            fields=None,
            filters={"blob": {"k": "v"}},
            q=None,
            distinct=False,
            sort=None,
            limit=10,
            offset=0,
        )


def test_needs_count_query_only_when_filtering_or_distinct() -> None:
    """Unfiltered + non-distinct search → backend takes the cheap
    `__TABLES__`/`_count_rows` path; otherwise must run a real COUNT."""
    from datastore.infrastructure.engines.bigquery.search import (
        needs_count_query,
    )

    assert needs_count_query(filters=None, q=None, distinct=False) is False
    assert needs_count_query(filters={"a": 1}, q=None, distinct=False) is True
    assert needs_count_query(filters=None, q="x", distinct=False) is True
    assert needs_count_query(filters=None, q=None, distinct=True) is True


# --- backend.search() orchestration ---------------------------------------


def test_search_returns_projection_schema_and_lazy_rows(
    mock_client: MagicMock,
) -> None:
    """End-to-end through `BigQueryBackend.search`: builds the SELECT,
    submits the search + count jobs (filtered → count is a real query,
    not `_count_rows`), yields tuples in projection order, and pipes
    the projected schema back to the streaming writer."""
    schema = {
        "fields": [
            {"name": "auction_id", "type": "integer"},
            {"name": "product_code", "type": "string"},
        ],
        "primaryKey": ["auction_id"],
    }
    backend = _backend_with_schema(mock_client, schema)

    # Distinct jobs for search + count; each yields its own .result().
    search_job = MagicMock()
    search_row = MagicMock()
    search_row.values.return_value = (1, "DCL")
    search_job.result.return_value = iter([search_row])

    count_job = MagicMock()
    count_row = MagicMock()
    count_row.__getitem__.side_effect = lambda k: 1 if k == "n" else None
    count_job.result.return_value = [count_row]

    mock_client.query.side_effect = [count_job, search_job]

    result = backend.search(
        resource_id="res-1",
        filters={"product_code": "DCL"},
        q=None,
        distinct=False,
        plain=True,
        language="english",
        limit=100,
        offset=0,
        fields=["auction_id", "product_code"],
        sort=None,
        include_total=True,
    )

    # Count query fires first (queued before search so both run in
    # parallel; this caller awaits search before count).
    assert mock_client.query.call_count == 2
    count_sql = mock_client.query.call_args_list[0][0][0]
    search_sql = mock_client.query.call_args_list[1][0][0]
    assert count_sql.startswith("SELECT COUNT(*) AS n FROM (")
    assert search_sql.startswith(
        "SELECT `auction_id`, `product_code` FROM `proj-1.ds-1.res-1` AS _src"
    )
    assert result.total == 1
    # `records` is a generator — assert lazy by exhausting it once.
    rows = list(result.records)
    assert rows == [(1, "DCL")]
    # Projected schema is what the writer needs to label columns.
    assert [f["name"] for f in result.schema["fields"]] == [
        "auction_id",
        "product_code",
    ]


def test_search_unfiltered_uses_cheap_row_count(
    mock_client: MagicMock,
) -> None:
    """No filters, no q, no distinct → backend skips the filtered
    COUNT subquery and falls back to the cheap row-count helper. Two
    `client.query` calls land in this order: (1) the search SELECT,
    (2) `_count_rows`'s `SELECT COUNT(*) FROM target`. Neither wraps
    the data table in a subquery."""
    schema = {"fields": [{"name": "a", "type": "integer"}]}
    backend = _backend_with_schema(mock_client, schema)

    search_job = MagicMock()
    search_job.result.return_value = iter([])
    count_job = MagicMock()
    cnt = MagicMock()
    cnt.__getitem__.side_effect = lambda k: 42 if k == "n" else None
    count_job.result.return_value = [cnt]

    mock_client.query.side_effect = [search_job, count_job]

    result = backend.search(
        resource_id="res-1",
        filters=None,
        q=None,
        distinct=False,
        plain=True,
        language="english",
        limit=10,
        offset=0,
        fields=None,
        sort=None,
        include_total=True,
    )

    assert mock_client.query.call_count == 2
    sqls = [call.args[0] for call in mock_client.query.call_args_list]
    # `_updated_at` rides along in default projection because the
    # MagicMock config returns truthy for `INCLUDE_UPDATED_AT`.
    # `_updated_at` is a `datetime` column → projection now wraps it in
    # FORMAT_TIMESTAMP (UTC, no fractional, no offset) so the search
    # response matches the dump endpoint's timestamp shape.
    assert sqls[0].startswith(
        "SELECT `_id`, `a`, "
        "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%S', `_updated_at`, 'UTC') "
        "AS `_updated_at` FROM `proj-1.ds-1.res-1` AS _src"
    )
    assert sqls[1] == ("SELECT COUNT(*) AS n FROM `proj-1.ds-1.res-1`")
    # No filtered count subquery anywhere.
    assert not any("FROM (SELECT" in s for s in sqls)
    assert result.total == 42


def test_search_raises_not_found_for_undeclared_resource(
    mock_client: MagicMock,
) -> None:
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    with pytest.raises(NotFoundError, match="not found"):
        backend.search(
            resource_id="ghost",
            filters=None,
            q=None,
            distinct=False,
            plain=True,
            language="english",
            limit=10,
            offset=0,
            fields=None,
            sort=None,
            include_total=False,
        )
    mock_client.query.assert_not_called()


def test_search_translates_builder_error_to_validation_error(
    mock_client: MagicMock,
) -> None:
    """Builder `ValueError` (unknown column, etc.) becomes a clean
    `ValidationError` — caller gets 400, never reaches BigQuery."""
    schema = {"fields": [{"name": "a", "type": "integer"}]}
    backend = _backend_with_schema(mock_client, schema)

    with pytest.raises(ValidationError, match="unknown column"):
        backend.search(
            resource_id="res-1",
            filters=None,
            q=None,
            distinct=False,
            plain=True,
            language="english",
            limit=10,
            offset=0,
            fields=["ghost"],
            sort=None,
            include_total=False,
        )
    mock_client.query.assert_not_called()


# --- delete() -------------------------------------------------------------


def test_delete_with_no_filters_or_fields_drops_table(
    mock_client: MagicMock,
) -> None:
    """Both `filters` and `fields` omitted → `DROP TABLE`. Metadata
    lives on the table itself, so the drop removes both at once —
    no follow-up metadata cleanup needed."""
    schema = {"fields": [{"name": "id", "type": "integer"}]}
    backend = _backend_with_schema(mock_client, schema)

    backend.delete("res-1", filters=None, fields=None)

    assert mock_client.query.call_count == 1
    sql = mock_client.query.call_args[0][0]
    assert sql == "DROP TABLE IF EXISTS `proj-1.ds-1.res-1`"


def test_delete_with_empty_filters_deletes_all_rows(
    mock_client: MagicMock,
) -> None:
    """`filters={}` → `DELETE FROM … WHERE TRUE`. Table (and its
    metadata) survive; only rows go."""
    schema = {"fields": [{"name": "id", "type": "integer"}]}
    backend = _backend_with_schema(mock_client, schema)

    backend.delete("res-1", filters={}, fields=None)

    sql = mock_client.query.call_args[0][0]
    assert sql == "DELETE FROM `proj-1.ds-1.res-1` WHERE TRUE"


def test_delete_with_filters_binds_typed_parameters(
    mock_client: MagicMock,
) -> None:
    """Populated `filters` produces parameterised SQL bound to the
    column's type from the stored schema (no inlined values, no
    string-vs-int confusion at the BQ layer)."""
    schema = {
        "fields": [
            {"name": "auction_id", "type": "integer"},
            {"name": "accepted", "type": "boolean"},
        ],
        "primaryKey": ["auction_id"],
    }
    backend = _backend_with_schema(mock_client, schema)

    backend.delete(
        "res-1",
        filters={"auction_id": 144, "accepted": False},
        fields=None,
    )

    sql_arg, kwargs = mock_client.query.call_args
    sql = sql_arg[0]
    assert sql.startswith("DELETE FROM `proj-1.ds-1.res-1` WHERE ")
    assert "`auction_id` = @f0" in sql
    assert "`accepted` = @f1" in sql
    params = {p.name: (p.value, p.type_) for p in kwargs["job_config"].query_parameters}
    assert params == {"f0": (144, "INT64"), "f1": (False, "BOOL")}


def test_delete_with_fields_drops_columns_and_refreshes_options(
    mock_client: MagicMock,
) -> None:
    """`fields=[…]` → `ALTER TABLE DROP COLUMN …` (one ALTER, multiple
    clauses) followed by a `SET OPTIONS` that rewrites the table-level
    metadata without the dropped column names. Two SQL calls total —
    BigQuery refuses to mix column actions and SET OPTIONS."""
    schema = {
        "fields": [
            {"name": "id", "type": "integer"},
            {"name": "extra", "type": "string"},
            {"name": "obsolete", "type": "string"},
        ],
        "primaryKey": ["id"],
    }
    backend = _backend_with_schema(mock_client, schema)

    result = backend.delete("res-1", filters=None, fields=["extra", "obsolete"])

    # The resulting schema (minus the dropped columns) is returned so the
    # response can echo the table's shape after the drop.
    assert result.schema == {
        "fields": [{"name": "id", "type": "integer"}],
        "primaryKey": ["id"],
    }

    assert mock_client.query.call_count == 2
    drop_sql = mock_client.query.call_args_list[0].args[0]
    opts_sql = mock_client.query.call_args_list[1].args[0]
    assert drop_sql == (
        "ALTER TABLE `proj-1.ds-1.res-1` DROP COLUMN `extra`, DROP COLUMN `obsolete`"
    )
    assert opts_sql.startswith("ALTER TABLE `proj-1.ds-1.res-1` SET OPTIONS(")
    # Refreshed table metadata only references surviving fields + PK.
    assert '"primaryKey":["id"]' in opts_sql
    assert '"name":"id"' in opts_sql
    assert '"extra"' not in opts_sql
    assert '"obsolete"' not in opts_sql


def test_delete_rejects_dropping_primary_key_columns(
    mock_client: MagicMock,
) -> None:
    """Dropping a PK column would silently break every subsequent
    upsert; the engine refuses up front rather than letting the user
    discover this later."""
    schema = {
        "fields": [
            {"name": "id", "type": "integer"},
            {"name": "label", "type": "string"},
        ],
        "primaryKey": ["id"],
    }
    backend = _backend_with_schema(mock_client, schema)

    with pytest.raises(ValidationError, match="primary-key"):
        backend.delete("res-1", filters=None, fields=["id"])
    mock_client.query.assert_not_called()


def test_delete_rejects_dropping_system_columns(
    mock_client: MagicMock,
) -> None:
    """`_id` / `_updated_at` are engine-managed; the API can't drop
    them. Caught as ValidationError before any DDL runs."""
    schema = {"fields": [{"name": "id", "type": "integer"}]}
    backend = _backend_with_schema(mock_client, schema)

    with pytest.raises(ValidationError, match="system column"):
        backend.delete("res-1", filters=None, fields=["_id"])
    mock_client.query.assert_not_called()


def test_delete_rejects_unknown_fields(mock_client: MagicMock) -> None:
    schema = {"fields": [{"name": "id", "type": "integer"}]}
    backend = _backend_with_schema(mock_client, schema)

    with pytest.raises(ValidationError, match="unknown column"):
        backend.delete("res-1", filters=None, fields=["ghost"])
    mock_client.query.assert_not_called()


def test_delete_rejects_unknown_filter_columns(mock_client: MagicMock) -> None:
    """Filter column validation happens in `lib.delete_sql`; the
    ValueError is converted to ValidationError before BigQuery is hit."""
    schema = {"fields": [{"name": "id", "type": "integer"}]}
    backend = _backend_with_schema(mock_client, schema)

    with pytest.raises(ValidationError, match="unknown column"):
        backend.delete("res-1", filters={"ghost": 1}, fields=None)
    mock_client.query.assert_not_called()


def test_delete_rejects_filters_on_json_columns(mock_client: MagicMock) -> None:
    schema = {"fields": [{"name": "blob", "type": "object"}]}
    backend = _backend_with_schema(mock_client, schema)

    with pytest.raises(ValidationError, match="JSON/array/geojson"):
        backend.delete("res-1", filters={"blob": {"k": "v"}}, fields=None)


def test_delete_raises_not_found_for_undeclared_resource(
    mock_client: MagicMock,
) -> None:
    backend = _backend(mock_client)
    backend._read_schema = MagicMock(return_value=None)

    with pytest.raises(NotFoundError, match="not declared"):
        backend.delete("ghost", filters=None, fields=None)
    mock_client.query.assert_not_called()


# --- search_sql() ---------------------------------------------------------


def _ro_backend(client: MagicMock) -> BigQueryBackend:
    """Read-only engine — what `search_sql` should always run against.
    The mode-flag check is defense in depth; the load-bearing guard is
    the RO credential bound at `build_client`."""
    b = BigQueryBackend(mode="ro")
    b.client = client
    b.config = MagicMock()
    b.config.BIGQUERY_PROJECT = "proj-1"
    b.config.BIGQUERY_DATASET = "ds-1"
    b.config.BIGQUERY_USE_QUERY_CACHE = True
    return b


def test_search_sql_streams_rows_with_result_schema(
    mock_client: MagicMock,
) -> None:
    """Result schema comes from BigQuery's job schema (BQ types mapped
    back to Frictionless); rows arrive as tuples in column order."""
    backend = _ro_backend(mock_client)

    bq_schema = [
        MagicMock(name="day", field_type="DATE"),
        MagicMock(name="avg", field_type="FLOAT64"),
        MagicMock(name="count", field_type="INT64"),
    ]
    # MagicMock binds `name` as kwarg-to-MagicMock-name, not to attr —
    # set it explicitly so `field.name` returns the column name.
    for sf, n in zip(bq_schema, ("day", "avg", "count"), strict=True):
        sf.name = n

    row_iter = MagicMock()
    row_iter.schema = bq_schema
    row1 = MagicMock()
    row1.values.return_value = ("2025-11-04", 47.82, 2)
    row2 = MagicMock()
    row2.values.return_value = ("2025-11-05", 51.10, 1)
    row_iter.__iter__.return_value = iter([row1, row2])

    data_job = MagicMock()
    data_job.result.return_value = row_iter
    # COUNT(*) returns the unbounded filtered total — distinct from
    # the data page's row count (which would only be the page size).
    count_row = MagicMock()
    count_row.__getitem__.side_effect = lambda k: 42 if k == "n" else None
    count_job = MagicMock()
    count_job.result.return_value = [count_row]
    # COUNT is submitted first, then the data query.
    mock_client.query.side_effect = [count_job, data_job]

    result = backend.search_sql(
        "SELECT day, avg, count FROM x LIMIT 100",
        limit=100,
    )

    # Two queries fire. For this unfiltered plain SELECT the total comes
    # from a bare `COUNT(*)` on the source table (a BigQuery metadata
    # read, 0 bytes scanned — `INFORMATION_SCHEMA.TABLE_STORAGE` is
    # region-scoped so a project.dataset ref 404s).
    assert mock_client.query.call_count == 2
    count_sql, data_sql = (
        mock_client.query.call_args_list[0][0][0],
        mock_client.query.call_args_list[1][0][0],
    )
    assert count_sql == "SELECT COUNT(*) AS n FROM `proj-1.ds-1.x`"
    assert "`proj-1`" in data_sql
    assert "`ds-1`" in data_sql
    assert "FROM `proj-1`.`ds-1`.x" in data_sql
    # Total is the metadata row count (parametrised mock returns 42).
    assert result.total == 42
    # Frictionless types come back from the BQ type map.
    assert result.schema == {
        "fields": [
            {"name": "day", "type": "date"},
            {"name": "avg", "type": "number"},
            {"name": "count", "type": "integer"},
        ],
    }
    # Records iterator is lazy — exhaust to verify shape.
    assert list(result.records) == [
        ("2025-11-04", 47.82, 2),
        ("2025-11-05", 51.10, 1),
    ]


def test_search_sql_bounds_rows_by_limit(mock_client: MagicMock) -> None:
    """A SELECT without an embedded LIMIT can't run forever — the
    engine caps output at the service-supplied `limit` via islice."""
    backend = _ro_backend(mock_client)

    rows = []
    for i in range(10):
        r = MagicMock()
        r.values.return_value = (i,)
        rows.append(r)
    sf = MagicMock(field_type="INT64")
    sf.name = "n"
    row_iter = MagicMock()
    row_iter.schema = [sf]
    row_iter.__iter__.return_value = iter(rows)

    data_job = MagicMock()
    data_job.result.return_value = row_iter
    count_row = MagicMock()
    count_row.__getitem__.side_effect = lambda k: 10 if k == "n" else None
    count_job = MagicMock()
    count_job.result.return_value = [count_row]
    mock_client.query.side_effect = [count_job, data_job]

    result = backend.search_sql("SELECT n FROM x", limit=3)
    assert list(result.records) == [(0,), (1,), (2,)]
    # Filtered total is the unbounded count, not the page size.
    assert result.total == 10


def test_search_sql_refuses_to_run_on_rw_engine() -> None:
    """Defense-in-depth: if a misconfigured caller routes search_sql to
    the rw engine, the engine refuses before submitting the query —
    RO credentials are the actual safety, this is the smoke alarm."""
    client = MagicMock()
    b = BigQueryBackend(mode="rw")
    b.client = client
    b.config = MagicMock()
    b.config.BIGQUERY_PROJECT = "proj-1"
    b.config.BIGQUERY_DATASET = "ds-1"

    with pytest.raises(ServerError, match="read-only"):
        b.search_sql("SELECT 1", limit=10)
    client.query.assert_not_called()


def test_search_sql_translates_bq_error_to_server_error(
    mock_client: MagicMock,
) -> None:
    """A BQ-side failure (bad SQL, permission denied, …) surfaces as
    `ServerError`, never as a raw google.api_core exception.

    Two jobs fire (COUNT + data); both error. The data-job error is
    the one promoted to ServerError since rows are the primary
    deliverable; COUNT failures alone degrade total to None instead.
    """
    backend = _ro_backend(mock_client)
    mock_client.query.side_effect = RuntimeError("syntax error at line 1")

    with pytest.raises(ServerError, match="search_sql failed"):
        backend.search_sql("SELECT bogus", limit=10)


def test_search_sql_filtered_uses_count_subquery(
    mock_client: MagicMock,
) -> None:
    """SQL with a WHERE clause can't take the free metadata path —
    fall back to `SELECT COUNT(*) FROM (<inner>)` which gives the
    actual filtered total."""
    backend = _ro_backend(mock_client)

    sf = MagicMock(field_type="INT64")
    sf.name = "n"
    row_iter = MagicMock()
    row_iter.schema = [sf]
    row_iter.__iter__.return_value = iter([])

    data_job = MagicMock()
    data_job.result.return_value = row_iter
    count_row = MagicMock()
    count_row.__getitem__.side_effect = lambda k: 7 if k == "n" else None
    count_job = MagicMock()
    count_job.result.return_value = [count_row]
    mock_client.query.side_effect = [count_job, data_job]

    result = backend.search_sql(
        "SELECT n FROM x WHERE n > 5 LIMIT 10",
        limit=10,
    )

    count_sql = mock_client.query.call_args_list[0][0][0]
    # Filtered query → subquery COUNT, no INFORMATION_SCHEMA path.
    assert count_sql.startswith("SELECT COUNT(*) AS n FROM (")
    assert "INFORMATION_SCHEMA" not in count_sql
    assert result.total == 7


def test_search_sql_aggregate_uses_count_subquery(
    mock_client: MagicMock,
) -> None:
    """Queries with aggregates (GROUP BY, COUNT(), …) collapse rows —
    the free metadata path would give the source table's row count,
    not the result row count. Use COUNT subquery."""
    backend = _ro_backend(mock_client)

    sf = MagicMock(field_type="INT64")
    sf.name = "n"
    row_iter = MagicMock()
    row_iter.schema = [sf]
    row_iter.__iter__.return_value = iter([])
    data_job = MagicMock()
    data_job.result.return_value = row_iter
    cnt = MagicMock()
    cnt.__getitem__.side_effect = lambda k: 2 if k == "n" else None
    count_job = MagicMock()
    count_job.result.return_value = [cnt]
    mock_client.query.side_effect = [count_job, data_job]

    result = backend.search_sql(
        "SELECT category, COUNT(*) FROM x GROUP BY category LIMIT 10",
        limit=10,
    )
    count_sql = mock_client.query.call_args_list[0][0][0]
    assert "INFORMATION_SCHEMA" not in count_sql
    assert count_sql.startswith("SELECT COUNT(*) AS n FROM (")
    assert result.total == 2


def test_search_sql_total_falls_back_to_none_when_count_fails(
    mock_client: MagicMock,
) -> None:
    """If COUNT errors but the data query succeeds, the user still
    gets their rows — `total` degrades to None instead of failing
    the whole request. Pagination links then drop `next` /
    `total_pages`, matching the "unknown total" rules in
    `_build_sql_pagination_links`."""
    backend = _ro_backend(mock_client)

    sf = MagicMock(field_type="INT64")
    sf.name = "n"
    row_iter = MagicMock()
    row_iter.schema = [sf]
    row_iter.__iter__.return_value = iter([])

    data_job = MagicMock()
    data_job.result.return_value = row_iter
    count_job = MagicMock()
    count_job.result.side_effect = RuntimeError("count failed")
    mock_client.query.side_effect = [count_job, data_job]

    result = backend.search_sql("SELECT n FROM x LIMIT 10", limit=10)
    assert result.total is None
    assert list(result.records) == []


def test_search_sql_placeholder_mode_returns_empty(
    mock_client: MagicMock,
) -> None:
    """No client (no GCP creds) → empty result, no exception. Lets the
    unit suite drive `search_sql_datastore` without a real backend."""
    backend = BigQueryBackend(mode="ro")
    backend.client = None

    result = backend.search_sql("SELECT 1", limit=10)
    assert result.schema == {"fields": []}
    assert list(result.records) == []
    mock_client.query.assert_not_called()


# --- qualify_table_refs() -------------------------------------------------


def test_qualify_table_refs_prepends_project_dataset() -> None:
    """User refers to tables by raw resource_id; the qualifier prepends
    `project.dataset` and emits BigQuery-dialect SQL with backticks."""
    from datastore.infrastructure.engines.bigquery.lib import (
        qualify_table_refs,
    )

    out = qualify_table_refs(
        'SELECT * FROM "c6153a74-43cb-4edf-8bdf-bb664feca937" LIMIT 10',
        project="my-project",
        dataset="my_dataset",
    )
    assert "`my-project`.`my_dataset`.`c6153a74-43cb-4edf-8bdf-bb664feca937`" in out
    assert out.endswith("LIMIT 10")


def test_qualify_table_refs_handles_joins() -> None:
    """Both sides of a JOIN get qualified independently."""
    from datastore.infrastructure.engines.bigquery.lib import (
        qualify_table_refs,
    )

    out = qualify_table_refs(
        'SELECT a.id FROM "tbl_a" a JOIN "tbl_b" b ON a.id = b.id LIMIT 10',
        project="p",
        dataset="d",
    )
    assert "`p`.`d`.`tbl_a`" in out
    assert "`p`.`d`.`tbl_b`" in out


def test_qualify_table_refs_skips_cte_aliases() -> None:
    """CTE aliases are inline, not external tables — leave them alone."""
    from datastore.infrastructure.engines.bigquery.lib import (
        qualify_table_refs,
    )

    out = qualify_table_refs(
        "WITH t AS (SELECT 1 AS a) SELECT * FROM t LIMIT 10",
        project="p",
        dataset="d",
    )
    assert "`p`.`d`.`t`" not in out
    # CTE name `t` survives unqualified.
    assert " FROM t " in out or " FROM `t` " in out


def test_qualify_table_refs_leaves_already_qualified_refs_alone() -> None:
    """If a caller fully-qualifies a ref, don't double-prefix."""
    from datastore.infrastructure.engines.bigquery.lib import (
        qualify_table_refs,
    )

    out = qualify_table_refs(
        "SELECT * FROM other_project.other_dataset.tbl LIMIT 10",
        project="p",
        dataset="d",
    )
    assert "`p`.`d`.`other_project`" not in out
    assert "other_project" in out and "other_dataset" in out
    assert "tbl" in out


# --- query-results cache on read paths ------------------------------------
#
# BigQuery's built-in query cache makes identical, deterministic SELECTs
# free + fast on the second call. The default is on at the API, but every
# read site funnels its `QueryJobConfig` through `_read_job_config` so
# the flag is explicit in the code AND the `BIGQUERY_USE_QUERY_CACHE`
# opt-out actually flows through. These tests pin that contract.


def _job_config_kwarg(call) -> Any:
    """Pull `job_config` from a `client.query(...)` call regardless of
    whether it rode as a kwarg or as the second positional arg."""
    if "job_config" in call.kwargs:
        return call.kwargs["job_config"]
    return call.args[1] if len(call.args) > 1 else None


def test_search_passes_use_query_cache_true_on_data_and_count_jobs(
    mock_client: MagicMock,
) -> None:
    schema = {
        "fields": [
            {"name": "auction_id", "type": "integer"},
            {"name": "product_code", "type": "string"},
        ],
        "primaryKey": ["auction_id"],
    }
    backend = _backend_with_schema(mock_client, schema)

    # Filtered search → triggers both COUNT and SELECT submits.
    search_job = MagicMock()
    search_job.result.return_value = iter([])
    count_job = MagicMock()
    cnt = MagicMock()
    cnt.__getitem__.side_effect = lambda k: 0 if k == "n" else None
    count_job.result.return_value = [cnt]
    mock_client.query.side_effect = [count_job, search_job]

    backend.search(
        resource_id="res-1",
        filters={"product_code": "DCL"},
        q=None,
        distinct=False,
        plain=True,
        language="english",
        limit=10,
        offset=0,
        fields=["auction_id"],
        sort=None,
        include_total=True,
    )

    assert mock_client.query.call_count == 2
    for call in mock_client.query.call_args_list:
        cfg = _job_config_kwarg(call)
        assert cfg is not None, "search must pass a QueryJobConfig"
        assert cfg.use_query_cache is True


def test_search_sql_passes_use_query_cache_true_on_data_and_count_jobs(
    mock_client: MagicMock,
) -> None:
    backend = _ro_backend(mock_client)

    # Data result: empty iter with a minimal schema.
    sf = MagicMock(field_type="INT64")
    sf.name = "n"
    row_iter = MagicMock()
    row_iter.schema = [sf]
    row_iter.__iter__.return_value = iter([])
    data_job = MagicMock()
    data_job.result.return_value = row_iter
    count_job = MagicMock()
    count_job.result.return_value = []
    # COUNT submitted first (non-blocking), then DATA.
    mock_client.query.side_effect = [count_job, data_job]

    backend.search_sql(
        "SELECT n FROM res1 WHERE n > 0 LIMIT 10",
        limit=10,
    )

    assert mock_client.query.call_count == 2
    for call in mock_client.query.call_args_list:
        cfg = _job_config_kwarg(call)
        assert cfg is not None, "search_sql must pass a QueryJobConfig"
        assert cfg.use_query_cache is True


def test_info_count_rows_passes_use_query_cache_true(
    mock_client: MagicMock,
) -> None:
    """`datastore_info` calls `_count_rows`, which issues
    `SELECT COUNT(*) FROM <table>`. That SELECT must ride the cache."""
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}]},
    )
    count_row = MagicMock()
    count_row.__getitem__.side_effect = lambda k: 7 if k == "n" else None
    mock_client.query.return_value.result.return_value = [count_row]

    backend.info("res-1")

    # `_count_rows` is the only `client.query` call in `info()`'s path
    # (metadata is mocked) — assert its job_config carries the flag.
    assert mock_client.query.call_count == 1
    cfg = _job_config_kwarg(mock_client.query.call_args)
    assert cfg is not None, "_count_rows must pass a QueryJobConfig"
    assert cfg.use_query_cache is True


def test_use_query_cache_respects_config_opt_out(
    mock_client: MagicMock,
) -> None:
    """`BIGQUERY_USE_QUERY_CACHE=False` flows through to the wire so
    integration tests / freshness-sensitive deployments can force a
    fresh scan."""
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "integer"}]},
    )
    backend.config.BIGQUERY_USE_QUERY_CACHE = False
    count_row = MagicMock()
    count_row.__getitem__.side_effect = lambda k: 0 if k == "n" else None
    mock_client.query.return_value.result.return_value = [count_row]

    backend.info("res-1")

    cfg = _job_config_kwarg(mock_client.query.call_args)
    assert cfg.use_query_cache is False


# --- search_sql error classification ----------------------------------------


class _BQError(Exception):
    """Stand-in for a `google.api_core` exception: reason in `errors`."""

    def __init__(self, message: str, reason: str) -> None:
        super().__init__(message)
        self.errors = [{"reason": reason, "message": message}]


def _ro_backend(mock_client: MagicMock) -> BigQueryBackend:
    b = _backend(mock_client)
    b.mode = "ro"
    b.config.BIGQUERY_TRANSLATE_PG_SQL = False
    return b


def test_search_sql_on_dropped_table_is_not_found(mock_client: MagicMock) -> None:
    """A deleted resource's table is gone; search_sql must 404 like
    datastore_search / datastore_info, not 400 with a schema hint."""
    rid = "fe0d187a-aa73-44ff-9b1e-000000000000"
    mock_client.query.return_value.result.side_effect = _BQError(
        f"404 Not found: Table proj-1:ds-1.{rid} was not found in location EU",
        "notFound",
    )
    backend = _ro_backend(mock_client)

    with pytest.raises(NotFoundError) as exc:
        backend.search_sql(f'SELECT * FROM "{rid}"', limit=10)
    assert exc.value.message == f"resource {rid!r} not found."


def test_search_sql_unknown_column_stays_validation_error(
    mock_client: MagicMock,
) -> None:
    mock_client.query.return_value.result.side_effect = _BQError(
        "400 Unrecognized name: nope at [1:8]", "invalidQuery"
    )
    backend = _ro_backend(mock_client)

    with pytest.raises(ValidationError, match="check column names"):
        backend.search_sql('SELECT nope FROM "res-1"', limit=10)


# --- yearmonth → 'YYYY-MM' --------------------------------------------------


def test_array_stays_json_and_yearmonth_is_string() -> None:
    from datastore.infrastructure.engines.bigquery.types import bigquery_type

    assert bigquery_type("array") == "JSON"
    assert bigquery_type("yearmonth") == "STRING"


def test_insert_normalises_yearmonth_to_canonical_form() -> None:
    from datastore.infrastructure.engines.bigquery.lib import insert_sql

    sql = insert_sql("`p.d.t`", {"fields": [{"name": "period", "type": "yearmonth"}]})
    assert "FORMAT_DATE('%Y-%m', PARSE_DATE('%Y-%m', JSON_VALUE(r, '$.period')))" in sql


def test_schema_accepts_yearmonth_but_not_a_custom_format_or_list() -> None:
    from datastore.schemas.validators import validate_frictionless_schema

    # Frictionless 5.19 rejects `list` itself; 5.21 accepts it and our own
    # allowed-type check rejects it. Either way the schema is refused.
    with pytest.raises(ValueError, match="unsupported type 'list'|\"list\" is not supported"):
        validate_frictionless_schema({"fields": [{"name": "tags", "type": "list"}]})

    ok = {
        "fields": [
            {"name": "period", "type": "yearmonth"},
            {"name": "p2", "type": "yearmonth", "format": "default"},
        ]
    }
    assert validate_frictionless_schema(ok) == ok
    with pytest.raises(ValueError, match="custom format"):
        validate_frictionless_schema(
            {"fields": [{"name": "period", "type": "yearmonth", "format": "%m/%Y"}]}
        )


def test_yearmonth_is_read_and_filtered_as_plain_string() -> None:
    from datastore.infrastructure.engines.bigquery.search import build_search

    sql, params, _ = build_search(
        table_ref="`p.d.t`",
        schema={"fields": [{"name": "period", "type": "yearmonth"}]},
        include_updated_at=False,
        fields=["period"],
        filters={"period": "2025-11"},
        q=None,
        distinct=False,
        sort=None,
        limit=10,
        offset=0,
    )
    # No cast on the way out: what was stored is what is returned.
    assert sql.startswith("SELECT `period` FROM")
    assert "`period` = @f0" in sql
    assert params[0].type_ == "STRING"


def test_filters_on_array_columns_are_rejected() -> None:
    from datastore.infrastructure.engines.bigquery.search import build_search

    for ftype in ("array",):
        with pytest.raises(ValueError, match="JSON/array/geojson"):
            build_search(
                table_ref="`p.d.t`",
                schema={"fields": [{"name": "tags", "type": ftype}]},
                include_updated_at=False,
                fields=None,
                filters={"tags": "a"},
                q=None,
                distinct=False,
                sort=None,
                limit=10,
                offset=0,
            )


def test_merge_compares_array_columns_through_to_json_string() -> None:
    from datastore.infrastructure.engines.bigquery.lib import merge_sql

    sql = merge_sql(
        "`p.d.t`",
        {
            "fields": [{"name": "id", "type": "integer"}, {"name": "tags", "type": "array"}],
            "primaryKey": ["id"],
        },
    )
    assert "TO_JSON_STRING(T.`tags`) IS DISTINCT FROM TO_JSON_STRING(S.`tags`)" in sql


def test_bad_yearmonth_value_is_a_validation_error() -> None:
    from datastore.core.exceptions import ServerError
    from datastore.infrastructure.engines.bigquery.backend import _translate_bigquery_error

    exc = ServerError("internal error", detail='Failed to parse input string "2025-13"')
    out = _translate_bigquery_error(exc, "res-1", "insert")
    assert isinstance(out, ValidationError)
    assert "2025-13" in str(out)


# --- geopoint / geojson → GEOGRAPHY, duration → STRING ----------------------

_GEO_SCHEMA: dict[str, Any] = {
    "fields": [
        {"name": "id", "type": "integer"},
        {"name": "loc", "type": "geopoint"},
        {"name": "area", "type": "geojson"},
    ],
    "primaryKey": ["id"],
}


def _geo_search(schema: dict[str, Any], **overrides: Any) -> tuple[str, list, dict]:
    from datastore.infrastructure.engines.bigquery.search import build_search

    kwargs: dict[str, Any] = {
        "table_ref": "`p.d.t`",
        "schema": schema,
        "include_updated_at": False,
        "fields": None,
        "filters": None,
        "q": None,
        "distinct": False,
        "sort": None,
        "limit": 10,
        "offset": 0,
    }
    kwargs.update(overrides)
    return build_search(**kwargs)


def test_geo_types_map_to_geography_and_duration_to_string() -> None:
    from datastore.infrastructure.engines.bigquery.lib import column_defs
    from datastore.infrastructure.engines.bigquery.types import bigquery_type

    assert bigquery_type("geopoint") == "GEOGRAPHY"
    assert bigquery_type("geojson") == "GEOGRAPHY"
    assert bigquery_type("duration") == "STRING"
    defs = column_defs(_GEO_SCHEMA)
    assert "`loc` GEOGRAPHY" in defs
    assert "`area` GEOGRAPHY" in defs


def test_write_builds_geography_values() -> None:
    from datastore.infrastructure.engines.bigquery.lib import insert_sql, merge_sql

    sql = insert_sql("`p.d.t`", _GEO_SCHEMA)
    assert (
        "ST_GEOGPOINT(CAST(TRIM(SPLIT(JSON_VALUE(r, '$.loc'), ',')[SAFE_OFFSET(0)]) AS FLOAT64), "
        "CAST(TRIM(SPLIT(JSON_VALUE(r, '$.loc'), ',')[SAFE_OFFSET(1)]) AS FLOAT64))"
    ) in sql
    assert "ST_GEOGFROMGEOJSON(JSON_QUERY(r, '$.area'), make_valid => TRUE)" in sql

    # GEOGRAPHY has no IS DISTINCT FROM — change detection compares WKT.
    merge = merge_sql("`p.d.t`", _GEO_SCHEMA)
    assert "ST_ASTEXT(T.`loc`) IS DISTINCT FROM ST_ASTEXT(S.`loc`)" in merge
    assert "ST_ASTEXT(T.`area`) IS DISTINCT FROM ST_ASTEXT(S.`area`)" in merge


def test_search_reads_geography_back_in_frictionless_shape() -> None:
    sql, _, result_schema = _geo_search(_GEO_SCHEMA)
    assert (
        "CONCAT(CAST(ROUND(ST_X(`loc`), 9) AS STRING), ', ', "
        "CAST(ROUND(ST_Y(`loc`), 9) AS STRING)) AS `loc`"
    ) in sql
    assert "PARSE_JSON(ST_ASGEOJSON(`area`)) AS `area`" in sql
    types = [f["type"] for f in result_schema["fields"]]
    assert types == ["integer", "integer", "geopoint", "geojson"]


def test_geography_columns_cannot_be_filtered_or_sorted() -> None:
    for col in ("loc", "area"):
        with pytest.raises(ValueError, match="filters cannot target"):
            _geo_search(_GEO_SCHEMA, filters={col: "x"})
        with pytest.raises(ValueError, match="sort cannot target"):
            _geo_search(_GEO_SCHEMA, sort=f"{col} asc")


def test_format_select_column_renders_untyped_geography_as_wkt() -> None:
    from datastore.infrastructure.engines.bigquery.lib import format_select_column

    assert format_select_column("g", "GEOGRAPHY") == "ST_ASTEXT(`g`) AS `g`"


def test_storage_schema_keeps_pre_geography_columns_on_the_old_path() -> None:
    from datastore.infrastructure.engines.bigquery.lib import (
        insert_sql,
        legacy_geo_columns,
        storage_schema,
    )

    def col(name: str, field_type: str) -> MagicMock:
        c = MagicMock()
        c.name, c.field_type = name, field_type
        return c

    table = MagicMock()
    table.schema = [col("id", "INT64"), col("loc", "STRING"), col("area", "GEOGRAPHY")]
    legacy = legacy_geo_columns(table)
    assert legacy == frozenset({"id", "loc"})

    view = storage_schema(_GEO_SCHEMA, legacy)
    assert [f["type"] for f in view["fields"]] == ["integer", "string", "geojson"]
    # The declared schema is untouched, and no legacy column → same object.
    assert _GEO_SCHEMA["fields"][1]["type"] == "geopoint"
    assert storage_schema(_GEO_SCHEMA, frozenset({"id"})) is _GEO_SCHEMA

    sql = insert_sql("`p.d.t`", view)
    assert "JSON_VALUE(r, '$.loc')" in sql and "ST_GEOGPOINT" not in sql
    assert "ST_GEOGFROMGEOJSON(JSON_QUERY(r, '$.area')" in sql


def _legacy_geo_table() -> MagicMock:
    """A table created while geopoint → STRING and geojson → JSON."""

    def col(name: str, field_type: str) -> MagicMock:
        c = MagicMock()
        c.name, c.field_type = name, field_type
        return c

    table = MagicMock()
    table.schema = [col("id", "INT64"), col("loc", "STRING"), col("area", "JSON")]
    table.description = json.dumps({"datastore": {"schema": _GEO_SCHEMA}})
    return table


def test_upsert_on_pre_geography_table_writes_string_and_json(mock_client: MagicMock) -> None:
    backend = _backend(mock_client)
    mock_client.get_table.return_value = _legacy_geo_table()

    backend.upsert("res-1", [{"id": 1, "loc": "1, 2", "area": {"type": "Point"}}], "upsert", False)

    sql = mock_client.query.call_args[0][0]
    assert "JSON_VALUE(r, '$.loc') AS `loc`" in sql
    assert "PARSE_JSON(JSON_QUERY(r, '$.area')) AS `area`" in sql
    assert "ST_GEOG" not in sql and "ST_ASTEXT" not in sql


def test_search_on_pre_geography_table_reads_raw_but_reports_declared_types(
    mock_client: MagicMock,
) -> None:
    backend = _backend(mock_client)
    backend.config.INCLUDE_UPDATED_AT = False
    mock_client.get_table.return_value = _legacy_geo_table()

    result = backend.search(
        "res-1", None, None, False, True, "english", 10, 0, ["loc", "area"], None, False
    )

    sql = mock_client.query.call_args[0][0]
    assert sql.startswith("SELECT `loc`, `area` FROM")
    assert [f["type"] for f in result.schema["fields"]] == ["geopoint", "geojson"]


def test_bad_geo_values_are_validation_errors() -> None:
    from datastore.core.exceptions import ServerError
    from datastore.infrastructure.engines.bigquery.backend import _translate_bigquery_error

    point = _translate_bigquery_error(
        ServerError(
            "internal error",
            detail="ST_GeogPoint failed: Latitude must be between -90 and 90 degrees. "
            "Actual value was 95; reason: invalidQuery",
        ),
        "res-1",
        "insert",
    )
    assert isinstance(point, ValidationError)
    assert "Invalid geopoint value: Latitude must be between -90 and 90" in str(point)

    feature = _translate_bigquery_error(
        ServerError(
            "internal error",
            detail="ST_GeogFromGeoJSON failed: GeoJSON reader accepts Geometry objects, "
            "not Feature or FeatureCollection objects; reason: invalidQuery",
        ),
        "res-1",
        "insert",
    )
    assert isinstance(feature, ValidationError)
    assert "Invalid geojson value" in str(feature)


def test_schema_accepts_duration_and_rejects_non_default_geopoint_format() -> None:
    from datastore.schemas.validators import validate_frictionless_schema

    ok = {"fields": [{"name": "d", "type": "duration"}, {"name": "p", "type": "geopoint"}]}
    assert validate_frictionless_schema(ok) == ok
    with pytest.raises(ValueError, match="only the default format"):
        validate_frictionless_schema(
            {"fields": [{"name": "p", "type": "geopoint", "format": "array"}]}
        )


# --- year → INT64 ------------------------------------------------------------


def test_number_write_snaps_to_the_bignumeric_range() -> None:
    """An out-of-range number (`1e+40`) is stored as BIGNUMERIC's max /
    min and an underflowing one (`1e-39`) as ±1e-38, instead of failing
    the write or storing 0; non-numbers still raise via the plain CAST."""
    from datastore.infrastructure.engines.bigquery.lib import insert_sql

    sql = insert_sql("`p.d.t`", {"fields": [{"name": "n", "type": "number"}]})

    assert "BIGNUMERIC '1E-38'" in sql and "BIGNUMERIC '-1E-38'" in sql
    assert "4819967E+38'" in sql and "'-5.7896" in sql
    assert "ELSE CAST(_v AS BIGNUMERIC) END) FROM UNNEST([JSON_VALUE(r, '$.n')]) AS _v)" in sql


def test_unserialisable_numbers_reach_the_cast_as_text() -> None:
    """`1e+400` arrives as float infinity (serialised as `null`) and a
    40-digit integer makes the serialiser raise; both are sent as text
    so the write cast can clamp them."""
    from datastore.infrastructure.engines.bigquery.lib import unserialisable_numbers_as_text

    schema = {"fields": [{"name": "n", "type": "number"}, {"name": "s", "type": "string"}]}
    records = [{"n": float("inf"), "s": "a"}, {"n": float("-inf")}, {"n": 1.5}, {"n": 10**39}]

    out = unserialisable_numbers_as_text(schema, records)

    assert out == [{"n": "inf", "s": "a"}, {"n": "-inf"}, {"n": 1.5}, {"n": "1" + "0" * 39}]
    assert records[0]["n"] == float("inf")  # caller's records untouched


def test_year_is_accepted_stored_as_int64_and_filtered_as_integer() -> None:
    from datastore.infrastructure.engines.bigquery.lib import delete_sql, insert_sql
    from datastore.infrastructure.engines.bigquery.types import bigquery_type
    from datastore.schemas.validators import validate_frictionless_schema

    schema = {"fields": [{"name": "y", "type": "year"}]}
    assert validate_frictionless_schema(schema) == schema
    assert bigquery_type("year") == "INT64"
    assert "CAST(JSON_VALUE(r, '$.y') AS INT64)" in insert_sql("`p.d.t`", schema)

    # The filter parameter must be INT64 too, or BigQuery rejects `INT64 = STRING`.
    _, params, _ = _geo_search(schema, filters={"y": 2025})
    assert params[0].type_ == "INT64"
    _, del_params = delete_sql("`p.d.t`", schema, {"y": [2024, 2025]})
    assert del_params[0].array_type == "INT64"


# --- empty string in a typed column → 400 ------------------------------------


def test_empty_string_in_a_typed_column_is_rejected_like_legacy_ckan(
    mock_client: MagicMock,
) -> None:
    """`""` for a number is a 400 carrying the legacy datastore's wording,
    not a 500 and not a silent NULL."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Invalid BIGNUMERIC value: ; reason: invalidQuery, location: query"
    )
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "number"}], "primaryKey": ["id"]},
    )
    with pytest.raises(ValidationError) as exc:
        backend.upsert("res-1", [{"id": ""}], method="upsert", include_total=False)
    message = str(exc.value)
    assert message.startswith(
        "The data was invalid (for example: a numeric value is out of range "
        "or was inserted into a text field)."
    )
    assert "An empty string is not a valid number" in message


def test_invalid_bignumeric_value_is_a_validation_error(mock_client: MagicMock) -> None:
    """`Invalid BIGNUMERIC value: …` is a 400, not a 500."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 Invalid BIGNUMERIC value: abc; reason: invalidQuery"
    )
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "number"}], "primaryKey": ["id"]},
    )
    with pytest.raises(ValidationError) as exc:
        backend.upsert("res-1", [{"id": "abc"}], method="upsert", include_total=False)
    assert "'abc'" in str(exc.value)
    assert "number" in str(exc.value)


def test_empty_string_error_from_a_script_is_a_validation_error(mock_client: MagicMock) -> None:
    """The CREATE TABLE + INSERT script reports the same failure with a
    statement position and no `;` — value terminated by a newline."""
    mock_client.query.return_value.result.side_effect = RuntimeError(
        "400 GET https://bigquery.googleapis.com/bigquery/v2/projects/p/queries/j"
        "?maxResults=0: Query error: Invalid BIGNUMERIC value:  at [2:1]\n\n"
        "Location: europe-west1\nJob ID: j\n"
    )
    backend = _backend_with_schema(
        mock_client,
        {"fields": [{"name": "id", "type": "number"}], "primaryKey": ["id"]},
    )
    with pytest.raises(ValidationError, match="An empty string is not a valid number"):
        backend.upsert("res-1", [{"id": ""}], method="upsert", include_total=False)


# --- search_sql: schema-aware retry -----------------------------------------
#
# Postgres coerces a quoted literal to the compared column's type and
# BigQuery does not, so client queries such as `"Zone" = '10'` are
# rejected. search_sql retries a rejected query once with the table
# schemas handed to the translator.


def _schema_field(name: str, field_type: str) -> MagicMock:
    field = MagicMock()
    field.name = name
    field.field_type = field_type
    return field


def _rejecting_job() -> MagicMock:
    job = MagicMock()
    job.result.side_effect = _BQError(
        "400 No matching signature for operator = for argument types: NUMERIC, STRING",
        "invalidQuery",
    )
    return job


def _ok_job(rows: list[tuple[Any, ...]]) -> MagicMock:
    row_iter = MagicMock()
    row_iter.schema = []
    mocks = []
    for values in rows:
        row = MagicMock()
        row.values.return_value = values
        mocks.append(row)
    row_iter.__iter__.return_value = iter(mocks)
    job = MagicMock()
    job.result.return_value = row_iter
    return job


def _retry_backend(mock_client: MagicMock) -> BigQueryBackend:
    backend = _ro_backend(mock_client)
    backend.config.BIGQUERY_TRANSLATE_PG_SQL = True
    mock_client.get_table.return_value.schema = [
        _schema_field("Zone", "NUMERIC"),
        _schema_field("Delivery Date", "DATE"),
    ]
    return backend


def _data_queries(mock_client: MagicMock) -> list[str]:
    return [
        call[0][0]
        for call in mock_client.query.call_args_list
        if not call[0][0].startswith("SELECT COUNT(*) AS n")
    ]


def test_search_sql_retries_rejected_query_with_column_types(
    mock_client: MagicMock,
) -> None:
    backend = _retry_backend(mock_client)
    # First attempt: COUNT + rejected data query. Retry: COUNT + good data query.
    mock_client.query.side_effect = [MagicMock(), _rejecting_job(), MagicMock(), _ok_job([(1,)])]

    result = backend.search_sql(
        """SELECT * FROM "res-1" WHERE "Zone" = '10' """
        """AND "Delivery Date" >= '2026-11-28T00:00:00Z'""",
        limit=5,
    )

    assert list(result.records) == [(1,)]
    first, second = _data_queries(mock_client)
    assert "`Zone` = '10'" in first
    assert "`Zone` = 10" in second
    assert "`Delivery Date` >= '2026-11-28'" in second
    mock_client.get_table.assert_called_once_with("proj-1.ds-1.res-1")


def test_search_sql_does_not_look_up_schema_when_query_succeeds(
    mock_client: MagicMock,
) -> None:
    backend = _retry_backend(mock_client)
    mock_client.query.side_effect = [MagicMock(), _ok_job([(1,)])]

    backend.search_sql("""SELECT * FROM "res-1" WHERE "Zone" = '10'""", limit=5)

    mock_client.get_table.assert_not_called()
    assert mock_client.query.call_count == 2


def test_search_sql_keeps_original_error_when_schema_changes_nothing(
    mock_client: MagicMock,
) -> None:
    backend = _retry_backend(mock_client)
    mock_client.query.side_effect = [MagicMock(), _rejecting_job()]

    with pytest.raises(ValidationError, match="check column names"):
        backend.search_sql('SELECT nope FROM "res-1"', limit=10)
    # No second data query: the schema gave the translator nothing to change.
    assert len(_data_queries(mock_client)) == 1


def test_search_sql_keeps_original_error_when_retry_is_rejected_too(
    mock_client: MagicMock,
) -> None:
    backend = _retry_backend(mock_client)
    mock_client.query.side_effect = [MagicMock(), _rejecting_job(), MagicMock(), _rejecting_job()]

    with pytest.raises(ValidationError, match="check column names"):
        backend.search_sql("""SELECT * FROM "res-1" WHERE "Zone" = '10'""", limit=10)
    assert len(_data_queries(mock_client)) == 2


def test_search_sql_keeps_original_error_when_schema_lookup_fails(
    mock_client: MagicMock,
) -> None:
    backend = _retry_backend(mock_client)
    mock_client.get_table.side_effect = RuntimeError("boom")
    mock_client.query.side_effect = [MagicMock(), _rejecting_job()]

    with pytest.raises(ValidationError, match="check column names"):
        backend.search_sql("""SELECT * FROM "res-1" WHERE "Zone" = '10'""", limit=10)


def test_search_sql_does_not_retry_when_translation_is_disabled(
    mock_client: MagicMock,
) -> None:
    backend = _retry_backend(mock_client)
    backend.config.BIGQUERY_TRANSLATE_PG_SQL = False
    mock_client.query.side_effect = [MagicMock(), _rejecting_job()]

    with pytest.raises(ValidationError):
        backend.search_sql("""SELECT * FROM "res-1" WHERE "Zone" = '10'""", limit=10)
    mock_client.get_table.assert_not_called()


def test_column_types_drops_names_typed_differently_across_tables(
    mock_client: MagicMock,
) -> None:
    backend = _ro_backend(mock_client)
    tables = {
        "proj-1.ds-1.a": [_schema_field("Date", "DATE"), _schema_field("n", "INTEGER")],
        "proj-1.ds-1.b": [_schema_field("Date", "TIMESTAMP")],
    }
    mock_client.get_table.side_effect = lambda ref: MagicMock(schema=tables[ref])

    assert backend._column_types(["a", "b"]) == {"n": "INTEGER"}


def test_merge_column_types_keeps_agreeing_names() -> None:
    from datastore.infrastructure.engines.bigquery.lib import merge_column_types

    tables = [
        MagicMock(schema=[_schema_field("Date", "date"), _schema_field("n", "INTEGER")]),
        MagicMock(schema=[_schema_field("Date", "DATE"), _schema_field("s", "STRING")]),
    ]

    assert merge_column_types(tables) == {"Date": "DATE", "n": "INTEGER", "s": "STRING"}

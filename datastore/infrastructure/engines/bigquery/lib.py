"""Side-effect-free helpers for the BigQuery backend."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

from datastore.core.exceptions import ConflictError
from datastore.infrastructure.engines.bigquery.types import (
    bigquery_type,
    can_widen,
    frictionless_type_from_bigquery,
)

if TYPE_CHECKING:
    from google.cloud import bigquery

log = logging.getLogger(__name__)

# Frictionless types that map to BigQuery `JSON`.
JSON_FRICTIONLESS_TYPES = frozenset({"object", "array"})

# Frictionless types that map to BigQuery `GEOGRAPHY`.
GEOGRAPHY_FRICTIONLESS_TYPES = frozenset({"geopoint", "geojson"})

# No `=` / ORDER BY semantics in BigQuery: rejected as filter and sort
# targets.
UNFILTERABLE_FRICTIONLESS_TYPES = JSON_FRICTIONLESS_TYPES | GEOGRAPHY_FRICTIONLESS_TYPES

# What a pre-GEOGRAPHY column of each type is physically stored as —
# and therefore how it must still be written and read (`storage_schema`).
_LEGACY_GEO_STORAGE_TYPE = {"geopoint": "string", "geojson": "object"}

# Decimal places kept when a point is read back. GEOGRAPHY snaps
# coordinates to its internal grid (51.5072 reads back as
# 51.50719999999999); 9 places (~0.1 mm) hides that without losing data.
_GEOPOINT_DECIMALS = 9

# Canonical stored form of a `yearmonth` value (BigQuery date format
# elements); incoming values are parsed with the same pattern.
YEARMONTH_FORMAT = "%Y-%m"

# Engine-managed columns. `_id` always present; `_updated_at` opt-in
# via `Config.INCLUDE_UPDATED_AT`. Same-named user fields are dropped.
SYSTEM_COLUMN_NAMES: frozenset[str] = frozenset({"_id", "_updated_at"})

# Frictionless type → BigQuery scalar parameter type for filter values.
# JSON / array / geojson absent — equality on those is rejected.
_FILTER_PARAM_TYPE: dict[str, str] = {
    "integer": "INT64",
    "year": "INT64",
    "number": "BIGNUMERIC",
    "boolean": "BOOL",
    "string": "STRING",
    "date": "DATE",
    "datetime": "TIMESTAMP",
    "time": "TIME",
    "any": "STRING",
}

# Native-metadata: sentinel under which the engine namespaces its own
# metadata in the table-level `description`. NOTE: the description is
# engine-owned — each write (`set_table_options_sql`) rewrites it wholesale
# from the schema, so any human-authored description text or non-datastore
# labels set in the BQ console are NOT preserved across a refresh.
DATASTORE_KEY = "datastore"

# Bumped when the JSON shape under `DATASTORE_KEY` changes in a way
# that needs explicit translation on read.
SCHEMA_VERSION = 1


# ── 3. system columns ───────────────────────────────────────────────────────


def _system_col_defs(include_updated_at: bool) -> tuple[str, ...]:
    return ("`_id` INT64", "`_updated_at` TIMESTAMP") if include_updated_at else ("`_id` INT64",)


def _system_col_insert_list(include_updated_at: bool) -> str:
    return "`_id`, `_updated_at`" if include_updated_at else "`_id`"


def format_select_column(name: str, bq_type: str | None, fr_type: str | None = None) -> str:
    """Render a SELECT-list expression for one column, casting TIMESTAMP /
    DATETIME values to a fixed-shape ISO 8601 string
    (`YYYY-MM-DDTHH:MM:SS` — UTC implicit, no offset, no fractional).
    Other types pass through unchanged.

    GEOGRAPHY columns are turned back into the Frictionless shape the
    field declares (`fr_type`): `geopoint` → `"lon, lat"`, `geojson` →
    a GeoJSON geometry (JSON). With no Frictionless type to go by
    (arbitrary SQL) the value is rendered as WKT text.

    Shared by `datastore_search` (engine-built projection) and the
    `datastore_dump` `EXPORT DATA` SELECT, so both read paths emit the
    same timestamp shape from BigQuery's side. TIMESTAMP is rendered in
    UTC; the resulting string carries no offset, so consumers must treat
    any timestamp value as UTC.
    """
    bq = (bq_type or "").upper()
    if bq == "TIMESTAMP":
        return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%S', `{name}`, 'UTC') AS `{name}`"
    if bq == "DATETIME":
        return f"FORMAT_DATETIME('%Y-%m-%dT%H:%M:%S', `{name}`) AS `{name}`"
    if bq in ("NUMERIC", "BIGNUMERIC"):
        return f"CAST(`{name}` AS FLOAT64) AS `{name}`"
    if bq == "GEOGRAPHY":
        if fr_type == "geopoint":
            d = _GEOPOINT_DECIMALS
            return (
                f"CONCAT(CAST(ROUND(ST_X(`{name}`), {d}) AS STRING), ', ', "
                f"CAST(ROUND(ST_Y(`{name}`), {d}) AS STRING)) AS `{name}`"
            )
        if fr_type == "geojson":
            return f"PARSE_JSON(ST_ASGEOJSON(`{name}`)) AS `{name}`"
        return f"ST_ASTEXT(`{name}`) AS `{name}`"
    return f"`{name}`"


def normalize_pk(schema: dict) -> list[str]:
    """`schema.primaryKey` as a list (str → 1-elem, missing → empty)."""
    pk = schema.get("primaryKey")
    if isinstance(pk, str):
        return [pk]
    return list(pk or [])


def _user_fields(schema: dict) -> list[dict]:
    """Declared fields minus engine-managed system columns."""
    return [
        f
        for f in schema.get("fields", [])
        if f.get("name") and f["name"] not in SYSTEM_COLUMN_NAMES
    ]


# ── 4. DDL builders (CREATE / ALTER / DROP) ────────────────────────────────


def column_defs(schema: dict, *, include_updated_at: bool = True) -> list[str]:
    """Render `schema.fields` as ``\\`name\\` TYPE`` column DDL.

    Per-field metadata (`info`, `title`, …) is NOT emitted per column
    — the full schema lives in the table-level OPTIONS instead so
    reads need one slot, not N. System columns are prepended;
    user fields that collide with them are dropped.
    """
    cols: list[str] = list(_system_col_defs(include_updated_at))
    for f in schema.get("fields", []):
        name = f.get("name")
        if not name or name in SYSTEM_COLUMN_NAMES:
            continue
        cols.append(f"`{name}` {bigquery_type(f.get('type'))}")
    return cols


def schema_diff(
    old_schema: dict, new_schema: dict
) -> tuple[list[str], list[tuple[str, str | None, str | None]], list[str]]:
    """Return `(added, type_changes, removed)` between two schemas.
    Types are raw Frictionless values; dialect mapping is the caller's job."""
    old_by_name = {f["name"]: f for f in old_schema.get("fields", []) if f.get("name")}
    new_by_name = {f["name"]: f for f in new_schema.get("fields", []) if f.get("name")}

    added = [n for n in new_by_name if n not in old_by_name]
    type_changes = [
        (n, old_by_name[n].get("type"), new_by_name[n].get("type"))
        for n in new_by_name
        if n in old_by_name and old_by_name[n].get("type") != new_by_name[n].get("type")
    ]
    removed = [n for n in old_by_name if n not in new_by_name]
    return added, type_changes, removed


def reject_unsupported_type_changes(
    type_changes: list[tuple[str, str | None, str | None]],
) -> None:
    """Raise `ConflictError` if any transition isn't a BigQuery widening."""
    unsupported = [
        f"'{name}' ({old_t} → {new_t})"
        for name, old_t, new_t in type_changes
        if not can_widen(bigquery_type(old_t), bigquery_type(new_t))
    ]
    if not unsupported:
        return
    head = (
        f"Cannot change column type for {unsupported[0]}"
        if len(unsupported) == 1
        else f"Cannot change column types: {', '.join(unsupported)}"
    )
    raise ConflictError(
        f"{head}. BigQuery does not support this conversion in place. "
        "To apply, recreate the resource with the new schema."
    )


def alter_clauses(
    added: list[str],
    type_changes: list[tuple[str, str | None, str | None]],
    new_schema: dict,
) -> list[str]:
    """Per-column clauses for a single `ALTER TABLE` statement."""
    new_by_name = {f["name"]: f for f in new_schema.get("fields", []) if f.get("name")}
    clauses: list[str] = []
    for name in added:
        field = new_by_name[name]
        clauses.append(f"ADD COLUMN IF NOT EXISTS `{name}` {bigquery_type(field.get('type'))}")
    for name, _, new_t in type_changes:
        clauses.append(f"ALTER COLUMN `{name}` SET DATA TYPE {bigquery_type(new_t)}")
    return clauses


def drop_columns_sql(table_ref: str, columns: list[str]) -> str:
    """Render ``ALTER TABLE <target> DROP COLUMN …``.
    Caller validates column names — identifiers can't be parameterised."""
    if not columns:
        raise ValueError("drop_columns_sql requires at least one column")
    clauses = ", ".join(f"DROP COLUMN `{c}`" for c in columns)
    return f"ALTER TABLE {table_ref} {clauses}"


# ── 5. DML builders (INSERT / MERGE / UPDATE / DELETE) ─────────────────────


def insert_sql(table_ref: str, schema: dict, *, include_updated_at: bool = True) -> str:
    """Render `INSERT INTO … SELECT FROM UNNEST(JSON_QUERY_ARRAY(@rows))`.

    `_id` is inlined as `(SELECT IFNULL(MAX(_id), 0) FROM tbl) +
    ROW_NUMBER() OVER ()` — one MAX baseline per batch, no separate
    probe.
    """
    fields = _user_fields(schema)
    if not fields:
        raise ValueError("schema has no user fields; cannot INSERT")

    data_cols = ", ".join(f"`{f['name']}`" for f in fields)
    data_extractors = ", ".join(_json_extract(f) for f in fields)
    sys_cols = _system_col_insert_list(include_updated_at)
    id_expr = f"(SELECT IFNULL(MAX(`_id`), 0) FROM {table_ref}) + ROW_NUMBER() OVER ()"
    sys_vals = f"{id_expr}, CURRENT_TIMESTAMP()" if include_updated_at else id_expr
    return (
        f"INSERT INTO {table_ref} ({sys_cols}, {data_cols}) "
        f"SELECT {sys_vals}, {data_extractors} "
        f"FROM UNNEST(JSON_QUERY_ARRAY(@rows)) AS r"
    )


def insert_conflict_count_sql(table_ref: str, schema: dict) -> str:
    """Render a read-only COUNT of primary-key conflicts for an INSERT.

    BigQuery does not enforce primary keys, so a plain INSERT happily
    duplicates them. This query counts the incoming rows that *would*
    create a duplicate: rows whose key already exists in the table,
    plus the extra occurrences of any key repeated within the `@rows`
    batch. Returns a single `n` column; `n > 0` means the INSERT must
    be rejected. Caller guarantees `schema.primaryKey` is non-empty.
    """
    pk = normalize_pk(schema)
    if not pk:
        raise ValueError("schema has no 'primaryKey'; insert conflict check requires one")
    by_name = {f["name"]: f for f in _user_fields(schema)}
    missing = [c for c in pk if c not in by_name]
    if missing:
        raise ValueError(f"primaryKey references undeclared column(s): {missing}")

    extractors = ", ".join(f"{_json_extract(by_name[c])} AS `{c}`" for c in pk)
    pk_cols = ", ".join(f"`{c}`" for c in pk)
    on_clause = " AND ".join(f"d.`{c}` = T.`{c}`" for c in pk)
    return (
        f"WITH _incoming AS ("
        f"SELECT {extractors} FROM UNNEST(JSON_QUERY_ARRAY(@rows)) AS r), "
        f"_batch AS ("
        f"SELECT {pk_cols}, COUNT(*) AS _n FROM _incoming GROUP BY {pk_cols}) "
        f"SELECT (SELECT IFNULL(SUM(_n - 1), 0) FROM _batch) + "
        f"(SELECT COUNT(*) FROM (SELECT DISTINCT {pk_cols} FROM _incoming) d "
        f"JOIN {table_ref} T ON {on_clause}) AS n"
    )


# Sentinel the guarded-insert RAISE emits (followed by the conflict
# count) so `_translate_bigquery_error` can spot it in BigQuery's wrapped
# error text and rebuild the user-facing message Python-side.
PK_CONFLICT_SENTINEL = "DATASTORE_PK_CONFLICT"


def insert_guarded_sql(table_ref: str, schema: dict, *, include_updated_at: bool = True) -> str:
    """Render one BigQuery script that rejects PK conflicts then INSERTs.

    Wraps the conflict probe and the INSERT in a single `BEGIN … END`
    block so the `@rows` batch is serialised + uploaded once (one job,
    not two). If any incoming row would duplicate the primary key —
    against an existing table row or another row in the same batch —
    `RAISE` aborts the script *before* the INSERT with the sentinel + the
    conflict count; nothing is written and `_translate_bigquery_error`
    maps it to a `ValidationError`. Requires a non-empty
    `schema.primaryKey`; PK-less tables use the plain `insert_sql` (no
    check at all).

    No-partial-write guarantee: the INSERT is the script's *only* write
    and a single BigQuery DML statement, so it is atomic — all rows land
    or none do. A conflict raises before it ever runs; a mid-INSERT
    failure (e.g. a bad value) rolls the whole statement back. Either way
    the table is left untouched. Keep this a single write statement to
    preserve that guarantee.
    """
    pk = normalize_pk(schema)
    if not pk:
        raise ValueError("schema has no 'primaryKey'; guarded insert requires one")
    count_query = insert_conflict_count_sql(table_ref, schema)
    insert = insert_sql(table_ref, schema, include_updated_at=include_updated_at)
    return (
        "BEGIN "
        "DECLARE _conflicts INT64 DEFAULT 0; "
        f"SET _conflicts = ({count_query}); "
        "IF _conflicts > 0 THEN "
        f"RAISE USING MESSAGE = FORMAT('{PK_CONFLICT_SENTINEL} %d', "
        "_conflicts); "
        "END IF; "
        # Single atomic DML write — runs only after the guard passes.
        f"{insert}; "
        "END"
    )


def merge_sql(table_ref: str, schema: dict, *, include_updated_at: bool = True) -> str:
    """Render `MERGE` keyed by `schema.primaryKey`.

    Matched rows update only when a non-PK column differs (so
    `_updated_at` advances only on real changes). Unmatched rows
    insert with `_id` continuing from `MAX(_id) + _rn`, where `_rn`
    is numbered only among the unmatched rows (via a self-join
    against the target on the primary key, partitioned on match
    status) so already-present rows in the batch don't consume `_id`
    values and leave gaps in the sequence for the rows that do insert.
    """
    fields = _user_fields(schema)
    pk = normalize_pk(schema)
    if not pk:
        raise ValueError("schema has no 'primaryKey'; upsert requires one to match existing rows")

    pk_set = set(pk)
    non_pk = [f for f in fields if f["name"] not in pk_set]

    using_cols = ", ".join(f"{_json_extract(f)} AS `{f['name']}`" for f in fields)
    on_clause = " AND ".join(f"T.`{n}` = S.`{n}`" for n in pk)
    insert_cols = ", ".join(f"`{f['name']}`" for f in fields)
    insert_vals = ", ".join(f"S.`{f['name']}`" for f in fields)

    pk_probe_on = " AND ".join(f"S0.`{n}` = X.`{n}`" for n in pk)
    parts = [
        f"MERGE {table_ref} T",
        f"USING (SELECT S0.*, "
        f"ROW_NUMBER() OVER (PARTITION BY X.`{pk[0]}` IS NULL) AS _rn "
        f"FROM (SELECT {using_cols} "
        f"FROM UNNEST(JSON_QUERY_ARRAY(@rows)) AS r) AS S0 "
        f"LEFT JOIN {table_ref} AS X ON {pk_probe_on}) S",
        f"ON {on_clause}",
    ]
    if non_pk:
        diff_predicate = " OR ".join(_diff_expr(f) for f in non_pk)
        matched_assignments = [f"T.`{f['name']}` = S.`{f['name']}`" for f in non_pk]
        if include_updated_at:
            matched_assignments.append("T.`_updated_at` = CURRENT_TIMESTAMP()")
        parts.append(
            f"WHEN MATCHED AND ({diff_predicate}) THEN UPDATE SET {', '.join(matched_assignments)}"
        )

    sys_cols = _system_col_insert_list(include_updated_at)
    id_value = f"(SELECT IFNULL(MAX(`_id`), 0) FROM {table_ref}) + S._rn"
    sys_vals = f"{id_value}, CURRENT_TIMESTAMP()" if include_updated_at else id_value
    parts.append(
        f"WHEN NOT MATCHED THEN INSERT "
        f"({sys_cols}, {insert_cols}) "
        f"VALUES ({sys_vals}, {insert_vals})"
    )
    return " ".join(parts)


def update_sql(table_ref: str, schema: dict, *, include_updated_at: bool = True) -> str:
    """Render `UPDATE T SET … FROM (UNNEST(@rows)) S WHERE <pk match>`.

    Caller must compare affected rows to input size and raise
    `NotFoundError` for unmatched keys — DML UPDATE silently no-ops
    on misses.
    """
    fields = _user_fields(schema)
    pk = normalize_pk(schema)
    if not pk:
        raise ValueError("schema has no 'primaryKey'; update requires one to match existing rows")

    pk_set = set(pk)
    non_pk = [f for f in fields if f["name"] not in pk_set]
    if not non_pk and not include_updated_at:
        raise ValueError(
            "schema has no non-key columns to update and the "
            "`_updated_at` system column is disabled; nothing to SET"
        )

    using_cols = ", ".join(f"{_json_extract(f)} AS `{f['name']}`" for f in fields)
    set_parts = [f"T.`{f['name']}` = S.`{f['name']}`" for f in non_pk]
    if include_updated_at:
        set_parts.append("T.`_updated_at` = CURRENT_TIMESTAMP()")
    set_clause = ", ".join(set_parts)
    where_clause = " AND ".join(f"T.`{n}` = S.`{n}`" for n in pk)

    return (
        f"UPDATE {table_ref} T "
        f"SET {set_clause} "
        f"FROM (SELECT {using_cols} "
        f"FROM UNNEST(JSON_QUERY_ARRAY(@rows)) AS r) S "
        f"WHERE {where_clause}"
    )


def delete_sql(
    table_ref: str,
    schema: dict,
    filters: dict,
) -> tuple[str, list]:
    """Render parameterised ``DELETE FROM <target> WHERE …``.

    Empty `filters` yields `WHERE TRUE` (BQ requires a WHERE on every
    DELETE). Returns `(sql, query_parameters)`.
    """
    # Lazy import keeps `google-cloud-bigquery` engine-private.
    from google.cloud import bigquery

    if filters is None or not isinstance(filters, dict):
        raise ValueError(
            "delete filters must be a dict; use the DROP path when no filter is intended"
        )

    type_map: dict[str, str] = {}
    for f in schema.get("fields", []):
        name = f.get("name")
        if name and name not in SYSTEM_COLUMN_NAMES:
            type_map[name] = f.get("type") or "string"
    # System columns are always filterable.
    type_map["_id"] = "integer"
    type_map["_updated_at"] = "datetime"

    params: list = []
    clauses: list[str] = []
    for col, value in filters.items():
        if col not in type_map:
            raise ValueError(f"filters references unknown column {col!r}")
        ftype = type_map[col]
        if ftype in UNFILTERABLE_FRICTIONLESS_TYPES:
            raise ValueError(
                f"filters cannot target JSON/array/geojson/geopoint column "
                f"{col!r}; use datastore_search_sql for structural matches"
            )
        bq_type = _FILTER_PARAM_TYPE.get(ftype, "STRING")
        name = f"f{len(params)}"
        if isinstance(value, list):
            params.append(bigquery.ArrayQueryParameter(name, bq_type, value))
            clauses.append(f"`{col}` IN UNNEST(@{name})")
        elif value is None:
            clauses.append(f"`{col}` IS NULL")
        else:
            params.append(bigquery.ScalarQueryParameter(name, bq_type, value))
            clauses.append(f"`{col}` = @{name}")

    where = " AND ".join(clauses) if clauses else "TRUE"
    return f"DELETE FROM {table_ref} WHERE {where}", params


def _diff_expr(field: dict) -> str:
    """NULL-safe inequality between `T.<col>` and `S.<col>`.
    JSON columns are canonicalised via `TO_JSON_STRING` first, GEOGRAPHY
    columns via `ST_ASTEXT` (neither type supports the comparison)."""
    name = field["name"]
    if field.get("type") in JSON_FRICTIONLESS_TYPES:
        return f"TO_JSON_STRING(T.`{name}`) IS DISTINCT FROM TO_JSON_STRING(S.`{name}`)"
    if field.get("type") in GEOGRAPHY_FRICTIONLESS_TYPES:
        return f"ST_ASTEXT(T.`{name}`) IS DISTINCT FROM ST_ASTEXT(S.`{name}`)"
    return f"T.`{name}` IS DISTINCT FROM S.`{name}`"


def _json_extract(field: dict) -> str:
    """Typed extraction of a field from JSON row variable `r`."""
    name = field["name"]
    fr_type = field.get("type")
    bq_type = bigquery_type(fr_type)
    path = f"'$.{name}'"
    if fr_type in JSON_FRICTIONLESS_TYPES:
        return f"PARSE_JSON(JSON_QUERY(r, {path}))"
    if fr_type == "geojson":
        # Geometry objects only — BigQuery rejects Feature /
        # FeatureCollection. `make_valid` repairs self-intersections and
        # ring orientation instead of failing the write.
        return f"ST_GEOGFROMGEOJSON(JSON_QUERY(r, {path}), make_valid => TRUE)"
    if fr_type == "geopoint":
        # Frictionless default form: the string `"lon, lat"`.
        parts = f"SPLIT(JSON_VALUE(r, {path}), ',')"
        return (
            f"ST_GEOGPOINT(CAST(TRIM({parts}[SAFE_OFFSET(0)]) AS FLOAT64), "
            f"CAST(TRIM({parts}[SAFE_OFFSET(1)]) AS FLOAT64))"
        )
    if fr_type == "yearmonth":
        # Parse then re-format so only the canonical `YYYY-MM` is ever
        # stored (`2025-1` → `2025-01`) — that fixed width is what makes
        # string comparison order the column chronologically.
        return (
            f"FORMAT_DATE('{YEARMONTH_FORMAT}', "
            f"PARSE_DATE('{YEARMONTH_FORMAT}', JSON_VALUE(r, {path})))"
        )
    if bq_type == "STRING":
        return f"JSON_VALUE(r, {path})"
    if bq_type == "BIGNUMERIC":
        return _clamped_bignumeric(f"JSON_VALUE(r, {path})")
    return f"CAST(JSON_VALUE(r, {path}) AS {bq_type})"


# BIGNUMERIC's range: ±(2^255 / 10^38), 38 digits after the decimal point.
_BIGNUMERIC_DIGITS = "5.789604461865809771178549250434395392663499233282028201972879200395656481996"
_BIGNUMERIC_MAX = f"{_BIGNUMERIC_DIGITS}7E+38"
_BIGNUMERIC_MIN = f"-{_BIGNUMERIC_DIGITS}8E+38"


_INT64_MIN, _UINT64_MAX = -(2**63), 2**64 - 1


def unserialisable_numbers_as_text(schema: dict, records: list) -> list:
    """`records` with the `number` values the row serialiser can't carry
    spelled as text, so `_clamped_bignumeric` still gets to clamp them.

    - ±infinity — what a JSON number past float range (`1e+400`) is
      parsed to — would be written as `null` and stored as NULL without
      a word. Sent as `"inf"` / `"-inf"`.
    - an integer past 64 bits (a 40-digit literal) makes the serialiser
      raise, failing the request with a 500. Sent as its digits.

    The input list and its records are never mutated; a record is copied
    only when it needs the change.
    """
    cols = [f["name"] for f in schema.get("fields") or () if f.get("type") == "number"]
    if not cols:
        return records
    inf = float("inf")
    out = records
    for i, record in enumerate(records):
        if not isinstance(record, dict):
            continue
        for col in cols:
            value = record.get(col)
            kind = value.__class__
            if kind is float and (value == inf or value == -inf):
                text = "inf" if value > 0 else "-inf"
            elif kind is int and not _INT64_MIN <= value <= _UINT64_MAX:
                text = str(value)
            else:
                continue
            if out is records:
                out = list(records)
            if out[i] is record:
                out[i] = dict(record)
            out[i][col] = text
    return out


def _clamped_bignumeric(value: str) -> str:
    """Cast the string expression `value` to BIGNUMERIC, snapping to the
    nearest value the type can hold instead of failing or losing it.

    A plain `CAST` rounds extra decimals to 38 places and raises on
    anything past ±5.79e38, so one oversized number (`1e+40`) rejected
    the whole request and a tiny one (`1e-39`) was stored as 0. Here:

    - a non-zero input that rounds to 0 is stored as ±1e-38, the
      smallest non-zero value. The mantissa regex tells a real zero
      (`0`, `0.0`, `0e5`) from an underflow. This is deliberately not
      decimal rounding: `1e-39` is stored 10× larger than sent.
    - an input past the range is stored as the type's max / min. The
      FLOAT64 probe only decides its sign.

    The final `CAST` is reached only for input that isn't a number at
    all (`"abc"`, `""`, `nan`) and raises the same `Invalid BIGNUMERIC
    value` error as a plain cast.
    """
    # `value` is bound once as `_v` (a one-element UNNEST): repeating the
    # JSON extraction in every branch measured ~2.5× the slot time of a
    # plain cast, binding it ~1.3×. The fast path comes first — a value
    # that fits and isn't zero, i.e. nearly every value.
    cast = "SAFE_CAST(_v AS BIGNUMERIC)"
    tiny = "IF(STARTS_WITH(_v, '-'), BIGNUMERIC '-1E-38', BIGNUMERIC '1E-38')"
    return (
        f"(SELECT COALESCE(NULLIF({cast}, 0), CASE "
        f"WHEN {cast} = 0 "
        f"THEN IF(REGEXP_CONTAINS(_v, '^[+-]?[0.]*[1-9]'), {tiny}, BIGNUMERIC '0') "
        f"WHEN SAFE_CAST(_v AS FLOAT64) > 0 THEN BIGNUMERIC '{_BIGNUMERIC_MAX}' "
        f"WHEN SAFE_CAST(_v AS FLOAT64) < 0 THEN BIGNUMERIC '{_BIGNUMERIC_MIN}' "
        f"ELSE CAST(_v AS BIGNUMERIC) END) FROM UNNEST([{value}]) AS _v)"
    )


# ── 6. SQL parsing utilities (sqlglot) ──────────────────────────────────────


def unfiltered_table_name(
    sql: str,
    *,
    dialect: str = "bigquery",
) -> str | None:
    """Return the source table name when `sql` is a plain
    `SELECT cols FROM <table> [LIMIT/OFFSET]` — i.e. result row count
    = source row count. `None` if any clause could change row count
    (WHERE, GROUP BY, JOIN, DISTINCT, aggregates, set ops, subqueries).

    Lets `datastore_search_sql` count the source table directly with a
    free unfiltered `COUNT(*)` instead of wrapping the query in a
    `COUNT(*) FROM (<inner>)` subquery.
    """
    # Lazy import — sqlglot is heavy.
    import sqlglot
    from sqlglot import expressions as exp

    try:
        tree = sqlglot.parse_one(sql, dialect=dialect)
    except Exception:
        return None

    if not isinstance(tree, exp.Select):
        return None

    blockers = ("where", "group", "having", "joins", "distinct", "qualify")
    if any(tree.args.get(k) for k in blockers):
        return None

    # Nested SELECTs (subqueries) can reduce / expand rows in ways
    # the surrounding clauses don't reveal — bail.
    if sum(1 for _ in tree.find_all(exp.Select)) > 1:
        return None

    aggregates = (exp.Count, exp.Sum, exp.Avg, exp.Min, exp.Max)
    if next(tree.find_all(*aggregates), None) is not None:
        return None

    cte_aliases = {c.alias_or_name for c in tree.find_all(exp.CTE) if c.alias_or_name}
    tables = [t for t in tree.find_all(exp.Table) if t.name and t.name not in cte_aliases]
    if len(tables) != 1:
        return None
    return tables[0].name


def strip_limit_offset(sql: str, *, dialect: str = "bigquery") -> str:
    """Return `sql` with LIMIT/OFFSET removed — used when wrapping a
    paginated user query in `SELECT COUNT(*) FROM (...)` for the total."""
    import sqlglot

    tree = sqlglot.parse_one(sql, dialect=dialect)
    tree.set("limit", None)
    tree.set("offset", None)
    return tree.sql(dialect=dialect)


def referenced_table_names(sql: str) -> list[str]:
    """Names of the tables a user query reads, CTE aliases excluded.

    Parsed as postgres, the dialect users write (`FROM "resource-id"`).
    Returns `[]` when the SQL does not parse.
    """
    import sqlglot
    from sqlglot import expressions as exp

    try:
        tree = sqlglot.parse_one(sql, read="postgres")
    except Exception:
        return []
    cte_aliases = {cte.alias_or_name for cte in tree.find_all(exp.CTE) if cte.alias_or_name}
    names: list[str] = []
    for table in tree.find_all(exp.Table):
        if table.name and table.name not in cte_aliases and table.name not in names:
            names.append(table.name)
    return names


def merge_column_types(tables: Iterable[Any]) -> dict[str, str]:
    """BigQuery type per column name across `tables` (`bigquery.Table`s).

    The translator matches columns by bare name. A name that carries
    different types in two of the tables is left out, since it could not
    tell which type a literal compared with it should take.
    """
    types: dict[str, str] = {}
    conflicting: set[str] = set()
    for table in tables:
        for field in table.schema:
            field_type = str(field.field_type).upper()
            if types.setdefault(field.name, field_type) != field_type:
                conflicting.add(field.name)
    return {name: t for name, t in types.items() if name not in conflicting}


def qualify_table_refs(
    sql: str,
    project: str,
    dataset: str,
    *,
    translate: bool = True,
    column_types: Mapping[str, str] | None = None,
) -> str:
    """Rewrite unqualified table refs to `project.dataset.<name>` for BigQuery.

    `column_types` (column name → BigQuery type) is handed to the
    translator so string literals are coerced to the compared column's
    type; see `translate.py`.

    User SQL refs look like CKAN resource_ids (`FROM "uuid"` /
    `FROM uuid`); we parse as postgres (accepts double-quoted idents)
    and re-emit as BigQuery. Already-qualified refs and CTE aliases
    are left alone.

    `translate=True` (default) also runs the Postgres→BigQuery dialect
    translator from `translate.py` first — the single hook that lets
    customer scripts carried over from the Postgres-backed CKAN
    datastore keep working (`"col"::numeric`, `CURRENT_DATE - 1`,
    `to_char(..., 'YYYY-MM-DD')`, …). When the translator rewrites the
    SQL, a DEBUG log line prints both the before/after and the list of
    applied steps so operators can see exactly what changed. Pass
    `translate=False` (wired to `Config.BIGQUERY_TRANSLATE_PG_SQL`) to
    disable it per environment without a code change.
    """
    import sqlglot
    from sqlglot import expressions as exp

    from datastore.infrastructure.engines.bigquery.translate import translate_pg_to_bq

    translated, notes = translate_pg_to_bq(sql, enabled=translate, column_types=column_types)
    if notes:
        log.debug(
            "pg→bq translation applied (%s): %r → %r",
            "; ".join(notes),
            sql,
            translated,
        )

    # After translation the SQL is BigQuery-shaped (backticks, DATE_SUB,
    # etc.) so parse under the BQ dialect; when translation is off we
    # fall back to postgres so a user's `"ident"` still parses.
    parse_dialect = "bigquery" if notes else "postgres"
    tree = sqlglot.parse_one(translated, dialect=parse_dialect)
    cte_aliases = {cte.alias_or_name for cte in tree.find_all(exp.CTE) if cte.alias_or_name}
    for table in tree.find_all(exp.Table):
        name = table.name
        if not name or name in cte_aliases:
            continue
        if table.args.get("catalog") is not None:
            continue
        table.set("catalog", exp.to_identifier(project, quoted=True))
        table.set("db", exp.to_identifier(dataset, quoted=True))
    return tree.sql(dialect="bigquery")


def default_order_by(sql: str, *, column: str = "_id", dialect: str = "bigquery") -> str:
    """Add `ORDER BY <column>` to a plain single-table SELECT for stable
    LIMIT/OFFSET paging. No-op (returns `sql` unchanged) for anything where
    `<column>` is out of scope: existing ORDER BY, GROUP BY, DISTINCT,
    aggregates, set ops, CTEs, joins, subqueries, or a non-table FROM.
    """
    import sqlglot
    from sqlglot import expressions as exp

    try:
        tree = sqlglot.parse_one(sql, dialect=dialect)
    except Exception:
        return sql
    if not isinstance(tree, exp.Select):
        return sql

    # Match by child node type, not arg-key name — sqlglot renames keys
    # across releases (30.x: `from` → `from_`, `with` → `with_`).
    def child(kind: type) -> Any:
        return next((v for v in tree.args.values() if isinstance(v, kind)), None)

    if any(child(k) is not None for k in (exp.Order, exp.Group, exp.Distinct, exp.With)):
        return sql
    if tree.args.get("joins"):
        return sql
    from_ = child(exp.From)
    if from_ is None or not isinstance(from_.this, exp.Table):
        return sql
    if len(list(tree.find_all(exp.Table))) != 1:
        return sql  # subquery present (e.g. WHERE … IN (SELECT …))
    if any(proj.find(exp.AggFunc) is not None for proj in tree.expressions):
        return sql  # implicit aggregation without GROUP BY

    tree.set(
        "order",
        exp.Order(expressions=[exp.Ordered(this=exp.column(column))]),
    )
    return tree.sql(dialect=dialect)


# ── 7. native metadata (encoders + parsers) ────────────────────────────────
#
# Writes go through `table_options_clause` (on CREATE) or
# `set_table_options_sql` (on ALTER). Reads happen in `backend.py`
# via a single `client.get_table` call piped through `table_to_schema`.


def table_to_schema(table: "bigquery.Table") -> dict[str, Any]:
    """Reconstruct the Frictionless schema stored on `table`.

    Returns the user-supplied schema dict verbatim when the table
    carries our `datastore.schema` block; falls back to BQ-column
    inference for unmanaged tables.
    """
    table_meta = _parse_description(table.description).get(DATASTORE_KEY, {})
    stored = table_meta.get("schema")
    if isinstance(stored, dict):
        return stored
    return _infer_schema_from_bq(table)


def _infer_schema_from_bq(table: "bigquery.Table") -> dict[str, Any]:
    """Minimal Frictionless schema from BQ column metadata.
    Used only for tables created outside the engine."""
    fields: list[dict[str, Any]] = [
        {
            "name": col.name,
            # Map to canonical Frictionless names — downstream helpers
            # (filter type maps in delete_sql / search) only understand
            # those, not raw BigQuery type names.
            "type": frictionless_type_from_bigquery(col.field_type),
        }
        for col in table.schema
        if col.name not in SYSTEM_COLUMN_NAMES
    ]
    return {"fields": fields}


def legacy_geo_columns(table: "bigquery.Table") -> frozenset[str]:
    """Names of the table's columns that are NOT physically `GEOGRAPHY`."""
    return frozenset(
        col.name
        for col in (table.schema or [])
        if not (isinstance(col.field_type, str) and col.field_type.upper() == "GEOGRAPHY")
    )


def storage_schema(schema: dict[str, Any], legacy_columns: frozenset[str]) -> dict[str, Any]:
    """`schema` as the SQL builders should see it for an existing table.

    `geopoint` / `geojson` used to map to STRING / JSON, and BigQuery
    cannot convert such a column to GEOGRAPHY in place. A geo field whose
    column is listed in `legacy_columns` is therefore retyped to what it
    is physically stored as (`string` / `object`), so tables created
    before the mapping change keep reading and writing the old way.
    Never returned to clients — only handed to the SQL builders. Returns
    `schema` itself when nothing needs retargeting.
    """

    def legacy(f: dict[str, Any]) -> bool:
        return f.get("name") in legacy_columns and f.get("type") in _LEGACY_GEO_STORAGE_TYPE

    fields = schema.get("fields", [])
    if not legacy_columns or not any(legacy(f) for f in fields):
        return schema
    return {
        **schema,
        "fields": [
            {**f, "type": _LEGACY_GEO_STORAGE_TYPE[f["type"]]} if legacy(f) else f for f in fields
        ],
    }


def table_options_clause(schema: dict[str, Any]) -> str:
    """Return ` OPTIONS(description = '…', labels = […])` for a table DDL."""
    desc = _encode_table_description(schema)
    return f' OPTIONS(description = {_sql_literal(desc)}, labels = [("datastore_managed", "true")])'


def set_table_options_sql(table_ref: str, schema: dict[str, Any]) -> str:
    """Stand-alone `ALTER TABLE … SET OPTIONS(...)` statement.

    Separate from column ALTERs because BQ refuses to mix column
    actions and SET OPTIONS in one statement.
    """
    desc = _encode_table_description(schema)
    return (
        f"ALTER TABLE {table_ref} "
        f"SET OPTIONS(description = {_sql_literal(desc)}, "
        f'labels = [("datastore_managed", "true")])'
    )


def _parse_description(s: str | None) -> dict[str, Any]:
    """Parse a description blob as JSON, or `{}` on empty/non-object/malformed."""
    if not s:
        return {}
    try:
        result = json.loads(s)
    except (json.JSONDecodeError, ValueError):
        return {}
    return result if isinstance(result, dict) else {}


def _encode_table_description(schema: dict[str, Any]) -> str:
    """JSON-encode the user schema verbatim under `datastore.schema`.
    Strips engine-managed system columns from `fields` first."""
    payload: dict[str, Any] = {
        DATASTORE_KEY: {
            "schema_version": SCHEMA_VERSION,
            "schema": _strip_system_fields(schema),
        }
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def _strip_system_fields(schema: dict[str, Any]) -> dict[str, Any]:
    """Shallow copy of `schema` with `_id`/`_updated_at` filtered out of `fields`."""
    return {
        **schema,
        "fields": [f for f in schema.get("fields", []) if f.get("name") not in SYSTEM_COLUMN_NAMES],
    }


def _sql_literal(s: str) -> str:
    """Single-quote a string for inline use in BigQuery SQL.

    Order matters: backslashes first, then single quotes. Only
    descriptive payloads go through here — never identifiers.
    """
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

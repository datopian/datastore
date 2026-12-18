"""Table schema document for `<DUMP_PREFIX>/{rid}/table_schema`.

Small, so it's built in memory and handed to the endpoint as bytes — no
export pipeline, no GCS. CSV and JSON carry the same content; CSV
flattens anything nested into a single cell. (Resource/dataset metadata
is not a datastore concern: it is served by CKAN.)
"""

from __future__ import annotations

import csv
import io
from typing import TYPE_CHECKING, Any

import orjson

from datastore.services.read import info_datastore

if TYPE_CHECKING:  # type-only — no runtime import from api/
    from datastore.api.context import RequestContext


# Frictionless field properties that lead the table schema CSV, in this
# order; any other property a field carries follows in first-seen order.
_TABLE_SCHEMA_LEADING_COLUMNS = ("name", "type", "title", "description")


async def table_schema_document(
    context: RequestContext, data_dict: dict[str, Any]
) -> dict[str, Any]:
    """The resource's Frictionless Table Schema — the same `schema`
    `datastore_info` returns (CKAN's copy under `AUTH_TYPE=ckan`, else
    the engine's), system columns included."""
    result = await info_datastore(context, data_dict)
    schema: dict[str, Any] = result.schema
    return schema


def table_schema_csv(schema: dict[str, Any]) -> bytes:
    """One row per field, one column per field property."""
    fields = [f for f in schema.get("fields") or [] if isinstance(f, dict)]
    columns = [c for c in _TABLE_SCHEMA_LEADING_COLUMNS if any(c in f for f in fields)]
    for f in fields:
        columns.extend(key for key in f if key not in columns)
    return _csv_bytes(columns, fields)


def json_bytes(document: Any) -> bytes:
    return orjson.dumps(document, option=orjson.OPT_INDENT_2)


def _csv_bytes(columns: list[str], rows: list[dict[str, Any]]) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\r\n")
    writer.writerow(columns)
    for row in rows:
        writer.writerow([_csv_cell(row.get(c)) for c in columns])
    return buf.getvalue().encode("utf-8")


def _csv_cell(value: Any) -> str:
    """Scalars as-is, a list of scalars comma-joined (tags), anything
    else nested as compact JSON."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (str, int, float)):
        return str(value)
    if isinstance(value, list) and all(isinstance(v, (str, int, float)) for v in value):
        return ", ".join(str(v) for v in value)
    return orjson.dumps(value).decode()

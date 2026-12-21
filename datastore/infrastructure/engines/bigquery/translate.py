"""PostgreSQL → BigQuery SQL translator for `datastore_search_sql`.

Many customer scripts in the wild were written against a Postgres-backed
CKAN datastore. When the backend was swapped to BigQuery those scripts
started 400ing on dialect quirks that are harmless on Postgres but
illegal on BigQuery — double-quoted identifiers, `"col"::numeric` casts,
`to_char(..., 'YYYY-MM-DD')`, `CURRENT_DATE - 1`, `INTERVAL '10 days'`.

This module does one job: take the user's SQL and return a BigQuery-
compatible version plus a list of plain-English notes about what was
rewritten. Both the v2 and legacy `datastore_search_sql` paths flow
through [bigquery/lib.py](lib.py)'s `qualify_table_refs`, which invokes
the translator first — so there is one translation point for both APIs.

Design notes
------------
- **One sqlglot pass** (`transpile(read='postgres', write='bigquery')`)
  handles most pg-isms (identifier quoting, `::` casts, `to_char`,
  `INTERVAL '10 days'`, window functions, …). Verified against a real
  customer query log before this landed.
- **One targeted AST rewrite** fixes `<date_expr> ± <int-literal>`
  (e.g. `CURRENT_DATE - 1`) → `DATE_SUB(..., INTERVAL n DAY)`. sqlglot
  leaves integer-day arithmetic unchanged and BigQuery rejects it;
  this is the only hole big enough to break real traffic.
- **Type-aware when the caller knows the schema**: Postgres coerces an
  untyped string literal to the type of the column it is compared with
  (`"Zone" = '10'`, `"date_col" >= '2026-11-01T00:00:00'`); BigQuery
  does not. Pass `column_types` and those literals are rewritten to the
  column's type. Everything else here is schema-blind.
- **Semantic gaps get an AST rewrite** — `ORDER BY (a, b)`, `date + time`,
  `timestamp ± INTERVAL 'n months'`, `dow` / `isodow`, `DISTINCT ON`.
  Each one is a shape taken from production traffic that Postgres
  accepts and BigQuery rejects (or, for `DISTINCT ON`, that sqlglot
  translates with the wrong LIMIT semantics).
- **Transparent**: `translate_pg_to_bq` returns `(sql, notes)` where
  `notes` is a human-readable list of rewrites. Callers can log it; the
  engine logs at DEBUG when the SQL changes. Grep `notes` to see every
  translation path exercised by production.
- **Reversible kill switch**: `translate_pg_to_bq(..., enabled=False)`
  short-circuits to `(sql, [])`. Wired to `Config.BIGQUERY_TRANSLATE_PG_SQL`
  so operators can flip it off per environment without a code change.
- **Fail soft**: if sqlglot can't parse the input, return the original
  string. The downstream parser (`qualify_table_refs`) raises its own
  error; we don't want to turn a parse failure into a translation
  failure the user can't action.
"""

from __future__ import annotations

import re as _re
from collections.abc import Mapping
from datetime import date as _date
from datetime import datetime as _datetime
from typing import Any


def translate_pg_to_bq(
    sql: str,
    *,
    enabled: bool = True,
    column_types: Mapping[str, str] | None = None,
) -> tuple[str, list[str]]:
    """Rewrite Postgres-dialect `sql` into BigQuery-dialect SQL.

    `column_types` maps a column name to its BigQuery type (`INTEGER`,
    `NUMERIC`, `DATE`, `TIMESTAMP`, …) for the tables the query reads.
    When given, string literals compared with a typed column are coerced
    the way Postgres coerces them (see `_coerce_literals_to_column_types`).
    Without it the translation is schema-blind.

    Returns `(translated_sql, notes)` where `notes` is a list of
    human-readable strings describing each rewrite that was applied
    (empty when the SQL was already BigQuery-compatible or the kill
    switch is off). Never raises — a parse failure returns `(sql, [])`
    so the downstream BigQuery parse surfaces the real error.
    """
    if not enabled or not sql or not sql.strip():
        return sql, []

    import sqlglot
    from sqlglot import expressions as exp

    try:
        tree = sqlglot.parse_one(sql, read="postgres")
    except Exception:
        return sql, []

    notes: list[str] = []
    types = {name: bq_type.upper() for name, bq_type in (column_types or {}).items()}

    # Pg coerces `"int_col" = '10'` / `"date_col" >= '2026-11-01T00:00:00'`
    # to the column's type; BigQuery rejects both.
    _coerce_literals_to_column_types(tree, notes, types, exp=exp)

    # Pg sorts by a row constructor (`ORDER BY (a, b)`); BigQuery cannot
    # order by a STRUCT.
    _flatten_order_by_tuples(tree, notes, exp=exp)

    # Pg adds a time to a date or timestamp (`"DATE_GMT" + "TIME_GMT"::time`);
    # BigQuery has no such operator.
    _rewrite_date_plus_time(tree, notes, types, exp=exp)

    # BigQuery does MONTH / YEAR arithmetic on DATETIME only, so
    # `NOW() - INTERVAL '6 months'` has to go through DATETIME.
    _rewrite_timestamp_calendar_interval(tree, notes, types, exp=exp)

    # Pg's `dow` / `isodow` have no BigQuery EXTRACT part.
    _rewrite_extract_day_of_week(tree, notes, exp=exp)

    # `SELECT DISTINCT ON (...)`: done here rather than left to sqlglot,
    # whose transform cuts LIMIT before de-duplicating.
    tree = _rewrite_distinct_on(tree, notes, exp=exp)

    # Rewrite `<date_expr> ± <int-literal>` → DATE_SUB/ADD with INTERVAL.
    # sqlglot's postgres→bigquery transpile does NOT fix this on its own
    # (verified against sqlglot 25.x) and it is the one hole we have seen
    # in real customer traffic. Target the specific shape so we don't
    # perturb unrelated integer arithmetic (e.g. a numeric column minus 1).
    _rewrite_date_integer_arithmetic(tree, notes, exp=exp)

    # Pg allows `"timestamp_col" > CURRENT_DATE` through implicit coercion;
    # BigQuery doesn't ("No matching signature for operator > for argument
    # types: TIMESTAMP, DATE"). When one side of a comparison is a bare
    # column reference and the other is a DATE-returning expression, wrap
    # the DATE side in `TIMESTAMP(...)` so BQ sees TIMESTAMP vs TIMESTAMP.
    # Runs after the arithmetic rewrite so DATE_SUB(...) from it gets
    # wrapped too — the single shape `"col" > CURRENT_DATE - 1` ends up as
    # `col > TIMESTAMP(DATE_SUB(CURRENT_DATE, INTERVAL 1 DAY))`.
    _wrap_date_vs_column_comparison(tree, notes, types, exp=exp)

    # Pg's `EXTRACT(EPOCH FROM a - b)` returns a numeric count of seconds
    # between two timestamps; BQ has no EPOCH extraction and no interval-
    # typed subtraction, so this is `TIMESTAMP_DIFF(a, b, SECOND)`.
    _rewrite_extract_epoch(tree, notes, exp=exp)


    try:
        translated = tree.sql(dialect="bigquery")
    except Exception:
        return sql, []

    # Pg's `::timestamp` is semantically closer to BQ `DATETIME` (zone-less
    # civil time), which is what sqlglot picks on write. But the CKAN
    # BigQuery datastore backend creates `timestamp`-typed columns as BQ
    # `TIMESTAMP` (zone-aware), so a predicate like `"ts_col" > CAST('…' AS
    # DATETIME)` is a type mismatch at execution time. Retarget every
    # `CAST(... AS DATETIME)` the writer emitted back to `CAST(... AS
    # TIMESTAMP)` so comparisons stay legal. Done post-emit because the
    # DATETIME shows up on the write side, not in the parsed AST.
    translated, retargeted = _retarget_datetime_text(translated)
    if retargeted:
        notes.append(
            f"retargeted {retargeted} `CAST(... AS DATETIME)` to "
            "`CAST(... AS TIMESTAMP)` to match the backend's `TIMESTAMP` column type"
        )

    # Fix the fallout of sqlglot's `to_timestamp(ms/1000)` → `TIMESTAMP_SECONDS(ms/1000)`
    # mapping: BigQuery's `/` operator returns FLOAT64, but TIMESTAMP_SECONDS
    # requires INT64. Customer scripts carry the `to_timestamp(epoch_ms/1000)`
    # idiom from pg; we collapse it to the direct `TIMESTAMP_MILLIS(epoch_ms)`
    # equivalent to sidestep the type issue entirely. Runs post-emit because
    # TIMESTAMP_SECONDS only appears after sqlglot's bigquery writer stage.
    translated, ts_fixes = _fix_timestamp_seconds_text(translated)
    if ts_fixes:
        notes.append(
            f"converted {ts_fixes} `TIMESTAMP_SECONDS(x / 1000)` call(s) to "
            "`TIMESTAMP_MILLIS(x)` so BigQuery accepts the INT64 argument"
        )

    # Identifier quoting: pg uses `"ident"`, bq uses backticks. sqlglot
    # does this on the write side; attribute it in `notes` so a reader
    # of the log sees why identifiers changed.
    if '"' in sql and "`" in translated and "`" not in sql:
        notes.append("quoted identifiers rewritten from `\"ident\"` to backticks")

    if "::" in sql and "::" not in translated:
        notes.append("`::type` casts rewritten to `CAST(... AS type)`")

    # Only report "sql dialect translated" (the catch-all) if the string
    # actually changed and nothing more specific has been reported — a
    # pure whitespace reformat doesn't count as a translation.
    if _normalize(translated) != _normalize(sql) and not notes:
        notes.append("sql dialect translated (postgres → bigquery)")

    return translated, notes


def _rewrite_date_integer_arithmetic(tree, notes: list[str], *, exp) -> None:
    """In-place AST rewrite: `<date-ish> ± <int-literal>` → DATE_SUB/ADD.

    BigQuery rejects `CURRENT_DATE - 1` with "No matching signature for
    operator - for argument types: DATE, INT64." Customer scripts rely on
    it heavily (`WHERE deliveryStart > CURRENT_DATE - 1`), so we rewrite
    just that shape. We match on the LEFT side being a date-returning
    expression (CURRENT_DATE/CURRENT_DATETIME/CURRENT_TIMESTAMP or an
    explicit DATE()/DATETIME()/TIMESTAMP() cast) and the RIGHT being a
    bare integer literal — nothing else is touched, so a column of type
    INT64 minus 1 keeps its original meaning.
    """
    _DATE_FUNC_NAMES = {
        "CurrentDate",
        "CurrentDatetime",
        "CurrentTimestamp",
        "Date",
        "Datetime",
        "Timestamp",
    }

    def is_date_expr(node) -> bool:
        return type(node).__name__ in _DATE_FUNC_NAMES

    def is_int_literal(node) -> bool:
        return isinstance(node, exp.Literal) and node.is_int

    rewrites = 0
    for node in list(tree.find_all(exp.Sub, exp.Add)):
        left = node.this
        right = node.expression
        if not (is_date_expr(left) and is_int_literal(right)):
            continue
        interval = exp.Interval(
            this=exp.Literal.number(right.this),
            unit=exp.Var(this="DAY"),
        )
        func_name = "DATE_SUB" if isinstance(node, exp.Sub) else "DATE_ADD"
        replacement = exp.Anonymous(this=func_name, expressions=[left.copy(), interval])
        node.replace(replacement)
        rewrites += 1

    if rewrites:
        notes.append(
            f"rewrote {rewrites} date±integer expression(s) to "
            "`DATE_SUB/ADD(..., INTERVAL n DAY)`"
        )


def _wrap_date_vs_column_comparison(
    tree, notes: list[str], column_types: Mapping[str, str] | None = None, *, exp
) -> None:
    """In-place AST rewrite: `<col> <op> <date_expr>` → `<col> <op> TIMESTAMP(<date_expr>)`.

    BigQuery rejects `TIMESTAMP > DATE` comparisons strictly. Customer SQL
    carried over from Postgres relies on pg's implicit coercion
    (`WHERE deliveryStart > CURRENT_DATE`, `WHERE delivery_date >= DATE '2024-01-01'`,
    `WHERE col BETWEEN CURRENT_DATE AND CURRENT_DATE + 1`). We don't know
    the column's actual BQ type unless `column_types` is given; wrapping
    the DATE side in `TIMESTAMP(...)` is right for TIMESTAMP and DATETIME
    columns. It is wrong for a DATE column - BigQuery rejects
    `DATE >= TIMESTAMP` - so a column known to be DATE is left alone.

    Trigger conditions:
      - A comparison node (`>`, `>=`, `<`, `<=`, `=`, `!=`), or a BETWEEN.
      - One side is an `exp.Column` (a bare quoted identifier).
      - The other side is a DATE-returning expression we recognise.

    Non-triggers (left untouched to avoid perturbing legitimate SQL):
      - Both sides are columns.
      - The non-column side is already a TIMESTAMP/DATETIME expression.
      - The non-column side is a function result we can't classify.
    """
    _DATE_PRODUCING = {
        "CurrentDate",       # CURRENT_DATE
        "Date",              # DATE('...'), DATE(col)
    }
    _ALREADY_TIMESTAMP = {
        "CurrentTimestamp",
        "CurrentDatetime",
        "Timestamp",         # TIMESTAMP(...) wrapper, or ::timestamp cast
        "Datetime",
        "StrToTime",         # to_timestamp(...)
        "Cast",              # ::timestamp / ::datetime (checked below)
    }

    def is_date_producing(node) -> bool:
        name = type(node).__name__
        if name in _DATE_PRODUCING:
            return True
        # `DATE_SUB(x, INTERVAL n DAY)` / `DATE_ADD` get emitted by the
        # earlier arithmetic rewrite; they are `exp.Anonymous`.
        if isinstance(node, exp.Anonymous):
            func_name = (node.this or "").upper()
            if func_name in ("DATE_SUB", "DATE_ADD"):
                return True
        # `DATE 'literal'` and a cast to DATE.
        if isinstance(node, exp.Cast):
            to = node.args.get("to")
            if to is not None and str(to).strip().upper() == "DATE":
                return True
        # `CURRENT_DATE + INTERVAL '2 day'` — sqlglot models this as
        # exp.Add(this=<date expr>, expression=exp.Interval). Pg accepts it,
        # BQ needs it wrapped; we recurse on the date-side so a nested
        # `CURRENT_DATE + 1 + INTERVAL '…'` chain still classifies.
        if isinstance(node, (exp.Add, exp.Sub)):
            other = node.expression
            if isinstance(other, exp.Interval) and is_date_producing(node.this):
                return True
        return False

    def is_already_timestamp(node) -> bool:
        if type(node).__name__ in _ALREADY_TIMESTAMP:
            # For a Cast, only "already timestamp" when the target type says so.
            if isinstance(node, exp.Cast):
                to = node.args.get("to")
                return to is not None and str(to).strip().upper() in (
                    "TIMESTAMP", "DATETIME", "TIMESTAMPTZ"
                )
            return True
        return False

    def wrap(node):
        return exp.Anonymous(this="TIMESTAMP", expressions=[node.copy()])

    def is_date_column(node) -> bool:
        return (column_types or {}).get(node.name) == "DATE"

    rewrites = 0
    comparison_types = (exp.GT, exp.GTE, exp.LT, exp.LTE, exp.EQ, exp.NEQ)

    for cmp_node in list(tree.find_all(*comparison_types)):
        left = cmp_node.this
        right = cmp_node.expression
        if left is None or right is None:
            continue

        # Only act when exactly one side is a bare column reference.
        left_is_col = isinstance(left, exp.Column)
        right_is_col = isinstance(right, exp.Column)
        if left_is_col == right_is_col:
            continue

        col_side, other_side = (left, right) if left_is_col else (right, left)
        if is_date_column(col_side):
            continue
        if is_already_timestamp(other_side):
            continue
        if not is_date_producing(other_side):
            continue

        if left_is_col:
            cmp_node.set("expression", wrap(other_side))
        else:
            cmp_node.set("this", wrap(other_side))
        rewrites += 1

    # BETWEEN gets its own AST node and a `low`/`high` pair. Same shape
    # argument as above — a column BETWEEN two DATE expressions wants both
    # bounds wrapped.
    for between in list(tree.find_all(exp.Between)):
        subject = between.this
        if not isinstance(subject, exp.Column) or is_date_column(subject):
            continue
        for key in ("low", "high"):
            bound = between.args.get(key)
            if bound is None or is_already_timestamp(bound) or not is_date_producing(bound):
                continue
            between.set(key, wrap(bound))
            rewrites += 1

    if rewrites:
        notes.append(
            f"wrapped {rewrites} DATE expression(s) in `TIMESTAMP(...)` "
            "to match TIMESTAMP column comparisons"
        )


_BQ_NUMBER_TYPES = frozenset(
    {"INTEGER", "INT64", "FLOAT", "FLOAT64", "NUMERIC", "BIGNUMERIC", "DECIMAL", "BIGDECIMAL"}
)
_BQ_TIMESTAMP_TYPES = frozenset({"TIMESTAMP", "DATETIME"})

# sqlglot `DataType.Type` names → the family a cast target belongs to.
_CAST_NUMBER = frozenset(
    {"INT", "BIGINT", "SMALLINT", "TINYINT", "FLOAT", "DOUBLE", "DECIMAL", "BIGDECIMAL"}
)
_CAST_TIMESTAMP = frozenset(
    {"TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMPLTZ", "TIMESTAMPNTZ", "DATETIME"}
)

_NUMBER_LITERAL_RE = _re.compile(r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")
_ISO_DATE_PREFIX_RE = _re.compile(r"^(\d{4})-(\d{1,2})-(\d{1,2})(?:[ T].*)?$")
# `YYYY-MM-DD HH:MM` with no seconds, optionally followed by a zone.
_TS_WITHOUT_SECONDS_RE = _re.compile(
    r"^(\d{4}-\d{1,2}-\d{1,2}[ T]\d{1,2}:\d{2})(\s*(?:Z|[+-]\d{2}(?::?\d{2})?))?$"
)
# Unambiguous non-ISO date spellings Postgres accepts. Slash-separated
# day/month forms are left out: their meaning depends on the server's
# DateStyle, and guessing would silently change which rows match.
_DATE_FORMATS = ("%d-%b-%Y", "%d-%b-%y", "%d %b %Y", "%d %B %Y", "%Y/%m/%d", "%Y%m%d")


def _type_family(node: Any, column_types: Mapping[str, str], *, exp: Any) -> str | None:
    """`"number"`, `"date"`, `"timestamp"` or `None` for a comparison operand."""
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Column):
        bq_type = column_types.get(node.name)
        if bq_type in _BQ_NUMBER_TYPES:
            return "number"
        if bq_type == "DATE":
            return "date"
        if bq_type in _BQ_TIMESTAMP_TYPES:
            return "timestamp"
        return None
    if isinstance(node, exp.Add) and (
        _is_time_operand(node.this, column_types, exp=exp)
        != _is_time_operand(node.expression, column_types, exp=exp)
    ):
        # `date + time` / `timestamp + time` is a timestamp in Postgres.
        other = (
            node.expression
            if _is_time_operand(node.this, column_types, exp=exp)
            else node.this
        )
        return None if isinstance(other, exp.Interval) else "timestamp"
    if isinstance(node, exp.Cast):
        name = _cast_target(node)
        if name in _CAST_NUMBER:
            return "number"
        if name == "DATE":
            return "date"
        if name in _CAST_TIMESTAMP:
            return "timestamp"
    return None


def _cast_target(node: Any) -> str:
    """sqlglot type name a `Cast` targets (`DATE`, `TIME`, `TIMESTAMP`, …)."""
    to = node.args.get("to")
    return to.this.name if to is not None and hasattr(to.this, "name") else ""


def _is_time_operand(node: Any, column_types: Mapping[str, str], *, exp: Any) -> bool:
    """A time-of-day value: `x::time`, or a column whose type is TIME."""
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Cast):
        return _cast_target(node) in ("TIME", "TIMETZ")
    if isinstance(node, exp.Column):
        return column_types.get(node.name) == "TIME"
    return False


def _rewrite_date_plus_time(
    tree: Any, notes: list[str], column_types: Mapping[str, str], *, exp: Any
) -> None:
    """In-place AST rewrite of Postgres `date + time` / `timestamp + time`.

    Both give a timestamp in Postgres; BigQuery rejects them ("No
    matching signature for operator + for argument types: TIMESTAMP,
    TIME"). Client queries build a timestamp this way from a date column
    and a time-of-day column: `"DATE_GMT" + "TIME_GMT"::time`.

      - a DATE on the other side (`x::date`, or a column known to be
        DATE) → `TIMESTAMP(DATETIME(x, t))`.
      - anything else is taken to be a timestamp. Postgres *adds* the
        time to it, so the timestamp's own time of day is added back:
        `TIMESTAMP(DATETIME(DATE(x), t)) + (TIMESTAMP(x) - TIMESTAMP(DATE(x)))`.
        For a value at midnight, the usual case, the second term is zero.

    Only fires when exactly one operand is a time (`::time` cast or a
    TIME column) and the other is not an interval or a column known to
    be a number or string.
    """

    def func(name: str, *args: Any) -> Any:
        return exp.Anonymous(this=name, expressions=[arg.copy() for arg in args])

    def unwrap(node: Any) -> Any:
        while isinstance(node, exp.Paren):
            node = node.this
        return node

    rewrites = 0
    for node in list(tree.find_all(exp.Add)):
        left, right = unwrap(node.this), unwrap(node.expression)
        left_is_time = _is_time_operand(left, column_types, exp=exp)
        if left_is_time == _is_time_operand(right, column_types, exp=exp):
            continue
        time_side, other = (left, right) if left_is_time else (right, left)
        if isinstance(other, (exp.Interval, exp.Literal)):
            continue

        other_type = column_types.get(other.name) if isinstance(other, exp.Column) else None
        is_date = other_type == "DATE" or (
            isinstance(other, exp.Cast) and _cast_target(other) == "DATE"
        )
        if isinstance(other, exp.Column) and other_type not in (
            None, "DATE", "TIMESTAMP", "DATETIME"
        ):
            continue

        if is_date:
            replacement = func("TIMESTAMP", func("DATETIME", other, time_side))
        else:
            combined = func("TIMESTAMP", func("DATETIME", func("DATE", other), time_side))
            time_of_day = exp.Paren(
                this=exp.Sub(
                    this=func("TIMESTAMP", other),
                    expression=func("TIMESTAMP", func("DATE", other)),
                )
            )
            replacement = exp.Add(this=combined, expression=time_of_day)
            if not isinstance(node.parent, exp.Paren):
                replacement = exp.Paren(this=replacement)
        node.replace(replacement)
        rewrites += 1

    if rewrites:
        notes.append(
            f"rewrote {rewrites} date/timestamp + time expression(s) to "
            "`TIMESTAMP(DATETIME(date, time))`"
        )


_CALENDAR_UNITS = frozenset({"MONTH", "MON", "QUARTER", "YEAR"})


def _rewrite_timestamp_calendar_interval(
    tree: Any, notes: list[str], column_types: Mapping[str, str], *, exp: Any
) -> None:
    """In-place AST rewrite: `<timestamp> ± INTERVAL 'n months'` via DATETIME.

    BigQuery rejects MONTH / QUARTER / YEAR intervals on a TIMESTAMP
    ("TIMESTAMP +/- INTERVAL is not supported for intervals with non-zero
    MONTH or YEAR part") but accepts them on a DATETIME, so
    `NOW() - INTERVAL '6 months'` becomes
    `TIMESTAMP(DATETIME(CURRENT_TIMESTAMP()) - INTERVAL '6' MONTH)`.

    The left side must be known to be a timestamp: `NOW()` /
    `CURRENT_TIMESTAMP`, a `::timestamp` cast, a `TIMESTAMP(...)` call or
    a column typed TIMESTAMP. DATE and DATETIME operands already work.
    """

    def is_timestamp(node: Any) -> bool:
        while isinstance(node, exp.Paren):
            node = node.this
        if isinstance(node, exp.CurrentTimestamp):
            return True
        if isinstance(node, exp.Cast):
            return _cast_target(node) in ("TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMPLTZ")
        if isinstance(node, exp.Anonymous):
            return str(node.this).upper() == "TIMESTAMP"
        if isinstance(node, exp.Column):
            return column_types.get(node.name) == "TIMESTAMP"
        return False

    rewrites = 0
    for node in list(tree.find_all(exp.Add, exp.Sub)):
        interval = node.expression
        if not isinstance(interval, exp.Interval) or not is_timestamp(node.this):
            continue
        unit = interval.args.get("unit")
        unit_name = (unit.name if unit is not None else "").upper()
        if unit_name not in _CALENDAR_UNITS:
            unit_name = unit_name.rstrip("S")
        if unit_name not in _CALENDAR_UNITS:
            continue
        as_datetime = exp.Anonymous(this="DATETIME", expressions=[node.this.copy()])
        shifted = type(node)(this=as_datetime, expression=interval.copy())
        node.replace(exp.Anonymous(this="TIMESTAMP", expressions=[shifted]))
        rewrites += 1

    if rewrites:
        notes.append(
            f"rewrote {rewrites} timestamp ± calendar interval expression(s) "
            "to go through DATETIME"
        )


def _rewrite_extract_day_of_week(tree: Any, notes: list[str], *, exp: Any) -> None:
    """In-place AST rewrite of `EXTRACT(DOW | ISODOW FROM x)` / `date_part('isodow', x)`.

    BigQuery's only weekday part is DAYOFWEEK, 1 (Sunday) to 7 (Saturday).
      - Pg `dow`    is 0 (Sunday) to 6    → `EXTRACT(DAYOFWEEK FROM x) - 1`
      - Pg `isodow` is 1 (Monday) to 7    → `MOD(EXTRACT(DAYOFWEEK FROM x) + 5, 7) + 1`
    """
    rewrites = 0
    for node in list(tree.find_all(exp.Extract)):
        unit = node.this
        unit_name = (unit.name if hasattr(unit, "name") else str(unit)).upper()
        if unit_name not in ("DOW", "ISODOW") or node.expression is None:
            continue
        day_of_week = exp.Extract(this=exp.Var(this="DAYOFWEEK"), expression=node.expression.copy())
        if unit_name == "DOW":
            replacement = exp.Sub(this=day_of_week, expression=exp.Literal.number(1))
        else:
            shifted = exp.Add(this=day_of_week, expression=exp.Literal.number(5))
            modulo = exp.Anonymous(this="MOD", expressions=[shifted, exp.Literal.number(7)])
            replacement = exp.Add(this=modulo, expression=exp.Literal.number(1))
        node.replace(exp.Paren(this=replacement))
        rewrites += 1

    if rewrites:
        notes.append(f"rewrote {rewrites} `dow` / `isodow` day-of-week extraction(s)")


def _rewrite_distinct_on(tree: Any, notes: list[str], *, exp: Any) -> Any:
    """Rewrite `SELECT DISTINCT ON (k) … ORDER BY … LIMIT n`; returns the new root.

    Postgres keeps the first row of each `k` group in ORDER BY order, then
    sorts and limits the *de-duplicated* rows. BigQuery has no DISTINCT ON,
    so the query becomes

        SELECT <cols> FROM (
            SELECT <cols>,
                   ROW_NUMBER() OVER (PARTITION BY k ORDER BY <order>) AS _row_number,
                   <order expr> AS _order_0, …
            FROM … WHERE …
        ) AS _t
        WHERE _row_number = 1 ORDER BY _order_0, … LIMIT n

    sqlglot has a transform for this, but it leaves LIMIT / OFFSET inside
    the subquery (rows are cut before de-duplication), drops the final
    ORDER BY, and keeps select-list aliases in the window's ORDER BY,
    which BigQuery rejects. ORDER BY items that name a select alias or an
    ordinal are resolved to the underlying expression first.
    """
    rewrites = 0
    for select in list(tree.find_all(exp.Select)):
        distinct = select.args.get("distinct")
        if distinct is None or distinct.args.get("on") is None:
            continue
        is_root = select is tree
        placeholder = exp.Placeholder()
        if not is_root:
            select.replace(placeholder)
        outer = _distinct_on_as_row_number(select, exp=exp)
        if is_root:
            tree = outer
        else:
            placeholder.replace(outer)
        rewrites += 1

    if rewrites:
        notes.append(
            f"rewrote {rewrites} `DISTINCT ON` to a ROW_NUMBER() subquery "
            "(ORDER BY / LIMIT applied after de-duplication)"
        )
    return tree


def _distinct_on_as_row_number(select: Any, *, exp: Any) -> Any:
    """Turn one detached `SELECT DISTINCT ON` into the outer query described above."""
    on = select.args["distinct"].args["on"]
    on_exprs = list(on.expressions) if isinstance(on, exp.Tuple) else [on]
    projections = list(select.expressions)
    aliases = {p.alias: p.this for p in projections if isinstance(p, exp.Alias)}

    def resolve(node: Any) -> Any:
        """Expression an ORDER BY / DISTINCT ON item stands for."""
        if isinstance(node, exp.Literal) and node.is_int:
            position = int(node.this) - 1
            if 0 <= position < len(projections):
                target = projections[position]
                return (target.this if isinstance(target, exp.Alias) else target).copy()
        if isinstance(node, exp.Column) and not node.table and node.name in aliases:
            return aliases[node.name].copy()
        return node.copy()

    partition_by = [resolve(e) for e in on_exprs]
    order = select.args.get("order")
    order_items = []
    for item in order.expressions if order is not None else []:
        resolved = item.copy()
        resolved.set("this", resolve(item.this))
        order_items.append(resolved)

    limit, offset = select.args.get("limit"), select.args.get("offset")
    for key in ("distinct", "order", "limit", "offset"):
        select.set(key, None)

    # Name every projection so the outer query can reference it.
    hidden = ["_row_number"] + [f"_order_{i}" for i in range(len(order_items))]
    taken = set(hidden)
    outer_selects: list[Any] = []
    for projection in projections:
        if projection.is_star:
            continue
        if not isinstance(projection, exp.Alias):
            name = projection.output_name or "_col"
            while name in taken:
                name = f"_{name}"
            quoted = isinstance(projection, exp.Column) and bool(
                projection.this.args.get("quoted")
            )
            projection = projection.replace(exp.alias_(projection, name, quoted=quoted))
        taken.add(projection.output_name)
        outer_selects.append(exp.column(projection.args["alias"].copy()))
    if any(p.is_star for p in projections):
        # sqlglot renamed the arg key (`except` → `except_`) across releases.
        except_key = "except_" if "except_" in exp.Star.arg_types else "except"
        outer_selects = [exp.Star(**{except_key: [exp.column(h) for h in hidden]})]

    window_order = order_items or [exp.Ordered(this=e.copy()) for e in partition_by]
    window = exp.Window(
        this=exp.RowNumber(),
        partition_by=partition_by,
        order=exp.Order(expressions=[o.copy() for o in window_order]),
    )
    select.select(exp.alias_(window, "_row_number"), copy=False)
    for i, item in enumerate(order_items):
        select.select(exp.alias_(item.this.copy(), f"_order_{i}"), copy=False)

    outer = (
        exp.select(*outer_selects, copy=False)
        .from_(select.subquery("_t", copy=False), copy=False)
        .where(exp.column("_row_number").eq(1), copy=False)
    )
    if order_items:
        keys = []
        for i, item in enumerate(order_items):
            key = item.copy()
            key.set("this", exp.column(f"_order_{i}"))
            keys.append(key)
        outer.set("order", exp.Order(expressions=keys))
    if limit is not None:
        outer.set("limit", limit)
    if offset is not None:
        outer.set("offset", offset)
    return outer


def _as_iso_date(text: str) -> str | None:
    """The calendar date Postgres would read from `text`, as `YYYY-MM-DD`.

    Postgres casts a date-time string to `date` by dropping the time and
    zone, so `'2026-11-01T23:59:59.999Z'` is the 1st.
    """
    text = text.strip()
    match = _ISO_DATE_PREFIX_RE.match(text)
    if match:
        try:
            return _date(*(int(part) for part in match.groups())).isoformat()
        except ValueError:
            return None
    for fmt in _DATE_FORMATS:
        try:
            return _datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def _coerced_literal(text: str, family: str, *, exp: Any) -> Any:
    """The literal node to use in place of the string `text`, or `None`."""
    stripped = text.strip()
    if family == "number":
        if _NUMBER_LITERAL_RE.match(stripped):
            return exp.Literal.number(stripped.lstrip("+"))
        return None
    if family == "date":
        iso = _as_iso_date(stripped)
        if iso is not None and iso != text:
            return exp.Literal.string(iso)
        return None
    match = _TS_WITHOUT_SECONDS_RE.match(stripped)
    if match:
        return exp.Literal.string(f"{match.group(1)}:00{match.group(2) or ''}")
    return None


def _coerce_literals_to_column_types(
    tree: Any, notes: list[str], column_types: Mapping[str, str], *, exp: Any
) -> None:
    """In-place AST rewrite: give a string literal the type of what it is compared with.

    Postgres treats a quoted literal as untyped and converts it to the
    type of the other operand; BigQuery only does that for a few exact
    spellings. Client queries rely on the Postgres behaviour:

      - `"Zone" = '10'`, `"_id" >= '6198966'` against a number column
        ("No matching signature for operator = for argument types:
        NUMERIC, STRING") → the literal becomes a number.
      - `"Delivery Date" >= '2026-11-01T00:00:00.000Z'` or `= '01-Nov-26'`
        against a DATE column ("Invalid date") → the literal becomes the
        ISO date, time and zone dropped as Postgres drops them.
      - `"ts" >= '2026-12-13 09:30'` against a TIMESTAMP column
        ("Invalid timestamp") → seconds are added.

    The other operand's type comes from `column_types` for a column, or
    from the target of an explicit cast (`"DATETIME"::timestamp`). A
    literal that does not parse as that type is left untouched, so the
    query fails as it does on Postgres.
    """
    # A select alias can re-type a column under its own name
    # (`"Zone"::text AS "Zone"`), and an outer query then compares the
    # text, not the number. The schema says nothing about such a name, so
    # leave every aliased name alone.
    aliased = {alias.alias for alias in tree.find_all(exp.Alias) if alias.alias}
    if aliased:
        column_types = {n: t for n, t in column_types.items() if n not in aliased}

    rewrites = 0

    def coerce(literal: Any, family: str | None) -> None:
        nonlocal rewrites
        if family is None or not isinstance(literal, exp.Literal) or not literal.is_string:
            return
        replacement = _coerced_literal(literal.this, family, exp=exp)
        if replacement is not None:
            literal.replace(replacement)
            rewrites += 1

    for node in list(tree.find_all(exp.GT, exp.GTE, exp.LT, exp.LTE, exp.EQ, exp.NEQ)):
        left, right = node.this, node.expression
        if left is None or right is None:
            continue
        coerce(right, _type_family(left, column_types, exp=exp))
        coerce(left, _type_family(right, column_types, exp=exp))

    for between in list(tree.find_all(exp.Between)):
        family = _type_family(between.this, column_types, exp=exp)
        for key in ("low", "high"):
            coerce(between.args.get(key), family)

    for in_node in list(tree.find_all(exp.In)):
        family = _type_family(in_node.this, column_types, exp=exp)
        for item in list(in_node.expressions):
            coerce(item, family)

    if rewrites:
        notes.append(
            f"coerced {rewrites} string literal(s) to the compared column type "
            "(number / date / timestamp)"
        )


def _flatten_order_by_tuples(tree: Any, notes: list[str], *, exp: Any) -> None:
    """In-place AST rewrite: `ORDER BY (a, b) DESC` → `ORDER BY a DESC, b DESC`.

    Postgres compares the row constructor element by element, which is
    the same ordering as listing the columns; BigQuery refuses to order
    by a STRUCT.
    """
    rewrites = 0
    for order in list(tree.find_all(exp.Order)):
        flattened = []
        changed = False
        for ordered in order.expressions:
            inner = ordered.this if isinstance(ordered, exp.Ordered) else None
            if isinstance(inner, exp.Tuple) and inner.expressions:
                changed = True
                for element in inner.expressions:
                    part = ordered.copy()
                    part.set("this", element.copy())
                    flattened.append(part)
            else:
                flattened.append(ordered)
        if changed:
            order.set("expressions", flattened)
            rewrites += 1

    if rewrites:
        notes.append(f"flattened {rewrites} `ORDER BY (a, b)` row constructor(s)")

# Post-emit text rewrite: `TIMESTAMP_SECONDS(<expr> / 1000)` → `TIMESTAMP_MILLIS(<expr>)`.
# `<expr>` is the shortest run of chars that balances parens; we restrict to a
# single argument (no commas) and no quotes so we never accidentally splice
# through a string literal. The `/ 1000` divisor is matched tightly — only
# bare `1000`, not `1000.0` or variables — because that is the specific pg
# idiom (`to_timestamp(epoch_ms/1000)`) we are compensating for.
_TIMESTAMP_SECONDS_MS_RE = _re.compile(
    r"\bTIMESTAMP_SECONDS\(\s*(?P<expr>[^(),'\"]+?)\s*/\s*1000\s*\)",
    _re.IGNORECASE,
)


def _fix_timestamp_seconds_text(translated: str) -> tuple[str, int]:
    """Collapse the `TIMESTAMP_SECONDS(x / 1000)` idiom to `TIMESTAMP_MILLIS(x)`.

    BigQuery `/` returns FLOAT64 whereas TIMESTAMP_SECONDS wants INT64, so
    the literal `TIMESTAMP_SECONDS(x / 1000)` the writer emits for pg's
    `to_timestamp(epoch_ms/1000)` always fails. TIMESTAMP_MILLIS takes the
    numerator directly in INT64 and matches the intended semantics exactly.

    Rewrite is applied only outside single-quoted string literals so a
    column aliased with the literal text `TIMESTAMP_SECONDS(x / 1000)`
    stays verbatim.
    """
    out_parts: list[str] = []
    count = 0
    pos = 0
    n = len(translated)
    while pos < n:
        ch = translated[pos]
        # Walk past a single-quoted string literal untouched. Pg accepts
        # `''` as an embedded single quote; BQ also accepts `\'`.
        if ch == "'":
            end = pos + 1
            while end < n:
                if translated[end] == "\\" and end + 1 < n:
                    end += 2
                    continue
                if translated[end] == "'":
                    if end + 1 < n and translated[end + 1] == "'":
                        end += 2
                        continue
                    end += 1
                    break
                end += 1
            out_parts.append(translated[pos:end])
            pos = end
            continue
        # In code: look for the next string literal or the end, and run
        # the regex only within that span.
        next_quote = translated.find("'", pos)
        span_end = n if next_quote == -1 else next_quote
        chunk = translated[pos:span_end]
        new_chunk, c = _TIMESTAMP_SECONDS_MS_RE.subn(
            lambda m: f"TIMESTAMP_MILLIS({m.group('expr').strip()})",
            chunk,
        )
        out_parts.append(new_chunk)
        count += c
        pos = span_end
    return "".join(out_parts), count

# Post-emit text rewrite: `CAST(expr AS DATETIME)` → `CAST(expr AS TIMESTAMP)`.
# The `AS DATETIME)` suffix is distinctive enough that this is safe against
# the specific SQL shapes sqlglot emits (always UPPER-cased type names, always
# a single space before AS). The pattern won't match an identifier literally
# named "DATETIME" inside a string, since those are either single-quoted or
# backtick-quoted, not bare keywords after an AS.
_DATETIME_CAST_RE = _re.compile(r"\bAS\s+DATETIME\s*\)")


def _retarget_datetime_text(translated: str) -> tuple[str, int]:
    """Flip every CAST(... AS DATETIME) in the emitted SQL to AS TIMESTAMP.

    Returns the rewritten SQL and the number of substitutions made so the
    caller can decide whether to attribute a note.
    """
    def _sub(_m: _re.Match[str]) -> str:
        return "AS TIMESTAMP)"

    new, count = _DATETIME_CAST_RE.subn(_sub, translated)
    return new, count


def _rewrite_extract_epoch(tree, notes: list[str], *, exp) -> None:
    """In-place AST rewrite: `EXTRACT(EPOCH FROM a - b)` → `TIMESTAMP_DIFF(a, b, SECOND)`.

    Pg's EXTRACT(EPOCH FROM interval) returns the interval's seconds as a
    number. BQ has no EPOCH extraction unit, and TIMESTAMP subtraction isn't
    an operator at all — the equivalent is `TIMESTAMP_DIFF(a, b, SECOND)`.

    Covers two shapes seen in real customer traffic:
      - `EXTRACT(EPOCH FROM a - b)` → `TIMESTAMP_DIFF(a, b, SECOND)`
      - `EXTRACT(EPOCH FROM col)`  → `UNIX_SECONDS(col)` (bare timestamp,
        pg's "seconds since epoch for a timestamp" idiom)
    """
    rewrites = 0
    for node in list(tree.find_all(exp.Extract)):
        unit = node.this
        if unit is None:
            continue
        unit_name = (unit.name if hasattr(unit, "name") else str(unit)).upper()
        if unit_name != "EPOCH":
            continue
        src = node.expression
        if src is None:
            continue
        # Unwrap one layer of parentheses that sqlglot models as exp.Paren.
        inner = src.this if isinstance(src, exp.Paren) else src
        if isinstance(inner, exp.Sub):
            left_arg = inner.this
            right_arg = inner.expression
            replacement = exp.Anonymous(
                this="TIMESTAMP_DIFF",
                expressions=[left_arg.copy(), right_arg.copy(), exp.Var(this="SECOND")],
            )
        else:
            replacement = exp.Anonymous(this="UNIX_SECONDS", expressions=[inner.copy()])
        node.replace(replacement)
        rewrites += 1

    if rewrites:
        notes.append(
            f"rewrote {rewrites} `EXTRACT(EPOCH FROM …)` expression(s) to "
            "`TIMESTAMP_DIFF(a, b, SECOND)` / `UNIX_SECONDS(col)`"
        )


def _normalize(sql: str) -> str:
    """Collapse whitespace so a dialect change isn't masked by formatting."""
    return " ".join(sql.split())

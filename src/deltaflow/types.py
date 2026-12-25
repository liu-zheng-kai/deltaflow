"""Canonical DuckDB types (ARCHITECTURE.md §10.3, §12.3).

Every column type in the config is normalized by DuckDB itself, so that the
string stored in state metadata is exactly what DuckDB reports for the column.
Data read through pyarrow is cast back to these canonical types before use.
"""
from __future__ import annotations

import re
from functools import lru_cache

import duckdb

_TYPE_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_ ]*(\(\s*\d+\s*(,\s*\d+\s*)?\))?$")

FLOAT_TYPES = frozenset({"FLOAT", "DOUBLE"})
INTEGER_TYPES = frozenset({
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
})
# Row-group pruning compares Python ints with Parquet statistics; restricted to signed
# types whose physical storage and sort order are plain INT32/INT64.
PRUNABLE_TYPES = frozenset({"TINYINT", "SMALLINT", "INTEGER", "BIGINT"})
# Types whose values survive the state path exactly: DuckDB -> Parquet (COPY) -> DuckDB.
# Values never pass through Python on the data path; only these types are accepted in
# table schemas. HUGEINT/UHUGEINT are rejected: Parquet has no 128-bit integer and the
# DuckDB writer stores them lossily as DOUBLE. INTERVAL, UUID, TIMESTAMP_S/_MS, nested
# and other types are rejected until a roundtrip test covers them.
STORAGE_TYPES = frozenset({
    "BOOLEAN", "TINYINT", "SMALLINT", "INTEGER", "BIGINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "FLOAT", "DOUBLE",
    "VARCHAR", "BLOB", "DATE", "TIME", "TIMESTAMP", "TIMESTAMP_NS", "TIMESTAMP WITH TIME ZONE",
})


def is_storage_type(t: str) -> bool:
    return t in STORAGE_TYPES or re.fullmatch(r"DECIMAL\(\d+,\d+\)", t) is not None


@lru_cache(maxsize=512)
def canonical_type(type_name: str) -> str:
    """Return DuckDB's canonical spelling of ``type_name``; raise ValueError if invalid."""
    text = str(type_name).strip()
    if not _TYPE_RE.match(text):
        raise ValueError(f"invalid type: {type_name!r}")
    con = duckdb.connect()
    try:
        return str(con.sql(f"SELECT CAST(NULL AS {text}) AS x").types[0])
    except duckdb.Error as e:
        raise ValueError(f"unknown type {type_name!r}: {e}") from None
    finally:
        con.close()


def is_float(t: str) -> bool:
    return t in FLOAT_TYPES


def is_sum_safe(t: str) -> bool:
    """SUM is exact (order independent) for integer and DECIMAL inputs only."""
    return t in INTEGER_TYPES or t.startswith("DECIMAL")


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def cast_select_sql(relation: str, schema: dict[str, str]) -> str:
    """SELECT that casts every column of ``relation`` to its canonical type."""
    cols = ", ".join(f"CAST({quote_ident(c)} AS {t}) AS {quote_ident(c)}" for c, t in schema.items())
    return f"SELECT {cols} FROM {quote_ident(relation)}"

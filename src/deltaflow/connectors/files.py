"""Source SPI and local CSV/Parquet sources (ARCHITECTURE.md §16.2).

Phase 3 simplification: a Source exposes SQL over its *current complete* content;
the CDC generator applies the timestamp window itself (predicate pushdown into
Parquet is done by DuckDB). ``keys_sql`` is evaluated *after* the incremental
extraction, so the key set is never older than the extracted increment (§7.5).
"""
from __future__ import annotations

import glob
from pathlib import Path
from typing import Protocol

from ..config import TableConfig
from ..errors import ConfigError, DataContractError
from ..types import quote_ident as q


def _sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


class Source(Protocol):
    def relation_sql(self, con) -> str:
        """SELECT returning exactly the table schema columns (canonical types), complete content."""

    def keys_sql(self, con) -> str:
        """SELECT DISTINCT primary-key columns of the complete current content (a FullKeySet)."""


class FileSource:
    def __init__(self, table: TableConfig, root: Path):
        if not table.source:
            raise ConfigError(f"table {table.name}: no source configured")
        self.table = table
        self.root = Path(root).resolve()
        self.kind = table.source["type"]
        self.pattern = table.source["path"]

    def files(self) -> list[str]:
        out = []
        for f in sorted(glob.glob(str(self.root / self.pattern), recursive=True)):
            p = Path(f).resolve()
            if not p.is_relative_to(self.root):
                raise ConfigError(f"table {self.table.name}: source file escapes project: {f}")
            if p.is_file():
                out.append(str(p))
        return out

    def relation_sql(self, con) -> str:
        files = self.files()
        cols = self.table.schema
        if not files:
            # A missing source must never be read as an empty table (it would imply deletions).
            # An empty table is represented by a valid zero-row file.
            raise DataContractError(f"table {self.table.name}: no source files match {self.pattern!r}")
        lst = ", ".join(_sql_str(f) for f in files)
        if self.kind == "parquet":
            reader = f"read_parquet([{lst}], union_by_name = true)"
        else:
            reader = f"read_csv([{lst}], header = true, all_varchar = true, union_by_name = true)"
        casts = ", ".join(f"CAST({q(c)} AS {t}) AS {q(c)}" for c, t in cols.items())
        return f"SELECT {casts} FROM {reader}"

    def keys_sql(self, con) -> str:
        pk = ", ".join(q(c) for c in self.table.primary_key)
        return f"SELECT DISTINCT {pk} FROM ({self.relation_sql(con)}) __k"

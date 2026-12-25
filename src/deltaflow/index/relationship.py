"""Relationship Index storage, pruned lookup and scan accounting (ARCHITECTURE.md §11, §15).

Index segments live in the same snapshot manifest as their table
(``tables.<t>.indexes.<name>.segments``) and use the LSM rule
"latest ``__seq`` per (key, pk), drop tombstones". A key change emits a tombstone
under the *old* key, so any lookup that reads every row group whose min/max could
contain the requested key sees all records for that (key, pk).

Pruning uses Parquet row-group statistics and is applied only to signed integer key
columns up to 64 bit (exact min/max as Python ints); other key types read every row
group of the segment (still correct, and visible in the ledger). Byte counts are
derived from Parquet metadata (selected column-chunk compressed sizes + footer),
not measured OS I/O.
"""
from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass, field

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from ..types import quote_ident as q


@dataclass
class ScanLedger:
    """Read accounting for one run. It also caches footers and row groups: segments are
    immutable and shared by snapshots a and b, so within a run every footer and row group is
    read (and counted in ``bytes_read``) at most once; repeated lookups are served from memory."""
    entries: list[dict] = field(default_factory=list)
    footers: dict = field(default_factory=dict)      # path -> (FileMetaData, column positions)
    groups: dict = field(default_factory=dict)       # (path, row group, columns) -> pa.Table

    def add(self, purpose: str, path: str, row_groups_read: int, row_groups_total: int,
            bytes_read: int, bytes_total: int) -> None:
        self.entries.append({"purpose": purpose, "path": path, "row_groups_read": row_groups_read,
                             "row_groups_total": row_groups_total, "bytes_read": bytes_read,
                             "bytes_total": bytes_total})

    def summary(self) -> dict:
        def agg(es):
            return {"files": len(es), "row_groups_read": sum(e["row_groups_read"] for e in es),
                    "row_groups_total": sum(e["row_groups_total"] for e in es),
                    "bytes_read": sum(e["bytes_read"] for e in es),
                    "bytes_total": sum(e["bytes_total"] for e in es)}
        out = agg(self.entries)
        out["by_purpose"] = {p: agg([e for e in self.entries if e["purpose"] == p])
                             for p in sorted({e["purpose"] for e in self.entries})}
        return out


def read_index(storage, segments: list[dict], key: list[str], columns: list[str], prune: dict[str, list[int]],
               ledger: ScanLedger, purpose: str) -> pa.Table | None:
    """Read the row groups that may contain a requested key.

    ``prune`` maps key columns of a signed-integer type (types.PRUNABLE_TYPES) to the sorted
    exact lookup values; other key columns are not pruned. Values are never matched in Python:
    the returned Arrow data is joined in DuckDB."""
    read_cols = list(columns) + ["__seq", "__op"]
    parts = []
    for seg in segments:
        path = seg["path"]
        footer_bytes = 0
        if path not in ledger.footers:
            with storage.open_input(path) as f:
                md = pq.ParquetFile(f).metadata
            ledger.footers[path] = (md, {md.schema.column(i).name: i for i in range(md.num_columns)})
            footer_bytes = md.serialized_size + 8
        md, pos = ledger.footers[path]
        selected = []
        for r in range(md.num_row_groups):
            rg = md.row_group(r)
            keep = True
            for k, vals in prune.items():
                if not vals:
                    keep = False
                    break
                st = rg.column(pos[k]).statistics
                if st is None or not st.has_min_max or not isinstance(st.min, int):
                    continue
                i = bisect_left(vals, st.min)
                if not (i < len(vals) and vals[i] <= st.max):
                    keep = False
                    break
            if keep:
                selected.append(r)
        cols_key = tuple(read_cols)
        missing = [r for r in selected if (path, r, cols_key) not in ledger.groups]
        nbytes = sum(md.row_group(r).column(pos[c]).total_compressed_size for r in missing for c in read_cols)
        # row_groups_read / bytes_read = newly read in this call (cache hits cost nothing)
        ledger.add(purpose, path, len(missing), md.num_row_groups, nbytes + footer_bytes, seg["bytes"])
        if missing:
            with storage.open_input(path) as f:
                t = pq.ParquetFile(f, metadata=md).read_row_groups(missing, columns=read_cols)
            off = 0
            for r in missing:  # split back per row group for reuse by later lookups
                n = md.row_group(r).num_rows
                ledger.groups[(path, r, cols_key)] = t.slice(off, n)
                off += n
        parts += [ledger.groups[(path, r, cols_key)] for r in selected]
    return _concat(parts) if parts else None


def _concat(parts: list[pa.Table]) -> pa.Table:
    """Concatenate segments whose columns differ only in nullability (DuckDB writes NOT NULL
    for some segments). Types must match exactly; only the nullable flag is relaxed."""
    types: dict[str, pa.DataType] = {}
    for t in parts:
        for f in t.schema:
            if f.name in types and types[f.name] != f.type:
                raise ValueError(f"segment column {f.name!r} has type {f.type}, expected {types[f.name]}")
            types.setdefault(f.name, f.type)
    if any([f.name for f in t.schema] != list(types) for t in parts):
        raise ValueError("segments have different column sets")
    schema = pa.schema([pa.field(n, ty, nullable=True) for n, ty in types.items()])
    return pa.concat_tables([t.cast(schema) for t in parts])


def merged_sql(relation: str, key: list[str], pk: list[str], columns: list[str]) -> str:
    part = ", ".join(q(c) for c in dict.fromkeys(list(key) + list(pk)))
    cols = ", ".join(q(c) for c in columns)
    return (f"SELECT {cols} FROM (SELECT *, row_number() OVER (PARTITION BY {part} ORDER BY __seq DESC) AS __rn "
            f"FROM {relation}) __m WHERE __rn = 1 AND __op = 'U'")


def index_sql(store, manifest: dict, table, name: str) -> str:
    """Live entries of index ``name`` at a snapshot (full read; used for verification)."""
    ix = manifest["tables"][table.name]["indexes"][name]
    cols = ix["columns"]
    if not ix["segments"]:
        typed = ", ".join(f"CAST(NULL AS {table.schema[c]}) AS {q(c)}" for c in cols)
        return f"SELECT {typed} WHERE FALSE"
    files = ", ".join("'" + store._local(s["path"]).replace("'", "''") + "'" for s in ix["segments"])
    return merged_sql(f"read_parquet([{files}])", ix["key"], table.primary_key, cols)


def verify_indexes(store, config, snapshot: int) -> list[str]:
    """Every index must equal the projection of its table at the same snapshot (multiset)."""
    problems = []
    manifest = store.manifest(snapshot)
    con = duckdb.connect()
    try:
        for tname, entry in manifest["tables"].items():
            if tname not in config.tables:
                continue
            t = config.tables[tname]
            for name, ix in (entry.get("indexes") or {}).items():
                cols = ", ".join(q(c) for c in ix["columns"])
                proj = f"SELECT {cols} FROM ({store.table_sql(manifest, t, 'alive')}) __t"
                idx = index_sql(store, manifest, t, name)
                n = con.execute(f"SELECT count(*) FROM (({proj}) EXCEPT ALL ({idx}) UNION ALL "
                                f"(({idx}) EXCEPT ALL ({proj})))").fetchall()[0][0]
                if n:
                    problems.append(f"snapshot {snapshot} index {name}: {n} rows differ from table projection")
    finally:
        con.close()
    return problems

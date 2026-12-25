"""Impact Resolver (ARCHITECTURE.md §9.4, §10).

AK = union over every alias X of every changed table T of
       Up_{D_a}(X, before images of T)  ∪  Up_{D_b}(X, after images of T)
where Up walks the alias tree from X to the anchor (re-rooted, see graph.AliasGraph)
by equi-join lookups in the *same* snapshot as the image (before -> a, after -> b).
Residual ON / WHERE / derived-table filters are ignored (sound over-approximation).
Lookups use the persistent Relationship Index with row-group pruning; if an index is
absent in a snapshot the table is scanned and the scan is reported.
"""
from __future__ import annotations

import itertools
from collections import defaultdict
from dataclasses import dataclass, field

import duckdb
import pyarrow as pa

from ..config import ProjectConfig
from ..errors import IncrementalRejected
from ..graph import AliasGraph, IndexSpec, index_specs
from ..index.relationship import ScanLedger, merged_sql, read_index
from ..sql import QueryModel
from ..state.store import StateStore
from ..types import PRUNABLE_TYPES
from ..types import quote_ident as q


@dataclass
class ImpactResult:
    pipeline: str
    from_snapshot: int
    to_snapshot: int
    partition_columns: list[str]
    keys: list[tuple]  # display / test form (Python values; may lose sub-microsecond precision)
    key_table: pa.Table | None = None  # exact affected partition keys (DuckDB -> Arrow, no Python conversion)
    key_rel: str | None = None  # temp table name of the keys (valid only on a caller-owned connection)
    steps: list[dict] = field(default_factory=list)
    table_scans: list[str] = field(default_factory=list)
    scan: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {"pipeline": self.pipeline, "from_snapshot": self.from_snapshot, "to_snapshot": self.to_snapshot,
                "partition_columns": self.partition_columns, "affected_key_count": len(self.keys),
                "steps": self.steps, "table_scans": self.table_scans, "scan": self.scan}


class ImpactResolver:
    def __init__(self, config: ProjectConfig, store: StateStore, model: QueryModel,
                 specs: dict[str, IndexSpec] | None = None):
        if not model.incremental_safe:
            raise IncrementalRejected(f"pipeline {model.pipeline} is not incremental-safe: "
                                      f"{[r.code for r in model.reasons]}")
        self.config, self.store, self.model = config, store, model
        self.g = AliasGraph(model)
        self.specs = index_specs(config) if specs is None else specs
        self._ignore_before = False  # test-only: sensitivity check of the completeness tests
        self._n = itertools.count()

    def resolve(self, a: int, b: int, con=None, ledger: ScanLedger | None = None,
                materialize_keys: bool = True) -> ImpactResult:
        """Values stay inside DuckDB (temp tables / Arrow) end to end; nothing is converted to
        Python except signed-integer pruning values and the display list ``keys``.

        With a caller-owned ``con`` the exact key set stays available as temp table
        ``res.key_rel`` (columns = anchor partition columns) for the join engine."""
        if not 0 <= a <= b:
            raise ValueError(f"invalid snapshot range ({a}, {b}]")
        g = self.g
        ledger = ScanLedger() if ledger is None else ledger
        res = ImpactResult(self.model.pipeline, a, b, g.partition_columns, [])
        affected: list[str] = []                                  # temp tables with partition columns
        seeds: dict[tuple[str, int], list[str]] = defaultdict(list)  # temp tables with up_cols(alias)
        own = con is None
        con = duckdb.connect() if own else con
        try:
            for table in sorted({n.table for n in g.nodes.values()}):
                paths = self.store.cdc_paths(a, b, table)
                if not paths:
                    continue
                for p, size in paths:
                    ledger.add("cdc", p, 1, 1, size, size)
                rel = self._tmp(con, self.store.net_changes_sql(a, b, self.config.tables[table]))
                for x in g.aliases_of(table):
                    cols = g.up_cols(x)
                    for image, snap in (("B", a), ("A", b)):
                        if image == "B" and self._ignore_before:
                            continue
                        cond = f"__image = '{image}'"
                        if x != g.anchor:
                            cond += "".join(f" AND {q(c)} IS NOT NULL" for c in cols)
                        s = self._tmp(con, f"SELECT DISTINCT {', '.join(q(c) for c in cols)} FROM {rel} "
                                           f"WHERE {cond}")
                        (affected if x == g.anchor else seeds[(x, snap)]).append(s)
                        res.steps.append({"step": "seed", "alias": x, "image": image, "snapshot": snap,
                                          "values": None})
            for x in sorted(g.toward, key=lambda z: -g.depth[z]):
                v, x_cols, v_cols = g.toward[x]
                for snap in (a, b):
                    if not seeds.get((x, snap)):
                        continue
                    nn = " AND ".join(f"{q(c)} IS NOT NULL" for c in x_cols)
                    vals = self._tmp(con, f"SELECT DISTINCT * FROM ({self._union(seeds[(x, snap)])}) __u WHERE {nn}")
                    out = self._lookup(con, ledger, res, snap, g.table(v), v_cols, x_cols, vals,
                                       g.up_cols(v), f"{x}->{v}")
                    if out is not None:
                        (affected if v == g.anchor else seeds[(v, snap)]).append(out)
            if affected:
                key_sql = f"SELECT DISTINCT * FROM ({self._union(affected)}) __k"
            else:
                key_sql = "SELECT " + ", ".join(f"CAST(NULL AS {p['type']}) AS {q(c)}" for p, c in
                                                zip(self.model.partition_key, g.partition_columns)) + " WHERE FALSE"
            res.key_rel = self._tmp(con, key_sql)
            if not materialize_keys:
                return res
            res.key_table = con.sql(f"SELECT * FROM {res.key_rel} ORDER BY ALL").to_arrow_table()
            res.keys = [tuple(r) for r in con.execute(f"SELECT * FROM {res.key_rel} ORDER BY ALL").fetchall()]
        finally:
            if own:
                con.close()
            res.scan = ledger.summary()
        return res

    def _tmp(self, con, sql: str) -> str:
        name = f"__t{next(self._n)}"
        con.execute(f"CREATE TEMP TABLE {name} AS {sql}")
        return name

    @staticmethod
    def _count(con, rel: str) -> int:
        return con.execute(f"SELECT count(*) FROM {rel}").fetchall()[0][0]

    @staticmethod
    def _union(rels: list[str]) -> str:
        return " UNION ALL ".join(f"SELECT * FROM {r}" for r in rels)

    def _lookup(self, con, ledger: ScanLedger, res: ImpactResult, snap: int, table: str, cols: list[str],
                val_cols: list[str], vals: str, out: list[str], label: str,
                nullsafe: bool = False) -> str | None:
        """Rows of ``table`` at ``snap`` with cols = vals.val_cols (pairwise); returns a temp table of ``out``.
        ``nullsafe`` matches with IS NOT DISTINCT FROM (partition keys) instead of join ``=``."""
        t = self.config.tables[table]
        manifest = self.store.manifest(snap)
        entry = manifest["tables"].get(table)
        if entry is None:
            return None
        spec = None
        for s in self.specs.values():
            ix = (entry.get("indexes") or {}).get(s.name)
            if (s.table == table and set(s.key) == set(cols) and set(out) <= set(s.columns) and ix
                    and ix["key"] == list(s.key) and ix["columns"] == list(s.columns)):
                spec = s
                break
        n = next(self._n)
        n_vals = None  # only known when pruning values were fetched (no extra count query)
        if spec is not None:
            prune = {}
            for k in spec.key:
                vc = val_cols[cols.index(k)]
                # prune only on signed <=64-bit int index columns and exact Python int values
                # (bool/float/Decimal values or NULLs disable pruning for this column)
                if t.schema[k] in PRUNABLE_TYPES:
                    pv = [r[0] for r in con.execute(f"SELECT DISTINCT {q(vc)} FROM {vals} ORDER BY 1").fetchall()]
                    n_vals = len(pv)
                    if not pv:
                        return None
                    if all(type(v) is int for v in pv):  # NULL keys (null-safe) can sit in any row group
                        prune[k] = pv
            arrow = read_index(self.store.storage, entry["indexes"][spec.name]["segments"], list(spec.key),
                               list(spec.columns), prune, ledger, f"index:{spec.name}")
            if arrow is None:
                res.steps.append({"step": "lookup", "edge": label, "snapshot": snap, "index": spec.name,
                                  "values": n_vals, "rows": 0})
                return None
            con.register(f"__ix{n}", arrow)
            base = merged_sql(f"__ix{n}", list(spec.key), t.primary_key, list(spec.columns))
            source = spec.name
        else:
            base = self.store.table_sql(manifest, t, "alive")
            for s in entry["segments"]:
                ledger.add(f"table_scan:{table}", s["path"], 0, 0, s["bytes"], s["bytes"])
            res.table_scans.append(f"{table}({', '.join(cols)})@{snap}")
            source = "table_scan"
        # plain SQL equality, same comparison semantics as the business join
        op = "IS NOT DISTINCT FROM" if nullsafe else "="
        on = " AND ".join(f"x.{q(c)} {op} v.{q(vc)}" for c, vc in zip(cols, val_cols))
        rel = self._tmp(con, f"SELECT DISTINCT {', '.join(f'x.{q(o)}' for o in out)} FROM ({base}) x "
                             f"JOIN {vals} v ON {on}")
        if spec is not None:
            con.unregister(f"__ix{n}")
        res.steps.append({"step": "lookup", "edge": label, "snapshot": snap, "index": source,
                          "values": n_vals, "rows": None})
        return rel

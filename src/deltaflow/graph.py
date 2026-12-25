"""Dependency Graph (ARCHITECTURE.md §8.5) and Relationship Index specifications (§11.1).

``AliasGraph`` re-roots a pipeline's alias tree at its anchor: for every alias X,
``toward[X] = (V, x_cols, v_cols)`` is the next hop V on the path to the anchor and
the equi-join columns (base-table columns) on both sides, pairwise aligned.

Index specs are the union over all incremental-safe pipelines:
  * upward lookup keys  (V.table, v_cols)  - used by the Impact Resolver
  * downward keys       (X.table, x_cols)  - used by the join engine (Phase 5)
  * a primary-key index for every referenced table
Every index of table T carries the same narrow projection: pk + all link columns
of T + anchor partition columns ("carry"), so one lookup yields the columns needed
for the next hop.
"""
from __future__ import annotations

import hashlib
import json
from collections import deque
from dataclasses import dataclass

import sqlglot
from sqlglot import exp

from .config import ProjectConfig
from .sql import QueryModel, analyze_pipeline


@dataclass(frozen=True)
class IndexSpec:
    table: str
    key: tuple[str, ...]
    columns: tuple[str, ...]  # key columns first, then carried columns

    @property
    def name(self) -> str:
        """Injective: a digest of the exact (table, key) list disambiguates names such as
        key (a, b) vs a single column named ``a__b``; the prefix is for readability only."""
        digest = hashlib.sha256(json.dumps([self.table, list(self.key)]).encode()).hexdigest()[:12]
        return f"{self.table}__{'_'.join(self.key)}__{digest}"

    def definition(self) -> dict:
        return {"key": list(self.key), "columns": list(self.columns)}


class AliasGraph:
    def __init__(self, model: QueryModel):
        if model.anchor is None:
            raise ValueError(f"pipeline {model.pipeline} has no anchor")
        self.model = model
        self.anchor = model.anchor
        self.nodes = model.aliases
        adj: dict[str, list[tuple[str, list[str], list[str]]]] = {a: [] for a in self.nodes}
        for x, n in self.nodes.items():
            if n.parent:
                adj[x].append((n.parent, n.child_base_columns, n.parent_base_columns))
                adj[n.parent].append((x, n.parent_base_columns, n.child_base_columns))
        self.toward: dict[str, tuple[str, list[str], list[str]]] = {}
        self.depth = {self.anchor: 0}
        queue = deque([self.anchor])
        while queue:
            v = queue.popleft()
            for x, v_cols, x_cols in adj[v]:
                if x not in self.depth:
                    self.depth[x] = self.depth[v] + 1
                    self.toward[x] = (v, x_cols, v_cols)
                    queue.append(x)
        self.partition_columns = [p["column"].split(".", 1)[1] for p in model.partition_key]

    def table(self, alias: str) -> str:
        return self.nodes[alias].table

    def up_cols(self, alias: str) -> list[str]:
        return self.partition_columns if alias == self.anchor else self.toward[alias][1]

    def aliases_of(self, table: str) -> list[str]:
        return [a for a, n in self.nodes.items() if n.table == table]


def safe_models(config: ProjectConfig) -> list[QueryModel]:
    return [m for m in (analyze_pipeline(config, n) for n in config.pipelines) if m.incremental_safe]


def referenced_columns(config: ProjectConfig, model: QueryModel) -> dict[str, set[str]]:
    """Base-table columns read by the pipeline SQL, per table (scoped by SELECT).

    A ``*`` / ``t.*`` projection in the original SQL (not ``COUNT(*)``) makes every column of
    every used table referenced. If a column referenced by the SQL were missing here, the
    incremental query would fail with a binder error (never a silent wrong result)."""
    used = {n.table for n in model.aliases.values()}
    out: dict[str, set[str]] = {t: set() for t in used}
    raw = sqlglot.parse_one(model.sql, read="duckdb")
    if any(s.find_ancestor(exp.AggFunc) is None for s in raw.find_all(exp.Star)):
        return {t: set(config.tables[t].schema) for t in used}
    tree = sqlglot.parse_one(model.normalized_sql, read="duckdb")
    for col in tree.find_all(exp.Column):
        sel = col.find_ancestor(exp.Select)
        if sel is None:
            continue
        scope = {}
        frm = sel.args.get("from") or sel.args.get("from_")
        items = ([frm.this] if frm is not None else []) + [j.this for j in sel.args.get("joins") or []]
        for it in items:
            if isinstance(it, exp.Table) and it.name in config.tables:
                scope[it.alias_or_name] = it.name
        t = scope.get(col.table)
        if t is not None and col.name in config.tables[t].schema:
            out.setdefault(t, set()).add(col.name)
    return out


def index_specs(config: ProjectConfig, models: list[QueryModel] | None = None) -> dict[str, IndexSpec]:
    """Index set shared by all incremental-safe pipelines. Every index of a table carries the
    same projection: pk + link columns + partition columns + every column a pipeline reads,
    so the downward closure (engine) can be built from indexes alone."""
    models = safe_models(config) if models is None else models
    keys: dict[str, dict[frozenset, tuple[str, ...]]] = {}
    link: dict[str, set[str]] = {}

    def add_key(table: str, cols: list[str]) -> None:
        if len(set(cols)) != len(cols):  # guarded by analyzer reason DUPLICATE_JOIN_COLUMN
            raise ValueError(f"duplicate join column in {table}{cols}")
        pk = config.tables[table].primary_key
        k = tuple(pk) if set(cols) == set(pk) else tuple(sorted(cols))
        keys.setdefault(table, {}).setdefault(frozenset(k), k)

    for m in models:
        g = AliasGraph(m)
        for a, n in g.nodes.items():
            add_key(n.table, config.tables[n.table].primary_key)
            link.setdefault(n.table, set())
        link[g.table(g.anchor)].update(g.partition_columns)
        add_key(g.table(g.anchor), g.partition_columns)  # anchor rows by partition key (closure root)
        for t, cols in referenced_columns(config, m).items():
            link.setdefault(t, set()).update(cols)
        for x, (v, x_cols, v_cols) in g.toward.items():
            tx, tv = g.table(x), g.table(v)
            link[tx].update(x_cols)
            link[tv].update(v_cols)
            add_key(tv, v_cols)
            add_key(tx, x_cols)
    specs = {}
    for table, ks in keys.items():
        carry = sorted(set(config.tables[table].primary_key) | link.get(table, set()))
        for k in ks.values():
            s = IndexSpec(table, k, k + tuple(c for c in carry if c not in k))
            specs[s.name] = s
    return dict(sorted(specs.items()))

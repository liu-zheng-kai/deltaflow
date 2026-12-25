"""SQL subset checker and alias-level dependency graph (ARCHITECTURE.md §8).

Hard errors (unknown table/column, unparsable SQL, missing result_key) raise
ConfigError. Anything that cannot be *proven* safe for incremental execution
is recorded as a Reason and makes ``incremental_safe`` False (C1-C13).
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from typing import Any, Iterable

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from ..errors import ConfigError
from ..types import is_float, is_sum_safe

FORMAT_VERSION = 1


def _classes(*names: str) -> tuple[type, ...]:
    return tuple(c for c in (getattr(exp, n, None) for n in names) if isinstance(c, type))


SET_OPS = _classes("Union", "Intersect", "Except")
QUERY_TYPES = _classes("Select", "Union", "Intersect", "Except", "SetOperation")
LIMITS = _classes("Limit", "Offset", "Fetch")
GROUPING = _classes("Cube", "Rollup", "GroupingSets")
NONDET = _classes("CurrentDate", "CurrentTimestamp", "CurrentTime", "CurrentDatetime",
                  "Rand", "Random", "Uuid", "GenerateUuid")
NONDET_NAMES = {"now", "random", "uuid", "gen_random_uuid", "current_date", "current_timestamp",
                "current_time", "today", "get_current_timestamp", "transaction_timestamp",
                "setseed", "nextval", "currval", "current_localtimestamp", "current_localtime"}
ORDER_SENSITIVE = _classes("GroupConcat", "ArrayAgg", "First", "Last", "AnyValue", "StringAgg",
                           "ArrayConcatAgg", "ArgMax", "ArgMin")
ORDER_SENSITIVE_NAMES = {"string_agg", "group_concat", "listagg", "list", "array_agg", "first", "last",
                         "any_value", "arbitrary", "arg_max", "arg_min", "histogram"}
BAD_FROM =_classes("Lateral", "Values", "Unnest", "Pivot", "TableSample")
ALLOWED = set(_classes(
    "Select", "From", "Join", "Where", "Group", "Having", "Order", "Ordered", "With", "CTE",
    "Subquery", "Table", "TableAlias", "Identifier", "Column", "Alias", "Star", "Literal",
    "Boolean", "Null", "Paren", "Tuple", "And", "Or", "Not", "EQ", "NEQ", "NullSafeEQ",
    "NullSafeNEQ", "GT", "GTE", "LT", "LTE", "Is", "In", "Between", "Like", "ILike", "Add",
    "Sub", "Mul", "Div", "IntDiv", "Mod", "Neg", "Case", "If", "Coalesce", "Nullif", "Cast",
    "TryCast", "DataType", "DataTypeParam", "Concat", "DPipe", "Upper", "Lower", "Length",
    "Substring", "Trim", "Abs", "Round", "Floor", "Ceil", "Greatest", "Least", "Extract",
    "DateTrunc", "TimestampTrunc", "DateAdd", "DateSub", "DateDiff", "Year", "Month", "Day",
    "Interval", "Var", "Distinct", "Count", "Sum", "Min", "Max", "LogicalAnd", "LogicalOr",
))
_FLOAT_ENUMS = {exp.DataType.Type.FLOAT, exp.DataType.Type.DOUBLE}
_INT_ENUMS = set(getattr(exp.DataType, "INTEGER_TYPES", set()))


@dataclass(frozen=True)
class Reason:
    code: str
    detail: str


@dataclass
class AliasNode:
    alias: str
    table: str                       # underlying base table
    kind: str                        # base | filtered | aggregated
    parent: str | None = None
    edge_type: str | None = None     # INNER | LEFT
    parent_columns: list[str] = field(default_factory=list)       # names visible on parent alias
    child_columns: list[str] = field(default_factory=list)        # names visible on this alias
    parent_base_columns: list[str] = field(default_factory=list)  # base-table columns
    child_base_columns: list[str] = field(default_factory=list)
    residual: list[str] = field(default_factory=list)
    outputs: dict[str, str | None] = field(default_factory=dict)  # derived: output -> base column
    group_columns: list[str] = field(default_factory=list)

    def base_col(self, name: str, schema: dict[str, str]) -> str | None:
        if self.kind == "base":
            return name if name in schema else None
        return self.outputs.get(name)


@dataclass
class QueryModel:
    pipeline: str
    sql: str
    normalized_sql: str
    result_key: list[str]
    output_columns: list[str]
    reasons: list[Reason]
    warnings: list[Reason]
    aliases: dict[str, AliasNode]
    join_order: list[str]
    inner_core: list[str]
    anchor: str | None
    partition_key: list[dict[str, str]]
    required_indexes: list[dict[str, Any]]
    fingerprint: str

    @property
    def incremental_safe(self) -> bool:
        return not self.reasons and self.anchor is not None and bool(self.partition_key)

    def to_dict(self) -> dict[str, Any]:
        return {
            "pipeline": self.pipeline,
            "incremental_safe": self.incremental_safe,
            "reasons": [asdict(r) for r in self.reasons],
            "warnings": [asdict(w) for w in self.warnings],
            "anchor": self.anchor,
            "anchor_table": self.aliases[self.anchor].table if self.anchor in self.aliases else None,
            "partition_key": self.partition_key,
            "result_key": self.result_key,
            "output_columns": self.output_columns,
            "join_order": self.join_order,
            "inner_core": self.inner_core,
            "aliases": {
                a: {k: v for k, v in asdict(n).items() if k not in ("outputs",)}
                for a, n in self.aliases.items()
            },
            "required_indexes": self.required_indexes,
            "fingerprint": self.fingerprint,
            "normalized_sql": self.normalized_sql,
        }


def _iter(root: exp.Expression) -> Iterable[exp.Expression]:
    for item in root.walk():
        yield item[0] if isinstance(item, tuple) else item


def _arg(node: exp.Expression, *names: str):
    for n in names:
        v = node.args.get(n)
        if v is not None:
            return v
    return None


def _has_agg(nodes: Iterable[exp.Expression | None]) -> bool:
    return any(n is not None and next(n.find_all(exp.AggFunc), None) is not None for n in nodes)


class _Analyzer:
    def __init__(self, tables, relationships, name, sql, result_key, partition_by):
        self.tables = tables
        self.relationships = relationships
        self.name = name
        self.sql = sql
        self.result_key = list(result_key)
        self.partition_by = list(partition_by) if partition_by else None
        self.schema = {t: dict(c.schema) for t, c in tables.items()}
        self.reasons: list[Reason] = []
        self.warnings: list[Reason] = []
        self.nodes: dict[str, AliasNode] = {}
        self.order: list[str] = []
        self.core: list[str] = []
        self.anchor: str | None = None
        self.partition_key: list[dict[str, str]] = []
        self.indexes: list[dict[str, Any]] = []
        self.body_tables: dict[int, str] = {}
        self.output_columns: list[str] = []

    def add(self, code: str, detail: str) -> None:
        r = Reason(code, detail)
        if r not in self.reasons:
            self.reasons.append(r)

    def err(self, msg: str) -> ConfigError:
        return ConfigError(f"pipeline {self.name}: {msg}")

    # -- driver ----------------------------------------------------------------
    def run(self) -> QueryModel:
        try:
            stmts = [s for s in sqlglot.parse(self.sql, read="duckdb") if s is not None]
        except SqlglotError as e:
            raise self.err(f"SQL parse error: {e}") from None
        if len(stmts) != 1:
            raise self.err(f"expected exactly one SQL statement, found {len(stmts)}")
        tree = stmts[0]
        if not isinstance(tree, QUERY_TYPES):
            raise self.err("SQL must be a SELECT query")
        self._check_tables(tree)
        self._walk(tree)

        qualified = None
        try:
            qualified = self._qualify(tree.copy())
        except Exception as e:  # noqa: BLE001 - sqlglot raises several types
            if self.reasons:
                self.add("UNPROVEN_SYNTAX", f"column qualification failed: {e}")
            else:
                raise self.err(f"cannot resolve columns: {e}") from None
        top = qualified if qualified is not None else tree
        outputs = list(top.named_selects)
        missing = [k for k in self.result_key if k not in outputs]
        if missing:
            raise self.err(f"result_key columns not in SQL output: {missing}")
        if len(set(outputs)) != len(outputs):
            raise self.err(f"duplicate output column names: {outputs}")
        self.output_columns = outputs

        if isinstance(qualified, exp.Select):
            try:
                self._structure(qualified)
            except ConfigError:
                raise
            except Exception as e:  # noqa: BLE001 - never crash into "safe"
                self.add("UNPROVEN_SYNTAX", f"analyzer could not prove structure: {e}")
            try:
                self._check_sums(qualified)
            except Exception as e:  # noqa: BLE001
                self.add("NONDETERMINISTIC_AGGREGATE", f"could not prove SUM argument types: {e}")
        elif not self.reasons:
            self.add("UNPROVEN_SYNTAX", "top-level query is not a simple SELECT")

        if self.anchor is None and not any(r.code == "NO_VALID_ANCHOR" for r in self.reasons) \
                and isinstance(qualified, exp.Select) and not self.reasons:
            self.add("NO_VALID_ANCHOR", "no anchor could be determined")

        normalized = top.sql(dialect="duckdb")
        used = sorted({n.table for n in self.nodes.values()} or
                      {t.name for t in tree.find_all(exp.Table) if t.name in self.tables})
        fp_src = json.dumps({
            "format": FORMAT_VERSION, "sql": normalized, "result_key": self.result_key,
            "partition_by": self.partition_by, "schemas": {t: self.schema[t] for t in used},
            "primary_keys": {t: self.tables[t].primary_key for t in used},
        }, sort_keys=True)
        return QueryModel(
            pipeline=self.name, sql=self.sql, normalized_sql=normalized,
            result_key=self.result_key, output_columns=self.output_columns,
            reasons=self.reasons, warnings=self.warnings, aliases=self.nodes,
            join_order=self.order, inner_core=self.core, anchor=self.anchor,
            partition_key=self.partition_key, required_indexes=self.indexes,
            fingerprint="sha256:" + hashlib.sha256(fp_src.encode()).hexdigest(),
        )

    # -- syntax-level checks (on the raw parse) ---------------------------------
    def _check_tables(self, tree: exp.Expression) -> None:
        ctes = {c.alias_or_name for c in tree.find_all(exp.CTE)}
        for t in tree.find_all(exp.Table):
            if isinstance(t.this, exp.Identifier) and t.name not in self.tables and t.name not in ctes:
                raise self.err(f"unknown table {t.name!r}")

    def _walk(self, root: exp.Expression) -> None:
        for node in _iter(root):
            parent = node.parent
            name = type(node).__name__
            if isinstance(node, SET_OPS):
                self.add("SET_OPERATION", name.upper())
            elif isinstance(node, LIMITS):
                self.add("LIMIT", name.upper())
            elif isinstance(node, exp.Window):
                self.add("WINDOW_FUNCTION", node.sql(dialect="duckdb"))
            elif isinstance(node, exp.Qualify):
                self.add("WINDOW_FUNCTION", "QUALIFY")
            elif isinstance(node, GROUPING):
                self.add("GROUPING_SETS", name.upper())
            elif isinstance(node, exp.Exists):
                self.add("SUBQUERY", "EXISTS")
            elif isinstance(node, exp.Subquery):
                if not isinstance(parent, (exp.From, exp.Join)):
                    self.add("SUBQUERY", "subquery outside FROM/JOIN")
            elif isinstance(node, exp.Select):
                if parent is not None and not isinstance(parent, (exp.CTE, exp.Subquery) + SET_OPS):
                    self.add("SUBQUERY", "nested SELECT")
            elif isinstance(node, NONDET):
                self.add("NONDETERMINISTIC_FUNCTION", name)
            elif isinstance(node, exp.Anonymous):
                fname = str(node.name).lower()
                if fname in NONDET_NAMES:
                    self.add("NONDETERMINISTIC_FUNCTION", fname)
                elif fname in ORDER_SENSITIVE_NAMES:
                    self.add("ORDER_SENSITIVE_AGGREGATE", fname)
                else:
                    self.add("UNKNOWN_FUNCTION", fname)
            elif isinstance(node, ORDER_SENSITIVE):
                self.add("ORDER_SENSITIVE_AGGREGATE", name)
            elif isinstance(node, exp.Avg):
                self.add("NONDETERMINISTIC_AGGREGATE", "AVG returns DOUBLE; use SUM/COUNT or DECIMAL division")
            elif isinstance(node, exp.Table):
                if not isinstance(node.this, exp.Identifier):
                    self.add("EXTERNAL_TABLE_FUNCTION", node.sql(dialect="duckdb"))
            elif isinstance(node, BAD_FROM):
                self.add("UNSUPPORTED_FROM_ITEM", name)
            elif type(node) in ALLOWED:
                pass
            elif isinstance(node, exp.AggFunc):
                self.add("NONDETERMINISTIC_AGGREGATE", f"aggregate {name} not in whitelist")
            elif isinstance(node, exp.Func):
                self.add("UNKNOWN_FUNCTION", name)
            else:
                self.add("UNPROVEN_SYNTAX", name)

            if isinstance(parent, (exp.From, exp.Join)) and node.arg_key == "this" \
                    and not isinstance(node, (exp.Table, exp.Subquery)):
                self.add("EXTERNAL_TABLE_FUNCTION" if isinstance(node, exp.Func) else "UNSUPPORTED_FROM_ITEM",
                         node.sql(dialect="duckdb"))
            if isinstance(node, exp.In) and node.args.get("query") is not None:
                self.add("SUBQUERY", "IN (subquery)")
            if isinstance(node, exp.Distinct) and node.args.get("on") is not None:
                self.add("UNPROVEN_SYNTAX", "DISTINCT ON")
            if isinstance(node, exp.Group) and any(node.args.get(k) for k in ("grouping_sets", "cube", "rollup")):
                self.add("GROUPING_SETS", "GROUP BY with grouping sets / CUBE / ROLLUP")
            if isinstance(node, exp.Join) and node.args.get("using"):
                self.add("UNSUPPORTED_JOIN_TYPE", "JOIN ... USING")

    def _qualify(self, tree: exp.Expression) -> exp.Expression:
        from sqlglot.optimizer.qualify import qualify

        try:
            return qualify(tree, dialect="duckdb", schema=self.schema, identify=False,
                           quote_identifiers=False, validate_qualify_columns=True)
        except TypeError:
            return qualify(tree, dialect="duckdb", schema=self.schema, identify=False)

    # -- structural analysis (on the qualified tree) ----------------------------
    def _structure(self, q: exp.Select) -> None:
        ctes: dict[str, exp.Expression] = {}
        w = _arg(q, "with", "with_")
        if w is not None:
            if w.args.get("recursive"):
                self.add("RECURSIVE_CTE", "WITH RECURSIVE")
                return
            for cte in w.expressions:
                ctes[cte.alias_or_name] = cte.this
        frm = _arg(q, "from", "from_")
        if frm is None:
            self.add("UNSUPPORTED_FROM_ITEM", "query without FROM")
            return
        items = [(frm.this, None)] + [(j.this, j) for j in (q.args.get("joins") or [])]
        for item, join in items:
            node = self._node(item, ctes)
            if node is None:
                return
            if node.alias in self.nodes:
                self.add("UNPROVEN_SYNTAX", f"duplicate alias {node.alias}")
                return
            if join is None:
                self.nodes[node.alias] = node
                self.order.append(node.alias)
                self.core.append(node.alias)
            elif not self._attach(node, join):
                return
        self._anchor(q)
        self._indexes_and_relationships()

    def _node(self, item: exp.Expression, ctes: dict[str, exp.Expression]) -> AliasNode | None:
        if isinstance(item, exp.Table):
            if not isinstance(item.this, exp.Identifier):
                self.add("EXTERNAL_TABLE_FUNCTION", item.sql(dialect="duckdb"))
                return None
            alias = item.alias_or_name
            if item.name in ctes:
                return self._derived(alias, ctes[item.name])
            if item.name in self.tables:
                return AliasNode(alias, item.name, "base")
            raise self.err(f"unknown table {item.name!r}")
        if isinstance(item, exp.Subquery):
            return self._derived(item.alias_or_name, item.this)
        self.add("UNSUPPORTED_FROM_ITEM", item.sql(dialect="duckdb"))
        return None

    def _derived(self, alias: str, sel: exp.Expression) -> AliasNode | None:
        def bad(detail: str) -> None:
            self.add("UNSUPPORTED_DERIVED_TABLE", f"{alias}: {detail}")

        if not isinstance(sel, exp.Select):
            return bad("must be a simple SELECT")
        if _arg(sel, "with", "with_") is not None or sel.args.get("joins"):
            return bad("must read exactly one table (no joins / nested CTEs)")
        frm = _arg(sel, "from", "from_")
        src = frm.this if frm is not None else None
        if not isinstance(src, exp.Table) or not isinstance(src.this, exp.Identifier) \
                or src.name not in self.tables:
            return bad("must read one declared base table")
        if sel.args.get("distinct") is not None:
            return bad("DISTINCT is not supported in derived tables")
        self.body_tables[id(sel)] = src.name
        outputs: dict[str, str | None] = {}
        for e in sel.expressions:
            inner = e.this if isinstance(e, exp.Alias) else e
            outputs[e.alias_or_name] = inner.name if isinstance(inner, exp.Column) else None
        group = sel.args.get("group")
        group_cols: list[str] = []
        if group is not None:
            if any(group.args.get(k) for k in ("grouping_sets", "cube", "rollup")):
                self.add("GROUPING_SETS", f"derived table {alias}")
                return None
            for g in group.expressions:
                if not isinstance(g, exp.Column):
                    return bad("GROUP BY must use plain columns")
                group_cols.append(g.name)
        elif _has_agg(list(sel.expressions) + [sel.args.get("having")]) or sel.args.get("having"):
            self.add("GLOBAL_AGGREGATE", f"derived table {alias} aggregates without GROUP BY")
            return None
        kind = "aggregated" if group is not None else "filtered"
        return AliasNode(alias, src.name, kind, outputs=outputs, group_columns=group_cols)

    def _attach(self, node: AliasNode, j: exp.Join) -> bool:
        side = (j.side or "").upper()
        kind = (j.kind or "").upper()
        if j.args.get("method") or j.args.get("using"):
            self.add("UNSUPPORTED_JOIN_TYPE", j.sql(dialect="duckdb"))
            return False
        if side == "" and kind in ("", "INNER"):
            edge = "INNER"
        elif side == "LEFT" and kind in ("", "OUTER"):
            edge = "LEFT"
        else:
            self.add("UNSUPPORTED_JOIN_TYPE", f"{side} {kind} JOIN {node.alias}".strip())
            return False
        on = j.args.get("on")
        if on is None:
            self.add("UNSUPPORTED_JOIN_TYPE", f"join of {node.alias} without ON (cross/comma join)")
            return False
        refs = {c.table for c in on.find_all(exp.Column)}
        if "" in refs:
            self.add("UNPROVEN_SYNTAX", f"unqualified column in ON of {node.alias}")
            return False
        others = refs - {node.alias}
        if len(others) > 1:
            self.add("JOIN_REFERENCES_MULTIPLE_ALIASES", f"{node.alias}: {sorted(others)}")
            return False
        if not others or node.alias not in refs:
            self.add("NON_EQUI_JOIN", f"{node.alias}: ON does not link to exactly one earlier alias")
            return False
        parent = others.pop()
        if parent not in self.nodes:
            self.add("UNPROVEN_SYNTAX", f"{node.alias}: ON references later alias {parent}")
            return False
        conj = list(on.flatten()) if isinstance(on, exp.And) else [on]
        pairs, residual = [], []
        for c in conj:
            c = c.unnest()
            if isinstance(c, exp.EQ) and isinstance(c.left, exp.Column) and isinstance(c.right, exp.Column) \
                    and {c.left.table, c.right.table} == {parent, node.alias}:
                pc, cc = (c.left, c.right) if c.left.table == parent else (c.right, c.left)
                pairs.append((pc.name, cc.name))
            else:
                residual.append(c.sql(dialect="duckdb"))
        if not pairs:
            self.add("NON_EQUI_JOIN", f"{node.alias}: no column = column equality with {parent}")
            return False
        pnode = self.nodes[parent]
        if pnode.kind == "aggregated":
            self.add("UNSUPPORTED_DERIVED_TABLE", f"aggregated derived table {parent} must be a leaf")
            return False
        if edge == "INNER" and parent not in self.core:
            self.add("INNER_JOIN_ON_NULLABLE_SIDE", f"{node.alias} inner-joins nullable alias {parent}")
            return False
        pschema, cschema = self.schema[pnode.table], self.schema[node.table]
        pbase, cbase = [], []
        for pc, cc in pairs:
            pb, cb = pnode.base_col(pc, pschema), node.base_col(cc, cschema)
            if pb is None or cb is None:
                self.add("UNSUPPORTED_DERIVED_TABLE",
                         f"join column {parent}.{pc} = {node.alias}.{cc} is not a plain base column")
                return False
            if node.kind == "aggregated" and cb not in node.group_columns:
                self.add("UNSUPPORTED_DERIVED_TABLE", f"{node.alias}.{cc} is not a GROUP BY column")
                return False
            pt, ct = pschema[pb], cschema[cb]
            if pt != ct:
                self.add("JOIN_TYPE_MISMATCH", f"{parent}.{pc} {pt} vs {node.alias}.{cc} {ct}")
            elif is_float(pt):
                self.add("FLOAT_JOIN_KEY", f"{parent}.{pc} = {node.alias}.{cc} ({pt})")
            pbase.append(pb)
            cbase.append(cb)
        if len(set(pbase)) != len(pbase) or len(set(cbase)) != len(cbase):
            # e.g. ON c.x = p.a AND c.x = p.b: a column used twice cannot form one lookup key
            self.add("DUPLICATE_JOIN_COLUMN", f"{parent}{pbase} = {node.alias}{cbase}")
        node.parent, node.edge_type = parent, edge
        node.parent_columns = [p for p, _ in pairs]
        node.child_columns = [c for _, c in pairs]
        node.parent_base_columns, node.child_base_columns = pbase, cbase
        node.residual = residual
        self.nodes[node.alias] = node
        self.order.append(node.alias)
        if edge == "INNER":
            self.core.append(node.alias)
        return True

    def _anchor(self, q: exp.Select) -> None:
        outputs: list[tuple[str, tuple[str, str] | None]] = []
        for e in q.expressions:
            inner = e.this if isinstance(e, exp.Alias) else e
            plain = (inner.table, inner.name) if isinstance(inner, exp.Column) else None
            outputs.append((e.alias_or_name, plain))
        group = q.args.get("group")
        group_set: set[tuple[str, str]] | None = None
        if group is not None:
            if any(group.args.get(k) for k in ("grouping_sets", "cube", "rollup")):
                self.add("GROUPING_SETS", "GROUP BY with grouping sets")
                return
            group_set = set()
            for g in group.expressions:
                if isinstance(g, exp.Column):
                    group_set.add((g.table, g.name))
                else:
                    self.add("GROUP_BY_EXPRESSION", g.sql(dialect="duckdb"))
        elif _has_agg(list(q.expressions) + [q.args.get("having")]) or q.args.get("having") is not None:
            self.add("GLOBAL_AGGREGATE", "aggregation without GROUP BY")
            return
        rk = set(self.result_key)

        def candidates(alias: str) -> list[str]:
            return [p[1] for n, p in outputs
                    if p and p[0] == alias and n in rk and (group_set is None or p in group_set)]

        if self.partition_by:
            aliases = {a for a, _ in self.partition_by}
            if len(aliases) != 1:
                self.add("NO_VALID_ANCHOR", "partition_by must reference exactly one alias")
                return
            anchor = aliases.pop()
            if anchor not in self.nodes:
                raise self.err(f"partition_by alias {anchor!r} not found in FROM/JOIN")
            cols = [c for _, c in self.partition_by]
        else:
            anchor, cols = None, []
            for a in self.order:
                if a in self.core and self.nodes[a].kind == "base" and candidates(a):
                    anchor, cols = a, candidates(a)
                    break
            if anchor is None:
                self.add("NO_VALID_ANCHOR", "no inner-core base alias provides result_key columns")
                return
        node = self.nodes[anchor]
        if node.kind != "base":
            self.add("NO_VALID_ANCHOR", f"anchor {anchor} must be a base table alias")
            return
        if anchor not in self.core:
            self.add("ANCHOR_ON_NULLABLE_SIDE", f"anchor {anchor} is on the nullable side of a LEFT JOIN")
            return
        schema = self.schema[node.table]
        pk: list[dict[str, str]] = []
        for col in cols:
            if col not in schema:
                raise self.err(f"partition_by column {anchor}.{col} does not exist")
            names = [n for n, p in outputs if p == (anchor, col)]
            in_rk = [n for n in names if n in rk]
            if not names:
                self.add("PARTITION_KEY_NOT_IN_OUTPUT", f"{anchor}.{col}")
            elif not in_rk:
                self.add("PARTITION_KEY_NOT_IN_RESULT_KEY", f"{anchor}.{col} -> {names}")
            elif group_set is not None and (anchor, col) not in group_set:
                self.add("PARTITION_KEY_NOT_IN_GROUP_BY", f"{anchor}.{col}")
            elif is_float(schema[col]):
                self.add("FLOAT_PARTITION_KEY", f"{anchor}.{col} {schema[col]}")
            else:
                pk.append({"output": in_rk[0], "column": f"{anchor}.{col}", "type": schema[col]})
        if len(pk) == len(cols):
            self.anchor = anchor
            self.partition_key = pk

    def _indexes_and_relationships(self) -> None:
        seen: set[tuple] = set()

        def idx(purpose: str, table: str, cols: list[str]) -> None:
            key = (purpose, table, tuple(cols))
            if key not in seen:
                seen.add(key)
                self.indexes.append({"purpose": purpose, "table": table, "columns": list(cols)})

        for alias in self.order:
            n = self.nodes[alias]
            idx("primary_key", n.table, self.tables[n.table].primary_key)
        for alias in self.order:
            n = self.nodes[alias]
            if n.parent is None:
                continue
            p = self.nodes[n.parent]
            ppk, cpk = self.tables[p.table].primary_key, self.tables[n.table].primary_key
            pcols, ccols = n.parent_base_columns, n.child_base_columns
            p_is_pk, c_is_pk = sorted(pcols) == sorted(ppk), sorted(ccols) == sorted(cpk)
            if not p_is_pk:
                idx("upward", p.table, pcols)
            if not c_is_pk and self.tables[n.table].cluster_by[:len(ccols)] != ccols:
                idx("downward", n.table, ccols)
            declared = any(
                (r.from_table, r.from_columns, r.to_table, r.to_columns) in
                ((n.table, ccols, p.table, pcols), (p.table, pcols, n.table, ccols))
                for r in self.relationships)
            if not (p_is_pk or c_is_pk or declared):
                self.warnings.append(Reason(
                    "UNDECLARED_RELATIONSHIP",
                    f"{p.table}({', '.join(pcols)}) = {n.table}({', '.join(ccols)}) via {n.parent} -> {alias}"))

    def _check_sums(self, q: exp.Select) -> None:
        annotated = False
        for s in q.find_all(exp.Sum):
            arg = s.this
            if isinstance(arg, exp.Distinct) and arg.expressions:
                arg = arg.expressions[0]
            t = None
            if isinstance(arg, exp.Column):
                sel = s.find_ancestor(exp.Select)
                if sel is q and arg.table in self.nodes:
                    n = self.nodes[arg.table]
                    base = n.base_col(arg.name, self.schema[n.table])
                    t = self.schema[n.table].get(base) if base else None
                elif sel is not None and id(sel) in self.body_tables:
                    t = self.schema[self.body_tables[id(sel)]].get(arg.name)
            if t is not None:
                if is_float(t):
                    self.add("FLOAT_AGGREGATE_ORDER_SENSITIVE", f"SUM over {t}: {s.sql(dialect='duckdb')}")
                elif not is_sum_safe(t):
                    self.add("NONDETERMINISTIC_AGGREGATE", f"SUM over {t}")
                continue
            if not annotated:
                from sqlglot.optimizer.annotate_types import annotate_types

                annotate_types(q, schema=self.schema)
                annotated = True
            st = arg.type
            if st is None or st.this == exp.DataType.Type.UNKNOWN:
                self.add("NONDETERMINISTIC_AGGREGATE", f"cannot prove type of {s.sql(dialect='duckdb')}")
            elif st.this in _FLOAT_ENUMS:
                self.add("FLOAT_AGGREGATE_ORDER_SENSITIVE", s.sql(dialect="duckdb"))
            elif not (st.this in _INT_ENUMS or st.this == exp.DataType.Type.DECIMAL):
                self.add("NONDETERMINISTIC_AGGREGATE", f"SUM over {st.sql()}")


def analyze_sql(tables, relationships, name: str, sql: str, result_key: list[str],
                partition_by: list[tuple[str, str]] | None = None) -> QueryModel:
    return _Analyzer(tables, relationships, name, sql, result_key, partition_by).run()


def analyze_pipeline(config, pipeline_name: str) -> QueryModel:
    if pipeline_name not in config.pipelines:
        raise ConfigError(f"unknown pipeline {pipeline_name!r}")
    p = config.pipelines[pipeline_name]
    return analyze_sql(config.tables, config.relationships, p.name, p.sql, p.result_key, p.partition_by)

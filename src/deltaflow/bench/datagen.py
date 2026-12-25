"""Deterministic synthetic insurance data for benchmarks and runnable examples.

All values are produced inside DuckDB from ``hash(row id, seed, salt)``, so a case is
reproducible bit-for-bit for the same DuckDB version and does not depend on thread order.

Table sets: 3 = policy, customer, coverage; 6 = + address, product, payment;
12 = + dim_1 .. dim_6 (many-to-one dimensions of policy).
Sizes for ``scale`` = P policies: customer P/3, address P/6, product 50, dims 1000,
coverage 2P, payment 2P.
Skew: FK values are floor(n * u^alpha) with u uniform in [0, 1); alpha 1 = uniform,
alpha 3 ("skewed") concentrates references on low ids (heavy head; not a true Zipf law).
Increment with ratio r: in every table each row is selected with probability r; selected
rows are deleted (10 %) or updated (90 %, incl. FK migrations); r/10 * n new rows are
inserted. Changed and new rows get updated_at = T1.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb
import yaml

from ..errors import ConfigError

T0 = "TIMESTAMP '2026-01-01 00:00:00'"
T1 = "TIMESTAMP '2026-01-01 01:00:00'"
SKEW = {"uniform": 1.0, "skewed": 3.0}
DIMS = [f"dim_{k}" for k in range(1, 7)]


def tables_for(n: int) -> list[str]:
    sets = {3: ["policy", "customer", "coverage"],
            6: ["policy", "customer", "coverage", "address", "product", "payment"]}
    sets[12] = sets[6] + DIMS
    if n not in sets:
        raise ValueError(f"tables must be 3, 6 or 12, not {n}")
    return sets[n]


class Case:
    def __init__(self, scale: int, tables: int, skew: str = "uniform", seed: int = 42):
        if skew not in SKEW:
            raise ValueError(f"skew must be one of {sorted(SKEW)}")
        self.scale, self.n_tables, self.skew, self.seed = int(scale), int(tables), skew, int(seed)
        self.alpha = SKEW[skew]
        self.names = tables_for(self.n_tables)
        p = self.scale
        self.rows = {"policy": p, "customer": max(p // 3, 1), "address": max(p // 6, 1), "product": 50,
                     "coverage": 2 * p, "payment": 2 * p, **{d: 1000 for d in DIMS}}

    def has(self, t: str) -> bool:
        return t in self.names

    def u(self, col: str, salt: int) -> str:
        return f"((hash({col}, {self.seed * 1000 + salt}) % 1000003) / 1000003.0)"

    def fk(self, table: str, col: str, salt: int) -> str:
        return f"CAST(floor({self.rows[table]} * pow({self.u(col, salt)}, {self.alpha})) AS BIGINT)"

    def money(self, col: str, salt: int) -> str:
        return f"CAST(round({self.u(col, salt)} * 1000, 2) AS DECIMAL(12,2))"

    # name -> (pk, schema, generator columns over row id ``i``, update expressions over pk)
    def specs(self) -> dict[str, dict]:
        s: dict[str, dict] = {}
        ts = {"updated_at": "{ts}"}
        if self.has("address"):
            s["address"] = dict(pk="address_id", schema={"address_id": "BIGINT", "city": "VARCHAR"},
                                gen={"address_id": "i", "city": "'city' || (i % 97)"},
                                upd={"city": "'moved' || address_id"})
        cust = {"customer_id": "i", "full_name": "'cust' || i"}
        cust_upd = {"full_name": "'renamed' || customer_id"}
        cust_schema = {"customer_id": "BIGINT", "full_name": "VARCHAR"}
        if self.has("address"):
            cust["address_id"] = self.fk("address", "i", 1)
            cust_upd["address_id"] = (f"CASE WHEN {self.u('customer_id', 21)} < 0.5 "
                                      f"THEN {self.fk('address', 'customer_id', 22)} ELSE address_id END")
            cust_schema["address_id"] = "BIGINT"
        s["customer"] = dict(pk="customer_id", schema=cust_schema, gen=cust, upd=cust_upd)
        if self.has("product"):
            s["product"] = dict(pk="product_id", schema={"product_id": "BIGINT", "product_name": "VARCHAR"},
                                gen={"product_id": "i", "product_name": "'prod' || i"},
                                upd={"product_name": "'p2_' || product_id"})
        for d in DIMS:
            if self.has(d):
                s[d] = dict(pk=f"{d}_id", schema={f"{d}_id": "BIGINT", "label": "VARCHAR"},
                            gen={f"{d}_id": "i", "label": f"'{d}_' || i"}, upd={"label": f"'x' || {d}_id"})
        pol = {"policy_id": "i", "customer_id": self.fk("customer", "i", 2),
               "parent_policy_id": f"CASE WHEN {self.u('i', 4)} < 0.2 AND i > 0 THEN i - 1 END",
               "status": f"CASE WHEN {self.u('i', 5)} < 0.8 THEN 'ACTIVE' ELSE 'LAPSED' END",
               "premium": self.money("i", 6)}
        pol_schema = {"policy_id": "BIGINT", "customer_id": "BIGINT", "parent_policy_id": "BIGINT",
                      "status": "VARCHAR", "premium": "DECIMAL(12,2)"}
        if self.has("product"):
            pol["product_id"] = self.fk("product", "i", 3)
            pol_schema["product_id"] = "BIGINT"
        for k, d in enumerate(DIMS, 1):
            if self.has(d):
                pol[f"{d}_id"] = self.fk(d, "i", 10 + k)
                pol_schema[f"{d}_id"] = "BIGINT"
        s["policy"] = dict(pk="policy_id", schema=pol_schema, gen=pol, upd={
            "status": "CASE WHEN status = 'ACTIVE' THEN 'LAPSED' ELSE 'ACTIVE' END",
            "customer_id": (f"CASE WHEN {self.u('policy_id', 22)} < 0.5 "
                            f"THEN {self.fk('customer', 'policy_id', 23)} ELSE customer_id END")})
        s["coverage"] = dict(pk="coverage_id",
                             schema={"coverage_id": "BIGINT", "policy_id": "BIGINT", "premium": "DECIMAL(12,2)"},
                             gen={"coverage_id": "i", "policy_id": self.fk("policy", "i", 7),
                                  "premium": self.money("i", 8)},
                             upd={"premium": "CAST(premium + 1 AS DECIMAL(12,2))",
                                  "policy_id": (f"CASE WHEN {self.u('coverage_id', 24)} < 0.3 "
                                                f"THEN {self.fk('policy', 'coverage_id', 25)} ELSE policy_id END")})
        if self.has("payment"):
            s["payment"] = dict(pk="payment_id", schema={"payment_id": "BIGINT", "policy_id": "BIGINT",
                                                         "amount": "DECIMAL(12,2)", "status": "VARCHAR"},
                                gen={"payment_id": "i", "policy_id": self.fk("policy", "i", 9),
                                     "amount": self.money("i", 10),
                                     "status": f"CASE WHEN {self.u('i', 26)} < 0.7 THEN 'SETTLED' ELSE 'PENDING' END"},
                                upd={"status": "CASE WHEN status = 'SETTLED' THEN 'PENDING' ELSE 'SETTLED' END",
                                     "amount": "CAST(amount + 1 AS DECIMAL(12,2))"})
        for v in s.values():
            v["schema"]["updated_at"] = "TIMESTAMP"
            v["gen"].update(ts)
        return {t: s[t] for t in self.names}

    def pipeline_sql(self) -> str:
        ctes = ["cov AS (SELECT policy_id, COUNT(*) AS n_cov, SUM(premium) AS cov_premium "
                "FROM coverage GROUP BY policy_id)"]
        cols = ["p.policy_id", "p.status", "p.premium", "c.full_name",
                "COALESCE(cov.n_cov, 0) AS n_cov", "COALESCE(cov.cov_premium, 0) AS cov_premium"]
        joins = ["JOIN customer c ON c.customer_id = p.customer_id"]
        if self.has("address"):
            cols.append("a.city")
            joins.append("LEFT JOIN address a ON a.address_id = c.address_id")
        if self.has("product"):
            cols.append("pr.product_name")
            joins.append("LEFT JOIN product pr ON pr.product_id = p.product_id")
            cols.append("parent.status AS parent_status")
            joins.append("LEFT JOIN policy parent ON parent.policy_id = p.parent_policy_id")
        for k, d in enumerate(DIMS, 1):
            if self.has(d):
                cols.append(f"d{k}.label AS d{k}_label")
                joins.append(f"LEFT JOIN {d} d{k} ON d{k}.{d}_id = p.{d}_id")
        joins.append("LEFT JOIN cov ON cov.policy_id = p.policy_id")
        if self.has("payment"):
            ctes.append("paid AS (SELECT policy_id, COUNT(*) AS n_paid, SUM(amount) AS paid_amount "
                        "FROM payment WHERE status = 'SETTLED' GROUP BY policy_id)")
            cols += ["COALESCE(paid.n_paid, 0) AS n_paid", "COALESCE(paid.paid_amount, 0) AS paid_amount"]
            joins.append("LEFT JOIN paid ON paid.policy_id = p.policy_id")
        return ("WITH " + ",\n     ".join(ctes) + "\nSELECT " + ",\n       ".join(cols)
                + "\nFROM policy p\n" + "\n".join(joins) + "\n")

    def config(self, engine: dict, row_group_rows: int) -> dict:
        rels = [{"from": "policy.customer_id", "to": "customer.customer_id", "cardinality": "many_to_one"},
                {"from": "coverage.policy_id", "to": "policy.policy_id", "cardinality": "many_to_one"}]
        if self.has("address"):
            rels.append({"from": "customer.address_id", "to": "address.address_id", "cardinality": "many_to_one"})
        if self.has("product"):
            rels += [{"from": "policy.product_id", "to": "product.product_id", "cardinality": "many_to_one"},
                     {"from": "policy.parent_policy_id", "to": "policy.policy_id", "cardinality": "many_to_one"}]
        if self.has("payment"):
            rels.append({"from": "payment.policy_id", "to": "policy.policy_id", "cardinality": "many_to_one"})
        for d in DIMS:
            if self.has(d):
                rels.append({"from": f"policy.{d}_id", "to": f"{d}.{d}_id", "cardinality": "many_to_one"})
        tables = {}
        for t, sp in self.specs().items():
            tc = {"primary_key": [sp["pk"]], "schema": sp["schema"],
                  "source": {"type": "parquet", "path": f"data/source/{t}/*.parquet"},
                  "change_tracking": {"mode": "timestamp", "column": "updated_at", "lookback": "10m"},
                  "delete_detection": {"mode": "full_key_reconcile", "max_delete_ratio": 0.5}}
            if "policy_id" in sp["schema"] and t != "policy":
                tc["cluster_by"] = ["policy_id", sp["pk"]]
            tables[t] = tc
        return {"version": 1, "project": f"bench_{self.scale}_{self.n_tables}_{self.skew}",
                "state": {"compaction": {"row_group_rows": int(row_group_rows)}},
                "engine": {"duckdb": dict(engine)}, "tables": tables, "relationships": rels,
                "pipelines": {"summary": {"sql": "pipelines/summary.sql", "result_key": ["policy_id"],
                                          "partition_by": ["p.policy_id"],
                                          "incremental": {"fallback": "full", "max_affected_ratio": 1}}}}


def _path(root: Path, t: str) -> Path:
    return root / "data" / "source" / t / "part-0.parquet"


MARKER = ".deltaflow-bench.json"


def _params(case: Case) -> dict:
    return {"scale": case.scale, "tables": case.n_tables, "skew": case.skew, "seed": case.seed}


def generate(root: Path, case: Case, engine: dict | None = None, row_group_rows: int = 16384) -> dict:
    """Write deltaflow.yaml, pipelines/summary.sql and version-1 sources into a new or empty
    directory (never overwrites). Returns row counts."""
    root = Path(root)
    if root.exists() and (not root.is_dir() or any(root.iterdir())):
        raise ConfigError(f"{root} exists and is not an empty directory; refusing to overwrite")
    (root / "pipelines").mkdir(parents=True, exist_ok=True)
    (root / MARKER).write_text(json.dumps(_params(case)))
    (root / "deltaflow.yaml").write_text(yaml.safe_dump(case.config(engine or {}, row_group_rows), sort_keys=False))
    (root / "pipelines" / "summary.sql").write_text(case.pipeline_sql())
    con = duckdb.connect()
    try:
        for t, sp in case.specs().items():
            f = _path(root, t)
            f.parent.mkdir(parents=True, exist_ok=True)
            cols = ", ".join(f"{e.replace('{ts}', T0)} AS {c}" for c, e in sp["gen"].items())
            con.execute(f"COPY (SELECT {cols} FROM (SELECT range AS i FROM range({case.rows[t]}))) "
                        f"TO '{f.as_posix()}' (FORMAT PARQUET)")
    finally:
        con.close()
    return {t: case.rows[t] for t in case.names}


def apply_increment(root: Path, case: Case, ratio: float) -> dict:
    """Rewrite every source as version 2 (see module doc). Returns the true input changes.
    The directory must have been generated with exactly the same case parameters."""
    root = Path(root)
    marker = root / MARKER
    if not marker.is_file():
        raise ConfigError(f"{root} was not created by 'deltaflow generate' (missing {MARKER})")
    if json.loads(marker.read_text()) != _params(case):
        raise ConfigError(f"increment parameters {_params(case)} do not match the generated data "
                          f"{json.loads(marker.read_text())}")
    cfg = yaml.safe_load((root / "deltaflow.yaml").read_text())
    if {t: v["schema"] for t, v in cfg["tables"].items()} != {t: s["schema"] for t, s in case.specs().items()}:
        raise ConfigError("deltaflow.yaml tables no longer match the generated data; refusing to rewrite sources")
    out = {}
    con = duckdb.connect()
    try:
        for t, sp in case.specs().items():
            f, pk = _path(Path(root), t), sp["pk"]
            new = f.with_name(f.name + ".new")
            con.execute(f"CREATE OR REPLACE TEMP TABLE f AS SELECT *, {case.u(pk, 100)} < {float(ratio)} AS __sel, "
                        f"{case.u(pk, 101)} < 0.1 AS __d FROM read_parquet('{f.as_posix()}')")
            n, n_del, n_upd, top = con.execute(
                f"SELECT count(*), count(*) FILTER (WHERE __sel AND __d), count(*) FILTER (WHERE __sel AND NOT __d), "
                f"COALESCE(max({pk}), -1) FROM f").fetchall()[0]
            n_ins = int(round(n * ratio * 0.1))
            rep = ", ".join([f"CASE WHEN __sel THEN {e} ELSE {c} END AS {c}" for c, e in sp["upd"].items()]
                            + [f"CASE WHEN __sel THEN {T1} ELSE updated_at END AS updated_at"])
            ins = ", ".join(f"{e.replace('{ts}', T1)} AS {c}" for c, e in sp["gen"].items())
            con.execute(f"""COPY (
                SELECT * EXCLUDE (__sel, __d) REPLACE ({rep}) FROM f WHERE NOT (__sel AND __d)
                UNION ALL BY NAME
                SELECT {ins} FROM (SELECT range + {top + 1} AS i FROM range({n_ins}))
              ) TO '{new.as_posix()}' (FORMAT PARQUET)""")
            os.replace(new, f)
            out[t] = {"rows_before": n, "updates": n_upd, "deletes": n_del, "inserts": n_ins}
    finally:
        con.close()
    return out


def source_bytes(root: Path) -> int:
    return sum(p.stat().st_size for p in (Path(root) / "data" / "source").rglob("*.parquet"))

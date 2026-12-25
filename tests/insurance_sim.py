"""Seeded mock insurance data on top of examples/insurance (sources + oracle helpers)."""
from __future__ import annotations

import random
import shutil
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from deltaflow.config import load_config
from deltaflow.project import Project

from .conftest import EXAMPLE
from .helpers import ARROW, store, write_csv

T0 = datetime(2026, 3, 1, 8, 0, 0)
TABLES = ("address", "customer", "product", "policy", "coverage", "payment")


def money(x) -> Decimal:
    return Decimal(str(x)).quantize(Decimal("0.01"))


class Sim:
    def __init__(self, root: Path, seed: int):
        shutil.copytree(EXAMPLE, root)
        self.root = root
        self.cfg = load_config(root)
        self.rng = random.Random(seed)
        self.m = 0
        self.rows: dict[str, dict[int, dict]] = {t: {} for t in TABLES}
        self.next = {t: 1 for t in TABLES}

    # -- row builders --------------------------------------------------------------
    def ts(self):
        return T0 + timedelta(minutes=self.m)

    def new_id(self, t):
        i = self.next[t]
        self.next[t] += 1
        return i

    def pick(self, t, none_p=0.0, orphan_p=0.0):
        r = self.rng.random()
        if r < none_p or not self.rows[t]:
            return None
        if r < none_p + orphan_p:
            return 10_000 + self.rng.randint(1, 5)
        return self.rng.choice(sorted(self.rows[t]))

    def put(self, t, **kw):
        pkcol = self.cfg.tables[t].primary_key[0]
        if "updated_at" in self.cfg.tables[t].schema:
            kw["updated_at"] = self.ts()
        row = {c: kw.get(c) for c in self.cfg.tables[t].schema}
        self.rows[t][row[pkcol]] = row
        return row

    def touch(self, t, i, **kw):
        self.put(t, **{**self.rows[t][i], **kw})

    def add_address(self):
        i = self.new_id("address")
        self.put("address", address_id=i, city=self.rng.choice(["Oslo", "Lyon", "Pune", "Lima"]), postcode=f"P{i}")

    def add_customer(self):
        i = self.new_id("customer")
        self.put("customer", customer_id=i, full_name=f"cust{i}", address_id=self.pick("address", 0.1, 0.1))

    def add_product(self):
        i = self.new_id("product")
        self.put("product", product_id=i, product_name=f"prod{i}", line_of_business="LOB")

    def add_policy(self):
        i = self.new_id("policy")
        self.put("policy", policy_id=i, customer_id=self.pick("customer", 0.0, 0.05),
                 product_id=self.pick("product", 0.0, 0.05), parent_policy_id=self.pick("policy", 0.6, 0.05),
                 policy_number=f"PN{i}", status=self.rng.choice(["ACTIVE", "LAPSED"]))

    def add_coverage(self, policy=None):
        i = self.new_id("coverage")
        self.put("coverage", coverage_id=i, policy_id=policy or self.pick("policy", 0.0, 0.05),
                 coverage_type=self.rng.choice(["FIRE", "THEFT"]), premium=money(self.rng.randint(1, 500)))

    def add_payment(self, policy=None):
        i = self.new_id("payment")
        self.put("payment", payment_id=i, policy_id=policy or self.pick("policy", 0.0, 0.05),
                 amount=money(self.rng.randint(1, 900)), status=self.rng.choice(["SETTLED", "PENDING"]),
                 paid_at=self.ts())

    # -- scenario --------------------------------------------------------------------
    def init(self, n=12):
        for _ in range(n // 2):
            self.add_address()
        for _ in range(4):
            self.add_product()
        for _ in range(n):
            self.add_customer()
        for _ in range(int(n * 1.5)):
            self.add_policy()
        for _ in range(2 * n):
            self.add_coverage()
            self.add_payment()

    def step(self):
        self.m += 1
        rng = self.rng
        ops = [
            self.add_address, self.add_customer, self.add_policy, self.add_coverage, self.add_payment,
            lambda: self._upd("address", city=rng.choice(["Oslo", "Lyon", "Pune", "Lima", "Kyiv"])),
            lambda: self._upd("customer", full_name=f"n{self.m}-{rng.randint(1, 99)}"),
            lambda: self._upd("customer", address_id=self.pick("address", 0.15, 0.1)),        # FK migration
            lambda: self._upd("product", product_name=f"prod-{self.m}"),
            lambda: self._upd("policy", status=rng.choice(["ACTIVE", "LAPSED", "CLAIM"])),
            lambda: self._upd("policy", customer_id=self.pick("customer", 0.0, 0.05)),         # FK migration
            lambda: self._upd("policy", parent_policy_id=self.pick("policy", 0.4, 0.05)),      # self-join change
            lambda: self._upd("policy", policy_number=f"PN-{self.m}-{rng.randint(1, 99)}"),
            lambda: self._upd("coverage", premium=money(rng.randint(1, 500))),
            lambda: self._upd("coverage", policy_id=self.pick("policy", 0.0, 0.05)),           # child moves
            lambda: self._upd("payment", status=rng.choice(["SETTLED", "PENDING"])),
            lambda: self._upd("payment", amount=money(rng.randint(1, 900))),
            lambda: self._del("address"), lambda: self._del("customer"), lambda: self._del("policy"),
            lambda: self._del("coverage"), lambda: self._del("payment"),
        ]
        for _ in range(rng.randint(2, 7)):  # several tables change in the same batch
            rng.choice(ops)()

    def _upd(self, t, **kw):
        if self.rows[t]:
            self.touch(t, self.rng.choice(sorted(self.rows[t])), **kw)

    def _del(self, t):
        if len(self.rows[t]) > 2:
            self.rows[t].pop(self.rng.choice(sorted(self.rows[t])))

    # -- IO ----------------------------------------------------------------------------
    def write(self):
        for t in TABLES:
            schema = self.cfg.tables[t].schema
            rows = list(self.rows[t].values())
            if t == "product":
                write_csv(self.root, "data/source/product.csv", list(schema),
                          [[r[c] for c in schema] for r in rows])
                continue
            d = self.root / "data" / "source" / t
            d.mkdir(parents=True, exist_ok=True)
            sch = pa.schema([(c, ARROW[ty]) for c, ty in schema.items()])
            pq.write_table(pa.Table.from_pylist(rows, schema=sch), d / "part-0.parquet")

    def ingest(self):
        return Project.load(self.root).ingest(confirm_mass_delete=list(TABLES))


def full_rows(root: Path, snapshot: int, sql: str) -> list[tuple]:
    """Independent reference: run the business SQL on the complete state of a snapshot."""
    cfg = load_config(root)
    st = store(root)
    man = st.manifest(snapshot)
    con = duckdb.connect()
    try:
        for t, tc in cfg.tables.items():
            con.execute(f'CREATE VIEW "{t}" AS {st.table_sql(man, tc)}')
        return con.execute(sql).fetchall()
    finally:
        con.close()


def changed_partitions(rows_a, rows_b, positions: list[int]) -> set[tuple]:
    def groups(rows):
        out: dict[tuple, Counter] = {}
        for r in rows:
            out.setdefault(tuple(r[i] for i in positions), Counter())[r] += 1
        return out
    ga, gb = groups(rows_a), groups(rows_b)
    return {k for k in set(ga) | set(gb) if ga.get(k) != gb.get(k)}


def partition_positions(model) -> list[int]:
    return [model.output_columns.index(p["output"]) for p in model.partition_key]

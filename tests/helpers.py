"""Test helpers: tiny file-based projects with mock insurance data."""
from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from deltaflow.config import load_config
from deltaflow.project import Project
from deltaflow.state import StateStore
from deltaflow.storage import LocalStorageProvider

T0 = datetime(2026, 1, 1, 12, 0, 0)
ARROW = {"BIGINT": pa.int64(), "VARCHAR": pa.string(), "TIMESTAMP": pa.timestamp("us"),
         "DECIMAL(12,2)": pa.decimal128(12, 2), "BOOLEAN": pa.bool_()}


def ts(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def money(x) -> Decimal:
    return Decimal(str(x)).quantize(Decimal("0.01"))


def customer_table(**overrides) -> dict:
    t = {"primary_key": ["customer_id"],
         "schema": {"customer_id": "BIGINT", "name": "VARCHAR", "updated_at": "TIMESTAMP"},
         "source": {"type": "parquet", "path": "data/customer/*.parquet"},
         "change_tracking": {"mode": "timestamp", "column": "updated_at", "lookback": "10m"},
         "delete_detection": {"mode": "full_key_reconcile", "max_delete_ratio": 0.5}}
    for k, v in overrides.items():
        if isinstance(v, dict) and isinstance(t.get(k), dict):
            t[k] = {**t[k], **v}
        else:
            t[k] = v
    return t


def policy_table(**overrides) -> dict:
    t = {"primary_key": ["policy_id"],
         "schema": {"policy_id": "BIGINT", "customer_id": "BIGINT", "premium": "DECIMAL(12,2)",
                    "status": "VARCHAR", "updated_at": "TIMESTAMP", "seq": "BIGINT"},
         "source": {"type": "parquet", "path": "data/policy/*.parquet"},
         "change_tracking": {"mode": "timestamp", "column": "updated_at", "lookback": "10m",
                             "sequence_column": "seq"},
         "delete_detection": {"mode": "full_key_reconcile", "max_delete_ratio": 0.9},
         "cluster_by": ["customer_id", "policy_id"]}
    t.update(overrides)
    return t


def product_table() -> dict:
    return {"primary_key": ["product_id"],
            "schema": {"product_id": "BIGINT", "product_name": "VARCHAR"},
            "source": {"type": "csv", "path": "data/product.csv"},
            "change_tracking": {"mode": "full_snapshot"},
            "delete_detection": {"mode": "none", "max_delete_ratio": 0.5}}


def make_project(root: Path, tables: dict, state: dict | None = None) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    raw = {"version": 1, "project": "t", "tables": tables, "pipelines": {}}
    if state:
        raw["state"] = state
    (root / "deltaflow.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    return root


def write_rows(root: Path, name: str, rows: list[dict], schema: dict, files: int = 1) -> None:
    """Replace the source of table ``name`` with ``rows`` (split over ``files`` parquet files)."""
    d = root / "data" / name
    d.mkdir(parents=True, exist_ok=True)
    for old in d.glob("*.parquet"):
        old.unlink()
    sch = pa.schema([(c, ARROW[t]) for c, t in schema.items()])
    for i in range(files):
        part = rows[i::files]
        pq.write_table(pa.Table.from_pylist(part, schema=sch), d / f"part-{i}.parquet")


def write_csv(root: Path, rel: str, header: list[str], rows: list[list]) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    lines = [",".join(header)] + [",".join("" if v is None else str(v) for v in r) for r in rows]
    p.write_text("\n".join(lines) + "\n")


def store(root: Path) -> StateStore:
    return StateStore(LocalStorageProvider(load_config(root).state_path))


def table_rows(root: Path, table: str, snapshot: int | None = None, mode: str = "alive") -> list[tuple]:
    cfg = load_config(root)
    st = store(root)
    s = st.latest_id() if snapshot is None else snapshot
    con = duckdb.connect()
    try:
        return con.execute(f"SELECT * FROM ({st.table_sql(st.manifest(s), cfg.tables[table], mode)}) __x "
                           f"ORDER BY ALL").fetchall()
    finally:
        con.close()


def net_changes(root: Path, table: str, a: int, b: int) -> list[tuple]:
    cfg = load_config(root)
    st = store(root)
    con = duckdb.connect()
    try:
        return con.execute(f"SELECT * FROM ({st.net_changes_sql(a, b, cfg.tables[table])}) __x "
                           f"ORDER BY ALL").fetchall()
    finally:
        con.close()


def ingest(root: Path, **kw) -> dict:
    return Project.load(root).ingest(**kw)

"""Phase 4 review fixes: exact value handling (no Python roundtrip), type whitelist,
injective index names, duplicate equi-join columns."""
from pathlib import Path

import duckdb
import pytest
import yaml

from deltaflow.config import load_config
from deltaflow.errors import ConfigError
from deltaflow.graph import IndexSpec, index_specs
from deltaflow.project import Project
from deltaflow.sql import analyze_sql
from deltaflow.types import canonical_type as load_config_type

from .conftest import EXAMPLE
from .helpers import store

NS = "TIMESTAMP_NS '2026-01-01 01:02:03.123456789'"
NS_NEAR = "TIMESTAMP_NS '2026-01-01 01:02:03.123456788'"  # equal after microsecond truncation
UB = "18446744073709551610::UBIGINT"
UB_NEAR = "18446744073709551611::UBIGINT"


def copy(root: Path, name: str, sql: str) -> None:
    """Write a source file directly from DuckDB (values never pass through Python)."""
    d = root / "data" / name
    d.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        con.execute(f"COPY ({sql}) TO '{(d / 'part-0.parquet').as_posix()}' (FORMAT PARQUET)")
    finally:
        con.close()


def table(schema: dict, pk: list[str]) -> dict:
    return {"primary_key": pk, "schema": schema,
            "source": {"type": "parquet", "path": f"data/{{}}/*.parquet"},
            "change_tracking": {"mode": "full_snapshot"},
            "delete_detection": {"mode": "none"}}


def project(root: Path, tables: dict, pipelines: dict, relationships=()) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    for name, t in tables.items():
        t["source"]["path"] = t["source"]["path"].format(name)
    raw = {"version": 1, "project": "t", "tables": tables, "relationships": list(relationships),
           "pipelines": {}}
    (root / "pipelines").mkdir(exist_ok=True)
    for name, (sql, rk) in pipelines.items():
        (root / "pipelines" / f"{name}.sql").write_text(sql)
        raw["pipelines"][name] = {"sql": f"pipelines/{name}.sql", "result_key": rk}
    (root / "deltaflow.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    return root


@pytest.mark.parametrize("ty,val,near", [("TIMESTAMP_NS", NS, NS_NEAR), ("UBIGINT", UB, UB_NEAR)])
def test_exact_join_values(tmp_path, ty, val, near):
    root = project(tmp_path / "p",
                   {"a": table({"id": "BIGINT", "fk": ty}, ["id"]), "b": table({"fk": ty, "name": "VARCHAR"}, ["fk"])},
                   {"t": ("SELECT a.id, b.name FROM a LEFT JOIN b ON a.fk = b.fk", ["id"]),
                    "u": ("SELECT b.fk, b.name, COUNT(a.id) AS n FROM b LEFT JOIN a ON a.fk = b.fk "
                          "GROUP BY b.fk, b.name", ["fk"])},
                   [{"from": "a.fk", "to": "b.fk", "cardinality": "many_to_one"}])
    copy(root, "a", f"SELECT 1::BIGINT AS id, {val} AS fk UNION ALL SELECT 2, {near}")
    copy(root, "b", f"SELECT {val} AS fk, 'x' AS name UNION ALL SELECT {near}, 'y'")
    proj = Project.load(root)
    proj.ingest()
    copy(root, "b", f"SELECT {val} AS fk, 'x2' AS name UNION ALL SELECT {near}, 'y'")
    proj.ingest()
    res = proj.impact("t", 1, 2)
    assert res.keys == [(1,)]  # the near-equal key (id 2) must not match, id 1 must
    assert proj.verify_indexes() == []
    # partition key of the exotic type: exact keys are returned in key_table
    copy(root, "a", f"SELECT 1::BIGINT AS id, {val} AS fk UNION ALL SELECT 2, {val}")  # id 2 moves near -> val
    proj.ingest()
    res = proj.impact("u", 2, 3)
    con = duckdb.connect()
    try:
        con.register("k", res.key_table)
        got = con.execute(f"SELECT count(*), count(*) FILTER (WHERE fk = {val}), "
                          f"count(*) FILTER (WHERE fk = {near}) FROM k").fetchall()[0]
    finally:
        con.close()
    assert got == (2, 1, 1)
    assert proj.verify_indexes() == []


def test_storage_roundtrip_whitelisted_types(tmp_path):
    spec = [  # (column, type, row 1 literal, row 2 literal); every value is cast to the column type
        ("id", "BIGINT", "1", "2"),
        ("u64", "UBIGINT", "'18446744073709551615'", "'0'"),
        ("i8", "TINYINT", "'-128'", "'127'"),
        ("u32", "UINTEGER", "'4294967295'", "'0'"),
        ("ns", "TIMESTAMP_NS", "'2262-04-11 23:47:16.854775806'", "'1970-01-01 00:00:00.000000001'"),
        ("tz", "TIMESTAMPTZ", "'2026-01-01 01:02:03.123456+05:30'", "NULL"),
        ("ts", "TIMESTAMP", "'1970-01-01 00:00:00.000001'", "NULL"),
        ("d", "DECIMAL(38,10)", "'9999999999999999999999999999.9999999999'", "'-0.0000000001'"),
        ("t", "TIME", "'23:59:59.999999'", "NULL"),
        ("dt", "DATE", "'0001-01-01'", "NULL"),
        ("bl", "BLOB", "'\\x00\\xFF'", "NULL"),
        ("b", "BOOLEAN", "true", "NULL"),
        ("v", "VARCHAR", "'ü'", "NULL"),
    ]
    cols = {c: ty for c, ty, _, _ in spec}
    gen = " UNION ALL ".join(
        "SELECT " + ", ".join(f"CAST({row[i]} AS {ty}) AS {c}" for c, ty, *row in spec) for i in (0, 1))
    con = duckdb.connect()
    try:  # the source itself has exactly the declared types
        src_types = [r[1] for r in con.execute(f"DESCRIBE ({gen})").fetchall()]
    finally:
        con.close()
    assert src_types == [load_config_type(ty) for ty in cols.values()]
    root = project(tmp_path / "p", {"x": table(cols, ["id"])}, {})
    copy(root, "x", gen)
    Project.load(root).ingest()
    st = store(root)
    sql = st.table_sql(st.manifest(st.latest_id()), load_config(root).tables["x"])
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        diff = con.execute(f"SELECT count(*) FROM ((({sql}) EXCEPT ALL ({gen})) UNION ALL "
                           f"(({gen}) EXCEPT ALL ({sql})))").fetchall()[0][0]
        types = dict(con.execute(f"SELECT column_name, column_type FROM (DESCRIBE ({sql}))").fetchall())
    finally:
        con.close()
    assert diff == 0
    assert types["ns"] == "TIMESTAMP_NS" and types["u64"] == "UBIGINT"


@pytest.mark.parametrize("ty", ["HUGEINT", "UHUGEINT", "INTERVAL", "UUID", "TIMESTAMP_MS", "INTEGER[]"])
def test_unverified_types_rejected(tmp_path, ty):
    root = project(tmp_path / "p", {"x": table({"id": "BIGINT", "v": ty}, ["id"])}, {})
    with pytest.raises(ConfigError, match="not supported|invalid type|unknown type"):
        load_config(root)


def test_hugeint_parquet_roundtrip_is_not_exact(tmp_path):
    """Why HUGEINT/UHUGEINT are rejected: Parquet has no 128-bit integer type."""
    p = (tmp_path / "h.parquet").as_posix()
    con = duckdb.connect()
    try:
        con.execute(f"COPY (SELECT (2::HUGEINT ** 100)::HUGEINT + 1 AS h) TO '{p}' (FORMAT PARQUET)")
        ty, same = con.execute(f"SELECT typeof(h), h::VARCHAR = ((2::HUGEINT ** 100)::HUGEINT + 1)::VARCHAR "
                               f"FROM read_parquet('{p}')").fetchall()[0]
    finally:
        con.close()
    assert ty != "HUGEINT" or not same


def test_timestamp_ns_watermark_exact(tmp_path):
    t = table({"id": "BIGINT", "name": "VARCHAR", "updated_at": "TIMESTAMP_NS"}, ["id"])
    t["change_tracking"] = {"mode": "timestamp", "column": "updated_at", "lookback": "10m"}
    root = project(tmp_path / "p", {"x": t}, {})
    copy(root, "x", f"SELECT 1::BIGINT AS id, 'a' AS name, {NS} AS updated_at")
    Project.load(root).ingest()
    st = store(root)
    assert "123456789" in st.manifest(st.latest_id())["tables"]["x"]["watermark"]["high"]
    copy(root, "x", f"SELECT 1::BIGINT AS id, 'b' AS name, {NS} + INTERVAL 1 MICROSECOND AS updated_at")
    assert Project.load(root).ingest()["tables"]["x"]["updates"] == 1


def test_index_names_injective():
    a = IndexSpec("t", ("a", "b"), ("a", "b"))
    b = IndexSpec("t", ("a__b",), ("a__b",))
    c = IndexSpec("t", ("a_b",), ("a_b",))
    assert len({a.name, b.name, c.name}) == 3
    specs = index_specs(load_config(EXAMPLE))
    assert len(specs) == len({(s.table, s.key) for s in specs.values()})


def test_duplicate_equi_join_column_rejected():
    cfg = load_config(EXAMPLE)
    m = analyze_sql(cfg.tables, cfg.relationships, "x",
                    "SELECT p.policy_id, cv.coverage_id FROM policy p LEFT JOIN coverage cv "
                    "ON cv.policy_id = p.policy_id AND cv.policy_id = p.parent_policy_id", ["policy_id", "coverage_id"])
    assert "DUPLICATE_JOIN_COLUMN" in [r.code for r in m.reasons] and not m.incremental_safe

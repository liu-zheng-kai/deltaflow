import json
import random

import pytest
import yaml

from deltaflow.cli import main
from deltaflow.config import load_config
from deltaflow.graph import AliasGraph, index_specs
from deltaflow.impact import ImpactResolver
from deltaflow.project import Project

from .conftest import EXAMPLE
from .helpers import store
from .insurance_sim import Sim, changed_partitions, full_rows, money, partition_positions

PIPES = ("policy_summary", "customer_portfolio")


def check(root, pipe, a, b, ignore_before=False):
    proj = Project.load(root)
    model = proj.analyze(pipe)
    r = ImpactResolver(proj.config, proj.store(), model)
    r._ignore_before = ignore_before
    res = r.resolve(a, b)
    sql = proj.config.pipelines[pipe].sql
    truth = changed_partitions(full_rows(root, a, sql), full_rows(root, b, sql), partition_positions(model))
    return res, truth


# --- graph / index specs ----------------------------------------------------------------

def test_index_specs_example():
    specs = index_specs(load_config(EXAMPLE))
    keys = {(s.table, s.key) for s in specs.values()}
    assert {("policy", ("customer_id",)), ("policy", ("product_id",)), ("policy", ("parent_policy_id",)),
            ("customer", ("address_id",)), ("coverage", ("policy_id",)), ("payment", ("policy_id",)),
            ("policy", ("policy_id",)), ("customer", ("customer_id",))} <= keys
    pol = next(s for s in specs.values() if (s.table, s.key) == ("policy", ("customer_id",)))
    # pk + link columns + every column the pipelines read (closure is built from indexes)
    assert set(pol.columns) == {"policy_id", "customer_id", "product_id", "parent_policy_id",
                                "policy_number", "status"}
    assert pol.columns[0] == "customer_id"


def test_alias_graph_reroots_at_anchor():
    cfg = load_config(EXAMPLE)
    m = Project(cfg).analyze("policy_summary")
    g = AliasGraph(m)
    assert g.toward["a"] == ("c", ["address_id"], ["address_id"])
    assert g.toward["c"] == ("p", ["customer_id"], ["customer_id"])
    assert g.toward["parent"] == ("p", ["policy_id"], ["parent_policy_id"])
    assert g.depth["a"] == 2 and g.up_cols("p") == ["policy_id"]


def test_reroot_non_root_anchor(tmp_path):
    from deltaflow.sql import analyze_sql
    cfg = load_config(EXAMPLE)
    m = analyze_sql(cfg.tables, cfg.relationships, "x",
                    "SELECT pr.product_id, COUNT(p.policy_id) AS n FROM policy p "
                    "JOIN product pr ON pr.product_id = p.product_id GROUP BY pr.product_id", ["product_id"])
    g = AliasGraph(m)
    assert g.anchor == "pr" and g.toward["p"] == ("pr", ["product_id"], ["product_id"])


# --- completeness: true changed partitions ⊆ AK ------------------------------------------

@pytest.mark.parametrize("seed", [1, 2, 3, 4])
def test_random_rounds_complete(tmp_path, seed):
    sim = Sim(tmp_path / "p", seed)
    sim.init()
    sim.write()
    sim.ingest()
    snaps = [store(sim.root).latest_id()]
    for _ in range(7):
        sim.step()
        sim.write()
        sim.ingest()
        snaps.append(store(sim.root).latest_id())
        assert Project.load(sim.root).verify_indexes() == []
    rng = random.Random(seed)
    pairs = {(0, snaps[-1])} | {(snaps[i], snaps[i + 1]) for i in range(len(snaps) - 1)}
    pairs |= {tuple(sorted(rng.sample(snaps, 2))) for _ in range(4)}  # multi-version catch-up
    for pipe in PIPES:
        for a, b in sorted(pairs):
            res, truth = check(sim.root, pipe, a, b)
            missing = truth - set(res.keys)
            assert not missing, (pipe, a, b, missing)
            assert res.table_scans == []


def _scenario(tmp_path):
    sim = Sim(tmp_path / "p", 0)
    put = sim.put
    for i in (1, 2):
        put("address", address_id=i, city=f"city{i}", postcode=f"P{i}")
    put("product", product_id=1, product_name="prod", line_of_business="L")
    for c, addr in ((1, 1), (2, 1), (3, 2), (4, None)):
        put("customer", customer_id=c, full_name=f"c{c}", address_id=addr)
    for p, c, parent in ((10, 1, None), (11, 2, 10), (12, 3, None), (13, 4, 12), (14, 1, None)):
        put("policy", policy_id=p, customer_id=c, product_id=1, parent_policy_id=parent,
            policy_number=f"PN{p}", status="ACTIVE")
    for cv, p in ((100, 10), (101, 10), (102, 12)):
        put("coverage", coverage_id=cv, policy_id=p, coverage_type="FIRE", premium=money(10))
    put("payment", payment_id=200, policy_id=12, amount=money(5), status="PENDING", paid_at=sim.ts())
    sim.write()
    sim.ingest()
    sim.m += 1
    return sim


def _advance(sim, fn):
    fn(sim)
    sim.write()
    sim.ingest()
    sim.m += 1
    return store(sim.root).latest_id()


@pytest.mark.parametrize("name,change,expect", [
    ("address update (2 levels up)", lambda s: s.touch("address", 1, city="new"), {(10,), (11,), (14,)}),
    ("LEFT JOIN 0->1 coverage", lambda s: s.add_coverage(policy=11), {(11,)}),
    ("LEFT JOIN 1->0 coverage", lambda s: s.rows["coverage"].pop(102), {(12,)}),
    ("self join parent changes", lambda s: s.touch("policy", 10, policy_number="X"), {(10,), (11,)}),
    ("aggregated derived payment", lambda s: s.touch("payment", 200, status="SETTLED"), {(12,)}),
    ("coverage moves to another policy", lambda s: s.touch("coverage", 100, policy_id=12), {(10,), (12,)}),
    ("orphan FK gains parent", lambda s: s.touch("customer", 4, address_id=2), {(13,)}),
])
def test_deterministic_policy_summary(tmp_path, name, change, expect):
    sim = _scenario(tmp_path)
    a = store(sim.root).latest_id()
    b = _advance(sim, change)
    res, truth = check(sim.root, "policy_summary", a, b)
    assert truth <= set(res.keys)
    assert expect <= set(res.keys)


def test_multi_table_same_batch_uses_old_state(tmp_path):
    """coverage 100 moves P10->P12, P12 is deleted and P10 changes customer 1->3 in one batch."""
    sim = _scenario(tmp_path)
    a = store(sim.root).latest_id()

    def change(s):
        s.touch("coverage", 100, policy_id=12)
        s.rows["policy"].pop(12)
        s.touch("policy", 10, customer_id=3)
    b = _advance(sim, change)
    res, truth = check(sim.root, "customer_portfolio", a, b)
    assert truth <= set(res.keys)
    assert {(1,), (3,)} <= set(res.keys)  # old customer of P10 (found in state a) and new customer


def test_multi_version_catch_up(tmp_path):
    sim = _scenario(tmp_path)
    a = store(sim.root).latest_id()
    _advance(sim, lambda s: s.touch("coverage", 101, policy_id=14))
    b = _advance(sim, lambda s: s.touch("coverage", 101, policy_id=10))  # moved back: net no-op for 101
    _advance(sim, lambda s: s.touch("address", 2, city="z"))
    c = store(sim.root).latest_id()
    for x, y in ((a, b), (a, c), (b, c)):
        res, truth = check(sim.root, "policy_summary", x, y)
        assert truth <= set(res.keys)
    # composed net change of coverage 101 is P10 -> P10: intermediate P14 must not appear
    assert check(sim.root, "policy_summary", a, b)[0].keys == [(10,)]


def test_sensitivity_before_images_required(tmp_path):
    sim = _scenario(tmp_path)
    a = store(sim.root).latest_id()
    b = _advance(sim, lambda s: s.rows["coverage"].pop(102))
    res, truth = check(sim.root, "policy_summary", a, b, ignore_before=True)
    assert truth - set(res.keys)  # dropping before-image propagation misses the deletion


def test_index_built_later_falls_back_to_reported_scan(tmp_path):
    sim = _scenario(tmp_path)
    a = store(sim.root).latest_id()
    path = sim.root / "deltaflow.yaml"
    raw = yaml.safe_load(path.read_text())
    raw["pipelines"]["by_status"] = {"sql": "pipelines/by_status.sql", "result_key": ["status"]}
    (sim.root / "pipelines" / "by_status.sql").write_text(
        "SELECT p.status, COUNT(cv.coverage_id) AS n, MAX(p.updated_at) AS u FROM policy p "
        "LEFT JOIN coverage cv ON cv.policy_id = p.policy_id GROUP BY p.status")
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    b = _advance(sim, lambda s: s.touch("coverage", 100, premium=money(99)))
    res, truth = check(sim.root, "by_status", a, b)
    assert truth <= set(res.keys)
    # new carry columns -> index rebuilt in b; snapshot a has the old definition -> reported table scan
    assert res.table_scans and all("@" + str(a) in s for s in res.table_scans)
    assert Project.load(sim.root).verify_indexes() == []


# --- small increment avoids full scans ----------------------------------------------------

def test_small_change_reads_few_row_groups(tmp_path):
    import duckdb

    root = tmp_path / "big"
    Sim(root, 0)  # copies the example project
    raw = yaml.safe_load((root / "deltaflow.yaml").read_text())
    raw["state"]["compaction"]["row_group_rows"] = 2048
    (root / "deltaflow.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    src = root / "data" / "source"
    con = duckdb.connect()
    ts0 = "TIMESTAMP '2026-03-01 08:00:00'"
    n_cust, n_pol = 20000, 60000
    gens = {
        "address": f"SELECT range AS address_id, 'c' || (range % 50) AS city, 'P' || range AS postcode, "
                   f"{ts0} AS updated_at FROM range({n_cust})",
        "customer": f"SELECT range AS customer_id, 'n' || range AS full_name, range AS address_id, "
                    f"{ts0} AS updated_at FROM range({n_cust})",
        "policy": f"SELECT range AS policy_id, range % {n_cust} AS customer_id, range % 10 AS product_id, "
                  f"NULL::BIGINT AS parent_policy_id, 'PN' || range AS policy_number, 'ACTIVE' AS status, "
                  f"{ts0} AS updated_at FROM range({n_pol})",
        "coverage": f"SELECT range AS coverage_id, range AS policy_id, 'FIRE' AS coverage_type, "
                    f"CAST(10 AS DECIMAL(12,2)) AS premium, {ts0} AS updated_at FROM range({n_pol})",
        "payment": f"SELECT range AS payment_id, range AS policy_id, CAST(5 AS DECIMAL(12,2)) AS amount, "
                   f"'SETTLED' AS status, {ts0} AS paid_at, {ts0} AS updated_at FROM range({n_pol})",
    }
    for t, q in gens.items():
        (src / t).mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY ({q}) TO '{(src / t / 'part-0.parquet').as_posix()}' (FORMAT PARQUET)")
    con.execute(f"COPY (SELECT range AS product_id, 'p' || range AS product_name, 'L' AS line_of_business "
                f"FROM range(10)) TO '{(src / 'product.csv').as_posix()}' (HEADER, DELIMITER ',')")
    proj = Project.load(root)
    proj.ingest()
    con.execute(f"COPY (SELECT address_id, CASE WHEN address_id = 777 THEN 'moved' ELSE city END AS city, postcode, "
                f"CASE WHEN address_id = 777 THEN updated_at + INTERVAL 1 MINUTE ELSE updated_at END AS updated_at "
                f"FROM read_parquet('{(src / 'address' / 'part-0.parquet').as_posix()}')) "
                f"TO '{(src / 'address' / 'part-1.parquet').as_posix()}' (FORMAT PARQUET)")
    (src / "address" / "part-0.parquet").unlink()
    assert proj.ingest()["tables"]["address"]["updates"] == 1
    res = proj.impact("policy_summary", 1, 2)
    assert set(res.keys) == {(777,), (20777,), (40777,)}
    assert res.table_scans == []
    s = res.scan
    idx = {p: v for p, v in s["by_purpose"].items() if p.startswith("index:")}
    assert idx, s
    for p, v in idx.items():
        assert v["row_groups_read"] <= 2 * v["files"], (p, v)
        assert v["row_groups_total"] >= 10
    read = sum(v["bytes_read"] for v in idx.values())
    total = sum(v["bytes_total"] for v in idx.values())
    assert read < 0.2 * total, (read, total)


def test_cli_verify_index(tmp_path, capsys):
    sim = _scenario(tmp_path)
    assert main(["inspect", "--verify-index", "--project", str(sim.root), "--json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["problems"] == [] and out["tables"]["policy"]["indexes"]

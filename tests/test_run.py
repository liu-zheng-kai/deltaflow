"""Phase 5: incremental refresh == full refresh, diff/replay, commit/retry, sinks, fallback, CLI."""
import json

import duckdb
import pytest
import yaml

from deltaflow.cli import main
from deltaflow.engine import PipelineRunner, result_sql
from deltaflow.connectors import sinks as sinks_mod
from deltaflow.errors import ConfigError, IncrementalRejected
from deltaflow.project import Project
from deltaflow.state import StateStore

from .helpers import store
from .insurance_sim import Sim, full_rows, money
from .test_phase4_regressions import copy, project, table

PIPES = ("policy_summary", "customer_portfolio")


def relax(root, **extra_pipelines):
    """Disable the cost guard (ratio 1) so small test data exercises the incremental path."""
    path = root / "deltaflow.yaml"
    raw = yaml.safe_load(path.read_text())
    for name, (sql, rk, inc) in extra_pipelines.items():
        (root / "pipelines" / f"{name}.sql").write_text(sql)
        raw["pipelines"][name] = {"sql": f"pipelines/{name}.sql", "result_key": rk, "incremental": inc}
    for p in raw["pipelines"].values():
        p.setdefault("incremental", {})["max_affected_ratio"] = 1
    path.write_text(yaml.safe_dump(raw, sort_keys=False))


def srt(rows):
    return sorted((tuple(r) for r in rows), key=repr)


def replay_problems(root, pipe) -> list[str]:
    """Replay every committed change log in DuckDB (exact types, null-safe, NaN-safe; no
    Python value conversion). Checks per commit: inserted keys are new, every before image
    equals the current row, updates are paired; the final state must equal the stored result."""
    st = store(root)
    prog = st.consumer_progress(pipe)
    out: list[str] = []
    con = duckdb.connect()
    try:
        cols = None
        for k in range(1, prog["commit_id"] + 1):
            pl = st.consumer_commit(pipe, k)["payload"]
            ch, r = pl["changes"], pl["result"]
            cols, rk = r["columns"], r["result_key"]
            qc = [f'"{c}"' for c in cols]
            if ch.get("reset"):
                con.execute("DROP TABLE IF EXISTS cur")
                con.execute("CREATE TABLE cur AS SELECT " + ", ".join(
                    f'CAST(NULL AS {r["types"][c]}) AS "{c}"' for c in cols) + " WHERE FALSE")
            if not ch.get("path"):
                continue
            dec = ", ".join(f'CAST("{c}" AS {r["types"][c]}) AS "{c}"' for c in cols)
            con.execute(f"CREATE OR REPLACE TEMP TABLE chg AS SELECT {dec}, __op, __image "
                        f"FROM read_parquet('{st._local(ch['path'])}')")
            key = " AND ".join(f'x."{c}" IS NOT DISTINCT FROM y."{c}"' for c in rk)
            row = " AND ".join(f'x."{c}" IS NOT DISTINCT FROM y."{c}"' for c in cols)
            checks = {
                "insert of existing key": f"SELECT count(*) FROM chg x WHERE __op = 'I' AND EXISTS "
                                          f"(SELECT 1 FROM cur y WHERE {key})",
                "before image not current": f"SELECT count(*) FROM chg x WHERE __image = 'B' AND NOT EXISTS "
                                            f"(SELECT 1 FROM cur y WHERE {row})",
                "unpaired update": f"SELECT count(*) FROM chg x WHERE __op = 'U' AND NOT EXISTS (SELECT 1 FROM "
                                   f"chg y WHERE y.__op = 'U' AND y.__image <> x.__image AND {key})",
            }
            for what, sql in checks.items():
                n = con.execute(sql).fetchall()[0][0]
                if n:
                    out.append(f"commit {k}: {n} x {what}")
            con.execute(f"DELETE FROM cur x WHERE EXISTS (SELECT 1 FROM chg y WHERE y.__image = 'B' AND {key})")
            con.execute(f"INSERT INTO cur SELECT {', '.join(qc)} FROM chg WHERE __image = 'A'")
        got = result_sql(st, prog["payload"])
        n = con.execute(f"SELECT count(*) FROM ((SELECT * FROM cur EXCEPT ALL ({got})) UNION ALL "
                        f"(({got}) EXCEPT ALL SELECT * FROM cur))").fetchall()[0][0]
        if n:
            out.append(f"replay differs from stored result in {n} rows")
    finally:
        con.close()
    return out


def check_pipe(root, pipe):
    proj = Project.load(root)
    prog = store(root).consumer_progress(pipe)
    expected = srt(full_rows(root, prog["input_snapshot"], proj.config.pipelines[pipe].sql))
    assert srt(proj.result_rows(pipe)) == expected
    assert replay_problems(root, pipe) == []
    assert proj.verify_results(pipe) == []


# --- multi-round random consistency ---------------------------------------------------------

@pytest.mark.parametrize("seed", [11, 12, 13])
def test_random_rounds_incremental_equals_full(tmp_path, seed):
    sim = Sim(tmp_path / "p", seed)
    relax(sim.root)
    sim.init()
    sim.write()
    sim.ingest()
    proj = Project.load(sim.root)
    first = proj.run(mode="incremental")
    assert all(r.mode_executed == "full" and "NO_BASELINE" in r.reasons for r in first.values())
    for rnd in range(8):
        sim.step()
        sim.write()
        sim.ingest()
        # customer_portfolio lags behind every other round: multi-version catch-up from its own progress
        pipes = PIPES if rnd % 2 else ("policy_summary",)
        for pipe in pipes:
            r = proj.run(pipe, mode="incremental")[pipe]
            assert r.mode_executed in ("incremental", "none"), (pipe, r.reasons)
            assert r.table_scans == []
            check_pipe(sim.root, pipe)
    for pipe in PIPES:
        check_pipe(sim.root, pipe)
    # a forced full refresh after incremental history produces no spurious changes
    full = proj.run("policy_summary", mode="full")["policy_summary"]
    assert full.changes["inserts"] == full.changes["updates"] == full.changes["deletes"] == 0
    check_pipe(sim.root, "policy_summary")


# --- deterministic scenarios ----------------------------------------------------------------

def scenario(tmp_path):
    sim = Sim(tmp_path / "p", 0)
    relax(sim.root)
    put = sim.put
    for i in (1, 2):
        put("address", address_id=i, city=f"city{i}", postcode=f"P{i}")
    put("product", product_id=1, product_name="prod", line_of_business="L")
    for c, addr in ((1, 1), (2, 1), (3, 2)):
        put("customer", customer_id=c, full_name=f"c{c}", address_id=addr)
    for p, c, parent in ((10, 1, None), (11, 2, 10), (12, 3, None)):
        put("policy", policy_id=p, customer_id=c, product_id=1, parent_policy_id=parent,
            policy_number=f"PN{p}", status="ACTIVE")
    for cv, p in ((100, 10), (101, 10), (102, 12)):
        put("coverage", coverage_id=cv, policy_id=p, coverage_type="FIRE", premium=money(10))
    put("payment", payment_id=200, policy_id=12, amount=money(5), status="SETTLED", paid_at=sim.ts())
    put("payment", payment_id=201, policy_id=12, amount=money(7), status="PENDING", paid_at=sim.ts())
    sim.write()
    sim.ingest()
    proj = Project.load(sim.root)
    proj.run(mode="full")
    return sim, proj


def step(sim, proj, fn, pipe="policy_summary"):
    sim.m += 1
    fn(sim)
    sim.write()
    sim.ingest()
    r = proj.run(pipe, mode="incremental")[pipe]
    check_pipe(sim.root, pipe)
    return r


def test_deterministic_changes(tmp_path):
    sim, proj = scenario(tmp_path)
    # self-join closure: parent policy number change updates the child row; the parent is
    # recomputed (affected) but its own row does not output its policy_number -> no change
    r = step(sim, proj, lambda s: s.touch("policy", 10, policy_number="X"))
    assert r.mode_executed == "incremental" and r.changes["updates"] == 1 and r.affected_keys == 2
    assert r.changes["no_change"] == 1
    # complete aggregate: a payment becomes SETTLED -> paid_amount over all SETTLED payments
    r = step(sim, proj, lambda s: s.touch("payment", 201, status="SETTLED"))
    row = next(x for x in proj.result_rows("policy_summary") if x[0] == 12)
    assert row[9] == money(12) and r.changes["updates"] == 1
    # LEFT JOIN 1 -> 0 match and physical delete of an anchor row
    r = step(sim, proj, lambda s: (s.rows["coverage"].pop(102), s.rows["policy"].pop(11)))
    assert r.changes["deletes"] == 1 and r.changes["updates"] >= 1
    # change that does not alter the result: committed with no change rows and no change log
    r = step(sim, proj, lambda s: s.touch("payment", 200, paid_at=s.ts()) or None)
    r = step(sim, proj, lambda s: s.touch("address", 2, postcode="NEW"))  # postcode is not used
    assert r.committed and r.changes["inserts"] == r.changes["updates"] == r.changes["deletes"] == 0
    assert "path" not in r.changes
    # nothing new: no commit
    r = proj.run("policy_summary", mode="incremental")["policy_summary"]
    assert r.mode_executed == "none" and not r.committed and r.reasons == ["NO_NEW_SNAPSHOT"]


def test_hugeint_sum_and_null_partition_exact(tmp_path):
    big = 9223372036854775807
    root = project(tmp_path / "p", {"a": table({"id": "BIGINT", "g": "BIGINT", "v": "BIGINT"}, ["id"])},
                   {"s": ("SELECT a.g, SUM(a.v) AS s, COUNT(*) AS n FROM a GROUP BY a.g", ["g"])})
    relax(root)
    copy(root, "a", f"SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, {big}::BIGINT), (2, 1, {big}), "
                    f"(3, NULL, 5), (4, NULL, 6), (5, 2, 1)) t(id, g, v)")
    proj = Project.load(root)
    proj.ingest()
    proj.run(mode="full")
    copy(root, "a", f"SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, {big}::BIGINT), (2, 1, {big}), "
                    f"(3, NULL, 50), (4, NULL, 6), (5, 2, 1), (6, 1, {big})) t(id, g, v)")
    proj.ingest()
    r = proj.run(mode="incremental")["s"]
    assert r.mode_executed == "incremental" and r.affected_keys == 2  # groups 1 and NULL
    rows = {x[0]: x for x in proj.result_rows("s")}
    assert rows[1] == (1, 3 * big, 3) and rows[None] == (None, 56, 2) and rows[2] == (2, 1, 1)
    res = store(root).consumer_progress("s")["payload"]["result"]
    assert res["types"]["s"] == "HUGEINT" and res["storage_types"]["s"] == "DECIMAL(38,0)"
    assert proj.verify_results() == [] and replay_problems(root, "s") == []


def test_unsafe_sql_falls_back_or_rejects(tmp_path, capsys):
    sim, proj = scenario(tmp_path)
    relax(sim.root, ranked=("SELECT p.policy_id, row_number() OVER (ORDER BY p.policy_id) AS rn FROM policy p",
                            ["policy_id"], {"fallback": "full"}),
          strict_one=("SELECT p.policy_id, row_number() OVER (ORDER BY p.policy_id) AS rn FROM policy p",
                      ["policy_id"], {"fallback": "error"}))
    proj = Project.load(sim.root)
    r = proj.run("ranked", mode="incremental")["ranked"]
    assert r.mode_executed == "full" and "UNSAFE_SQL:WINDOW_FUNCTION" in r.reasons
    check_pipe(sim.root, "ranked")
    with pytest.raises(IncrementalRejected):
        proj.run("strict_one", mode="incremental")
    assert main(["run", "--mode", "incremental", "--no-ingest", "--pipeline", "ranked", "--strict",
                 "--project", str(sim.root)]) == 2
    assert store(sim.root).consumer_progress("strict_one") is None


def test_external_file_sql_never_executed(tmp_path):
    sim, proj = scenario(tmp_path)
    secret = tmp_path / "secret.csv"
    secret.write_text("x\n1\n")
    relax(sim.root, ext=(f"SELECT x AS policy_id FROM read_csv('{secret.as_posix()}')", ["policy_id"],
                         {"fallback": "full"}))
    proj = Project.load(sim.root)
    for mode in ("full", "incremental"):
        with pytest.raises(ConfigError, match="never executed"):
            proj.run("ext", mode=mode)
    # defence in depth: the sandbox itself has external access disabled
    runner = PipelineRunner(proj.config, proj.store(), "policy_summary")
    runner.sql = f"SELECT * FROM read_csv('{secret.as_posix()}')"
    con = runner._con(tmp_path / "t")
    try:
        with pytest.raises(duckdb.Error):
            runner._sandbox(con, {})
    finally:
        con.close()


def test_failure_before_commit_and_sink_catch_up(tmp_path, monkeypatch):
    sim, proj = scenario(tmp_path)
    out = sim.root / "output" / "policy_summary" / "changes"
    assert (out / "changes-0000000001.parquet").exists()
    sim.m += 1
    sim.touch("policy", 12, status="LAPSED")
    sim.write()
    sim.ingest()
    real = StateStore.commit_consumer

    def boom(*a, **k):
        raise OSError("crash before commit")
    monkeypatch.setattr(StateStore, "commit_consumer", boom)
    with pytest.raises(OSError):
        proj.run("policy_summary", mode="incremental")
    assert store(sim.root).consumer_progress("policy_summary")["commit_id"] == 1  # nothing published
    monkeypatch.setattr(StateStore, "commit_consumer", real)
    # sink failure after the commit does not roll it back; the next run delivers it
    monkeypatch.setattr(sinks_mod, "publish", lambda *a: (_ for _ in ()).throw(OSError("disk full")))
    r = proj.run("policy_summary", mode="incremental")["policy_summary"]
    assert r.committed and r.commit_id == 2 and r.sinks[0]["error"]
    assert not (out / "changes-0000000002.parquet").exists()
    monkeypatch.undo()
    r = proj.run("policy_summary", mode="incremental")["policy_summary"]
    assert r.mode_executed == "none" and r.sinks[0]["delivered"] == ["changes-0000000002.parquet"]
    check_pipe(sim.root, "policy_summary")


def test_consumer_behind_retention_and_plan_change_fall_back(tmp_path):
    sim, proj = scenario(tmp_path)
    a = store(sim.root).consumer_progress("customer_portfolio")["input_snapshot"]
    for i in range(2):
        sim.m += 1
        sim.touch("customer", 1, full_name=f"n{i}")
        sim.write()
        sim.ingest()
    (proj.config.state_path / "manifests" / f"snap-{a:010d}.json").unlink()  # simulate expiry of a
    r = proj.run("customer_portfolio", mode="incremental")["customer_portfolio"]
    assert r.mode_executed == "full" and r.reasons == ["CONSUMER_BEHIND_RETENTION"]
    check_pipe(sim.root, "customer_portfolio")
    sql = sim.root / "pipelines" / "customer_portfolio.sql"
    sql.write_text(sql.read_text().replace("COUNT(p.policy_id)", "COUNT(p.policy_id) + 0"))
    r = Project.load(sim.root).run("customer_portfolio", mode="incremental")["customer_portfolio"]
    assert r.reasons == ["PLAN_CHANGED"] and r.mode_executed == "full"


def test_explain_has_no_side_effects(tmp_path):
    sim, proj = scenario(tmp_path)
    sim.m += 1
    sim.touch("coverage", 100, premium=money(1))
    sim.write()
    sim.ingest()
    before = store(sim.root).consumer_progress("policy_summary")["commit_id"]
    rep = proj.explain("policy_summary")
    assert rep["run"]["mode_executed"] == "incremental" and rep["run"]["changes"]["updates"] == 1
    assert store(sim.root).consumer_progress("policy_summary")["commit_id"] == before


# --- small increment: no full scans, metered ------------------------------------------------

def test_small_increment_reads_little(tmp_path):
    root = tmp_path / "big"
    Sim(root, 0)
    relax(root)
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
    for t, qq in gens.items():
        (src / t).mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY ({qq}) TO '{(src / t / 'part-0.parquet').as_posix()}' (FORMAT PARQUET)")
    con.execute(f"COPY (SELECT range AS product_id, 'p' || range AS product_name, 'L' AS line_of_business "
                f"FROM range(10)) TO '{(src / 'product.csv').as_posix()}' (HEADER, DELIMITER ',')")
    proj = Project.load(root)
    proj.ingest()
    proj.run("policy_summary", mode="full")
    con.execute(f"COPY (SELECT address_id, CASE WHEN address_id = 777 THEN 'moved' ELSE city END AS city, postcode, "
                f"CASE WHEN address_id = 777 THEN updated_at + INTERVAL 1 MINUTE ELSE updated_at END AS updated_at "
                f"FROM read_parquet('{(src / 'address' / 'part-0.parquet').as_posix()}')) "
                f"TO '{(src / 'address' / 'part-1.parquet').as_posix()}' (FORMAT PARQUET)")
    (src / "address" / "part-0.parquet").unlink()
    proj.ingest()
    r = proj.run("policy_summary", mode="incremental")["policy_summary"]
    assert r.mode_executed == "incremental" and r.affected_keys == 3 and r.changes["updates"] == 3
    assert r.table_scans == [] and r.input_rows["policy"] == 3 and r.input_rows["coverage"] == 3
    by = r.scan["by_purpose"]
    assert not [p for p in by if p.startswith(("full_scan", "table_scan", "result_full"))], by
    sel = [v for p, v in by.items() if p.startswith(("index:", "result:"))]
    rg_read, rg_total = sum(v["row_groups_read"] for v in sel), sum(v["row_groups_total"] for v in sel)
    b_read, b_total = sum(v["bytes_read"] for v in sel), sum(v["bytes_total"] for v in sel)
    assert rg_read < 0.2 * rg_total and b_read < 0.2 * b_total, by
    assert "result:policy_summary" in by
    assert proj.verify_results("policy_summary") == []


# --- regressions: segment nullability, sink conflicts -------------------------------------

def _seg(path, cols: dict, nullable: bool):
    import pyarrow as pa
    import pyarrow.parquet as pq
    schema = pa.schema([pa.field(n, ty, nullable=nullable) for n, (ty, _) in cols.items()]
                       + [pa.field("__seq", pa.int64(), nullable=False), pa.field("__op", pa.string(), nullable=False)])
    n = len(next(iter(cols.values()))[1])
    data = {k: v for k, (_, v) in cols.items()} | {"__seq": [1] * n, "__op": ["U"] * n}
    pq.write_table(pa.table(data, schema=schema), path)
    return {"path": path.name, "bytes": path.stat().st_size}


@pytest.mark.parametrize("kind", ["index", "result"])
def test_read_segments_with_different_nullability(tmp_path, kind):
    import pyarrow as pa
    from decimal import Decimal
    from deltaflow.index.relationship import ScanLedger, read_index
    from deltaflow.storage import LocalStorageProvider
    if kind == "index":  # e.g. customer(address_id): base segment NOT NULL, delta nullable
        a = {"address_id": (pa.int64(), [1, 2]), "customer_id": (pa.int64(), [10, 20]), "city": (pa.string(), ["x", "y"])}
        b = {"address_id": (pa.int64(), [1]), "customer_id": (pa.int64(), [10]), "city": (pa.string(), [None])}
        key, prune = ["address_id"], {"address_id": [1]}
    else:  # result segment: total_premium decimal(38,2) NOT NULL vs nullable
        a = {"policy_id": (pa.int64(), [1, 2]), "total_premium": (pa.decimal128(38, 2), [Decimal("1.00")] * 2)}
        b = {"policy_id": (pa.int64(), [1]), "total_premium": (pa.decimal128(38, 2), [None])}
        key, prune = ["policy_id"], {"policy_id": [1]}
    segs = [_seg(tmp_path / "s1.parquet", a, False), _seg(tmp_path / "s2.parquet", b, True)]
    t = read_index(LocalStorageProvider(tmp_path), segs, key, list(a), prune, ScanLedger(), "x")
    assert t.num_rows == 3 and all(f.nullable for f in t.schema)
    assert [f.type for f in t.schema][:len(a)] == [ty for ty, _ in a.values()]  # types unchanged


def test_concat_rejects_type_change():
    import pyarrow as pa
    from deltaflow.index.relationship import _concat
    with pytest.raises(ValueError, match="type"):
        _concat([pa.table({"x": pa.array([1], pa.int64())}), pa.table({"x": pa.array([1], pa.int32())})])


def test_sink_target_shared_by_two_pipelines_is_rejected(tmp_path):
    sim = Sim(tmp_path / "p", 0)
    path = sim.root / "deltaflow.yaml"
    raw = yaml.safe_load(path.read_text())
    raw["pipelines"]["customer_portfolio"]["sinks"] = [
        {"type": "parquet_changes", "path": raw["pipelines"]["policy_summary"]["sinks"][0]["path"]}]
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    with pytest.raises(ConfigError, match="same target directory"):
        Project.load(sim.root)


def test_sink_never_skips_different_existing_file(tmp_path):
    sim, proj = scenario(tmp_path)
    f = sim.root / "output" / "policy_summary" / "changes" / "changes-0000000001.parquet"
    assert sinks_mod.publish(f, f.read_bytes()) is False  # identical: already delivered
    with pytest.raises(FileExistsError, match="conflict"):
        sinks_mod.publish(f, b"other content")
    f.unlink()
    f.write_bytes(b"foreign file")
    r = proj.run("policy_summary", mode="incremental")["policy_summary"]
    assert "conflict" in r.sinks[0]["error"] and f.read_bytes() == b"foreign file"


# --- CLI -----------------------------------------------------------------------------------

def test_cli_run_explain_inspect(tmp_path, capsys):
    sim = Sim(tmp_path / "p", 5)
    relax(sim.root)
    sim.init()
    sim.write()
    root = str(sim.root)
    assert main(["run", "--mode", "full", "--project", root, "--json", "--verify"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["problems"] == [] and out["pipelines"]["policy_summary"]["committed"]
    sim.step()
    sim.write()
    assert main(["explain", "policy_summary", "--project", root, "--json"]) == 0
    capsys.readouterr()
    assert main(["run", "--mode", "incremental", "--project", root, "--json", "--verify"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["problems"] == []
    assert main(["explain", "customer_portfolio", "--project", root]) == 0
    assert "would run" in capsys.readouterr().out
    assert main(["inspect", "pipelines", "--project", root, "--json", "--verify-results"]) == 0
    info = json.loads(capsys.readouterr().out)
    assert info["pipelines"]["policy_summary"]["commit_id"] in (1, 2) and info["problems"] == []

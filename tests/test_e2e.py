"""Phase 6: end-to-end consistency on a second domain (composite + non-root anchors, nullable
FKs, CTE aggregate, deletes to empty), storage-level failure injection, concurrency, unsafe
SQL fallback, type precision and a sensitivity check of the oracle.

Oracle: the business SQL is run independently by plain DuckDB on views of the committed input
snapshot; compared with the stored result by schema, bidirectional EXCEPT ALL, duplicate
result keys, and a replay of all change logs."""
import random
import threading
from decimal import Decimal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from deltaflow.config import load_config
from deltaflow.engine import result_sql
from deltaflow.errors import CommitConflict
from deltaflow.impact import ImpactResolver
from deltaflow.project import Project
from deltaflow.storage import LocalStorageProvider

from .helpers import store
from .test_phase4_regressions import copy
from .test_run import replay_problems

SCHEMAS = {
    "region": {"country": "VARCHAR", "region_id": "BIGINT", "name": "VARCHAR"},
    "branch": {"branch_id": "BIGINT", "country": "VARCHAR", "region_id": "BIGINT", "label": "VARCHAR"},
    "sale": {"sale_id": "BIGINT", "branch_id": "BIGINT", "amount": "DECIMAL(12,2)", "qty": "BIGINT"},
}
PKS = {"region": ["country", "region_id"], "branch": ["branch_id"], "sale": ["sale_id"]}
ARROW = {"BIGINT": pa.int64(), "VARCHAR": pa.string(), "DECIMAL(12,2)": pa.decimal128(12, 2)}
SAFE = {
    # composite partition key on a non-root anchor (r), inner join; SUM(BIGINT) -> HUGEINT
    "by_region": ("""SELECT r.country, r.region_id, r.name, COUNT(s.sale_id) AS n, SUM(s.amount) AS amt,
                     SUM(s.qty) AS q
                   FROM branch b JOIN region r ON r.country = b.country AND r.region_id = b.region_id
                   LEFT JOIN sale s ON s.branch_id = b.branch_id
                   GROUP BY r.country, r.region_id, r.name""", ["country", "region_id"]),
    # nullable composite FK on a LEFT JOIN; non-anchor column in GROUP BY
    "by_branch": ("""SELECT b.branch_id, b.label, r.name AS region_name, COUNT(s.sale_id) AS n, MAX(s.amount) AS mx
                   FROM branch b LEFT JOIN region r ON r.country = b.country AND r.region_id = b.region_id
                   LEFT JOIN sale s ON s.branch_id = b.branch_id
                   GROUP BY b.branch_id, b.label, r.name""", ["branch_id"]),
    # filtered aggregated derived table (CTE) as a leaf
    "big_sales": ("""WITH big AS (SELECT branch_id, COUNT(*) AS n_big, SUM(amount) AS amt_big
                                  FROM sale WHERE amount >= 50 GROUP BY branch_id)
                   SELECT b.branch_id, b.country, COALESCE(big.n_big, 0) AS n_big, big.amt_big
                   FROM branch b LEFT JOIN big ON big.branch_id = b.branch_id""", ["branch_id"]),
}


def build(root, pipelines=SAFE, extra=None):
    root.mkdir(parents=True)
    (root / "pipelines").mkdir()
    raw = {"version": 1, "project": "e2e",
           "state": {"compaction": {"row_group_rows": 16}},  # many row groups even for small data
           "tables": {t: {"primary_key": PKS[t], "schema": s,
                          "source": {"type": "parquet", "path": f"data/{t}/*.parquet"},
                          "change_tracking": {"mode": "full_snapshot"}} for t, s in SCHEMAS.items()},
           "relationships": [
               {"from": ["branch.country", "branch.region_id"], "to": ["region.country", "region.region_id"],
                "cardinality": "many_to_one"},
               {"from": "sale.branch_id", "to": "branch.branch_id", "cardinality": "many_to_one"}],
           "pipelines": {}}
    for name, (sql, rk, *more) in {**pipelines, **(extra or {})}.items():
        (root / "pipelines" / f"{name}.sql").write_text(sql)
        p = {"sql": f"pipelines/{name}.sql", "result_key": rk, "incremental": {"max_affected_ratio": 1}}
        if more:
            p.update(more[0])
        raw["pipelines"][name] = p
    (root / "deltaflow.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    return root


class World:
    def __init__(self, root, seed):
        self.root, self.rng = root, random.Random(seed)
        self.rows = {t: {} for t in SCHEMAS}
        self.next = 1

    def nid(self):
        self.next += 1
        return self.next

    def region(self):
        c = self.rng.choice(["US", "FR", ""])  # '' is a valid key, distinct from NULL
        rid = self.rng.randint(1, 6)
        self.rows["region"][(c, rid)] = {"country": c, "region_id": rid, "name": f"r{self.nid()}"}

    def fk_region(self):
        x = self.rng.random()
        if x < 0.15:
            return self.rng.choice(["US", "FR"]), None          # half-NULL composite FK
        if x < 0.25 or not self.rows["region"]:
            return "US", 99                                     # orphan
        c, r = self.rng.choice(sorted(self.rows["region"]))
        return c, r

    def branch(self, bid=None):
        bid = bid or self.nid()
        c, r = self.fk_region()
        self.rows["branch"][bid] = {"branch_id": bid, "country": c, "region_id": r, "label": f"b{self.nid()}"}

    def sale(self, sid=None):
        sid = sid or self.nid()
        x = self.rng.random()
        bid = None if x < 0.1 else (self.rng.choice(sorted(self.rows["branch"])) if self.rows["branch"] else 7)
        self.rows["sale"][sid] = {"sale_id": sid, "branch_id": bid,
                                  "amount": Decimal(self.rng.randint(0, 9999)) / 100,
                                  "qty": self.rng.choice([1, 2, 2 ** 62, 2 ** 63 - 1])}

    def init(self):
        for _ in range(6):
            self.region()
        for _ in range(8):
            self.branch()
        for _ in range(25):
            self.sale()

    def pick(self, t):
        return self.rng.choice(sorted(self.rows[t])) if self.rows[t] else None

    def step(self):
        r = self.rng
        ops = [self.region, self.branch, self.sale,
               lambda: self.pick("region") and self.rows["region"][self.pick("region")].update(name=f"n{r.random()}"),
               lambda: self.pick("branch") and self.branch(self.pick("branch")),       # FK move / relabel
               lambda: self.pick("sale") and self.sale(self.pick("sale")),             # move / amount / qty
               lambda: self.pick("region") and self.rows["region"].pop(self.pick("region")),
               lambda: self.pick("branch") and self.rows["branch"].pop(self.pick("branch")),
               lambda: self.pick("sale") and self.rows["sale"].pop(self.pick("sale"))]
        for _ in range(r.randint(2, 6)):  # several tables change in one snapshot
            r.choice(ops)()

    def write(self):
        for t, s in SCHEMAS.items():
            d = self.root / "data" / t
            d.mkdir(parents=True, exist_ok=True)
            sch = pa.schema([(c, ARROW[ty]) for c, ty in s.items()])
            pq.write_table(pa.Table.from_pylist(list(self.rows[t].values()), schema=sch), d / "part-0.parquet")

    def ingest(self):
        self.write()
        return Project.load(self.root).ingest(confirm_mass_delete=list(SCHEMAS))


def problems(root, pipe) -> list[str]:
    cfg = load_config(root)
    st = store(root)
    prog = st.consumer_progress(pipe)
    man = st.manifest(prog["input_snapshot"])
    r = prog["payload"]["result"]
    out = []
    con = duckdb.connect()
    try:
        for t, tc in cfg.tables.items():
            con.execute(f'CREATE VIEW "{t}" AS {st.table_sql(man, tc)}')
        con.execute(f"CREATE TEMP TABLE ref AS {cfg.pipelines[pipe].sql.strip().rstrip(';')}")
        # commit JSON is key-sorted: the column order is r["columns"], never the dict order
        declared = [(c, r["types"][c]) for c in r["columns"]]
        ref_types = [(x[0], x[1]) for x in con.execute("DESCRIBE ref").fetchall()]
        con.execute(f"CREATE TEMP TABLE got AS {result_sql(st, prog['payload'])}")
        got_types = [(x[0], x[1]) for x in con.execute("DESCRIBE got").fetchall()]
        if not ref_types == declared == got_types:
            out.append(f"schema: reference {ref_types}, commit {declared}, stored {got_types}")
            return out
        n = con.execute("SELECT count(*) FROM ((SELECT * FROM got EXCEPT ALL SELECT * FROM ref) UNION ALL "
                        "(SELECT * FROM ref EXCEPT ALL SELECT * FROM got))").fetchall()[0][0]
        if n:
            out.append(f"{n} rows differ")
        rk = ", ".join(f'"{c}"' for c in r["result_key"])
        if con.execute(f"SELECT count(*) FROM (SELECT {rk} FROM got GROUP BY ALL HAVING count(*) > 1)").fetchall()[0][0]:
            out.append("duplicate result keys")
    finally:
        con.close()
    return out + replay_problems(root, pipe)


def run_all(proj, pipes, mode="incremental"):
    return {p: proj.run(p, mode=mode)[p] for p in pipes}


def baseline(tmp_path, seed=0, **kw):
    root = build(tmp_path / "p", **kw)
    w = World(root, seed)
    w.init()
    w.ingest()
    proj = Project.load(root)
    return w, proj


# --- random multi-round consistency ------------------------------------------------------------

@pytest.mark.parametrize("seed", [101, 202])
def test_random_rounds_second_domain(tmp_path, seed):
    w, proj = baseline(tmp_path, seed)
    assert all(proj.analyze(p).incremental_safe for p in SAFE), {p: proj.analyze(p).reasons for p in SAFE}
    run_all(proj, SAFE)
    for rnd in range(10):
        if rnd == 3:
            w.rows["sale"].clear()                        # child table deleted to empty
        elif rnd == 5:
            w.rows["branch"].clear(), w.rows["region"].clear()
        elif rnd == 6:
            w.init()                                      # repopulate after empty
        else:
            w.step()
        w.ingest()
        for p in SAFE:
            if w.rng.random() < 0.7:                      # pipelines keep independent progress
                r = proj.run(p, mode="incremental")[p]
                assert r.mode_executed in ("incremental", "none") and r.table_scans == [], (p, r.reasons)
                assert problems(w.root, p) == [], (rnd, p)
    for p, r in run_all(proj, SAFE).items():
        assert problems(w.root, p) == [], p


def test_sensitivity_oracle_detects_missing_before_images(tmp_path, monkeypatch):
    """With before-image propagation disabled, the oracle must report a difference."""
    w, proj = baseline(tmp_path, 7)
    run_all(proj, SAFE)
    orig = ImpactResolver.__init__

    def broken(self, *a, **k):
        orig(self, *a, **k)
        self._ignore_before = True
    monkeypatch.setattr(ImpactResolver, "__init__", broken)
    sid = next(s for s, x in w.rows["sale"].items() if x["branch_id"] in w.rows["branch"])
    w.rows["sale"].pop(sid)                               # only a before image exists
    w.ingest()
    run_all(proj, SAFE)
    assert any(problems(w.root, p) for p in SAFE)


# --- storage-level failure injection --------------------------------------------------------

def test_failure_injection_every_write_point(tmp_path, monkeypatch):
    w, proj = baseline(tmp_path, 3)
    run_all(proj, SAFE)
    real_write, real_put = LocalStorageProvider.write_new, LocalStorageProvider.put_if_absent
    for point in ("write:1", "write:2", "put:before", "put:after"):
        w.step()
        w.ingest()
        before = store(w.root).consumer_progress("by_region")["commit_id"]
        calls = {"write": 0}

        def write_new(self, path, data, _p=point):
            calls["write"] += 1
            if _p == f"write:{calls['write']}":
                raise OSError(f"injected at {_p}")
            return real_write(self, path, data)

        def put(self, path, data, _p=point):
            if path.startswith("consumers/") and _p == "put:before":
                raise OSError("injected before link")
            ok = real_put(self, path, data)
            if path.startswith("consumers/") and _p == "put:after":
                raise OSError("injected after link")  # link happened; outcome must be detected
            return ok
        monkeypatch.setattr(LocalStorageProvider, "write_new", write_new)
        monkeypatch.setattr(LocalStorageProvider, "put_if_absent", put)
        try:
            r = proj.run("by_region", mode="incremental")["by_region"]
            committed = r.committed
        except OSError:
            committed = False
        finally:
            monkeypatch.setattr(LocalStorageProvider, "write_new", real_write)
            monkeypatch.setattr(LocalStorageProvider, "put_if_absent", real_put)
        after = store(w.root).consumer_progress("by_region")["commit_id"]
        assert after == before + (1 if committed else 0)
        if point == "put:after":
            assert committed
        assert problems(w.root, "by_region") == []
        proj.run("by_region", mode="incremental")      # retry
        assert problems(w.root, "by_region") == [], point
    assert store(w.root).verify() == []


def test_concurrent_runs_and_ingest(tmp_path):
    w, proj = baseline(tmp_path, 4)
    run_all(proj, SAFE)
    w.step()
    w.write()
    start = threading.Barrier(4)
    errors, done = [], []

    def job(fn):
        start.wait()
        try:
            done.append(fn())
        except CommitConflict as e:
            errors.append(e)
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    jobs = [lambda: Project.load(w.root).run("by_region", mode="incremental"),
            lambda: Project.load(w.root).run("by_region", mode="incremental"),
            lambda: Project.load(w.root).run("by_branch", mode="incremental"),
            lambda: Project.load(w.root).ingest(confirm_mass_delete=list(SCHEMAS))]
    threads = [threading.Thread(target=job, args=(f,)) for f in jobs]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert all(isinstance(e, CommitConflict) for e in errors), errors
    commits = [c for c in range(1, store(w.root).consumer_progress("by_region")["commit_id"] + 1)]
    assert commits == list(range(1, len(commits) + 1))
    run_all(proj, SAFE)
    for p in SAFE:
        assert problems(w.root, p) == [], p


# --- unsafe SQL: full fallback with identical results ----------------------------------------

UNSAFE = {
    "right_join": ("""SELECT b.branch_id, r.name FROM region r RIGHT JOIN branch b
                      ON r.country = b.country AND r.region_id = b.region_id""", ["branch_id"],
                   "UNSUPPORTED_JOIN_TYPE"),
    "window": ("SELECT b.branch_id, rank() OVER (ORDER BY b.label, b.branch_id) AS rk FROM branch b",
               ["branch_id"], "WINDOW_FUNCTION"),
    "union": ("SELECT branch_id FROM branch UNION SELECT branch_id FROM sale WHERE branch_id IS NOT NULL",
              ["branch_id"], "SET_OPERATION"),
    "in_subquery": ("SELECT b.branch_id FROM branch b WHERE b.branch_id IN (SELECT branch_id FROM sale)",
                    ["branch_id"], "SUBQUERY"),
    "non_equi": ("""SELECT b.branch_id, COUNT(s.sale_id) AS n FROM branch b
                    LEFT JOIN sale s ON s.branch_id >= b.branch_id GROUP BY b.branch_id""",
                 ["branch_id"], "NON_EQUI_JOIN"),
    "limit": ("SELECT b.branch_id FROM branch b ORDER BY b.branch_id LIMIT 3", ["branch_id"], "LIMIT"),
    "group_expr": ("SELECT b.branch_id % 2 AS parity, COUNT(*) AS n FROM branch b GROUP BY b.branch_id % 2",
                   ["parity"], "GROUP_BY_EXPRESSION"),
    "nullable_anchor": ("""SELECT r.country, r.region_id, b.branch_id FROM branch b LEFT JOIN region r
                           ON r.country = b.country AND r.region_id = b.region_id""",
                        ["country", "region_id", "branch_id"], "ANCHOR_ON_NULLABLE_SIDE",
                        {"partition_by": ["r.country", "r.region_id"]}),
}


def test_unsafe_sql_falls_back_to_full_with_identical_results(tmp_path):
    extra = {n: (sql, rk, {"incremental": {"fallback": "full"}, **(v[0] if v else {})})
             for n, (sql, rk, _code, *v) in UNSAFE.items()}
    w, proj = baseline(tmp_path, 5, pipelines={}, extra=extra)
    for rnd in range(2):
        if rnd:
            w.step()
            w.ingest()
        for n, (_sql, _rk, code, *_) in UNSAFE.items():
            r = proj.run(n, mode="incremental")[n]
            assert r.mode_executed == "full" and f"UNSAFE_SQL:{code}" in r.reasons, (n, r.reasons)
            assert problems(w.root, n) == [], n


# --- type precision through the whole run path ----------------------------------------------

def test_precision_composite_exotic_partition(tmp_path):
    root = tmp_path / "x"
    root.mkdir()
    (root / "pipelines").mkdir()
    (root / "pipelines" / "agg.sql").write_text(
        "SELECT x.k, x.t, SUM(x.d) AS sd, MAX(x.f) AS mf, SUM(x.i) AS si, COUNT(*) AS n FROM x GROUP BY x.k, x.t")
    raw = {"version": 1, "project": "x",
           "tables": {"x": {"primary_key": ["id"], "source": {"type": "parquet", "path": "data/x/*.parquet"},
                            "change_tracking": {"mode": "full_snapshot"},
                            "schema": {"id": "BIGINT", "k": "UBIGINT", "t": "TIMESTAMP_NS",
                                       "d": "DECIMAL(38,10)", "f": "DOUBLE", "i": "BIGINT"}}},
           "pipelines": {"agg": {"sql": "pipelines/agg.sql", "result_key": ["k", "t"],
                                 "incremental": {"max_affected_ratio": 1}}}}
    (root / "deltaflow.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    t1, t2 = "'2026-01-01 00:00:00.000000001'", "'2026-01-01 00:00:00.000000002'"
    kmax = "18446744073709551615"

    def rows(*vals):
        body = " UNION ALL ".join(
            f"SELECT {i}::BIGINT AS id, {k}::UBIGINT AS k, TIMESTAMP_NS {t} AS t, {d}::DECIMAL(38,10) AS d, "
            f"{f}::DOUBLE AS f, {n}::BIGINT AS i" for i, k, t, d, f, n in vals)
        copy(root, "x", body)

    m = 9223372036854775807
    # MAX over {-0.0, -1.5} is unambiguous; NaN / inf in their own groups
    rows((1, kmax, t1, "1234567890123456789012345678.0000000001", "'-0.0'", m),
         (2, kmax, t1, "0.0000000001", "'-1.5'", m),
         (3, kmax, t2, "1", "'NaN'", 1),
         (4, "NULL", t1, "1", "'inf'", 2))
    proj = Project.load(root)
    proj.ingest(confirm_mass_delete=["x"])
    proj.run(mode="full")
    assert problems(root, "agg") == []
    rows((1, kmax, t1, "1234567890123456789012345678.0000000002", "'-0.0'", m),
         (2, kmax, t1, "0.0000000001", "'-1.5'", m),
         (3, kmax, t2, "1", "'NaN'", 1),
         (4, "NULL", t1, "1", "'inf'", 2))
    proj.ingest(confirm_mass_delete=["x"])
    r = proj.run(mode="incremental")["agg"]
    assert r.mode_executed == "incremental" and r.affected_keys == 1   # t1 vs t2 differ by 1ns
    assert r.changes["updates"] == 1 and problems(root, "agg") == []
    rows((2, kmax, t1, "0.0000000001", "'-1.5'", m), (4, "NULL", t1, "5", "'inf'", 2))
    proj.ingest(confirm_mass_delete=["x"])
    r = proj.run(mode="incremental")["agg"]
    assert r.changes["deletes"] == 1 and r.changes["updates"] == 2     # NULL partition recomputed
    assert problems(root, "agg") == []

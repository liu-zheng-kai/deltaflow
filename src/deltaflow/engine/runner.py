"""Incremental Join Engine, Result Diff, commit and sinks (ARCHITECTURE.md §12-§14).

One run of pipeline P (consumer name = pipeline name):

  decide   incremental | full (+ reasons), a = last committed input snapshot, b = target
  inputs   incremental: AK = Impact(a, b); D'(T) = downward closure of AK on snapshot b,
           built from the Relationship Index (pruned, ledgered); full: every table at b
  execute  the *unchanged* business SQL in a sandbox connection (external access disabled,
           configuration locked) over tables named like the config tables; incremental
           output is restricted to partitions in AK (pi is a direct output column)
  diff     R_new vs R_old(AK) on result_key (null-safe) -> I / U(B,A) / D / no change
  commit   result segment + change log, then one consumer commit (put_if_absent) that
           carries result version and input progress together; then sinks (idempotent)

Result storage encodes HUGEINT/UHUGEINT (e.g. SUM(BIGINT)) as DECIMAL(38,0) and decodes on
read: Parquet has no 128-bit integer and DuckDB would write DOUBLE. Values outside the
DECIMAL(38,0) range make the run fail (never a lossy write). Other output types must be in
types.STORAGE_TYPES.
"""
from __future__ import annotations

import shutil
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import sqlglot
from sqlglot import exp

from ..config import ProjectConfig
from ..connectors.sinks import SinkContext, create_sink
from ..errors import CommitConflict, ConfigError, DataContractError, DeltaFlowError, IncrementalRejected
from ..errors import ConsumerBehindRetention
from ..graph import index_specs
from ..impact import ImpactResolver
from ..index.relationship import ScanLedger, merged_sql, read_index
from ..sql import analyze_pipeline
from ..state.store import StateStore, sql_str
from ..types import PRUNABLE_TYPES, is_storage_type
from ..types import quote_ident as q

RESULT_ENCODE = {"HUGEINT": "DECIMAL(38,0)", "UHUGEINT": "DECIMAL(38,0)"}
REFUSED = {"EXTERNAL_TABLE_FUNCTION"}  # never executed, not even as a full refresh


@dataclass
class RunResult:
    pipeline: str
    mode_requested: str
    mode_executed: str          # incremental | full | none
    reasons: list[str]
    committed: bool
    commit_id: int | None
    from_snapshot: int
    to_snapshot: int
    affected_keys: int | None = None
    changes: dict = field(default_factory=dict)
    row_count: int | None = None
    table_scans: list[str] = field(default_factory=list)
    scan: dict = field(default_factory=dict)
    durations: dict = field(default_factory=dict)
    input_rows: dict = field(default_factory=dict)
    sinks: list[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def _signature(result: dict) -> list[tuple[str, str]]:
    """Ordered (column, type) list of a committed result. Commit JSON is key-sorted, so the
    order comes from ``columns``, never from the ``types`` mapping."""
    return [(c, result["types"][c]) for c in result["columns"]]


def _eq(a: str, b: str, cols: list[str]) -> str:
    return " AND ".join(f"{a}.{q(c)} IS NOT DISTINCT FROM {b}.{q(c)}" for c in cols) or "TRUE"


class PipelineRunner:
    def __init__(self, config: ProjectConfig, store: StateStore, pipeline: str):
        self.config, self.store = config, store
        self.p = config.pipelines[pipeline]
        self.name = pipeline
        self.model = analyze_pipeline(config, pipeline)
        self.sql = self.p.sql.strip().rstrip(";").strip()
        self.pouts = [x["output"] for x in self.model.partition_key]
        self.pcols = [x["column"].split(".", 1)[1] for x in self.model.partition_key]
        self.ptypes = [x["type"] for x in self.model.partition_key]

    # -- connections ------------------------------------------------------------------
    def _con(self, tmp: Path) -> duckdb.DuckDBPyConnection:
        con = duckdb.connect()
        duck = self.config.engine.get("duckdb") or {}
        if duck.get("threads"):
            con.execute(f"SET threads = {int(duck['threads'])}")
        if duck.get("memory_limit"):
            con.execute(f"SET memory_limit = {sql_str(duck['memory_limit'])}")
        tmp.mkdir(parents=True, exist_ok=True)
        con.execute(f"SET temp_directory = {sql_str(str(tmp / 'spill'))}")
        self._tmpdir = tmp
        return con

    def _used_tables(self) -> list[str]:
        tree = sqlglot.parse_one(self.sql, read="duckdb")
        return sorted({t.name for t in tree.find_all(exp.Table) if t.name in self.config.tables})

    # -- driver -----------------------------------------------------------------------
    def run(self, mode: str = "incremental", strict: bool = False, to_snapshot: int | None = None,
            dry_run: bool = False) -> RunResult:
        if mode not in ("incremental", "full"):
            raise ConfigError(f"mode must be 'incremental' or 'full', not {mode!r}")
        refused = [r for r in self.model.reasons if r.code in REFUSED]
        if refused:
            raise ConfigError(f"pipeline {self.name}: SQL reads external data and is never executed: "
                              f"{[r.detail for r in refused]}")
        if self.store.lock_held() and not dry_run:
            raise CommitConflict("maintenance lock is held; run refused")
        latest = self.store.latest_id()
        b = latest if to_snapshot is None else to_snapshot
        if not 0 <= b <= latest:
            raise DeltaFlowError(f"snapshot {b} does not exist (latest is {latest})")
        self.store.manifest(b)
        prev = self.store.consumer_progress(self.name)
        pp = (prev or {}).get("payload") or {}
        a = prev["input_snapshot"] if prev else 0
        if b < a:
            raise DeltaFlowError(f"pipeline {self.name}: already at snapshot {a}; cannot refresh to {b}")
        reasons: list[str] = []
        execute = mode
        if mode == "incremental":
            if not self.model.incremental_safe:
                codes = [r.code for r in self.model.reasons] or ["NO_VALID_ANCHOR"]
                if strict or self.p.fallback == "error":
                    raise IncrementalRejected(f"pipeline {self.name} is not incremental-safe: {codes}")
                reasons += [f"UNSAFE_SQL:{c}" for c in codes]
            elif prev is None or not pp.get("result"):
                reasons.append("NO_BASELINE")
            elif pp.get("plan_fingerprint") != self.model.fingerprint:
                reasons.append("PLAN_CHANGED")
            else:
                try:
                    self.store.manifest(a)
                except ConsumerBehindRetention:
                    reasons.append("CONSUMER_BEHIND_RETENTION")
            if reasons:
                execute = "full"
            elif a == b:
                res = RunResult(self.name, mode, "none", ["NO_NEW_SNAPSHOT"], False,
                                prev["commit_id"], a, b, 0, {}, pp["result"].get("row_count"))
                if not dry_run:
                    res.sinks = deliver_sinks(self.config, self.store, self.name)  # catch up failed deliveries
                return res
        run_id = uuid.uuid4().hex
        tmp = self.config.root / self.config.engine.get("temp_dir", ".deltaflow/tmp") / f"run-{run_id}"
        try:
            return self._execute(mode, execute, reasons, prev, a, b, run_id, tmp, dry_run)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def _execute(self, mode_req: str, execute: str, reasons: list[str], prev: dict | None, a: int, b: int,
                 run_id: str, tmp: Path, dry_run: bool) -> RunResult:
        pp = (prev or {}).get("payload") or {}
        res = RunResult(self.name, mode_req, execute, reasons, False, None, a, b)
        ledger = ScanLedger()
        t0 = time.perf_counter()
        con = self._con(tmp)
        try:
            inputs: dict[str, Any] = {}
            rz = None
            if execute == "incremental":
                rz = ImpactResolver(self.config, self.store, self.model, index_specs(self.config))
                imp = rz.resolve(a, b, con=con, ledger=ledger, materialize_keys=False)
                res.affected_keys = rz._count(con, imp.key_rel)
                res.durations["impact"] = time.perf_counter() - t0
                anchor_rows = self.store.manifest(b)["tables"].get(rz.g.table(rz.g.anchor), {}).get("row_count", 0)
                ratio = self.p.max_affected_ratio
                if ratio < 1 and res.affected_keys > ratio * max(anchor_rows, 1):
                    reasons.append(f"COST_FALLBACK:{res.affected_keys}/{anchor_rows}>{ratio}")
                    res.mode_executed = execute = "full"
                else:
                    t1 = time.perf_counter()
                    inputs = self._closure(con, rz, imp, b, ledger)
                    res.table_scans = imp.table_scans
                    res.input_rows = {t: rz._count(con, r) for t, r in inputs.items()}
                    res.durations["closure"] = time.perf_counter() - t1
            if execute == "full":
                man = self.store.manifest(b)
                for t in self._used_tables():
                    tc = self.config.tables[t]
                    inputs[t] = self.store.table_sql(man, tc, "alive")
                    for s in (man["tables"].get(t) or {}).get("segments", []):
                        ledger.add(f"full_scan:{t}", s["path"], 0, 0, s["bytes"], s["bytes"])
            t1 = time.perf_counter()
            arrow, types, storage_types = self._sandbox(con, inputs)
            res.durations["query"] = time.perf_counter() - t1
            if execute == "incremental" and _signature(pp["result"]) != list(types.items()):
                reasons.append("SCHEMA_MISMATCH")
                return self._execute(mode_req, "full", reasons, prev, a, b, run_id, tmp, dry_run)
            cols = list(types)
            t1 = time.perf_counter()
            con.register("__arrow_new", arrow)
            dec = ", ".join(f"CAST({q(c)} AS {types[c]}) AS {q(c)}" for c in cols)
            tmpf = rz._tmp if rz else self._tmp
            rn = tmpf(con, f"SELECT {dec} FROM __arrow_new")
            con.unregister("__arrow_new")
            if execute == "incremental":
                keep = _eq("r", "k", []) if not self.pouts else " AND ".join(
                    f"r.{q(o)} IS NOT DISTINCT FROM k.{q(c)}" for o, c in zip(self.pouts, self.pcols))
                rn = tmpf(con, f"SELECT r.* FROM {rn} r WHERE EXISTS (SELECT 1 FROM {imp.key_rel} k WHERE {keep})")
            self._check_unique(con, rn)
            same_schema = bool(pp.get("result")) and _signature(pp["result"]) == list(types.items())
            ro = self._old_result(con, pp, types, ledger, tmpf,
                                  imp.key_rel if execute == "incremental" else None) if same_schema else None
            res.changes, chg = self._diff(con, rn, ro, cols, tmpf)
            res.changes["reset"] = not same_schema
            res.durations["diff"] = time.perf_counter() - t1
            prev_rows = pp["result"].get("row_count", 0) if same_schema else 0
            res.row_count = (self._count(con, rn) if execute == "full" else
                             prev_rows + res.changes["inserts"] - res.changes["deletes"])
            res.scan = ledger.summary()
            if dry_run:
                return res
            t1 = time.perf_counter()
            cid = (prev["commit_id"] if prev else 0) + 1
            enc = ", ".join(f"CAST({q(c)} AS {storage_types[c]}) AS {q(c)}" if storage_types[c] != types[c]
                            else q(c) for c in cols)
            order = ", ".join(q(c) for c in (self.pouts or self.p.result_key))
            segments = list(pp["result"]["segments"]) if same_schema and execute == "incremental" else []
            if execute == "full":
                sql = f"SELECT {enc}, CAST({cid} AS BIGINT) AS __seq, 'U' AS __op FROM {rn} ORDER BY {order}"
                kind = "base"
            else:
                sql = (f"SELECT {enc}, CAST({cid} AS BIGINT) AS __seq, CASE WHEN __op = 'D' THEN 'D' ELSE 'U' END "
                       f"AS __op FROM {chg} WHERE __image = 'A' OR __op = 'D' ORDER BY {order}")
                kind = "delta"
            n_seg = self._count(con, f"({sql})")
            if n_seg or execute == "full":
                path = f"results/{self.name}/seg-{cid:010d}-{uuid.uuid4().hex}.parquet"
                segments.append({"path": path, "seq": cid, "rows": n_seg, "kind": kind,
                                 "bytes": self._write(con, sql, path, tmp)})
            n_chg = sum(res.changes[k] for k in ("inserts", "deletes")) + 2 * res.changes["updates"]
            if n_chg:
                path = f"results/{self.name}/changes-{cid:010d}-{uuid.uuid4().hex}.parquet"
                csql = (f"SELECT {enc}, CAST({cid} AS BIGINT) AS __commit, __op, __image FROM {chg} "
                        f"ORDER BY {order}, __image DESC")
                res.changes["path"] = path
                res.changes["bytes"] = self._write(con, csql, path, tmp)
            res.durations["write"] = time.perf_counter() - t1
            payload = {"pipeline": self.name, "plan_fingerprint": self.model.fingerprint,
                       "mode_requested": mode_req, "mode_executed": execute, "reasons": reasons,
                       "from_snapshot": a, "affected_keys": res.affected_keys, "changes": res.changes,
                       "result": {"columns": cols, "types": types, "storage_types": storage_types,
                                  "result_key": self.p.result_key, "partition_outputs": self.pouts,
                                  "segments": segments, "row_count": res.row_count},
                       "metrics": {"scan": res.scan, "durations": res.durations, "table_scans": res.table_scans}}
            doc = self.store.commit_consumer(self.name, b, run_id,
                                             expected_commit=prev["commit_id"] if prev else 0, payload=payload)
            res.committed, res.commit_id = True, doc["commit_id"]
        except duckdb.Error as e:
            raise DataContractError(f"pipeline {self.name}: query failed: {e}") from None
        finally:
            con.close()
        res.durations["total"] = time.perf_counter() - t0
        res.sinks = deliver_sinks(self.config, self.store, self.name)
        return res

    # -- helpers ----------------------------------------------------------------------
    _n = 0

    def _tmp(self, con, sql: str) -> str:
        PipelineRunner._n += 1
        name = f"__r{PipelineRunner._n}"
        con.execute(f"CREATE TEMP TABLE {name} AS {sql}")
        return name

    @staticmethod
    def _count(con, rel: str) -> int:
        return con.execute(f"SELECT count(*) FROM {rel}").fetchall()[0][0]

    def _write(self, con, sql: str, path: str, tmp: Path) -> int:
        f = tmp / f"{uuid.uuid4().hex}.parquet"
        rg = int((self.config.state.get("compaction") or {}).get("row_group_rows", 16384))
        con.execute(f"COPY ({sql}) TO {sql_str(str(f))} (FORMAT PARQUET, ROW_GROUP_SIZE {rg})")
        data = f.read_bytes()
        f.unlink()
        self.store.storage.write_new(path, data)
        return len(data)

    def _closure(self, con, rz: ImpactResolver, imp, b: int, ledger: ScanLedger) -> dict[str, str]:
        """D'(T) on snapshot b: all rows reachable from the AK anchor rows by the join tree
        (residual filters ignored, complete child sets for aggregates, union over aliases)."""
        g = rz.g
        carry = {}
        for s in rz.specs.values():
            carry.setdefault(s.table, list(s.columns))
        s_rel: dict[str, str | None] = {}
        at = g.table(g.anchor)
        s_rel[g.anchor] = rz._lookup(con, ledger, imp, b, at, g.partition_columns, g.partition_columns,
                                     imp.key_rel, carry[at], f"closure:{g.anchor}", nullsafe=True)
        for x in sorted(g.toward, key=lambda z: g.depth[z]):
            v, x_cols, v_cols = g.toward[x]
            if s_rel.get(v) is None:
                s_rel[x] = None
                continue
            nn = " AND ".join(f"{q(c)} IS NOT NULL" for c in v_cols)
            vals = rz._tmp(con, f"SELECT DISTINCT {', '.join(q(c) for c in v_cols)} FROM {s_rel[v]} WHERE {nn}")
            s_rel[x] = rz._lookup(con, ledger, imp, b, g.table(x), x_cols, v_cols, vals, carry[g.table(x)],
                                  f"closure:{v}->{x}")
        out = {}
        for t in sorted({n.table for n in g.nodes.values()}):
            schema = self.config.tables[t].schema
            cols = carry[t]
            rels = [s_rel[x] for x in g.aliases_of(t) if s_rel.get(x)]
            casts = ", ".join(f"CAST({q(c)} AS {schema[c]}) AS {q(c)}" for c in cols)
            if rels:
                union = " UNION ALL ".join(f"SELECT {', '.join(q(c) for c in cols)} FROM {r}" for r in rels)
                out[t] = rz._tmp(con, f"SELECT DISTINCT {casts} FROM ({union}) __u")
            else:
                out[t] = rz._tmp(con, f"SELECT {casts} FROM (SELECT " + ", ".join(
                    f"CAST(NULL AS {schema[c]}) AS {q(c)}" for c in cols) + ") __e WHERE FALSE")
        return out

    def _sandbox(self, work, inputs: dict[str, Any]):
        """Run the unchanged business SQL with external access disabled and config locked."""
        sb = self._con(self._tmpdir)
        try:
            for t, src in inputs.items():
                schema = self.config.tables[t].schema
                if src.startswith("__"):  # temp table in the work connection -> Arrow
                    sb.register("__in", work.sql(f"SELECT * FROM {src}").to_arrow_table())
                    cols = [r[0] for r in work.execute(f"DESCRIBE {src}").fetchall()]
                    sel = ", ".join(f"CAST({q(c)} AS {schema[c]}) AS {q(c)}" for c in cols)
                    sb.execute(f"CREATE TABLE {q(t)} AS SELECT {sel} FROM __in")
                    sb.unregister("__in")
                else:
                    sb.execute(f"CREATE TABLE {q(t)} AS {src}")
            sb.execute("SET enable_external_access = false")
            sb.execute("SET lock_configuration = true")
            desc = sb.execute(f"DESCRIBE SELECT * FROM ({self.sql}) __q").fetchall()
            types = {r[0]: r[1] for r in desc}
            storage_types = {}
            for c, ty in types.items():
                if c.startswith("__"):
                    raise DataContractError(f"pipeline {self.name}: output column {c!r} uses the reserved '__' prefix")
                if ty in RESULT_ENCODE:
                    storage_types[c] = RESULT_ENCODE[ty]
                elif is_storage_type(ty):
                    storage_types[c] = ty
                else:
                    raise DataContractError(f"pipeline {self.name}: RESULT_TYPE_UNSUPPORTED: column {c} has "
                                            f"type {ty} without a verified exact Parquet roundtrip")
            enc = ", ".join(f"CAST({q(c)} AS {storage_types[c]}) AS {q(c)}" if storage_types[c] != types[c]
                            else q(c) for c in types)
            arrow = sb.sql(f"SELECT {enc} FROM ({self.sql}) __q").to_arrow_table()
            # Arrow carries the storage types; decoding back to ``types`` happens in the work connection
            return arrow, types, storage_types
        finally:
            sb.close()

    def _check_unique(self, con, rn: str) -> None:
        rk = ", ".join(q(c) for c in self.p.result_key)
        dup = con.execute(f"SELECT {rk}, count(*) FROM {rn} GROUP BY ALL HAVING count(*) > 1 LIMIT 5").fetchall()
        if dup:
            raise DataContractError(f"pipeline {self.name}: DUPLICATE_RESULT_KEY {self.p.result_key}: {dup}")

    def _old_result(self, con, pp: dict, types: dict, ledger: ScanLedger, tmpf, key_rel: str | None) -> str:
        r = pp["result"]
        cols, st = r["columns"], r["storage_types"]
        segs = r["segments"]
        dec = ", ".join(f"CAST({q(c)} AS {types[c]}) AS {q(c)}" for c in cols)
        if not segs:
            return tmpf(con, f"SELECT {', '.join(f'CAST(NULL AS {types[c]}) AS {q(c)}' for c in cols)} WHERE FALSE")
        pouts = r.get("partition_outputs") or []
        if key_rel is not None and pouts:
            prune = {}
            for o, c, ty in zip(self.pouts, self.pcols, self.ptypes):
                if ty in PRUNABLE_TYPES and st.get(o) == ty:
                    pv = [x[0] for x in con.execute(f"SELECT DISTINCT {q(c)} FROM {key_rel} ORDER BY 1").fetchall()]
                    if None not in pv:
                        prune[o] = pv
            arrow = read_index(self.store.storage, segs, pouts, cols, prune, ledger, f"result:{self.name}")
            if arrow is None:
                return tmpf(con, f"SELECT {', '.join(f'CAST(NULL AS {types[c]}) AS {q(c)}' for c in cols)} WHERE FALSE")
            con.register("__old_raw", arrow)
            raw = tmpf(con, "SELECT * FROM __old_raw")
            con.unregister("__old_raw")
            keep = " AND ".join(f"m.{q(o)} IS NOT DISTINCT FROM k.{q(c)}" for o, c in zip(self.pouts, self.pcols))
            return tmpf(con, f"SELECT {dec} FROM ({merged_sql(raw, pouts, self.p.result_key, cols)}) m "
                             f"WHERE EXISTS (SELECT 1 FROM {key_rel} k WHERE {keep})")
        files = ", ".join(sql_str(self.store._local(s["path"])) for s in segs)
        for s in segs:
            ledger.add(f"result_full:{self.name}", s["path"], 0, 0, s["bytes"], s["bytes"])
        raw = f"(SELECT * FROM read_parquet([{files}]))"
        return tmpf(con, f"SELECT {dec} FROM ({merged_sql(raw, pouts, self.p.result_key, cols)}) m")

    def _diff(self, con, rn: str, ro: str | None, cols: list[str], tmpf) -> tuple[dict, str]:
        sel = ", ".join(f"x.{q(c)}" for c in cols)
        rk = self.p.result_key
        if ro is None:  # no comparable previous result: everything is an insert (reset)
            chg = tmpf(con, f"SELECT {sel}, 'I' AS __op, 'A' AS __image FROM {rn} x")
            n = self._count(con, chg)
            return {"inserts": n, "updates": 0, "deletes": 0, "no_change": 0}, chg
        chg = tmpf(con, f"""
            SELECT {sel}, 'I' AS __op, 'A' AS __image FROM {rn} x
              WHERE NOT EXISTS (SELECT 1 FROM {ro} y WHERE {_eq('x', 'y', rk)})
            UNION ALL
            SELECT {sel}, 'D', 'B' FROM {ro} x
              WHERE NOT EXISTS (SELECT 1 FROM {rn} y WHERE {_eq('x', 'y', rk)})
            UNION ALL
            SELECT {sel}, 'U', 'B' FROM {ro} x
              WHERE EXISTS (SELECT 1 FROM {rn} y WHERE {_eq('x', 'y', rk)})
                AND NOT EXISTS (SELECT 1 FROM {rn} y WHERE {_eq('x', 'y', cols)})
            UNION ALL
            SELECT {sel}, 'U', 'A' FROM {rn} x
              WHERE EXISTS (SELECT 1 FROM {ro} y WHERE {_eq('x', 'y', rk)})
                AND NOT EXISTS (SELECT 1 FROM {ro} y WHERE {_eq('x', 'y', cols)})""")
        counts = dict(con.execute(f"SELECT __op || __image, count(*) FROM {chg} GROUP BY 1").fetchall())
        ins, dels, upd = counts.get("IA", 0), counts.get("DB", 0), counts.get("UA", 0)
        if upd != counts.get("UB", 0):
            raise DeltaFlowError("internal error: unpaired update images in result diff")
        total = self._count(con, rn)
        return {"inserts": ins, "updates": upd, "deletes": dels, "no_change": total - ins - upd}, chg


# -- result reading / verification / sinks ---------------------------------------------------
def result_sql(store: StateStore, payload: dict) -> str:
    """Current result of a committed pipeline (decoded to the logical types)."""
    r = payload["result"]
    cols, types = r["columns"], r["types"]
    dec = ", ".join(f"CAST({q(c)} AS {types[c]}) AS {q(c)}" for c in cols)
    if not r["segments"]:
        return f"SELECT {', '.join(f'CAST(NULL AS {types[c]}) AS {q(c)}' for c in cols)} WHERE FALSE"
    files = ", ".join(sql_str(store._local(s["path"])) for s in r["segments"])
    raw = f"(SELECT * FROM read_parquet([{files}]))"
    return f"SELECT {dec} FROM ({merged_sql(raw, r.get('partition_outputs') or [], r['result_key'], cols)}) m"


def deliver_sinks(config: ProjectConfig, store: StateStore, pipeline: str) -> list[dict]:
    """At-least-once delivery with idempotent file names; failures never roll back a commit."""
    out = []
    prog = store.consumer_progress(pipeline)
    if prog is None:
        return out
    for i, s in enumerate(config.pipelines[pipeline].sinks):
        target = (config.root / s["path"]).resolve()
        rep = {"sink": i, "type": s["type"], "path": s["path"], "delivered": [], "error": None}
        try:
            if not target.is_relative_to(config.root.resolve()):
                raise ConfigError(f"sink path escapes the project: {target}")
            target.mkdir(parents=True, exist_ok=True)
            # Sink SPI (connectors.sinks): idempotent, conflict = error
            rep["delivered"] = create_sink(s, target).deliver(SinkContext(store, pipeline, prog))
        except Exception as e:  # noqa: BLE001 - reported, retried by the next run
            rep["error"] = f"{type(e).__name__}: {e}"
        out.append(rep)
    return out


def verify_result(config: ProjectConfig, store: StateStore, pipeline: str) -> list[str]:
    """Committed result == business SQL on the full input snapshot (multiset, null-safe)."""
    prog = store.consumer_progress(pipeline)
    if prog is None:
        return [f"pipeline {pipeline}: no commit"]
    runner = PipelineRunner(config, store, pipeline)
    man = store.manifest(prog["input_snapshot"])
    tmp = config.root / config.engine.get("temp_dir", ".deltaflow/tmp") / f"verify-{uuid.uuid4().hex}"
    con = runner._con(tmp)
    try:
        inputs = {t: store.table_sql(man, config.tables[t], "alive") for t in runner._used_tables()}
        arrow, types, _ = runner._sandbox(con, inputs)
        stored_sig = _signature(prog["payload"]["result"])
        if list(types.items()) != stored_sig:
            return [f"pipeline {pipeline}: result schema {stored_sig} != {list(types.items())}"]
        con.register("__full", arrow)
        dec = ", ".join(f"CAST({q(c)} AS {types[c]}) AS {q(c)}" for c in types)
        full = f"SELECT {dec} FROM __full"
        stored = result_sql(store, prog["payload"])
        got_sig = [(r[0], r[1]) for r in con.execute(f"DESCRIBE {stored}").fetchall()]
        if got_sig != stored_sig:
            return [f"pipeline {pipeline}: stored result reads back as {got_sig}, commit says {stored_sig}"]
        n = con.execute(f"SELECT count(*) FROM ((({full}) EXCEPT ALL ({stored})) UNION ALL "
                        f"(({stored}) EXCEPT ALL ({full})))").fetchall()[0][0]
        return [f"pipeline {pipeline}: {n} rows differ from a full recomputation"] if n else []
    finally:
        con.close()
        shutil.rmtree(tmp, ignore_errors=True)

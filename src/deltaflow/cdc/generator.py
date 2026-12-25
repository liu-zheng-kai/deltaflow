"""CDC Generator / ingest (ARCHITECTURE.md §7).

One ingest = one attempt per table against the latest snapshot P, producing at most
one new snapshot P+1 (net change per key). On a publish conflict the whole attempt is
recomputed against the new latest snapshot (state comparison makes this idempotent).

Per-key classes (``cls.__class``):
  I insert, U update, D delete (CDC + tombstone), T tombstone only (no net change),
  N no change, S stale (ignored / error), C conflict (error).
"""
from __future__ import annotations

import copy
import shutil
import uuid
from pathlib import Path
from typing import Any

import duckdb

from ..config import ProjectConfig, TableConfig
from ..connectors import FileSource
from ..errors import CommitConflict, ConfigError, DataContractError
from ..graph import index_specs as graph_index_specs
from ..state.store import FORMAT_VERSION, StateStore, now_iso, sql_str
from ..storage import LocalStorageProvider
from ..types import quote_ident as q


def _lit(v: Any) -> str:
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    return sql_str(str(v))


def _micros(seconds: float) -> int:
    return int(round(seconds * 1_000_000))


class Ingestor:
    def __init__(self, config: ProjectConfig, store: StateStore | None = None,
                 sources: dict[str, Any] | None = None, max_retries: int = 3,
                 index_specs: dict | None = None):
        self.config = config
        self.index_specs = graph_index_specs(config) if index_specs is None else index_specs
        self.store = store or StateStore(LocalStorageProvider(config.state_path))
        self.sources = sources or {}
        self.max_retries = max_retries

    def _source(self, t: TableConfig):
        if t.name in self.sources:
            return self.sources[t.name]
        return FileSource(t, self.config.root) if t.source else None

    # -- driver ---------------------------------------------------------------------
    def run(self, confirm_mass_delete: tuple[str, ...] | list[str] = ()) -> dict:
        confirm = set(confirm_mass_delete)
        unknown = confirm - set(self.config.tables)
        if unknown:
            raise ConfigError(f"--confirm-mass-delete: unknown tables {sorted(unknown)}")
        for attempt in range(1, self.max_retries + 2):
            result = self._attempt(uuid.uuid4().hex, confirm)
            if result is not None:
                result["attempts"] = attempt
                return result
        raise CommitConflict(f"ingest lost the publish race {self.max_retries + 1} times")

    def _attempt(self, run_id: str, confirm: set[str]) -> dict | None:
        if self.store.lock_held():
            raise CommitConflict("maintenance lock is held; ingest refused")
        parent_id = self.store.latest_id()
        parent = self.store.manifest(parent_id)
        snap = parent_id + 1
        tmp = self.config.root / self.config.engine.get("temp_dir", ".deltaflow/tmp") / run_id
        con = duckdb.connect()
        duck = self.config.engine.get("duckdb") or {}
        if duck.get("threads"):
            con.execute(f"SET threads = {int(duck['threads'])}")
        if duck.get("memory_limit"):
            con.execute(f"SET memory_limit = {sql_str(duck['memory_limit'])}")
        tmp.mkdir(parents=True, exist_ok=True)  # spill stays inside the project (removed in finally)
        con.execute(f"SET temp_directory = {sql_str(str(tmp / 'spill'))}")
        tables = copy.deepcopy(parent["tables"])
        for e in tables.values():
            e["cdc"] = None  # a snapshot only references CDC it produced itself
        stats: dict[str, Any] = {}
        changed = False
        missing = [n for n, t in self.config.tables.items() if self._source(t) is None]
        if missing:
            raise ConfigError(f"tables without a source cannot be ingested (no silent skip): {missing}")
        for name in tables:
            if name not in self.config.tables:
                stats[name] = {"carried_over": "table not in config; state unchanged"}
        try:
            for name, t in self.config.tables.items():
                src = self._source(t)
                entry = tables.get(name) or {
                    "schema": dict(t.schema), "primary_key": list(t.primary_key), "segments": [],
                    "cdc": None, "watermark": {"high": None}, "row_count": 0,
                    "batches_since_reconcile": 0, "last_reconcile_snapshot": None, "missing_keys": 0}
                if entry["schema"] != t.schema or entry["primary_key"] != t.primary_key:
                    raise ConfigError(f"table {name}: schema/primary key differs from state "
                                      f"(schema evolution is not supported; rebuild the state)")
                entry["cdc"] = None
                try:
                    st, ch = self._table(con, t, src, entry, parent, snap, tmp, name in confirm)
                except duckdb.Error as e:
                    raise DataContractError(f"table {name}: cannot read/process source: {e}") from None
                tables[name] = entry
                stats[name] = st
                changed |= ch
            if not changed:
                return {"committed": False, "snapshot_id": parent_id, "tables": stats}
            doc = {"format_version": FORMAT_VERSION, "snapshot_id": snap, "parent_id": parent_id,
                   "kind": "ingest", "created_at": now_iso(), "tables": tables}
            if not self.store.commit_snapshot(doc, run_id):
                return None  # lost the race: recompute against the new latest snapshot
            return {"committed": True, "snapshot_id": snap, "tables": stats}
        finally:
            con.close()
            shutil.rmtree(tmp, ignore_errors=True)

    # -- one table -------------------------------------------------------------------
    def _table(self, con, t: TableConfig, src, entry: dict, parent: dict, snap: int,
               tmp: Path, confirmed: bool) -> tuple[dict, bool]:
        cols = list(t.schema)
        pk = t.primary_key
        pks = ", ".join(q(c) for c in pk)
        collist = ", ".join(q(c) for c in cols)

        def pkj(a: str, b: str) -> str:
            return " AND ".join(f"{a}.{q(c)} = {b}.{q(c)}" for c in pk)

        def distinct(a: str, b: str) -> str:
            return "(" + " OR ".join(f"{a}.{q(c)} IS DISTINCT FROM {b}.{q(c)}" for c in cols) + ")"

        def sel(alias: str) -> str:
            return ", ".join(f"{alias}.{q(c)}" for c in cols)

        counter_before = entry["batches_since_reconcile"]
        con.execute(f"CREATE OR REPLACE TEMP TABLE cur AS {self.store.table_sql(parent, t, 'latest')}")
        src_sql = src.relation_sql(con)
        ct, dd = t.change_tracking, t.delete_detection
        st: dict[str, Any] = {"mode": ct["mode"]}
        wm_old = entry["watermark"].get("high")
        wm_new = wm_old
        reconcile = False

        if ct["mode"] == "full_snapshot":
            con.execute(f"CREATE OR REPLACE TEMP TABLE best AS SELECT DISTINCT * FROM ({src_sql}) __s")
            self._check_pk(con, "best", t)
            dup = con.execute(f"SELECT {pks} FROM best GROUP BY {pks} HAVING count(*) > 1 LIMIT 5").fetchall()
            if dup:
                raise DataContractError(f"table {t.name}: conflicting rows for the same key in full snapshot: {dup}")
            p0 = q(pk[0])
            con.execute(f"""CREATE OR REPLACE TEMP TABLE cls AS
                SELECT {', '.join(f'COALESCE(b.{q(c)}, c.{q(c)}) AS {q(c)}' for c in pk)},
                  CASE WHEN b.{p0} IS NULL THEN (CASE WHEN c.__op = 'U' THEN 'D' ELSE 'X' END)
                       WHEN c.__op IS NULL OR c.__op = 'D' THEN 'I'
                       WHEN {distinct('b', 'c')} THEN 'U' ELSE 'N' END AS __class,
                  CASE WHEN b.{p0} IS NULL THEN 'c' ELSE 'b' END AS __tomb,
                  b.{p0} IS NULL AS __recon
                FROM best b FULL OUTER JOIN cur c ON {pkj('b', 'c')}""")
            reconcile = True
        else:
            ts = q(ct["column"])
            ty = t.schema[ct["column"]]
            seq = q(ct["sequence_column"]) if ct.get("sequence_column") else None
            nulls = con.execute(f"SELECT count(*) FROM ({src_sql}) __s WHERE {ts} IS NULL").fetchall()[0][0]
            if nulls:
                raise DataContractError(f"table {t.name}: {nulls} source rows have NULL {ct['column']}")
            vmax = con.execute(f"SELECT CAST(max({ts}) AS VARCHAR) FROM ({src_sql}) __s").fetchall()[0][0]
            upper = None
            if vmax is not None:
                upper = con.execute(
                    f"SELECT CAST(CAST(CAST(? AS {ty}) - INTERVAL '{_micros(ct['safety_lag'])} microseconds' "
                    f"AS {ty}) AS VARCHAR)", [vmax]).fetchall()[0][0]
            if upper is None or (wm_old is not None and not con.execute(
                    f"SELECT CAST(? AS {ty}) > CAST(? AS {ty})", [upper, wm_old]).fetchall()[0][0]):
                upper = wm_old  # watermark never moves backwards
            wm_new = upper
            if upper is None:
                pred = "FALSE"
            else:
                pred = f"{ts} <= CAST({sql_str(upper)} AS {ty})"
                if wm_old is not None:
                    pred += (f" AND {ts} >= CAST(CAST({sql_str(wm_old)} AS {ty}) - "
                             f"INTERVAL '{_micros(ct['lookback'])} microseconds' AS {ty})")
            st["window"] = {"lower_from_watermark": wm_old, "lookback_s": ct["lookback"], "upper": upper}
            con.execute(f"CREATE OR REPLACE TEMP TABLE cand AS SELECT DISTINCT * FROM ({src_sql}) __s WHERE {pred}")
            self._check_pk(con, "cand", t)
            order = f"{ts} DESC" + (f", {seq} DESC NULLS LAST" if seq else "")
            con.execute(f"CREATE OR REPLACE TEMP TABLE ranked AS SELECT *, "
                        f"rank() OVER (PARTITION BY {pks} ORDER BY {order}) AS __rk FROM cand")
            dup = con.execute(f"SELECT {pks} FROM ranked WHERE __rk = 1 GROUP BY {pks} "
                              f"HAVING count(*) > 1 LIMIT 5").fetchall()
            if dup:
                raise DataContractError(f"table {t.name}: same key and version but different content in one "
                                        f"batch (on_conflict=error): {dup}")
            con.execute(f"CREATE OR REPLACE TEMP TABLE best AS SELECT {collist} FROM ranked WHERE __rk = 1")

            newer = f"(b.{ts} > c.{ts})"
            same = f"(b.{ts} = c.{ts})"
            if seq:
                newer = f"({newer} OR (b.{ts} = c.{ts} AND b.{seq} IS NOT NULL AND (c.{seq} IS NULL OR b.{seq} > c.{seq})))"
                same = f"({same} AND b.{seq} IS NOT DISTINCT FROM c.{seq})"
            soft = "FALSE"
            if dd["mode"] == "soft_delete":
                soft = f"COALESCE(b.{q(dd['column'])} IN ({', '.join(_lit(v) for v in dd['deleted_values'])}), FALSE)"
            con.execute(f"""CREATE OR REPLACE TEMP TABLE cls AS
                SELECT {', '.join(f'b.{q(c)}' for c in pk)},
                  CASE WHEN c.__op IS NULL THEN (CASE WHEN {soft} THEN 'T' ELSE 'I' END)
                       WHEN COALESCE({newer}, FALSE) THEN (CASE
                            WHEN {soft} THEN (CASE WHEN c.__op = 'U' THEN 'D' ELSE 'T' END)
                            WHEN c.__op = 'D' THEN 'I'
                            WHEN {distinct('b', 'c')} THEN 'U' ELSE 'N' END)
                       WHEN COALESCE({same}, FALSE) THEN (CASE
                            WHEN c.__op = 'D' OR NOT {distinct('b', 'c')} THEN 'N' ELSE 'C' END)
                       ELSE 'S' END AS __class,
                  'b' AS __tomb, FALSE AS __recon
                FROM best b LEFT JOIN cur c ON {pkj('b', 'c')}""")
            conflicts = con.execute(f"SELECT {pks} FROM cls WHERE __class = 'C' LIMIT 5").fetchall()
            if conflicts:
                raise DataContractError(f"table {t.name}: same version as state but different content "
                                        f"(on_conflict=error): {conflicts}")
            stale = con.execute("SELECT count(*) FROM cls WHERE __class = 'S'").fetchall()[0][0]
            st["stale"] = stale
            if stale and ct["stale_rows"] == "error":
                raise DataContractError(f"table {t.name}: {stale} stale rows (older than state)")

            if dd["mode"] == "full_key_reconcile" and entry["batches_since_reconcile"] + 1 >= dd["every_n_batches"]:
                reconcile = True
                # Key set is read AFTER the increment: deletions = alive-after-increment - keys.
                # Keys seen in the (older) increment are NOT exempt (prevents resurrection).
                con.execute(f"CREATE OR REPLACE TEMP TABLE keys AS {src.keys_sql(con)}")
                self._check_pk(con, "keys", t)
                con.execute(f"""CREATE OR REPLACE TEMP TABLE alive_after AS
                    SELECT {', '.join(f'c.{q(c)}' for c in pk)} FROM cur c
                      ANTI JOIN (SELECT * FROM cls WHERE __class = 'D') d ON {pkj('c', 'd')}
                      WHERE c.__op = 'U'
                    UNION SELECT {pks} FROM cls WHERE __class IN ('I', 'U')""")
                con.execute(f"""CREATE OR REPLACE TEMP TABLE deleted AS
                    SELECT a.* FROM alive_after a ANTI JOIN keys k ON {pkj('a', 'k')}""")
                missing = con.execute(f"SELECT count(*) FROM keys k ANTI JOIN alive_after a ON {pkj('k', 'a')}"
                                      ).fetchall()[0][0]
                st["missing_keys"] = missing
                entry["missing_keys"] = missing
                p0 = q(pk[0])
                con.execute(f"""CREATE OR REPLACE TEMP TABLE cls_r AS
                    SELECT {', '.join(f'COALESCE(x.{q(c)}, d.{q(c)}) AS {q(c)}' for c in pk)},
                      CASE WHEN d.{p0} IS NULL THEN x.__class WHEN x.__class = 'I' THEN 'T' ELSE 'D' END AS __class,
                      CASE WHEN d.{p0} IS NULL THEN x.__tomb WHEN x.__class IN ('I', 'U') THEN 'b' ELSE 'c' END AS __tomb,
                      d.{p0} IS NOT NULL AS __recon
                    FROM cls x FULL OUTER JOIN deleted d ON {pkj('x', 'd')}""")
                con.execute("DROP TABLE cls")
                con.execute("ALTER TABLE cls_r RENAME TO cls")

        counts = dict(con.execute("SELECT __class, count(*) FROM cls GROUP BY 1").fetchall())
        n_i, n_u, n_d, n_t = (counts.get(k, 0) for k in "IUDT")
        if reconcile:
            recon_d = con.execute("SELECT count(*) FROM cls WHERE __recon AND __class = 'D'").fetchall()[0][0]
            alive_before = con.execute("SELECT count(*) FROM cur WHERE __op = 'U'").fetchall()[0][0]
            limit = dd.get("max_delete_ratio", 0.2)
            st["reconcile_deletes"] = recon_d
            if alive_before and recon_d / alive_before > limit and not (confirmed or dd.get("allow_mass_delete")):
                raise DataContractError(
                    f"table {t.name}: reconciliation would delete {recon_d} of {alive_before} rows "
                    f"(> max_delete_ratio {limit}); confirm with --confirm-mass-delete {t.name}")
            entry["batches_since_reconcile"] = 0
            entry["last_reconcile_snapshot"] = snap
        elif dd["mode"] == "full_key_reconcile":
            entry["batches_since_reconcile"] += 1  # persisted: counts as a metadata change below
        st.update(inserts=n_i, updates=n_u, deletes=n_d, tombstones_only=n_t, reconciled=reconcile)

        if n_i + n_u + n_d + n_t:
            seg_sql = f"""SELECT {sel('b')}, CAST({snap} AS BIGINT) AS __seq,
                    CASE WHEN f.__class IN ('I', 'U') THEN 'U' ELSE 'D' END AS __op
                  FROM cls f JOIN best b ON {pkj('f', 'b')}
                  WHERE f.__class IN ('I', 'U') OR (f.__class IN ('D', 'T') AND f.__tomb = 'b')
                UNION ALL
                SELECT {sel('c')}, CAST({snap} AS BIGINT), 'D'
                  FROM cls f JOIN cur c ON {pkj('f', 'c')}
                  WHERE f.__class IN ('D', 'T') AND f.__tomb = 'c'
                ORDER BY {', '.join(q(c) for c in t.cluster_by)}"""
            rows = n_i + n_u + n_d + n_t
            path = f"data/{t.name}/seg-{snap:010d}-{uuid.uuid4().hex}.parquet"
            size = self._write(con, seg_sql, path, tmp)
            entry["segments"].append({"path": path, "seq": snap, "rows": rows, "bytes": size, "kind": "delta"})
        if n_i + n_u + n_d:
            cdc_sql = f"""SELECT {sel('c')}, CAST({snap} AS BIGINT) AS __snapshot, f.__class AS __op, 'B' AS __image
                  FROM cls f JOIN cur c ON {pkj('f', 'c')} WHERE f.__class IN ('U', 'D')
                UNION ALL
                SELECT {sel('b')}, CAST({snap} AS BIGINT), f.__class, 'A'
                  FROM cls f JOIN best b ON {pkj('f', 'b')} WHERE f.__class IN ('I', 'U')
                ORDER BY {pks}, __image DESC"""
            path = f"cdc/{t.name}/cdc-{snap:010d}-{uuid.uuid4().hex}.parquet"
            size = self._write(con, cdc_sql, path, tmp)
            entry["cdc"] = {"path": path, "inserts": n_i, "updates": n_u, "deletes": n_d, "bytes": size}
        entry["row_count"] += n_i - n_d
        entry["watermark"] = {"high": wm_new}
        counter_moved = entry["batches_since_reconcile"] != counter_before
        idx_moved = self._maintain_indexes(con, t, entry, snap, tmp, bool(n_i + n_u + n_d), st)
        return st, bool(n_i + n_u + n_d + n_t) or wm_new != wm_old or counter_moved or idx_moved

    def _maintain_indexes(self, con, t: TableConfig, entry: dict, snap: int, tmp: Path,
                          rows_changed: bool, st: dict) -> bool:
        """Keep every Relationship Index of ``t`` consistent with the table in the same snapshot (§11.2)."""
        specs = {n: s for n, s in self.index_specs.items() if s.table == t.name}
        idx = entry.setdefault("indexes", {})
        moved = False
        for n in list(idx):
            if n not in specs:  # no longer maintained -> must not stay (it would go stale)
                del idx[n]
                moved = True

        def pkj(a: str, b: str) -> str:
            return " AND ".join(f"{a}.{q(c)} = {b}.{q(c)}" for c in t.primary_key)

        for n, s in specs.items():
            d = s.definition()
            key = ", ".join(q(c) for c in s.key)
            if n not in idx or {k: idx[n][k] for k in ("key", "columns")} != d:
                state_sql = self.store.table_sql({"tables": {t.name: entry}}, t, "alive")
                cols = ", ".join(q(c) for c in s.columns)
                sql = (f"SELECT {cols}, CAST({snap} AS BIGINT) AS __seq, 'U' AS __op "
                       f"FROM ({state_sql}) __x ORDER BY {key}")
                kind = "base"
                idx[n] = {**d, "segments": []}
                moved = True
                st.setdefault("index_builds", []).append(n)
            elif rows_changed:
                kd = " OR ".join(f"c.{q(k)} IS DISTINCT FROM b.{q(k)}" for k in s.key)
                pd = " OR ".join(f"c.{q(k)} IS DISTINCT FROM b.{q(k)}" for k in s.columns)
                sql = f"""SELECT {', '.join(f'c.{q(k)}' for k in s.columns)}, CAST({snap} AS BIGINT) AS __seq,
                        'D' AS __op
                      FROM cls f JOIN cur c ON {pkj('f', 'c')} LEFT JOIN best b ON {pkj('f', 'b')}
                      WHERE f.__class = 'D' OR (f.__class = 'U' AND ({kd}))
                    UNION ALL
                    SELECT {', '.join(f'b.{q(k)}' for k in s.columns)}, CAST({snap} AS BIGINT), 'U'
                      FROM cls f JOIN best b ON {pkj('f', 'b')} LEFT JOIN cur c ON {pkj('f', 'c')}
                      WHERE f.__class = 'I' OR (f.__class = 'U' AND ({pd}))
                    ORDER BY {key}"""
                kind = "delta"
            else:
                continue
            rows = con.execute(f"SELECT count(*) FROM ({sql}) __n").fetchall()[0][0]
            if rows:
                path = f"index/{t.name}/{n}/seg-{snap:010d}-{uuid.uuid4().hex}.parquet"
                size = self._write(con, sql, path, tmp)
                idx[n]["segments"].append({"path": path, "seq": snap, "rows": rows, "bytes": size, "kind": kind})
        return moved

    @staticmethod
    def _check_pk(con, rel: str, t: TableConfig) -> None:
        cond = " OR ".join(f"{q(c)} IS NULL" for c in t.primary_key)
        n = con.execute(f"SELECT count(*) FROM {rel} WHERE {cond}").fetchall()[0][0]
        if n:
            raise DataContractError(f"table {t.name}: {n} rows with NULL primary key")

    def _write(self, con, sql: str, rel: str, tmp: Path) -> int:
        tmp.mkdir(parents=True, exist_ok=True)
        f = tmp / f"{uuid.uuid4().hex}.parquet"
        rg = int((self.config.state.get("compaction") or {}).get("row_group_rows", 16384))
        con.execute(f"COPY ({sql}) TO {sql_str(str(f))} (FORMAT PARQUET, ROW_GROUP_SIZE {rg})")
        data = f.read_bytes()
        f.unlink()
        self.store.storage.write_new(rel, data)
        return len(data)

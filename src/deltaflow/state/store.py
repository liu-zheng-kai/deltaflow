"""Shared State Manager (ARCHITECTURE.md §6).

* Snapshot manifests ``manifests/snap-NNNNNNNNNN.json`` are immutable and published
  with ``put_if_absent``; snapshot 0 is the implicit empty state.
* Table data are immutable Parquet segments (business columns + ``__seq`` + ``__op``);
  the version of a table at snapshot s is the latest row per primary key among the
  segments listed by manifest s, tombstones (``__op='D'``) removed.
* Each snapshot has at most one CDC file per table (net change vs. its parent).
* Consumers record progress in immutable ``consumers/<name>/commit-K.json`` files.
* Expiry/GC run only offline under ``_MAINTENANCE.lock`` (§6.8).
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from datetime import datetime, timezone
from typing import Any

from ..config import IDENT, TableConfig
from ..errors import CommitConflict, ConfigError, ConsumerBehindRetention, DeltaFlowError
from ..types import quote_ident as q

FORMAT_VERSION = 1
LOCK_PATH = "_MAINTENANCE.lock"
_SNAP_RE = re.compile(r"^manifests/snap-(\d{10})\.json$")
_COMMIT_RE = re.compile(r"^consumers/([a-z_][a-z0-9_]*)/commit-(\d{10})\.json$")
EMPTY_MANIFEST: dict[str, Any] = {"format_version": FORMAT_VERSION, "snapshot_id": 0, "parent_id": None,
                                  "kind": "empty", "tables": {}}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _body(doc: dict) -> str:
    return json.dumps({k: v for k, v in doc.items() if k != "checksum"}, sort_keys=True, separators=(",", ":"))


def seal(doc: dict) -> bytes:
    d = dict(doc)
    d["checksum"] = "sha256:" + hashlib.sha256(_body(d).encode()).hexdigest()
    return json.dumps(d, sort_keys=True, indent=1).encode()


def unseal(data: bytes, where: str) -> dict:
    try:
        doc = json.loads(data)
    except ValueError:
        raise DeltaFlowError(f"corrupt metadata file {where}") from None
    if not isinstance(doc, dict) or doc.get("checksum") != "sha256:" + hashlib.sha256(_body(doc).encode()).hexdigest():
        raise DeltaFlowError(f"checksum mismatch in metadata file {where}")
    return doc


def sql_str(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def snap_path(n: int) -> str:
    return f"manifests/snap-{n:010d}.json"


def commit_path(consumer: str, k: int) -> str:
    return f"consumers/{consumer}/commit-{k:010d}.json"


class StateStore:
    def __init__(self, storage):
        self.storage = storage
        self._cache: dict[int, dict] = {}

    # -- publishing ------------------------------------------------------------
    def lock_held(self) -> bool:
        return self.storage.exists(LOCK_PATH)

    def publish(self, path: str, doc: dict, run_id: str) -> bool:
        """put_if_absent with idempotent outcome check (§6.4). True = our document is published."""
        if self.lock_held():
            raise CommitConflict("maintenance lock is held; publishing is refused")
        data = seal({**doc, "writer_run_id": run_id})
        try:
            ok = self.storage.put_if_absent(path, data)
        except Exception:
            if self._is_mine(path, data):  # link happened, later step failed
                return True
            raise
        return ok or self._is_mine(path, data)

    def _is_mine(self, path: str, data: bytes) -> bool:
        try:
            return self.storage.exists(path) and self.storage.read_bytes(path) == data
        except OSError:
            return False

    # -- snapshots ---------------------------------------------------------------
    def snapshot_ids(self) -> list[int]:
        return sorted(int(m.group(1)) for f in self.storage.list("manifests") if (m := _SNAP_RE.match(f.path)))

    def latest_id(self) -> int:
        ids = self.snapshot_ids()
        return ids[-1] if ids else 0

    def manifest(self, n: int) -> dict:
        if n == 0:
            return EMPTY_MANIFEST
        if n in self._cache:
            return self._cache[n]
        path = snap_path(n)
        if not self.storage.exists(path):
            raise ConsumerBehindRetention(f"snapshot {n} is not available (expired or not yet created)")
        doc = unseal(self.storage.read_bytes(path), path)
        self._cache[n] = doc
        return doc

    def commit_snapshot(self, doc: dict, run_id: str) -> bool:
        return self.publish(snap_path(doc["snapshot_id"]), doc, run_id)

    # -- reading tables ------------------------------------------------------------
    def _local(self, path: str) -> str:
        lp = self.storage.local_path(path)
        if lp is None:
            raise DeltaFlowError("storage provider does not expose local paths")
        return lp

    def table_sql(self, manifest: dict, table: TableConfig, mode: str = "alive") -> str:
        """SQL for table at a snapshot. mode: alive | latest (with tombstones, __seq/__op) | all."""
        entry = manifest["tables"].get(table.name)
        if entry is not None and (entry["schema"] != table.schema or entry["primary_key"] != table.primary_key):
            raise ConfigError(f"table {table.name}: schema/primary key differs from state "
                              f"(schema evolution is not supported; rebuild the state)")
        cols = ", ".join(q(c) for c in table.schema)
        segs = entry["segments"] if entry else []
        if segs:
            files = ", ".join(sql_str(self._local(s["path"])) for s in segs)
            base = f"SELECT {cols}, __seq, __op FROM read_parquet([{files}])"
        else:
            typed = ", ".join(f"CAST(NULL AS {t}) AS {q(c)}" for c, t in table.schema.items())
            base = f"SELECT {typed}, CAST(NULL AS BIGINT) AS __seq, CAST(NULL AS VARCHAR) AS __op WHERE FALSE"
        if mode == "all":
            return base
        pk = ", ".join(q(c) for c in table.primary_key)
        latest = (f"SELECT * EXCLUDE (__rn) FROM (SELECT *, row_number() OVER (PARTITION BY {pk} "
                  f"ORDER BY __seq DESC) AS __rn FROM ({base}) __s) __l WHERE __rn = 1")
        if mode == "latest":
            return latest
        if mode != "alive":
            raise ValueError(mode)
        return f"SELECT {cols} FROM ({latest}) __a WHERE __op = 'U'"

    def cdc_paths(self, a: int, b: int, table_name: str) -> list[tuple[str, int]]:
        """(path, bytes) of the CDC files of ``table_name`` in snapshots (a, b]."""
        if not 0 <= a <= b:
            raise ValueError(f"invalid snapshot range ({a}, {b}]")
        self.manifest(a)  # snapshot a itself must still be retained
        out = []
        for s in range(a + 1, b + 1):
            c = self.manifest(s)["tables"].get(table_name, {}).get("cdc")
            if c:
                out.append((c["path"], c.get("bytes", 0)))
        return out

    def net_changes_sql(self, a: int, b: int, table: TableConfig) -> str:
        """Net change of ``table`` over snapshots (a, b] in CDC image format.

        Columns: business columns, ``__op`` (I/U/D), ``__image`` (B/A). Per key the before
        image is the earliest record's B image (state at a), the after image the latest
        record's A image (state at b); keys that end where they started are dropped.
        """
        files = [sql_str(self._local(p)) for p, _ in self.cdc_paths(a, b, table.name)]
        cols = list(table.schema)
        pk = table.primary_key
        if not files:
            typed = ", ".join(f"CAST(NULL AS {t}) AS {q(c)}" for c, t in table.schema.items())
            return f"SELECT {typed}, CAST(NULL AS VARCHAR) AS __op, CAST(NULL AS VARCHAR) AS __image WHERE FALSE"

        def pkj(x: str, y: str) -> str:
            return " AND ".join(f"{x}.{q(c)} = {y}.{q(c)}" for c in pk)

        pks = ", ".join(q(c) for c in pk)
        dist = " OR ".join(f"bef.{q(c)} IS DISTINCT FROM aft.{q(c)}" for c in cols)
        return f"""WITH cdc AS (SELECT {', '.join(q(c) for c in cols)}, __snapshot, __op, __image
                     FROM read_parquet([{', '.join(files)}])),
span AS (SELECT {pks}, min(__snapshot) AS __s0, max(__snapshot) AS __s1 FROM cdc GROUP BY {pks}),
bef AS (SELECT c.* FROM cdc c JOIN span s ON {pkj('c', 's')} AND c.__snapshot = s.__s0 WHERE c.__image = 'B'),
aft AS (SELECT c.* FROM cdc c JOIN span s ON {pkj('c', 's')} AND c.__snapshot = s.__s1 WHERE c.__image = 'A'),
pairs AS (SELECT {', '.join(f's.{q(c)}' for c in pk)},
                 bef.__image IS NOT NULL AS __hb, aft.__image IS NOT NULL AS __ha,
                 (bef.__image IS NOT NULL AND aft.__image IS NOT NULL AND NOT ({dist})) AS __same
          FROM span s LEFT JOIN bef ON {pkj('bef', 's')} LEFT JOIN aft ON {pkj('aft', 's')})
SELECT {', '.join(f'bef.{q(c)}' for c in cols)}, CASE WHEN p.__ha THEN 'U' ELSE 'D' END AS __op, 'B' AS __image
  FROM pairs p JOIN bef ON {pkj('bef', 'p')} WHERE NOT p.__same
UNION ALL
SELECT {', '.join(f'aft.{q(c)}' for c in cols)}, CASE WHEN p.__hb THEN 'U' ELSE 'I' END AS __op, 'A' AS __image
  FROM pairs p JOIN aft ON {pkj('aft', 'p')} WHERE NOT p.__same"""

    # -- consumers (shared state, independent progress) ---------------------------
    def consumer_names(self) -> list[str]:
        return sorted({m.group(1) for f in self.storage.list("consumers") if (m := _COMMIT_RE.match(f.path))})

    def consumer_progress(self, name: str) -> dict | None:
        ks = sorted(int(m.group(2)) for f in self.storage.list(f"consumers/{name}")
                    if (m := _COMMIT_RE.match(f.path)) and m.group(1) == name)
        if not ks:
            return None
        path = commit_path(name, ks[-1])
        return unseal(self.storage.read_bytes(path), path)

    def consumer_commit(self, name: str, k: int) -> dict:
        path = commit_path(name, k)
        return unseal(self.storage.read_bytes(path), path)

    def commit_consumer(self, name: str, input_snapshot: int, run_id: str,
                        expected_commit: int | None = None, payload: dict | None = None) -> dict:
        """Atomically advance consumer ``name`` to ``input_snapshot`` (commit boundary, §14.1)."""
        if not isinstance(name, str) or not IDENT.match(name):
            raise ConfigError(f"invalid consumer name {name!r}")
        cur = self.consumer_progress(name)
        cid = cur["commit_id"] if cur else 0
        prev = cur["input_snapshot"] if cur else 0
        if expected_commit is not None and expected_commit != cid:
            raise CommitConflict(f"consumer {name}: expected commit {expected_commit}, found {cid}")
        if input_snapshot < prev:
            raise DeltaFlowError(f"consumer {name}: progress cannot move backwards ({prev} -> {input_snapshot})")
        if input_snapshot > self.latest_id():
            raise DeltaFlowError(f"consumer {name}: snapshot {input_snapshot} does not exist")
        doc = {"format_version": FORMAT_VERSION, "consumer": name, "commit_id": cid + 1, "parent_commit": cid,
               "input_snapshot": input_snapshot, "previous_input_snapshot": prev,
               "created_at": now_iso(), "payload": payload or {}}
        if not self.publish(commit_path(name, cid + 1), doc, run_id):
            raise CommitConflict(f"consumer {name}: commit {cid + 1} was published concurrently")
        return unseal(self.storage.read_bytes(commit_path(name, cid + 1)), commit_path(name, cid + 1))

    # -- pins (diagnostic) / maintenance --------------------------------------------
    def pin(self, run_id: str, snapshots: list[int], ttl_seconds: float = 3600) -> None:
        doc = {"run_id": run_id, "snapshots": snapshots, "created_at": now_iso(),
               "expires_at": time.time() + ttl_seconds}
        self.storage.write_new(f"pins/{run_id}.json", json.dumps(doc).encode())

    def unpin(self, run_id: str) -> None:
        try:
            self.storage.delete(f"pins/{run_id}.json")
        except FileNotFoundError:
            pass

    def pins(self) -> list[dict]:
        out = []
        for f in self.storage.list("pins"):
            try:
                doc = json.loads(self.storage.read_bytes(f.path))
            except (OSError, ValueError):
                continue
            doc["path"] = f.path
            doc["expired"] = doc.get("expires_at", 0) < time.time()
            out.append(doc)
        return out

    def maintain(self, retention: dict, expire: bool, gc: bool, offline: bool, run_id: str) -> dict:
        if not offline:
            raise ConfigError("online expiry/GC is disabled; stop all DeltaFlow processes and pass --offline")
        if not self.storage.put_if_absent(LOCK_PATH, json.dumps({"run_id": run_id, "at": now_iso()}).encode()):
            raise CommitConflict("maintenance lock already held")
        try:
            active = [p for p in self.pins() if not p["expired"]]
            if active:
                raise CommitConflict(f"active pins present: {[p['run_id'] for p in active]}")
            result: dict[str, Any] = {"expired_snapshots": [], "deleted_files": [], "cutoff": None}
            ids = self.snapshot_ids()
            if expire and ids:
                latest = ids[-1]
                keep = max(int(retention.get("min_snapshots", 20)), 1)  # the latest snapshot is always kept
                cutoff = min(max(latest - keep + 1, 1), latest)
                if retention.get("protect_consumers", True):
                    lag = int(retention.get("max_consumer_lag_snapshots", 1000))
                    for name in self.consumer_names():
                        s = self.consumer_progress(name)["input_snapshot"]
                        if latest - s <= lag:
                            cutoff = min(cutoff, max(s, 1))
                result["cutoff"] = cutoff
                for n in ids:
                    if n < cutoff and n != latest:
                        self.storage.delete(snap_path(n))
                        self._cache.pop(n, None)
                        result["expired_snapshots"].append(n)
            if gc:
                referenced = set()
                for n in self.snapshot_ids():
                    for e in self.manifest(n)["tables"].values():
                        referenced.update(self._entry_paths(e))
                for prefix in ("data", "cdc", "index"):
                    for f in self.storage.list(prefix):
                        if f.path not in referenced:
                            self.storage.delete(f.path)
                            result["deleted_files"].append(f.path)
                for p in self.pins():
                    if p["expired"]:
                        self.storage.delete(p["path"])
            return result
        finally:
            self.storage.delete(LOCK_PATH)

    @staticmethod
    def _entry_paths(e: dict) -> list[str]:
        paths = [s["path"] for s in e["segments"]]
        if e.get("cdc"):
            paths.append(e["cdc"]["path"])
        for ix in (e.get("indexes") or {}).values():
            paths += [s["path"] for s in ix["segments"]]
        return paths

    # -- inspection -----------------------------------------------------------------
    def inspect(self) -> dict:
        ids = self.snapshot_ids()
        latest = ids[-1] if ids else 0
        m = self.manifest(latest)
        tables = {}
        for name, e in m["tables"].items():
            tables[name] = {"row_count": e["row_count"], "segments": len(e["segments"]),
                            "segment_bytes": sum(s["bytes"] for s in e["segments"]),
                            "watermark": e["watermark"].get("high"),
                            "last_reconcile_snapshot": e.get("last_reconcile_snapshot"),
                            "missing_keys": e.get("missing_keys", 0),
                            "indexes": {n: {"key": ix["key"], "segments": len(ix["segments"]),
                                            "bytes": sum(s["bytes"] for s in ix["segments"])}
                                        for n, ix in (e.get("indexes") or {}).items()}}
        consumers = {}
        for name in self.consumer_names():
            p = self.consumer_progress(name)
            consumers[name] = {"commit_id": p["commit_id"], "input_snapshot": p["input_snapshot"],
                               "lag_snapshots": latest - p["input_snapshot"]}
        usage: dict[str, int] = {}
        for f in self.storage.list():
            top = f.path.split("/", 1)[0]
            usage[top] = usage.get(top, 0) + f.size
        return {"latest_snapshot": latest, "retained_snapshots": [ids[0], latest] if ids else [],
                "snapshot_count": len(ids), "tables": tables, "consumers": consumers,
                "pins": [{k: p[k] for k in ("run_id", "snapshots", "expired")} for p in self.pins()],
                "maintenance_lock": self.lock_held(), "storage_bytes": usage}

    def snapshots_info(self) -> list[dict]:
        out = []
        for n in self.snapshot_ids():
            m = self.manifest(n)
            out.append({"snapshot_id": n, "kind": m["kind"], "created_at": m["created_at"],
                        "changes": {t: {k: e["cdc"][k] for k in ("inserts", "updates", "deletes")}
                                    for t, e in m["tables"].items() if e.get("cdc")}})
        return out

    def verify(self) -> list[str]:
        problems = []
        for n in self.snapshot_ids():
            try:
                m = self.manifest(n)
            except DeltaFlowError as e:
                problems.append(str(e))
                continue
            for t, e in m["tables"].items():
                paths = self._entry_paths(e)
                problems +=[f"snapshot {n} table {t}: missing file {p}" for p in paths if not self.storage.exists(p)]
        for name in self.consumer_names():
            for f in self.storage.list(f"consumers/{name}"):
                try:
                    unseal(self.storage.read_bytes(f.path), f.path)
                except DeltaFlowError as e:
                    problems.append(str(e))
        return problems

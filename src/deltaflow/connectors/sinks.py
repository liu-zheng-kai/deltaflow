"""Sink SPI and local Parquet sinks (ARCHITECTURE.md §16.3).

A sink runs *after* the consumer commit (the commit is the source of truth) and must be
idempotent: deliveries are named by commit id, an identical existing delivery is skipped,
a different one is a conflict error. Delivery failures are reported, never roll back the
commit, and are retried by the next run (at-least-once).

Extension: ``register_sink("my_type", factory)`` where ``factory(spec, target) -> Sink``;
the type then becomes valid in ``pipelines.<p>.sinks[].type``.
"""
from __future__ import annotations

import os
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Protocol, runtime_checkable

import duckdb

from ..types import quote_ident as q


def _sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


@dataclass(frozen=True)
class SinkContext:
    store: Any          # StateStore
    pipeline: str
    progress: dict      # committed consumer progress document (commit_id, payload, ...)


@runtime_checkable
class Sink(Protocol):
    def deliver(self, ctx: SinkContext) -> list[str]:
        """Idempotently deliver everything up to ctx.progress; return newly delivered names."""


class ParquetChangesSink:
    """One change-log file per commit: ``changes-<commit_id>.parquet`` (byte copy)."""

    def __init__(self, spec: dict, target: Path):
        self.target = target

    def deliver(self, ctx: SinkContext) -> list[str]:
        out = []
        for k in range(1, ctx.progress["commit_id"] + 1):
            doc = ctx.store.consumer_commit(ctx.pipeline, k)
            ch = (doc.get("payload") or {}).get("changes") or {}
            f = self.target / f"changes-{k:010d}.parquet"
            if ch.get("path") and publish(f, ctx.store.storage.read_bytes(ch["path"])):
                out.append(f.name)
        return out


class ParquetSnapshotSink:
    """Full current result of the latest commit: ``snapshot-<commit_id>.parquet``."""

    def __init__(self, spec: dict, target: Path):
        self.target = target

    def deliver(self, ctx: SinkContext) -> list[str]:
        from ..engine.runner import result_sql  # lazy: engine imports this module
        payload = ctx.progress["payload"]
        f = self.target / f"snapshot-{ctx.progress['commit_id']:010d}.parquet"
        enc = encoded(result_sql(ctx.store, payload), payload)
        con = duckdb.connect()
        try:
            if f.exists():  # Parquet bytes are not canonical: compare content (multiset)
                ff = f"read_parquet({_sql_str(str(f))})"
                n = con.execute(f"SELECT count(*) FROM ((SELECT * FROM {ff} EXCEPT ALL ({enc})) UNION ALL "
                                f"(({enc}) EXCEPT ALL SELECT * FROM {ff}))").fetchall()[0][0]
                if n:
                    raise FileExistsError(f"sink conflict: {f} exists with different content")
                return []
            tmpf = f.with_name(f".{f.name}.{uuid.uuid4().hex}.tmp")
            con.execute(f"COPY ({enc}) TO {_sql_str(str(tmpf))} (FORMAT PARQUET)")
            try:
                return [f.name] if publish(f, tmpf.read_bytes()) else []
            finally:
                tmpf.unlink()
        finally:
            con.close()


_SINKS: dict[str, Callable[[dict, Path], Sink]] = {
    "parquet_changes": ParquetChangesSink,
    "parquet_snapshot": ParquetSnapshotSink,
}


def register_sink(type_name: str, factory: Callable[[dict, Path], Sink]) -> None:
    if type_name in _SINKS:
        raise ValueError(f"sink type {type_name!r} is already registered")
    _SINKS[type_name] = factory


def sink_types() -> list[str]:
    return sorted(_SINKS)


def create_sink(spec: dict, target: Path) -> Sink:
    return _SINKS[spec["type"]](spec, target)


def encoded(sql: str, payload: dict) -> str:
    r = payload["result"]
    enc = ", ".join(f"CAST({q(c)} AS {r['storage_types'][c]}) AS {q(c)}" for c in r["columns"])
    return f"SELECT {enc} FROM ({sql}) __s"


def publish(target: Path, data: bytes) -> bool:
    """Write ``target`` once. True = written now; False = identical file already delivered.
    An existing file with different content is a conflict (raised, never skipped silently)."""
    if target.exists():
        if target.read_bytes() != data:
            raise FileExistsError(f"sink conflict: {target} exists with different content")
        return False
    tmp = target.with_name(f".{target.name}.{uuid.uuid4().hex}.part")
    tmp.write_bytes(data)
    try:
        os.link(tmp, target)  # never overwrites an existing delivery
    except FileExistsError:
        if target.read_bytes() != data:
            raise FileExistsError(f"sink conflict: {target} exists with different content") from None
        return False
    finally:
        tmp.unlink()
    return True

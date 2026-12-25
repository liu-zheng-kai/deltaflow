"""Python SDK entry point (ARCHITECTURE.md §16.4). Phase 3: + ingest/inspect/maintain."""
from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

import duckdb

from .cdc import Ingestor
from .engine import PipelineRunner, RunResult, result_sql, verify_result
from .config import ProjectConfig, load_config
from .graph import index_specs
from .impact import ImpactResolver
from .index import verify_indexes
from .state import StateStore
from .errors import ConfigError, NotImplementedYet
from .sql import QueryModel, analyze_pipeline
from .storage import LocalStorageProvider


class Project:
    def __init__(self, config: ProjectConfig):
        self.config = config

    @classmethod
    def load(cls, path: str | Path = ".") -> "Project":
        return cls(load_config(path))

    @property
    def pipeline_names(self) -> list[str]:
        return list(self.config.pipelines)

    def analyze(self, pipeline: str) -> QueryModel:
        return analyze_pipeline(self.config, pipeline)

    def validate(self, strict: bool = False) -> dict[str, Any]:
        errors: list[str] = []
        warnings: list[str] = []
        pipelines: dict[str, Any] = {}
        for name in self.pipeline_names:
            try:
                m = self.analyze(name)
            except ConfigError as e:
                errors.extend(e.messages)
                continue
            pipelines[name] = {
                "incremental_safe": m.incremental_safe,
                "reasons": [f"{r.code}: {r.detail}" for r in m.reasons],
            }
            warnings.extend(f"pipeline {name}: {w.code}: {w.detail}" for w in m.warnings)
            if not m.incremental_safe and self.config.pipelines[name].fallback == "error":
                warnings.append(f"pipeline {name}: not incremental-safe and fallback=error; "
                                f"incremental runs will be rejected")
        if strict:
            errors.extend(warnings)
            warnings = []
        return {"ok": not errors, "project": self.config.project, "config": str(self.config.path),
                "errors": errors, "warnings": warnings, "pipelines": pipelines}

    def plan(self, pipeline: str | None = None) -> dict[str, Any]:
        names = [pipeline] if pipeline else self.pipeline_names
        return {n: self.analyze(n).to_dict() for n in names}

    def storage(self) -> LocalStorageProvider:
        return LocalStorageProvider(self.config.state_path)

    def store(self) -> StateStore:
        return StateStore(self.storage())

    def ingest(self, confirm_mass_delete: tuple[str, ...] | list[str] = (), sources: dict | None = None,
               store: StateStore | None = None) -> dict[str, Any]:
        return Ingestor(self.config, store=store or self.store(), sources=sources).run(confirm_mass_delete)

    def inspect(self, what: str | None = None, verify: bool = False) -> dict[str, Any]:
        st = self.store()
        if what == "snapshots":
            out: dict[str, Any] = {"snapshots": st.snapshots_info()}
        elif what == "consumers":
            out = {"consumers": st.inspect()["consumers"]}
        elif what == "storage":
            out = {"storage_bytes": st.inspect()["storage_bytes"]}
        elif what == "pipelines":
            out = {"pipelines": self.pipelines_info()}
        else:
            out = st.inspect()
        if verify:
            out["problems"] = st.verify()
        return out

    def index_specs(self) -> dict:
        return index_specs(self.config)

    def impact(self, pipeline: str, a: int, b: int | None = None):
        """Affected partition keys of ``pipeline`` between snapshots a and b (default latest)."""
        st = self.store()
        return ImpactResolver(self.config, st, self.analyze(pipeline)).resolve(a, st.latest_id() if b is None else b)

    def verify_indexes(self, snapshot: int | None = None) -> list[str]:
        st = self.store()
        return verify_indexes(st, self.config, st.latest_id() if snapshot is None else snapshot)

    def maintain(self, expire: bool = False, gc: bool = False, offline: bool = False,
                 compact: bool = False) -> dict[str, Any]:
        if compact:
            raise NotImplementedYet("compaction is not implemented in this version (known limitation; no release scheduled)")
        if not (expire or gc):
            raise ConfigError("nothing to do: pass --expire and/or --gc")
        return self.store().maintain(self.config.state.get("retention") or {}, expire, gc, offline,
                                     uuid.uuid4().hex)

    # Phase 5: refresh ------------------------------------------------------------------
    def _pipelines(self, pipeline: str | None) -> list[str]:
        if pipeline is not None and pipeline not in self.config.pipelines:
            raise ConfigError(f"unknown pipeline {pipeline!r}")
        return [pipeline] if pipeline else self.pipeline_names

    def run(self, pipeline: str | None = None, mode: str = "incremental", strict: bool = False,
            to_snapshot: int | None = None) -> dict[str, RunResult]:
        """Refresh pipelines from the shared state (ingest is separate: Project.ingest)."""
        st = self.store()
        return {n: PipelineRunner(self.config, st, n).run(mode, strict, to_snapshot)
                for n in self._pipelines(pipeline)}

    def explain(self, pipeline: str, mode: str = "incremental", to_snapshot: int | None = None) -> dict[str, Any]:
        """Decision, affected keys, change counts and scan metrics of a run, without writing anything."""
        r = PipelineRunner(self.config, self.store(), pipeline).run(mode, False, to_snapshot, dry_run=True)
        return {"plan": self.analyze(pipeline).to_dict(), "run": r.to_dict()}

    def verify_results(self, pipeline: str | None = None) -> list[str]:
        st = self.store()
        return [p for n in self._pipelines(pipeline) for p in verify_result(self.config, st, n)]

    def result_rows(self, pipeline: str) -> list[tuple]:
        st = self.store()
        prog = st.consumer_progress(pipeline)
        if prog is None:
            return []
        con = duckdb.connect()
        try:
            return con.execute(f"SELECT * FROM ({result_sql(st, prog['payload'])}) __r ORDER BY ALL").fetchall()
        finally:
            con.close()

    def pipelines_info(self) -> dict[str, Any]:
        st = self.store()
        latest = st.latest_id()
        out = {}
        for n in self.pipeline_names:
            p = st.consumer_progress(n)
            if p is None:
                out[n] = {"commit_id": None}
                continue
            pl = p["payload"]
            out[n] = {"commit_id": p["commit_id"], "input_snapshot": p["input_snapshot"],
                      "lag_snapshots": latest - p["input_snapshot"], "mode_executed": pl.get("mode_executed"),
                      "reasons": pl.get("reasons"), "row_count": pl["result"]["row_count"],
                      "result_segments": len(pl["result"]["segments"]),
                      "result_bytes": sum(s["bytes"] for s in pl["result"]["segments"]),
                      "last_changes": {k: pl["changes"].get(k) for k in ("inserts", "updates", "deletes",
                                                                          "no_change", "reset")}}
        return out

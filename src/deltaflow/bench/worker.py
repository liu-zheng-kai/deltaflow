"""One measured operation in a fresh process: ``python -m deltaflow.bench.worker '<json>'``.

Spec: {"project": dir, "op": "ingest" | "refresh", "mode": "full" | "incremental",
       "pipeline": name, "verify": bool, "sample_ms": int}

Measurement boundary (``seconds``): only the call ``Ingestor.run`` (op=ingest) or
``PipelineRunner.run`` (op=refresh); interpreter start, imports and config loading are
outside. ``peak_rss_bytes`` is the process high-water mark (getrusage) read right after the
operation, so it includes imports/config (``rss_before_bytes`` shows that floor) but not the
optional verification that follows. ``temp_peak_bytes`` samples the project temp directories
every ``sample_ms`` (short peaks between samples can be missed).
"""
from __future__ import annotations

import json
import resource
import sys
import threading
import time
from pathlib import Path


def max_rss() -> int:
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(r if sys.platform == "darwin" else r * 1024)  # macOS: bytes, Linux: KiB


def dir_bytes(paths: list[Path]) -> int:
    total = 0
    for p in paths:
        if p.exists():
            for f in p.rglob("*"):
                try:
                    if f.is_file():
                        total += f.stat().st_size
                except OSError:  # file vanished while sampling
                    pass
    return total


class Sampler(threading.Thread):
    def __init__(self, paths: list[Path], interval: float):
        super().__init__(daemon=True)
        self.paths, self.interval = paths, interval
        self.peak, self.samples = 0, 0
        self._halt = threading.Event()  # not "_stop": that name is used by threading.Thread

    def run(self) -> None:
        while not self._halt.is_set():
            self.peak = max(self.peak, dir_bytes(self.paths))
            self.samples += 1
            self._halt.wait(self.interval)

    def stop(self) -> None:
        self._halt.set()
        self.join()
        self.peak = max(self.peak, dir_bytes(self.paths))


def temp_paths(cfg) -> list[Path]:
    """Every place DeltaFlow writes temporary data: the configured ``engine.temp_dir`` (ingest
    and refresh work dirs, DuckDB spill via ``temp_directory``, COPY staging files), plus
    DuckDB's default ``.tmp`` under the working directory (the worker runs with cwd = project)."""
    return [(cfg.root / cfg.engine.get("temp_dir", ".deltaflow/tmp")).resolve(), (cfg.root / ".tmp").resolve()]


def measure(spec: dict) -> dict:
    from ..engine import PipelineRunner
    from ..engine.runner import result_sql, verify_result
    from ..project import Project

    proj = Project.load(spec["project"])
    cfg = proj.config
    store = proj.store()
    temp = temp_paths(cfg)
    out: dict = {"op": spec["op"], "rss_before_bytes": max_rss(), "temp_paths": [str(p) for p in temp]}
    sampler = Sampler(temp, spec.get("sample_ms", 20) / 1000)
    sampler.start()
    t0 = time.perf_counter()
    try:
        if spec["op"] == "ingest":
            res = proj.ingest(confirm_mass_delete=list(cfg.tables))
            seconds = time.perf_counter() - t0
            out["result"] = {"snapshot_id": res["snapshot_id"], "committed": res["committed"], "tables": res["tables"]}
        else:
            r = PipelineRunner(cfg, store, spec["pipeline"]).run(spec["mode"])
            seconds = time.perf_counter() - t0
            out["result"] = r.to_dict()
    finally:
        sampler.stop()
    out.update(seconds=seconds, peak_rss_bytes=max_rss(), temp_peak_bytes=sampler.peak,
               temp_samples=sampler.samples)
    if spec["op"] == "refresh":  # outside the measured window
        import duckdb
        prog = store.consumer_progress(spec["pipeline"])
        cols = prog["payload"]["result"]["columns"]
        con = duckdb.connect()
        try:
            n, h = con.execute(f"SELECT count(*), CAST(sum(hash({', '.join(chr(34) + c + chr(34) for c in cols)})) "
                               f"AS VARCHAR) FROM ({result_sql(store, prog['payload'])}) __r").fetchall()[0]
        finally:
            con.close()
        out["result_digest"] = {"rows": n, "hash_sum": h, "input_snapshot": prog["input_snapshot"]}
        if spec.get("verify"):
            t1 = time.perf_counter()
            out["verify_problems"] = verify_result(cfg, store, spec["pipeline"])
            out["verify_seconds"] = time.perf_counter() - t1
    return out


def main() -> None:
    print(json.dumps(measure(json.loads(sys.argv[1])), default=str))


if __name__ == "__main__":
    main()

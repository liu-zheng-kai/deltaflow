"""Benchmark orchestration (ARCHITECTURE.md §19).

Per case (scale, increment ratio, table count, skew):
  1. generate project + version-1 sources            (not measured)
  2. ingest v1                     [worker: ingest_base]
  3. full refresh = baseline commit [worker: baseline_full]
  4. apply the increment (true input changes recorded)
  5. ingest v2                     [worker: ingest_increment]   -> input snapshot b
  6. freeze the state ("pristine": baseline at a, snapshot b ingested)
  7. repeat N times, alternating order: restore pristine state, then one refresh in a fresh
     process for mode incremental and for mode full    [worker: refresh]
     -> both modes always start from the identical state and input version
  8. correctness: result digests of all refreshes equal; every refresh of every repetition is
     verified against an independent full recomputation (outside the measured window)
State size is recorded for the pristine state and after every operation (``state_bytes_after``).
The output directory must be new or empty.

Raw records go to ``raw.jsonl`` (one JSON object per measured process), plus ``env.json``,
``cases.json`` and ``summary.json`` (medians; derived from raw).
"""
from __future__ import annotations

import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path
from typing import Any, Callable

import yaml

from ..errors import ConfigError
from .datagen import SKEW, Case, apply_increment, generate, source_bytes

PRESETS: dict[str, dict] = {
    # macOS ARM64, 16 GB, 10 cores: one-factor-at-a-time around the baseline -> 8 cases
    "default": {"repeat": 3, "seed": 42, "row_group_rows": 16384,
                "engine": {"threads": 8, "memory_limit": "8GB"},
                "baseline": {"scale": 100_000, "ratio": 0.01, "tables": 6, "skew": "uniform"},
                "vary": {"scale": [10_000, 1_000_000], "ratio": [0.001, 0.1], "tables": [3, 12],
                         "skew": ["skewed"]}},
    "quick": {"repeat": 1, "seed": 42, "row_group_rows": 1024,
              "engine": {"threads": 4, "memory_limit": "2GB"},
              "baseline": {"scale": 2_000, "ratio": 0.01, "tables": 6, "skew": "uniform"},
              "vary": {"tables": [3, 12], "skew": ["skewed"]}},
}
FACTORS = ("scale", "ratio", "tables", "skew")


def load_matrix(arg: str | None) -> dict:
    if arg is None or arg in PRESETS:
        return json.loads(json.dumps(PRESETS[arg or "default"]))
    p = Path(arg)
    if not p.is_file():
        raise ConfigError(f"--matrix: not a preset {sorted(PRESETS)} nor a file: {arg}")
    m = yaml.safe_load(p.read_text())
    if not isinstance(m, dict):
        raise ConfigError("--matrix file must be a mapping")
    return m


def expand(m: dict) -> list[dict]:
    """Explicit ``cases`` list, or ``baseline`` + one-factor ``vary``."""
    if "cases" in m:
        cases = [dict(c) for c in m["cases"]]
    else:
        base = dict(m["baseline"])
        cases = [base] + [{**base, k: v} for k in FACTORS for v in (m.get("vary") or {}).get(k, [])]
    out, seen = [], set()
    for c in cases:
        missing = [k for k in FACTORS if k not in c]
        if missing:
            raise ConfigError(f"benchmark case {c}: missing {missing}")
        if c["skew"] not in SKEW or int(c["tables"]) not in (3, 6, 12) or not 0 < float(c["ratio"]) <= 1 \
                or int(c["scale"]) < 10:
            raise ConfigError(f"benchmark case {c}: invalid value")
        key = tuple(c[k] for k in FACTORS)
        if key not in seen:
            seen.add(key)
            c["id"] = f"s{c['scale']}_r{c['ratio']}_t{c['tables']}_{c['skew']}"
            out.append(c)
    return out


def environment(m: dict) -> dict:
    def ver(p):
        try:
            return metadata.version(p)
        except metadata.PackageNotFoundError:
            return None
    try:
        mem = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError, AttributeError):
        mem = None
    return {"started_at": datetime.now(timezone.utc).isoformat(), "platform": platform.platform(),
            "machine": platform.machine(), "processor": platform.processor(), "cpu_count": os.cpu_count(),
            "physical_memory_bytes": mem, "python": sys.version,
            "packages": {p: ver(p) for p in ("deltaflow", "duckdb", "pyarrow", "sqlglot", "pyyaml")},
            "command": sys.argv, "matrix": m}


def _worker(spec: dict, cwd: Path) -> dict:
    p = subprocess.run([sys.executable, "-m", "deltaflow.bench.worker", json.dumps(spec)], cwd=cwd,
                       capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"worker failed ({spec['op']}): {p.stderr.strip()[-2000:]}")
    return json.loads(p.stdout.strip().splitlines()[-1])


def state_breakdown(state: Path) -> dict:
    out: dict[str, int] = {}
    for f in state.rglob("*"):
        if f.is_file():
            top = f.relative_to(state).parts[0]
            out[top] = out.get(top, 0) + f.stat().st_size
    out["total"] = sum(out.values())
    return out


def _restore(pristine: Path, state: Path) -> None:
    shutil.rmtree(state, ignore_errors=True)
    shutil.copytree(pristine, state, copy_function=os.link)  # state files are immutable


def run_case(c: dict, m: dict, root: Path, emit: Callable[[dict], None], log: Callable[[str], None]) -> dict:
    case = Case(c["scale"], c["tables"], c["skew"], m.get("seed", 42))
    proj = Path(root).resolve() / "cases" / c["id"]  # inside the fresh output directory; generate() never overwrites
    rows = generate(proj, case, m.get("engine") or {}, m.get("row_group_rows", 16384))
    state = proj / ".deltaflow" / "state"
    sample_ms = int(m.get("sample_ms", 20))

    def measure(kind: str, rep: int | None = None, **spec) -> dict:
        rec = _worker({"project": str(proj), "pipeline": "summary", "sample_ms": sample_ms, **spec}, proj)
        rec.update(case=c["id"], kind=kind, rep=rep, factors={k: c[k] for k in FACTORS},
                   state_bytes_after=state_breakdown(state))  # total + per directory, after this operation
        emit(rec)
        return rec

    log(f"[{c['id']}] ingest base ({sum(rows.values())} rows)")
    measure("ingest_base", op="ingest")
    measure("baseline_full", op="refresh", mode="full")
    changes = apply_increment(proj, case, float(c["ratio"]))
    log(f"[{c['id']}] ingest increment")
    ing = measure("ingest_increment", op="ingest")
    pristine = proj / ".bench-pristine"
    shutil.rmtree(pristine, ignore_errors=True)
    shutil.copytree(state, pristine, copy_function=os.link)
    storage = state_breakdown(pristine)
    digests, problems, runs = set(), [], []
    for rep in range(int(m.get("repeat", 3))):
        for mode in (("incremental", "full") if rep % 2 == 0 else ("full", "incremental")):
            _restore(pristine, state)
            log(f"[{c['id']}] rep {rep} {mode}")
            # every repetition is verified against an independent full recomputation
            # (bidirectional EXCEPT ALL, ordered schema), outside the measured window
            r = measure(f"refresh_{mode}", rep, op="refresh", mode=mode, verify=True)
            runs.append(r)
            d = r["result_digest"]
            digests.add((d["rows"], d["hash_sum"], d["input_snapshot"]))
            problems += [f"rep {rep} {mode}: {p}" for p in r["verify_problems"]]
            if mode == "incremental" and r["result"]["mode_executed"] != "incremental":
                problems.append(f"incremental run executed {r['result']['mode_executed']}: {r['result']['reasons']}")
    _restore(pristine, state)
    shutil.rmtree(pristine, ignore_errors=True)
    inc = [r for r in runs if r["kind"] == "refresh_incremental"]
    info = {"case": c["id"], "factors": {k: c[k] for k in FACTORS}, "base_rows": rows,
            "input_changes": changes, "ingest_increment_tables": ing["result"]["tables"],
            "source_bytes": source_bytes(proj),
            "state_bytes": storage,  # pristine: after baseline commit + increment ingest, before refresh
            "state_bytes_after_refresh": {r["kind"]: r["state_bytes_after"] for r in runs if r["rep"] == 0},
            "storage_overhead_ratio": round(storage["total"] / max(source_bytes(proj), 1), 3),
            "affected_keys": inc[0]["result"]["affected_keys"] if inc else None,
            "anchor_rows_after": ing["result"]["tables"].get("policy", {}),
            "result_changes": inc[0]["result"]["changes"] if inc else None,
            "correct": len(digests) == 1 and not problems, "digests": sorted(map(list, digests)),
            "problems": problems}
    emit({"kind": "case_summary", **info})
    return info


def summarize(raw: list[dict]) -> dict:
    out: dict[str, Any] = {}
    for rec in raw:
        if rec.get("kind", "").startswith(("refresh_", "ingest_")):
            g = out.setdefault(rec["case"], {}).setdefault(rec["kind"], {"seconds": [], "peak_rss_bytes": [],
                                                                         "temp_peak_bytes": []})
            for k in ("seconds", "peak_rss_bytes", "temp_peak_bytes"):
                g[k].append(rec[k])
    for kinds in out.values():
        for g in kinds.values():
            for k in list(g):
                v = g[k]
                g[k] = {"n": len(v), "median": statistics.median(v), "min": min(v), "max": max(v)}
    return out


def run_benchmark(matrix: dict, out: Path, repeat: int | None = None,
                  log: Callable[[str], None] = lambda s: print(s, file=sys.stderr)) -> dict:
    m = dict(matrix)
    if repeat is not None:
        m["repeat"] = int(repeat)
    if int(m.get("repeat", 3)) < 1:
        raise ConfigError("repeat must be >= 1")
    cases = expand(m)
    out = Path(out).resolve()  # workers run with cwd = case dir: every path passed on must be absolute
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise ConfigError(f"benchmark output {out} exists and is not empty; choose a new directory")
    out.mkdir(parents=True, exist_ok=True)
    (out / "env.json").write_text(json.dumps(environment(m), indent=1, default=str))
    (out / "cases.json").write_text(json.dumps(cases, indent=1))
    raw: list[dict] = []
    t0 = time.perf_counter()
    with (out / "raw.jsonl").open("w") as fh:
        def emit(rec: dict) -> None:
            raw.append(rec)
            fh.write(json.dumps(rec, default=str) + "\n")
            fh.flush()
        infos = [run_case(c, m, out, emit, log) for c in cases]
    summary = {"cases": infos, "timings": summarize(raw), "wall_seconds": time.perf_counter() - t0,
               "all_correct": all(i["correct"] for i in infos)}
    (out / "summary.json").write_text(json.dumps(summary, indent=1, default=str))
    return summary

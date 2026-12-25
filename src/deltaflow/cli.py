"""Command line interface. Exit codes follow ARCHITECTURE.md §17."""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from . import __version__
from .errors import ConfigError, DeltaFlowError, NotImplementedYet
from .project import Project
from .runtime import RunRequest, get_runtime, runtime_names
from .scaffold import EXAMPLES, init_project

PHASE: dict[str, int] = {}


class _Parser(argparse.ArgumentParser):
    def error(self, message: str):  # usage errors are config errors (exit 1), not code 2
        self.print_usage(sys.stderr)
        raise ConfigError(f"usage: {message}")


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--project", default=".", help="project directory or deltaflow.yaml")
    common.add_argument("--json", action="store_true", help="machine-readable output")
    p = _Parser(prog="deltaflow", description="Incremental computation on DuckDB")
    p.add_argument("--version", action="version", version=f"deltaflow {__version__}")
    sub = p.add_subparsers(dest="command", required=True, parser_class=_Parser)

    s = sub.add_parser("init", parents=[common], help="create a project from an example")
    s.add_argument("dir", nargs="?", default=".")
    s.add_argument("--example", default="insurance", choices=EXAMPLES)
    s.add_argument("--force", action="store_true")

    s = sub.add_parser("validate", parents=[common], help="validate config and SQL")
    s.add_argument("--strict", action="store_true", help="treat warnings as errors")

    s = sub.add_parser("plan", parents=[common], help="compile pipeline plans")
    s.add_argument("pipeline", nargs="?")

    s = sub.add_parser("explain", parents=[common], help="preview a run without committing")
    s.add_argument("pipeline")
    s.add_argument("--mode", default="incremental", choices=["full", "incremental"])
    s.add_argument("--to-snapshot", type=int)

    s = sub.add_parser("run", parents=[common], help="ingest and refresh pipelines")
    s.add_argument("--mode", required=True, choices=["full", "incremental"])
    s.add_argument("--pipeline")
    s.add_argument("--no-ingest", action="store_true", help="refresh from the existing state only")
    s.add_argument("--confirm-mass-delete", action="append", default=[], metavar="TABLE")
    s.add_argument("--to-snapshot", type=int)
    s.add_argument("--strict", action="store_true", help="reject (exit 2) instead of falling back to full")
    s.add_argument("--verify", action="store_true", help="compare results with a full recomputation")
    s.add_argument("--runtime", default="local", help=f"Runtime SPI implementation ({', '.join(runtime_names())})")

    s = sub.add_parser("inspect", parents=[common], help="inspect state")
    s.add_argument("what", nargs="?", choices=["snapshots", "consumers", "storage", "pipelines"])
    s.add_argument("--verify", action="store_true", help="check manifest checksums and referenced files")
    s.add_argument("--verify-index", action="store_true")
    s.add_argument("--verify-results", action="store_true", help="recompute every pipeline fully and compare")

    s = sub.add_parser("benchmark", parents=[common], help="run benchmarks (separate process per measurement)")
    s.add_argument("--matrix", help="preset (default, quick) or a YAML file")
    s.add_argument("--repeat", type=int, help="override the matrix repeat count")
    s.add_argument("--out", help="output directory (default: benchmarks/runs/<UTC timestamp>)")

    s = sub.add_parser("generate", parents=[common], help="generate a runnable synthetic project / increment")
    s.add_argument("dir")
    s.add_argument("--scale", type=int, default=10_000, help="number of policies")
    s.add_argument("--tables", type=int, default=6, choices=[3, 6, 12])
    s.add_argument("--skew", default="uniform", choices=["uniform", "skewed"])
    s.add_argument("--seed", type=int, default=42)
    s.add_argument("--increment", type=float, metavar="RATIO",
                   help="apply one increment to the existing sources of DIR instead of creating it")

    s = sub.add_parser("ingest", parents=[common], help="ingest sources into shared state")
    s.add_argument("--confirm-mass-delete", action="append", default=[], metavar="TABLE",
                   help="allow a reconciliation that exceeds max_delete_ratio for TABLE (this run only)")
    s.add_argument("--runtime", default="local", help=f"Runtime SPI implementation ({', '.join(runtime_names())})")
    s = sub.add_parser("maintain", parents=[common], help="offline compaction / expiry / GC")
    for flag in ("--compact", "--expire", "--gc", "--offline"):
        s.add_argument(flag, action="store_true")
    return p


def _emit(args, data: Any, text: str) -> None:
    if args.json:
        print(json.dumps(data, indent=2, ensure_ascii=False, default=str))
    else:
        print(text)


def _plan_text(plans: dict[str, Any]) -> str:
    lines = []
    for name, m in plans.items():
        lines.append(f"pipeline {name}")
        lines.append(f"  incremental_safe: {'yes' if m['incremental_safe'] else 'no'}")
        if m["anchor"]:
            pk = ", ".join(f"{p['output']} <- {p['column']}" for p in m["partition_key"])
            lines.append(f"  anchor: {m['anchor']} ({m['anchor_table']})  partition_key: {pk}")
        lines.append(f"  result_key: {', '.join(m['result_key'])}")
        lines.append("  alias tree:")
        for alias in m["join_order"]:
            n = m["aliases"][alias]
            if n["parent"] is None:
                lines.append(f"    {alias} [{n['table']}, {n['kind']}] root")
            else:
                on = " AND ".join(f"{n['parent']}.{p} = {alias}.{c}"
                                  for p, c in zip(n["parent_columns"], n["child_columns"]))
                lines.append(f"    {alias} [{n['table']}, {n['kind']}] {n['edge_type']} <- {on}")
        for ix in m["required_indexes"]:
            lines.append(f"  index[{ix['purpose']}]: {ix['table']}({', '.join(ix['columns'])})")
        for r in m["reasons"]:
            lines.append(f"  reason {r['code']}: {r['detail']}")
        for w in m["warnings"]:
            lines.append(f"  warning {w['code']}: {w['detail']}")
        lines.append(f"  fingerprint: {m['fingerprint']}")
    return "\n".join(lines)


def _run_via_runtime(args) -> int:
    req = RunRequest(project=args.project, action=args.command, mode=getattr(args, "mode", "incremental"),
                     pipeline=getattr(args, "pipeline", None), ingest=not getattr(args, "no_ingest", False),
                     strict=getattr(args, "strict", False), to_snapshot=getattr(args, "to_snapshot", None),
                     verify=getattr(args, "verify", False), confirm_mass_delete=tuple(args.confirm_mass_delete))
    out = get_runtime(args.runtime).invoke(req)
    if args.command == "ingest":
        res = out["ingest"]
        lines = [f"snapshot {res['snapshot_id']} ({'committed' if res['committed'] else 'no changes'})"]
        for name, s in res["tables"].items():
            if "inserts" not in s:
                lines.append(f"  {name}: {s}")
            else:
                lines.append(f"  {name}: I={s['inserts']} U={s['updates']} D={s['deletes']} "
                             f"stale={s.get('stale', 0)} missing_keys={s.get('missing_keys', 0)} "
                             f"reconciled={s['reconciled']}")
        _emit(args, res, "\n".join(lines))
        return 0
    lines = [f"ingest: snapshot {out['ingest']['snapshot_id']}" if "ingest" in out else "ingest: skipped"]
    for n, r in out["pipelines"].items():
        c = r["changes"] or {}
        lines.append(f"{n}: {r['mode_executed']} ({r['from_snapshot']}->{r['to_snapshot']}) "
                     f"{'commit ' + str(r['commit_id']) if r['committed'] else 'no commit'} "
                     f"I={c.get('inserts', 0)} U={c.get('updates', 0)} D={c.get('deletes', 0)} "
                     f"affected_keys={r['affected_keys']} rows={r['row_count']}")
        lines += [f"  reason {x}" for x in r["reasons"]]
        lines += [f"  table scan {x}" for x in r["table_scans"]]
        lines += [f"  sink {s['type']} error: {s['error']}" for s in r["sinks"] if s["error"]]
    lines += [f"  verify: {p}" for p in out["problems"]]
    _emit(args, out, "\n".join(lines))
    return 1 if out["problems"] else 0


def _dispatch(args) -> int:
    if args.command == "init":
        files = init_project(args.dir, args.example, args.force)
        _emit(args, {"dir": args.dir, "files": files},
              f"created {len(files)} files in {args.dir}:\n" + "\n".join(f"  {f}" for f in files))
        return 0
    if args.command == "benchmark":
        from datetime import datetime, timezone
        from pathlib import Path

        from .bench import load_matrix, run_benchmark
        out = Path(args.out or Path("benchmarks") / "runs" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
        s = run_benchmark(load_matrix(args.matrix), out, args.repeat)
        lines = [f"benchmark output: {out}  (raw.jsonl, summary.json, env.json, cases.json)"]
        for info in s["cases"]:
            t = s["timings"][info["case"]]
            med = {k: t[k]["seconds"]["median"] for k in ("refresh_incremental", "refresh_full") if k in t}
            lines.append(f"  {info['case']}: correct={info['correct']} affected_keys={info['affected_keys']} "
                         + " ".join(f"{k}={v:.3f}s" for k, v in med.items()))
        _emit(args, s, "\n".join(lines))
        return 0 if s["all_correct"] else 4
    if args.command == "generate":
        from pathlib import Path

        from .bench import Case, apply_increment, generate
        case = Case(args.scale, args.tables, args.skew, args.seed)
        if args.increment is not None:
            if not 0 < args.increment <= 1:
                raise ConfigError("--increment must be within (0, 1]")
            res = {"increment": apply_increment(Path(args.dir), case, args.increment)}
        else:  # new or empty directory only
            res = {"rows": generate(Path(args.dir), case)}
        _emit(args, res, json.dumps(res, indent=2))
        return 0
    if args.command in PHASE:
        raise NotImplementedYet(f"'{args.command}' is not implemented yet (planned for Phase {PHASE[args.command]})")
    if args.command in ("ingest", "run"):  # executed through the Runtime SPI
        return _run_via_runtime(args)
    project = Project.load(args.project)
    if args.command == "validate":
        rep = project.validate(strict=args.strict)
        text = [f"project {rep['project']}: {'OK' if rep['ok'] else 'INVALID'}"]
        text += [f"  error: {e}" for e in rep["errors"]]
        text += [f"  warning: {w}" for w in rep["warnings"]]
        for name, p in rep["pipelines"].items():
            text.append(f"  pipeline {name}: incremental_safe={'yes' if p['incremental_safe'] else 'no'}")
            text += [f"    reason {r}" for r in p["reasons"]]
        _emit(args, rep, "\n".join(text))
        return 0 if rep["ok"] else 1
    if args.command == "plan":
        plans = project.plan(args.pipeline)
        _emit(args, plans, _plan_text(plans))
        return 0
    if args.command == "inspect":
        res = project.inspect(args.what, verify=args.verify)
        if args.verify_index:
            res.setdefault("problems", []).extend(project.verify_indexes())
        if args.verify_results:
            res.setdefault("problems", []).extend(project.verify_results())
        _emit(args, res, json.dumps(res, indent=2, ensure_ascii=False, default=str))
        return 1 if res.get("problems") else 0
    if args.command == "explain":
        rep = project.explain(args.pipeline, args.mode, args.to_snapshot)
        r = rep["run"]
        text = [f"pipeline {args.pipeline}: would run {r['mode_executed']} "
                f"(snapshots {r['from_snapshot']} -> {r['to_snapshot']})"]
        text += [f"  reason {x}" for x in r["reasons"]]
        text.append(f"  affected_keys: {r['affected_keys']}  changes: {r['changes']}")
        text += [f"  table scan {x}" for x in r["table_scans"]]
        sc = r["scan"]
        if sc:
            text.append(f"  scanned: {sc['row_groups_read']}/{sc['row_groups_total']} row groups, "
                        f"{sc['bytes_read']}/{sc['bytes_total']} bytes (Parquet metadata derived)")
            for pur, v in sc["by_purpose"].items():
                text.append(f"    {pur}: files={v['files']} rg={v['row_groups_read']}/{v['row_groups_total']} "
                            f"bytes={v['bytes_read']}/{v['bytes_total']}")
        _emit(args, rep, "\n".join(text))
        return 0
    if args.command == "maintain":
        res = project.maintain(args.expire, args.gc, args.offline, args.compact)
        _emit(args, res, f"cutoff={res['cutoff']} expired={len(res['expired_snapshots'])} "
                         f"deleted_files={len(res['deleted_files'])}")
        return 0
    raise NotImplementedYet(args.command)


def main(argv: list[str] | None = None) -> int:
    try:
        args = build_parser().parse_args(argv)
        return _dispatch(args)
    except DeltaFlowError as e:
        if "--json" in (argv if argv is not None else sys.argv[1:]):
            print(json.dumps({"error": e.code, "messages": e.messages}, ensure_ascii=False), file=sys.stderr)
        else:
            for m in e.messages:
                print(f"error: {m}", file=sys.stderr)
        return e.exit_code


if __name__ == "__main__":
    sys.exit(main())

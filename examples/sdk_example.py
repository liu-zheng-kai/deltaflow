"""DeltaFlow Python SDK example (runnable).

    python examples/sdk_example.py demo_sdk      # demo_sdk must not exist or be empty

Generates a synthetic insurance project (6 tables), runs a full baseline, applies a 1%
increment, refreshes incrementally through the Runtime SPI, verifies the result against an
independent full recomputation and prints the result change counts.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

from deltaflow import Project, RunRequest, get_runtime
from deltaflow.bench import Case, apply_increment, generate


def main(target: str) -> dict:
    root = Path(target)
    case = Case(scale=2000, tables=6, skew="uniform", seed=7)
    generate(root, case)                                          # version-1 sources + config + SQL
    rt = get_runtime("local")
    base = rt.invoke(RunRequest(project=str(root), mode="full"))  # ingest + full refresh
    apply_increment(root, case, 0.01)                             # inserts / updates / deletes
    inc = rt.invoke(RunRequest(project=str(root), mode="incremental", verify=True))
    proj = Project.load(root)
    summary = {
        "baseline_rows": base["pipelines"]["summary"]["row_count"],
        "incremental": {k: inc["pipelines"]["summary"][k] for k in ("mode_executed", "affected_keys", "row_count")},
        "changes": {k: inc["pipelines"]["summary"]["changes"][k] for k in ("inserts", "updates", "deletes")},
        "verify_problems": inc["problems"],
        "consumers": proj.inspect("pipelines")["pipelines"]["summary"]["commit_id"],
    }
    print(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(1 if main(sys.argv[1])["verify_problems"] else 0)

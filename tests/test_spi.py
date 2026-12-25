"""Phase 7b: Sink SPI and Runtime SPI wired through the normal CLI / SDK paths."""
import json
import runpy
from pathlib import Path

import pytest
import yaml

from deltaflow import LocalRuntime, Project, RunRequest, get_runtime
from deltaflow import runtime as rt_mod
from deltaflow.bench import Case, apply_increment, generate
from deltaflow.cli import main
from deltaflow.connectors import ParquetChangesSink, ParquetSnapshotSink, Sink
from deltaflow.connectors import sinks as sinks_mod
from deltaflow.errors import ConfigError

CASE = Case(scale=300, tables=3, skew="uniform", seed=3)


def _project(root: Path, sinks: list[dict] | None = None) -> Path:
    generate(root, CASE)
    if sinks:
        cfg = yaml.safe_load((root / "deltaflow.yaml").read_text())
        cfg["pipelines"]["summary"]["sinks"] = sinks
        (root / "deltaflow.yaml").write_text(yaml.safe_dump(cfg, sort_keys=False))
    return root


class MemorySink:
    """Custom sink: records (commit_id, change rows) once per commit, idempotently."""
    delivered: dict = {}

    def __init__(self, spec, target):
        self.target = target

    def deliver(self, ctx):
        import duckdb
        new = []
        for k in range(1, ctx.progress["commit_id"] + 1):
            if k in MemorySink.delivered:
                continue
            ch = ctx.store.consumer_commit(ctx.pipeline, k)["payload"]["changes"]
            n = duckdb.sql(f"SELECT count(*) FROM read_parquet('{ctx.store._local(ch['path'])}')").fetchall()[0][0]
            MemorySink.delivered[k] = n
            new.append(f"commit-{k}")
        return new


def test_builtin_sinks_implement_spi(tmp_path):
    assert isinstance(ParquetChangesSink({}, tmp_path), Sink)
    assert isinstance(ParquetSnapshotSink({}, tmp_path), Sink)
    assert isinstance(LocalRuntime(), rt_mod.Runtime)


def test_custom_sink_via_cli(tmp_path, monkeypatch, capsys):
    monkeypatch.setitem(sinks_mod._SINKS, "memory", MemorySink)
    monkeypatch.setattr(MemorySink, "delivered", {})
    root = _project(tmp_path / "p", [{"type": "memory", "path": "output/mem"},
                                     {"type": "parquet_snapshot", "path": "output/snap"}])
    assert main(["run", "--project", str(root), "--mode", "full", "--json"]) == 0
    apply_increment(root, CASE, 0.05)
    assert main(["run", "--project", str(root), "--mode", "incremental", "--verify", "--json"]) == 0
    r =Project.load(root).inspect("pipelines")["pipelines"]["summary"]
    assert r["commit_id"] == 2 and r["mode_executed"] == "incremental"
    assert sorted(MemorySink.delivered) == [1, 2] and MemorySink.delivered[2] > 0
    assert (root / "output" / "snap" / "snapshot-0000000002.parquet").exists()
    # re-run without new data: catch-up is idempotent, nothing delivered twice
    res = get_runtime().invoke(RunRequest(project=str(root), mode="incremental"))
    sinks = res["pipelines"]["summary"]["sinks"]
    assert [s["delivered"] for s in sinks] == [[], []] and all(s["error"] is None for s in sinks)


def test_unknown_sink_type_rejected(tmp_path):
    root = _project(tmp_path / "p", [{"type": "nope", "path": "output/x"}])
    with pytest.raises(ConfigError, match="parquet_changes"):
        Project.load(root)


def test_custom_runtime_selected_by_cli(tmp_path, monkeypatch, capsys):
    seen = []

    class Recording(LocalRuntime):
        name = "recording"

        def invoke(self, request):
            seen.append(request)
            return super().invoke(request)

    monkeypatch.setitem(rt_mod._RUNTIMES, "recording", Recording)
    root = _project(tmp_path / "p")
    assert main(["run", "--project", str(root), "--mode", "full", "--runtime", "recording", "--json"]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["runtime"] == "recording" and doc["pipelines"]["summary"]["committed"]
    assert main(["ingest", "--project", str(root), "--runtime", "recording"]) == 0
    assert [(r.action, r.mode, r.ingest) for r in seen] == [("run", "full", True), ("ingest", "incremental", True)]


def test_unknown_runtime(tmp_path, capsys):
    root = _project(tmp_path / "p")
    assert main(["run", "--project", str(root), "--mode", "full", "--runtime", "azure"]) == 1
    assert "unknown runtime" in capsys.readouterr().err


def test_sdk_example_runs(tmp_path, monkeypatch):
    ex = Path(__file__).resolve().parents[1] / "examples" / "sdk_example.py"
    mod = runpy.run_path(str(ex))
    s = mod["main"](str(tmp_path / "demo"))
    assert s["verify_problems"] == [] and s["incremental"]["mode_executed"] == "incremental"
    assert s["consumers"] == 2 and sum(s["changes"].values()) > 0

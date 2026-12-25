"""Phase 7a: data generator, benchmark harness (small matrix), CLI."""
import json

import duckdb
import yaml

from deltaflow.bench import Case, apply_increment, expand, generate, load_matrix, run_benchmark
from deltaflow.cli import main
from deltaflow.project import Project

TINY = {"repeat": 2, "seed": 7, "row_group_rows": 128, "engine": {"threads": 2, "memory_limit": "1GB"},
        "cases": [{"scale": 300, "ratio": 0.05, "tables": 3, "skew": "uniform"},
                  {"scale": 300, "ratio": 0.05, "tables": 12, "skew": "skewed"}]}


def _content(root, t):
    return f"read_parquet('{(root / 'data' / 'source' / t / 'part-0.parquet').as_posix()}')"


def test_default_matrix_is_one_factor_at_a_time():
    cases = expand(load_matrix("default"))
    assert len(cases) == 8 and len({c["id"] for c in cases}) == 8
    assert {c["scale"] for c in cases} == {10_000, 100_000, 1_000_000}
    assert {c["tables"] for c in cases} == {3, 6, 12} and {c["skew"] for c in cases} == {"uniform", "skewed"}


def test_generator_deterministic_runnable_and_counted(tmp_path):
    case = Case(300, 12, "skewed", seed=3)
    a, b = tmp_path / "a", tmp_path / "b"
    generate(a, case)
    generate(b, case)
    con = duckdb.connect()
    for t in case.names:
        assert con.execute(f"SELECT count(*) FROM (SELECT * FROM {_content(a, t)} EXCEPT ALL "
                           f"SELECT * FROM {_content(b, t)})").fetchall()[0][0] == 0
    proj = Project.load(a)
    assert proj.analyze("summary").incremental_safe
    proj.ingest()
    proj.run(mode="full")
    changes = apply_increment(a, case, 0.1)
    for t, ch in changes.items():
        n = con.execute(f"SELECT count(*) FROM {_content(a, t)}").fetchall()[0][0]
        assert n == ch["rows_before"] - ch["deletes"] + ch["inserts"]
    assert sum(ch["updates"] for ch in changes.values()) > 0
    proj.ingest(confirm_mass_delete=list(case.names))
    r = proj.run(mode="incremental")["summary"]
    assert r.mode_executed == "incremental" and r.affected_keys > 0
    assert proj.verify_results() == []


def test_run_benchmark_small_matrix(tmp_path):
    s = run_benchmark(TINY, tmp_path / "out", log=lambda _: None)
    assert s["all_correct"], [c["problems"] for c in s["cases"]]
    raw = [json.loads(x) for x in (tmp_path / "out" / "raw.jsonl").read_text().splitlines()]
    kinds = {(r["case"], r["kind"]) for r in raw}
    for c in s["cases"]:
        for k in ("ingest_base", "baseline_full", "ingest_increment", "refresh_incremental", "refresh_full",
                  "case_summary"):
            assert (c["case"], k) in kinds
        assert c["affected_keys"] > 0 and {"data", "cdc", "index", "manifests", "results"} <= set(c["state_bytes"])
    for r in raw:
        if r["kind"].startswith(("refresh_", "ingest_", "baseline")):
            assert r["seconds"] > 0 and r["peak_rss_bytes"] >= r["rss_before_bytes"] > 0
            assert r["state_bytes_after"]["total"] > 0
        if r["kind"].startswith("refresh_"):  # every repetition of both modes is verified
            assert r["verify_problems"] == [] and "verify_seconds" in r
        if r["kind"] == "refresh_incremental":
            assert r["result"]["mode_executed"] == "incremental"
            assert r["result"]["scan"]["by_purpose"]  # metadata-derived scan ledger present
    for c in s["cases"]:
        assert set(c["state_bytes_after_refresh"]) == {"refresh_incremental", "refresh_full"}
    for f in ("env.json", "cases.json", "summary.json"):
        assert json.loads((tmp_path / "out" / f).read_text())


def test_never_overwrites_and_increment_must_match(tmp_path):
    import pytest
    from deltaflow.errors import ConfigError
    user = tmp_path / "user"
    user.mkdir()
    (user / "keep.txt").write_text("mine")
    with pytest.raises(ConfigError, match="not empty"):
        run_benchmark(TINY, user, log=lambda _: None)
    with pytest.raises(ConfigError, match="not an empty directory"):
        generate(user, Case(100, 3))
    assert (user / "keep.txt").read_text() == "mine" and sorted(p.name for p in user.iterdir()) == ["keep.txt"]
    d = tmp_path / "d"
    generate(d, Case(100, 3, seed=1))
    for wrong in (Case(100, 3, seed=2), Case(100, 6, seed=1), Case(200, 3, seed=1)):
        with pytest.raises(ConfigError, match="do not match"):
            apply_increment(d, wrong, 0.1)
    with pytest.raises(ConfigError, match="not created"):
        apply_increment(user, Case(100, 3), 0.1)
    assert main(["generate", str(d), "--scale", "100", "--tables", "3"]) == 1


def test_temp_paths_cover_configured_temp_dir(tmp_path):
    from deltaflow.bench.worker import temp_paths
    d = tmp_path / "d"
    generate(d, Case(100, 3))
    raw = yaml.safe_load((d / "deltaflow.yaml").read_text())
    raw["engine"]["temp_dir"] = "scratch/tmp"
    (d / "deltaflow.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    paths = temp_paths(Project.load(d).config)
    assert (d / "scratch" / "tmp").resolve() in paths and (d / ".tmp").resolve() in paths


def test_relative_and_default_output_paths(tmp_path, monkeypatch, capsys):
    """Workers run with cwd = case dir; relative --out and the default out must still work."""
    monkeypatch.chdir(tmp_path)
    m = tmp_path / "m.yaml"
    m.write_text(yaml.safe_dump({**TINY, "repeat": 1, "cases": TINY["cases"][:1]}))
    assert main(["benchmark", "--matrix", "m.yaml", "--out", "benchmarks/runs/rel", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["all_correct"]
    assert (tmp_path / "benchmarks" / "runs" / "rel" / "raw.jsonl").is_file()
    assert main(["benchmark", "--matrix", "m.yaml", "--json"]) == 0  # default benchmarks/runs/<UTC>
    assert json.loads(capsys.readouterr().out)["all_correct"]
    runs = [p for p in (tmp_path / "benchmarks" / "runs").iterdir() if p.name != "rel"]
    assert len(runs) == 1 and (runs[0] / "summary.json").is_file()


def test_cli_generate_and_benchmark(tmp_path, capsys):
    d = tmp_path / "demo"
    assert main(["generate", str(d), "--scale", "200", "--tables", "6", "--json"]) == 0
    assert main(["run", "--mode", "full", "--project", str(d)]) == 0
    assert main(["generate", str(d), "--scale", "200", "--tables", "6", "--increment", "0.05", "--json"]) == 0
    assert main(["run", "--mode", "incremental", "--project", str(d), "--verify", "--json"]) == 0
    capsys.readouterr()
    m = tmp_path / "m.yaml"
    m.write_text(yaml.safe_dump({**TINY, "repeat": 1, "cases": TINY["cases"][:1]}))
    assert main(["benchmark", "--matrix", str(m), "--out", str(tmp_path / "b"), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["all_correct"]

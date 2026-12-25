import json
import subprocess
import sys

import pytest

from deltaflow import Project
from deltaflow.cli import main

from .conftest import rewrite_config


def test_init_validate_plan(tmp_path, capsys):
    d = tmp_path / "demo"
    assert main(["init", str(d)]) == 0
    assert (d / "deltaflow.yaml").is_file()
    assert (d / "pipelines" / "policy_summary.sql").is_file()
    capsys.readouterr()

    assert main(["validate", "--project", str(d), "--json"]) == 0
    rep = json.loads(capsys.readouterr().out)
    assert rep["ok"] and rep["errors"] == []
    assert rep["pipelines"]["policy_summary"]["incremental_safe"] is True

    assert main(["plan", "policy_summary", "--project", str(d), "--json"]) == 0
    plan = json.loads(capsys.readouterr().out)
    assert plan["policy_summary"]["anchor"] == "p"

    assert main(["plan", "--project", str(d)]) == 0
    out = capsys.readouterr().out
    assert "pipeline customer_portfolio" in out and "incremental_safe: yes" in out


def test_init_refuses_overwrite(tmp_path, capsys):
    assert main(["init", str(tmp_path)]) == 0
    assert main(["init", str(tmp_path)]) == 1
    assert "files already exist" in capsys.readouterr().err
    assert (tmp_path / "deltaflow.yaml").is_file()
    assert main(["init", str(tmp_path), "--force"]) == 0


def test_init_checks_all_targets_before_writing(tmp_path, capsys):
    d = tmp_path / "demo"
    (d / "pipelines").mkdir(parents=True)
    existing = d / "pipelines" / "policy_summary.sql"
    existing.write_text("-- mine")
    assert main(["init", str(d)]) == 1
    assert "policy_summary.sql" in capsys.readouterr().err
    assert existing.read_text() == "-- mine"            # not overwritten
    assert not (d / "deltaflow.yaml").exists()           # nothing partially written
    assert sorted(p.name for p in d.rglob("*")) == ["pipelines", "policy_summary.sql"]
    assert main(["init", str(d), "--force"]) == 0
    assert existing.read_text() != "-- mine"
    assert not list(d.glob(".deltaflow-init-*"))         # staging removed


def test_init_blocked_path(tmp_path, capsys):
    d = tmp_path / "demo"
    d.mkdir()
    (d / "pipelines").write_text("a file where a directory is needed")
    assert main(["init", str(d), "--force"]) == 1
    assert not (d / "deltaflow.yaml").exists()
    f = tmp_path / "file"
    f.write_text("x")
    assert main(["init", str(f)]) == 1


def test_init_rolls_back_on_failure(tmp_path, monkeypatch):
    import deltaflow.scaffold as sc

    d = tmp_path / "demo"
    real, calls = sc.os.link, []

    def flaky(src, dst):
        calls.append(dst)
        if len(calls) == 2:
            raise OSError("disk full")
        return real(src, dst)

    monkeypatch.setattr(sc.os, "link", flaky)
    with pytest.raises(OSError, match="disk full"):
        sc.init_project(d)
    monkeypatch.undo()
    assert not (d / "deltaflow.yaml").exists()
    assert not (d / "pipelines").exists()
    assert not list(d.glob(".deltaflow-init-*"))


def test_init_concurrent_creation_aborts(tmp_path, monkeypatch):
    import deltaflow.scaffold as sc

    d = tmp_path / "demo"
    real = sc.os.link

    def racing(src, dst):
        if str(dst).endswith("policy_summary.sql"):
            open(dst, "w").write("-- other writer")  # appears after the pre-check
        return real(src, dst)

    monkeypatch.setattr(sc.os, "link", racing)
    with pytest.raises(sc.ConfigError, match="concurrently"):
        sc.init_project(d)
    monkeypatch.undo()
    assert (d / "pipelines" / "policy_summary.sql").read_text() == "-- other writer"  # not overwritten
    assert not (d / "deltaflow.yaml").exists()                                         # rolled back
    assert not (d / "pipelines" / "customer_portfolio.sql").exists()
    assert not list(d.glob(".deltaflow-init-*"))


def test_validate_invalid_config_exit_1(example_dir, capsys):
    rewrite_config(example_dir, lambda r: r["tables"]["policy"].update(primary_key=["nope"]))
    assert main(["validate", "--project", str(example_dir)]) == 1
    assert "nope" in capsys.readouterr().err


def test_validate_bad_sql_exit_1(example_dir, capsys):
    (example_dir / "pipelines" / "customer_portfolio.sql").write_text("SELECT c.nope FROM customer c")
    assert main(["validate", "--project", str(example_dir), "--json"]) == 1
    rep = json.loads(capsys.readouterr().out)
    assert not rep["ok"] and any("cannot resolve" in e for e in rep["errors"])


def test_validate_reports_unsafe_pipeline(example_dir, capsys):
    (example_dir / "pipelines" / "customer_portfolio.sql").write_text(
        "SELECT c.customer_id, c.full_name FROM customer c LIMIT 5")
    assert main(["validate", "--project", str(example_dir)]) == 0
    out = capsys.readouterr().out
    assert "incremental_safe=no" in out and "LIMIT" in out
    # fallback=error turns it into a warning, and --strict into an error
    rewrite_config(example_dir, lambda r: r["pipelines"]["customer_portfolio"].update(
        incremental={"fallback": "error"}))
    assert main(["validate", "--project", str(example_dir), "--strict"]) == 1


def test_unknown_pipeline(example_dir, capsys):
    assert main(["plan", "nope", "--project", str(example_dir)]) == 1


@pytest.mark.parametrize("argv", [
    ["maintain", "--compact"],
])
def test_later_phase_commands_exit_5(example_dir, capsys, argv):
    assert main(argv + ["--project", str(example_dir)]) == 5
    err = capsys.readouterr().err
    assert "not implemented in this version" in err and "Phase" not in err


def test_usage_error_exit_1(capsys):
    assert main(["run"]) == 1  # missing --mode
    assert main(["nosuch"]) == 1


def test_sdk(example_dir):
    p = Project.load(example_dir)
    assert p.pipeline_names == ["policy_summary", "customer_portfolio"]
    assert p.validate()["ok"]
    assert p.storage().root == (example_dir / ".deltaflow/state").resolve()


def test_module_entrypoint(example_dir):
    r = subprocess.run([sys.executable, "-m", "deltaflow", "validate", "--project", str(example_dir), "--json"],
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr
    assert json.loads(r.stdout)["ok"] is True

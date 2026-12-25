import pytest

from deltaflow.config import load_config, parse_duration
from deltaflow.errors import ConfigError

from .conftest import EXAMPLE, rewrite_config


def test_example_loads():
    c = load_config(EXAMPLE)
    assert c.project == "insurance_demo"
    assert set(c.tables) == {"policy", "customer", "address", "product", "coverage", "payment"}
    assert c.tables["coverage"].schema["premium"] == "DECIMAL(12,2)"
    assert c.tables["coverage"].cluster_by == ["policy_id", "coverage_id"]
    assert c.tables["policy"].cluster_by == ["policy_id"]  # defaults to primary key
    assert c.tables["policy"].change_tracking["lookback"] == 600
    assert c.tables["policy"].change_tracking["on_conflict"] == "error"
    assert c.tables["product"].change_tracking == {"mode": "full_snapshot"}
    assert c.pipelines["policy_summary"].partition_by == [("p", "policy_id")]
    assert c.pipelines["customer_portfolio"].partition_by is None
    assert len(c.relationships) == 6
    assert c.state_path == EXAMPLE.resolve() / ".deltaflow/state"


def test_directory_or_file_path():
    assert load_config(EXAMPLE / "deltaflow.yaml").project == load_config(EXAMPLE).project


@pytest.mark.parametrize("value,seconds", [("0s", 0), ("10m", 600), ("2h", 7200), ("500ms", 0.5), (3, 3)])
def test_parse_duration(value, seconds):
    assert parse_duration(value) == seconds


def test_parse_duration_invalid():
    with pytest.raises(ValueError):
        parse_duration("10 minutes")


def _errors(example_dir, mutate):
    rewrite_config(example_dir, mutate)
    with pytest.raises(ConfigError) as ei:
        load_config(example_dir)
    return "\n".join(ei.value.messages)


@pytest.mark.parametrize("mutate,expected", [
    (lambda r: r.update(version=2), "version"),
    (lambda r: r.update(bogus=1), "unknown key 'bogus'"),
    (lambda r: r["tables"]["policy"].update(primary_key=["nope"]), "column 'nope' not in schema"),
    (lambda r: r["tables"]["policy"]["schema"].update(policy_id="NOTATYPE"), "unknown type"),
    (lambda r: r["tables"]["policy"]["schema"].update(policy_id="DOUBLE"), "floating type"),
    (lambda r: r["tables"]["policy"]["change_tracking"].update(on_conflict="last_wins"), "only 'error'"),
    (lambda r: r["tables"]["policy"]["change_tracking"].update(column="nope"), "column 'nope'"),
    (lambda r: r["tables"]["policy"]["change_tracking"].update(lookback="ten"), "invalid duration"),
    (lambda r: r["tables"]["policy"]["delete_detection"].update(max_delete_ratio=2), "max_delete_ratio"),
    (lambda r: r["tables"]["policy"]["source"].update(type="kafka"), "source.type"),
    (lambda r: r["tables"].update({"Bad-Name": r["tables"]["product"]}), "invalid identifier"),
    (lambda r: r["relationships"].append({"from": "coverage.nope", "to": "policy.policy_id"}),
     "unknown column coverage.nope"),
    (lambda r: r["pipelines"]["policy_summary"].update(sql="missing.sql"), "file not found"),
    (lambda r: r["pipelines"]["policy_summary"].update(result_key=[]), "result_key"),
    (lambda r: r["pipelines"]["policy_summary"].update(partition_by=["policy_id"]), "alias.column"),
    (lambda r: r["pipelines"]["policy_summary"].update(incremental={"fallback": "maybe"}), "fallback"),
    (lambda r: r["state"]["storage"].update(type="s3"), "only 'local'"),
])
def test_config_errors(example_dir, mutate, expected):
    assert expected in _errors(example_dir, mutate)


PS = lambda r: r["pipelines"]["policy_summary"]  # noqa: E731
POL = lambda r: r["tables"]["policy"]  # noqa: E731


@pytest.mark.parametrize("mutate,expected", [
    # wrong value types must produce ConfigError, never TypeError/ValueError
    (lambda r: PS(r).update(incremental={"max_affected_ratio": None}), "max_affected_ratio"),
    (lambda r: PS(r).update(incremental={"max_affected_ratio": "nope"}), "max_affected_ratio"),
    (lambda r: PS(r).update(incremental={"max_affected_ratio": True}), "max_affected_ratio"),
    (lambda r: PS(r).update(incremental=[1]), "must be a mapping"),
    (lambda r: PS(r).update(sql=123), "sql"),
    (lambda r: PS(r).update(result_key="Policy-Id"), "invalid identifier"),
    (lambda r: PS(r).update(partition_by=5), "partition_by"),
    (lambda r: PS(r).update(sinks={"type": "x"}), "sinks"),
    (lambda r: PS(r).update(sinks=[{"type": "parquet_changes", "path": 1}]), "sinks[0].path"),
    (lambda r: r.update(pipelines=[1, 2]), "pipelines: must be a mapping"),
    (lambda r: r.update(tables=None), "at least one table"),
    (lambda r: r.update(version=True), "version"),
    (lambda r: r.update(version="1"), "version"),
    (lambda r: r.update(project=["x"]), "project"),
    (lambda r: POL(r).update(schema=["policy_id"]), "schema"),
    (lambda r: POL(r)["schema"].update(policy_id=None), "unknown type"),
    (lambda r: POL(r)["schema"].update(policy_id=["BIGINT"]), "invalid type"),
    (lambda r: POL(r).update(primary_key=5), "primary_key"),
    (lambda r: POL(r).update(primary_key=[1]), "primary_key"),
    (lambda r: POL(r).update(cluster_by={"a": 1}), "cluster_by"),
    (lambda r: POL(r)["change_tracking"].update(lookback=None), "lookback"),
    (lambda r: POL(r)["change_tracking"].update(lookback=-5), "lookback"),
    (lambda r: POL(r)["change_tracking"].update(column=7), "column"),
    (lambda r: POL(r)["change_tracking"].update(mode=["timestamp"]), "mode"),
    (lambda r: POL(r).update(change_tracking="timestamp"), "must be a mapping"),
    (lambda r: POL(r)["delete_detection"].update(every_n_batches="1"), "every_n_batches"),
    (lambda r: POL(r)["delete_detection"].update(max_delete_ratio=None), "max_delete_ratio"),
    (lambda r: POL(r)["delete_detection"].update(allow_mass_delete="yes"), "allow_mass_delete"),
    (lambda r: POL(r)["source"].update(options=[1]), "options"),
    (lambda r: r["relationships"].append({"from": 5, "to": "policy.policy_id"}), "from"),
    (lambda r: r["relationships"].append("policy.customer_id"), "must be a mapping"),
    (lambda r: r.update(relationships={"a": 1}), "relationships: must be a list"),
    (lambda r: r["state"]["retention"].update(min_snapshots="many"), "min_snapshots"),
    (lambda r: r["state"].update(storage="local"), "state.storage"),
    (lambda r: r["engine"]["duckdb"].update(threads=0), "threads"),
    (lambda r: r["engine"]["duckdb"].update(threads="4"), "threads"),
    (lambda r: r["engine"]["duckdb"].update(memory_limit=2), "memory_limit"),
    # illegal paths
    (lambda r: r["state"]["storage"].update(path="/tmp/state"), "relative path"),
    (lambda r: r["state"]["storage"].update(path="../state"), "relative path"),
    (lambda r: r["state"]["storage"].update(path=""), "state.storage.path"),
    (lambda r: r["engine"].update(temp_dir="../../tmp"), "relative path"),
    (lambda r: POL(r)["source"].update(path="/etc/passwd"), "relative path"),
    (lambda r: POL(r)["source"].update(path="data/../../x.parquet"), "relative path"),
    (lambda r: PS(r).update(sql="../outside.sql"), "relative path"),
    (lambda r: PS(r).update(sql="C:\\x.sql"), "relative path"),
    (lambda r: PS(r).update(sinks=[{"type": "parquet_changes", "path": "/out"}]), "relative path"),
])
def test_invalid_types_and_paths(example_dir, mutate, expected):
    assert expected in _errors(example_dir, mutate)


def test_sql_symlink_outside_project(example_dir, tmp_path):
    outside = tmp_path / "outside.sql"
    outside.write_text("SELECT 1 AS policy_id")
    (example_dir / "pipelines" / "link.sql").symlink_to(outside)
    assert "outside the project" in _errors(example_dir, lambda r: PS(r).update(sql="pipelines/link.sql"))


@pytest.mark.parametrize("text,expected", [
    ("version: 1\nversion: 1\n", "duplicate key 'version'"),
    ("version: 1\ntables:\n  policy: {}\n  policy: {}\n", "duplicate key 'policy'"),
    ("version: 1\nx: {a: 1, a: 2}\n", "duplicate key 'a'"),
    ("? [a, b]\n: 1\n", "unhashable"),
])
def test_duplicate_yaml_keys(tmp_path, text, expected):
    (tmp_path / "deltaflow.yaml").write_text(text)
    with pytest.raises(ConfigError) as ei:
        load_config(tmp_path)
    assert expected in str(ei.value)


def test_duplicate_key_in_example_section(example_dir):
    p = example_dir / "deltaflow.yaml"
    p.write_text(p.read_text().replace("project: insurance_demo", "project: insurance_demo\nproject: again"))
    with pytest.raises(ConfigError, match="duplicate key 'project'"):
        load_config(example_dir)


def test_multiple_errors_reported_together(example_dir):
    def mutate(r):
        r["version"] = 3
        r["tables"]["policy"]["primary_key"] = ["nope"]
    msg = _errors(example_dir, mutate)
    assert "version" in msg and "nope" in msg


def test_invalid_yaml(example_dir):
    (example_dir / "deltaflow.yaml").write_text("tables: [unclosed")
    with pytest.raises(ConfigError, match="invalid YAML"):
        load_config(example_dir)


def test_missing_file(tmp_path):
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path)

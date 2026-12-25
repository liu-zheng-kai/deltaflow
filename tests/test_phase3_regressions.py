import pytest
import yaml

from deltaflow.config import load_config
from deltaflow.errors import ConfigError, DataContractError
from deltaflow.project import Project

from .helpers import (customer_table, ingest, make_project, net_changes, policy_table, store, table_rows, ts,
                      write_rows, money)

CS = customer_table()["schema"]
PS = policy_table()["schema"]


def c(i, name, m):
    return {"customer_id": i, "name": name, "updated_at": ts(m)}


def _rewrite(root, mutate):
    path = root / "deltaflow.yaml"
    raw = yaml.safe_load(path.read_text())
    mutate(raw)
    path.write_text(yaml.safe_dump(raw, sort_keys=False))


def test_register_after_execute_in_fake_source(tmp_path):
    """Regression: CDC must fully consume results before a source calls con.register()."""
    import pyarrow as pa

    class Fake:
        def relation_sql(self, con):
            con.register("f", pa.Table.from_pylist([c(1, "a", 0)], schema=pa.schema(
                [("customer_id", pa.int64()), ("name", pa.string()), ("updated_at", pa.timestamp("us"))])))
            return "SELECT * FROM f"

        def keys_sql(self, con):
            con.register("k", pa.table({"customer_id": pa.array([1], pa.int64())}))
            return "SELECT * FROM k"

    root = make_project(tmp_path, {"customer": customer_table()})
    assert ingest(root, sources={"customer": Fake()})["tables"]["customer"]["inserts"] == 1


@pytest.mark.parametrize("retention,msg", [
    ({"min_snapshots": 0}, "min_snapshots"),
    ({"min_snapshots": "2"}, "min_snapshots"),
    ({"protect_consumers": "yes"}, "protect_consumers"),
    ({"max_consumer_lag_snapshots": -1}, "max_consumer_lag_snapshots"),
    ({"keep_forever": 1}, "unknown key"),
])
def test_retention_config_strict(tmp_path, retention, msg):
    root = make_project(tmp_path, {"customer": customer_table()}, state={"retention": retention})
    with pytest.raises(ConfigError, match=msg):
        load_config(root)


def test_expire_always_keeps_latest(tmp_path):
    root = make_project(tmp_path, {"customer": customer_table()}, state={"retention": {"min_snapshots": 1}})
    for i in range(3):
        write_rows(root, "customer", [c(1, f"v{i}", i)], CS)
        ingest(root)
    res = Project.load(root).maintain(expire=True, gc=True, offline=True)
    assert res["expired_snapshots"] == [1, 2]
    assert store(root).latest_id() == 3 and table_rows(root, "customer") == [(1, "v2", ts(2))]
    # store-level guard even if retention were mis-set programmatically
    res = store(root).maintain({"min_snapshots": 0}, True, True, True, "r")
    assert res["expired_snapshots"] == [] and store(root).latest_id() == 3


def test_periodic_reconcile_progresses_without_data_changes(tmp_path):
    root = make_project(tmp_path, {"customer": customer_table(delete_detection={"every_n_batches": 3})})
    write_rows(root, "customer", [c(1, "a", 0), c(2, "b", 0), c(3, "c", 0)], CS)
    ingest(root)  # batch 1 (no reconcile yet)
    write_rows(root, "customer", [c(1, "a", 0), c(2, "b", 0)], CS)  # only a physical delete
    seen = []
    for _ in range(3):
        r = ingest(root)
        seen.append(r["tables"]["customer"]["reconciled"])
        if r["tables"]["customer"]["deletes"]:
            break
    assert True in seen
    assert [x[0] for x in table_rows(root, "customer")] == [1, 2]
    # default every_n_batches=1 stays idempotent
    root2 = make_project(tmp_path / "d", {"customer": customer_table()})
    write_rows(root2, "customer", [c(1, "a", 0)], CS)
    ingest(root2)
    assert [ingest(root2)["committed"] for _ in range(3)] == [False, False, False]
    assert store(root2).latest_id() == 1


def test_missing_source_files_never_imply_deletes(tmp_path):
    root = make_project(tmp_path, {"customer": customer_table(delete_detection={"max_delete_ratio": 1.0})})
    write_rows(root, "customer", [c(1, "a", 0)], CS)
    ingest(root)
    for f in (root / "data" / "customer").glob("*.parquet"):
        f.unlink()
    with pytest.raises(DataContractError, match="no source files"):
        ingest(root)
    assert table_rows(root, "customer") == [(1, "a", ts(0))] and store(root).latest_id() == 1
    write_rows(root, "customer", [], CS)  # explicit empty table
    assert ingest(root)["tables"]["customer"]["deletes"] == 1


def test_table_without_source_is_rejected(tmp_path):
    root = make_project(tmp_path, {"customer": customer_table(), "policy": policy_table()})
    write_rows(root, "customer", [c(1, "a", 0)], CS)
    write_rows(root, "policy", [], PS)
    ingest(root)
    _rewrite(root, lambda r: r["tables"]["policy"].pop("source"))
    with pytest.raises(ConfigError, match="without a source"):
        ingest(root)


def test_removed_table_cdc_not_rereferenced(tmp_path):
    root = make_project(tmp_path, {"customer": customer_table(), "policy": policy_table()})
    write_rows(root, "customer", [c(1, "a", 0)], CS)
    pol = {"policy_id": 10, "customer_id": 1, "premium": money(5), "status": "A", "updated_at": ts(0), "seq": 1}
    write_rows(root, "policy", [pol], PS)
    ingest(root)
    original = (root / "deltaflow.yaml").read_text()
    _rewrite(root, lambda r: r["tables"].pop("policy"))
    write_rows(root, "customer", [c(1, "a2", 1)], CS)
    r = ingest(root)
    assert r["committed"] and "carried_over" in r["tables"]["policy"]
    assert store(root).manifest(2)["tables"]["policy"]["cdc"] is None
    (root / "deltaflow.yaml").write_text(original)
    assert net_changes(root, "policy", 0, 2) == [(10, 1, money(5), "A", ts(0), 1, "I", "A")]
    assert table_rows(root, "policy") == [(10, 1, money(5), "A", ts(0), 1)]


def test_reserved_column_prefix(tmp_path):
    root = make_project(tmp_path, {"customer": customer_table(schema={**CS, "__op": "VARCHAR"})})
    with pytest.raises(ConfigError, match="reserved"):
        load_config(root)

import json

import pyarrow as pa
import pytest
import yaml

from deltaflow.cli import main
from deltaflow.errors import ConfigError, DataContractError

from .helpers import (customer_table, ingest, make_project, money, net_changes, policy_table, product_table,
                      store, table_rows, ts, write_csv, write_rows)

CS = customer_table()["schema"]
PS = policy_table()["schema"]


def c(i, name, m, **extra):
    return {"customer_id": i, "name": name, "updated_at": ts(m), **extra}


def p(i, cust, prem, status, m, seq):
    return {"policy_id": i, "customer_id": cust, "premium": money(prem), "status": status,
            "updated_at": ts(m), "seq": seq}


@pytest.fixture
def cust(tmp_path):
    return make_project(tmp_path / "p", {"customer": customer_table()})


def test_insert_update_delete_idempotent(cust):
    write_rows(cust, "customer", [c(1, "a", 0), c(2, "b", 0)], CS)
    r = ingest(cust)
    assert r["committed"] and r["snapshot_id"] == 1 and r["tables"]["customer"]["inserts"] == 2
    assert table_rows(cust, "customer") == [(1, "a", ts(0)), (2, "b", ts(0))]
    r = ingest(cust)  # same input again: no new snapshot
    assert not r["committed"] and store(cust).latest_id() == 1

    write_rows(cust, "customer", [c(1, "a2", 1), c(3, "c", 1)], CS)
    s = ingest(cust)["tables"]["customer"]
    assert (s["inserts"], s["updates"], s["deletes"]) == (1, 1, 1)
    assert table_rows(cust, "customer") == [(1, "a2", ts(1)), (3, "c", ts(1))]
    assert net_changes(cust, "customer", 1, 2) == sorted([
        (1, "a", ts(0), "U", "B"), (1, "a2", ts(1), "U", "A"),
        (2, "b", ts(0), "D", "B"), (3, "c", ts(1), "I", "A")])
    assert net_changes(cust, "customer", 0, 2) == [(1, "a2", ts(1), "I", "A"), (3, "c", ts(1), "I", "A")]
    assert net_changes(cust, "customer", 2, 2) == []
    assert store(cust).manifest(2)["tables"]["customer"]["row_count"] == 2


def test_same_timestamp_and_late_within_lookback(cust):
    write_rows(cust, "customer", [c(1, "a", 5)], CS)
    ingest(cust)
    # same ts as watermark, and 9 minutes older than watermark (lookback 10m)
    write_rows(cust, "customer", [c(1, "a", 5), c(2, "b", 5), c(3, "c", -4)], CS)
    s = ingest(cust)["tables"]["customer"]
    assert (s["inserts"], s["updates"]) == (2, 0)
    assert [r[0] for r in table_rows(cust, "customer")] == [1, 2, 3]


def test_late_beyond_lookback_not_captured_keyset_reports_missing(cust):
    write_rows(cust, "customer", [c(1, "a", 5)], CS)
    ingest(cust)
    write_rows(cust, "customer", [c(1, "late-update", -30), c(4, "late-insert", -30)], CS)
    r = ingest(cust)
    s = r["tables"]["customer"]
    assert s["missing_keys"] == 1 and s["inserts"] == 0 and s["updates"] == 0
    assert table_rows(cust, "customer") == [(1, "a", ts(5))]  # key set cannot repair content
    assert not r["committed"]


def test_identical_duplicates_collapse_conflicts_fail(cust):
    write_rows(cust, "customer", [c(1, "a", 0), c(1, "a", 0)], CS, files=2)
    assert ingest(cust)["tables"]["customer"]["inserts"] == 1
    write_rows(cust, "customer", [c(1, "a", 1), c(1, "x", 1)], CS, files=2)
    with pytest.raises(DataContractError, match="same key and version"):
        ingest(cust)
    assert store(cust).latest_id() == 1


def test_sequence_column_breaks_ties(tmp_path):
    root = make_project(tmp_path, {"policy": policy_table()})
    write_rows(root, "policy", [p(1, 7, 10, "A", 0, 1), p(1, 7, 20, "B", 0, 2)], PS, files=2)
    ingest(root)
    assert table_rows(root, "policy") == [(1, 7, money(20), "B", ts(0), 2)]
    write_rows(root, "policy", [p(1, 7, 30, "C", 0, 3)], PS)
    assert ingest(root)["tables"]["policy"]["updates"] == 1
    write_rows(root, "policy", [p(1, 7, 99, "Z", 0, 3)], PS)  # same (ts, seq), new content
    with pytest.raises(DataContractError, match="same version as state"):
        ingest(root)


def test_equal_version_different_content_is_conflict(cust):
    write_rows(cust, "customer", [c(1, "a", 0)], CS)
    ingest(cust)
    write_rows(cust, "customer", [c(1, "zzz", 0)], CS)
    with pytest.raises(DataContractError, match="same version as state"):
        ingest(cust)
    assert store(cust).latest_id() == 1


def test_stale_rows_ignored_or_error(tmp_path):
    root = make_project(tmp_path / "a", {"customer": customer_table()})
    write_rows(root, "customer", [c(1, "a", 5)], CS)
    ingest(root)
    write_rows(root, "customer", [c(1, "older", 4)], CS)
    r = ingest(root)
    assert r["tables"]["customer"]["stale"] == 1 and not r["committed"]
    assert table_rows(root, "customer") == [(1, "a", ts(5))]

    root2 = make_project(tmp_path / "b", {"customer": customer_table(change_tracking={"stale_rows": "error"})})
    write_rows(root2, "customer", [c(1, "a", 5)], CS)
    ingest(root2)
    write_rows(root2, "customer", [c(1, "older", 4)], CS)
    with pytest.raises(DataContractError, match="stale"):
        ingest(root2)


def test_watermark_never_moves_backwards(cust):
    write_rows(cust, "customer", [c(1, "a", 0), c(2, "b", 9)], CS)
    ingest(cust)
    write_rows(cust, "customer", [c(1, "a", 0)], CS)
    r = ingest(cust)
    assert r["tables"]["customer"]["deletes"] == 1
    assert store(cust).manifest(2)["tables"]["customer"]["watermark"]["high"] == "2026-01-01 12:09:00"


def test_empty_source_and_mass_delete_guard(cust):
    with pytest.raises(DataContractError, match="no source files"):  # missing != empty
        ingest(cust)
    write_rows(cust, "customer", [], CS)  # a valid zero-row file is an empty table
    assert not ingest(cust)["committed"]
    write_rows(cust, "customer", [c(i, "n", 0) for i in range(1, 5)], CS)
    ingest(cust)
    write_rows(cust, "customer", [], CS)
    with pytest.raises(DataContractError, match="confirm-mass-delete customer"):
        ingest(cust)
    assert store(cust).latest_id() == 1
    with pytest.raises(ConfigError):
        ingest(cust, confirm_mass_delete=["nope"])
    r = ingest(cust, confirm_mass_delete=["customer"])
    assert r["tables"]["customer"]["deletes"] == 4 and table_rows(cust, "customer") == []
    assert store(cust).manifest(2)["tables"]["customer"]["row_count"] == 0


def test_allow_mass_delete_config(tmp_path):
    root = make_project(tmp_path, {"customer": customer_table(delete_detection={"allow_mass_delete": True})})
    write_rows(root, "customer", [c(1, "a", 0)], CS)
    ingest(root)
    write_rows(root, "customer", [], CS)
    assert ingest(root)["tables"]["customer"]["deletes"] == 1


def test_tombstone_reinsert_rules(cust):
    write_rows(cust, "customer", [c(1, "a", 5), c(2, "b", 5)], CS)
    ingest(cust)
    write_rows(cust, "customer", [c(2, "b", 5)], CS)
    assert ingest(cust)["tables"]["customer"]["deletes"] == 1
    write_rows(cust, "customer", [c(1, "a", 5), c(2, "b", 5)], CS)  # same version as tombstone
    s = ingest(cust)["tables"]["customer"]
    assert s["inserts"] == 0 and s["missing_keys"] == 1
    assert [r[0] for r in table_rows(cust, "customer")] == [2]
    write_rows(cust, "customer", [c(1, "a", 6), c(2, "b", 5)], CS)  # newer version
    assert ingest(cust)["tables"]["customer"]["inserts"] == 1
    assert [r[0] for r in table_rows(cust, "customer")] == [1, 2]


class FakeSource:
    """Extraction and key set differ: increment observed before a later deletion."""

    def __init__(self, rows, keys):
        self.rows, self.keys = rows, keys

    def relation_sql(self, con):
        schema = pa.schema([("customer_id", pa.int64()), ("name", pa.string()), ("updated_at", pa.timestamp("us"))])
        con.register("fake_rel", pa.Table.from_pylist(self.rows, schema=schema))
        return "SELECT * FROM fake_rel"

    def keys_sql(self, con):
        con.register("fake_keys", pa.table({"customer_id": pa.array(self.keys, pa.int64())}))
        return "SELECT * FROM fake_keys"


def test_old_increment_cannot_resurrect_against_newer_keyset(cust):
    write_rows(cust, "customer", [c(1, "a", 0), c(2, "b", 0)], CS)
    ingest(cust)
    fake = FakeSource([c(1, "a2", 1), c(2, "b", 0), c(9, "new", 1)], keys=[2])
    s = ingest(cust, sources={"customer": fake})["tables"]["customer"]
    assert (s["inserts"], s["updates"], s["deletes"], s["tombstones_only"]) == (0, 0, 1, 1)
    assert [r[0] for r in table_rows(cust, "customer")] == [2]
    assert net_changes(cust, "customer", 1, 2) == [(1, "a", ts(0), "D", "B")]
    latest = {r[0]: r for r in table_rows(cust, "customer", mode="latest")}
    assert latest[9][-1] == "D" and latest[1][-1] == "D"
    # the same old observation of 9 later must not resurrect it
    write_rows(cust, "customer", [c(2, "b", 0), c(9, "new", 1)], CS)
    assert ingest(cust)["tables"]["customer"]["inserts"] == 0
    assert [r[0] for r in table_rows(cust, "customer")] == [2]


def test_soft_delete(tmp_path):
    t = customer_table(schema={**CS, "is_deleted": "BOOLEAN"},
                       delete_detection={"mode": "soft_delete", "column": "is_deleted", "deleted_values": [True]})
    root = make_project(tmp_path, {"customer": t})
    sch = t["schema"]
    write_rows(root, "customer", [c(1, "a", 0, is_deleted=False), c(5, "ghost", 0, is_deleted=True)], sch)
    s = ingest(root)["tables"]["customer"]
    assert (s["inserts"], s["tombstones_only"]) == (1, 1)
    write_rows(root, "customer", [c(1, "a", 1, is_deleted=True)], sch)
    assert ingest(root)["tables"]["customer"]["deletes"] == 1
    assert table_rows(root, "customer") == []
    write_rows(root, "customer", [c(1, "a", 2, is_deleted=False)], sch)
    assert ingest(root)["tables"]["customer"]["inserts"] == 1


def test_full_snapshot_csv(tmp_path):
    root = make_project(tmp_path, {"product": product_table()})
    write_csv(root, "data/product.csv", ["product_id", "product_name"], [[1, "A"], [2, "B"]])
    assert ingest(root)["tables"]["product"]["inserts"] == 2
    assert not ingest(root)["committed"]
    write_csv(root, "data/product.csv", ["product_id", "product_name"], [[1, "A2"], [3, "C"]])
    s = ingest(root)["tables"]["product"]
    assert (s["inserts"], s["updates"], s["deletes"]) == (1, 1, 1)
    assert table_rows(root, "product") == [(1, "A2"), (3, "C")]
    write_csv(root, "data/product.csv", ["product_id", "product_name"], [])
    with pytest.raises(DataContractError, match="max_delete_ratio"):
        ingest(root)
    write_csv(root, "data/product.csv", ["product_id", "product_name"], [[1, "x"], [1, "y"]])
    with pytest.raises(DataContractError, match="conflicting rows"):
        ingest(root)
    write_csv(root, "data/product.csv", ["product_id", "product_name"], [[2, "B"], [1, "A2"], [3, "C"]])
    assert ingest(root)["tables"]["product"]["inserts"] == 1  # deleted key re-inserted by authoritative snapshot


def test_null_key_and_null_timestamp_rejected(cust):
    write_rows(cust, "customer", [c(None, "a", 0)], CS)
    with pytest.raises(DataContractError, match="NULL primary key"):
        ingest(cust)
    write_rows(cust, "customer", [{"customer_id": 1, "name": "a", "updated_at": None}], CS)
    with pytest.raises(DataContractError, match="NULL updated_at"):
        ingest(cust)
    assert store(cust).latest_id() == 0


def test_schema_change_requires_rebuild(cust):
    write_rows(cust, "customer", [c(1, "a", 0)], CS)
    ingest(cust)
    path = cust / "deltaflow.yaml"
    raw = yaml.safe_load(path.read_text())
    raw["tables"]["customer"]["schema"]["email"] = "VARCHAR"
    path.write_text(yaml.safe_dump(raw))
    with pytest.raises(ConfigError, match="schema"):
        ingest(cust)


def test_missing_source_column_is_data_error(cust):
    write_rows(cust, "customer", [{"customer_id": 1, "updated_at": ts(0)}],
               {"customer_id": "BIGINT", "updated_at": "TIMESTAMP"})
    with pytest.raises(DataContractError, match="cannot read"):
        ingest(cust)


def test_cli_ingest_and_inspect(cust, capsys):
    write_rows(cust, "customer", [c(1, "a", 0)], CS)
    assert main(["ingest", "--project", str(cust), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["snapshot_id"] == 1
    assert main(["ingest", "--project", str(cust)]) == 0
    assert "no changes" in capsys.readouterr().out
    assert main(["inspect", "--project", str(cust), "--json", "--verify"]) == 0
    info = json.loads(capsys.readouterr().out)
    assert info["latest_snapshot"] == 1 and info["tables"]["customer"]["row_count"] == 1
    assert info["problems"] == []
    assert main(["inspect", "snapshots", "--project", str(cust), "--json"]) == 0
    snaps = json.loads(capsys.readouterr().out)["snapshots"]
    assert snaps[0]["changes"]["customer"] == {"inserts": 1, "updates": 0, "deletes": 0}
    write_rows(cust, "customer", [c(1, "zzz", 0)], CS)
    assert main(["ingest", "--project", str(cust)]) == 4

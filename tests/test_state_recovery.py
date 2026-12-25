import shutil
import threading

import pytest

from deltaflow.config import load_config
from deltaflow.errors import CommitConflict, ConfigError, ConsumerBehindRetention, DeltaFlowError
from deltaflow.project import Project
from deltaflow.state import LOCK_PATH, StateStore, snap_path
from deltaflow.storage import LocalStorageProvider

from .helpers import (customer_table, ingest, make_project, net_changes, policy_table, store, table_rows, ts,
                      write_rows, money)

CS = customer_table()["schema"]
PS = policy_table()["schema"]


def c(i, name, m):
    return {"customer_id": i, "name": name, "updated_at": ts(m)}


def p(i, cust, prem, m, seq=1):
    return {"policy_id": i, "customer_id": cust, "premium": money(prem), "status": "A", "updated_at": ts(m), "seq": seq}


def two_table_project(root):
    make_project(root, {"customer": customer_table(), "policy": policy_table()})
    write_rows(root, "customer", [c(1, "a", 0), c(2, "b", 0)], CS)
    write_rows(root, "policy", [p(10, 1, 100, 0), p(11, 2, 50, 0)], PS)
    ingest(root)
    # round-2 input
    write_rows(root, "customer", [c(1, "a2", 1), c(3, "c", 1)], CS)
    write_rows(root, "policy", [p(10, 3, 120, 1, 2), p(12, 3, 70, 1)], PS)
    return root


def snapshot_view(root):
    return {t: (table_rows(root, t), net_changes(root, t, 1, store(root).latest_id())) for t in ("customer", "policy")}


class Faulty(LocalStorageProvider):
    def __init__(self, root, fail_at):
        super().__init__(root)
        self.n, self.fail_at = 0, fail_at

    def _tick(self):
        self.n += 1
        if self.n == self.fail_at:
            raise OSError(f"injected failure at write #{self.n}")

    def write_new(self, path, data):
        self._tick()
        super().write_new(path, data)

    def put_if_absent(self, path, data):
        self._tick()
        return super().put_if_absent(path, data)


def test_crash_at_every_write_then_retry_matches_baseline(tmp_path):
    base = two_table_project(tmp_path / "base")
    template = tmp_path / "template"
    shutil.copytree(base, template)
    assert ingest(base)["snapshot_id"] == 2
    expected = snapshot_view(base)
    writes = 2 * 2 + 1  # (segment + cdc) per table + manifest publish
    for k in range(1, writes + 1):
        root = tmp_path / f"crash{k}"
        shutil.copytree(template, root)
        faulty = StateStore(Faulty(load_config(root).state_path, k))
        with pytest.raises(OSError, match="injected"):
            Project.load(root).ingest(store=faulty)
        assert store(root).latest_id() == 1  # nothing published
        r = ingest(root)
        assert r["committed"] and r["snapshot_id"] == 2
        assert snapshot_view(root) == expected
        assert store(root).verify() == []
        gc = Project.load(root).maintain(gc=True, offline=True)
        assert len(gc["deleted_files"]) == k - 1  # orphans of the crashed attempt
        assert snapshot_view(root) == expected


class LinkThenFail(LocalStorageProvider):
    def put_if_absent(self, path, data):
        super().put_if_absent(path, data)
        raise OSError("directory fsync failed after link")


def test_unknown_outcome_after_link_is_resolved_as_committed(tmp_path):
    root = two_table_project(tmp_path / "p")
    st = StateStore(LinkThenFail(load_config(root).state_path))
    r = Project.load(root).ingest(store=st)
    assert r["committed"] and r["snapshot_id"] == 2 and r["attempts"] == 1
    assert store(root).snapshot_ids() == [1, 2]
    doc = st.commit_consumer("x", 2, "run-1")
    assert doc["input_snapshot"] == 2


class RacingStore(StateStore):
    """A competing ingest publishes right before our first publish attempt."""

    def __init__(self, storage, root):
        super().__init__(storage)
        self.root, self.fired = root, False

    def commit_snapshot(self, doc, run_id):
        if not self.fired:
            self.fired = True
            ingest(self.root)
        return super().commit_snapshot(doc, run_id)


def test_lost_race_recomputes_without_duplicates(tmp_path):
    root = two_table_project(tmp_path / "p")
    st = RacingStore(LocalStorageProvider(load_config(root).state_path), root)
    r = Project.load(root).ingest(store=st)
    assert r["attempts"] == 2 and not r["committed"]  # competitor already applied the same changes
    assert store(root).snapshot_ids() == [1, 2]
    assert net_changes(root, "customer", 1, 2) == sorted([
        (1, "a", ts(0), "U", "B"), (1, "a2", ts(1), "U", "A"), (2, "b", ts(0), "D", "B"), (3, "c", ts(1), "I", "A")])


def test_concurrent_ingest_threads_single_snapshot(tmp_path):
    root = two_table_project(tmp_path / "p")
    results, errors = [], []

    def worker():
        try:
            results.append(ingest(root))
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert sum(r["committed"] for r in results) == 1
    assert store(root).snapshot_ids() == [1, 2]
    assert [r[0] for r in table_rows(root, "customer")] == [1, 3]


def test_consumer_commits_conflict_and_monotonic(tmp_path):
    root = two_table_project(tmp_path / "p")
    ingest(root)
    st = store(root)
    outcomes = []

    def worker(i):
        try:
            st2 = store(root)
            outcomes.append(st2.commit_consumer("pipe", 1, f"r{i}", expected_commit=0))
        except CommitConflict:
            outcomes.append(None)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sum(o is not None for o in outcomes) == 1
    assert st.consumer_progress("pipe")["commit_id"] == 1
    st.commit_consumer("pipe", 2, "r9", expected_commit=1)
    with pytest.raises(DeltaFlowError, match="backwards"):
        st.commit_consumer("pipe", 1, "r10")
    with pytest.raises(DeltaFlowError, match="does not exist"):
        st.commit_consumer("pipe", 99, "r11")
    with pytest.raises(CommitConflict):
        st.commit_consumer("pipe", 2, "r12", expected_commit=1)
    with pytest.raises(ConfigError):
        st.commit_consumer("Bad-Name", 1, "r13")


def test_maintenance_lock_blocks_publishing(tmp_path):
    root = two_table_project(tmp_path / "p")
    st = store(root)
    assert st.storage.put_if_absent(LOCK_PATH, b"{}")
    with pytest.raises(CommitConflict):
        ingest(root)
    with pytest.raises(CommitConflict):
        st.commit_consumer("x", 1, "r")
    with pytest.raises(CommitConflict, match="already held"):
        Project.load(root).maintain(gc=True, offline=True)
    st.storage.delete(LOCK_PATH)
    assert ingest(root)["committed"]


def test_gc_requires_offline_and_no_active_pins(tmp_path):
    root = two_table_project(tmp_path / "p")
    proj = Project.load(root)
    with pytest.raises(ConfigError, match="offline"):
        proj.maintain(gc=True)
    st = store(root)
    st.pin("run1", [1])
    with pytest.raises(CommitConflict, match="pins"):
        proj.maintain(gc=True, offline=True)
    assert not st.lock_held()  # lock released after failure
    st.unpin("run1")
    assert proj.maintain(gc=True, offline=True)["deleted_files"] == []


def test_retention_protects_consumers_within_lag(tmp_path):
    root = make_project(tmp_path / "p", {"customer": customer_table(delete_detection={"max_delete_ratio": 1.0})},
                        state={"retention": {"min_snapshots": 1, "protect_consumers": True,
                                             "max_consumer_lag_snapshots": 3}})
    for i in range(1, 8):
        write_rows(root, "customer", [c(1, f"v{i}", i)], CS)
        ingest(root)
    st = store(root)
    st.commit_consumer("slow", 5, "r1")   # lag 2 -> protected
    st.commit_consumer("stale", 2, "r2")  # lag 5 -> not protected
    res = Project.load(root).maintain(expire=True, gc=True, offline=True)
    assert res["cutoff"] == 5 and res["expired_snapshots"] == [1, 2, 3, 4]
    assert net_changes(root, "customer", 5, 7) == [(1, "v5", ts(5), "U", "B"), (1, "v7", ts(7), "U", "A")]
    with pytest.raises(ConsumerBehindRetention):
        net_changes(root, "customer", 2, 7)
    assert table_rows(root, "customer") == [(1, "v7", ts(7))]
    assert store(root).verify() == []


def test_corrupt_manifest_detected(tmp_path):
    root = two_table_project(tmp_path / "p")
    path = load_config(root).state_path / snap_path(1)
    path.write_bytes(path.read_bytes().replace(b'"kind": "ingest"', b'"kind": "evil"'))
    with pytest.raises(DeltaFlowError, match="checksum"):
        store(root).manifest(1)
    assert any("checksum" in prob for prob in store(root).verify())

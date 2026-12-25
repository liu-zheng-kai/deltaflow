"""Seeded multi-round random ingest: state == source truth, net changes over every snapshot
pair == diff of the two states, and two consumers with different cadences stay consistent."""
import random
import uuid

import pytest

from deltaflow.errors import ConsumerBehindRetention
from deltaflow.project import Project

from .helpers import (customer_table, ingest, make_project, money, net_changes, policy_table, store, table_rows,
                      ts, write_rows)

CS = customer_table()["schema"]
PS = policy_table()["schema"]
TABLES = ("customer", "policy")


def expected_net(rows_a, rows_b):
    a = {r[0]: r for r in rows_a}
    b = {r[0]: r for r in rows_b}
    out = []
    for k in set(a) | set(b):
        before, after = a.get(k), b.get(k)
        if before == after:
            continue
        if before:
            out.append(before + ("U" if after else "D", "B"))
        if after:
            out.append(after + ("U" if before else "I", "A"))
    return sorted(out)


def apply(replica, changes):
    for row in changes:
        if row[-1] == "B":
            replica.pop(row[0], None)
    for row in changes:
        if row[-1] == "A":
            replica[row[0]] = row[:-2]


@pytest.mark.parametrize("seed", [7, 20261225])
def test_random_rounds(tmp_path, seed):
    rng = random.Random(seed)
    root = make_project(tmp_path, {
        "customer": customer_table(delete_detection={"max_delete_ratio": 1.0}),
        "policy": policy_table(delete_detection={"mode": "full_key_reconcile", "max_delete_ratio": 1.0}),
    }, state={"retention": {"min_snapshots": 2, "protect_consumers": True, "max_consumer_lag_snapshots": 100}})
    customers: dict[int, dict] = {}
    policies: dict[int, dict] = {}
    seqs: dict[int, int] = {}
    next_c, next_p = 1, 100
    snaps = [0]
    replicas = {"fast": {t: {} for t in TABLES}, "slow": {t: {} for t in TABLES}}

    for rnd in range(1, 13):
        m = rnd * 3
        if rnd % 5 != 0:  # every 5th round: no source change at all
            for _ in range(rng.randint(1, 4)):
                customers[next_c] = {"customer_id": next_c, "name": f"c{next_c}", "updated_at": ts(m)}
                next_c += 1
            for k in rng.sample(sorted(customers), min(2, len(customers))):
                customers[k] = {**customers[k], "name": f"c{k}-r{rnd}", "updated_at": ts(m)}
            if len(customers) > 3 and rng.random() < 0.6:
                customers.pop(rng.choice(sorted(customers)))
            for _ in range(rng.randint(1, 5)):
                pid = rng.choice([next_p, next_p, 100])  # sometimes re-use a (possibly deleted) id
                if pid == next_p:
                    next_p += 1
                if pid in policies:
                    continue
                seqs[pid] = seqs.get(pid, 0) + 1
                policies[pid] = {"policy_id": pid, "customer_id": rng.choice(sorted(customers)),
                                 "premium": money(rng.randint(10, 999)), "status": "A",
                                 "updated_at": ts(m), "seq": seqs[pid]}
            for k in rng.sample(sorted(policies), min(3, len(policies))):
                seqs[k] += 1
                policies[k] = {**policies[k], "premium": money(rng.randint(10, 999)),
                               "customer_id": rng.choice(sorted(customers)),  # FK migration
                               "status": rng.choice("ABC"), "updated_at": ts(m), "seq": seqs[k]}
            if len(policies) > 3 and rng.random() < 0.7:
                policies.pop(rng.choice(sorted(policies)))
        crows = list(customers.values())
        prow = list(policies.values())
        if crows and rng.random() < 0.5:
            crows.append(dict(rng.choice(crows)))  # identical duplicate across files
        write_rows(root, "customer", crows, CS, files=2)
        write_rows(root, "policy", prow, PS, files=rng.randint(1, 3))
        r = ingest(root)
        if rnd % 5 == 0:
            assert not r["committed"]
        snaps.append(store(root).latest_id())

        latest = snaps[-1]
        assert table_rows(root, "customer") == sorted(tuple(v.values()) for v in customers.values())
        assert table_rows(root, "policy") == sorted(tuple(v.values()) for v in policies.values())

        st = store(root)
        for name, every in (("fast", 1), ("slow", 5)):
            if rnd % every:
                continue
            prog = st.consumer_progress(name)
            a = prog["input_snapshot"] if prog else 0
            for t in TABLES:
                apply(replicas[name][t], net_changes(root, t, a, latest))
                assert sorted(replicas[name][t].values()) == table_rows(root, t)
            st.commit_consumer(name, latest, uuid.uuid4().hex,
                               expected_commit=prog["commit_id"] if prog else 0)

    ids = sorted(set(snaps))
    states = {s: {t: table_rows(root, t, s) for t in TABLES} for s in ids}
    for i, a in enumerate(ids):
        for b in ids[i:]:
            for t in TABLES:
                assert sorted(net_changes(root, t, a, b)) == expected_net(states[a][t], states[b][t]), (t, a, b)

    # shared state, independent progress: GC keeps what the slow consumer still needs
    slow = store(root).consumer_progress("slow")["input_snapshot"]
    latest = ids[-1]
    res = Project.load(root).maintain(expire=True, gc=True, offline=True)
    assert res["cutoff"] == min(slow, latest - 1)
    for t in TABLES:
        assert sorted(net_changes(root, t, slow, latest)) == expected_net(states[slow][t], states[latest][t])
        assert table_rows(root, t) == states[latest][t]
    if res["cutoff"] > 1:
        with pytest.raises(ConsumerBehindRetention):
            net_changes(root, "customer", 0, latest)
    assert store(root).verify() == []

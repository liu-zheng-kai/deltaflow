import pytest

from deltaflow.config import load_config
from deltaflow.errors import ConfigError
from deltaflow.sql import analyze_pipeline, analyze_sql

from .conftest import EXAMPLE


def run(cfg, sql, rk, partition_by=None):
    return analyze_sql(cfg.tables, cfg.relationships, "t", sql, rk, partition_by)


def codes(model):
    return {r.code for r in model.reasons}


# --- supported shapes -------------------------------------------------------------

def test_policy_summary_plan():
    m = analyze_pipeline(load_config(EXAMPLE), "policy_summary")
    assert m.incremental_safe, m.reasons
    assert m.anchor == "p"
    assert m.partition_key == [{"output": "policy_id", "column": "p.policy_id", "type": "BIGINT"}]
    assert m.join_order == ["p", "c", "a", "pr", "parent", "cov", "paid"]
    assert set(m.inner_core) == {"p", "c", "pr"}
    a = m.aliases
    assert (a["a"].parent, a["a"].edge_type) == ("c", "LEFT")
    assert (a["parent"].table, a["parent"].parent_base_columns, a["parent"].child_base_columns) == \
        ("policy", ["parent_policy_id"], ["policy_id"])
    assert (a["cov"].kind, a["cov"].table, a["cov"].child_base_columns) == ("aggregated", "coverage", ["policy_id"])
    assert (a["paid"].kind, a["paid"].table) == ("aggregated", "payment")
    idx = {(i["purpose"], i["table"], tuple(i["columns"])) for i in m.required_indexes}
    assert {("upward", "policy", ("customer_id",)), ("upward", "policy", ("product_id",)),
            ("upward", "policy", ("parent_policy_id",)), ("upward", "customer", ("address_id",))} <= idx
    # coverage/payment are clustered by policy_id -> no downward index needed
    assert not any(p == "downward" for p, _, _ in idx)
    assert ("primary_key", "policy", ("policy_id",)) in idx
    assert m.warnings == []
    assert m.fingerprint.startswith("sha256:")


def test_customer_portfolio_infers_anchor():
    m = analyze_pipeline(load_config(EXAMPLE), "customer_portfolio")
    assert m.incremental_safe, m.reasons
    assert m.anchor == "c"
    assert m.partition_key[0]["column"] == "c.customer_id"
    idx = {(i["purpose"], i["table"], tuple(i["columns"])) for i in m.required_indexes}
    assert ("downward", "policy", ("customer_id",)) in idx


def test_fingerprint_stable_and_sensitive(cfg):
    sql = "SELECT p.policy_id, p.status FROM policy p"
    f1 = run(cfg, sql, ["policy_id"]).fingerprint
    assert f1 == run(cfg, sql, ["policy_id"]).fingerprint
    assert f1 != run(cfg, "SELECT p.policy_id, p.policy_number FROM policy p", ["policy_id"]).fingerprint


@pytest.mark.parametrize("sql,rk,anchor", [
    # anchor rerooted inside the inner core
    ("SELECT pr.product_id, COUNT(p.policy_id) AS n FROM policy p "
     "JOIN product pr ON pr.product_id = p.product_id GROUP BY pr.product_id", ["product_id"], "pr"),
    # self join, LEFT under LEFT
    ("SELECT p.policy_id, gp.policy_number AS gp_no FROM policy p "
     "LEFT JOIN policy parent ON parent.policy_id = p.parent_policy_id "
     "LEFT JOIN policy gp ON gp.policy_id = parent.parent_policy_id", ["policy_id"], "p"),
    # residual (non-equi) predicate next to an equality
    ("SELECT p.policy_id, cv.coverage_id FROM policy p "
     "LEFT JOIN coverage cv ON cv.policy_id = p.policy_id AND cv.premium > 100", ["policy_id", "coverage_id"], "p"),
    # filtered derived table keeping original join column
    ("WITH big AS (SELECT coverage_id, policy_id AS pid FROM coverage WHERE premium > 10) "
     "SELECT p.policy_id, big.coverage_id FROM policy p LEFT JOIN big ON big.pid = p.policy_id",
     ["policy_id", "coverage_id"], "p"),
    # deterministic functions, DISTINCT, ORDER BY
    ("SELECT DISTINCT p.policy_id, UPPER(COALESCE(p.status, 'NA')) AS s FROM policy p "
     "WHERE CAST(p.policy_number AS VARCHAR) <> 'X' ORDER BY p.policy_id", ["policy_id"], "p"),
    # grouping by anchor column that is not the primary key
    ("SELECT p.status, COUNT(*) AS n, SUM(cv.premium) AS prem FROM policy p "
     "LEFT JOIN coverage cv ON cv.policy_id = p.policy_id GROUP BY p.status", ["status"], "p"),
])
def test_supported(cfg, sql, rk, anchor):
    m = run(cfg, sql, rk)
    assert m.incremental_safe, m.reasons
    assert m.anchor == anchor


def test_self_join_requires_upward_index(cfg):
    m = run(cfg, "SELECT p.policy_id, parent.status AS ps FROM policy p "
                 "LEFT JOIN policy parent ON parent.policy_id = p.parent_policy_id", ["policy_id"])
    assert {"purpose": "upward", "table": "policy", "columns": ["parent_policy_id"]} in m.required_indexes


# --- rejected shapes ----------------------------------------------------------------

J = "FROM policy p LEFT JOIN coverage cv ON cv.policy_id = p.policy_id"

REJECT = [
    ("SELECT p.policy_id FROM policy p UNION ALL SELECT q.policy_id FROM policy q", ["policy_id"], None, "SET_OPERATION"),
    ("SELECT p.policy_id FROM policy p LIMIT 10", ["policy_id"], None, "LIMIT"),
    ("SELECT p.policy_id, ROW_NUMBER() OVER (ORDER BY p.policy_id) AS rn FROM policy p", ["policy_id"], None,
     "WINDOW_FUNCTION"),
    ("SELECT p.policy_id FROM policy p QUALIFY ROW_NUMBER() OVER (PARTITION BY p.policy_id) = 1", ["policy_id"],
     None, "WINDOW_FUNCTION"),
    ("SELECT x.policy_id FROM read_parquet('x.parquet') x", ["policy_id"], None, "EXTERNAL_TABLE_FUNCTION"),
    ("SELECT p.policy_id FROM policy p RIGHT JOIN customer c ON c.customer_id = p.customer_id", ["policy_id"],
     None, "UNSUPPORTED_JOIN_TYPE"),
    ("SELECT p.policy_id FROM policy p FULL OUTER JOIN customer c ON c.customer_id = p.customer_id",
     ["policy_id"], None, "UNSUPPORTED_JOIN_TYPE"),
    ("SELECT p.policy_id, pr.product_name FROM policy p CROSS JOIN product pr", ["policy_id"], None,
     "UNSUPPORTED_JOIN_TYPE"),
    ("SELECT p.policy_id, pr.product_name FROM policy p, product pr WHERE pr.product_id = p.product_id",
     ["policy_id"], None, "UNSUPPORTED_JOIN_TYPE"),
    ("SELECT p.policy_id FROM policy p JOIN coverage cv ON cv.premium > p.policy_id", ["policy_id"], None,
     "NON_EQUI_JOIN"),
    ("SELECT p.policy_id FROM policy p JOIN customer c ON c.customer_id = p.customer_id "
     "JOIN coverage cv ON cv.policy_id = p.policy_id AND cv.coverage_id = c.customer_id", ["policy_id"], None,
     "JOIN_REFERENCES_MULTIPLE_ALIASES"),
    ("SELECT p.policy_id, a.city FROM policy p LEFT JOIN customer c ON c.customer_id = p.customer_id "
     "JOIN address a ON a.address_id = c.address_id", ["policy_id"], None, "INNER_JOIN_ON_NULLABLE_SIDE"),
    ("SELECT COUNT(*) AS n FROM policy p", ["n"], None, "GLOBAL_AGGREGATE"),
    ("SELECT p.policy_id FROM policy p HAVING COUNT(*) > 1", ["policy_id"], None, "GLOBAL_AGGREGATE"),
    ("SELECT p.policy_id, p.status, COUNT(*) AS n FROM policy p GROUP BY GROUPING SETS ((p.policy_id), (p.status))",
     ["policy_id"], None, "GROUPING_SETS"),
    ("SELECT p.policy_id, p.status, COUNT(*) AS n FROM policy p GROUP BY ROLLUP (p.policy_id, p.status)",
     ["policy_id"], None, "GROUPING_SETS"),
    ("SELECT p.policy_id, p.status, COUNT(*) AS n FROM policy p GROUP BY CUBE (p.policy_id, p.status)",
     ["policy_id"], None, "GROUPING_SETS"),
    ("SELECT p.policy_id FROM policy p WHERE p.customer_id IN (SELECT c.customer_id FROM customer c)",
     ["policy_id"], None, "SUBQUERY"),
    ("SELECT p.policy_id, (SELECT MAX(c.customer_id) FROM customer c) AS m FROM policy p", ["policy_id"], None,
     "SUBQUERY"),
    ("SELECT p.policy_id FROM policy p WHERE EXISTS (SELECT 1 FROM customer c WHERE c.customer_id = p.customer_id)",
     ["policy_id"], None, "SUBQUERY"),
    (f"SELECT p.policy_id, AVG(cv.premium) AS a {J} GROUP BY p.policy_id", ["policy_id"], None,
     "NONDETERMINISTIC_AGGREGATE"),
    (f"SELECT p.policy_id, SUM(cv.rate) AS r {J} GROUP BY p.policy_id", ["policy_id"], None,
     "FLOAT_AGGREGATE_ORDER_SENSITIVE"),
    (f"SELECT p.policy_id, SUM(cv.rate * 2) AS r {J} GROUP BY p.policy_id", ["policy_id"], None,
     "FLOAT_AGGREGATE_ORDER_SENSITIVE"),
    (f"SELECT p.policy_id, STRING_AGG(cv.coverage_type, ',') AS t {J} GROUP BY p.policy_id", ["policy_id"], None,
     "ORDER_SENSITIVE_AGGREGATE"),
    ("SELECT p.policy_id, now() AS t FROM policy p", ["policy_id"], None, "NONDETERMINISTIC_FUNCTION"),
    ("SELECT p.policy_id, random() AS r FROM policy p", ["policy_id"], None, "NONDETERMINISTIC_FUNCTION"),
    ("SELECT p.policy_id, my_udf(p.status) AS u FROM policy p", ["policy_id"], None, "UNKNOWN_FUNCTION"),
    ("SELECT p.policy_id, cv.coverage_id FROM policy p JOIN coverage cv ON cv.policy_id = p.policy_id",
     ["coverage_id"], [("p", "policy_id")], "PARTITION_KEY_NOT_IN_RESULT_KEY"),
    ("SELECT cv.coverage_id FROM policy p JOIN coverage cv ON cv.policy_id = p.policy_id",
     ["coverage_id"], [("p", "policy_id")], "PARTITION_KEY_NOT_IN_OUTPUT"),
    (f"SELECT p.policy_id, cv.coverage_id {J}", ["policy_id", "coverage_id"], [("cv", "coverage_id")],
     "ANCHOR_ON_NULLABLE_SIDE"),
    ("SELECT p.score, COUNT(*) AS n FROM policy p GROUP BY p.score", ["score"], None, "FLOAT_PARTITION_KEY"),
    ("SELECT p.policy_id, c.full_name FROM policy p JOIN customer c ON c.customer_id = p.legacy_customer_ref",
     ["policy_id"], None, "JOIN_TYPE_MISMATCH"),
    ("SELECT p.policy_id, cv.coverage_id FROM policy p JOIN coverage cv ON cv.policy_id = p.policy_id "
     "AND cv.rate > p.score", ["policy_id", "coverage_id"], None, None),  # residual float compare is fine
    ("SELECT p.policy_id FROM policy p JOIN coverage cv ON cv.rate = p.score", ["policy_id"], None,
     "FLOAT_JOIN_KEY"),
    ("WITH x AS (SELECT policy_id + 0 AS pid, premium FROM coverage) "
     "SELECT p.policy_id, x.premium FROM policy p LEFT JOIN x ON x.pid = p.policy_id", ["policy_id"], None,
     "UNSUPPORTED_DERIVED_TABLE"),
    ("WITH x AS (SELECT CAST(policy_id AS BIGINT) AS policy_id, premium FROM coverage) "
     "SELECT p.policy_id, x.premium FROM policy p LEFT JOIN x ON x.policy_id = p.policy_id", ["policy_id"], None,
     "UNSUPPORTED_DERIVED_TABLE"),
    ("WITH g AS (SELECT policy_id, COUNT(*) AS n FROM coverage GROUP BY policy_id) "
     "SELECT p.policy_id, g.n, pp.policy_number FROM policy p JOIN g ON g.policy_id = p.policy_id "
     "LEFT JOIN policy pp ON pp.policy_id = g.policy_id", ["policy_id"], None, "UNSUPPORTED_DERIVED_TABLE"),
    ("WITH g AS (SELECT COUNT(*) AS n, MAX(policy_id) AS policy_id FROM coverage) "
     "SELECT p.policy_id, g.n FROM policy p LEFT JOIN g ON g.policy_id = p.policy_id", ["policy_id"], None,
     "GLOBAL_AGGREGATE"),
    ("WITH RECURSIVE r AS (SELECT policy_id FROM policy) SELECT r.policy_id FROM r", ["policy_id"], None,
     "RECURSIVE_CTE"),
]


@pytest.mark.parametrize("sql,rk,partition_by,code", REJECT)
def test_rejected(cfg, sql, rk, partition_by, code):
    m = run(cfg, sql, rk, partition_by)
    if code is None:
        assert m.incremental_safe, m.reasons
    else:
        assert not m.incremental_safe
        assert code in codes(m), m.reasons


# --- hard errors ----------------------------------------------------------------------

@pytest.mark.parametrize("sql,rk,msg", [
    ("SELECT n.x FROM nope n", ["x"], "unknown table"),
    ("SELECT p.nope FROM policy p", ["nope"], "cannot resolve"),
    ("SELECT p.policy_id FROM policy p", ["missing"], "result_key"),
    ("SELECT 1 AS a; SELECT 2 AS a", ["a"], "exactly one"),
    ("DELETE FROM policy", ["a"], "SELECT"),
    ("SELEC broken", ["a"], None),
])
def test_hard_errors(cfg, sql, rk, msg):
    with pytest.raises(ConfigError, **({"match": msg} if msg else {})):
        run(cfg, sql, rk)


def test_unknown_partition_alias(cfg):
    with pytest.raises(ConfigError, match="partition_by alias"):
        run(cfg, "SELECT p.policy_id FROM policy p", ["policy_id"], [("zz", "policy_id")])


def test_undeclared_relationship_warning(cfg):
    m = run(cfg, "SELECT p.policy_id, c.full_name FROM policy p "
                 "LEFT JOIN customer c ON c.address_id = p.product_id", ["policy_id"])
    assert m.incremental_safe
    assert [w.code for w in m.warnings] == ["UNDECLARED_RELATIONSHIP"]

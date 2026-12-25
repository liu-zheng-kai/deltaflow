import duckdb
import pyarrow.parquet as pq
import pytest

from deltaflow.types import canonical_type, cast_select_sql, is_float, is_sum_safe


@pytest.mark.parametrize("raw,expected", [
    ("int", "INTEGER"), ("bigint", "BIGINT"), ("real", "FLOAT"), ("double", "DOUBLE"),
    ("decimal(12,2)", "DECIMAL(12,2)"), ("varchar", "VARCHAR"), ("text", "VARCHAR"),
    ("timestamptz", "TIMESTAMP WITH TIME ZONE"), ("date", "DATE"), ("boolean", "BOOLEAN"),
])
def test_canonical_type(raw, expected):
    assert canonical_type(raw) == expected


@pytest.mark.parametrize("bad", ["NOTATYPE", "BIGINT); DROP TABLE x; --", "", "INT[]x"])
def test_canonical_type_rejects(bad):
    with pytest.raises(ValueError):
        canonical_type(bad)


def test_type_predicates():
    assert is_float("DOUBLE") and is_float("FLOAT") and not is_float("DECIMAL(12,2)")
    assert is_sum_safe("BIGINT") and is_sum_safe("DECIMAL(38,10)")
    assert not is_sum_safe("DOUBLE") and not is_sum_safe("VARCHAR")


SCHEMA = {
    "c_bigint": "BIGINT", "c_int": "INTEGER", "c_dec": "DECIMAL(12,2)", "c_dec38": "DECIMAL(38,10)",
    "c_str": "VARCHAR", "c_date": "DATE", "c_ts": "TIMESTAMP", "c_tstz": "TIMESTAMP WITH TIME ZONE",
    "c_bool": "BOOLEAN", "c_dbl": "DOUBLE",
}


def test_parquet_round_trip_duckdb_and_pyarrow(tmp_path):
    """Both read paths (DuckDB direct, pyarrow + canonical CAST) give identical types and rows."""
    path = (tmp_path / "t.parquet").as_posix().replace("'", "''")
    con = duckdb.connect()
    cols = ", ".join(f"{c} {t}" for c, t in SCHEMA.items())
    con.execute(f"CREATE TABLE t ({cols})")
    con.execute("""INSERT INTO t VALUES
        (9007199254740993, -2147483648, 12345.67, '12345678901234567890.0123456789', 'héllo',
         DATE '2026-12-25', TIMESTAMP '2026-12-25 10:11:12.123456',
         TIMESTAMPTZ '2026-12-25 10:11:12.123456+00', true, 1.5),
        (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
        (0, 0, -0.01, 0, '', DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00',
         TIMESTAMPTZ '1970-01-01 00:00:00+00', false, -0.0)""")
    con.execute(f"COPY t TO '{path}' (FORMAT PARQUET)")

    direct = con.sql(f"SELECT * FROM read_parquet('{path}')")
    assert [str(t) for t in direct.types] == list(SCHEMA.values())

    con.register("arrow_t", pq.read_table(path))
    casted_sql = cast_select_sql("arrow_t", SCHEMA)
    casted = con.sql(casted_sql)
    assert [str(t) for t in casted.types] == list(SCHEMA.values())

    diff = con.execute(f"""SELECT count(*) FROM (
        (SELECT * FROM t EXCEPT ALL {casted_sql})
        UNION ALL
        ({casted_sql} EXCEPT ALL SELECT * FROM t))""").fetchone()[0]
    assert diff == 0
    assert con.execute(f"SELECT count(*) FROM ({casted_sql})").fetchone()[0] == 3

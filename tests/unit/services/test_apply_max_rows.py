import pytest
from sqlshield.models import MDatabase

from terno_dbi.services.shield import apply_max_rows, generate_native_sql


@pytest.mark.parametrize("dialect, sql, expected", [
    ("postgres", "SELECT * FROM t", "SELECT * FROM t LIMIT 5"),
    ("postgres", "SELECT * FROM t;", "SELECT * FROM t LIMIT 5"),
    ("postgres", "SELECT * FROM t LIMIT 3", "SELECT * FROM t LIMIT 3"),
    ("postgres", "SELECT * FROM t LIMIT 5", "SELECT * FROM t LIMIT 5"),
    ("postgres", "SELECT * FROM t LIMIT 100", "SELECT * FROM t LIMIT 5"),
    ("postgres", "SELECT * FROM t LIMIT 100 OFFSET 10", "SELECT * FROM t LIMIT 5 OFFSET 10"),
    ("postgres", "SELECT * FROM t LIMIT ALL", "SELECT * FROM t LIMIT 5"),
    ("postgres", "WITH x AS (SELECT * FROM t) SELECT COUNT(*) FROM x",
     "WITH x AS (SELECT * FROM t) SELECT COUNT(*) FROM x LIMIT 5"),
    ("postgres", "SELECT 1 FROM t UNION SELECT 2 FROM t",
     "SELECT 1 FROM t UNION SELECT 2 FROM t LIMIT 5"),
    ("postgres", "SELECT * FROM (SELECT * FROM t LIMIT 100) AS s",
     "SELECT * FROM (SELECT * FROM t LIMIT 100) AS s LIMIT 5"),
    ("tsql", "WITH x AS (SELECT * FROM t) SELECT * FROM x",
     "WITH x AS (SELECT * FROM t) SELECT TOP 5 * FROM x"),
    ("tsql", "SELECT TOP 3 * FROM t", "SELECT TOP 3 * FROM t"),
    ("tsql", "SELECT TOP 100 * FROM t", "SELECT TOP 5 * FROM t"),
    ("oracle", "SELECT * FROM t", "SELECT * FROM t FETCH FIRST 5 ROWS ONLY"),
    ("oracle", "SELECT * FROM t FETCH FIRST 3 ROWS ONLY", "SELECT * FROM t FETCH FIRST 3 ROWS ONLY"),
    ("oracle", "SELECT * FROM t FETCH FIRST 100 ROWS ONLY", "SELECT * FROM t FETCH FIRST 5 ROWS ONLY"),
    ("mysql", "SELECT * FROM t", "SELECT * FROM t LIMIT 5"),
    ("sqlite", "SELECT * FROM t", "SELECT * FROM t LIMIT 5"),
    (None, "SELECT * FROM t", "SELECT * FROM t LIMIT 5"),
    ("", "SELECT * FROM t", "SELECT * FROM t LIMIT 5"),
])
def test_limit_is_set_on_the_query_itself(dialect, sql, expected):
    assert apply_max_rows(sql, 5, dialect) == expected


@pytest.mark.parametrize("sql", [
    "DELETE FROM t",
    "UPDATE t SET a = 1",
    "INSERT INTO t VALUES (1)",
    "DROP TABLE t",
    "SELECT 1; DROP TABLE t",
    "SELECT 1; SELECT 2",
    "SELECT * FROM (",
])
def test_non_query_or_unreadable_sql_is_passed_through_unchanged(sql):
    assert apply_max_rows(sql, 5, "postgres") == sql


def test_unknown_dialect_is_passed_through_unchanged():
    assert apply_max_rows("SELECT * FROM t", 5, "no_such_dialect") == "SELECT * FROM t"


def test_never_wraps_the_query():
    out = apply_max_rows("WITH x AS (SELECT 1) SELECT * FROM x;", 5, "postgres")
    assert "__query_wrapper" not in out
    assert out.startswith("WITH x AS")


def _mdb():
    tables = {"patients": {"name": "patients", "public_name": "patients", "description": ""}}
    columns = {"patients": [
        {"name": "id", "pub_name": "id", "type": "INTEGER",
         "primary_key": "", "nullable": "", "desc": ""},
        {"name": "sex", "pub_name": "sex", "type": "TEXT",
         "primary_key": "", "nullable": "", "desc": ""},
    ]}
    return MDatabase.from_data(tables, columns, {"patients": []})


@pytest.mark.parametrize("sql", [
    'WITH t AS (SELECT * FROM "patients") SELECT COUNT(*) AS n FROM t',
    'SELECT COUNT(*) AS n FROM "patients";',
    'SELECT * FROM "patients" LIMIT 100',
])
def test_limited_query_passes_the_shield(sql):
    result = generate_native_sql(_mdb(), apply_max_rows(sql, 5, "postgres"), "postgres")
    assert result["status"] == "success", result
    assert "LIMIT 5" in result["native_sql"]


def test_limited_write_is_still_rejected_by_the_shield():
    sql = "WITH t AS (DELETE FROM patients RETURNING *) SELECT * FROM t"
    result = generate_native_sql(_mdb(), apply_max_rows(sql, 5, "postgres"), "postgres")
    assert result["status"] == "error"

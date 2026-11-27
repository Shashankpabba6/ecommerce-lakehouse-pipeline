import pytest
import yaml

from pipeline.quality import DataQualityError, build_query, run_checks


@pytest.mark.parametrize("check,expected_name", [
    ({"table": "t", "check": "not_null", "column": "a"}, "not_null(a)"),
    ({"table": "t", "check": "unique", "column": ["a", "b"]}, "unique(a, b)"),
    ({"table": "t", "check": "accepted_values", "column": "s", "values": ["x"]}, "accepted_values(s)"),
    ({"table": "t", "check": "range", "column": "p", "min": 0}, "range(p)"),
])
def test_build_query_names(check, expected_name):
    name, sql = build_query(check)
    assert name == expected_name
    assert sql.lower().startswith("select")


def test_unknown_check_type():
    with pytest.raises(ValueError):
        build_query({"table": "t", "check": "vibes"})


def _spec(tmp_path, checks):
    f = tmp_path / "q.yaml"
    f.write_text(yaml.safe_dump({"checks": checks}))
    return f


def test_error_check_raises_and_warn_does_not(con, tmp_path):
    con.execute("create table silver.t as select * from (values (1, 'a'), (1, 'b'), (null, 'c')) v(id, s)")
    warn_only = _spec(tmp_path, [{"table": "silver.t", "check": "not_null", "column": "id", "severity": "warn"}])
    res = run_checks(con, warn_only, "r1")
    assert res[0].passed is False and res[0].failing_rows == 1

    blocking = _spec(tmp_path, [{"table": "silver.t", "check": "unique", "column": "id", "severity": "error"}])
    with pytest.raises(DataQualityError):
        run_checks(con, blocking, "r2")

    logged = con.execute("select count(*) from ops.dq_results").fetchone()[0]
    assert logged == 2


def test_missing_table_is_a_failure_not_a_crash(con, tmp_path):
    spec = _spec(tmp_path, [{"table": "silver.nope", "check": "row_count", "min": 1, "severity": "warn"}])
    res = run_checks(con, spec, "r")
    assert not res[0].passed and res[0].failing_rows == -1

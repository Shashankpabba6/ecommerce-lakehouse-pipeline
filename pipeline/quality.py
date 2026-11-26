"""Declarative data quality checks (a small dbt-tests / great-expectations style runner)."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import yaml

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    pass


@dataclass
class CheckResult:
    table: str
    name: str
    severity: str
    passed: bool
    failing_rows: int
    detail: str = ""


def _cols(column) -> list[str]:
    return column if isinstance(column, list) else [column]


def build_query(check: dict) -> tuple[str, str]:
    """Return (check name, SQL that selects the *failing* rows)."""
    t, kind = check["table"], check["check"]
    if kind == "not_null":
        c = check["column"]
        return f"not_null({c})", f"select * from {t} where {c} is null"
    if kind == "unique":
        cols = ", ".join(_cols(check["column"]))
        return f"unique({cols})", f"select {cols} from {t} group by {cols} having count(*) > 1"
    if kind == "accepted_values":
        c = check["column"]
        vals = ", ".join(f"'{v}'" for v in check["values"])
        return f"accepted_values({c})", f"select * from {t} where {c} is not null and {c} not in ({vals})"
    if kind == "range":
        c = check["column"]
        conds = []
        if "min" in check:
            conds.append(f"{c} < {check['min']}")
        if "max" in check:
            conds.append(f"{c} > {check['max']}")
        return f"range({c})", f"select * from {t} where {' or '.join(conds)}"
    if kind == "relationship":
        c, rt, rc = check["column"], check["to_table"], check["to_column"]
        return (f"relationship({c}->{rt}.{rc})",
                f"select * from {t} a where a.{c} is not null and not exists "
                f"(select 1 from {rt} b where b.{rc} = a.{c})")
    if kind == "row_count":
        return (f"row_count>={check.get('min', 1)}",
                f"select 1 from (select count(*) n from {t}) where n < {check.get('min', 1)}")
    if kind == "custom_sql":
        return check["name"], check["sql"]
    raise ValueError(f"unknown check type: {kind}")


def run_checks(con, quality_file: Path, run_id: str) -> list[CheckResult]:
    spec = yaml.safe_load(Path(quality_file).read_text())["checks"]
    results = []
    now = datetime.now()
    for chk in spec:
        name, sql = build_query(chk)
        sev = chk.get("severity", "error")
        try:
            n = con.execute(f"select count(*) from ({sql})").fetchone()[0]
            res = CheckResult(chk["table"], name, sev, n == 0, n)
        except Exception as e:  # missing table etc. counts as a failure, not a crash
            res = CheckResult(chk["table"], name, sev, False, -1, str(e).splitlines()[0])
        results.append(res)
        con.execute(
            "insert into ops.dq_results values (?, ?, ?, ?, ?, ?, ?, ?)",
            [run_id, now, res.table, res.name, res.severity, res.passed, res.failing_rows, res.detail],
        )

    failed = [r for r in results if not r.passed]
    for r in failed:
        log.warning("DQ %s %s.%s failing_rows=%s %s", r.severity.upper(), r.table, r.name, r.failing_rows, r.detail)
    log.info("DQ: %d/%d checks passed", len(results) - len(failed), len(results))

    blocking = [r for r in failed if r.severity == "error"]
    if blocking:
        raise DataQualityError(", ".join(f"{r.table}.{r.name}" for r in blocking))
    return results

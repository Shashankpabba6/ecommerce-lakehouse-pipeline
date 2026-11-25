"""Silver (incremental) and gold (rebuild) transformations, executed in DuckDB."""
from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from .state import StateStore

log = logging.getLogger(__name__)


def _render(sql_path: Path, **params) -> str:
    sql = sql_path.read_text()
    for k, v in params.items():
        sql = sql.replace("{" + k + "}", str(v))
    return sql


def _quote_list(values: list[str]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def ensure_schema(con: duckdb.DuckDBPyConnection, sql_dir: Path) -> None:
    con.execute((sql_dir / "silver" / "00_ddl.sql").read_text())


def _bronze_has_column(con, bronze: Path, table: str, column: str) -> bool:
    cols = con.execute(
        f"describe select * from read_parquet('{bronze}/{table}/*/*.parquet', union_by_name = true)"
    ).fetchall()
    return any(c[0] == column for c in cols)


def build_silver(con, bronze: Path, sql_dir: Path, state: StateStore, full_refresh: bool = False) -> list[str]:
    bronze_batches = state.processed_batches("bronze")
    done = set() if full_refresh else state.processed_batches("silver")
    todo = sorted(bronze_batches - done)
    if not todo:
        log.info("silver: nothing new")
        return []

    if full_refresh:
        for t in ("orders", "order_items", "customers", "products", "events"):
            con.execute(f"delete from silver.{t}")

    silver = sql_dir / "silver"
    batches = _quote_list(todo)
    device_expr = "device" if _bronze_has_column(con, bronze, "events", "device") else "cast(null as varchar)"

    con.execute("begin transaction")
    try:
        con.execute(_render(silver / "orders.sql", bronze=bronze, batches=batches))
        con.execute(_render(silver / "order_items.sql", bronze=bronze, batches=batches))
        con.execute(_render(silver / "products.sql", bronze=bronze, batches=batches))
        con.execute(_render(silver / "events.sql", bronze=bronze, batches=batches, device_expr=device_expr))
        # SCD2 must see snapshots in order, one at a time
        for b in todo:
            con.execute(_render(silver / "customers_scd2.sql", bronze=bronze, batch=b))
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise

    state.mark_processed("silver", todo)
    log.info("silver <- %d batch(es): %s..%s", len(todo), todo[0], todo[-1])
    return todo


def build_gold(con, sql_dir: Path, inactivity_minutes: int = 30) -> list[str]:
    built = []
    for f in sorted((sql_dir / "gold").glob("*.sql")):
        con.execute(_render(f, inactivity_minutes=inactivity_minutes))
        built.append(f.stem)
    log.info("gold rebuilt: %s", ", ".join(built))
    return built


def export_gold(con, exports: Path) -> list[Path]:
    exports.mkdir(parents=True, exist_ok=True)
    tables = [r[0] for r in con.execute(
        "select table_name from information_schema.tables where table_schema = 'gold' order by 1"
    ).fetchall()]
    out = []
    for t in tables:
        p = exports / f"{t}.parquet"
        con.execute(f"copy gold.{t} to '{p}' (format parquet)")
        out.append(p)
    return out

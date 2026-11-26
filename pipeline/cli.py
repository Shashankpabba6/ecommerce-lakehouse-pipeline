"""Command line entry point.

    python -m pipeline.cli generate --start 2026-09-01 --days 14
    python -m pipeline.cli run
    python -m pipeline.cli report
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import date

import duckdb

from . import generate as gen
from .config import load_settings
from .dag import DAG
from .ingest import run_ingestion
from .quality import run_checks
from .state import StateStore
from .transform import build_gold, build_silver, ensure_schema, export_gold

log = logging.getLogger("pipeline")


def build_dag(settings, con, state: StateStore, full_refresh: bool = False) -> DAG:
    p = settings.paths
    run_ref = {}

    def record(run_id, task, status, attempts, start, end, error):
        run_ref["id"] = run_id
        con.execute("insert into ops.pipeline_runs values (?, ?, ?, ?, ?, ?, ?)",
                    [run_id, task, status, attempts, start, end, error])

    dag = DAG("ecommerce_lakehouse",
              max_retries=settings.runner.get("max_retries", 0),
              retry_delay=settings.runner.get("retry_delay_seconds", 0),
              on_task_end=record)
    dag.add("ingest_bronze", lambda: run_ingestion(p.landing, p.bronze, state, full_refresh))
    dag.add("build_silver", lambda: build_silver(con, p.bronze, settings.sql_dir, state, full_refresh),
            deps=["ingest_bronze"])
    dag.add("build_gold", lambda: build_gold(con, settings.sql_dir,
                                             settings.sessionization.get("inactivity_minutes", 30)),
            deps=["build_silver"])
    dag.add("data_quality", lambda: run_checks(con, settings.quality_file, run_ref.get("id", "adhoc")),
            deps=["build_gold"])
    dag.add("export_gold", lambda: export_gold(con, p.exports), deps=["data_quality"])
    return dag


def connect(settings) -> duckdb.DuckDBPyConnection:
    settings.paths.warehouse.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.paths.warehouse))
    ensure_schema(con, settings.sql_dir)
    return con


def cmd_generate(args, settings):
    written = gen.generate(settings.paths.landing, date.fromisoformat(args.start), args.days, settings.generator)
    print(f"wrote {len(written)} batch(es) to {settings.paths.landing}: {written[0]} .. {written[-1]}")


def cmd_run(args, settings):
    con = connect(settings)
    state = StateStore(settings.paths.state)
    status = build_dag(settings, con, state, args.full_refresh).run()
    width = max(map(len, status))
    for task, st in status.items():
        print(f"  {task:<{width}}  {st}")
    con.close()
    return 0 if all(s == "success" for s in status.values()) else 1


def cmd_report(args, settings):
    con = connect(settings)
    print(con.sql("select * from gold.daily_kpis order by day desc limit 14").df().to_string(index=False))
    print()
    print(con.sql("""
        select customer_country, count(*) orders, round(sum(net_revenue), 2) net_revenue
        from gold.fct_orders group by 1 order by 3 desc
    """).df().to_string(index=False))
    print()
    print(con.sql("""
        select run_id, task, status, attempts, round(epoch(ended_at - started_at), 2) secs
        from ops.pipeline_runs
        where run_id = (select max(run_id) from ops.pipeline_runs)
        order by started_at
    """).df().to_string(index=False))
    con.close()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="pipeline")
    ap.add_argument("--config", default=None)
    ap.add_argument("-v", "--verbose", action="store_true")
    sub = ap.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="simulate source exports into the landing zone")
    g.add_argument("--start", default=gen.EPOCH.isoformat())
    g.add_argument("--days", type=int, default=14)

    r = sub.add_parser("run", help="run the pipeline DAG on whatever is new in landing")
    r.add_argument("--full-refresh", action="store_true", help="reprocess every batch from scratch")

    sub.add_parser("report", help="print gold KPIs and the last run log")

    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s", datefmt="%H:%M:%S")
    settings = load_settings(args.config)
    return {"generate": cmd_generate, "run": cmd_run, "report": cmd_report}[args.cmd](args, settings) or 0


if __name__ == "__main__":
    sys.exit(main())

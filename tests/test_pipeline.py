"""End-to-end: generate -> bronze -> silver -> gold on a small synthetic feed."""
from datetime import date

import pandas as pd

from pipeline import generate as gen
from pipeline.ingest import run_ingestion
from pipeline.quality import run_checks
from pipeline.transform import build_gold, build_silver


def _run(settings, con, state):
    p = settings.paths
    run_ingestion(p.landing, p.bronze, state)
    build_silver(con, p.bronze, settings.sql_dir, state)
    build_gold(con, settings.sql_dir)


def _count(con, table):
    return con.execute(f"select count(*) from {table}").fetchone()[0]


def test_end_to_end_and_dq(settings, con, state, small_gen):
    gen.generate(settings.paths.landing, gen.EPOCH, 4, small_gen)
    _run(settings, con, state)
    assert _count(con, "gold.fct_orders") > 0
    assert _count(con, "gold.sessions") > 0
    run_checks(con, settings.quality_file, "test")  # raises on any error-level failure


def test_rerun_is_idempotent(settings, con, state, small_gen):
    gen.generate(settings.paths.landing, gen.EPOCH, 3, small_gen)
    _run(settings, con, state)
    before = {t: _count(con, t) for t in ("silver.orders", "silver.events", "silver.customers")}
    _run(settings, con, state)  # nothing new -> nothing changes
    assert before == {t: _count(con, t) for t in before}


def test_incremental_matches_full_load(settings, con, state, small_gen, tmp_path):
    # load in two increments
    gen.generate(settings.paths.landing, gen.EPOCH, 3, small_gen)
    _run(settings, con, state)
    gen.generate(settings.paths.landing, date(2026, 9, 4), 3, small_gen)
    _run(settings, con, state)
    inc = con.execute("select order_id, status, updated_at from silver.orders order by 1").df()

    # vs. one go
    build_silver(con, settings.paths.bronze, settings.sql_dir, state, full_refresh=True)
    full = con.execute("select order_id, status, updated_at from silver.orders order by 1").df()
    pd.testing.assert_frame_equal(inc, full)


def test_order_upsert_keeps_latest_status(settings, con, state, small_gen):
    gen.generate(settings.paths.landing, gen.EPOCH, 6, small_gen)
    _run(settings, con, state)
    # every order id appears exactly once and none of them went backwards to 'placed'
    # after the bronze history shows a later 'delivered'
    regressions = con.execute(f"""
        with hist as (
            select order_id, lower(status) status, cast(updated_at as timestamp) ts
            from read_parquet('{settings.paths.bronze}/orders/*/*.parquet')
        ),
        latest as (select order_id, arg_max(status, ts) status from hist group by 1)
        select count(*) from latest l join silver.orders s using (order_id) where l.status <> s.status
    """).fetchone()[0]
    assert regressions == 0


def test_scd2_point_in_time(settings, con, state, small_gen):
    gen.generate(settings.paths.landing, gen.EPOCH, 8, small_gen)
    _run(settings, con, state)
    changed = con.execute("""
        select customer_id from silver.customers group by 1 having count(*) > 1 limit 1
    """).fetchone()
    assert changed, "expected at least one customer to change attributes over 8 days"
    versions = con.execute("""
        select valid_from, valid_to, is_current from silver.customers
        where customer_id = ? order by valid_from
    """, [changed[0]]).fetchall()
    # contiguous, non-overlapping, exactly one open version
    for (_, to_a, _), (from_b, _, _) in zip(versions, versions[1:]):
        assert to_a == from_b
    assert [v[2] for v in versions].count(True) == 1
    assert versions[-1][1] == date(9999, 12, 31)


def test_sessionization_gap(settings, con, small_gen):
    con.execute("""
        insert into silver.events values
        ('e1','u1','page_view', timestamp '2026-09-01 10:00:00', date '2026-09-01', '/', null, 'web', date '2026-09-01', false),
        ('e2','u1','add_to_cart', timestamp '2026-09-01 10:20:00', date '2026-09-01', '/product', 'P1', 'web', date '2026-09-01', false),
        ('e3','u1','page_view', timestamp '2026-09-01 11:30:00', date '2026-09-01', '/', null, 'web', date '2026-09-01', false)
    """)
    build_gold(con, settings.sql_dir, inactivity_minutes=30)
    rows = con.execute("select events, reached_cart from gold.sessions where user_id='u1' order by session_start").fetchall()
    assert rows == [(2, True), (1, False)]

# E-commerce Lakehouse Pipeline

An incremental **bronze → silver → gold** ELT pipeline for a (simulated) online shop, built on
**DuckDB + Parquet** and fully containerised with Docker. It handles the things that make real feeds annoying:
duplicate rows, upserts from status changes, late-arriving events, schema drift and slowly changing
customer attributes. Data-quality gates sit in front of anything that gets published.

```mermaid
flowchart LR
    subgraph src[Source exports - daily]
        A1[orders.csv]:::f
        A2[order_items.csv]:::f
        A3[customers.csv snapshot]:::f
        A4[products.csv]:::f
        A5[events.jsonl clickstream]:::f
    end
    src -->|_SUCCESS marker| B[(Bronze<br/>raw parquet<br/>partitioned by batch_date)]
    B -->|incremental merge| S[(Silver<br/>typed, deduped<br/>SCD2 customers)]
    S -->|rebuild| G[(Gold<br/>facts, dims, sessions, KPIs)]
    G --> DQ{Data quality<br/>checks}
    DQ -->|pass| E[gold/*.parquet exports]
    DQ -->|error| X[run fails,<br/>nothing exported]
    classDef f fill:#eef,stroke:#99c
```

## What's in here

| Layer | What happens | Where |
|---|---|---|
| **Landing** | Generator writes one folder per day, plus a `_SUCCESS` marker when the export is complete | `pipeline/generate.py` |
| **Bronze** | Files land as Parquet, every column kept as text, with `_source_file` / `_ingested_at` lineage. Partition overwrite makes re-ingestion idempotent | `pipeline/ingest.py` |
| **Silver** | Typing, trimming, dedup, `MERGE`-style upserts (latest `updated_at` wins), SCD Type 2 for customers, late-event flagging, schema-drift handling | `sql/silver/*.sql` |
| **Gold** | `dim_customer`, `dim_product`, `fct_orders` (point-in-time customer join), `sessions` (30 min inactivity sessionization), `daily_kpis`, `customer_ltv` | `sql/gold/*.sql` |
| **Quality** | YAML contract: not_null, unique, accepted_values, range, relationships, row_count, custom SQL. `error` blocks the run, `warn` just logs. Results go to `ops.dq_results` | `config/quality.yaml`, `pipeline/quality.py` |
| **Orchestration** | Small DAG runner (topological sort, retries, upstream-failed propagation, run log in `ops.pipeline_runs`). An equivalent Airflow DAG is in `dags/` | `pipeline/dag.py` |

### The messy parts the generator throws at the pipeline

- **Upserts**: an order is re-exported every time it moves `placed → shipped → delivered (→ returned)`. Silver keeps
  the newest version and an older export can never overwrite a newer one.
- **Duplicates**: ~2% of order rows and tracker events are repeated.
- **Dirty values**: `"$4.99"` instead of `4.99`, `DELIVERED` vs `delivered`, `in` vs `IN`.
- **Late data**: ~5% of clickstream sessions show up in the next day's batch (`is_late = true`).
- **Schema drift**: from 2026-09-20 the tracker starts sending a `device` field. Bronze reads with
  `union_by_name`, and silver fills `null` for older batches instead of failing.
- **SCD2**: customers change email / country / segment. `fct_orders` joins on
  `order_date between valid_from and valid_to`, so revenue stays attributed to the country the customer
  was in *when they ordered*.

## Running it

Everything runs in Docker, so there's nothing to install locally besides Docker.

```bash
make demo     # builds the image, generates 3 weeks of data, runs the DAG, adds 7 more days, runs again incrementally
make report   # prints gold.daily_kpis + revenue by country + last run log
make test     # pytest inside the container
```

Or step by step:

```bash
docker compose build
docker compose run --rm pipeline generate --start 2026-09-01 --days 14
docker compose run --rm pipeline                 # incremental run
docker compose run --rm pipeline run --full-refresh
docker compose run --rm report
```

Without Docker:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m pipeline.cli generate --days 14
python -m pipeline.cli run
python -m pipeline.cli report
```

The warehouse ends up in `data/warehouse.duckdb`, so you can open it with the DuckDB CLI or from Python:

```sql
-- which landing pages convert best?
select landing_page, count(*) sessions, avg(converted::int) cvr
from gold.sessions group by 1 order by 3 desc;

-- customers whose country changed, with every version
select * from silver.customers
where customer_id in (select customer_id from silver.customers group by 1 having count(*) > 1)
order by customer_id, valid_from;
```

### Sample output (`make report`)

```
       day  orders  buyers  net_revenue     aov  sessions  session_conversion_rate  cart_abandonment_rate  net_revenue_7d_avg
2026-09-28     353     325     78056.57  228.90      1328                   0.0911                 0.7173            80742.08
2026-09-27     459     400     97335.98  221.22      1278                   0.1017                 0.6684            78344.81
2026-09-26     407     363     86959.62  221.84      1351                   0.1029                 0.6667            77856.66
...
                run_id          task  status  attempts  secs
20261128T095544-31cf1a ingest_bronze success         1  0.26
20261128T095544-31cf1a  build_silver success         1  0.22
20261128T095544-31cf1a    build_gold success         1  0.07
20261128T095544-31cf1a  data_quality success         1  0.03
20261128T095544-31cf1a   export_gold success         1  0.02
```

## Tests

`tests/` covers the parts that are easy to get subtly wrong:

- incremental load produces **exactly** the same silver tables as a full refresh
- re-running with no new data changes nothing (idempotency)
- the latest order status always wins, even across batches
- SCD2 versions are contiguous, non-overlapping, and only one is current
- sessionization splits on the inactivity gap
- DAG ordering, cycle detection, retries, and DQ failures not being retried

## Design notes / trade-offs

- **DuckDB instead of Spark**: at this volume (tens of thousands of rows a day) a single-node engine is faster to run
  and much easier to test. The SQL is plain ANSI-ish SQL with window functions, so moving it to Spark SQL / Snowflake
  is mostly mechanical.
- **Silver is incremental, gold is rebuilt.** Gold is cheap to rebuild here, and rebuilding avoids a whole class of
  bugs around late data. Sessions are the first thing I'd make incremental (re-sessionize only users touched by
  the new batch) if volume grew.
- **Watermarks are batch-based** (`data/state.json`), not timestamp-based, because the source delivers complete daily
  exports with a success marker.
- **Single writer.** DuckDB allows one writer per file, which is why the Airflow DAG sets `max_active_runs=1`.

## Layout

```
config/        pipeline + data-quality config
pipeline/      generator, ingestion, transforms, DQ runner, DAG runner, CLI
sql/silver/    DDL + incremental merge models
sql/gold/      dimensional models and marts
dags/          Airflow DAG wrapping the same functions
tests/         pytest suite
```

"""Bronze layer: land raw files as Parquet, untouched except for lineage columns.

Every column is stored as a string - typing happens in silver so a bad value in the
source never blocks ingestion. Partitions are overwritten, so re-ingesting a batch is
idempotent.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from .state import StateStore

log = logging.getLogger(__name__)

CSV_TABLES = ("customers", "products", "orders", "order_items")


def ready_batches(landing: Path) -> list[str]:
    """Batches whose upstream export finished (marked by a _SUCCESS file)."""
    if not landing.exists():
        return []
    return sorted(p.name for p in landing.iterdir() if p.is_dir() and (p / "_SUCCESS").exists())


def _read_events(path: Path) -> pd.DataFrame:
    df = pd.read_json(path, lines=True, dtype=False)
    # keep json nulls as nulls, everything else as text
    return df.astype("string")


def _write_partition(df: pd.DataFrame, bronze: Path, table: str, batch: str) -> Path:
    out_dir = bronze / table / f"batch_date={batch}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / "data.parquet"
    df.to_parquet(out, index=False)
    return out


def ingest_batch(landing: Path, bronze: Path, batch: str) -> dict[str, int]:
    src = landing / batch
    ingested_at = datetime.now(timezone.utc).isoformat()
    counts = {}
    for table in CSV_TABLES:
        f = src / f"{table}.csv"
        df = pd.read_csv(f, dtype=str, keep_default_na=False).astype("string")
        df["_source_file"] = str(f.relative_to(landing))
        df["_ingested_at"] = ingested_at
        _write_partition(df, bronze, table, batch)
        counts[table] = len(df)

    ev = _read_events(src / "events.jsonl")
    ev["_source_file"] = f"{batch}/events.jsonl"
    ev["_ingested_at"] = ingested_at
    _write_partition(ev, bronze, "events", batch)
    counts["events"] = len(ev)
    return counts


def run_ingestion(landing: Path, bronze: Path, state: StateStore, full_refresh: bool = False) -> list[str]:
    done = set() if full_refresh else state.processed_batches("bronze")
    todo = [b for b in ready_batches(landing) if b not in done]
    for batch in todo:
        counts = ingest_batch(landing, bronze, batch)
        log.info("bronze <- %s %s", batch, counts)
    state.mark_processed("bronze", todo)
    return todo

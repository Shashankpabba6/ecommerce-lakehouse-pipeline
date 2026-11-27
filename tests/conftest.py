import shutil
from pathlib import Path

import duckdb
import pytest

from pipeline.config import ROOT, load_settings
from pipeline.state import StateStore
from pipeline.transform import ensure_schema


@pytest.fixture
def settings(tmp_path):
    return load_settings(ROOT / "config" / "pipeline.yaml", base_dir=tmp_path)


@pytest.fixture
def small_gen():
    return {"seed": 7, "n_customers": 200, "n_products": 30, "orders_per_day": 40,
            "sessions_per_day": 120, "dirty_rate": 0.05}


@pytest.fixture
def con(settings):
    settings.paths.warehouse.parent.mkdir(parents=True, exist_ok=True)
    c = duckdb.connect(str(settings.paths.warehouse))
    ensure_schema(c, settings.sql_dir)
    yield c
    c.close()


@pytest.fixture
def state(settings):
    return StateStore(settings.paths.state)

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Paths:
    landing: Path
    bronze: Path
    exports: Path
    warehouse: Path
    state: Path


@dataclass(frozen=True)
class Settings:
    paths: Paths
    generator: dict
    sessionization: dict
    runner: dict
    quality_file: Path
    sql_dir: Path


def load_settings(config_path: str | Path | None = None, base_dir: str | Path | None = None) -> Settings:
    """Load pipeline.yaml. `base_dir` lets tests point all data paths at a tmp dir."""
    config_path = Path(config_path or ROOT / "config" / "pipeline.yaml")
    base = Path(base_dir) if base_dir else ROOT
    raw = yaml.safe_load(config_path.read_text())

    p = raw["paths"]
    paths = Paths(**{k: (base / v).resolve() for k, v in p.items()})
    return Settings(
        paths=paths,
        generator=raw.get("generator", {}),
        sessionization=raw.get("sessionization", {"inactivity_minutes": 30}),
        runner=raw.get("runner", {"max_retries": 0, "retry_delay_seconds": 0}),
        quality_file=ROOT / "config" / "quality.yaml",
        sql_dir=ROOT / "sql",
    )

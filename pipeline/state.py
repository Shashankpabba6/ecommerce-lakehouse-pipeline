"""Tiny JSON-backed state store for watermarks (which batches were already processed)."""
from __future__ import annotations

import json
from pathlib import Path


class StateStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._data = json.loads(self.path.read_text()) if self.path.exists() else {}

    def get(self, key: str, default=None):
        return self._data.get(key, default)

    def set(self, key: str, value) -> None:
        self._data[key] = value
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self._data, indent=2, sort_keys=True))
        tmp.replace(self.path)  # atomic on posix

    def processed_batches(self, layer: str) -> set[str]:
        return set(self.get(f"{layer}_batches", []))

    def mark_processed(self, layer: str, batches: list[str]) -> None:
        done = self.processed_batches(layer) | set(batches)
        self.set(f"{layer}_batches", sorted(done))

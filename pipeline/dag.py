"""A deliberately small DAG runner: dependency ordering, retries, run log.

Airflow would be overkill to run this locally, but the shape is the same - see
dags/ecommerce_lakehouse_dag.py for the Airflow version of this graph.
"""
from __future__ import annotations

import logging
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from typing import Callable

log = logging.getLogger(__name__)


@dataclass
class Task:
    name: str
    fn: Callable[[], object]
    deps: list[str] = field(default_factory=list)
    retries: int | None = None  # None -> use DAG default


class CycleError(ValueError):
    pass


class DAG:
    def __init__(self, name: str, max_retries: int = 0, retry_delay: float = 0.0, on_task_end=None):
        self.name = name
        self.tasks: dict[str, Task] = {}
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.on_task_end = on_task_end  # callback(run_id, task, status, attempts, start, end, error)

    def add(self, name: str, fn: Callable, deps: list[str] | None = None, retries: int | None = None) -> "DAG":
        self.tasks[name] = Task(name, fn, deps or [], retries)
        return self

    def order(self) -> list[str]:
        """Kahn's algorithm. Ties resolved by insertion order so runs are deterministic."""
        for t in self.tasks.values():
            for d in t.deps:
                if d not in self.tasks:
                    raise KeyError(f"{t.name} depends on unknown task {d}")
        indeg = {n: len(t.deps) for n, t in self.tasks.items()}
        children: dict[str, list[str]] = {n: [] for n in self.tasks}
        for t in self.tasks.values():
            for d in t.deps:
                children[d].append(t.name)
        q = deque(n for n in self.tasks if indeg[n] == 0)
        out = []
        while q:
            n = q.popleft()
            out.append(n)
            for c in children[n]:
                indeg[c] -= 1
                if indeg[c] == 0:
                    q.append(c)
        if len(out) != len(self.tasks):
            raise CycleError(f"cycle detected among: {set(self.tasks) - set(out)}")
        return out

    def run(self, run_id: str | None = None) -> dict[str, str]:
        run_id = run_id or f"{datetime.now():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
        status: dict[str, str] = {}
        for name in self.order():
            task = self.tasks[name]
            if any(status.get(d) != "success" for d in task.deps):
                status[name] = "upstream_failed"
                self._emit(run_id, name, "upstream_failed", 0, datetime.now(), datetime.now(), None)
                continue
            retries = self.max_retries if task.retries is None else task.retries
            start = datetime.now()
            for attempt in range(1, retries + 2):
                try:
                    task.fn()
                    status[name] = "success"
                    self._emit(run_id, name, "success", attempt, start, datetime.now(), None)
                    log.info("[%s] %s ok (%.1fs)", run_id, name, (datetime.now() - start).total_seconds())
                    break
                except Exception as e:  # noqa: BLE001 - we want to record anything
                    log.warning("[%s] %s attempt %d failed: %s", run_id, name, attempt, e)
                    if attempt > retries or _is_non_retryable(e):
                        status[name] = "failed"
                        self._emit(run_id, name, "failed", attempt, start, datetime.now(), repr(e))
                        break
                    time.sleep(self.retry_delay)
        return status

    def _emit(self, *args):
        if self.on_task_end:
            self.on_task_end(*args)


def _is_non_retryable(e: Exception) -> bool:
    # retrying won't fix bad data
    return type(e).__name__ == "DataQualityError"

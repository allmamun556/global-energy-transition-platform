"""
A small, dependency-free orchestration layer: enough structure to show how a
real DAG runner works (tasks, retries, structured logging, run metadata)
without pulling in a scheduler server for a portfolio-sized project. The
`Flow`/`task` shapes intentionally mirror Prefect/Dagster's vocabulary — the
README explains how this would be swapped for either in a team setting.
"""
from __future__ import annotations

import functools
import json
import logging
import time
import traceback
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)


@dataclass
class TaskResult:
    name: str
    status: str  # "success" | "failed"
    attempts: int
    duration_s: float
    output_summary: dict = field(default_factory=dict)
    error: str | None = None


@dataclass
class RunRecord:
    run_id: str
    flow_name: str
    started_at: str
    finished_at: str | None = None
    status: str = "running"
    tasks: list = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def task(name: str | None = None, retries: int = 2, retry_delay_s: float = 2.0):
    """Decorator giving a plain function retry + structured logging + timing.

    The wrapped function may return a plain value, or a (value, summary_dict)
    tuple if it wants specific numbers (row counts, bytes, etc.) surfaced in
    the run record for observability.
    """

    def decorator(fn: Callable) -> Callable:
        task_name = name or fn.__name__
        log = logging.getLogger(f"task.{task_name}")

        @functools.wraps(fn)
        def wrapper(*args, **kwargs) -> tuple[Any, TaskResult]:
            attempt = 0
            last_err = None
            t_start = time.time()
            while attempt <= retries:
                attempt += 1
                try:
                    log.info("starting (attempt %d/%d)", attempt, retries + 1)
                    result = fn(*args, **kwargs)
                    summary = {}
                    if isinstance(result, tuple) and len(result) == 2 and isinstance(result[1], dict):
                        value, summary = result
                    else:
                        value = result
                    duration = time.time() - t_start
                    log.info("succeeded in %.2fs — %s", duration, summary or "")
                    return value, TaskResult(task_name, "success", attempt, duration, summary)
                except Exception as exc:  # noqa: BLE001 — pipeline boundary, must not crash the flow
                    last_err = exc
                    log.warning("attempt %d failed: %s", attempt, exc)
                    if attempt <= retries:
                        time.sleep(retry_delay_s)
            duration = time.time() - t_start
            log.error("task failed after %d attempts:\n%s", attempt, traceback.format_exc())
            return None, TaskResult(task_name, "failed", attempt, duration, error=str(last_err))

        return wrapper

    return decorator


class Flow:
    """Runs a sequence of already-decorated task calls, collecting a
    RunRecord that's persisted to logs/runs/ for the observability API.
    A failed task stops the flow (fail-fast) — for independent branches,
    call flow.run_task() for each and decide how to proceed yourself.
    """

    def __init__(self, name: str):
        self.name = name
        self.run_id = uuid.uuid4().hex[:12]
        self.record = RunRecord(
            run_id=self.run_id,
            flow_name=name,
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        self.log = logging.getLogger(f"flow.{name}")

    def run_task(self, task_callable, *args, **kwargs):
        value, result = task_callable(*args, **kwargs)
        self.record.tasks.append(asdict(result))
        if result.status == "failed":
            self.record.status = "failed"
        return value

    def finish(self):
        if self.record.status == "running":
            self.record.status = "success"
        self.record.finished_at = datetime.now(timezone.utc).isoformat()
        self._persist()
        self.log.info("flow finished with status=%s", self.record.status)
        return self.record

    def _persist(self):
        run_dir = config.LOG_DIR / "runs"
        run_dir.mkdir(parents=True, exist_ok=True)
        path = run_dir / f"{self.run_id}.json"
        path.write_text(json.dumps(self.record.to_dict(), indent=2))

        # also keep a rolling index for fast "list recent runs" queries
        index_path = config.LOG_DIR / "runs_index.jsonl"
        with open(index_path, "a") as f:
            f.write(json.dumps({
                "run_id": self.record.run_id,
                "flow_name": self.record.flow_name,
                "started_at": self.record.started_at,
                "finished_at": self.record.finished_at,
                "status": self.record.status,
                "n_tasks": len(self.record.tasks),
                "n_failed": sum(1 for t in self.record.tasks if t["status"] == "failed"),
            }) + "\n")

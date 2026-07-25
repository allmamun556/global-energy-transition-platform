"""Runs the DQ checks against the warehouse and persists a report, so the
serving API's /api/data-quality endpoint always has the latest run to show
without recomputing anything.
"""
from __future__ import annotations

import json
from pathlib import Path

import config
from src.quality.checks import run_all_checks, summarize
from src.warehouse.duckdb_loader import get_connection


def run_quality_report(run_id: str = "manual") -> tuple[Path, dict]:
    con = get_connection()
    try:
        results = run_all_checks(con)
    finally:
        con.close()

    report = summarize(results)
    report["run_id"] = run_id

    out_dir = config.LOG_DIR / "dq"
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"{run_id}.json").write_text(json.dumps(report, indent=2))
    (out_dir / "latest.json").write_text(json.dumps(report, indent=2))

    summary = {"status": report["status"], "failed_errors": report["failed_errors"], "failed_warnings": report["failed_warnings"]}
    return out_dir / "latest.json", summary

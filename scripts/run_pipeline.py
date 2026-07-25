#!/usr/bin/env python3
"""Run the full ingest -> clean -> aggregate -> load -> quality pipeline."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.orchestration.flow import run_pipeline  # noqa: E402


def main():
    result = run_pipeline()
    print(f"\nrun {result['run_id']} finished with status={result['status']}")
    for t in result["tasks"]:
        mark = "OK  " if t["status"] == "success" else "FAIL"
        print(f"  [{mark}] {t['name']:<30} {t['duration_s']:.2f}s  {t.get('output_summary') or t.get('error')}")

    if result["status"] == "failed":
        sys.exit(1)


if __name__ == "__main__":
    main()

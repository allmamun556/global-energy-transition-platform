"""
The pipeline DAG: ingest -> clean -> aggregate -> load -> quality-check.
Run directly: `python scripts/run_pipeline.py`
"""
from __future__ import annotations

from src.ingestion.country_mapping import ingest_region_mapping
from src.ingestion.energy_data import ingest_energy_data
from src.orchestration.pipeline import Flow, task
from src.quality.report import run_quality_report
from src.transform.aggregate import (
    build_dim_country,
    build_dim_year,
    build_fact_country_year_energy,
    build_fact_region_year_summary,
)
from src.transform.clean import clean_energy, clean_regions
from src.warehouse.duckdb_loader import load_gold

t_ingest_energy = task("ingest_energy_data")(ingest_energy_data)
t_ingest_regions = task("ingest_region_mapping")(ingest_region_mapping)

t_clean_energy = task("clean_energy")(clean_energy)
t_clean_regions = task("clean_regions")(clean_regions)

t_build_dim_country = task("build_dim_country")(build_dim_country)
t_build_dim_year = task("build_dim_year")(build_dim_year)
t_build_fact_country_year_energy = task("build_fact_country_year_energy")(build_fact_country_year_energy)
t_build_fact_region_year_summary = task("build_fact_region_year_summary")(build_fact_region_year_summary)

t_load_gold = task("load_gold", retries=1)(load_gold)
t_run_quality_report = task("run_quality_report", retries=0)(run_quality_report)


def run_pipeline() -> dict:
    flow = Flow("energy_platform_refresh")

    flow.run_task(t_ingest_energy)
    flow.run_task(t_ingest_regions)

    flow.run_task(t_clean_energy)
    flow.run_task(t_clean_regions)

    flow.run_task(t_build_dim_country)
    flow.run_task(t_build_dim_year)
    flow.run_task(t_build_fact_country_year_energy)
    flow.run_task(t_build_fact_region_year_summary)

    flow.run_task(t_load_gold, run_id=flow.run_id)
    flow.run_task(t_run_quality_report, run_id=flow.run_id)

    record = flow.finish()
    return record.to_dict()


if __name__ == "__main__":
    result = run_pipeline()
    print(f"\nrun {result['run_id']} finished with status={result['status']}")

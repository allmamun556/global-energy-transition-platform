"""
Runs the real pipeline against an isolated temp data directory, hitting the
actual GitHub-hosted sources. Skips automatically if offline.
"""
import socket

import pytest


def _network_available() -> bool:
    try:
        socket.create_connection(("raw.githubusercontent.com", 443), timeout=3)
        return True
    except OSError:
        return False


@pytest.mark.skipif(not _network_available(), reason="requires network access to GitHub-hosted sources")
def test_full_pipeline_runs_and_passes_quality_checks(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))

    import importlib
    import config
    importlib.reload(config)

    import src.ingestion.energy_data as energy_data
    import src.ingestion.country_mapping as country_mapping
    import src.transform.clean as clean
    import src.transform.aggregate as aggregate
    import src.warehouse.duckdb_loader as loader
    import src.quality.report as report
    for mod in (energy_data, country_mapping, clean, aggregate, loader, report):
        importlib.reload(mod)

    energy_data.ingest_energy_data()
    country_mapping.ingest_region_mapping()

    clean.clean_energy()
    clean.clean_regions()

    aggregate.build_dim_country()
    aggregate.build_dim_year()
    aggregate.build_fact_country_year_energy()
    aggregate.build_fact_region_year_summary()

    loader.load_gold(run_id="test")
    _, dq_summary = report.run_quality_report(run_id="test")

    assert dq_summary["status"] in ("pass", "warn")
    assert dq_summary["failed_errors"] == 0

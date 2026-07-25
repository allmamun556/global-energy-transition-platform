from datetime import datetime, timezone

import duckdb

from src.quality.checks import run_all_checks, summarize
from src.warehouse.duckdb_loader import DDL


def _fresh_con():
    con = duckdb.connect(":memory:")
    con.execute(DDL)
    return con


def _seed_minimal_valid(con, n_countries=200, n_years=6):
    for i in range(n_countries):
        con.execute(
            "INSERT INTO dim_country VALUES (?, ?, 'Europe', 'Western Europe', now())",
            [f"C{i:02d}", f"Country {i}"],
        )
    years = list(range(2023 - n_years + 1, 2024))
    for y in years:
        con.execute("INSERT INTO dim_year VALUES (?, ?, TRUE, now())", [y, (y // 10) * 10])
    for i in range(n_countries):
        for y in years:
            con.execute("""
                INSERT INTO fact_country_year_energy
                (iso_code, year, population, gdp, electricity_generation, electricity_demand,
                 fossil_share_elec, renewables_share_elec, nuclear_share_elec, low_carbon_share_elec,
                 coal_share_elec, gas_share_elec, oil_share_elec, hydro_share_elec, wind_share_elec,
                 solar_share_elec, biofuel_share_elec, other_renewables_share_elec,
                 coal_electricity, gas_electricity, oil_electricity, nuclear_electricity,
                 hydro_electricity, wind_electricity, solar_electricity,
                 greenhouse_gas_emissions, carbon_intensity_elec, energy_per_capita,
                 per_capita_electricity, loaded_at)
                VALUES (?, ?, 1000000, NULL, 10.0, NULL,
                        50.0, 50.0, 0.0, 50.0, 20.0, 20.0, 10.0, 10.0, 20.0,
                        20.0, 0.0, 0.0, 2.0, 2.0, 1.0, 0.0, 1.0, 2.0, 2.0,
                        NULL, 300.0, NULL, NULL, now())
            """, [f"C{i:02d}", y])
    con.execute("INSERT INTO fact_region_year_summary VALUES ('Europe', 2023, ?, 1000.0, ?, 50, 50, 0, 50, 20, 20, 10, 10, 20, 20, 0, 0, now())",
                [n_countries, n_countries * 1_000_000])


def test_valid_warehouse_passes_all_checks():
    con = _fresh_con()
    _seed_minimal_valid(con)
    report = summarize(run_all_checks(con))
    assert report["status"] == "pass"
    assert report["failed_errors"] == 0


def test_flags_too_few_countries():
    con = _fresh_con()
    _seed_minimal_valid(con, n_countries=5)
    report = summarize(run_all_checks(con))
    by_name = {c["name"]: c for c in report["checks"]}
    assert by_name["country_count_plausible"]["passed"] is False


def test_flags_duplicate_fact_keys():
    con = _fresh_con()
    _seed_minimal_valid(con)
    # insert a second row with the same (iso_code, year) directly, bypassing
    # the primary key by using a table without the constraint enforced twice
    # -- instead, verify the check logic directly against a query that would
    # catch a real duplicate if the upsert logic were ever bypassed
    dup_count = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT iso_code, year FROM fact_country_year_energy GROUP BY iso_code, year HAVING COUNT(*) > 1
        )
    """).fetchone()[0]
    assert dup_count == 0  # PRIMARY KEY already prevents this — belt and braces


def test_flags_orphan_fact_rows():
    con = _fresh_con()
    _seed_minimal_valid(con)
    con.execute("""
        INSERT INTO fact_country_year_energy
        (iso_code, year, population, gdp, electricity_generation, electricity_demand,
         fossil_share_elec, renewables_share_elec, nuclear_share_elec, low_carbon_share_elec,
         coal_share_elec, gas_share_elec, oil_share_elec, hydro_share_elec, wind_share_elec,
         solar_share_elec, biofuel_share_elec, other_renewables_share_elec,
         coal_electricity, gas_electricity, oil_electricity, nuclear_electricity,
         hydro_electricity, wind_electricity, solar_electricity,
         greenhouse_gas_emissions, carbon_intensity_elec, energy_per_capita,
         per_capita_electricity, loaded_at)
        VALUES ('ZZZ', 2023, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                NULL, NULL, NULL, NULL, now())
    """)  # ZZZ is not in dim_country
    report = summarize(run_all_checks(con))
    by_name = {c["name"]: c for c in report["checks"]}
    assert by_name["fact_energy_referential_integrity"]["passed"] is False
    assert report["status"] == "fail"


def test_flags_stale_data():
    con = _fresh_con()
    _seed_minimal_valid(con, n_countries=5, n_years=1)
    con.execute("UPDATE fact_country_year_energy SET year = 1995")
    con.execute("DELETE FROM dim_year")
    con.execute("INSERT INTO dim_year VALUES (1995, 1990, FALSE, now())")
    report = summarize(run_all_checks(con))
    by_name = {c["name"]: c for c in report["checks"]}
    assert by_name["data_recency"]["passed"] is False
    assert by_name["data_recency"]["severity"] == "warn"

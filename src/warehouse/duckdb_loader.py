"""
Gold parquet -> queryable warehouse, loaded idempotently into embedded
DuckDB. See ddl_postgres.sql for the production-schema target.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import duckdb

import config

DDL = """
CREATE TABLE IF NOT EXISTS dim_country (
    iso_code   VARCHAR PRIMARY KEY,
    country    VARCHAR,
    region     VARCHAR,
    sub_region VARCHAR,
    loaded_at  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_year (
    year         INTEGER PRIMARY KEY,
    decade       INTEGER,
    is_paris_era BOOLEAN,
    loaded_at    TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_country_year_energy (
    iso_code                     VARCHAR,
    year                         INTEGER,
    population                   DOUBLE,
    gdp                          DOUBLE,
    electricity_generation       DOUBLE,
    electricity_demand           DOUBLE,
    fossil_share_elec            DOUBLE,
    renewables_share_elec        DOUBLE,
    nuclear_share_elec           DOUBLE,
    low_carbon_share_elec        DOUBLE,
    coal_share_elec              DOUBLE,
    gas_share_elec                DOUBLE,
    oil_share_elec                DOUBLE,
    hydro_share_elec              DOUBLE,
    wind_share_elec                DOUBLE,
    solar_share_elec               DOUBLE,
    biofuel_share_elec             DOUBLE,
    other_renewables_share_elec    DOUBLE,
    coal_electricity                DOUBLE,
    gas_electricity                 DOUBLE,
    oil_electricity                 DOUBLE,
    nuclear_electricity             DOUBLE,
    hydro_electricity               DOUBLE,
    wind_electricity                DOUBLE,
    solar_electricity               DOUBLE,
    greenhouse_gas_emissions        DOUBLE,
    carbon_intensity_elec           DOUBLE,
    energy_per_capita                DOUBLE,
    per_capita_electricity           DOUBLE,
    loaded_at                        TIMESTAMP,
    PRIMARY KEY (iso_code, year)
);

CREATE TABLE IF NOT EXISTS fact_region_year_summary (
    region                       VARCHAR,
    year                         INTEGER,
    n_countries                  INTEGER,
    total_electricity_generation DOUBLE,
    total_population             DOUBLE,
    fossil_share_elec            DOUBLE,
    renewables_share_elec        DOUBLE,
    nuclear_share_elec           DOUBLE,
    low_carbon_share_elec        DOUBLE,
    coal_share_elec              DOUBLE,
    gas_share_elec                DOUBLE,
    oil_share_elec                DOUBLE,
    hydro_share_elec              DOUBLE,
    wind_share_elec                DOUBLE,
    solar_share_elec               DOUBLE,
    biofuel_share_elec             DOUBLE,
    other_renewables_share_elec    DOUBLE,
    loaded_at                       TIMESTAMP,
    PRIMARY KEY (region, year)
);

CREATE TABLE IF NOT EXISTS load_log (
    table_name    VARCHAR,
    loaded_at     TIMESTAMP,
    rows_upserted BIGINT,
    run_id        VARCHAR
);
"""

_ENERGY_METRIC_COLS = [
    "population", "gdp", "electricity_generation", "electricity_demand",
    "fossil_share_elec", "renewables_share_elec", "nuclear_share_elec", "low_carbon_share_elec",
    "coal_share_elec", "gas_share_elec", "oil_share_elec",
    "hydro_share_elec", "wind_share_elec", "solar_share_elec",
    "biofuel_share_elec", "other_renewables_share_elec",
    "coal_electricity", "gas_electricity", "oil_electricity", "nuclear_electricity",
    "hydro_electricity", "wind_electricity", "solar_electricity",
    "greenhouse_gas_emissions", "carbon_intensity_elec",
    "energy_per_capita", "per_capita_electricity",
]
_REGION_METRIC_COLS = [
    "n_countries", "total_electricity_generation", "total_population",
    "fossil_share_elec", "renewables_share_elec", "nuclear_share_elec", "low_carbon_share_elec",
    "coal_share_elec", "gas_share_elec", "oil_share_elec",
    "hydro_share_elec", "wind_share_elec", "solar_share_elec",
    "biofuel_share_elec", "other_renewables_share_elec",
]

UPSERT_COLUMNS = {
    "dim_country": ["iso_code", "country", "region", "sub_region"],
    "dim_year": ["year", "decade", "is_paris_era"],
    "fact_country_year_energy": ["iso_code", "year"] + _ENERGY_METRIC_COLS,
    "fact_region_year_summary": ["region", "year"] + _REGION_METRIC_COLS,
}
PRIMARY_KEYS = {
    "dim_country": ["iso_code"],
    "dim_year": ["year"],
    "fact_country_year_energy": ["iso_code", "year"],
    "fact_region_year_summary": ["region", "year"],
}


def get_connection(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    Path(config.DUCKDB_PATH).parent.mkdir(parents=True, exist_ok=True)
    if read_only:
        con = duckdb.connect(config.DUCKDB_PATH, read_only=True)
        return con
    con = duckdb.connect(config.DUCKDB_PATH)
    con.execute(DDL)
    return con


def upsert_table(con: duckdb.DuckDBPyConnection, table: str, parquet_path: Path, run_id: str) -> int:
    cols = UPSERT_COLUMNS[table]
    pk = PRIMARY_KEYS[table]
    col_list = ", ".join(cols)
    update_set = ", ".join(f"{c}=excluded.{c}" for c in cols if c not in pk)
    now = datetime.now(timezone.utc)

    con.execute(f"""
        INSERT INTO {table} ({col_list}, loaded_at)
        SELECT {col_list}, TIMESTAMP '{now.strftime('%Y-%m-%d %H:%M:%S')}'
        FROM read_parquet('{parquet_path.as_posix()}')
        ON CONFLICT ({', '.join(pk)}) DO UPDATE SET {update_set}, loaded_at=excluded.loaded_at
    """)
    n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet_path.as_posix()}')").fetchone()[0]
    con.execute("INSERT INTO load_log VALUES (?, ?, ?, ?)", [table, now, n, run_id])
    return n


def load_gold(run_id: str = "manual") -> tuple[None, dict]:
    con = get_connection()
    summary = {}
    try:
        for table, filename in [
            ("dim_country", "dim_country.parquet"),
            ("dim_year", "dim_year.parquet"),
            ("fact_country_year_energy", "fact_country_year_energy.parquet"),
            ("fact_region_year_summary", "fact_region_year_summary.parquet"),
        ]:
            path = config.GOLD_DIR / filename
            if path.exists():
                summary[table] = upsert_table(con, table, path, run_id)
    finally:
        con.close()
    return None, summary

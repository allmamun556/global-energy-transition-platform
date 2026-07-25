-- Production warehouse schema — Postgres 14+.
-- Mirrors src/warehouse/duckdb_loader.py's DuckDB schema.
-- Apply with: psql $POSTGRES_DSN -f src/warehouse/ddl_postgres.sql
--
-- Note: as with the geospatial platform's sibling project, the Python
-- loader currently targets DuckDB only. This DDL defines the production
-- target; a postgres_loader.py with the same upsert_table()/load_gold()
-- interface is a documented next step (see README "Roadmap"), not yet
-- implemented.

CREATE TABLE IF NOT EXISTS dim_country (
    iso_code    CHAR(3) PRIMARY KEY,
    country     TEXT NOT NULL,
    region      TEXT,
    sub_region  TEXT,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dim_year (
    year          INTEGER PRIMARY KEY,
    decade        INTEGER,
    is_paris_era  BOOLEAN,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS fact_country_year_energy (
    iso_code                    CHAR(3) REFERENCES dim_country(iso_code),
    year                        INTEGER REFERENCES dim_year(year),
    population                  DOUBLE PRECISION,
    gdp                         DOUBLE PRECISION,
    electricity_generation      DOUBLE PRECISION,
    electricity_demand          DOUBLE PRECISION,
    fossil_share_elec           DOUBLE PRECISION CHECK (fossil_share_elec BETWEEN 0 AND 110),
    renewables_share_elec       DOUBLE PRECISION CHECK (renewables_share_elec BETWEEN 0 AND 110),
    nuclear_share_elec          DOUBLE PRECISION CHECK (nuclear_share_elec BETWEEN 0 AND 110),
    low_carbon_share_elec       DOUBLE PRECISION CHECK (low_carbon_share_elec BETWEEN 0 AND 110),
    coal_share_elec             DOUBLE PRECISION,
    gas_share_elec              DOUBLE PRECISION,
    oil_share_elec              DOUBLE PRECISION,
    hydro_share_elec            DOUBLE PRECISION,
    wind_share_elec             DOUBLE PRECISION,
    solar_share_elec            DOUBLE PRECISION,
    biofuel_share_elec          DOUBLE PRECISION,
    other_renewables_share_elec DOUBLE PRECISION,
    coal_electricity            DOUBLE PRECISION,
    gas_electricity             DOUBLE PRECISION,
    oil_electricity             DOUBLE PRECISION,
    nuclear_electricity         DOUBLE PRECISION,
    hydro_electricity           DOUBLE PRECISION,
    wind_electricity            DOUBLE PRECISION,
    solar_electricity           DOUBLE PRECISION,
    greenhouse_gas_emissions    DOUBLE PRECISION,
    carbon_intensity_elec       DOUBLE PRECISION,
    energy_per_capita           DOUBLE PRECISION,
    per_capita_electricity      DOUBLE PRECISION,
    loaded_at                   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (iso_code, year)
);
CREATE INDEX IF NOT EXISTS idx_fact_energy_year ON fact_country_year_energy (year);
CREATE INDEX IF NOT EXISTS idx_fact_energy_iso ON fact_country_year_energy (iso_code);

CREATE TABLE IF NOT EXISTS fact_region_year_summary (
    region                       TEXT,
    year                         INTEGER REFERENCES dim_year(year),
    n_countries                  INTEGER,
    total_electricity_generation DOUBLE PRECISION,
    total_population             DOUBLE PRECISION,
    fossil_share_elec            DOUBLE PRECISION,
    renewables_share_elec        DOUBLE PRECISION,
    nuclear_share_elec           DOUBLE PRECISION,
    low_carbon_share_elec        DOUBLE PRECISION,
    coal_share_elec              DOUBLE PRECISION,
    gas_share_elec               DOUBLE PRECISION,
    oil_share_elec               DOUBLE PRECISION,
    hydro_share_elec             DOUBLE PRECISION,
    wind_share_elec              DOUBLE PRECISION,
    solar_share_elec             DOUBLE PRECISION,
    biofuel_share_elec           DOUBLE PRECISION,
    other_renewables_share_elec  DOUBLE PRECISION,
    loaded_at                    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (region, year)
);

CREATE TABLE IF NOT EXISTS load_log (
    id            BIGSERIAL PRIMARY KEY,
    table_name    TEXT NOT NULL,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    rows_upserted BIGINT,
    run_id        TEXT
);

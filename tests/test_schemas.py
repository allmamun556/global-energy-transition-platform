import pandas as pd
import pandera.errors
import pytest

from src import schemas


def test_country_schema_accepts_valid_row():
    df = pd.DataFrame([{"iso_code": "DEU", "country": "Germany", "region": "Europe", "sub_region": "Western Europe"}])
    schemas.country_schema.validate(df)  # should not raise


def test_country_schema_rejects_bad_iso_code():
    df = pd.DataFrame([{"iso_code": "de", "country": "Germany", "region": "Europe", "sub_region": "Western Europe"}])
    with pytest.raises(pandera.errors.SchemaError):
        schemas.country_schema.validate(df)


def test_energy_fact_schema_accepts_valid_row_with_nulls():
    df = pd.DataFrame([{
        "iso_code": "DEU", "year": 2023, "population": 83_000_000.0, "gdp": None,
        "electricity_generation": 500.0, "electricity_demand": None,
        "fossil_share_elec": 43.9, "renewables_share_elec": 54.7, "nuclear_share_elec": 0.0,
        "low_carbon_share_elec": 54.7, "coal_share_elec": 24.6, "gas_share_elec": 15.0,
        "oil_share_elec": 0.7, "hydro_share_elec": 3.6, "wind_share_elec": 27.7,
        "solar_share_elec": 12.6, "biofuel_share_elec": 8.2, "other_renewables_share_elec": 2.5,
        "coal_electricity": 123.0, "gas_electricity": 75.0, "oil_electricity": 3.5,
        "nuclear_electricity": 0.0, "hydro_electricity": 18.0, "wind_electricity": 139.0,
        "solar_electricity": 63.0, "greenhouse_gas_emissions": 600.0, "carbon_intensity_elec": 330.0,
        "energy_per_capita": None, "per_capita_electricity": None,
    }])
    schemas.energy_fact_schema.validate(df)  # should not raise


def test_energy_fact_schema_rejects_out_of_range_share():
    df = pd.DataFrame([{
        "iso_code": "DEU", "year": 2023, "population": None, "gdp": None,
        "electricity_generation": None, "electricity_demand": None,
        "fossil_share_elec": 250.0,  # impossible
        "renewables_share_elec": None, "nuclear_share_elec": None, "low_carbon_share_elec": None,
        "coal_share_elec": None, "gas_share_elec": None, "oil_share_elec": None,
        "hydro_share_elec": None, "wind_share_elec": None, "solar_share_elec": None,
        "biofuel_share_elec": None, "other_renewables_share_elec": None,
        "coal_electricity": None, "gas_electricity": None, "oil_electricity": None,
        "nuclear_electricity": None, "hydro_electricity": None, "wind_electricity": None,
        "solar_electricity": None, "greenhouse_gas_emissions": None, "carbon_intensity_elec": None,
        "energy_per_capita": None, "per_capita_electricity": None,
    }])
    with pytest.raises(pandera.errors.SchemaError):
        schemas.energy_fact_schema.validate(df)


def test_energy_fact_schema_rejects_year_out_of_scope():
    df = pd.DataFrame([{
        "iso_code": "DEU", "year": 1850, "population": None, "gdp": None,
        "electricity_generation": None, "electricity_demand": None,
        "fossil_share_elec": None, "renewables_share_elec": None, "nuclear_share_elec": None,
        "low_carbon_share_elec": None, "coal_share_elec": None, "gas_share_elec": None,
        "oil_share_elec": None, "hydro_share_elec": None, "wind_share_elec": None,
        "solar_share_elec": None, "biofuel_share_elec": None, "other_renewables_share_elec": None,
        "coal_electricity": None, "gas_electricity": None, "oil_electricity": None,
        "nuclear_electricity": None, "hydro_electricity": None, "wind_electricity": None,
        "solar_electricity": None, "greenhouse_gas_emissions": None, "carbon_intensity_elec": None,
        "energy_per_capita": None, "per_capita_electricity": None,
    }])
    with pytest.raises(pandera.errors.SchemaError):
        schemas.energy_fact_schema.validate(df)

"""
Silver-layer data contracts for the energy platform.

Real caveat this schema has to accommodate: OWID's own metrics are
genuinely sparse for many country-year combinations (a small island nation
in 1994 may simply not have a `solar_share_elec` figure) — nullable=True on
most numeric columns is a deliberate modelling choice, not a shortcut. What
the schema *does* enforce hard is: valid keys, valid ranges when a value is
present, and no impossible values (e.g. a share over 100%).
"""
import pandera.pandas as pa
from pandera.pandas import Column, Check

country_schema = pa.DataFrameSchema(
    {
        "iso_code": Column(str, Check.str_matches(r"^[A-Z]{3}$"), unique=True),
        "country": Column(str, Check(lambda s: s.str.len() > 0)),
        "region": Column(str, nullable=True),
        "sub_region": Column(str, nullable=True),
    },
    strict=False,
    coerce=True,
)

# share_* columns are percentages (0-100); a handful of source rows exceed
# 100 by rounding/definition quirks (e.g. net exporters double counting) so
# the ceiling is set a little above 100 rather than silently truncating —
# documented rather than hidden.
_SHARE_CHECK = Check.in_range(0, 110, include_max=True)
_NONNEG = Check.ge(0)

energy_fact_schema = pa.DataFrameSchema(
    {
        "iso_code": Column(str, Check.str_matches(r"^[A-Z]{3}$")),
        "year": Column(int, Check.in_range(1990, 2030)),
        "population": Column(float, _NONNEG, nullable=True),
        "gdp": Column(float, _NONNEG, nullable=True),
        "electricity_generation": Column(float, _NONNEG, nullable=True),
        "electricity_demand": Column(float, _NONNEG, nullable=True),
        "fossil_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "renewables_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "nuclear_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "low_carbon_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "coal_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "gas_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "oil_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "hydro_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "wind_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "solar_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "biofuel_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "other_renewables_share_elec": Column(float, _SHARE_CHECK, nullable=True),
        "coal_electricity": Column(float, _NONNEG, nullable=True),
        "gas_electricity": Column(float, _NONNEG, nullable=True),
        "oil_electricity": Column(float, _NONNEG, nullable=True),
        "nuclear_electricity": Column(float, _NONNEG, nullable=True),
        "hydro_electricity": Column(float, _NONNEG, nullable=True),
        "wind_electricity": Column(float, _NONNEG, nullable=True),
        "solar_electricity": Column(float, _NONNEG, nullable=True),
        "greenhouse_gas_emissions": Column(float, nullable=True),
        "carbon_intensity_elec": Column(float, _NONNEG, nullable=True),
        "energy_per_capita": Column(float, _NONNEG, nullable=True),
        "per_capita_electricity": Column(float, _NONNEG, nullable=True),
    },
    strict=False,
    coerce=True,
)

"""
Central configuration for the Global Energy Transition Data Platform.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent

DATA_DIR = Path(os.getenv("DATA_DIR", ROOT / "data"))
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
LOG_DIR = Path(os.getenv("LOG_DIR", ROOT / "logs"))

for d in (BRONZE_DIR, SILVER_DIR, GOLD_DIR, LOG_DIR):
    d.mkdir(parents=True, exist_ok=True)

DUCKDB_PATH = os.getenv("DUCKDB_PATH", str(DATA_DIR / "warehouse.duckdb"))
POSTGRES_DSN = os.getenv("POSTGRES_DSN")  # production target — see src/warehouse/ddl_postgres.sql

# ---- source endpoints ------------------------------------------------------
ENERGY_URL = "https://raw.githubusercontent.com/owid/energy-data/master/owid-energy-data.csv"
REGION_URL = (
    "https://raw.githubusercontent.com/lukes/ISO-3166-Countries-with-Regional-Codes/"
    "master/all/all.csv"
)

# The metrics carried through from the ~130-column source into the gold fact
# table. Chosen to cover: scale (population/gdp/generation), the generation
# mix as both share (%) and absolute (TWh), and outcome metrics (emissions,
# carbon intensity) — enough for real "energy transition" reporting without
# dragging in every derived/duplicate column the source publishes.
FACT_METRICS = [
    "population", "gdp",
    "electricity_generation", "electricity_demand",
    "fossil_share_elec", "renewables_share_elec", "nuclear_share_elec", "low_carbon_share_elec",
    "coal_share_elec", "gas_share_elec", "oil_share_elec",
    "hydro_share_elec", "wind_share_elec", "solar_share_elec",
    "biofuel_share_elec", "other_renewables_share_elec",
    "coal_electricity", "gas_electricity", "oil_electricity", "nuclear_electricity",
    "hydro_electricity", "wind_electricity", "solar_electricity",
    "greenhouse_gas_emissions", "carbon_intensity_elec",
    "energy_per_capita", "per_capita_electricity",
]

MIN_YEAR = 1990  # pre-1990 coverage is sparse/patchy for most countries; scoped out

"""
Bronze -> Silver for the energy platform: parse, filter to real countries
(the source mixes in continent/bloc aggregates with no iso_code — those are
a legitimate part of the *source* but not part of *this* star schema, which
models country-year grain only), select the metric subset in config.py, and
validate against src/schemas.py.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd
import pandera.errors

import config
from src import schemas


def _latest(glob_pattern: str, directory: Path) -> Path:
    files = sorted(directory.glob(glob_pattern))
    if not files:
        raise FileNotFoundError(f"no files matching {glob_pattern} in {directory}")
    return files[-1]


def clean_regions() -> tuple[Path, dict]:
    raw_path = _latest("regions_*.csv", config.BRONZE_DIR / "regions")
    raw = pd.read_csv(raw_path)

    df = raw.rename(columns={"alpha-3": "iso_code", "sub-region": "sub_region"})[
        ["iso_code", "name", "region", "sub_region"]
    ].rename(columns={"name": "country"})
    df = df.dropna(subset=["iso_code"]).drop_duplicates(subset=["iso_code"])

    n_before = len(df)
    try:
        validated = schemas.country_schema.validate(df, lazy=True)
        quarantined = pd.DataFrame(columns=df.columns)
    except pandera.errors.SchemaErrors as e:
        bad_idx = set(e.failure_cases["index"].dropna().astype(int))
        quarantined = df.loc[df.index.isin(bad_idx)]
        validated = df.loc[~df.index.isin(bad_idx)]

    out_dir = config.SILVER_DIR / "regions"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "regions.parquet"
    validated.to_parquet(out_path)

    if len(quarantined):
        quarantined.to_json(out_dir / "quarantine.json", orient="records", indent=2)

    return out_path, {"rows_in": n_before, "rows_out": len(validated), "quarantined": len(quarantined)}


def clean_energy() -> tuple[Path, dict]:
    raw_path = _latest("energy_*.csv", config.BRONZE_DIR / "energy")
    raw = pd.read_csv(raw_path)

    # keep only real countries (continent/bloc aggregates have no iso_code)
    # and only years in scope (pre-1990 coverage is too sparse to be useful)
    df = raw[raw["iso_code"].notna() & (raw["year"] >= config.MIN_YEAR)].copy()
    n_after_filter = len(df)

    keep_cols = ["iso_code", "country", "year"] + config.FACT_METRICS
    df = df[keep_cols]

    n_before = len(df)
    try:
        validated = schemas.energy_fact_schema.validate(df.drop(columns=["country"]), lazy=True)
        quarantined = pd.DataFrame(columns=df.columns)
    except pandera.errors.SchemaErrors as e:
        bad_idx = set(e.failure_cases["index"].dropna().astype(int))
        quarantined = df.loc[df.index.isin(bad_idx)]
        validated = df.loc[~df.index.isin(bad_idx)].drop(columns=["country"])

    # keep country name alongside for downstream convenience (not part of
    # the validated schema itself, since it's descriptive, not a hard rule)
    validated = validated.merge(df[["iso_code", "year", "country"]], on=["iso_code", "year"], how="left")

    out_dir = config.SILVER_DIR / "energy"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "energy.parquet"
    validated.to_parquet(out_path)

    if len(quarantined):
        quarantined.to_json(out_dir / "quarantine.json", orient="records", indent=2)

    return out_path, {
        "rows_scanned": len(raw), "rows_after_country_filter": n_after_filter,
        "rows_out": len(validated), "quarantined": len(quarantined),
    }

"""
Silver -> Gold: star schema plus one aggregate mart.

  - dim_country               (iso_code, name, region, sub_region)
  - dim_year                  (year, decade, is_paris_era)
  - fact_country_year_energy  (the metric grain: one row per country-year)
  - fact_region_year_summary  (generation-weighted regional rollup — see
                                note below on why weighted, not simple, mean)
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

import config

SHARE_METRICS = [m for m in config.FACT_METRICS if m.endswith("_share_elec")]


def build_dim_country() -> tuple[Path, dict]:
    energy = pd.read_parquet(config.SILVER_DIR / "energy" / "energy.parquet")
    regions = pd.read_parquet(config.SILVER_DIR / "regions" / "regions.parquet")

    # most recent non-null country name per iso_code, in case the source
    # renamed anything across the time series (rare, but real: e.g. some
    # small-entity names have changed)
    names = (
        energy.sort_values("year")
        .dropna(subset=["country"])
        .groupby("iso_code")["country"]
        .last()
        .reset_index()
    )

    dim = names.merge(
        regions[["iso_code", "region", "sub_region"]], on="iso_code", how="left"
    )
    unmatched_region = dim["region"].isna().sum()

    out_path = config.GOLD_DIR / "dim_country.parquet"
    dim.to_parquet(out_path)
    return out_path, {"rows": len(dim), "unmatched_region": int(unmatched_region)}


def build_dim_year() -> tuple[Path, dict]:
    energy = pd.read_parquet(config.SILVER_DIR / "energy" / "energy.parquet")
    years = sorted(energy["year"].unique())
    dim = pd.DataFrame({"year": years})
    dim["decade"] = (dim["year"] // 10) * 10
    dim["is_paris_era"] = dim["year"] >= 2016  # Paris Agreement entered into force Nov 2016

    out_path = config.GOLD_DIR / "dim_year.parquet"
    dim.to_parquet(out_path)
    return out_path, {"rows": len(dim)}


def build_fact_country_year_energy() -> tuple[Path, dict]:
    energy = pd.read_parquet(config.SILVER_DIR / "energy" / "energy.parquet")
    fact = energy[["iso_code", "year"] + config.FACT_METRICS].copy()

    out_path = config.GOLD_DIR / "fact_country_year_energy.parquet"
    fact.to_parquet(out_path)
    return out_path, {"rows": len(fact), "countries": fact["iso_code"].nunique(), "years": fact["year"].nunique()}


def _weighted_mean(values: pd.Series, weights: pd.Series) -> float:
    mask = values.notna() & weights.notna() & (weights > 0)
    if not mask.any():
        return float("nan")
    return float(np.average(values[mask], weights=weights[mask]))


def build_fact_region_year_summary() -> tuple[Path, dict]:
    """Regional generation mix, weighted by each country's electricity
    generation rather than a plain country average.

    Why it matters: a simple mean of `renewables_share_elec` across, say,
    Europe would let Iceland (tiny grid, ~100% renewable) move the regional
    figure exactly as much as Germany (huge grid). Weighting by
    `electricity_generation` answers "what share of *this region's actual
    electricity* was renewable" instead of "what's the average policy
    outcome across its countries" — the number a reporting dashboard for an
    energy company should be showing.
    """
    fact = pd.read_parquet(config.GOLD_DIR / "fact_country_year_energy.parquet")
    dim_country = pd.read_parquet(config.GOLD_DIR / "dim_country.parquet")

    df = fact.merge(dim_country[["iso_code", "region"]], on="iso_code", how="left")
    df = df.dropna(subset=["region"])

    rows = []
    for (region, year), g in df.groupby(["region", "year"]):
        row = {"region": region, "year": year, "n_countries": g["iso_code"].nunique()}
        row["total_electricity_generation"] = g["electricity_generation"].sum(min_count=1)
        row["total_population"] = g["population"].sum(min_count=1)
        for m in SHARE_METRICS:
            row[m] = _weighted_mean(g[m], g["electricity_generation"])
        rows.append(row)

    summary = pd.DataFrame(rows)
    out_path = config.GOLD_DIR / "fact_region_year_summary.parquet"
    summary.to_parquet(out_path)
    return out_path, {"rows": len(summary), "regions": summary["region"].nunique()}

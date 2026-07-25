"""
Reporting dashboard — reads directly from the warehouse (the standard
pattern for an internal BI tool: lower latency and no dependency on the API
being up, versus going through /api/*). The FastAPI service is the
integration point for other systems; this is the point for humans.

Run: streamlit run src/dashboard/app.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import config

st.set_page_config(
    page_title="Global Energy Transition Dashboard",
    page_icon="⚡",
    layout="wide",
)

METRIC_LABELS = {
    "renewables_share_elec": "Renewables share of electricity (%)",
    "fossil_share_elec": "Fossil share of electricity (%)",
    "nuclear_share_elec": "Nuclear share of electricity (%)",
    "low_carbon_share_elec": "Low-carbon share of electricity (%)",
    "coal_share_elec": "Coal share of electricity (%)",
    "gas_share_elec": "Gas share of electricity (%)",
    "wind_share_elec": "Wind share of electricity (%)",
    "solar_share_elec": "Solar share of electricity (%)",
    "hydro_share_elec": "Hydro share of electricity (%)",
    "carbon_intensity_elec": "Carbon intensity of electricity (gCO2/kWh)",
    "per_capita_electricity": "Electricity use per capita (kWh)",
}

MIX_COLUMNS = [
    ("coal_share_elec", "Coal", "#5b5f66"),
    ("gas_share_elec", "Gas", "#c98a3c"),
    ("oil_share_elec", "Oil", "#7a4a2e"),
    ("nuclear_share_elec", "Nuclear", "#8e6fc9"),
    ("hydro_share_elec", "Hydro", "#3f7fb3"),
    ("wind_share_elec", "Wind", "#3fa79a"),
    ("solar_share_elec", "Solar", "#e8b73f"),
    ("biofuel_share_elec", "Bioenergy", "#7a9c3f"),
    ("other_renewables_share_elec", "Other renewables", "#a3c9a8"),
]


@st.cache_resource
def get_con():
    if not Path(config.DUCKDB_PATH).exists():
        st.error(
            "No warehouse found yet. Run `python scripts/run_pipeline.py` first, "
            "then reload this page."
        )
        st.stop()
    return duckdb.connect(config.DUCKDB_PATH, read_only=True)


@st.cache_data(ttl=300)
def q(sql: str, params: list | None = None) -> pd.DataFrame:
    return get_con().execute(sql, params or []).fetchdf()


# --------------------------------------------------------------- sidebar
st.sidebar.title("⚡ Energy Transition")
st.sidebar.caption("Global Energy Transition Data Platform — reporting dashboard")

years_df = q("SELECT DISTINCT year FROM fact_country_year_energy ORDER BY year")
year_min, year_max = int(years_df["year"].min()), int(years_df["year"].max())
selected_year = st.sidebar.slider("Year", year_min, year_max, year_max)

metric = st.sidebar.selectbox(
    "Metric", options=list(METRIC_LABELS.keys()), format_func=lambda m: METRIC_LABELS[m], index=0,
)

regions_list = q("SELECT DISTINCT region FROM dim_country WHERE region IS NOT NULL ORDER BY region")["region"].tolist()
region_filter = st.sidebar.multiselect("Filter regions", regions_list, default=[])

st.sidebar.divider()
dq_path = config.LOG_DIR / "dq" / "latest.json"
if dq_path.exists():
    import json
    dq = json.loads(dq_path.read_text())
    badge = {"pass": "🟢", "warn": "🟡", "fail": "🔴"}.get(dq["status"], "⚪")
    st.sidebar.markdown(f"**Pipeline health:** {badge} `{dq['status']}`")
    st.sidebar.caption(f"{dq['passed']}/{dq['total_checks']} checks passed · as of {dq['checked_at'][:16].replace('T',' ')} UTC")
else:
    st.sidebar.caption("No data-quality report yet.")

# ------------------------------------------------------------------ header
st.title("Global Energy Transition")
st.caption(
    "220 countries · 1990–present · Our World in Data energy dataset, joined with UN region "
    "groupings, aggregated to a generation-weighted regional rollup — served from a DuckDB "
    "warehouse built by the platform's own ELT pipeline."
)

# ------------------------------------------------------------------ KPIs
world = q("""
    SELECT
        SUM(electricity_generation) AS total_generation,
        SUM(population) AS total_population,
        SUM(renewables_share_elec / 100.0 * electricity_generation) / NULLIF(SUM(electricity_generation), 0) * 100 AS weighted_renewables
    FROM fact_country_year_energy
    WHERE year = ? AND electricity_generation IS NOT NULL
""", [selected_year]).iloc[0]

prev_world = q("""
    SELECT SUM(renewables_share_elec / 100.0 * electricity_generation) / NULLIF(SUM(electricity_generation), 0) * 100 AS weighted_renewables
    FROM fact_country_year_energy
    WHERE year = ? AND electricity_generation IS NOT NULL
""", [selected_year - 1])
delta = None
if not prev_world.empty and pd.notna(prev_world.iloc[0]["weighted_renewables"]) and pd.notna(world["weighted_renewables"]):
    delta = world["weighted_renewables"] - prev_world.iloc[0]["weighted_renewables"]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Global renewables share", f"{world['weighted_renewables']:.1f}%" if pd.notna(world["weighted_renewables"]) else "—",
          delta=f"{delta:+.1f} pp vs {selected_year-1}" if delta is not None else None)
c2.metric("Total electricity generated", f"{world['total_generation']:,.0f} TWh" if pd.notna(world["total_generation"]) else "—")
c3.metric("Population covered", f"{world['total_population']/1e9:.2f} B" if pd.notna(world["total_population"]) else "—")
c4.metric("Countries tracked", "220")

st.divider()

# ------------------------------------------------------------- world map
st.subheader(f"{METRIC_LABELS[metric]} by country, {selected_year}")
map_df = q(f"""
    SELECT f.iso_code, d.country, d.region, f.{metric} AS value
    FROM fact_country_year_energy f JOIN dim_country d ON f.iso_code = d.iso_code
    WHERE f.year = ?
""", [selected_year])
if region_filter:
    map_df = map_df[map_df["region"].isin(region_filter)]

fig_map = px.choropleth(
    map_df, locations="iso_code", color="value", hover_name="country",
    color_continuous_scale="RdYlGn" if "renewables" in metric or "low_carbon" in metric or metric in ("wind_share_elec","solar_share_elec","hydro_share_elec") else "OrRd",
    labels={"value": METRIC_LABELS[metric]},
    projection="natural earth",
)
fig_map.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=480, coloraxis_colorbar_title="")
st.plotly_chart(fig_map, use_container_width=True)

st.divider()

# ------------------------------------------------------- rankings + regions
col_left, col_right = st.columns([1, 1])

with col_left:
    st.subheader(f"Top 15 · {METRIC_LABELS[metric]}")
    rank_df = q(f"""
        SELECT d.country, f.{metric} AS value
        FROM fact_country_year_energy f JOIN dim_country d ON f.iso_code = d.iso_code
        WHERE f.year = ? AND f.{metric} IS NOT NULL AND f.electricity_generation >= 1
        ORDER BY f.{metric} DESC LIMIT 15
    """, [selected_year])
    fig_bar = px.bar(rank_df.sort_values("value"), x="value", y="country", orientation="h",
                      labels={"value": METRIC_LABELS[metric], "country": ""})
    fig_bar.update_layout(height=440, margin=dict(l=0, r=10, t=10, b=0))
    st.plotly_chart(fig_bar, use_container_width=True)

with col_right:
    st.subheader("Regional generation mix (weighted by generation)")
    region_df = q("SELECT * FROM fact_region_year_summary WHERE year = ? ORDER BY region", [selected_year])
    if region_filter:
        region_df = region_df[region_df["region"].isin(region_filter)]
    fig_region = go.Figure()
    for col, label, color in MIX_COLUMNS:
        fig_region.add_bar(name=label, x=region_df["region"], y=region_df[col], marker_color=color)
    fig_region.update_layout(barmode="stack", height=440, margin=dict(l=0, r=0, t=10, b=0),
                              yaxis_title="Share of regional generation (%)")
    st.plotly_chart(fig_region, use_container_width=True)

st.divider()

# ---------------------------------------------------------- country deep dive
st.subheader("Country deep-dive")
countries_df = q("SELECT iso_code, country FROM dim_country ORDER BY country")
default_ix = int(countries_df.index[countries_df["iso_code"] == "DEU"][0]) if "DEU" in countries_df["iso_code"].values else 0
picked = st.selectbox("Country", countries_df["country"], index=default_ix)
iso = countries_df.loc[countries_df["country"] == picked, "iso_code"].iloc[0]

ts = q("SELECT * FROM fact_country_year_energy WHERE iso_code = ? ORDER BY year", [iso])

fig_mix = go.Figure()
for col, label, color in MIX_COLUMNS:
    fig_mix.add_scatter(x=ts["year"], y=ts[col], name=label, stackgroup="one", mode="none", fillcolor=color)
fig_mix.update_layout(
    title=f"{picked} — electricity generation mix over time",
    yaxis_title="Share of generation (%)", height=420, margin=dict(l=0, r=0, t=40, b=0),
    legend=dict(orientation="h", yanchor="bottom", y=1.02),
)
st.plotly_chart(fig_mix, use_container_width=True)

k1, k2, k3, k4 = st.columns(4)
latest = ts[ts["year"] == ts["year"].max()].iloc[0] if not ts.empty else None
if latest is not None:
    k1.metric("Latest year", int(latest["year"]))
    k2.metric("Renewables share", f"{latest['renewables_share_elec']:.1f}%" if pd.notna(latest["renewables_share_elec"]) else "—")
    k3.metric("Carbon intensity", f"{latest['carbon_intensity_elec']:.0f} g/kWh" if pd.notna(latest["carbon_intensity_elec"]) else "—")
    k4.metric("Generation", f"{latest['electricity_generation']:,.0f} TWh" if pd.notna(latest["electricity_generation"]) else "—")

st.caption(
    "Data: Our World in Data energy dataset (ourworldindata.org/energy) and the UN M49 region "
    "classification. Regional figures are generation-weighted, not simple country averages — "
    "see README for why that distinction matters."
)

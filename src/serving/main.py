"""
Serving layer — read-only API over the warehouse, plus observability
endpoints (run history, data-quality reports).

Uses a single persistent read-only connection opened at startup rather than
reconnecting per request: cheaper, and it lets the scheduler process hold
its own read-write connection for pipeline runs without the two fighting
over the file lock. A lock guards query execution since FastAPI can run
sync endpoint functions across multiple worker threads.
"""
from __future__ import annotations

import json
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

import config
from src.warehouse.duckdb_loader import get_connection

_db_lock = threading.Lock()
_state: dict = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    from pathlib import Path
    if Path(config.DUCKDB_PATH).exists():
        _state["con"] = get_connection(read_only=True)
    else:
        _state["con"] = None
    yield
    if _state["con"] is not None:
        _state["con"].close()


app = FastAPI(
    title="Global Energy Transition Data Platform API",
    description="Serving layer over an ELT pipeline built on Our World in Data's global "
                 "energy dataset: generation mix, emissions and carbon intensity for 220 "
                 "countries, 1990-present, joined with UN region groupings.",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def _query(sql: str, params: list | None = None):
    if _state.get("con") is None:
        raise HTTPException(503, "warehouse not initialized yet — run the pipeline first (python scripts/run_pipeline.py)")
    with _db_lock:
        return _state["con"].execute(sql, params or []).fetchdf()


def _query_one(sql: str, params: list | None = None):
    if _state.get("con") is None:
        raise HTTPException(503, "warehouse not initialized yet — run the pipeline first (python scripts/run_pipeline.py)")
    with _db_lock:
        return _state["con"].execute(sql, params or []).fetchone()


@app.get("/api/countries")
def countries():
    df = _query("SELECT * FROM dim_country ORDER BY country")
    return json.loads(df.to_json(orient="records", date_format="iso"))


@app.get("/api/countries/{iso_code}/timeseries")
def country_timeseries(iso_code: str):
    df = _query(
        "SELECT * FROM fact_country_year_energy WHERE iso_code = ? ORDER BY year",
        [iso_code.upper()],
    )
    if df.empty:
        raise HTTPException(404, f"no data for iso_code={iso_code}")
    return json.loads(df.to_json(orient="records", date_format="iso"))


@app.get("/api/regions")
def regions(year: int | None = None):
    if year:
        df = _query("SELECT * FROM fact_region_year_summary WHERE year = ? ORDER BY region", [year])
    else:
        df = _query("SELECT * FROM fact_region_year_summary ORDER BY region, year")
    return json.loads(df.to_json(orient="records", date_format="iso"))


@app.get("/api/rankings")
def rankings(
    metric: str = Query("renewables_share_elec"),
    year: int = Query(2023),
    n: int = Query(20, le=220),
    ascending: bool = False,
    min_generation_twh: float = Query(1.0, description="exclude tiny grids that make noisy leaderboards"),
):
    allowed = set(config.FACT_METRICS)
    if metric not in allowed:
        raise HTTPException(400, f"unknown metric '{metric}'. allowed: {sorted(allowed)}")

    order = "ASC" if ascending else "DESC"
    df = _query(f"""
        SELECT f.iso_code, d.country, d.region, f.year, f.{metric} AS value,
               f.electricity_generation
        FROM fact_country_year_energy f
        JOIN dim_country d ON f.iso_code = d.iso_code
        WHERE f.year = ? AND f.{metric} IS NOT NULL AND f.electricity_generation >= ?
        ORDER BY f.{metric} {order}
        LIMIT ?
    """, [year, min_generation_twh, n])
    return json.loads(df.to_json(orient="records", date_format="iso"))


@app.get("/api/summary")
def summary():
    n_countries = _query_one("SELECT COUNT(*) FROM dim_country")[0]
    year_range = _query_one("SELECT MIN(year), MAX(year) FROM fact_country_year_energy")
    latest_year = year_range[1]
    world_row = _query_one("""
        SELECT SUM(electricity_generation), SUM(population)
        FROM fact_country_year_energy WHERE year = ?
    """, [latest_year])
    global_renewables = _query_one("""
        SELECT SUM(renewables_share_elec / 100.0 * electricity_generation) / NULLIF(SUM(electricity_generation), 0) * 100
        FROM fact_country_year_energy WHERE year = ? AND renewables_share_elec IS NOT NULL AND electricity_generation IS NOT NULL
    """, [latest_year])[0]
    return {
        "countries": n_countries,
        "year_min": year_range[0],
        "year_max": latest_year,
        "latest_year_total_generation_twh": round(world_row[0], 1) if world_row[0] else None,
        "latest_year_total_population": int(world_row[1]) if world_row[1] else None,
        "latest_year_global_renewables_share_elec": round(global_renewables, 2) if global_renewables else None,
    }


@app.get("/api/runs")
def list_runs(limit: int = 20):
    index_path = config.LOG_DIR / "runs_index.jsonl"
    if not index_path.exists():
        return []
    lines = index_path.read_text().strip().splitlines()
    records = [json.loads(l) for l in lines]
    records.sort(key=lambda r: r["started_at"], reverse=True)
    return records[:limit]


@app.get("/api/runs/{run_id}")
def run_detail(run_id: str):
    path = config.LOG_DIR / "runs" / f"{run_id}.json"
    if not path.exists():
        raise HTTPException(404, f"no run found with id={run_id}")
    return json.loads(path.read_text())


@app.get("/api/data-quality")
def data_quality():
    path = config.LOG_DIR / "dq" / "latest.json"
    if not path.exists():
        raise HTTPException(404, "no data-quality report yet — run the pipeline first")
    return json.loads(path.read_text())


@app.get("/api/health")
def health():
    return {"status": "ok"}

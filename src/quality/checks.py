"""
Post-load data-quality checks — the second line of defence behind the
pandera schemas in silver, covering things only visible once the whole
warehouse is assembled.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

import duckdb


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str
    severity: str = "error"


def _check(name, passed, detail, severity="error") -> CheckResult:
    return CheckResult(name, bool(passed), detail, severity)


def run_all_checks(con: duckdb.DuckDBPyConnection) -> list[CheckResult]:
    results = []

    # ---- dim_country --------------------------------------------------
    n_countries = con.execute("SELECT COUNT(*) FROM dim_country").fetchone()[0]
    results.append(_check(
        "country_count_plausible", 150 <= n_countries <= 260,
        f"expected roughly 150-260 countries, found {n_countries}",
    ))

    dup_iso = con.execute("""
        SELECT COUNT(*) FROM (SELECT iso_code FROM dim_country GROUP BY iso_code HAVING COUNT(*) > 1)
    """).fetchone()[0]
    results.append(_check("dim_country_pk_unique", dup_iso == 0, f"{dup_iso} duplicate iso_code(s)"))

    unmatched_region = con.execute("SELECT COUNT(*) FROM dim_country WHERE region IS NULL").fetchone()[0]
    unmatched_pct = 100 * unmatched_region / n_countries if n_countries else 0
    results.append(_check(
        "region_mapping_coverage", unmatched_pct < 10,
        f"{unmatched_region} countries ({unmatched_pct:.1f}%) have no region match", severity="warn",
    ))

    # ---- fact_country_year_energy --------------------------------------
    n_fact = con.execute("SELECT COUNT(*) FROM fact_country_year_energy").fetchone()[0]
    results.append(_check("fact_rows_present", n_fact > 1000, f"{n_fact} rows in fact_country_year_energy"))

    dup_pk = con.execute("""
        SELECT COUNT(*) FROM (
            SELECT iso_code, year FROM fact_country_year_energy GROUP BY iso_code, year HAVING COUNT(*) > 1
        )
    """).fetchone()[0]
    results.append(_check("fact_energy_pk_unique", dup_pk == 0, f"{dup_pk} duplicate (iso_code, year) pairs"))

    orphans = con.execute("""
        SELECT COUNT(*) FROM fact_country_year_energy f
        LEFT JOIN dim_country d ON f.iso_code = d.iso_code
        WHERE d.iso_code IS NULL
    """).fetchone()[0]
    results.append(_check("fact_energy_referential_integrity", orphans == 0, f"{orphans} rows reference an unknown iso_code"))

    bad_shares = con.execute("""
        SELECT COUNT(*) FROM fact_country_year_energy
        WHERE renewables_share_elec < 0 OR renewables_share_elec > 110
           OR fossil_share_elec < 0 OR fossil_share_elec > 110
    """).fetchone()[0]
    results.append(_check("share_metrics_within_range", bad_shares == 0, f"{bad_shares} rows with an out-of-range share"))

    if n_fact:
        latest_year = con.execute("SELECT MAX(year) FROM fact_country_year_energy").fetchone()[0]
        current_year = datetime.now(timezone.utc).year
        results.append(_check(
            "data_recency", latest_year >= current_year - 3,
            f"latest year in the warehouse is {latest_year} (current year {current_year})",
            severity="warn",
        ))

        null_renewables = con.execute(
            "SELECT COUNT(*) FROM fact_country_year_energy WHERE renewables_share_elec IS NULL"
        ).fetchone()[0]
        null_pct = 100 * null_renewables / n_fact
        results.append(_check(
            "renewables_share_completeness", null_pct < 40,
            f"{null_pct:.1f}% of rows are missing renewables_share_elec", severity="warn",
        ))

    # ---- fact_region_year_summary ---------------------------------------
    n_region = con.execute("SELECT COUNT(*) FROM fact_region_year_summary").fetchone()[0]
    results.append(_check("region_rollup_present", n_region > 0, f"{n_region} rows in fact_region_year_summary", severity="warn"))

    bad_region_shares = con.execute("""
        SELECT COUNT(*) FROM fact_region_year_summary
        WHERE renewables_share_elec IS NOT NULL AND (renewables_share_elec < 0 OR renewables_share_elec > 110)
    """).fetchone()[0]
    results.append(_check("region_rollup_shares_within_range", bad_region_shares == 0, f"{bad_region_shares} rows with an out-of-range regional share"))

    return results


def summarize(results: list[CheckResult]) -> dict:
    errors = [r for r in results if not r.passed and r.severity == "error"]
    warnings = [r for r in results if not r.passed and r.severity == "warn"]
    return {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "total_checks": len(results),
        "passed": sum(r.passed for r in results),
        "failed_errors": len(errors),
        "failed_warnings": len(warnings),
        "status": "fail" if errors else ("warn" if warnings else "pass"),
        "checks": [r.__dict__ for r in results],
    }

"""
Bronze-layer connector #2 — ISO 3166 country-to-region/sub-region mapping.
Used to enrich dim_country with a real region grouping (UN geoscheme), since
the energy dataset itself has no region field for country-level rows.
"""
from __future__ import annotations

import hashlib
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

import config


def _fetch(url: str, timeout: int = 60) -> bytes:
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.read()


def ingest_region_mapping() -> tuple[Path, dict]:
    raw = _fetch(config.REGION_URL)
    checksum = hashlib.sha256(raw).hexdigest()[:16]
    ingested_at = datetime.now(timezone.utc)

    out_dir = config.BRONZE_DIR / "regions"
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = ingested_at.strftime("%Y%m%dT%H%M%SZ")
    raw_path = out_dir / f"regions_{stamp}_{checksum}.csv"
    raw_path.write_bytes(raw)

    meta = {
        "source_url": config.REGION_URL,
        "ingested_at": ingested_at.isoformat(),
        "checksum_sha256": checksum,
        "size_bytes": len(raw),
    }
    (out_dir / f"regions_{stamp}_{checksum}.meta.json").write_text(json.dumps(meta, indent=2))

    df = pd.read_csv(raw_path)
    if len(df) == 0 or "alpha-3" not in df.columns:
        raise ValueError("region mapping source looks malformed")

    return raw_path, {"rows": len(df), "bytes": len(raw), "raw_path": str(raw_path)}

"""
Bronze-layer connector #1 — Our World in Data's global energy dataset:
~130 metrics per country per year (1900-present), covering generation mix,
consumption, emissions and carbon intensity. Real, actively maintained,
mirrored on GitHub by the publisher itself.

Bronze contract: land the response byte-for-byte with a checksum, and only
create a new bronze snapshot if the content actually changed since the last
run — this dataset updates a few times a year, not continuously, so a naive
"always re-fetch and re-land" approach would fill bronze with hundreds of
identical files.
"""
from __future__ import annotations

import hashlib
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

import config


def _fetch(url: str, timeout: int = 120) -> bytes:
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.read()


def _latest_checksum(out_dir: Path) -> str | None:
    metas = sorted(out_dir.glob("energy_*.meta.json"))
    if not metas:
        return None
    return json.loads(metas[-1].read_text())["checksum_sha256"]


def ingest_energy_data() -> tuple[Path, dict]:
    raw = _fetch(config.ENERGY_URL)
    checksum = hashlib.sha256(raw).hexdigest()[:16]
    ingested_at = datetime.now(timezone.utc)

    out_dir = config.BRONZE_DIR / "energy"
    out_dir.mkdir(parents=True, exist_ok=True)

    previous_checksum = _latest_checksum(out_dir)
    unchanged = checksum == previous_checksum

    stamp = ingested_at.strftime("%Y%m%dT%H%M%SZ")
    raw_path = out_dir / f"energy_{stamp}_{checksum}.csv"
    meta_path = out_dir / f"energy_{stamp}_{checksum}.meta.json"

    if not unchanged:
        raw_path.write_bytes(raw)
        meta_path.write_text(json.dumps({
            "source_url": config.ENERGY_URL,
            "ingested_at": ingested_at.isoformat(),
            "checksum_sha256": checksum,
            "size_bytes": len(raw),
            "changed_from_previous": previous_checksum is not None,
        }, indent=2))

    # sanity-parse regardless, so a corrupt download fails loudly even when
    # the checksum happens to collide (extremely unlikely, but this is the
    # cheap belt-and-braces check)
    df = pd.read_csv(pd.io.common.BytesIO(raw))
    if len(df) < 1000 or "iso_code" not in df.columns:
        raise ValueError("energy source looks malformed (too few rows or missing iso_code column)")

    latest_path = raw_path if not unchanged else sorted(out_dir.glob("energy_*.csv"))[-1]
    return latest_path, {
        "rows": len(df), "bytes": len(raw), "raw_path": str(latest_path),
        "new_snapshot": not unchanged,
    }

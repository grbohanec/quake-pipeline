"""Pull shaking intensity for California earthquakes from the USGS API into the raw layer.

The main USGS ingest reads the CSV format, which has no intensity columns. The
GeoJSON format of the same API adds them, along with a few other per-event fields:

* mmi   -- maximum Modified Mercalli Intensity (I-XII) from ShakeMap, which is built from
           instrument recordings. The US counterpart of JMA's shindo.
* cdi   -- maximum intensity from "Did You Feel It?" (DYFI), built from public reports
* felt  -- number of DYFI reports
* alert -- PAGER alert level (green / yellow / orange / red), for damaging quakes
* sig   -- USGS significance score, 0 to ~1000+

ShakeMap and DYFI are revised for days after a quake as recordings and reports come
in, so every run pulls the last --days (default 45) again; the clean step keeps the
newest version of each event. --since backfills further back, one year per request.

Raw files keep every value as a string, like the main ingest.
"""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

from quake_pipeline.ingest.usgs import BASE_URL, MAX_EVENTS_PER_QUERY, _iso, _parse_dt, make_session
from quake_pipeline.regions import CALIFORNIA_BBOX

log = logging.getLogger(__name__)

SOURCE = "usgs_intensity"
MIN_MAG = 2.5  # ShakeMap and DYFI are rare below this
DEFAULT_DAYS = 45  # covers the dashboard's 30 days plus late ShakeMap/DYFI revisions

# GeoJSON property -> raw column, named like the CSV columns where both exist.
PROPERTIES = {
    "time": "time",
    "updated": "updated",
    "mag": "mag",
    "magType": "magType",
    "place": "place",
    "type": "type",
    "net": "net",
    "status": "status",
    "mmi": "mmi",
    "cdi": "cdi",
    "felt": "felt",
    "alert": "alert",
    "sig": "sig",
    "tsunami": "tsunami",
}
COLUMNS = ["id", "latitude", "longitude", "depth", *PROPERTIES.values()]


def _text(v) -> str:
    return "" if v is None else str(v)


def _ms_to_iso(ms) -> str:
    """GeoJSON times are epoch milliseconds; store them like the CSV's ISO strings."""
    if ms is None:
        return ""
    return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def features_to_frame(geojson: dict) -> pd.DataFrame:
    rows = []
    for f in geojson.get("features", []):
        p = f.get("properties") or {}
        coords = ((f.get("geometry") or {}).get("coordinates") or []) + [None] * 3
        row = {"id": _text(f.get("id")), "longitude": _text(coords[0])}
        row |= {"latitude": _text(coords[1]), "depth": _text(coords[2])}
        for prop, col in PROPERTIES.items():
            v = p.get(prop)
            row[col] = _ms_to_iso(v) if prop in ("time", "updated") else _text(v)
        rows.append(row)
    return pd.DataFrame(rows, columns=COLUMNS, dtype=str)


def fetch(start: datetime, end: datetime, session: requests.Session, timeout: int = 120) -> pd.DataFrame:
    (lat0, lat1), (lon0, lon1) = CALIFORNIA_BBOX["lat"], CALIFORNIA_BBOX["lon"]
    params = {
        "format": "geojson",
        "starttime": _iso(start),
        "endtime": _iso(end),
        "minmagnitude": MIN_MAG,
        "eventtype": "earthquake",
        "minlatitude": lat0,
        "maxlatitude": lat1,
        "minlongitude": lon0,
        "maxlongitude": lon1,
        "orderby": "time-asc",
        "limit": MAX_EVENTS_PER_QUERY,
    }
    resp = session.get(f"{BASE_URL}/query", params=params, timeout=timeout)
    resp.raise_for_status()
    df = features_to_frame(resp.json())
    if len(df) >= MAX_EVENTS_PER_QUERY:  # a year of M2.5+ in the California box is a few thousand
        raise RuntimeError(f"{_iso(start)}..{_iso(end)} hit the {MAX_EVENTS_PER_QUERY:,}-event limit")
    return df


def windows(start: datetime, end: datetime) -> list[tuple[datetime, datetime]]:
    """One window per calendar year, so a long backfill stays far under the event limit."""
    out, cur = [], start
    while cur < end:
        nxt = min(datetime(cur.year + 1, 1, 1, tzinfo=timezone.utc), end)
        out.append((cur, nxt))
        cur = nxt
    return out


def run(start: datetime, end: datetime, data_dir: Path, session: requests.Session | None = None) -> int:
    session = session or make_session()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    part_dir = data_dir / "raw" / SOURCE / f"run_id={run_id}"
    total = 0
    for a, b in windows(start, end):
        df = fetch(a, b, session)
        if df.empty:
            continue
        part_dir.mkdir(parents=True, exist_ok=True)
        df.assign(_source=SOURCE, _ingested_at=run_id).to_parquet(
            part_dir / f"{a:%Y%m%dT%H%M%S}_{b:%Y%m%dT%H%M%S}.parquet", index=False
        )
        with_mmi = (df["mmi"] != "").sum()
        log.info("%s..%s  %5d events, %d with ShakeMap intensity", _iso(a), _iso(b), len(df), with_mmi)
        total += len(df)
    log.info("Done: %d events (run_id=%s)", total, run_id)
    return total


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Ingest USGS shaking intensity (MMI, DYFI) for the California.")
    p.add_argument("--days", type=int, default=DEFAULT_DAYS, help="pull the last N days (default 45)")
    p.add_argument("--since", default=None, help="backfill from this date (UTC) instead of --days")
    p.add_argument("--data-dir", type=Path, default=Path("data"))
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    now = datetime.now(timezone.utc)
    start = _parse_dt(args.since) if args.since else now - timedelta(days=args.days)
    run(start, now, args.data_dir)


if __name__ == "__main__":
    main()

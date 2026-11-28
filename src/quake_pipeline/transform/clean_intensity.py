"""Build the clean layer for California shaking intensity (from ingest.usgs_intensity).

Same steps as the main USGS clean layer (typed, newest version of each event,
sanity checks, partitioned by year), with the intensity columns added. Every
run re-pulls the last 45 days, so most events appear many times in raw; only
the newest revision is kept. Only rows inside the current California box are kept;
raw may also hold pulls from an earlier, wider region.

clean/usgs_intensity/year=YYYY/   one row per California earthquake (M2.5+), with
                                  ShakeMap MMI, DYFI intensity and felt-report count
                                  where USGS has them
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from quake_pipeline.ingest.usgs_intensity import SOURCE
from quake_pipeline.regions import CALIFORNIA_BBOX, bbox_sql
from quake_pipeline.transform import clean

# raw column -> (clean column name, SQL type)
COLUMNS = {
    "id": ("event_id", "VARCHAR"),
    "time": ("event_time", "TIMESTAMPTZ"),
    "updated": ("updated_at", "TIMESTAMPTZ"),
    "latitude": ("latitude", "DOUBLE"),
    "longitude": ("longitude", "DOUBLE"),
    "depth": ("depth_km", "DOUBLE"),
    "mag": ("mag", "DOUBLE"),
    "magType": ("mag_type", "VARCHAR"),
    "place": ("place", "VARCHAR"),
    "type": ("event_type", "VARCHAR"),
    "net": ("network", "VARCHAR"),
    "status": ("review_status", "VARCHAR"),
    "mmi": ("mmi", "DOUBLE"),
    "cdi": ("cdi", "DOUBLE"),
    "felt": ("felt", "INTEGER"),
    "alert": ("alert", "VARCHAR"),
    "sig": ("sig", "INTEGER"),
    "tsunami": ("tsunami", "INTEGER"),
}
SUMMARY_FILE = "clean_summary_intensity.json"
# The clean layer covers the box the ingest asks USGS for now. Raw may also hold pulls from
# an earlier, wider region (the West Coast, before it was narrowed to California).
SCOPE = bbox_sql(CALIFORNIA_BBOX)


def build(data_dir: Path) -> dict:
    return clean.build(data_dir, SOURCE, COLUMNS, clean.CHECKS, SUMMARY_FILE, scope=SCOPE)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Build the clean California intensity layer from raw files.")
    p.add_argument("--data-dir", type=Path, default=Path("data"))
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    build(args.data_dir)


if __name__ == "__main__":
    main()

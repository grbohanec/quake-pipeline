"""Build the gold layer: small, purpose-built tables for the dashboard.

    raw (what USGS sent) -> clean (what we trust) -> gold (what a reader needs)

Each gold table answers one question the dashboard asks ("how many quakes per
day?", "what were the strongest this year?"), so the page loads a few kilobytes
instead of 1.5 million rows. Every table is written twice:

* data/gold/<name>.parquet -- synced to S3 with the other layers, queryable in Athena
* <site-dir>/<name>.json   -- the same rows in a compact form the web page reads

Only built after the quality checks pass, so the dashboard never shows a bad build.
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from quake_pipeline.regions import CALIFORNIA_BBOX, CALIFORNIA_OUTLINE, inside_sql

log = logging.getLogger(__name__)

MAP_MIN_MAG = 2.5  # below this, coverage is mostly the US network; the world map would be misleading
MAP_DAYS = 30
DAILY_DAYS = 90
STRONGEST_N = 10
RUNS_SHOWN = 30
JAPAN_BBOX = {"lat": (24, 46), "lon": (122, 150)}
JAPAN_MAP_MIN_MAG = 2.0  # JMA locates thousands of tiny quakes a month; the map keeps the ones people notice
FELT_SHOWN = 10
# JMA shindo levels, weakest to strongest. 5 and 6 were single levels until 1996, so they sit
# between their lower and upper halves.
SHINDO_ORDER = ["1", "2", "3", "4", "5-", "5", "5+", "6-", "6", "6+", "7"]
CALIFORNIA_SHOWN = 10
BASELINE_DAYS = 360  # "typical" activity: the 30-day average over the year before the map window
# USGS doesn't run one California network: its catalog merges events from regional networks,
# and each event keeps the code of the network that located it.
NETWORKS = {
    "ci": "Southern California Seismic Network",
    "nc": "Northern California Seismic Network",
    "bk": "Berkeley Digital Seismic Network",
    "uw": "Pacific Northwest Seismic Network",
    "nn": "Nevada Seismic Network",
    "us": "USGS National Earthquake Information Center",
    "uu": "University of Utah Seismograph Stations",
    "mb": "Montana Regional Seismic Network",
}


def _rows(con: duckdb.DuckDBPyConnection, sql: str) -> tuple[list[str], list[list]]:
    cur = con.execute(sql)
    return [d[0] for d in cur.description], [list(r) for r in cur.fetchall()]


def _ts(dt: datetime) -> str:
    return f"TIMESTAMPTZ '{dt.isoformat()}'"


def build_tables(data_dir: Path, now: datetime) -> dict[str, dict]:
    """Return every gold table as {name: {"columns": [...], "rows": [...], ...extra}}."""
    clean_glob = (data_dir / "clean" / "usgs" / "**" / "*.parquet").as_posix()
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE VIEW q AS SELECT * FROM read_parquet('{clean_glob}', hive_partitioning = true)")

    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    month_start = today.replace(day=1)
    year_start = today.replace(month=1, day=1)
    # Columns the page needs for a single quake. Times as epoch milliseconds: unambiguous in JSON.
    quake_cols = "epoch_ms(event_time) AS time, round(latitude, 3) AS lat, round(longitude, 3) AS lon, "
    quake_cols += "round(depth_km, 1) AS depth, mag, place, event_id AS id"

    tables: dict[str, dict] = {}

    # Headline numbers.
    total, since, last_24h, last_7d = con.execute(f"""
        SELECT count(*), min(year),
               count(*) FILTER (WHERE event_time >= {_ts(now - timedelta(hours=24))}),
               count(*) FILTER (WHERE event_time >= {_ts(now - timedelta(days=7))})
        FROM q
    """).fetchone()
    cols, top = _rows(
        con,
        f"SELECT {quake_cols} FROM q WHERE event_time >= {_ts(month_start)} "
        "ORDER BY mag DESC, event_time LIMIT 1",
    )
    tables["summary"] = {
        "columns": ["archive_total", "archive_since", "last_24h", "last_7d"],
        "rows": [[total, since, last_24h, last_7d]],
        # Flat copies for the page, which reads these fields directly.
        "archive_total": total,
        "archive_since": since,
        "last_24h": last_24h,
        "last_7d": last_7d,
        "largest_this_month": dict(zip(cols, top[0], strict=True)) if top else None,
    }

    # World map: every M2.5+ quake in the last 30 days.
    cols, rows = _rows(
        con,
        f"""
        SELECT {quake_cols} FROM q
        WHERE event_time >= {_ts(now - timedelta(days=MAP_DAYS))} AND mag >= {MAP_MIN_MAG}
        ORDER BY event_time
    """,
    )
    tables["recent_quakes"] = {"columns": cols, "rows": rows}

    # Quakes per day over the last 90 complete UTC days. Days with no quakes still
    # appear (count 0), so a feed outage shows as a dip instead of a silently missing day.
    first_day = today - timedelta(days=DAILY_DAYS)
    cols, rows = _rows(
        con,
        f"""
        WITH days AS (
            SELECT CAST(d AS DATE) AS day
            FROM range({_ts(first_day)}, {_ts(today)}, INTERVAL 1 DAY) AS t(d)
        )
        SELECT strftime(days.day, '%Y-%m-%d') AS day, count(q.event_id) AS quakes
        FROM days LEFT JOIN q ON CAST(q.event_time AS DATE) = days.day
        GROUP BY days.day ORDER BY days.day
    """,
    )
    tables["daily_counts"] = {"columns": cols, "rows": rows}

    # Strongest this year.
    cols, rows = _rows(
        con,
        f"""
        SELECT {quake_cols} FROM q WHERE event_time >= {_ts(year_start)}
        ORDER BY mag DESC, event_time LIMIT {STRONGEST_N}
    """,
    )
    tables["strongest_this_year"] = {"columns": cols, "rows": rows, "year": year_start.year}

    tables |= _japan_tables(con, data_dir, now)
    tables |= _california_tables(con, data_dir, now)

    # Pipeline health, from the quality check history (one Parquet file per run).
    dq_files = list((data_dir / "dq" / "results").glob("dq_*.parquet"))
    if dq_files:
        dq_glob = (data_dir / "dq" / "results" / "*.parquet").as_posix()
        con.execute(
            f"CREATE VIEW dq AS SELECT *, coalesce(dataset, 'usgs') AS ds "
            f"FROM read_parquet('{dq_glob}', union_by_name = true)"
        )
        # One square per pipeline run. A run checks each dataset separately; it counts as
        # published only if every dataset passed. Older results have no dataset column (USGS only).
        cols, rows = _rows(
            con,
            f"""
            SELECT * FROM (
                SELECT
                    epoch_ms(min(run_at)) AS run_at,
                    bool_and(passed OR severity = 'warn') AS published,
                    count(*) FILTER (WHERE NOT passed AND severity = 'error') AS errors,
                    count(*) FILTER (WHERE NOT passed AND severity = 'warn') AS warnings,
                    max(value) FILTER (WHERE "check" = 'not empty' AND ds = 'usgs') AS row_count,
                    max(value) FILTER (WHERE "check" = 'data is fresh' AND ds = 'usgs')
                        AS hours_since_newest_event,
                    coalesce(string_agg(
                        CASE WHEN ds = 'usgs' THEN "check" ELSE upper(ds) || ': ' || "check" END, ', '
                    ) FILTER (WHERE NOT passed), '') AS failed_checks
                FROM dq GROUP BY run_id ORDER BY min(run_at) DESC LIMIT {RUNS_SHOWN}
            ) ORDER BY run_at
        """,
        )
        tables["pipeline_runs"] = {"columns": cols, "rows": rows}
        cols, rows = _rows(
            con,
            """
            SELECT CASE WHEN ds = 'usgs' THEN "check" ELSE upper(ds) || ': ' || "check" END AS "check",
                   severity, passed, observed, expected
            FROM dq WHERE run_id = (SELECT arg_max(run_id, run_at) FROM dq)
            ORDER BY ds DESC
        """,
        )
        latest = con.execute(
            "SELECT epoch_ms(min(run_at)) FROM dq WHERE run_id = (SELECT arg_max(run_id, run_at) FROM dq)"
        ).fetchone()[0]
        tables["latest_checks"] = {
            "columns": cols,
            "rows": rows,
            "run_at": latest,
            "checks": [dict(zip(cols, r, strict=True)) for r in rows],
        }
    con.close()
    return tables


def _japan_tables(con: duckdb.DuckDBPyConnection, data_dir: Path, now: datetime) -> dict[str, dict]:
    """The Japan section, from JMA. Falls back to USGS (and the page hides the section) until JMA exists."""
    (lat0, lat1), (lon0, lon1) = JAPAN_BBOX["lat"], JAPAN_BBOX["lon"]
    in_japan = f"latitude BETWEEN {lat0} AND {lat1} AND longitude BETWEEN {lon0} AND {lon1}"
    since = _ts(now - timedelta(days=MAP_DAYS))
    jma_dir = data_dir / "clean" / "jma"
    if not any(jma_dir.glob("year=*/*.parquet")):
        cols, rows = _rows(
            con,
            f"""
            SELECT epoch_ms(event_time) AS time, round(latitude, 3) AS lat, round(longitude, 3) AS lon,
                   round(depth_km, 1) AS depth, mag, place, event_id AS id
            FROM q WHERE event_time >= {since} AND {in_japan} ORDER BY event_time
        """,
        )
        return {"japan_quakes": {"columns": cols, "rows": rows, "source": "usgs"}}

    con.execute(
        f"CREATE VIEW jma AS SELECT * FROM read_parquet('{(jma_dir / '**' / '*.parquet').as_posix()}', "
        "hive_partitioning = true)"
    )
    tables: dict[str, dict] = {}

    # Map and tiles: located earthquakes near Japan in the last 30 days. Daily lists
    # run two days behind, so the window ends at the newest day JMA has published.
    total, usgs_total, newest = con.execute(f"""
        SELECT
            (SELECT count(*) FROM jma
             WHERE event_time >= {since} AND {in_japan} AND event_type = 'earthquake'),
            (SELECT count(*) FROM q WHERE event_time >= {since} AND {in_japan}),
            (SELECT epoch_ms(max(event_time)) FROM jma)
    """).fetchone()
    cols, rows = _rows(
        con,
        f"""
        SELECT epoch_ms(event_time) AS time, round(latitude, 3) AS lat, round(longitude, 3) AS lon,
               round(depth_km, 1) AS depth, mag, coalesce(region_en, region) AS place, event_id AS id
        FROM jma
        WHERE event_time >= {since} AND {in_japan} AND event_type = 'earthquake'
          AND mag >= {JAPAN_MAP_MIN_MAG}
        ORDER BY event_time
    """,
    )
    tables["japan_quakes"] = {
        "columns": cols,
        "rows": rows,
        "source": "jma",
        "min_mag": JAPAN_MAP_MIN_MAG,
        "located_total": total,  # every magnitude, including those too small to map
        "usgs_total": usgs_total,  # USGS's count for the same area and days, for comparison
        "newest": newest,
    }

    # Recent felt earthquakes, with shindo, from the near-real-time feed.
    felt_dir = data_dir / "clean" / "jma_felt"
    cols, rows = ["time", "lat", "lon", "depth", "mag", "shindo", "place", "id"], []
    if any(felt_dir.glob("year=*/*.parquet")):
        cols, rows = _rows(
            con,
            f"""
            SELECT epoch_ms(event_time) AS time, latitude AS lat, longitude AS lon, depth_km AS depth, mag,
                   max_intensity AS shindo, coalesce(region_en, region) AS place, report_id AS id
            FROM read_parquet('{(felt_dir / "**" / "*.parquet").as_posix()}', hive_partitioning = true)
            ORDER BY event_time DESC LIMIT {FELT_SHOWN}
        """,
        )
    tables["japan_felt"] = {"columns": cols, "rows": rows}

    # Strongest shaking in the last 30 days: the same felt quakes, ranked by shindo
    # (then magnitude). Shindo, not magnitude, is what people on the ground felt.
    cols, rows = ["time", "lat", "lon", "depth", "mag", "shindo", "place", "id"], []
    if any(felt_dir.glob("year=*/*.parquet")):
        order = "[" + ", ".join(f"'{v}'" for v in SHINDO_ORDER) + "]"
        cols, rows = _rows(
            con,
            f"""
            SELECT epoch_ms(event_time) AS time, latitude AS lat, longitude AS lon, depth_km AS depth, mag,
                   max_intensity AS shindo, coalesce(region_en, region) AS place, report_id AS id
            FROM read_parquet('{(felt_dir / "**" / "*.parquet").as_posix()}', hive_partitioning = true)
            WHERE event_time >= {since}
            ORDER BY list_position({order}, max_intensity) DESC NULLS LAST,
                     mag DESC NULLS LAST, event_time DESC
            LIMIT {FELT_SHOWN}
        """,
        )
    tables["japan_strongest_shaking"] = {"columns": cols, "rows": rows, "days": MAP_DAYS}

    # Why a second source: share of JMA's quakes around Japan that USGS also has,
    # and how the magnitudes compare, by magnitude band (since 2000).
    matches = data_dir / "clean" / "jma_usgs_matches" / "matches.parquet"
    if matches.exists():
        cols, rows = _rows(
            con,
            f"""
            WITH j AS (
                SELECT event_id, floor(mag) AS band FROM jma
                WHERE event_time >= TIMESTAMPTZ '2000-01-01' AND {in_japan}
                  AND event_type = 'earthquake' AND mag >= 0
            )
            SELECT CAST(least(band, 6) AS INT) AS band,
                   count(*) AS jma_quakes,
                   count(m.jma_event_id) AS in_usgs,
                   round(median(m.mag_diff), 2) AS median_mag_diff
            FROM j LEFT JOIN read_parquet('{matches.as_posix()}') m ON m.jma_event_id = j.event_id
            GROUP BY 1 ORDER BY 1
        """,
        )
        tables["jma_usgs_coverage"] = {"columns": cols, "rows": rows}
    return tables


def _california_tables(con: duckdb.DuckDBPyConnection, data_dir: Path, now: datetime) -> dict[str, dict]:
    """The California section, from USGS: recent quakes, how busy that is, which network saw them,
    and (once the intensity source exists) how strongly they were felt, on the MMI scale."""
    (lat0, lat1), (lon0, lon1) = CALIFORNIA_BBOX["lat"], CALIFORNIA_BBOX["lon"]
    # The box is a cheap first filter; the outline then drops Nevada, Oregon and Mexico.
    in_ca = (
        f"latitude BETWEEN {lat0} AND {lat1} AND longitude BETWEEN {lon0} AND {lon1} "
        f"AND {inside_sql(CALIFORNIA_OUTLINE)}"
    )
    window_start = now - timedelta(days=MAP_DAYS)
    since = _ts(window_start)
    quake_cols = (
        "epoch_ms(event_time) AS time, round(latitude, 3) AS lat, round(longitude, 3) AS lon, "
        "round(depth_km, 1) AS depth, mag, place, event_id AS id"
    )
    tables: dict[str, dict] = {}

    # Map: every quake in California in the last 30 days (the archive is M2.0+, so all of them).
    # Tiles compare that count with a typical 30 days, so a swarm or aftershock sequence stands out.
    total, baseline = con.execute(f"""
        SELECT count(*) FILTER (WHERE event_time >= {since}),
               count(*) FILTER (WHERE event_time < {since}) * {MAP_DAYS} / {BASELINE_DAYS}
        FROM q WHERE event_time >= {_ts(window_start - timedelta(days=BASELINE_DAYS))} AND {in_ca}
    """).fetchone()
    cols, rows = _rows(
        con,
        f"SELECT {quake_cols}, lower(network) AS network FROM q "
        f"WHERE event_time >= {since} AND {in_ca} ORDER BY event_time",
    )
    tables["california_quakes"] = {
        "columns": cols,
        "rows": rows,
        "total": total,
        "typical_30d": round(baseline),
        "bbox": CALIFORNIA_BBOX,
    }

    # Shaking intensity (MMI, I-XII), the US counterpart of shindo. ShakeMap's value comes from
    # instruments, like shindo; where there is no ShakeMap, the "Did You Feel It?" value from
    # public reports stands in. Until the intensity layer exists, the columns are empty.
    intensity_dir = data_dir / "clean" / "usgs_intensity"
    has_intensity = any(intensity_dir.glob("year=*/*.parquet"))
    if has_intensity:
        glob = (intensity_dir / "**" / "*.parquet").as_posix()
        con.execute(f"""
            CREATE VIEW wi AS
            SELECT *, coalesce(mmi, cdi) AS intensity,
                   CASE WHEN mmi IS NOT NULL THEN 'shakemap' WHEN cdi IS NOT NULL THEN 'dyfi' END
                       AS intensity_source
            FROM read_parquet('{glob}', hive_partitioning = true)
        """)
    else:
        con.execute(
            "CREATE VIEW wi AS SELECT NULL::VARCHAR AS event_id, NULL::DOUBLE AS intensity, "
            "NULL::VARCHAR AS intensity_source, NULL::INTEGER AS felt, NULL::VARCHAR AS alert WHERE false"
        )
    in_ca_q = (
        f"q.latitude BETWEEN {lat0} AND {lat1} AND q.longitude BETWEEN {lon0} AND {lon1} "
        f"AND {inside_sql(CALIFORNIA_OUTLINE, 'q.latitude', 'q.longitude')}"
    )
    cols, rows = _rows(
        con,
        f"""
        SELECT epoch_ms(q.event_time) AS time, round(q.latitude, 3) AS lat, round(q.longitude, 3) AS lon,
               round(q.depth_km, 1) AS depth, q.mag, q.place, q.event_id AS id,
               round(wi.intensity, 1) AS intensity, wi.intensity_source, wi.felt, wi.alert
        FROM q LEFT JOIN wi ON wi.event_id = q.event_id
        WHERE q.event_time >= {since} AND {in_ca_q}
        ORDER BY q.mag DESC, q.event_time DESC LIMIT {CALIFORNIA_SHOWN}
    """,
    )
    tables["california_strongest"] = {
        "columns": cols,
        "rows": rows,
        "days": MAP_DAYS,
        "has_intensity": has_intensity,
    }

    # Recent felt earthquakes: anything people reported feeling (DYFI) or ShakeMap measured,
    # newest first, the counterpart of Japan's felt list.
    cols, rows = (
        ["time", "lat", "lon", "depth", "mag", "place", "id", "intensity", "intensity_source", "felt"],
        [],
    )
    if has_intensity:
        cols, rows = _rows(
            con,
            f"""
            SELECT epoch_ms(event_time) AS time, round(latitude, 3) AS lat, round(longitude, 3) AS lon,
                   round(depth_km, 1) AS depth, mag, place, event_id AS id,
                   round(intensity, 1) AS intensity, intensity_source, felt
            FROM wi WHERE (coalesce(felt, 0) > 0 OR mmi IS NOT NULL) AND {in_ca}
            ORDER BY event_time DESC LIMIT {CALIFORNIA_SHOWN}
        """,
        )
    tables["california_felt"] = {"columns": cols, "rows": rows, "has_intensity": has_intensity}

    # Quakes per day over 90 complete UTC days, zeros included, as for the world chart.
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    cols, rows = _rows(
        con,
        f"""
        WITH days AS (
            SELECT CAST(d AS DATE) AS day
            FROM range({_ts(today - timedelta(days=DAILY_DAYS))}, {_ts(today)}, INTERVAL 1 DAY) AS t(d)
        ),
        wc AS (SELECT event_id, event_time FROM q WHERE {in_ca})
        SELECT strftime(days.day, '%Y-%m-%d') AS day, count(wc.event_id) AS quakes
        FROM days LEFT JOIN wc ON CAST(wc.event_time AS DATE) = days.day
        GROUP BY days.day ORDER BY days.day
    """,
    )
    tables["california_daily"] = {"columns": cols, "rows": rows}

    # Which regional network located each quake in the last 30 days.
    names = ", ".join(f"('{code}', '{name}')" for code, name in NETWORKS.items())
    cols, rows = _rows(
        con,
        f"""
        SELECT coalesce(lower(q.network), 'unknown') AS network,
               coalesce(n.name, upper(coalesce(q.network, 'unknown'))) AS name,
               count(*) AS quakes, round(max(q.mag), 1) AS max_mag
        FROM q LEFT JOIN (VALUES {names}) AS n(code, name) ON n.code = lower(q.network)
        WHERE q.event_time >= {since} AND {in_ca}
        GROUP BY 1, 2 ORDER BY quakes DESC, network
    """,
    )
    tables["california_networks"] = {"columns": cols, "rows": rows, "days": MAP_DAYS}
    return tables


def write(tables: dict[str, dict], data_dir: Path, site_dir: Path | None, now: datetime) -> None:
    gold_dir = data_dir / "gold"
    gold_dir.mkdir(parents=True, exist_ok=True)
    if site_dir is not None:
        site_dir.mkdir(parents=True, exist_ok=True)
    for name, t in tables.items():
        cols = t["columns"]
        pq.write_table(
            pa.table({c: [r[i] for r in t["rows"]] for i, c in enumerate(cols)}), gold_dir / f"{name}.parquet"
        )
        if site_dir is not None:
            payload = {"generated_at": now.isoformat(timespec="seconds"), **t}
            (site_dir / f"{name}.json").write_text(json.dumps(payload, separators=(",", ":"), default=str))
    log.info("Gold tables: %s", ", ".join(f"{n} ({len(t['rows'])} rows)" for n, t in tables.items()))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Build the dashboard's gold tables from the clean layer.")
    p.add_argument("--data-dir", type=Path, default=Path("data"))
    p.add_argument("--site-dir", type=Path, default=None, help="also write JSON for the web page here")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    now = datetime.now(timezone.utc)
    write(build_tables(args.data_dir, now), args.data_dir, args.site_dir, now)


if __name__ == "__main__":
    main()

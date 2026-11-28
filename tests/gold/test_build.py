"""Tests for the gold layer."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest
from jma_samples import catalog_line, daily_line, feed_entry, write_catalog_zip, write_daily, write_feed

from quake_pipeline.gold import build as gold
from quake_pipeline.quality import checks
from quake_pipeline.transform import clean, clean_intensity, clean_jma, match

NOW = datetime(2026, 10, 7, 12, 0, tzinfo=timezone.utc)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def quake(id, when, mag="3.0", lat="35.6", lon="139.7", depth="10", place="Somewhere", net=""):
    row = {c: "" for c in clean.COLUMNS}
    row.update(
        id=id,
        time=iso(when),
        updated=iso(when),
        latitude=lat,
        longitude=lon,
        depth=depth,
        mag=mag,
        place=place,
        net=net,
    )
    return row


def build_clean(data_dir: Path, rows) -> None:
    d = data_dir / "raw" / "usgs" / "run_id=x"
    d.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, dtype=str).assign(_source="usgs", _ingested_at="x").to_parquet(
        d / "p.parquet", index=False
    )
    clean.build(data_dir)


@pytest.fixture
def tables(tmp_path):
    rows = [
        quake("old", datetime(1923, 9, 1, 2, 58, tzinfo=timezone.utc), mag="7.9"),
        quake("last_year", datetime(2025, 7, 1, tzinfo=timezone.utc), mag="8.0"),
        quake("this_year_big", datetime(2026, 3, 1, tzinfo=timezone.utc), mag="7.1", place="Big one"),
        quake("month_big", NOW - timedelta(days=3), mag="6.4", place="Month max"),
        quake("small_recent", NOW - timedelta(hours=2), mag="2.2"),  # in counts, not on the map
        quake("week", NOW - timedelta(days=5), mag="4.0"),
        quake("japan", NOW - timedelta(days=10), mag="5.0", lat="38.3", lon="142.4"),
        quake("chile", NOW - timedelta(days=10), mag="5.0", lat="-33.0", lon="-72.0"),
        quake("too_old_for_map", NOW - timedelta(days=40), mag="5.5"),
        quake("today", NOW - timedelta(minutes=30), mag="3.0"),  # today: not a complete day yet
    ]
    build_clean(tmp_path, rows)
    return gold.build_tables(tmp_path, NOW), tmp_path


def objects(t):
    return [dict(zip(t["columns"], r, strict=True)) for r in t["rows"]]


def test_summary(tables):
    t, _ = tables
    s = t["summary"]
    assert s["archive_total"] == 10 and s["archive_since"] == 1923
    assert s["last_24h"] == 2  # small_recent + today
    assert s["last_7d"] == 4  # + month_big, week
    assert s["largest_this_month"]["place"] == "Month max"


def test_map_shows_last_30_days_m25_plus(tables):
    t, _ = tables
    ids = {q["id"] for q in objects(t["recent_quakes"])}
    assert ids == {"month_big", "week", "japan", "chile", "today"}


def test_daily_counts_are_complete_days_including_zeros(tables):
    t, _ = tables
    days = t["daily_counts"]["rows"]
    assert len(days) == gold.DAILY_DAYS
    assert days[-1][0] == "2026-10-06"  # yesterday; today is still in progress
    assert sum(n for _, n in days) == 5  # in the window; small_recent and today fall on today
    assert 0 in {n for _, n in days}  # quiet days are present, not missing


def test_strongest_this_year(tables):
    t, _ = tables
    s = objects(t["strongest_this_year"])
    assert t["strongest_this_year"]["year"] == 2026
    assert [q["id"] for q in s[:2]] == ["this_year_big", "month_big"]
    assert "last_year" not in {q["id"] for q in s}


def test_japan_box(tables):
    t, _ = tables
    ids = {q["id"] for q in objects(t["japan_quakes"])}
    assert "japan" in ids and "chile" not in ids


def test_california_tables(tmp_path):
    ca = {"lat": "35.8", "lon": "-117.6"}  # Ridgecrest
    rows = [
        quake("la", NOW - timedelta(days=2), mag="4.1", net="ci", place="10 km N of Ridgecrest, CA", **ca),
        quake("ferndale", NOW - timedelta(days=5), mag="5.2", lat="40.4", lon="-125.0", net="nc"),
        quake("sf", NOW - timedelta(days=8), mag="2.4", lat="37.8", lon="-122.3", net="nc"),
        quake(
            "reno", NOW - timedelta(days=4), mag="3.1", lat="39.5", lon="-119.8", net="nn"
        ),  # in the box, Nevada
        quake("portland", NOW - timedelta(days=4), mag="3.1", lat="45.5", lon="-122.7", net="uw"),  # Oregon
        quake("mexicali", NOW - timedelta(days=4), mag="3.1", lat="32.6", lon="-115.4", net="ci"),  # Mexico
        quake("tiny", NOW - timedelta(days=1), mag="2.0", net="ci", **ca),
        quake("other", NOW - timedelta(days=3), mag="3.0", net="xx", **ca),  # a network with no name yet
        quake("old", NOW - timedelta(days=100), mag="6.0", net="ci", **ca),  # baseline year, not the map
        quake("tokyo", NOW - timedelta(days=2), mag="5.0", net="us"),  # outside the box
        quake("utah", NOW - timedelta(days=2), mag="3.5", lat="40.7", lon="-111.9", net="uu"),  # east of it
    ]
    build_clean(tmp_path, rows)
    t = gold.build_tables(tmp_path, NOW)

    wc = t["california_quakes"]
    assert {q["id"] for q in objects(wc)} == {"la", "ferndale", "sf", "tiny", "other"}
    assert wc["total"] == 5
    assert wc["typical_30d"] == 0  # one quake in the previous 360 days rounds to 0 per 30 days
    assert (
        objects(wc)[0]["id"] == "sf" and objects(wc)[0]["network"] == "nc"
    )  # oldest first, codes lower-case

    assert [q["id"] for q in objects(t["california_strongest"])][:2] == ["ferndale", "la"]

    daily = t["california_daily"]["rows"]
    assert len(daily) == gold.DAILY_DAYS and sum(n for _, n in daily) == 5

    nets = {r["network"]: r for r in objects(t["california_networks"])}
    assert (
        nets["ci"]["quakes"] == 2
    )  # Mexicali (ci, but in Mexico) left out and nets["ci"]["name"].startswith("Southern California")
    assert nets["ci"]["max_mag"] == 4.1
    assert nets["xx"]["name"] == "XX"  # unknown codes are kept, shown as-is
    assert not {"uu", "us", "nn", "uw"} & set(nets)


def build_intensity(data_dir: Path, rows) -> None:
    """Raw intensity rows (raw column -> text), through the real clean step."""
    d = data_dir / "raw" / "usgs_intensity" / "run_id=x"
    d.mkdir(parents=True, exist_ok=True)
    full = [{c: "" for c in clean_intensity.COLUMNS} | r for r in rows]
    pd.DataFrame(full, dtype=str).assign(_source="usgs_intensity", _ingested_at="x").to_parquet(
        d / "p.parquet", index=False
    )
    clean_intensity.build(data_dir)


def test_california_intensity(tmp_path):
    ca = {"lat": "35.8", "lon": "-117.6"}
    build_clean(
        tmp_path,
        [
            quake("big", NOW - timedelta(days=4), mag="5.0", **ca),
            quake("mid", NOW - timedelta(days=2), mag="3.6", **ca),
            quake("small", NOW - timedelta(days=1), mag="2.6", **ca),
        ],
    )
    base = {"latitude": "35.8", "longitude": "-117.6", "depth": "8"}
    build_intensity(
        tmp_path,
        [
            base
            | {
                "id": "big",
                "time": iso(NOW - timedelta(days=4)),
                "mag": "5.0",
                "mmi": "6.4",
                "cdi": "5.9",
                "felt": "2100",
                "alert": "green",
            },
            base
            | {"id": "mid", "time": iso(NOW - timedelta(days=2)), "mag": "3.6", "cdi": "3.1", "felt": "40"},
            base | {"id": "small", "time": iso(NOW - timedelta(days=1)), "mag": "2.6"},  # nobody reported it
        ],
    )
    t = gold.build_tables(tmp_path, NOW)

    strong = {q["id"]: q for q in objects(t["california_strongest"])}
    assert t["california_strongest"]["has_intensity"] is True
    assert (strong["big"]["intensity"], strong["big"]["intensity_source"]) == (6.4, "shakemap")
    assert (strong["mid"]["intensity"], strong["mid"]["intensity_source"]) == (3.1, "dyfi")  # DYFI stands in
    assert strong["small"]["intensity"] is None

    felt = objects(t["california_felt"])
    assert [q["id"] for q in felt] == ["mid", "big"]  # newest first; unfelt quakes left out
    assert felt[1]["felt"] == 2100


def test_california_without_intensity_layer(tables):
    t, _ = tables
    assert t["california_strongest"]["has_intensity"] is False
    assert "intensity" in t["california_strongest"]["columns"]
    assert t["california_felt"]["rows"] == []


def test_california_baseline_is_30_day_average_of_prior_year(tmp_path):
    start = NOW - timedelta(days=gold.MAP_DAYS)
    # 24 quakes spread over the previous 360 days -> 2 per 30 days.
    rows = [quake(f"b{i}", start - timedelta(days=15 * i + 1), lat="34.0", lon="-118.2") for i in range(24)]
    build_clean(tmp_path, rows)
    assert gold.build_tables(tmp_path, NOW)["california_quakes"]["typical_30d"] == 2


def test_times_are_epoch_ms(tables):
    t, _ = tables
    q = next(q for q in objects(t["recent_quakes"]) if q["id"] == "week")
    assert q["time"] == int((NOW - timedelta(days=5)).timestamp() * 1000)


def test_pipeline_health_from_dq_history(tmp_path, monkeypatch):
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    now = datetime.now(timezone.utc)  # the checks run against the real clock
    build_clean(tmp_path, [quake(f"q{i}", now - timedelta(hours=i + 1)) for i in range(3)])
    args = ["--data-dir", str(tmp_path), "--freshness-hours", "1e9", "--known-issues", "none.csv"]
    assert checks.main(args) == 0
    t = gold.build_tables(tmp_path, now)
    [run] = objects(t["pipeline_runs"])
    assert run["published"] is True and run["errors"] == 0 and run["row_count"] == 3
    assert {c["check"] for c in t["latest_checks"]["checks"]} >= {"schema matches", "data is fresh"}


def test_no_dq_history_skips_health_tables(tables):
    t, _ = tables
    assert "pipeline_runs" not in t


def test_write_parquet_and_json(tables, tmp_path):
    t, data_dir = tables
    site = tmp_path / "site_data"
    gold.write(t, data_dir, site, NOW)
    assert pq.read_table(data_dir / "gold" / "recent_quakes.parquet").num_rows == 5
    summary = json.loads((site / "summary.json").read_text())
    assert summary["generated_at"].startswith("2026-10-07") and summary["last_7d"] == 4


def test_japan_falls_back_to_usgs_until_jma_exists(tables):
    t, _ = tables
    assert t["japan_quakes"]["source"] == "usgs"  # the page keeps the section hidden
    assert "japan_felt" not in t


def test_japan_tables_from_jma(tmp_path):
    raw = tmp_path / "raw" / "jma"
    jst = timedelta(hours=9)
    when = (NOW - timedelta(days=5) + jst).replace(tzinfo=None)
    write_catalog_zip(
        raw,
        "h2023.zip",
        [catalog_line(datetime(2023, 3, 1, 21), 38.1, 142.0, mag=5.4, region="E OFF MIYAGI PREF")],
    )
    # Two days of daily lists: a mappable M3.1, a tiny M0.4 (counted, not mapped), one far away.
    write_daily(
        raw,
        when.strftime("%Y%m%d"),
        [
            daily_line(when, 38.1, 142.0, mag="3.1"),
            daily_line(when + timedelta(minutes=5), 36.0, 140.0, mag="0.4"),
            daily_line(when + timedelta(minutes=9), 30.0, 160.0, mag="4.0", region="遠方"),
        ],
    )
    write_feed(raw, "20261007T000000Z", [feed_entry("e1", "2026-10-06T10:00:00+09:00", maxi="5+")])
    clean_jma.build(tmp_path)
    build_clean(
        tmp_path,
        [
            quake("jp_usgs", NOW - timedelta(days=5), mag="3.3", lat="38.1", lon="142.0"),
            quake(
                "old_twin", datetime(2023, 3, 1, 12, tzinfo=timezone.utc), mag="5.6", lat="38.1", lon="142.0"
            ),
        ],
    )
    match.build(tmp_path)

    t = gold.build_tables(tmp_path, NOW)
    j = t["japan_quakes"]
    assert j["source"] == "jma" and j["located_total"] == 2 and j["usgs_total"] == 1
    [q] = objects(j)
    assert q["mag"] == 3.1 and q["place"] == "E OFF MIYAGI PREF"  # English name borrowed from the catalog
    [felt] = objects(t["japan_felt"])
    assert felt["shindo"] == "5+" and felt["place"] == "Plain Area of Southern Miyazaki Prefecture"
    [strongest] = objects(t["japan_strongest_shaking"])
    assert strongest["id"] == "e1" and t["japan_strongest_shaking"]["days"] == 30
    coverage = {r["band"]: r for r in objects(t["jma_usgs_coverage"])}
    assert coverage[5]["jma_quakes"] == 1 and coverage[5]["in_usgs"] == 1
    assert coverage[5]["median_mag_diff"] == pytest.approx(0.2)


def test_strongest_shaking_ranks_by_shindo_within_30_days(tmp_path):
    raw = tmp_path / "raw" / "jma"
    write_catalog_zip(raw, "h2023.zip", [catalog_line(datetime(2023, 3, 1, 21), 38.1, 142.0, mag=5.4)])
    write_feed(
        raw,
        "20261007T000000Z",
        [
            feed_entry("old7", "2026-08-20T10:00:00+09:00", maxi="7", mag="7.0"),  # older than 30 days
            feed_entry("s5", "2026-10-01T10:00:00+09:00", maxi="5", mag="5.0"),  # pre-1996 style single 5
            feed_entry("s5p", "2026-10-02T10:00:00+09:00", maxi="5+", mag="5.1"),
            feed_entry("s6m", "2026-10-03T10:00:00+09:00", maxi="6-", mag="4.8"),
            feed_entry("s3a", "2026-10-04T10:00:00+09:00", maxi="3", mag="3.0"),
            feed_entry("s3b", "2026-10-05T10:00:00+09:00", maxi="3", mag="3.9"),  # same shindo, bigger
        ],
    )
    clean_jma.build(tmp_path)
    build_clean(tmp_path, [quake("a", NOW - timedelta(days=1))])

    t = gold.build_tables(tmp_path, NOW)
    ids = [r["id"] for r in objects(t["japan_strongest_shaking"])]
    assert ids == ["s6m", "s5p", "s5", "s3b", "s3a"]
    assert len(objects(t["japan_felt"])) == 6  # the recent list is unchanged: newest first, any age


def test_pipeline_health_groups_datasets_by_run(tmp_path):
    d = tmp_path / "dq" / "results"
    d.mkdir(parents=True)
    t0 = datetime(2026, 10, 7, 21, 17, tzinfo=timezone.utc)

    def result(run_id, at, dataset, check, passed, severity="error", value=None):
        return {
            "run_id": run_id,
            "run_at": at,
            "check": check,
            "severity": severity,
            "passed": passed,
            "observed": "",
            "expected": "",
            "value": value,
            "dataset": dataset,
        }

    old = pd.DataFrame([result("old", t0 - timedelta(days=1), None, "not empty", True, value=10.0)])
    old.drop(columns="dataset").to_parquet(d / "dq_old.parquet")  # written before datasets existed
    pd.DataFrame(
        [
            result("r1", t0, "usgs", "not empty", True, value=11.0),
            result("r1", t0 + timedelta(minutes=2), "jma", "not empty", True, value=500.0),
            result("r1", t0 + timedelta(minutes=2), "jma", "data is fresh", False),
        ]
    ).to_parquet(d / "dq_r1.parquet")
    build_clean(tmp_path, [quake("q", NOW - timedelta(hours=1))])

    t = gold.build_tables(tmp_path, NOW)
    old_run, new_run = objects(t["pipeline_runs"])
    assert old_run["published"] is True and old_run["row_count"] == 10
    assert new_run["published"] is False and new_run["row_count"] == 11  # the USGS row count
    assert new_run["failed_checks"] == "JMA: data is fresh"
    assert {c["check"] for c in t["latest_checks"]["checks"]} == {
        "not empty",
        "JMA: not empty",
        "JMA: data is fresh",
    }

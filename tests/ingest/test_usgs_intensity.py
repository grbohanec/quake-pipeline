"""Tests for the California intensity ingest, the clean step and its quality checks (no network)."""

import json
from datetime import datetime, timedelta, timezone

import duckdb
import pytest

from quake_pipeline.ingest import usgs_intensity as ui
from quake_pipeline.quality import checks
from quake_pipeline.transform import clean_intensity

UTC = timezone.utc
NOW = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)


def feature(id, when, mag=4.1, mmi=5.2, cdi=4.0, felt=120, updated=None, lat=35.7, lon=-117.6, alert=None):
    ms = lambda dt: int(dt.timestamp() * 1000)  # noqa: E731
    return {
        "type": "Feature",
        "id": id,
        "geometry": {"type": "Point", "coordinates": [lon, lat, 8.2]},
        "properties": {
            "time": ms(when),
            "updated": ms(updated or when + timedelta(hours=1)),
            "mag": mag,
            "magType": "ml",
            "place": "10 km N of Ridgecrest, CA",
            "type": "earthquake",
            "net": "ci",
            "status": "reviewed",
            "mmi": mmi,
            "cdi": cdi,
            "felt": felt,
            "alert": alert,
            "sig": 260,
            "tsunami": 0,
        },
    }


class FakeResponse:
    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data

    def raise_for_status(self):
        pass


class FakeSession:
    """Returns the features whose time falls in the requested window."""

    def __init__(self, features):
        self.features = features
        self.calls = []

    def get(self, url, params, timeout):
        self.calls.append(params)
        start, end = ui._parse_dt(params["starttime"]), ui._parse_dt(params["endtime"])
        hits = [
            f
            for f in self.features
            if start <= datetime.fromtimestamp(f["properties"]["time"] / 1000, tz=UTC) < end
        ]
        return FakeResponse({"type": "FeatureCollection", "features": hits})


def test_features_to_frame_keeps_text_and_converts_times():
    df = ui.features_to_frame({"features": [feature("ci1", NOW, mmi=None, felt=0)]})
    row = df.iloc[0]
    assert list(df.columns) == ui.COLUMNS
    assert row["time"] == "2026-11-28T12:00:00.000Z"
    assert row["latitude"] == "35.7" and row["longitude"] == "-117.6" and row["depth"] == "8.2"
    assert row["mmi"] == "" and row["felt"] == "0" and row["alert"] == ""  # missing -> empty text


def test_fetch_asks_for_the_california_box():
    s = FakeSession([])
    ui.fetch(NOW - timedelta(days=1), NOW, s)
    p = s.calls[0]
    assert p["format"] == "geojson" and p["minmagnitude"] == ui.MIN_MAG
    assert (p["minlatitude"], p["maxlatitude"]) == ui.CALIFORNIA_BBOX["lat"]
    assert (p["minlongitude"], p["maxlongitude"]) == ui.CALIFORNIA_BBOX["lon"]


def test_backfill_is_split_by_year():
    w = ui.windows(datetime(2024, 6, 1, tzinfo=UTC), NOW)
    assert [a.year for a, _ in w] == [2024, 2025, 2026]
    assert w[0][1] == datetime(2025, 1, 1, tzinfo=UTC) and w[-1][1] == NOW


def build_layer(tmp_path, runs):
    """Ingest each list of features as its own run, then build the clean layer."""
    for i, features in enumerate(runs):
        s = FakeSession(features)
        ui.run(NOW - timedelta(days=45), NOW, tmp_path, session=s)
        # Runs within the same second share an id; give each its own folder.
        for d in (tmp_path / "raw" / ui.SOURCE).glob("run_id=*Z"):
            d.rename(d.with_name(f"{d.name}_{i}"))
    return clean_intensity.build(tmp_path)


def test_clean_keeps_the_newest_revision(tmp_path):
    when = NOW - timedelta(days=2)
    first = feature("ci1", when, mmi=4.4, felt=30, updated=when + timedelta(hours=1))
    later = feature("ci1", when, mmi=5.1, felt=850, updated=when + timedelta(days=1))
    summary = build_layer(tmp_path, [[first], [later]])
    assert summary["raw_rows"] == 2 and summary["duplicates_removed"] == 1
    glob = (tmp_path / "clean" / "usgs_intensity" / "**" / "*.parquet").as_posix()
    mmi, felt = duckdb.connect().execute(f"SELECT mmi, felt FROM read_parquet('{glob}')").fetchone()
    assert (mmi, felt) == (5.1, 850)


def test_quality_checks_pass_on_a_good_build(tmp_path):
    build_layer(
        tmp_path, [[feature("ci1", NOW - timedelta(hours=5)), feature("ci2", NOW - timedelta(days=3))]]
    )
    results = checks.run_checks(tmp_path, NOW, dataset=checks.INTENSITY)
    failed = [r.check for r in results if not r.passed and r.severity == checks.ERROR]
    assert failed == []
    assert {"schema matches", "ShakeMap MMI is on the I-XII scale", "data is fresh"} <= {
        r.check for r in results
    }


@pytest.mark.parametrize(
    "bad, check",
    [
        ({"mmi": 14.0}, "ShakeMap MMI is on the I-XII scale"),
        ({"felt": -3}, "felt reports not negative"),
        ({"alert": "purple"}, "PAGER alert is a known level"),
    ],
)
def test_quality_checks_catch_bad_values(tmp_path, bad, check):
    build_layer(tmp_path, [[feature("ci1", NOW - timedelta(hours=5), **bad)]])
    result = next(r for r in checks.run_checks(tmp_path, NOW, dataset=checks.INTENSITY) if r.check == check)
    assert not result.passed and result.severity == checks.ERROR


def test_bounding_box_check_is_a_backstop(tmp_path, monkeypatch):
    # The clean step normally leaves out-of-box rows out; if it ever stopped, the check catches it.
    monkeypatch.setattr(clean_intensity, "SCOPE", None)
    build_layer(tmp_path, [[feature("or1", NOW - timedelta(hours=5), lat=44.5, lon=-122.0)]])
    result = next(
        r
        for r in checks.run_checks(tmp_path, NOW, dataset=checks.INTENSITY)
        if r.check == "inside the California bounding box"
    )
    assert not result.passed and result.severity == checks.ERROR


def test_narrowing_the_region_keeps_old_raw_out_of_clean_and_resets_the_baseline(tmp_path):
    """The Nov 2026 failure: raw still held a pull from the wider West Coast box, and the
    old baseline counted those rows."""
    oregon = feature("uw1", NOW - timedelta(days=3), lat=44.5, lon=-122.0)
    ca = [feature(f"ci{i}", NOW - timedelta(hours=5 + i)) for i in range(3)]
    summary = build_layer(tmp_path, [[oregon, *ca]])
    assert summary["outside_scope"] == 1 and summary["clean_rows"] == 3
    assert summary["dropped"] == {}  # out of scope is not a rejection

    # A baseline from before the region changed: no scope, and it counted the Oregon row.
    state = tmp_path / "state" / checks.INTENSITY.baseline_file
    state.write_text(json.dumps({"row_count": 4, "run_at": "2026-11-28T20:45:00+00:00"}))

    results = checks.run_checks(tmp_path, NOW, dataset=checks.INTENSITY)
    assert [r.check for r in results if r.blocking] == []
    volume = next(r for r in results if r.check == "row count did not drop")
    assert volume.passed and volume.severity == checks.WARN and "region changed" in volume.observed

    # Once this run passes, the new baseline carries the region, so the next run compares normally.
    checks.update_baseline(tmp_path, results, NOW, checks.INTENSITY)
    assert json.loads(state.read_text()) == {
        "row_count": 3,
        "run_at": NOW.isoformat(timespec="seconds"),
        "scope": checks.INTENSITY.scope,
    }
    volume = next(
        r
        for r in checks.run_checks(tmp_path, NOW, dataset=checks.INTENSITY)
        if r.check == "row count did not drop"
    )
    assert volume.severity == checks.ERROR and volume.passed and "3 vs 3" in volume.observed

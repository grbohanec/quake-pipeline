"""Tests for the shared map regions."""

import duckdb
import pytest

from quake_pipeline.regions import CALIFORNIA_BBOX, CALIFORNIA_OUTLINE, inside, inside_sql

PLACES = [
    ("Los Angeles", 34.05, -118.24, True),
    ("San Francisco", 37.77, -122.42, True),
    ("Ridgecrest", 35.7, -117.6, True),
    ("Brawley (Imperial Valley)", 33.0, -115.55, True),
    ("off Ferndale (Mendocino)", 40.35, -125.1, True),
    ("Mammoth Lakes", 37.65, -118.97, True),
    ("Death Valley", 36.5, -117.0, True),
    ("Channel Islands", 33.9, -120.0, True),
    ("Reno, NV", 39.53, -119.81, False),
    ("Las Vegas, NV", 36.17, -115.14, False),
    ("Hawthorne, NV", 38.5, -118.6, False),
    ("Mexicali, MX", 32.62, -115.45, False),
    ("Ensenada, MX", 31.87, -116.6, False),
    ("Yuma, AZ", 32.69, -114.6, False),
    ("Brookings, OR", 42.05, -124.27, False),
]


@pytest.mark.parametrize("name, lat, lon, expected", PLACES)
def test_california_outline(name, lat, lon, expected):
    assert inside(CALIFORNIA_OUTLINE, lat, lon) is expected


def test_sql_matches_python():
    con = duckdb.connect()
    con.execute("CREATE TABLE p (name VARCHAR, latitude DOUBLE, longitude DOUBLE)")
    con.executemany("INSERT INTO p VALUES (?, ?, ?)", [(n, a, b) for n, a, b, _ in PLACES])
    got = dict(con.execute(f"SELECT name, {inside_sql(CALIFORNIA_OUTLINE)} FROM p").fetchall())
    assert got == {n: e for n, _, _, e in PLACES}


def test_outline_fits_in_the_bbox_the_api_is_asked_for():
    (lat0, lat1), (lon0, lon1) = CALIFORNIA_BBOX["lat"], CALIFORNIA_BBOX["lon"]
    assert all(lat0 <= lat <= lat1 and lon0 <= lon <= lon1 for lat, lon in CALIFORNIA_OUTLINE)

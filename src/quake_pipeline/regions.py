"""Map regions shared by the ingest steps and the dashboard."""

from __future__ import annotations

# California, with its offshore faults (Cape Mendocino, the Channel Islands).
#
# CALIFORNIA_BBOX is what the USGS API is asked for: its query only takes a box.
# A box around California also takes in most of Nevada, so the dashboard keeps only
# quakes inside CALIFORNIA_OUTLINE, a rough outline of the state: the Oregon border
# (42°N), the Nevada border (120°W, then the diagonal to the Colorado River), the
# Mexican border, and a line about 100-150 km offshore.
CALIFORNIA_BBOX = {"lat": (32, 42.1), "lon": (-127, -114)}
CALIFORNIA_OUTLINE = [  # (lat, lon), clockwise from the northwest corner
    (42.0, -127.0),
    (42.0, -120.0),
    (39.0, -120.0),
    (35.0, -114.63),
    (34.3, -114.13),
    (32.72, -114.72),
    (32.53, -117.12),
    (32.53, -119.5),
    (36.0, -123.5),
    (40.0, -127.0),
]


def bbox_sql(bbox: dict, lat: str = "latitude", lon: str = "longitude") -> str:
    """SQL condition: the point is inside the box."""
    (lat0, lat1), (lon0, lon1) = bbox["lat"], bbox["lon"]
    return f"({lat} BETWEEN {lat0} AND {lat1} AND {lon} BETWEEN {lon0} AND {lon1})"


def inside_sql(outline: list[tuple[float, float]], lat: str = "latitude", lon: str = "longitude") -> str:
    """SQL condition: the point is inside the polygon (ray casting: an odd number of edge crossings).

    DuckDB's spatial extension would need a download in CI; for a ten-sided outline,
    plain arithmetic is enough.
    """
    crossings = []
    for (y1, x1), (y2, x2) in zip(outline, outline[1:] + outline[:1], strict=True):
        if y1 == y2:
            continue  # a horizontal edge is never crossed by a horizontal ray
        slope = (x2 - x1) / (y2 - y1)
        # Literals cast to DOUBLE: DuckDB would otherwise read them as DECIMAL, which can overflow.
        crossings.append(
            f"CASE WHEN (({lat} > {y1}::DOUBLE) <> ({lat} > {y2}::DOUBLE)) "
            f"AND {lon} < {slope!r}::DOUBLE * ({lat} - {y1}::DOUBLE) + {x1}::DOUBLE THEN 1 ELSE 0 END"
        )
    return f"(({' + '.join(crossings)}) % 2 = 1)"


def inside(outline: list[tuple[float, float]], lat: float, lon: float) -> bool:
    """The same test in Python, for tests and scripts."""
    hit = False
    for (y1, x1), (y2, x2) in zip(outline, outline[1:] + outline[:1], strict=True):
        if (lat > y1) != (lat > y2) and lon < (x2 - x1) * (lat - y1) / (y2 - y1) + x1:
            hit = not hit
    return hit

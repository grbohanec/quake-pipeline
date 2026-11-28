// Dashboard: reads the gold-layer JSON files the daily pipeline publishes in data/.
"use strict";

const PACIFIC_SPLIT = -30; // longitudes west of this are drawn east of 180, so the map centres on the Pacific

const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const shiftLon = (lon) => (lon < PACIFIC_SPLIT ? lon + 360 : lon);
const HOME_LON = 152; // map centre: the western Pacific
const COPIES = [-360, 0, 360]; // the world is drawn three times side by side, so panning never runs out of map

// Radius in px from magnitude. Each magnitude step is ~32x more energy, so size
// grows steadily with magnitude rather than with energy, which would hide small quakes.
const radius = (mag, scale = 1) => Math.max(1.5, 1.6 * (mag - 1.6) * scale);

const fmtUTC = new Intl.DateTimeFormat("en-US", {
  timeZone: "UTC", year: "numeric", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const fmtJST = new Intl.DateTimeFormat("en-US", {
  timeZone: "Asia/Tokyo", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
// Pacific time, with PST/PDT taken from the date itself.
const fmtPacific = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
  timeZoneName: "short",
});

async function getJSON(path) {
  const r = await fetch(path, { cache: "no-cache" });
  if (!r.ok) throw new Error(`${path}: HTTP ${r.status}`);
  return r.json();
}

// Shift a whole feature at once (by its mean longitude) so lines and coastlines stay unbroken.
function shiftFeature(f) {
  const g = f.geometry;
  const points = g.type === "LineString" ? g.coordinates : g.coordinates.flat();
  const mean = points.reduce((s, p) => s + p[0], 0) / points.length;
  if (mean >= PACIFIC_SPLIT) return f;
  return offsetFeature(f, 360);
}

function offsetFeature(f, dx) {
  if (!dx) return f;
  const g = f.geometry;
  const mv = (p) => [p[0] + dx, p[1]];
  const coordinates = g.type === "LineString" ? g.coordinates.map(mv) : g.coordinates.map((ring) => ring.map(mv));
  return { ...f, geometry: { ...g, coordinates } };
}

const tiled = (features) => COPIES.flatMap((dx) => features.map((f) => offsetFeature(f, dx)));

function tooltipNode(q, local = "jst") {
  // Built with textContent: place names come from an external API.
  const el = document.createElement("div");
  el.className = "tip";
  const head = document.createElement("strong");
  head.textContent = `M${q.mag.toFixed(1)}`;
  const place = document.createElement("div");
  place.textContent = prettyPlace(q.place) || "Unknown location";
  const when = document.createElement("div");
  when.className = "muted";
  const t = new Date(q.time);
  when.textContent = local === "pacific"
    ? `${fmtUTC.format(t)} UTC · ${fmtPacific.format(t)}`
    : `${fmtUTC.format(t)} UTC · ${fmtJST.format(t)} JST`;
  const depth = document.createElement("div");
  depth.className = "muted";
  depth.textContent = q.depth == null ? "Depth not determined" : `Depth ${Math.round(q.depth)} km`;
  el.append(head, place, when, depth);
  return el;
}

// JMA's catalog names are upper-case abbreviations ("NE OFF IBARAKI PREF"); make them readable.
const PLACE_WORDS = { PREF: "Pref.", PEN: "Pen.", IS: "Is.", REG: "Region", OFF: "off", FAR: "far", NEAR: "near" };
const COMPASS = new Set(["N", "S", "E", "W", "NE", "NW", "SE", "SW", "NNE", "ENE", "ESE", "SSE", "SSW", "WSW", "WNW", "NNW"]);
function prettyPlace(place) {
  if (!place || place !== place.toUpperCase() || !/[A-Z]/.test(place)) return place;
  return place
    .split(/\s+/)
    .map((w, i) => {
      if (COMPASS.has(w)) return w;
      if (PLACE_WORDS[w]) return i === 0 ? PLACE_WORDS[w][0].toUpperCase() + PLACE_WORDS[w].slice(1) : PLACE_WORDS[w];
      return w.charAt(0) + w.slice(1).toLowerCase();
    })
    .join(" ");
}

function rowsToObjects({ columns, rows }) {
  return rows.map((r) => Object.fromEntries(columns.map((c, i) => [c, r[i]])));
}

// Magnitude bands, shared by both maps. Colour and size both grow with magnitude,
// so the strongest quakes stand out even for readers who can't tell the shades apart.
const MAG_BANDS = [
  { max: 3, label: "Below 3", token: "--mag-1", ref: 2.6 },
  { max: 4, label: "3–4", token: "--mag-2", ref: 3.5 },
  { max: 5, label: "4–5", token: "--mag-3", ref: 4.5 },
  { max: 6, label: "5–6", token: "--mag-4", ref: 5.5 },
  { max: Infinity, label: "6+", token: "--mag-5", ref: 6.5 },
];
const magBand = (m) => MAG_BANDS.find((b) => m < b.max);
const magColor = (m) => css(magBand(m).token);

// Depth bands for the Japan map: one blue hue, light (shallow) to dark (deep), kept apart from
// the purple magnitude scale. Shallow crustal quakes (under 30 km) do the most damage; quakes
// below 70 km are inside the plate diving under Japan.
const DEPTH_BANDS = [
  { max: 30, label: "0–30 km", token: "--depth-1" },
  { max: 70, label: "30–70 km", token: "--depth-2" },
  { max: 300, label: "70–300 km", token: "--depth-3" },
  { max: Infinity, label: "300+ km", token: "--depth-4" },
];
const depthColor = (d) => (d == null ? css("--text-muted") : css(DEPTH_BANDS.find((b) => d < b.max).token));

function drawMagLegend(id, bands = MAG_BANDS) {
  const box = document.getElementById(id);
  const title = document.createElement("span");
  title.textContent = "Magnitude";
  box.append(title);
  for (const b of bands) {
    const item = document.createElement("span");
    item.className = "item";
    const d = document.createElement("span");
    d.className = "dot";
    const px = 2 * radius(b.ref);
    d.style.width = d.style.height = `${px}px`;
    d.style.background = `var(${b.token})`;
    item.append(d, document.createTextNode(b.label));
    box.append(item);
  }
}

function buildMap(land, plates, quakes) {
  const map = L.map("world-map", {
    center: [15, 150],
    zoom: 2,
    minZoom: 0,
    maxZoom: 7,
    zoomSnap: 0,
    preferCanvas: true,
    // Draw a full screen-width beyond each edge, so fast drags never reveal blank map
    // before the next redraw (Leaflet's default is 10%).
    renderer: L.canvas({ padding: 1 }),
    worldCopyJump: true, // while dragging, Leaflet wraps the view by one world width
    attributionControl: false,
  });
  // Fit the full width of the world (Pacific-centred); let the poles crop top and bottom.
  const fitWidth = () => {
    const w = map.getSize().x;
    const zoom = Math.log2((w * 360) / 352 / 256);
    map.options.minZoom = zoom; // set directly: setMinZoom() would start a zoom animation
    map.setView([18, HOME_LON], zoom, { animate: false });
  };
  fitWidth();
  window.addEventListener("resize", fitWidth);

  const landLayer = L.geoJSON(tiled(land.features.map(shiftFeature)), { interactive: false }).addTo(map);
  const plateLayer = L.geoJSON(tiled(plates.features.map(shiftFeature)), { interactive: false }).addTo(map);

  // Biggest first, so small quakes are drawn on top and stay hoverable.
  const sorted = [...quakes].sort((a, b) => b.mag - a.mag);
  const quakeLayer = L.layerGroup(
    COPIES.flatMap((dx) =>
      sorted.map((q) =>
        L.circleMarker([q.lat, shiftLon(q.lon) + dx], { radius: radius(q.mag), weight: 1, mag: q.mag })
          .bindTooltip(() => tooltipNode(q), { direction: "top", offset: [0, -4] }),
      ),
    ),
  ).addTo(map);

  // Endless panning: worldCopyJump keeps the view within one world width while
  // dragging, and the three identical copies make the wrap invisible. This handler
  // covers the other ways to move (zoom, keyboard) and stops scrolling past the poles.
  let adjusting = false;
  map.on("moveend", () => {
    if (adjusting) return;
    const c = map.getCenter();
    const off = c.lng - HOME_LON;
    const lng = Math.abs(off) > 180 ? c.lng - 360 * Math.round(off / 360) : c.lng;
    // Clamp in pixels: the view's top edge may not go above 84°N, nor its bottom below 80°S.
    const half = map.getSize().y / 2;
    const top = map.project([84, 0]).y + half;
    const bottom = map.project([-80, 0]).y - half;
    const y = map.project(c).y;
    const yClamped = top > bottom ? (top + bottom) / 2 : Math.min(Math.max(y, top), bottom);
    if (lng === c.lng && Math.abs(yClamped - y) < 1) return;
    adjusting = true;
    map.setView([map.unproject([0, yClamped]).lat, lng], map.getZoom(), { animate: false });
    adjusting = false;
  });

  // Colours come from CSS tokens, so they follow light/dark mode.
  function applyTheme() {
    landLayer.setStyle({ color: css("--land"), weight: 0, fillColor: css("--land"), fillOpacity: 1 });
    plateLayer.setStyle((f) => {
      const t = f.properties.type;
      const color = css(t === "subduction" || t === "convergent" ? "--plate-convergent" : `--plate-${t}`);
      return { color, weight: t === "subduction" ? 3.5 : 1.6, opacity: 0.95, lineCap: "round", lineJoin: "round" };
    });
    quakeLayer.eachLayer((m) =>
      m.setStyle({ color: css("--surface"), fillColor: magColor(m.options.mag), fillOpacity: 0.8, opacity: 0.8 }),
    );
  }
  // Smaller dots on narrow screens, so dense regions don't turn into one blob.
  const rescale = () => {
    const scale = Math.min(1, Math.max(0.45, map.getSize().x / 1100)) * 2 ** ((map.getZoom() - map.getMinZoom()) / 3);
    quakeLayer.eachLayer((m) => m.setRadius(radius(m.options.mag, scale)));
  };
  map.on("zoomend resize", rescale);
  rescale();
  applyTheme();
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", applyTheme);
  return map;
}

const fmtCount = (n) =>
  n >= 1e6 ? `${(n / 1e6).toFixed(2)}M` : n >= 1e4 ? `${(n / 1e3).toFixed(1)}K` : n.toLocaleString("en-US");
const fmtDay = new Intl.DateTimeFormat("en-US", { timeZone: "Asia/Tokyo", month: "short", day: "numeric" });

function setText(id, text) {
  document.getElementById(id).textContent = text;
}

function drawTiles(s) {
  setText("kpi-24h", s.last_24h.toLocaleString("en-US"));
  setText("kpi-7d", s.last_7d.toLocaleString("en-US"));
  if (s.largest_this_month) {
    const q = s.largest_this_month;
    setText("kpi-max", `M${q.mag.toFixed(1)}`);
    setText("kpi-max-note", `${q.place || "Unknown location"} · ${fmtDay.format(new Date(q.time))}`);
    document.getElementById("kpi-max-note").title = q.place || "";
  }
  setText("kpi-total", fmtCount(s.archive_total));
  setText("kpi-total-note", `earthquakes since ${s.archive_since}`);
}

const SVG_NS = "http://www.w3.org/2000/svg";
const svgEl = (tag, attrs = {}, parent) => {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  if (parent) parent.append(el);
  return el;
};
const fmtShortDay = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", month: "short", day: "numeric" });
const fmtLongDay = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", weekday: "short", month: "short", day: "numeric", year: "numeric" });
const fmtMonth = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", month: "short" });

// Round tick step: 1, 2 or 5 times a power of ten.
function niceStep(max, target = 4) {
  const raw = max / target;
  const pow = 10 ** Math.floor(Math.log10(raw));
  return [1, 2, 5, 10].map((m) => m * pow).find((s) => s >= raw);
}

function dracaDailyChart(days, chartId = "daily-chart", tableId = "daily-table") {
  const box = document.getElementById(chartId);
  const data = days.map(([day, n]) => ({ date: new Date(`${day}T00:00:00Z`), n }));

  // Table view: every value is reachable without hovering.
  const tbody = document.querySelector(`#${tableId} tbody`);
  tbody.replaceChildren(
    ...[...data].reverse().map((d) => {
      const tr = document.createElement("tr");
      const a = document.createElement("td");
      a.textContent = fmtLongDay.format(d.date);
      const b = document.createElement("td");
      b.className = "num";
      b.textContent = d.n.toLocaleString("en-US");
      tr.append(a, b);
      return tr;
    }),
  );

  function render() {
    box.replaceChildren();
    const W = box.clientWidth, H = box.clientHeight;
    const m = { top: 22, right: 12, bottom: 24, left: 44 };
    const w = W - m.left - m.right, h = H - m.top - m.bottom;
    const maxN = Math.max(...data.map((d) => d.n));
    const step = niceStep(maxN);
    const yMax = Math.ceil(maxN / step) * step;
    const x = (i) => m.left + (data.length === 1 ? w / 2 : (i / (data.length - 1)) * w);
    const y = (n) => m.top + h - (n / yMax) * h;

    const svg = svgEl("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": "Line chart of earthquakes per day" }, box);
    const grid = svgEl("g", { class: "grid" }, svg);
    const axis = svgEl("g", { class: "axis" }, svg);
    for (let v = step; v <= yMax; v += step) {
      svgEl("line", { x1: m.left, x2: m.left + w, y1: y(v), y2: y(v) }, grid);
    }
    for (let v = 0; v <= yMax; v += step) {
      const t = svgEl("text", { x: m.left - 8, y: y(v) + 4, "text-anchor": "end" }, axis);
      t.textContent = v.toLocaleString("en-US");
    }
    data.forEach((d, i) => {
      if (d.date.getUTCDate() !== 1) return; // label the first day of each month
      const t = svgEl("text", { x: x(i), y: H - 4, "text-anchor": "middle" }, axis);
      t.textContent = fmtMonth.format(d.date);
    });
    svgEl("line", { class: "baseline", x1: m.left, x2: m.left + w, y1: y(0), y2: y(0) }, svg);

    const pts = data.map((d, i) => `${x(i).toFixed(1)},${y(d.n).toFixed(1)}`);
    svgEl("path", { class: "area", d: `M${x(0)},${y(0)}L${pts.join("L")}L${x(data.length - 1)},${y(0)}Z` }, svg);
    svgEl("path", { class: "line", d: `M${pts.join("L")}` }, svg);

    // Label only the busiest day: usually an aftershock sequence worth noticing.
    const pi = data.reduce((best, d, i) => (d.n > data[best].n ? i : best), 0);
    svgEl("circle", { class: "peak-dot", cx: x(pi), cy: y(data[pi].n), r: 4 }, svg);
    const pl = svgEl("text", { class: "peak-label", x: x(pi), y: y(data[pi].n) - 10, "text-anchor": x(pi) > m.left + w - 60 ? "end" : x(pi) < m.left + 60 ? "start" : "middle" }, svg);
    pl.textContent = `${data[pi].n.toLocaleString("en-US")} on ${fmtShortDay.format(data[pi].date)}`;

    // Crosshair + tooltip: snaps to the nearest day.
    const cross = svgEl("line", { class: "cross", y1: m.top, y2: m.top + h, visibility: "hidden" }, svg);
    const dot = svgEl("circle", { class: "hover-dot", r: 4, visibility: "hidden" }, svg);
    const tip = document.createElement("div");
    tip.className = "chart-tip";
    tip.hidden = true;
    const tipVal = document.createElement("strong");
    const tipDay = document.createElement("span");
    tip.append(tipVal, tipDay);
    box.append(tip);
    const hit = svgEl("rect", { x: m.left, y: 0, width: w, height: H, fill: "transparent" }, svg);
    hit.addEventListener("pointermove", (e) => {
      const r = svg.getBoundingClientRect();
      const px = ((e.clientX - r.left) / r.width) * W;
      const i = Math.max(0, Math.min(data.length - 1, Math.round(((px - m.left) / w) * (data.length - 1))));
      const d = data[i];
      cross.setAttribute("x1", x(i));
      cross.setAttribute("x2", x(i));
      dot.setAttribute("cx", x(i));
      dot.setAttribute("cy", y(d.n));
      cross.setAttribute("visibility", "visible");
      dot.setAttribute("visibility", "visible");
      tipVal.textContent = `${d.n.toLocaleString("en-US")} earthquakes`;
      tipDay.textContent = fmtLongDay.format(d.date);
      tip.hidden = false;
      tip.style.left = `${Math.max(80, Math.min(W - 80, x(i)))}px`;
      tip.style.top = `${y(d.n)}px`;
    });
    hit.addEventListener("pointerleave", () => {
      cross.setAttribute("visibility", "hidden");
      dot.setAttribute("visibility", "hidden");
      tip.hidden = true;
    });
  }
  render();
  new ResizeObserver(render).observe(box);
}

function dracaStrongest(table, year) {
  setText("strong-year", String(year));
  const fmtWhen = new Intl.DateTimeFormat("en-US", { timeZone: "Asia/Tokyo", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
  const tbody = document.querySelector("#strong-table tbody");
  tbody.replaceChildren(
    ...rowsToObjects(table).map((q) => {
      const tr = document.createElement("tr");
      const cells = [
        ["num mag", q.mag.toFixed(1)],
        ["", q.place || "Unknown location"],
        ["when", fmtWhen.format(new Date(q.time))],
        ["num depth", `${Math.round(q.depth)} km`],
      ];
      for (const [cls, text] of cells) {
        const td = document.createElement("td");
        td.className = cls;
        td.textContent = text;
        tr.append(td);
      }
      return tr;
    }),
  );
}

// Rough label positions for the plates that meet around Japan.
const JAPAN_PLATES = [
  { name: "Pacific\nPlate", at: [36.5, 147.2] },
  { name: "Philippine Sea\nPlate", at: [27.2, 134.6] },
  { name: "Okhotsk\nPlate", at: [46.3, 144.2] },
  { name: "Amur\nPlate", at: [39.5, 132.5] },
];

// Rough label positions for the plates that meet in California. (The Gorda plate, off Cape
// Mendocino, is only a sliver at the map's top-left corner, so the description names it instead.)
const CALIFORNIA_PLATES = [
  { name: "Pacific\nPlate", at: [34.6, -123.6] },
  { name: "North American\nPlate", at: [41.0, -118.6] },
];

// Major cities, so readers can tell where the quakes are.
const JAPAN_CITIES = [
  { name: "Sapporo", at: [43.06, 141.35] },
  { name: "Sendai", at: [38.27, 140.87] },
  { name: "Niigata", at: [37.92, 139.04] },
  { name: "Kanazawa", at: [36.56, 136.66] },
  { name: "Tokyo", at: [35.68, 139.69] },
  { name: "Nagoya", at: [35.18, 136.91] },
  { name: "Osaka", at: [34.69, 135.5], side: "below" }, // clear of Nagoya and Hiroshima
  { name: "Hiroshima", at: [34.39, 132.46] },
  { name: "Fukuoka", at: [33.59, 130.4] },
  { name: "Kagoshima", at: [31.6, 130.56] },
  { name: "Naha", at: [26.21, 127.68] },
];
const CALIFORNIA_CITIES = [
  { name: "Eureka", at: [40.8, -124.16] },
  { name: "Redding", at: [40.59, -122.39] },
  { name: "Sacramento", at: [38.58, -121.49] },
  { name: "San Francisco", at: [37.77, -122.42], side: "left" },
  { name: "San Jose", at: [37.34, -121.89] },
  { name: "Fresno", at: [36.74, -119.79] },
  { name: "Bakersfield", at: [35.37, -119.02] },
  { name: "Santa Barbara", at: [34.42, -119.7], side: "left" },
  { name: "Los Angeles", at: [34.05, -118.24] },
  { name: "Palm Springs", at: [33.83, -116.55], side: "below" },
  { name: "San Diego", at: [32.72, -117.16], side: "left" },
];

const REGIONS = {
  japan: {
    el: "japan-map", fit: [[24.5, 125], [47.5, 148]], maxBounds: [[18, 112], [52, 160]], labels: JAPAN_PLATES,
    cities: JAPAN_CITIES,
  },
  california: {
    el: "ca-map", fit: [[32.3, -126.4], [42.2, -113.8]], maxBounds: [[28, -134], [46, -108]], labels: CALIFORNIA_PLATES,
    cities: CALIFORNIA_CITIES, local: "pacific",
  },
};

function buildRegionMap(region, land, plates, quakes) {
  const map = L.map(region.el, {
    preferCanvas: true,
    attributionControl: false,
    zoomSnap: 0.25,
    minZoom: 4,
    maxZoom: 9,
    maxBounds: region.maxBounds,
    maxBoundsViscosity: 1,
  });
  map.fitBounds(region.fit);

  // Layers from the bottom up: land and plate lines, then city labels, then the quakes
  // (overlay pane, 400), so labels sit on the land but never block a hover on a quake.
  map.createPane("base").style.zIndex = 350;
  map.createPane("cities").style.zIndex = 390;
  const landLayer = L.geoJSON(land, { interactive: false, pane: "base" }).addTo(map);
  for (const c of region.cities || []) {
    // A zero-size icon at the city; the dot and name are positioned around it in CSS.
    const m = L.marker(c.at, {
      pane: "cities",
      interactive: false,
      keyboard: false,
      icon: L.divIcon({ className: `city-label ${c.side || "right"}`, html: "", iconSize: [0, 0] }),
    }).addTo(map);
    const dot = document.createElement("span");
    dot.className = "city-dot";
    const name = document.createElement("span");
    name.className = "city-name";
    name.textContent = c.name;
    m.getElement().append(dot, name);
  }
  const plateLayer = L.geoJSON(plates, { interactive: false, pane: "base" }).addTo(map);
  for (const p of region.labels) {
    L.marker(p.at, {
      interactive: false,
      icon: L.divIcon({ className: "plate-label", html: "", iconSize: [140, 32], iconAnchor: [70, 16] }),
    })
      .addTo(map)
      .getElement().textContent = p.name.replace("\n", " ");
  }

  // Biggest first, so small quakes are drawn on top and stay hoverable.
  const sorted = [...quakes].sort((a, b) => b.mag - a.mag);
  const markers = sorted.map((q) =>
    L.circleMarker([q.lat, q.lon], { radius: radius(q.mag, 1.15), weight: 1, mag: q.mag, depth: q.depth })
      .bindTooltip(() => tooltipNode(q, region.local), { direction: "top", offset: [0, -4] })
      .addTo(map),
  );

  function applyTheme() {
    landLayer.setStyle({ weight: 0, fillColor: css("--land"), fillOpacity: 1 });
    plateLayer.setStyle((f) => ({
      color: css("--plate-line"),
      weight: f.properties.type === "subduction" ? 2.5 : 1.2,
      opacity: 0.8,
      lineCap: "round",
    }));
    // Size always shows magnitude; colour shows magnitude or depth, chosen with the toggle.
    const fill = colorBy === "depth" ? (o) => depthColor(o.depth) : (o) => magColor(o.mag);
    for (const m of markers) {
      m.setStyle({ color: css("--surface"), fillColor: fill(m.options), fillOpacity: 0.85, opacity: 0.9 });
    }
  }
  let colorBy = "mag";
  applyTheme();
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", applyTheme);

  return (mode) => {
    colorBy = mode;
    applyTheme();
  };
}

function setupColorToggle(setColorBy) {
  const buttons = document.querySelectorAll("[data-color-by]");
  const mapEl = document.getElementById("japan-map");
  for (const b of buttons) {
    b.addEventListener("click", () => {
      const mode = b.dataset.colorBy;
      for (const other of buttons) other.setAttribute("aria-pressed", String(other === b));
      setColorBy(mode);
      drawJapanLegend(mode);
      mapEl.setAttribute(
        "aria-label",
        `Map of earthquakes around Japan in the last 30 days, coloured by ${mode === "depth" ? "depth" : "magnitude"}`,
      );
    });
  }
}

function drawDepthLegend(id) {
  const box = document.getElementById(id);
  const title = document.createElement("span");
  title.textContent = "Depth";
  box.append(title);
  for (const b of DEPTH_BANDS) {
    const item = document.createElement("span");
    item.className = "item";
    const d = document.createElement("span");
    d.className = "dot";
    d.style.width = d.style.height = "10px";
    d.style.background = `var(${b.token})`;
    item.append(d, document.createTextNode(b.label));
    box.append(item);
  }
  const size = document.createElement("span");
  size.className = "item muted";
  size.textContent = "Size shows magnitude";
  box.append(size);
}

function drawRegionLegend(id, mode = "mag") {
  document.getElementById(id).replaceChildren();
  if (mode === "depth") {
    drawDepthLegend(id);
  } else {
    // The regional maps show M2+, so the smallest band starts at 2.
    drawMagLegend(id, [{ ...MAG_BANDS[0], label: "2–3" }, ...MAG_BANDS.slice(1)]);
  }
  const item = document.createElement("span");
  item.className = "item";
  const line = document.createElement("span");
  line.className = "line thick";
  line.style.borderColor = "var(--plate-line)";
  item.append(line, document.createTextNode("Subduction zone"));
  document.getElementById(id).append(item);
}
const drawJapanLegend = (mode = "mag") => drawRegionLegend("japan-legend", mode);

// Shindo levels from 5- up are the ones that cause damage; colour them so they stand out.
const shindoClass = (s) => (/^[67]/.test(s) ? "shindo severe" : /^5/.test(s) ? "shindo strong" : "shindo");

const fmtFeltWhen = new Intl.DateTimeFormat("en-US", {
  timeZone: "Asia/Tokyo", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});

// One row per felt quake: when, shindo badge, magnitude, where. Used by both felt tables.
function dracaFeltTable(selector, table) {
  document.querySelector(selector).replaceChildren(
    ...rowsToObjects(table).map((q) => {
      const tr = document.createElement("tr");
      const cells = [
        ["when", fmtFeltWhen.format(new Date(q.time))],
        ["num", null],
        ["num mag", q.mag == null ? "–" : q.mag.toFixed(1)],
        ["", prettyPlace(q.place) || "Unknown location"],
      ];
      for (const [cls, text] of cells) {
        const td = document.createElement("td");
        td.className = cls;
        if (text === null) {
          const badge = document.createElement("span");
          badge.className = shindoClass(q.shindo);
          badge.textContent = q.shindo;
          td.append(badge);
        } else {
          td.textContent = text;
        }
        tr.append(td);
      }
      return tr;
    }),
  );
}

function drawJapanSide(table, felt, shaking, coverage) {
  const quakes = rowsToObjects(table);
  setText("jp-count", (table.located_total ?? quakes.length).toLocaleString("en-US"));
  if (table.usgs_total != null) {
    setText("jp-count-note", `located by JMA (USGS lists ${table.usgs_total.toLocaleString("en-US")})`);
  }
  if (quakes.length) {
    const top = quakes.reduce((a, b) => (b.mag > a.mag ? b : a));
    setText("jp-max", `M${top.mag.toFixed(1)}`);
    setText("jp-max-note", prettyPlace(top.place) || "");
  }
  if (table.newest) {
    const fmtDay = new Intl.DateTimeFormat("en-US", { timeZone: "Asia/Tokyo", month: "short", day: "numeric" });
    setText(
      "japan-note",
      `M${table.min_mag.toFixed(1)}+ shown. JMA publishes each day's list two days later, so the map runs to ` +
        `${fmtDay.format(new Date(table.newest))}; recent days are preliminary.`,
    );
  }

  dracaFeltTable("#japan-table tbody", felt);
  if (shaking) {
    document.getElementById("shaking-block").hidden = false;
    dracaFeltTable("#shaking-table tbody", shaking);
    document.getElementById("shaking-empty").hidden = shaking.rows.length > 0;
  }

  if (coverage && coverage.rows.length) {
    document.getElementById("coverage-block").hidden = false;
    const fmt = (n) => n.toLocaleString("en-US");
    document.querySelector("#coverage-table tbody").replaceChildren(
      ...rowsToObjects(coverage).map((r) => {
        const tr = document.createElement("tr");
        const pct = r.jma_quakes ? (100 * r.in_usgs) / r.jma_quakes : 0;
        const diff = r.median_mag_diff == null ? "–" : `${r.median_mag_diff > 0 ? "+" : ""}${r.median_mag_diff.toFixed(2)}`;
        for (const [cls, text] of [
          ["", r.band >= 6 ? "M6+" : `M${r.band}`],
          ["num", fmt(r.jma_quakes)],
          ["num", `${pct < 1 && pct > 0 ? pct.toFixed(2) : pct.toFixed(pct < 10 ? 1 : 0)}%`],
          ["num", diff],
        ]) {
          const td = document.createElement("td");
          td.className = cls;
          td.textContent = text;
          tr.append(td);
        }
        return tr;
      }),
    );
  }
}

const fmtPacificWhen = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});

function fillTable(selector, rows) {
  document.querySelector(selector).replaceChildren(
    ...rows.map((cells) => {
      const tr = document.createElement("tr");
      for (const [cls, text] of cells) {
        const td = document.createElement("td");
        td.className = cls;
        td.textContent = text;
        tr.append(td);
      }
      return tr;
    }),
  );
}

// Modified Mercalli Intensity, the US shaking scale: I (not felt) to XII. Shown as Roman numerals,
// as USGS does. VI is where damage begins; VIII and up is heavy damage.
const ROMAN = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"];
const mmiRoman = (v) => ROMAN[Math.min(12, Math.max(1, Math.round(v))) - 1];
const mmiClass = (v) => (Math.round(v) >= 8 ? "shindo severe" : Math.round(v) >= 6 ? "shindo strong" : "shindo");

function mmiCell(q) {
  const td = document.createElement("td");
  td.className = "num";
  if (q.intensity == null) {
    td.textContent = "–";
    return td;
  }
  const badge = document.createElement("span");
  const reported = q.intensity_source === "dyfi";
  badge.className = mmiClass(q.intensity) + (reported ? " reported" : "");
  badge.textContent = mmiRoman(q.intensity) + (reported ? "*" : "");
  badge.title = `MMI ${q.intensity.toFixed(1)}, ${reported ? "from Did You Feel It? reports" : "from ShakeMap"}`;
  td.append(badge);
  return td;
}

// One row per quake: text cells, with the MMI badge as the second column.
function fillQuakeTable(selector, quakes, cells) {
  document.querySelector(selector).replaceChildren(
    ...quakes.map((q) => {
      const tr = document.createElement("tr");
      cells(q).forEach(([cls, text], i) => {
        if (i === 1) tr.append(mmiCell(q));
        const td = document.createElement("td");
        td.className = cls;
        td.textContent = text;
        tr.append(td);
      });
      return tr;
    }),
  );
}

function drawCaliforniaSide(table, strongest, networks, felt) {
  const fmt = (n) => n.toLocaleString("en-US");
  setText("ca-count", fmt(table.total));
  if (table.typical_30d != null) {
    // Flag a busy month (a swarm or aftershock sequence) against the past year's average.
    const ratio = table.typical_30d ? table.total / table.typical_30d : null;
    setText(
      "ca-count-note",
      ratio != null && ratio >= 1.5
        ? `M2.0+, ${ratio.toFixed(1)}× a typical 30 days (${fmt(table.typical_30d)})`
        : `M2.0+; a typical 30 days has ${fmt(table.typical_30d)}`,
    );
  }
  const top = rowsToObjects(strongest)[0];
  if (top) {
    setText("ca-max", `M${top.mag.toFixed(1)}`);
    setText("ca-max-note", top.place || "");
    document.getElementById("ca-max-note").title = top.place || "";
  }
  fillQuakeTable("#ca-strong-table tbody", rowsToObjects(strongest), (q) => [
    ["when", fmtPacificWhen.format(new Date(q.time))],
    ["num mag", q.mag.toFixed(1)],
    ["", q.place || "Unknown location"],
  ]);
  if (felt && felt.has_intensity) {
    document.getElementById("ca-felt-block").hidden = false;
    fillQuakeTable("#ca-felt-table tbody", rowsToObjects(felt), (q) => [
      ["when", fmtPacificWhen.format(new Date(q.time))],
      ["num mag", q.mag.toFixed(1)],
      ["", q.place || "Unknown location"],
      ["num", q.felt ? fmt(q.felt) : "–"],
    ]);
  }
  // Until the intensity source has run, there is no MMI to explain.
  document.getElementById("ca-mmi-note").hidden = !strongest.has_intensity;
  fillTable(
    "#ca-network-table tbody",
    rowsToObjects(networks).map((n) => [
      ["", `${n.name} (${n.network.toUpperCase()})`],
      ["num", fmt(n.quakes)],
      ["num mag", `M${n.max_mag.toFixed(1)}`],
    ]),
  );
}

const STATUS = {
  good: { icon: "✓", label: "Passed" },
  warning: { icon: "!", label: "Passed with warnings" },
  critical: { icon: "✕", label: "Failed, not published" },
};
const runStatus = (r) => (!r.published ? "critical" : r.warnings > 0 ? "warning" : "good");

function drawHealth(runsTable, latest) {
  const runs = rowsToObjects(runsTable).sort((a, b) => a.run_at - b.run_at).slice(-30);
  const box = document.getElementById("runs");
  const fmtRun = new Intl.DateTimeFormat("en-US", { timeZone: "Asia/Tokyo", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
  const tip = document.createElement("div");
  tip.className = "run-tip";
  tip.hidden = true;
  const tipHead = document.createElement("strong");
  const tipBody = document.createElement("span");
  tip.append(tipHead, tipBody);

  const cells = [];
  for (let i = runs.length; i < 30; i++) {
    const empty = document.createElement("div");
    empty.className = "run missing";
    empty.setAttribute("aria-hidden", "true");
    cells.push(empty);
  }
  for (const r of runs) {
    const st = runStatus(r);
    const cell = document.createElement("div");
    cell.className = `run ${st}`;
    cell.textContent = STATUS[st].icon;
    cell.tabIndex = 0;
    cell.setAttribute("role", "listitem");
    const detail = r.failed_checks ? `${STATUS[st].label}: ${r.failed_checks}` : STATUS[st].label;
    cell.setAttribute("aria-label", `${fmtRun.format(new Date(r.run_at))} JST. ${detail}`);
    const show = () => {
      tipHead.textContent = `${fmtRun.format(new Date(r.run_at))} JST`;
      tipBody.textContent = detail;
      tip.hidden = false;
      const b = box.getBoundingClientRect(), c = cell.getBoundingClientRect();
      tip.style.left = `${Math.max(90, Math.min(b.width - 90, c.left - b.left + c.width / 2))}px`;
      tip.style.top = `${c.top - b.top}px`;
    };
    cell.addEventListener("pointerenter", show);
    cell.addEventListener("focus", show);
    cell.addEventListener("pointerleave", () => (tip.hidden = true));
    cell.addEventListener("blur", () => (tip.hidden = true));
    cells.push(cell);
  }
  box.replaceChildren(...cells, tip);

  const last = runs[runs.length - 1];
  setText("h-published", `${runs.filter((r) => r.published).length}/${runs.length}`);
  setText("h-fresh", `${last.hours_since_newest_event < 10 ? last.hours_since_newest_event.toFixed(1) : Math.round(last.hours_since_newest_event)} h`);
  setText("h-rows", fmtCount(last.row_count));

  setText("checks-title", `Checks in the latest run (${fmtRun.format(new Date(latest.run_at))} JST)`);
  const order = { critical: 0, warning: 1, good: 2 };
  const items = latest.checks
    .map((c) => ({ ...c, st: c.passed ? "good" : c.severity === "error" ? "critical" : "warning" }))
    .sort((a, b) => order[a.st] - order[b.st]);
  document.getElementById("checks").replaceChildren(
    ...items.map((c) => {
      const li = document.createElement("li");
      const icon = document.createElement("span");
      icon.className = `status-icon ${c.st}`;
      icon.textContent = STATUS[c.st].icon;
      icon.setAttribute("aria-label", c.passed ? "passed" : c.severity === "error" ? "failed" : "warning");
      const name = document.createElement("span");
      name.textContent = c.check;
      const obs = document.createElement("span");
      obs.className = "obs";
      obs.textContent = c.observed;
      li.append(icon, name, obs);
      return li;
    }),
  );
}

async function main() {
  const [land, plates, recent, summary] = await Promise.all([
    getJSON("assets/land.geojson"),
    getJSON("assets/plate_boundaries.geojson"),
    getJSON("data/recent_quakes.json"),
    getJSON("data/summary.json"),
  ]);
  drawTiles(summary);
  const [daily, strongest] = await Promise.all([getJSON("data/daily_counts.json"), getJSON("data/strongest_this_year.json")]);
  dracaDailyChart(daily.rows);
  dracaStrongest(strongest, strongest.year);
  const [runs, latestChecks] = await Promise.all([getJSON("data/pipeline_runs.json"), getJSON("data/latest_checks.json")]);
  drawHealth(runs, latestChecks);
  // The Japan section is built from JMA data; until that source exists the page hides it.
  const japan = await getJSON("data/japan_quakes.json");
  if (japan.source === "jma") {
    const [felt, shaking, coverage] = await Promise.all([
      getJSON("data/japan_felt.json"),
      getJSON("data/japan_strongest_shaking.json").catch(() => null),
      getJSON("data/jma_usgs_coverage.json").catch(() => null),
    ]);
    document.querySelector(".card.japan").hidden = false;
    drawJapanLegend();
    drawJapanSide(japan, felt, shaking, coverage);
    setupColorToggle(buildRegionMap(REGIONS.japan, land, plates, rowsToObjects(japan)));
  }
  // The California section comes from USGS; older deploys without its files keep it hidden.
  const ca = await getJSON("data/california_quakes.json").catch(() => null);
  if (ca) {
    const [caStrong, caDaily, caNets, caFelt] = await Promise.all([
      getJSON("data/california_strongest.json"),
      getJSON("data/california_daily.json"),
      getJSON("data/california_networks.json"),
      getJSON("data/california_felt.json").catch(() => null),
    ]);
    document.querySelector(".card.california").hidden = false;
    drawRegionLegend("ca-legend");
    drawCaliforniaSide(ca, caStrong, caNets, caFelt);
    dracaDailyChart(caDaily.rows, "ca-daily-chart", "ca-daily-table");
    buildRegionMap(REGIONS.california, land, plates, rowsToObjects(ca));
  }
  const quakes = rowsToObjects(recent);

  const updated = document.getElementById("updated");
  const gen = new Date(recent.generated_at);
  updated.textContent = `Updated ${fmtJST.format(gen)} JST`;
  if (recent.sample) {
    const flag = document.createElement("span");
    flag.className = "sample-flag";
    flag.textContent = "Sample data";
    updated.append(flag);
  }
  document.getElementById("map-sub").textContent =
    `${quakes.length.toLocaleString("en-US")} earthquakes of M2.5 and larger, on the boundaries between tectonic plates.`;

  drawMagLegend("size-legend");
  buildMap(land, plates, quakes);
}

main().catch((err) => {
  document.getElementById("updated").textContent = "Could not load data";
  console.error(err);
});

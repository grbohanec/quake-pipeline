# quake-pipeline

[![CI](https://github.com/grbohanec/quake-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/grbohanec/quake-pipeline/actions/workflows/ci.yml)
[![Daily refresh](https://github.com/grbohanec/quake-pipeline/actions/workflows/daily-refresh.yml/badge.svg)](https://github.com/grbohanec/quake-pipeline/actions/workflows/daily-refresh.yml)

An automated data pipeline that pulls every M2.0+ earthquake since 1880 from the [USGS Earthquake API](https://earthquake.usgs.gov/fdsnws/event/1/) (about 1.55 million events), plus every earthquake the [Japan Meteorological Agency](https://www.data.jma.go.jp/eqev/data/bulletin/hypo.html) (JMA) has located since 1919, cleans them into partitioned Parquet on S3, and refreshes itself every morning. The two sources are linked, so each Japanese quake can be traced to its USGS record. A third source adds shaking intensity (MMI) for California quakes. Each day's build must pass 14 data quality checks before it is published, so a bad run never reaches the queryable data. The full history is queryable with SQL in Amazon Athena, for a few cents a month, and a [live dashboard](https://grbohanec.github.io/quake-pipeline/) is rebuilt from it every morning. The AWS infrastructure is defined in Terraform, and every step also runs in a Docker container.

**[→ Live dashboard](https://grbohanec.github.io/quake-pipeline/)**: recent earthquakes on a map of tectonic plate boundaries, daily trends, the year's strongest quakes, a Japan section from JMA data (with shindo, the felt-shaking scale), a California section, and the pipeline's own health.

This is the rebuilt version of my [Earthquake Severity Prediction Project](https://github.com/grbohanec/Earthquake-Severity-Prediction-Project). That was a one-time Spark notebook on 51 hand-downloaded CSVs that stopped at June 2024; this one ingests automatically and stays current.

## Architecture

```mermaid
flowchart LR
    usgs[USGS Event API] -->|new + revised events| ingest
    jma[JMA catalog,<br/>daily lists, feed] --> ingestj
    usgsgeo[USGS GeoJSON<br/>California] --> ingesti

    subgraph gha [GitHub Actions, daily 06:17 JST]
        ingest[Ingest<br/>Python] --> clean[Clean<br/>DuckDB] --> dq{Quality<br/>checks}
        ingestj[Ingest JMA] --> cleanj[Clean JMA<br/>+ link to USGS] --> dqj{JMA<br/>checks}
        ingesti[Ingest<br/>intensity] --> cleani[Clean<br/>intensity] --> dqi{Intensity<br/>checks}
        clean --> cleanj
    end

    subgraph s3 [S3 bucket]
        raw[(data/raw)]
        state[(data/state)]
        cleaned[(data/clean)]
        goldl[(data/gold)]
    end

    ingest <-->|sync| raw
    ingest <-->|watermark| state
    dq -->|pass: publish| cleaned
    dqj -->|pass: publish| cleaned
    dqi -->|pass: publish| cleaned
    dq -.->|fail: alert, keep last good build| alert[Email / Slack]
    dq -->|results| dqres[(data/dq)]
    cleaned --> athena[Athena SQL]
    dqres --> athena
    cleaned --> gold[Gold tables<br/>DuckDB] --> goldl
    gold --> pages[Dashboard<br/>GitHub Pages]
```

1. **Ingest** asks USGS only for events added or revised since the last run, and saves them untouched to the raw layer.
2. **Clean** rebuilds a typed, de-duplicated, validated dataset from raw, partitioned by year.
3. **Quality checks** audit the new build. Only a build that passes is published; a failure stops the run and sends an alert.
4. **Athena** queries the clean Parquet files in place, plus the history of every quality check.
5. **Gold** builds small summary tables from the published data, and the **dashboard** on GitHub Pages is redeployed with them.

JMA and California intensity go through the same ingest, clean, check and publish steps separately, so a problem with one source never stops the others from updating.

## Example

Strongest earthquakes near Japan in the last 10 years:

```sql
SELECT event_time AT TIME ZONE 'Asia/Tokyo' AS time_jst, mag, depth_km, place
FROM quakes.usgs_events
WHERE year >= year(current_date) - 10
  AND latitude BETWEEN 24 AND 46
  AND longitude BETWEEN 122 AND 146
ORDER BY mag DESC
LIMIT 5;
```

A per-year count over the whole dataset scans about 1 MB, because Parquet lets Athena read only the columns a query uses. More queries are in [`sql/athena/example_queries.sql`](sql/athena/example_queries.sql).

## Quickstart

Requires Python 3.10 or newer.

```bash
git clone https://github.com/grbohanec/quake-pipeline
cd quake-pipeline
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest
```

Pull a month of data, then build the clean layer:

```bash
quake-ingest-usgs --backfill --start 2026-09-01
quake-clean
quake-dq --freshness-hours 1e9   # skip the freshness check for an old sample
```

Data is written to `data/` (git-ignored). To preview the dashboard on that data:

```bash
quake-gold --site-dir site/data
python -m http.server -d site 8000   # then open http://localhost:8000
```

### With Docker

Every step also runs in a container, with nothing but Docker installed:

```bash
docker build -t quake-pipeline .
docker run --rm -v "$PWD/data:/app/data" quake-pipeline quake-ingest-usgs --backfill --start 2026-09-01
docker run --rm -v "$PWD/data:/app/data" quake-pipeline quake-clean
```

The image is built in two stages, so it holds only the installed package and no build tools, and it runs as a non-root user. CI builds it on every push and checks that each command starts.

## Usage

### Ingest

| Command | What it does |
| --- | --- |
| `quake-ingest-usgs --backfill --start 1880-01-01` | Pulls every event in a date range. Safe to interrupt: re-running resumes where it stopped. |
| `quake-ingest-usgs --incremental` | Pulls only events new or revised since the last run. |

Options: `--min-mag` (default 2.0), `--lookback-days` (default 30), `--data-dir` (default `data/`), `--restart` (ignore saved backfill progress).

### Clean

```bash
quake-clean
```

Reads every raw file and writes `data/clean/usgs/year=YYYY/`:

- **Types:** text becomes timestamps and numbers; blanks become nulls, not zeros.
- **One row per earthquake:** overlapping downloads and USGS revisions collapse to the newest version of each event.
- **Validation:** rows missing a time, location or magnitude, or with impossible values, are dropped and counted.
- **Safe rebuilds:** built in a temporary folder and swapped in only when complete.

### JMA (Japan)

JMA locates far more small Japanese earthquakes than USGS, but publishes them in three forms, which the pipeline stitches into one history:

| Source | Period | Status | Format |
| --- | --- | --- | --- |
| [Hypocenter catalog](https://www.data.jma.go.jp/eqev/data/bulletin/hypo.html) | 1919 to the last published year | final, reviewed | yearly zips of [fixed-width text](https://www.data.jma.go.jp/eqev/data/bulletin/data/format/hypfmt_e.html) |
| [Daily hypocenter lists](https://www.data.jma.go.jp/eqev/data/daily_map/index.html) | after the catalog, to 2 days ago | preliminary | one HTML page per day |
| Felt-earthquake feed | last ~10 days | near real time | JSON, with shindo |

*Shindo* (震度, seismic intensity) is JMA's 1 to 7 scale for how strongly shaking was felt, which USGS doesn't provide.

```bash
quake-ingest-jma --catalog --daily --feed   # downloads only what is new or changed
quake-clean-jma                              # -> data/clean/jma/ and data/clean/jma_felt/
quake-match                                  # -> data/clean/jma_usgs_matches/
quake-dq --dataset jma
```

- **Catalog wins.** For every year the catalog covers, its final rows are used; daily lists fill the days after. When JMA publishes the next catalog year, it replaces that year's preliminary rows on the next rebuild with no code change.
- **Fixed-width parsing** follows JMA's spec, including implied decimals (`1234` = 12.34) and coded negative magnitudes (`A5` = −1.5). All times are converted from Japan time with a fixed +9 hours, since the catalog ignores Japan's 1948–51 daylight saving time.
- **English place names.** Daily lists only have Japanese region names, so each quake takes the catalog's most common English name for its ~10 km map cell (or a neighbouring cell).
- **Linking to USGS.** The agencies share no id, so `quake-match` pairs records whose times are within 16 s and epicenters within 100 km, keeping a pair only if each is the other's closest match. That makes cross-source questions answerable, such as how much of Japan's activity USGS sees, and how JMA's magnitude scale (Mj) compares with USGS's for the same quakes.

### California shaking intensity (MMI)

The main ingest reads USGS's CSV format, which has no intensity. The GeoJSON format of the same API adds it, so a small second ingest pulls California quakes (M2.5+) in that format:

| Field | Meaning |
| --- | --- |
| `mmi` | ShakeMap's maximum Modified Mercalli Intensity (I to XII), computed from instrument recordings. The US counterpart of shindo. |
| `cdi` | The same scale, from "Did You Feel It?" (DYFI) public reports |
| `felt` | Number of DYFI reports |
| `alert` | PAGER alert level (green to red), for damaging quakes |

```bash
quake-ingest-usgs-intensity --days 45   # or --since 2000-01-01 to backfill, one year per request
quake-clean-intensity                   # -> data/clean/usgs_intensity/
quake-dq --dataset intensity
```

ShakeMap and DYFI keep being revised for days after a quake as recordings and reports arrive, so each run pulls the last 45 days again and the clean step keeps the newest version of each event (the same step as the main USGS layer, with extra columns). The dashboard shows ShakeMap's value where there is one, and the DYFI value otherwise.

### Data quality

```bash
quake-dq
```

Audits the clean layer and exits with code 1 if any error-level check fails, which stops the daily job before publishing. Results go to the log, the GitHub Actions run summary, and `data/dq/results/` as Parquet.

| Check | Severity | Catches |
| --- | --- | --- |
| Schema matches (names and types) | error | USGS renaming a field; a type drifting in the cleaning SQL |
| Not empty; `event_id` unique | error | a broken build; a bad de-duplication |
| Required fields present | error | null time, location or magnitude |
| Latitude, longitude, magnitude in range; year partition matches `event_time` | error | impossible values; rows in the wrong folder |
| No events in the future | error | time-zone or parsing bugs |
| Data is fresh (newest event < 48h old) | error | a stalled feed: M2.0+ quakes happen worldwide many times a day |
| Row count did not drop > 1% vs. the last good run | error | data silently lost (the history only grows) |
| Cleaning rejected < 1% of rows | error | an upstream change making most rows invalid |
| Depth plausible; `updated_at` not before `event_time` | warn | odd but possible values, reported only |

**Known issues.** Some source records are odd but genuine, such as a USGS record whose `updated_at` is earlier than its `event_time`. After review, a record is listed in [`quality/known_issues.csv`](quality/known_issues.csv) with the reason and date, and the row-level checks skip it, so a warning means something *new*. If a listed record stops failing (fixed upstream), a `known issues still apply` warning says to remove it, so the list never goes stale. Changes to the list go through a pull request like any code change.

**JMA checks** (`--dataset jma`) use the same checks adapted to its schema (magnitude may be missing for tiny quakes; freshness allows the 2-day publishing lag), plus:

| Check | Severity | Catches |
| --- | --- | --- |
| No missing days in the daily lists, counted from the end of the catalog | error | a page that failed to download or parse; a gap between the catalog and the daily lists |
| Shindo values are real JMA levels; status is final or preliminary | error | a parsing bug |
| Felt-earthquake reports unique; feed fresh (< 72h) | error / warn | a broken feed snapshot |
| M5+ JMA quakes near Japan are also in USGS (≥ 90%) | warn | the two sources or the matching drifting apart |

**Intensity checks** (`--dataset intensity`) use the same checks, plus: every quake is inside the California bounding box (the dashboard then trims it to the state's outline); MMI and DYFI intensity are on the I–XII scale; felt-report counts aren't negative; PAGER alerts are a known level (all errors). Freshness allows 96 hours. The clean step keeps only rows inside the current box, so raw pulls from an earlier, wider region stay in raw but out of clean (counted as `outside_scope` in the build summary). The row-count baseline records the region too: if the region changes, the volume check resets the baseline with a warning instead of reporting data loss.

Thresholds are options: `--freshness-hours`, `--max-volume-drop`, `--max-drop-rate`. The last good run's row count is kept in `data/state/quality.json` and only moves forward when a run passes.

### Gold layer and dashboard

```bash
quake-gold --site-dir site/data
```

Builds one small table per dashboard question from the clean layer and the quality check history: headline numbers, M2.5+ quakes from the last 30 days, quakes per day over 90 complete days (quiet days included as 0, so an outage shows as a dip), the year's strongest quakes, the last 30 pipeline runs, and for the Japan section: JMA's quakes near Japan in the last 30 days, recent felt quakes with shindo, the felt quakes with the strongest shaking in the last 30 days (ranked by shindo, then magnitude), and how many of JMA's quakes USGS also has, by magnitude; and for the California section (California and its offshore faults, from USGS, trimmed to a rough outline of the state so Nevada and Mexico stay out): the last 30 days' quakes compared with a typical 30 days over the past year, the strongest of them, quakes per day over 90 days, which regional seismic network located them, and their shaking intensity (MMI) with the most recent felt quakes. Each is written as Parquet to `data/gold/` (for Athena) and, with `--site-dir`, as JSON for the page.

The dashboard ([`site/`](site/)) is a static page: plain HTML, CSS and JavaScript, with [Leaflet](https://leafletjs.com/) for the maps. Quakes are sized by magnitude on every map and colored by magnitude, or on the Japan map optionally by depth, which shows the Pacific plate deepening as it dives west under Japan. The regional maps label major cities, drawn under the quakes so they never block a hover. Plate boundaries come from the PB2002 model (Bird, 2003), grouped into subduction, other convergent, divergent and transform; [`scripts/build_basemap.py`](scripts/build_basemap.py) rebuilds the committed map layers.

## How it works

- **The 20,000-event limit.** USGS returns at most 20,000 events per request. The ingester asks the `/count` endpoint first and halves date ranges until each piece fits. Long backfills start as one-year chunks, and timeouts trigger more splitting.
- **Raw layer.** Each response is saved as-is under `data/raw/usgs/run_id=<timestamp>/`, every column kept as text, so cleaning can always be re-run from the original data.
- **Incremental loads.** USGS revises events after they happen. The latest `updated` timestamp seen is stored in `data/state/usgs.json` as a watermark, and the next run asks only for events updated after it.
- **Reliability.** Rate limits and server errors are retried with backoff. Progress is saved after every chunk and files are written atomically, so any run can be safely repeated.

## Deployment (AWS + GitHub Actions)

[`daily-refresh.yml`](.github/workflows/daily-refresh.yml) runs every day at 06:17 Tokyo time, and on demand from the Actions tab. It downloads `data/raw` and `data/state` from S3, runs an incremental ingest, rebuilds the clean layer, runs the quality checks, and publishes the clean layer to S3 only if they pass (write, audit, publish). It then builds the gold tables and redeploys the dashboard to GitHub Pages, so the page only ever shows data that passed the checks.

**JMA** runs in the same workflow after USGS is published. Its steps can fail without stopping USGS or the dashboard: a failed JMA build isn't published, the dashboard uses the last good JMA copy from S3, and the run is still marked failed so the alert fires. JMA is set up once by running the **JMA backfill** workflow ([`jma-backfill.yml`](.github/workflows/jma-backfill.yml)) from the Actions tab; until then the daily run skips it.

**California intensity** runs the same way after JMA, needs no setup (each run pulls the last 45 days), and is isolated the same way: if it fails, the dashboard uses the last good copy from S3 and the run is marked failed.

**Alerts:** GitHub emails the workflow owner when a scheduled run fails. For a chat alert too, add a Slack or Discord incoming-webhook URL as the secret `ALERT_WEBHOOK_URL`; the message says whether the quality checks failed or the pipeline errored, and links to the run.

**Authentication** uses one of:

- **GitHub OIDC (preferred):** set the repository variable `AWS_ROLE_ARN` to an IAM role that trusts GitHub's OIDC provider. No keys are stored.
- **Access key (current setup):** secrets `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` for an IAM user whose only permission is `s3://<bucket>/data/*`. This project uses it because its AWS account type blocks creating OIDC providers.

The bucket and region default to `gabe-quake-pipeline` and `us-east-2`; override them with repository variables `S3_BUCKET` and `AWS_REGION`.

**Athena:** run [`sql/athena/create_tables.sql`](sql/athena/create_tables.sql) once, in the `quakes` workgroup (created by Terraform, so the scan limit applies). It creates `quakes.usgs_events` and the JMA tables `quakes.jma_events`, `quakes.jma_felt` and `quakes.jma_usgs_matches`. `quakes.usgs_events` uses partition projection so new years appear automatically with no Glue crawler, `quakes.dq_results`, the history of quality checks (one row per check per run), and the view `quakes.dq_runs`, which pivots that history to one row per run.

### Infrastructure as code (Terraform)

The AWS side is defined in [`infra/`](infra/): the S3 bucket and its settings, the pipeline's IAM user and its least-privilege policy, the Glue database, and an Athena workgroup. Terraform state is kept in the same bucket under `tfstate/`, out of reach of the pipeline's own credentials, with S3's native lock file so two applies can't overlap.

Cost guardrails it adds:

- Athena query results expire after 7 days, and interrupted uploads are cleaned up after 1 day.
- The `quakes` workgroup cancels any single query that would scan more than 1 GB (the full history is about 100 MB).

```bash
cd infra
terraform init
terraform plan    # review before applying
terraform apply
```

This needs AWS credentials with admin rights; the pipeline's own key can't (and shouldn't) change infrastructure. CI checks formatting and validity on every push. The bucket, user and database were first created by hand, so [`infra/imports.tf`](infra/imports.tf) adopts them into state on the first apply rather than recreating them. The access key itself is never created by Terraform, so it never appears in state.

## Design decisions

| Decision | Why |
| --- | --- |
| DuckDB, not Spark | ~1.5M rows (~100 MB) clean in seconds on one machine; a cluster would take longer to start than the job takes to run. |
| Raw + clean layers | Cleaning logic can change or be fixed and re-run without re-downloading 146 years of data. |
| Full rebuild of the clean layer | Seconds at this size and always correct. At scale: Iceberg or Delta Lake with `MERGE`. |
| Partition by year, not month | Early decades have few events; monthly folders would create thousands of tiny files. |
| GitHub Actions, not Airflow | One daily job doesn't justify an orchestrator. |
| Terraform, adopting what existed | Infrastructure first built by hand in the console is reviewable, repeatable and rebuildable once it's in code; `import` blocks bring it in without recreating anything. |
| Table schemas in SQL, not Terraform | Terraform owns the database and the resources around it; the tables stay in `create_tables.sql`, next to the queries that use them and readable as plain DDL. |
| Per-query scan limit on Athena | Athena bills by data scanned, so a cap turns a runaway query into an error instead of a bill. |
| Container image for every step | The same image runs locally, in CI, or on AWS Batch / ECS, so moving the job off GitHub Actions needs no code change. The daily job still installs with pip, which is faster on a fresh runner than pulling an image. |
| Timestamps in UTC | Converted only for display, avoiding time-zone bugs. |
| Write, audit, publish | A bad build is caught before Athena sees it; readers keep the last good data instead of wrong data. |
| Checks in plain SQL, not Great Expectations | 14 checks over one table fit in one readable file with no extra framework. Great Expectations or dbt tests would pay off with many tables. |
| Check history stored long, viewed wide | One row per check means adding a check never changes the table's schema; the `dq_runs` view pivots it to one row per run for reading. |
| Error vs. warn severity | Only problems that make the data wrong block publishing; odd-but-possible values are reported, so alerts stay meaningful. |
| Known issues acknowledged in a reviewed file | Silencing a check entirely would hide new problems; acknowledging specific records keeps the check sharp, and the file is an audit trail of every exception and why. |
| Gold tables precomputed daily | The page loads a few hundred KB of JSON instead of querying 1.5M rows; the same tables are Parquet in S3 for anyone using Athena. |
| Static dashboard on GitHub Pages, not a BI tool | Free, no server or credentials to manage, and it deploys from the same workflow that builds the data. A BI tool (QuickSight, Looker) would fit when many people need ad-hoc filtering. |
| JMA kept as its own dataset, linked to USGS rather than merged | The agencies disagree on time, place and magnitude for the same quake; merging would mean picking a winner and losing information. A link table keeps both versions and makes the disagreement measurable. |
| Matching on time and distance, mutual best only | No shared key exists. Requiring each record to be the other's closest candidate stops an aftershock from being linked to its mainshock's record. |
| Each source audited and published separately | One source being down (JMA's site, say) shouldn't block the other; the dashboard falls back to the last good copy of whichever failed. |
| Neighbour-cell lookup written as nine equality keys | A range join on two columns couldn't use a hash join; rewriting it cut the JMA rebuild from ~2 minutes to ~30 seconds on 4 million rows. |
| Volume check against the last *good* run | Comparing with yesterday would let a slow leak of a few rows a day pass every check. |

## Project layout

```
src/quake_pipeline/
  ingest/usgs.py          USGS API -> raw layer
  ingest/jma.py           JMA catalog, daily lists and feed -> raw layer
  ingest/usgs_intensity.py  USGS GeoJSON (MMI, DYFI) for the California -> raw layer
  transform/clean.py      raw layer -> clean layer (USGS)
  transform/clean_jma.py  raw layer -> clean layer (JMA), stitching its three sources
  transform/clean_intensity.py  raw layer -> clean layer (California intensity)
  transform/match.py      links JMA earthquakes to the same USGS earthquakes
  regions.py              map regions (the California outline) shared by the ingest and the dashboard
  quality/checks.py       quality checks that gate publishing
  gold/build.py           clean layer -> gold tables for the dashboard
site/                     the dashboard (static HTML/CSS/JS + map layers)
scripts/build_basemap.py  builds the dashboard's land and plate-boundary layers
quality/known_issues.csv  reviewed exceptions to the row-level checks
tests/                    unit tests, mirroring src/ (offline, fake USGS and JMA sources)
sql/athena/               table definition and example queries
infra/                    Terraform for the AWS resources (S3, IAM, Glue, Athena)
Dockerfile                container image that runs any pipeline step
.github/workflows/
  ci.yml                  lint + tests + Docker build on every push
  daily-refresh.yml       scheduled pipeline run (write -> audit -> publish -> dashboard)
```

## Roadmap

- [x] USGS ingestion: backfill and incremental, M2.0+
- [x] Clean layer: typed, de-duplicated, validated, partitioned
- [x] Daily refresh on GitHub Actions, stored in S3, queryable in Athena
- [x] Data quality checks and failure alerts
- [x] JMA source for small earthquakes in Japan, linked to USGS
- [ ] Severity model rebuilt on the clean layer
- [x] Dashboard on GitHub Pages, with a Japan section from JMA
- [x] California section, from USGS, with shaking intensity (MMI)
- [ ] SCEDC relocated catalog for Southern California, as a second California source
- [x] Container image for every step
- [x] AWS infrastructure in Terraform, with cost guardrails

## License

[MIT](LICENSE)

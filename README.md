# Philly Data Commons

Shared data pipelines for Philadelphia civic data, run by [Code for Philly](https://codeforphilly.org/).

The goal is one place where civic projects can run, watch and share their data jobs:

- a [Dagster](https://dagster.io/) deployment that projects can publish their own pipelines to
- cloud-native copies of public data (GeoParquet, PMTiles) in object storage, versioned, with
  [STAC](https://stacspec.org/) metadata
- [dbt](https://www.getdbt.com/) models that clean those tables and join them into tables a
  resident, reporter or organizer can use without GIS software

Each source is one small file of ordinary Dagster code that anyone who has done the Dagster
tutorial can read and fix. The work is done by [dlt](https://dlthub.com/) (landing rows), dbt
(cleaning, joining and documenting) and Dagster (lineage, checks, schedules).

## Status

Runs locally, and is deployed on Google Cloud Run (project `phl-data-commons`, region
`us-east4`): Dagster scales to zero, and everything published lands in the public bucket
`data.phl.io`, starting at <https://storage.googleapis.com/data.phl.io/catalog.json>
(see [Where the files are](#where-the-files-are)).

- 74 tables from five publishers load and publish end to end:
  - **phila**, the City of Philadelphia: 44 ArcGIS layers (boundaries old and new: council
    districts of 1990, 2000, 2016 and 2024, political wards and divisions, census block groups,
    blocks and tracts of each vintage from 1990 to 2020, city limits, ZIP codes, police districts,
    neighborhoods, school catchments, state House and Senate districts; property parcels, building
    footprints, land use, zoning base districts, overlays and descriptions, vacant property
    indicators, lead paint certifications, real estate tax balances by ZIP Code, tract and council
    district; the bike network, street centerlines, historic streams, city landmarks and the tree
    inventory), 10 Carto tables loaded whole (polling places, L&I demolitions, imminently
    dangerous and unsafe buildings, business licenses, OPA properties, and the four Complaints
    Against Police tables) and 6 Carto tables loaded one year at a time (shooting victims, crime
    incidents, L&I permits and code violations, real estate transfers, 311 requests)
  - **septa**: stations of every mode, lines and routes, stops, the Regional Rail station summary,
    and average daily ridership by mode and by route
  - **indego**: bike share stations
  - **share_food_program**: the food sites in the city on the Share Food Program's "Find a Food Site" map
  - **sharing_excess**: the pop-up free food distributions in the city on Sharing Excess's public
    calendar, one row per occurrence (a repeating event is expanded up to a year ahead)
- One mart, `district_year_indicators`, counts shootings per council district and year, plus
  polling places, rail stations and kilometres of bike network per district.
- Two marts back one civic project as it is: `philly_gun_violence_dashboard_shootings` and
  `philly_gun_violence_dashboard_stats` carry, field for field, the shooting rows and the
  statistics document that the
  [Philadelphia Gun Violence Dashboard](https://github.com/nickhand/philly-gun-violence-dashboard)
  frontend loads. [`examples/gun-violence-dashboard/`](examples/gun-violence-dashboard/) is a
  static page that draws them and does no counting of its own.
- Every Open Data Philly listing this project set out to port is loaded; none is left waiting.
  The 46 tables added last publish their columns as they landed: most are described only by the
  generated "Not yet documented" stub, which `assert_no_stub_descriptions` reports as a warning,
  until someone writes what each column means.

**SEPTA's terms were not machine-read.** SEPTA's license agreement, the terms every SEPTA table
links, is a page that renders only with JavaScript, and the Open Data Philly catalog links it with
a typo (`wwww.septa.org`). Its text was not read when the tables were checked. Every SEPTA table
shares the catalog listing, and so the terms, of the first one published,
`septa_regional_rail_stations`.

## How it works

Every table goes through three assets:

| Asset | Made by | Output |
| --- | --- | --- |
| `<publisher>/<table>` | a Dagster asset under `src/phl_data_commons/defs/<publisher>/`, landing rows with dlt | Parquet under `raw/<publisher>/<table>/` |
| `stg_<publisher>__<table>` | dbt-duckdb, `materialized: external` | GeoParquet under `data/build/` |
| `published/<id>` | the publish step (`defs/published.py`), for each dbt model whose YAML has `meta.published` | `<public>/<topic>/<id>/`: the current file, dated snapshots, PMTiles, a thumbnail and style, `collection.json`, `README.md`, `AGENTS.md` |

Names start with the publisher (`phila` for the City, `septa`, `indego`), then the table; the
system a table comes from (ArcGIS, Carto, a JSON feed) is never part of a name. dbt has one
source per publisher (`source('phila', 'shooting_victims')`) and one staging model per table.
Published collection ids and paths keep the names of the Open Data Philly listings.

`<public>` is `data/public/` locally and the bucket `gs://data.phl.io` when deployed.

The layout follows the catalog this project ports (see [Credits](#credits)), with history kept
as dated snapshots:

```
<topic>/<id>/<id>.parquet                                  the current data; its URL never changes
<topic>/<id>/snapshots/snapshot_date=<YYYY-MM-DD>/<id>.parquet  each extract that changed (not tables published by year)
<topic>/<id>/year=<YYYY>/<id>.parquet                      tables published by year: one file per year
<topic>/<id>/<id>.pmtiles                                  vector tiles (when tippecanoe is installed)
<topic>/<id>/styles/default.json                           the MapLibre style for the tiles
<topic>/<id>/thumbnail.png                                 a preview drawn with that style (spatial tables)
<topic>/<id>/collection.json                               STAC: columns, snapshots, checksums
<topic>/<id>/README.md, AGENTS.md                          what the table is, for people and for agents
catalog.json, README.md, AGENTS.md                         the root STAC catalog and its descriptions
docs/index.html                                            the dbt docs site, one page
```

**The catalog follows the [Portolan profile](https://github.com/portolan-sdi/portolan-spec) v0.3.0**,
checked in CI with [rashid](https://github.com/portolan-sdi/rashid) (and STAC with
stac-validator; `tests/test_conformance.py`). Everything it needs is generated at publish time from
what the project already knows: the dbt description and columns, the source page and update
frequency in `meta.published`, and who produced the data. Each collection lists its producer (the
publisher, from the staging model's name, `stg_<publisher>__`; see `PUBLISHERS` in
`lib/publish.py`) and then Philly Data Commons as host, and links its source page (`via`) and the
terms there (`license`). A table built from several sources (a mart) lists each of them.

Spatial tables are GeoParquet 1.1: the geometry as WKB (as before), and a `bbox` column added after
the table's own columns, whose per-row-group statistics let a reader skip row groups by extent. Rows
are Hilbert-ordered. A file published before this is rewritten once in place with the same rows
(its asset's `pdc:format` says which format it is in) and takes no new snapshot, because its rows did
not change. Dated snapshots are never rewritten by publishing; the one-time command
`scripts/rewrite_snapshots_geoparquet_1_1.py` (run by hand, dry run unless `--apply`) rewrites the
older ones, which the profile's format rules also cover.

A snapshot is written only when the rows change. The change test is an order-independent hash
of every row, so a source that returns the same rows in another order writes nothing. A second
change on the same day replaces that day's snapshot.

**Descriptions and publishing settings live in one place: dbt's YAML.** Each staging model's
YAML describes every column, and its `meta.published` says what to publish it as: `id`, `topic`,
`title`, `source_page`, `update_frequency`. Dagster shows the descriptions on the assets, and the
publish step copies them into each `collection.json` (`table:columns`). A dbt test,
`assert_columns_described`, fails the build if a model or column has no description, or if a
built model has a column its YAML does not list. Columns still carrying the generator's stub
text ("Not yet documented") show up as a warning from `assert_no_stub_descriptions` until someone
writes what they mean.

**Checks.** Every dbt test is a Dagster asset check. Each publish checks for rows without a
geometry. The staging model of every table loaded by year has a blocking check that no year
shrinks (see [Current and historical queries](#current-and-historical-queries)). Published tables whose source
states a cadence (daily, weekly and so on) get a Dagster freshness policy.

**Schedules.** All RUNNING by default in the code:

- `nightly_<name>_years` (3:30 am), one for each table loaded by year (shooting victims, crime
  incidents, L&I permits and violations, real estate transfers, 311 requests), asks the source for
  its row count per year (and, where the table has a column saying when a row changed, its newest
  value) and reloads any year never loaded or whose numbers moved, plus the two newest years once
  a week.
- `nightly_refresh` (4:00 am) runs the `refresh` job: every other source, dbt, publishing, the
  catalog and the docs page. An ArcGIS layer is refetched only when its `editingInfo.lastEditDate`
  changed since the last load. Publishing writes nothing for a file whose rows did not change.

## Where the files are

Everything published is in the public bucket `data.phl.io`, at two addresses for the same
objects:

| Address | Use |
| --- | --- |
| `https://storage.googleapis.com/data.phl.io/` | HTTPS: browsers, DuckDB-WASM, PMTiles viewers, anything on a secure page |
| `http://data.phl.io/` | The bucket's own hostname (a CNAME to `c.storage.googleapis.com`). Plain HTTP only: serving it over HTTPS would need a load balancer, which this project does not run |

Both answer range requests from any origin (CORS allows `GET` and `HEAD` with `Range` and the
conditional-request headers `If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since`), so a
reader fetches only the bytes it needs. DuckDB can also list the bucket anonymously as
`gs://data.phl.io/`. Every link inside the catalog is relative, so `catalog.json` works from
either address.

Every published file is served with `Cache-Control: no-cache`, because any of them can be
replaced at the same URL (a dated snapshot too, when the data changes twice in one day), and with
Google's default one-hour cache a range reader could get some byte ranges from the old file and
some from the new one after a publish. The publish step
also corrects the header on files published before this, as a metadata update that rewrites no
data.

## Browse the tables

The dbt docs site is published as one page:
<https://storage.googleapis.com/data.phl.io/docs/index.html> (also
<http://data.phl.io/docs/index.html>). It shows every staging model, mart and history table with
its description, each column's description and type, the SQL that builds it, and the lineage
graph from the raw sources to the marts. Its first page, written in
[`dbt/models/overview.md`](dbt/models/overview.md), explains the layers and has a query to start
from. The root `catalog.json` links to it (`rel: describedby`).

The refresh run builds the page last, after the data is published, with
`dbt docs generate --static` against the warehouse it just built, so the column types are the
ones in the files. A failed docs build fails that step only; the data from the same run is
already out. Before the page is written, the local paths (the data root shows up in every
staging model's compiled SQL), the run's ids and timestamps, and dbt's anonymous user id are taken
out (`src/phl_data_commons/lib/docs.py`; anonymous usage tracking is off in `dbt_project.yml`).
The page is written only when its content changed: a digest of the cleaned manifest and catalog
is kept in the page and compared with the published one. A change to the dbt project's files,
descriptions included, makes the nightly refresh run again to publish it.

The first bucket, `phl-data-commons`, keeps the files as they were on 2026-12-17, readable at
<https://storage.googleapis.com/phl-data-commons/>. Nothing writes to it any more.

## Current and historical queries

History starts at the first capture: this project knows nothing about a table before the
first day it published it.

**Every table published with snapshots** keeps each changed extract as a Hive partition, so DuckDB (or any
Parquet reader) can query today or any past day (DuckDB reads URLs with the `httpfs`
extension):

```sql
-- current
select * from 'https://storage.googleapis.com/data.phl.io/elections_politics/polling_places/polling_places.parquet';

-- as published on a day: the latest snapshot on or before it (DuckDB lists the public bucket
-- anonymously through gs://)
select * from read_parquet('gs://data.phl.io/elections_politics/polling_places/snapshots/*/*.parquet',
                           hive_partitioning = true)
where snapshot_date = (select max(snapshot_date) from read_parquet(
        'gs://data.phl.io/elections_politics/polling_places/snapshots/*/*.parquet', hive_partitioning = true)
      where snapshot_date <= date '2027-01-15');
```

**Tables published by year** (shooting victims, crime incidents, L&I permits and violations, real
estate transfers, 311 requests) are logs partitioned by
year. A log is its own history, so they keep no dated snapshots, only one file per year:

```sql
select year, count(*) from read_parquet('gs://data.phl.io/public_safety/shooting_victims/*/*.parquet',
                                        hive_partitioning = true)
group by year order by year;
```

A year's file is only ever replaced by one with at least as many rows: closed past years grow
(when the publisher adds a late record) or stay the same, and the current year grows. A faulty
response from the source (no rows, or far fewer) cannot wipe out a published year, in two ways:

1. **The pipeline refuses it.** The blocking asset check `partitions_never_shrink` on the
   staging model of each such table (`stg_phila__shooting_victims` and the rest) compares each
   year dbt built with the row count `collection.json` records for that year. If any year has fewer rows, or is missing, the check fails and the
   publish step in that run does not start. The publish step makes the same comparison itself
   before it writes anything, so a run that leaves out the check cannot shrink a year either.
   The check and the publish step allow no loss at all (the `tolerance` argument of
   `publish.shrinkage`, 0). When the publisher really did delete rows, pass a tolerance for one
   run (the check is written in `src/phl_data_commons/lib/carto.py`), or fix the source.
2. **The bucket keeps what was replaced.** Object versioning is on in `data.phl.io`: an
   overwritten or deleted file stays as a noncurrent version for 90 days
   (`noncurrent_version_days` in `tf/`), and can be listed with
   `gcloud storage ls --all-versions gs://data.phl.io/<path>` and restored by copying it back.

When the source revises rows of a past year in place without changing the count, the year's
file is replaced and the earlier rows are kept only as a noncurrent version for those 90 days;
tracking those revisions row by row is not built yet.

**Row-level history** is built for one table so far: polling places, keyed on `precinct`. The precinct is the four-digit ward and division
code the polling place serves (`0101` is ward 1, division 1). It is the City's own identifier for
an election division, it is unique in every extract, and it changes only when the divisions are
redrawn, so it follows the same row from one extract to the next. (ArcGIS object ids and Carto's
`cartodb_id` are not stable keys: the publisher can renumber them on any reload.)

The dbt model `polling_places_history`, published as
`elections_politics/polling_places_history/polling_places_history.parquet`, has one row per
precinct per version, with `valid_from`, `valid_to` (null while current) and `row_hash`. Three
queries cover most needs:

```sql
create view h as select * from
  'https://storage.googleapis.com/phl-data-commons/elections_politics/polling_places_history/polling_places_history.parquet';

-- current
select * from h where valid_to is null;

-- as of a date
select * from h where valid_from <= date '2027-01-15' and (valid_to is null or valid_to > date '2027-01-15');

-- what changed between two dates: rows that started or ended in the window
select precinct, placename, valid_from, valid_to from h
where valid_from > date '2027-01-01' and valid_from <= date '2027-02-01'
   or valid_to   > date '2027-01-01' and valid_to   <= date '2027-02-01'
order by precinct, valid_from;
```

To give another published table a row-level history, pick a column that is unique and stable,
write `dbt/models/history/<id>_history.sql` as one line, `{{ history('<id>', '<key>') }}`, copy
`polling_places_history.yml` for its YAML (with `meta.published` and `snapshots: false`), and add
the collection to the `snapshots` source in `dbt/models/history/_snapshots__sources.yml`.

## Run it locally

You need [asdf](https://asdf-vm.com/) (or Python 3.12 and [uv](https://docs.astral.sh/uv/)).
[tippecanoe](https://github.com/felt/tippecanoe) is optional; without it, PMTiles are skipped.

```bash
asdf install          # Python and uv from .tool-versions
uv sync

uv run dg dev         # the Dagster UI at http://localhost:3000
```

In the UI, materialize everything except the tables loaded by year, then materialize each of
those assets' year partitions as a backfill. From the command line instead:

```bash
export DAGSTER_HOME=$PWD/data/dagster_home && mkdir -p $DAGSTER_HOME && touch $DAGSTER_HOME/dagster.yaml
for y in 2015 2016 2017 2018 2019 2020 2021 2022 2023 2024 2025 2026 __HIVE_DEFAULT_PARTITION__; do
  uv run dg launch --job load_shooting_victims_years --partition $y
done
uv run dg launch --job refresh
```

The loop fetches every year of shooting victims, one run per year; the other tables loaded by year
have jobs of the same shape (`load_<name>_years`, from their `first_year`), and the largest take
hours in full (311 requests are six million rows). The last command loads the other tables, builds
dbt and publishes. Requests go out one page at a time (1,000 rows per page).

Everything is written under `data/`, which git ignores. To put it elsewhere, set `PDC_DATA_ROOT`.

Two sources use a key when one is set, and work without it (tests never see a key or reach either
service):

| Variable | Used by | Without it |
| --- | --- | --- |
| `PDC_AIS_KEY` | `sharing_excess/distribution_events`, which geocodes each event's location with the City's [Address Information System](https://github.com/CityOfPhiladelphia/ais) (AIS). Public requests share a reduced rolling rate limit per client IP; a key only raises it (ask CityGeo: ithelp@phila.gov, copying maps@phila.gov) | geocoding still runs, at one lookup every 1.1 seconds instead of every 0.25 |
| `PDC_AIS_MAX_LOOKUPS` | the most AIS lookups one run makes (default 300) | |
| `ANTHROPIC_API_KEY` | `share_food_program/food_sites`: reads each site's opening hours out of its free-text description with a Claude model (`lib/hours.py`) | the hours columns are empty; one log line says so; nothing is sent |
| `PDC_EXTRACT_MODEL` | the model that reads them (default `claude-haiku-5-5`, the cheapest) | |
| `PDC_EXTRACT_MAX_CALLS` | the most model calls one run makes (default 200) | |

Each location is sent to AIS once, ever: the answers are kept beside the raw rows, in
`raw/sharing_excess/distribution_events/geocodes/`, and read back on the next run (`cached` in
`lib/land.py`), so only a location never seen before is looked up (about 80 on a first run, a few
a week after). AIS's responses carry no rate-limit headers, so the pace above is set well under the
limit; a 429 or 503 is waited out as its `Retry-After` says (or 5, 10, 20 seconds; at most 60),
four tries in all. A location AIS cannot answer for is left out of the table, its rows without
coordinates, and tried again on the next run; the asset still succeeds and its metadata counts
lookups, cache hits, match types, failures and lookups over the cap. Delete that folder to look
everything up again.

The hours work the same way. A description can name a person or give a phone number or email, so it
is held in memory and sent to the model only: it is never landed, cached, logged or published. The
model must answer in a fixed shape with no free text (days, HH:MM times, weeks of the month and a few
yes/no values), checked again in code, which also refuses any answer with something like an email or
a phone number in it. The cache, `raw/share_food_program/food_sites/hours_cache/`, keeps only a
sha256 of each description (with the prompt version, schema version and model) and the checked
answer, so a description is read once; a new model or prompt reads them all again. Never set
`ANTHROPIC_LOG=debug` for a run: the SDK would log the requests.

To find the cheapest model that reads the hours well, run the comparison (it spends money, about one
call per description per model; not run by CI or the schedule):

```bash
export ANTHROPIC_API_KEY=...       # or `ant auth login`
uv run python scripts/compare_hours_models.py --models claude-haiku-5-5 claude-sonnet-5-5 claude-opus-5-5
```

It scores each model against the hand-labelled synthetic descriptions in
`tests/fixtures/hours_labelled.json` and against the last model on today's descriptions, and prints
checks passed, accuracy and agreement per field, tokens and cost. It writes only answers and metrics,
under `$PDC_DATA_ROOT/hours-compare/`.

Other commands:

```bash
uv run pytest                                      # tests: recorded responses, no calls to the services
                                                   # (tests/test_conformance.py runs rashid and stac-validator)
uv run ruff check
(cd dbt && uv run dbt parse --profiles-dir .)      # after a dbt change, before the tests or dg
(cd dbt && uv run dbt build --profiles-dir .)      # dbt on its own, after the raw loads
uv run dg check defs
```

## Add a source

A source is one Python file under `src/phl_data_commons/defs/<publisher>/`, named for the table:
one Dagster asset that makes its request, shapes the rows a little, and lands them with dlt. Copy
[`defs/indego/stations.py`](src/phl_data_commons/defs/indego/stations.py), the shortest one:

1. Give the asset the key `[<publisher>, <table>]` and `group_name=<publisher>`. The publisher is
   who publishes the data (`phila` for the City); the table is what it is (`stations`), with no
   publisher prefix and no word for the system it comes from.
2. Write the request out in the function (URL, headers, parameters) and turn the response into
   a list or generator of flat dicts. Land them with
   `pipeline(<publisher>, <table>).run(rows, table_name="rows", write_disposition="replace", loader_file_format="parquet")`;
   pass `columns=` with dlt types when a column can be empty in every row.
3. Load it once (`uv run dg launch --assets <publisher>/<table>`), then write its staging model
   from what landed:

   ```bash
   uv run python scripts/new_collection.py <publisher> <table>
   ```

   That writes `dbt/models/staging/<publisher>/stg_<publisher>__<table>.sql` (one line,
   `{{ stage('<publisher>', '<table>') }}`) and its YAML, and adds the table to the publisher's
   dbt source, `_<publisher>__sources.yml` (writing the file for a new publisher). Replace each
   "Not yet documented" description with what the column means, say in the model description how
   it joins the tables already published, and use `meta.expr` or `data_type` where a column needs
   converting.
4. To publish it, add `meta.published` to the model: `id` (the file and folder name; use the
   Open Data Philly listing's id when there is one), `topic`, `title`, `source_page`,
   `update_frequency`. Then `(cd dbt && uv run dbt parse --profiles-dir .)` and
   `uv run dg check defs`. A new publisher also needs its name and URL in `PUBLISHERS` in
   `lib/publish.py`: it is named as the producer of every table built from it. Add its
   `<topic>/<id>` to `PUBLISHED_PATHS` in `tests/test_definitions.py`.

**Another ArcGIS layer or Carto table** is one line: add it to the publisher's
`defs/<publisher>/arcgis_layers.yaml` or `carto_tables.yaml`, then steps 3 and 4. The loading code
is shared by every publisher: `lib/arcgis.py` and `lib/carto.py`, written as a matched pair. `diff`
them to see the only parts a new system of the same shape needs (the endpoint, the request
parameters, how pages end, where the rows sit in the response, the YAML keys); the Dagster code
around them is the same text. A publisher's `defs/<publisher>/arcgis.py` is one call to that code
over its YAML file.

**A large ArcGIS layer** needs nothing more: the loader records each layer's
`editingInfo.lastEditDate` and refetches the layer only when it changed (a layer that does not
report one is refetched every time).

**A large Carto table that is a log** (rows added as events happen, each with a date that does not
change) is loaded by year: give its line `by_year: <date column>` and `first_year: <year>` (that
partition also takes every earlier date), and `changed: <column>` when a column says when a row
was last edited. It gets its own partitions, job, nightly schedule and shrink check, as described
at the top of `lib/carto.py`, and `scripts/new_collection.py` gives its staging model the `year`
column it is published by; its published id must be its name. A large table that holds the current
state of each record (OPA properties, business licenses) is not a log: no date keeps a row in one
year, so it is loaded whole.

## Layout

```
src/phl_data_commons/
  definitions.py                    load_from_defs_folder: everything under defs/
  defs/indego/stations.py           one plain asset: Indego's station feed
  defs/share_food_program/food_sites.py  one plain asset: the markers of a WordPress map (WP Go Maps)
  defs/sharing_excess/distribution_events.py   one plain asset: a public Google Calendar, as iCalendar
  defs/phila/arcgis.py, arcgis_layers.yaml   the City's ArcGIS layers: one multi-asset over a list
  defs/phila/carto.py, carto_tables.yaml     the City's Carto tables: the same, for Carto, some loaded by year
  defs/septa/arcgis.py, arcgis_layers.yaml   SEPTA's ArcGIS layers, the same way
  defs/dbt/transform, dbt/history   the dbt project as Dagster assets (dagster-dbt's component)
  defs/published.py                 published/<id> for each model with meta.published, and the catalog
  defs/docs.py                      published/docs, the dbt docs page
  defs/schedules.py                 the refresh job and nightly_refresh
  components/staged_dbt.py          the dbt component, copying raw rows and snapshots to disk first
  lib/arcgis.py, lib/carto.py       the ArcGIS and Carto loaders every publisher's list goes through;
                                    carto.py also has loading by year, its schedules and shrink check
  lib/land.py                       the dlt pipeline for a table, and GeoJSON features as rows
  lib/publish.py                    snapshots, PMTiles, STAC, thumbnails, styles, README.md and AGENTS.md
  lib/store.py                      the public folder or bucket the publish step writes to
  lib/docs.py                       the dbt docs page, cleaned of local paths and run metadata
  lib/hours.py                      opening hours read out of free text by a Claude model, checked and cached
dbt/
  macros/stage.sql                  the body of every staging model
  models/staging/<publisher>/       stg_<publisher>__<table>.sql and .yml, and the publisher's source
  models/marts/                     joined tables, such as district_year_indicators
  models/history/                   row-level history from snapshots, such as polling_places_history
  models/overview.md                the first page of the docs site
  tests/                            the description checks
scripts/new_collection.py           writes a staging model from a table's landed rows
scripts/compare_hours_models.py     by hand, with a key: which model reads the food sites' hours well, and its cost
scripts/rewrite_snapshots_geoparquet_1_1.py   one-time, by hand: older snapshots to GeoParquet 1.1
examples/gun-violence-dashboard/    a static page drawn only from published marts
Containerfile, deploy/              the three images and the Dagster instance for Cloud Run
cloud_scheduler.py                  the deployment module's schedule kit, unchanged
tf/                                 OpenTofu for the deployment
tests/                              pytest, with recorded responses in tests/fixtures
```

## Deployment

Dagster runs on Google Cloud Run through the public
[terraform-google-dagster-cloud-run](https://github.com/JarvusInnovations/terraform-google-dagster-cloud-run)
module (v0.6.1), following its complete example and an earlier deployment of the same pattern:

- One Cloud Run service (webserver, daemon sidecar, code server) with no minimum instance: it
  starts when someone opens the UI and scales to zero about 15 minutes after the last request.
  Each run executes as its own Cloud Run Job execution (2 vCPU, 4 GiB).
- No database: Dagster's runs, events and schedules live in a private state bucket
  (`dagster-gcs-storage`, experimental; it is why Dagster is pinned to 1.13.33).
- Schedules are fired by Cloud Scheduler through the module's tick Job. Both ship stopped.
- Runs land raw rows in `gs://data.phl.io/raw/` and publish to the bucket root; the bucket is
  `public_bucket` in `tf/`, and from it the service and Jobs get `PDC_RAW_URL` and
  `PDC_PUBLIC_URL`. dlt keeps its load records and schema beside the raw rows, and the dbt step
  rebuilds every table (every year of each table loaded by year) from them, so a new bucket needs the old
  one's `raw/` copied in too (`gcloud storage rsync -r`). Rows land under
  `raw/<publisher>/<table>/`. DuckDB
  cannot read Cloud Storage with Google credentials (only with HMAC keys, which this project does
  not create), so the dbt step first copies the raw rows and snapshots it needs to the run's own
  disk.
- Keys reach the run workers from Secret Manager, never from tf or the images (so no key is in tf
  state): create each secret once (the AIS key the same way, as `pdc-ais-key`), then grant it and
  name its variable in the module call in `tf/main.tf` (`secret_grants` and
  `run_worker_secret_env`), and apply:

  ```bash
  gcloud secrets create pdc-anthropic-api-key --replication-policy=automatic --project phl-data-commons
  gcloud secrets versions add pdc-anthropic-api-key --data-file=- --project phl-data-commons   # paste, then Ctrl-D
  ```

  ```hcl
  secret_grants = {
    anthropic = { secret_id = "pdc-anthropic-api-key" }
    ais       = { secret_id = "pdc-ais-key" }
  }
  run_worker_secret_env = {
    ANTHROPIC_API_KEY = "pdc-anthropic-api-key"
    PDC_AIS_KEY       = "pdc-ais-key"
  }
  ```

  Only the run workers get the keys (the module's default for `secret_grants`). `PDC_EXTRACT_MODEL`
  and `PDC_EXTRACT_MAX_CALLS` are plain settings: add them to `extra_env` to change the defaults.

- The UI is at <https://dagster.phl.io>, a hostname behind Google sign-in: Identity-Aware Proxy
  on the Cloud Run service lets in the accounts of one Google Workspace domain and anyone in
  `iap_members` or `ui_members` (all set in the git-ignored `tf/terraform.tfvars`). Everyone else
  gets Google's "You don't have access" page; the request never reaches Dagster. The hostname is
  a Cloud Run domain mapping (no load balancer, no standing cost; Google marks domain mappings
  preview). The first visit after a quiet spell starts the instance and takes a minute or two.

  Members in `ui_members` can also use a local proxy (it needs the gcloud component
  `cloud-run-proxy`):

  ```bash
  gcloud run services proxy phl-dagster --project phl-data-commons --region us-east4 --port 3000
  ```

- A push to `develop` that touches the pipeline runs `.github/workflows/deploy-dagster.yml`,
  which builds the images and rolls the service and Jobs, logging in with Workload Identity
  Federation (no keys). OpenTofu is applied by a person:

  ```bash
  asdf install
  cd tf && cp terraform.tfvars.example terraform.tfvars   # then fill it in
  tofu init -backend-config="bucket=phl-data-commons-tfstate"
  tofu plan -concise
  ```

  Turning on sign-in in a new project also needs, once, the IAP API and its service agent:
  `gcloud services enable iap.googleapis.com` and
  `gcloud beta services identity create --service=iap.googleapis.com`.

  After a change to a schedule, re-export `tf/schedules.auto.tfvars.json` from the code-server
  image (the CI check `check-dagster.yml` fails until it matches), then plan and apply.

## Credits

The Open Data Philly listings loaded here are ported from `tools/sources.json` in
[rcheetham/ODP-Portolan](https://github.com/rcheetham/ODP-Portolan), licensed under the
[Apache License 2.0](https://github.com/rcheetham/ODP-Portolan/blob/main/LICENSE). The
published layout, version scheme and change detection follow that project's design. The data
comes from the City of Philadelphia and other publishers under their own terms, linked from
each published table's source page.

## License

The code in this repository is licensed under the [Apache License 2.0](LICENSE). The data it publishes belongs to its publishers and is shared under their own terms.

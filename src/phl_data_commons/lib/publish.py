"""Publish a built file into the public layout, with history as dated snapshots and STAC metadata.

The layout follows the catalog this project ports (rcheetham/ODP-Portolan, Apache-2.0), with its
history kept as Hive-partitioned snapshots:

    <public>/<topic>/<id>/<id>.parquet          the current data; its URL never changes
    <public>/<topic>/<id>/snapshots/snapshot_date=<YYYY-MM-DD>/<id>.parquet
                                                 each extract that changed, kept as published
    <public>/<topic>/<id>/<id>.pmtiles          vector tiles of the current data
    <public>/<topic>/<id>/collection.json       STAC Collection: columns, snapshots, files

So a reader gets today's rows from one file, and the rows as of a past date with
read_parquet('.../snapshots/*/*.parquet', hive_partitioning = true) where snapshot_date = ...
The snapshot taken on a day is the current file as published that day; history starts at the
first capture. A second change on the same day replaces that day's snapshot.

An item published by year keeps one current file per year instead, as a Hive partition, and no snapshots:
a log partitioned by year is its own history.

    <public>/<topic>/<id>/year=<YYYY>/<id>.parquet

A year's file never shrinks: when a newly built year has fewer rows than the one published (or
none at all), publishing fails before it writes anything. See shrinkage().

A file whose rows hash the same as the current file's is not published again: the hash is
order-independent, so a source that returns the same rows in another order changes nothing. A
spatial file written in an older format (pdc:format on its asset) is rewritten once in place with
the same rows, and no snapshot is taken for it: its rows did not change.

The catalog follows the Portolan profile (https://github.com/portolan-sdi/portolan-spec, v0.3.0):
each collection also gets a README.md and an AGENTS.md, providers, links back to the source page,
and, when spatial, a thumbnail.png and a MapLibre style (styles/default.json) for its PMTiles.
Spatial files are GeoParquet 1.1 with a bbox covering column, so a reader can skip row groups by
extent.

The collection.json is the record of what is published, so publishing needs no other state.
Column descriptions come from dbt's YAML (through the Dagster asset metadata), the one place they
are written.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import shutil
import subprocess
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from .config import NULL_YEAR

STAC_VERSION = "1.1.0"
PORTOLAN = "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json"
WEB_MAP_LINKS = "https://stac-extensions.github.io/web-map-links/v1.3.0/schema.json"
EXTENSIONS = [
    "https://stac-extensions.github.io/table/v1.2.0/schema.json",
    "https://stac-extensions.github.io/file/v2.1.0/schema.json",
    "https://stac-extensions.github.io/version/v1.2.0/schema.json",
    PORTOLAN,
]
PARQUET = "application/vnd.apache.parquet"
PMTILES = "application/vnd.pmtiles"
STYLE = "application/vnd.mapbox.style+json"
MARKDOWN = "text/markdown"
# The format of a spatial file, recorded on its asset as pdc:format. A file published in another
# format is rewritten once, with the same rows.
GEOPARQUET = "geoparquet-1.1"
BBOX = "bbox"  # the covering column added to every spatial file
BBOX_DESCRIPTION = ("Added by Philly Data Commons: the bounding box of the row's geometry (xmin, ymin, xmax, ymax in "
                    "longitude and latitude), the GeoParquet 1.1 covering column readers use to skip row groups.")
# The extent STAC requires for a table with no geometry: the City of Philadelphia.
PHILADELPHIA_BBOX = [-75.2803, 39.8670, -74.9557, 40.1379]
COLOR = "#1f6feb"  # the default style's one color, also used for the thumbnail

# Who produced each publisher's data (the first part of a staging model's name, stg_<publisher>__).
PUBLISHERS = {
    "phila": {"name": "City of Philadelphia", "url": "https://www.phila.gov/"},
    "septa": {"name": "Southeastern Pennsylvania Transportation Authority (SEPTA)", "url": "https://www.septa.org/"},
    "indego": {"name": "Indego", "url": "https://www.rideindego.com/"},
    "share_food_program": {"name": "Share Food Program", "url": "https://www.sharefoodprogram.org/"},
    "sharing_excess": {"name": "Sharing Excess", "url": "https://www.sharingexcess.com/"},
}
# Who keeps this copy: the last provider of every collection.
HOST = {"name": "Philly Data Commons", "roles": ["processor", "host"],
        "url": "https://github.com/CodeForPhilly/phl-data-commons"}
PUBLIC_HTTPS = "https://storage.googleapis.com/data.phl.io"  # where the files are read, for README examples


@dataclass
class Item:
    """What to publish: one staging table, mart or history table, and the descriptions that go with it."""

    id: str
    title: str
    topic: str
    description: str
    columns: dict[str, str]  # column name -> description, from dbt (via Dagster metadata)
    source_page: str | None = None
    update_frequency: str | None = None
    spatial: bool = True
    yearly: bool = False
    # A yearly item: the fraction of a published year's rows a new build may lose (0: none).
    shrink_tolerance: float = 0.0
    # Keep each changed extract under snapshots/. None: yes, unless the item is yearly. A yearly item
    # is a log partitioned by year, its own history, and never keeps snapshots.
    snapshots: bool | None = None
    # Where the rows come from: source page -> publisher (a key of PUBLISHERS). A staging table has
    # its own page; a mart has the pages of the staging tables it is built from.
    sources: dict[str, str] = field(default_factory=dict)
    model: str | None = None  # the dbt model that builds it

    def __post_init__(self):
        if self.snapshots is None:
            self.snapshots = not self.yearly
        if self.yearly and self.snapshots:
            raise ValueError(f"{self.id}: a yearly item keeps no snapshots; its year files are its history")


@dataclass
class Result:
    changed: list[str] = field(default_factory=list)  # asset keys written this run ("" = current)
    unchanged: list[str] = field(default_factory=list)
    reformatted: list[str] = field(default_factory=list)  # same rows, rewritten in the current format
    # spatial, with no geometry in any row (nothing could be located, a geocoder down): not published
    # this run, and the file published before stays. GeoParquet's row-group statistics (the bbox
    # covering column) need some geometry, and DuckDB reads such a column back as plain BLOB.
    unlocated: list[str] = field(default_factory=list)
    version: str | None = None
    rows: int = 0
    null_geometries: int = 0
    pmtiles: str | None = None
    collection: str | None = None


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("install spatial")  # a no-op once DuckDB has cached the extension
    con.execute("load spatial")
    con.execute("set geometry_always_xy = true")  # GeoJSON and GDAL in longitude, latitude order
    return con


def content_hash(con, path: Path) -> str:
    """Order-independent hash of every row: the sum of the row hashes, and the row count."""
    total, n = con.execute(f"select coalesce(sum(hash(t)), 0)::varchar, count(*) from read_parquet('{path}') t").fetchone()
    return f"{total}:{n}"


def multihash(path: Path) -> str:
    """sha2-256 multihash, as STAC's file extension writes checksums."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return "1220" + h.hexdigest()


GEOMETRY_TYPES = {"POINT": "Point", "LINESTRING": "LineString", "POLYGON": "Polygon", "MULTIPOINT": "MultiPoint",
                  "MULTILINESTRING": "MultiLineString", "MULTIPOLYGON": "MultiPolygon",
                  "GEOMETRYCOLLECTION": "GeometryCollection"}


def geometry_types(con, path: Path) -> list[str]:
    """The GeoParquet names of the geometry types in a file ("Point", "MultiPolygon Z", ...)."""
    rows = con.execute(f"select distinct ST_GeometryType(geometry)::varchar, ST_HasZ(geometry) from read_parquet('{path}') "
                       "where geometry is not null").fetchall()
    return sorted(GEOMETRY_TYPES[t] + (" Z" if z else "") for t, z in rows)


def _write(con, src: Path, dst: Path, spatial: bool) -> None:
    """Copy rows to dst. A spatial table is Hilbert-sorted, so row groups carry spatial locality,
    and written as GeoParquet 1.1: the geometry as WKB, as before, plus a bbox covering column
    whose per-row-group min/max statistics let a reader skip row groups by extent. DuckDB writes
    GeoParquet 1.0 itself, so the geo metadata is written here instead."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(".parquet.tmp")
    if not spatial:
        con.execute(f"copy (select * from read_parquet('{src}')) to '{tmp}' (format parquet, compression zstd)")
        os.replace(tmp, dst)
        return
    names = [r[0] for r in con.execute(f"describe select * from read_parquet('{src}')").fetchall()]
    if BBOX in names:
        raise ValueError(f"{src}: a column is named {BBOX}, the name of the covering column publishing adds")
    x0, y0, x1, y1 = con.execute(f"select ST_XMin(e), ST_YMin(e), ST_XMax(e), ST_YMax(e) from "
                                 f"(select ST_Extent_Agg(geometry) e from read_parquet('{src}'))").fetchone()
    column = {"encoding": "WKB", "geometry_types": geometry_types(con, src),
              "covering": {"bbox": {c: [BBOX, c] for c in ("xmin", "ymin", "xmax", "ymax")}}}
    if x0 is not None:
        column["bbox"] = [x0, y0, x1, y1]
    geo = json.dumps({"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": column}})
    # Hilbert order within the table's own extent: without bounds ST_Hilbert orders by the raw bits of
    # the coordinates, which keeps little locality at the scale of one city. Empty geometries (which
    # bounded ST_Hilbert refuses) sort last with the null ones; their bbox fields are null.
    bounds = f", ST_Extent(ST_MakeEnvelope({x0}, {y0}, {x1}, {y1}))" if x0 is not None else ""
    con.execute(f"""
        copy (select * exclude (_order) replace (ST_AsWKB(geometry) as geometry),
                     struct_pack(xmin := ST_XMin(geometry), ymin := ST_YMin(geometry),
                                 xmax := ST_XMax(geometry), ymax := ST_YMax(geometry)) as {BBOX}
              from (select *, ST_Hilbert(if(ST_IsEmpty(geometry), null, geometry){bounds}) as _order
                    from read_parquet('{src}'))
              order by _order)
        to '{tmp}' (format parquet, compression zstd, geoparquet_version 'NONE',
                    kv_metadata {{geo: '{geo.replace("'", "''")}'}})""")
    os.replace(tmp, dst)


def _coords(geom: dict) -> list:
    """Every part of a GeoJSON geometry as (kind, list of rings or lines or points)."""
    t, c = geom["type"], geom.get("coordinates")
    if t == "GeometryCollection":
        return [p for g in geom["geometries"] for p in _coords(g)]
    return {"Point": [("point", [c])], "MultiPoint": [("point", c)], "LineString": [("line", [c])],
            "MultiLineString": [("line", c)], "Polygon": [("polygon", c)],
            "MultiPolygon": [("polygon", p) for p in c]}[t]


def _thumbnail(con, path: Path, dst: Path, size: int = 512) -> bool:
    """A PNG preview of the rows, drawn the way the default style draws them (one color: polygons
    filled and outlined, lines, points as dots), on white. Deterministic: same rows, same bytes.
    False, and no file, when no row has a geometry."""
    from PIL import Image, ImageDraw

    rows = con.execute(f"select ST_AsGeoJSON(geometry) from read_parquet('{path}') "
                       "where geometry is not null and not ST_IsEmpty(geometry)").fetchall()
    parts = [p for (g,) in rows for p in _coords(json.loads(g))]
    pts = [pt for kind, rings in parts for pt in (rings if kind == "point" else [p for r in rings for p in r])]
    if not pts:
        return False
    x0, x1 = min(p[0] for p in pts), max(p[0] for p in pts)
    y0, y1 = min(p[1] for p in pts), max(p[1] for p in pts)
    kx = math.cos(math.radians((y0 + y1) / 2))  # east-west degrees are shorter at this latitude
    pad = 8
    scale = (size - 2 * pad) / max((x1 - x0) * kx, y1 - y0, 1e-9)
    w, h = round((x1 - x0) * kx * scale) + 2 * pad, round((y1 - y0) * scale) + 2 * pad

    def px(pt):
        return (pad + (pt[0] - x0) * kx * scale, h - pad - (pt[1] - y0) * scale)

    rgb = tuple(int(COLOR[i:i + 2], 16) for i in (1, 3, 5))
    img = Image.new("RGB", (max(w, 1), max(h, 1)), "white")
    draw = ImageDraw.Draw(img, "RGBA")
    for kind, rings in parts:
        if kind == "polygon":
            draw.polygon([px(p) for p in rings[0]], fill=(*rgb, 64))
            for ring in rings:
                draw.line([px(p) for p in ring], fill=rgb, width=1)
        elif kind == "line":
            for line in rings:
                draw.line([px(p) for p in line], fill=rgb, width=1)
        else:
            for p in rings:
                x, y = px(p)
                draw.ellipse([x - 2, y - 2, x + 2, y + 2], fill=rgb)
    dst.parent.mkdir(parents=True, exist_ok=True)
    img.save(dst, format="PNG", optimize=True)
    return True


def _style(item: Item, types: list[str]) -> dict:
    """The default MapLibre GL style (v8) for the collection's PMTiles: one color, a layer per kind
    of geometry the file holds."""
    kinds = {t.split()[0].removeprefix("Multi") for t in types}
    src = {"source": "data", "source-layer": item.id}
    layers = []
    if "Polygon" in kinds:
        layers += [{"id": "fill", "type": "fill", **src, "filter": ["==", "$type", "Polygon"],
                    "paint": {"fill-color": COLOR, "fill-opacity": 0.25}},
                   {"id": "outline", "type": "line", **src, "filter": ["==", "$type", "Polygon"],
                    "paint": {"line-color": COLOR, "line-width": 1}}]
    if "LineString" in kinds:
        layers.append({"id": "line", "type": "line", **src, "filter": ["==", "$type", "LineString"],
                       "paint": {"line-color": COLOR, "line-width": 1.5}})
    if "Point" in kinds:
        layers.append({"id": "point", "type": "circle", **src, "filter": ["==", "$type", "Point"],
                       "paint": {"circle-color": COLOR, "circle-radius": 3}})
    return {"version": 8, "name": item.title,
            "sources": {"data": {"type": "vector", "url": f"../{item.id}.pmtiles"}}, "layers": layers}


def _pmtiles(con, src: Path, dst: Path, layer: str) -> str | None:
    """Vector tiles through tippecanoe; skipped (None) when tippecanoe is not installed."""
    exe = shutil.which("tippecanoe")
    if exe is None:
        return None
    with tempfile.TemporaryDirectory() as tmp:
        seq = Path(tmp) / f"{layer}.geojsonseq"
        con.execute(f"copy (select columns(lambda c: c != '{BBOX}') from read_parquet('{src}') where geometry is not null) "
                    f"to '{seq}' (format gdal, driver 'GeoJSONSeq')")
        out = Path(tmp) / f"{layer}.pmtiles"
        subprocess.run([exe, "-q", "-f", "-zg", "--drop-densest-as-needed", "--extend-zooms-if-still-dropping",
                        "-l", layer, "-o", str(out), str(seq)], check=True, capture_output=True)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(out, dst)
    return str(dst)


def _columns(path: Path) -> list[dict]:
    schema = pq.read_schema(path)
    geo = json.loads((schema.metadata or {}).get(b"geo", b"{}") or b"{}")
    return [{"name": f.name, "type": "geometry" if f.name in geo.get("columns", {}) else str(f.type)} for f in schema]


def _described(columns: list[dict], docs: dict[str, str]) -> list[dict]:
    """Columns with their descriptions from dbt (and the one for the covering column publishing adds)."""
    out = []
    for c in columns:
        col = {"name": c["name"], "type": c["type"]}
        text = docs.get(c["name"]) or (BBOX_DESCRIPTION if c["name"] == BBOX else None)
        if text:
            col["description"] = text
        out.append(col)
    return out


def _bbox(con, path: Path) -> list[float] | None:
    row = con.execute(f"select ST_XMin(e), ST_YMin(e), ST_XMax(e), ST_YMax(e) from "
                      f"(select ST_Extent_Agg(geometry) e from read_parquet('{path}'))").fetchone()
    return None if row[0] is None else [round(v, 7) for v in row]


def _union(boxes: list[list[float]]) -> list[float]:
    boxes = [b for b in boxes if b]
    if not boxes:
        return [-180.0, -90.0, 180.0, 90.0]
    return [min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)]


def _partitions(build: Path) -> dict[str, Path]:
    """year -> built file of that year, from dbt-duckdb's Hive output (year=<YYYY>/data_0.parquet)."""
    out = {}
    for d in sorted(build.glob("year=*")):
        year, built = d.name.split("=", 1)[1], next(d.glob("*.parquet"), None)
        if built:  # an earlier build's folder for a year this build lacks holds no file: the year is missing
            out[NULL_YEAR if year in ("NULL", "", NULL_YEAR) else year] = built
    return out


class PartitionShrank(Exception):
    """A newly built year has fewer rows than the year already published."""


def built_counts(build: Path) -> dict[str, int]:
    """year -> rows of each year a dbt-duckdb partitioned build holds (from the Parquet footers)."""
    return {year: pq.ParquetFile(path).metadata.num_rows for year, path in _partitions(build).items()}


def published_counts(doc: dict | None, item_id: str) -> dict[str, int]:
    """year -> rows of each year a yearly item's collection.json says is published."""
    prefix = f"{item_id}-"
    return {key[len(prefix):]: a.get("table:row_count", 0) for key, a in ((doc or {}).get("assets") or {}).items()
            if key.startswith(prefix) and "data" in a.get("roles", [])}


def shrinkage(published: dict[str, int], built: dict[str, int], tolerance: float = 0.0) -> dict[str, tuple[int, int]]:
    """The years a new build would shrink: year -> (rows published, rows built).

    A year partitioned log only grows: a closed past year keeps its rows or gains revised ones, the
    current year gains new ones. A year that is published but missing from the build, or built
    empty, counts as zero rows. tolerance is the fraction of a year's published rows the build may
    lose (0, the default, allows no loss at all)."""
    if not 0 <= tolerance < 1:
        raise ValueError(f"shrink tolerance must be at least 0 and below 1, not {tolerance}")
    out = {}
    for year, before in sorted(published.items()):
        after = built.get(year, 0)
        if after < before * (1 - tolerance):
            out[year] = (before, after)
    return out


def shrink_message(item_id: str, shrunk: dict[str, tuple[int, int]]) -> str:
    years = "; ".join(f"{y}: {b} published, {a} built" for y, (b, a) in shrunk.items())
    return f"{item_id}: a new build has fewer rows than the published year ({years}). Nothing was published."


def _file(path: Path) -> dict:
    return {"file:size": path.stat().st_size, "file:checksum": multihash(path)}


def _put_text(store, rel: str, text: str) -> bool:
    """Write a small text file only when its content changed. Returns whether it wrote."""
    if store.read_text(rel) == text:
        return False
    store.put_text(rel, text)
    return True


def _https(store) -> str:
    """The HTTPS address of the store's files, for the examples in README.md and AGENTS.md."""
    s = str(store)
    return "https://storage.googleapis.com/" + s.removeprefix("gs://") if s.startswith("gs://") else PUBLIC_HTTPS


def _asset_description(item: Item, key: str, a: dict) -> str:
    roles = a.get("roles", [])
    if "history" in roles:
        return f"The rows as published on {a.get('version')}, kept as history."
    if "data" in roles:
        part = key.removeprefix(f"{item.id}-") if key != item.id else ""
        which = "The rows with no date" if part == NULL_YEAR else f"The rows of {part}" if part else "The current rows"
        return f"{which}, replaced at the same address when the source changes."
    if "visual" in roles:
        return f"Vector tiles of the rows for maps, layer {item.id}; styles/default.json draws them."
    if "thumbnail" in roles:
        return "A preview image of the rows, drawn with the default style."
    if "style" in roles:
        return "The default MapLibre GL style for the vector tiles."
    return a.get("description") or a.get("title") or key


def _providers(item: Item) -> list[dict]:
    publishers = sorted(set(item.sources.values()))
    return [{**PUBLISHERS[p], "roles": ["producer", "licensor"]} for p in publishers] + [HOST]


def _links(item: Item, tiles: dict | None) -> list[dict]:
    catalog = {"href": "../../catalog.json", "type": "application/json", "title": "Philly Data Commons"}
    links = [{"rel": "root", **catalog}, {"rel": "parent", **catalog},
             {"rel": "describedby", "href": "./README.md", "type": MARKDOWN, "title": "README"},
             {"rel": "agents", "href": "./AGENTS.md", "type": MARKDOWN, "title": "Notes for agents"}]
    for page, publisher in sorted(item.sources.items()):
        name = PUBLISHERS[publisher]["name"]
        links += [{"rel": "via", "href": page, "type": "text/html", "title": f"Source page ({name})"},
                  {"rel": "license", "href": page, "type": "text/html", "title": f"Terms on the source page ({name})"}]
    if tiles:
        links.append({"rel": "pmtiles", "href": tiles["href"], "type": PMTILES, "title": tiles["title"],
                      "pmtiles:layers": [item.id]})
    return links


def _cell(text: str | None) -> str:
    return " ".join((text or "").split()).replace("|", "\\|")


def _readme(item: Item, doc: dict, https: str) -> str:
    """README.md of a collection: what it is, where it comes from, its terms, its files and columns,
    and how to read it. Everything in it comes from dbt's YAML and the collection.json."""
    names = [PUBLISHERS[p]["name"] for p in sorted(set(item.sources.values()))]
    pages = [f"- {page} ({PUBLISHERS[p]['name']})" for page, p in sorted(item.sources.items())]
    url = f"{https}/{item.topic}/{item.id}"
    gs = "gs://" + https.removeprefix("https://storage.googleapis.com/")
    out = [f"# {item.title}", "", item.description, "", "## Provenance", ""]
    if item.model and item.model.startswith("stg_"):
        out.append(f"Produced by {names[0]}, from its source page:")
    else:
        out.append(f"Built by Philly Data Commons with dbt (model `{item.model}`) from data produced by "
                   f"{' and '.join(names)}, from these source pages:")
    out += ["", *pages, ""]
    if item.model and item.model.startswith("stg_"):
        out += [(f"Philly Data Commons loads the rows from the source, cleans them with dbt (model `{item.model}`) "
                "and publishes this copy."), ""]
    if item.update_frequency:
        out += [f"Update frequency: {item.update_frequency}.", ""]
    out += [f"Hosted by Philly Data Commons: {HOST['url']}", "",
            "## License", "",
            (f"The data is shared under the terms {'its producer sets' if len(names) == 1 else 'its producers set'} "
            f"on {'the source page' if len(pages) == 1 else 'each source page'} above. No SPDX identifier fits, so the "
            "collection's `license` is `other`, with a `license` link to "
            f"{'that page' if len(pages) == 1 else 'each page'}."), "",
            "## Files", ""]
    history = [a for a in doc["assets"].values() if "history" in a.get("roles", [])]
    for a in doc["assets"].values():
        if "history" not in a.get("roles", []):
            out.append(f"- `{a['href'].removeprefix('./')}`: {a['description']}")
    if history:
        out.append(f"- `snapshots/snapshot_date=<YYYY-MM-DD>/{item.id}.parquet`: each extract whose rows changed, "
                   f"as published that day ({len(history)} so far)")
    out += ["- `collection.json`: the STAC metadata (columns, files, checksums)", "",
            "## Columns", "", "| Column | Type | Description |", "| --- | --- | --- |"]
    out += [f"| `{c['name']}` | {_cell(c['type'])} | {_cell(c.get('description'))} |" for c in doc["table:columns"]]
    out += ["", "## Read it", "", "With DuckDB (the `httpfs` extension; `spatial` for the geometry):", "", "```sql"]
    if item.yearly:
        out.append(f"select * from read_parquet('{gs}/{item.topic}/{item.id}/*/*.parquet', hive_partitioning = true);")
    else:
        out.append(f"select * from '{url}/{item.id}.parquet';")
    if history:
        out += ["", "-- every published extract, with the date it was published",
                (f"select * from read_parquet('{gs}/{item.topic}/{item.id}/snapshots/*/*.parquet', "
                "hive_partitioning = true);")]
    out += ["```", ""]
    return "\n".join(out)


def _agents(item: Item, doc: dict, https: str) -> str:
    """AGENTS.md of a collection: the facts an agent needs to read the files well."""
    url = f"{https}/{item.topic}/{item.id}"
    files = f"`{url}/year=<YYYY>/{item.id}.parquet`, one per year" if item.yearly else f"`{url}/{item.id}.parquet`"
    out = [f"# {item.title}: notes for agents", "",
           f"- The rows: {files}. Public, read by HTTP range requests from any origin; no API and no key.",
           ("- `collection.json` here is the STAC record: `table:columns` describes every column, and each asset "
           "has its row count, size and checksum. README.md says what the table is and where it comes from.")]
    if item.spatial:
        nulls = sum(a.get("pdc:null_geometries", 0) for a in doc["assets"].values() if "data" in a.get("roles", []))
        out += [("- `geometry` is WKB in WGS 84 longitude and latitude (OGC:CRS84), GeoParquet 1.1. Rows are in "
                "Hilbert order, and `bbox` (xmin, ymin, xmax, ymax) holds each row's bounds: filter on `bbox` "
                "first and a reader skips the row groups outside the area. `bbox` is added by this project; the "
                "source has no such field."),
                f"- Rows whose geometry is null: {nulls}."]
    else:
        out.append("- The table has no geometry column.")
    if item.yearly:
        out.append(f"- A year's file is replaced only by one with at least as many rows. Read every year with "
                   f"`read_parquet('<base>/{item.topic}/{item.id}/*/*.parquet', hive_partitioning = true)`, where "
                   "`<base>` is a `gs://` URL (DuckDB lists the public bucket anonymously).")
    elif item.snapshots:
        out.append("- History: `snapshots/snapshot_date=<YYYY-MM-DD>/` keeps each extract whose rows changed. For the "
                   "rows as of a day, take the latest `snapshot_date` on or before it. History starts at the first "
                   "extract this project captured.")
    if item.update_frequency:
        out.append(f"- Update frequency: {item.update_frequency}. `updated` in "
                   "collection.json is when this copy last changed; each asset's `version` is the date its rows "
                   "were published.")
    out += [f"- The dbt docs page, `{https}/docs/index.html`, has the SQL and lineage of the model `{item.model}`.", ""]
    return "\n".join(out)


def publish(item: Item, build: Path, store, now: datetime | None = None) -> Result:
    """Publish one built file (or one dbt-duckdb partitioned folder, for a yearly item) into a
    store (store.LocalStore or store.GcsStore). New files are written on local disk, then put."""
    now = now or datetime.now(UTC)
    stamp = now.isoformat(timespec="seconds").replace("+00:00", "Z")
    folder = f"{item.topic}/{item.id}"
    coll_rel = f"{folder}/collection.json"
    text = store.read_text(coll_rel)
    doc = json.loads(text) if text else None
    assets = dict((doc or {}).get("assets", {}))
    version = now.date().isoformat()
    if item.yearly:  # before anything is written: a year that would shrink stops the whole publish
        shrunk = shrinkage(published_counts(doc, item.id), built_counts(build), item.shrink_tolerance)
        if shrunk:
            raise PartitionShrank(shrink_message(item.id, shrunk))
    con = connect()
    res = Result()
    work = Path(tempfile.mkdtemp(prefix=f"publish-{item.id}-"))
    sample = None
    fmt = GEOPARQUET if item.spatial else None

    try:
        parts = _partitions(build) if item.yearly else {"": build}
        for part, src in parts.items():
            key = f"{item.id}-{part}" if part else item.id
            current_rel = f"year={part}/{item.id}.parquet" if part else f"{item.id}.parquet"
            if item.spatial and not con.execute(f"select count(geometry) from read_parquet('{src}')").fetchone()[0]:
                res.unlocated.append(part)
                continue
            h = content_hash(con, src)
            cur = assets.get(key)
            same_rows = bool(cur) and cur.get("pdc:content_hash") == h
            if same_rows and cur.get("pdc:format") == fmt:
                res.unchanged.append(part)
                store.fix_cache_control(f"{folder}/{current_rel}")  # published before no-cache was set
                continue
            dst = work / current_rel
            _write(con, src, dst, item.spatial)
            rows = con.execute(f"select count(*) from read_parquet('{dst}')").fetchone()[0]
            meta = {
                "href": f"./{current_rel}", "type": PARQUET, "roles": ["data"],
                "title": item.title + (f", {part}" if part and part != NULL_YEAR else ", rows with no date" if part else ""),
                # a file rewritten in the current format keeps the date its rows were published
                "version": cur.get("version", version) if same_rows else version, "created": stamp,
                "table:row_count": rows, "pdc:content_hash": h, **_file(dst),
            }
            if fmt:
                meta["pdc:format"] = fmt
            if item.spatial:
                meta["pdc:bbox"] = _bbox(con, dst)
                meta["pdc:null_geometries"] = con.execute(
                    f"select count(*) from read_parquet('{dst}') where geometry is null").fetchone()[0]
            store.put_file(dst, f"{folder}/{current_rel}")
            assets[key] = meta
            if same_rows:  # the same rows in the current format: not a change, so no snapshot
                res.reformatted.append(part)
            else:
                if item.snapshots:
                    snap_rel = f"snapshots/snapshot_date={version}/{item.id}.parquet"
                    store.put_file(dst, f"{folder}/{snap_rel}")
                    assets[f"snapshot-{version}"] = {**meta, "href": f"./{snap_rel}", "roles": ["history"],
                                                    "title": f"{item.title}, as published {version}"}
                res.changed.append(part)
            sample = dst

        data = [a for a in assets.values() if "data" in a.get("roles", [])]
        if not data:  # never published, and nothing to publish yet
            return res
        res.rows = sum(a.get("table:row_count", 0) for a in data)
        res.null_geometries = sum(a.get("pdc:null_geometries", 0) for a in data)

        # Tiles, style and thumbnail are drawn from the built rows (no bbox) of the current file, or
        # of the newest year that exists for a yearly item, whichever year this run wrote.
        years = sorted(p for p in parts if p != NULL_YEAR)
        newest = years[-1] if item.yearly and years else ""
        drawn = parts[newest] if newest or not item.yearly else None
        if newest in res.unlocated:  # nothing to draw: tiles, style and thumbnail stay as published
            drawn = None
        if (res.changed or res.reformatted) and item.spatial and drawn:
            tiles = _pmtiles(con, drawn, work / f"{item.id}.pmtiles", item.id)
            if tiles:
                store.put_file(Path(tiles), f"{folder}/{item.id}.pmtiles")
                res.pmtiles = f"{store}/{folder}/{item.id}.pmtiles"
                assets[f"{item.id}-tiles"] = {"href": f"./{item.id}.pmtiles", "type": PMTILES, "roles": ["visual"],
                                              "title": "Vector tiles" + (f" ({newest})" if newest else ""),
                                              **_file(Path(tiles))}
                style = work / "styles" / "default.json"
                style.parent.mkdir(parents=True, exist_ok=True)
                style.write_text(json.dumps(_style(item, geometry_types(con, drawn)), indent=2) + "\n")
                store.put_file(style, f"{folder}/styles/default.json")
                assets["style"] = {"href": "./styles/default.json", "type": STYLE, "roles": ["style"],
                                   "title": "Default style", **_file(style)}
            thumb = work / "thumbnail.png"
            if _thumbnail(con, drawn, thumb):
                store.put_file(thumb, f"{folder}/thumbnail.png")
                assets["thumbnail"] = {"href": "./thumbnail.png", "type": "image/png", "roles": ["thumbnail"],
                                       "title": "Preview" + (f" ({newest})" if newest else ""), **_file(thumb)}

        tiles = assets.get(f"{item.id}-tiles")
        if tiles:
            tiles["roles"] = ["visual"]  # "tiles" before the Portolan profile
            if res.pmtiles is None:  # tiles kept from an earlier publish
                store.fix_cache_control(f"{folder}/{item.id}.pmtiles")
        for key, a in assets.items():
            a["description"] = _asset_description(item, key, a)

        res.version = version if res.changed else None
        columns = _columns(sample) if sample else (doc or {}).get("table:columns", [])
        collection = {
            "type": "Collection",
            "stac_version": STAC_VERSION,
            "stac_extensions": EXTENSIONS + ([WEB_MAP_LINKS] if tiles else []),
            "id": item.id,
            "title": item.title,
            "description": item.description,
            "license": "other",
            "keywords": [item.topic],
            "providers": _providers(item),
            "extent": {
                "spatial": {"bbox": [_union([a.get("pdc:bbox") for a in data]) if item.spatial else PHILADELPHIA_BBOX]},
                "temporal": {"interval": [[None, None]]},
            },
            "version": version if res.changed else (doc or {}).get("version", version),
            "updated": (doc or {}).get("updated", stamp),
            "table:row_count": res.rows,
            "table:columns": _described(columns, item.columns),
            "pdc:update_frequency": item.update_frequency,
            "links": _links(item, tiles),
            "assets": dict(sorted(assets.items())),
        }
        if item.spatial:
            collection["table:primary_geometry"] = "geometry"
        out = json.dumps(collection, indent=2) + "\n"
        if res.changed or res.reformatted or out != text:  # updated: when this copy last changed
            collection["updated"] = stamp
            out = json.dumps(collection, indent=2) + "\n"
        https = _https(store)
        _put_text(store, f"{folder}/README.md", _readme(item, collection, https))
        _put_text(store, f"{folder}/AGENTS.md", _agents(item, collection, https))
        if out != text:
            store.put_text(coll_rel, out)  # last: the pointer to the rest
    finally:
        shutil.rmtree(work, ignore_errors=True)
    res.collection = f"{store}/{coll_rel}"
    return res


def write_catalog(store, title: str = "Philly Data Commons") -> str:
    """The root STAC Catalog: a child link to every <topic>/<id>/collection.json in the store, a
    describedby link to the dbt docs page (docs/index.html, written after the catalog in the same
    run), and its README.md and AGENTS.md. Each is written only when it changed."""
    children = [c for c in store.list(suffix="/collection.json") if c.count("/") == 2]
    docs = {c: json.loads(store.read_text(c)) for c in children}
    https = _https(store)
    updated = max((d["updated"] for d in docs.values() if d.get("updated")), default=None)
    cat = {
        "type": "Catalog", "stac_version": STAC_VERSION, "stac_extensions": [PORTOLAN], "id": "phl-data-commons",
        "title": title,
        "description": "Philadelphia civic datasets as GeoParquet and PMTiles, versioned, with column descriptions.",
        **({"updated": updated} if updated else {}),
        "links": [{"rel": "root", "href": "./catalog.json", "type": "application/json", "title": title},
                  {"rel": "describedby", "href": "./README.md", "type": MARKDOWN, "title": "README"},
                  {"rel": "agents", "href": "./AGENTS.md", "type": MARKDOWN, "title": "Notes for agents"},
                  {"rel": "describedby", "href": "./docs/index.html", "type": "text/html",
                   "title": "dbt docs: every table, its columns and types, its SQL, and lineage"}]
        + [{"rel": "child", "href": f"./{c}", "type": "application/json", "title": d.get("title")}
           for c, d in docs.items()],
    }
    topics: dict[str, list[str]] = {}
    for c, d in docs.items():
        topics.setdefault(c.split("/")[0], []).append(f"- [{d.get('title')}](./{c.rsplit('/', 1)[0]}/README.md)")
    producers = sorted({p["name"] for d in docs.values() for p in d.get("providers", []) if "producer" in p["roles"]})
    readme = [f"# {title}", "", cat["description"], "",
              "## Provenance", "",
              (f"Copies of data produced by {', '.join(producers)}, and tables built from those copies. Each "
              "collection's README.md names its producer and links its source page."), "",
              f"Hosted by Philly Data Commons: {HOST['url']}", "",
              "## License", "",
              ("The data belongs to its producers and is shared under their terms, linked from each collection "
              "(`license: other`, with a `license` link to the source page)."), "",
              "## Collections", ""]
    for topic, lines in sorted(topics.items()):
        readme += [f"### {topic}", "", *lines, ""]
    readme += ["## Read the data", "",
               (f"Every file is public at {https}/ and answers HTTP range requests. The dbt docs page, "
               f"{https}/docs/index.html, describes every table, its columns, its SQL and its lineage."), "",
               "```sql", f"select * from '{https}/<topic>/<id>/<id>.parquet';", "```", ""]
    agents = [f"# {title}: notes for agents", "",
              ("- Start at `catalog.json` (STAC 1.1, Portolan profile v0.3.0). Each `child` link is a collection's "
              "`collection.json`; each collection folder has its own README.md and AGENTS.md."),
              (f"- Every file is public at `{https}/`: read Parquet and PMTiles by HTTP range requests, from any "
              "origin, with no key. Every link in the catalog is relative."),
              ("- Spatial tables are GeoParquet 1.1: WKB `geometry` in OGC:CRS84, Hilbert-ordered, with a `bbox` "
              "covering column to filter on first. Tables without geometry are plain Parquet."),
              ("- `snapshots/snapshot_date=<YYYY-MM-DD>/` folders keep each extract whose rows changed; a table "
              "published by year has `year=<YYYY>/` folders instead."),
              "- Column descriptions: `table:columns` in each collection.json. SQL and lineage: `docs/index.html`.",
              ""]
    _put_text(store, "README.md", "\n".join(readme))
    _put_text(store, "AGENTS.md", "\n".join(agents))
    _put_text(store, "catalog.json", json.dumps(cat, indent=2) + "\n")
    return f"{store}/catalog.json"

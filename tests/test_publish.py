import gzip
import json
import shutil
import struct
from datetime import UTC, datetime

import pyarrow.parquet as pq
import pytest

from phl_data_commons.lib import publish
from phl_data_commons.lib.store import LocalStore


def build(con, path, rows):
    """A small GeoParquet file, as dbt-duckdb writes one."""
    values = ", ".join(f"({i}, '{name}', ST_Point({x}, 39.95))" for i, name, x in rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"copy (select * from (values {values}) t(id, name, geometry)) to '{path}' (format parquet)")


def item(**kw):
    return publish.Item(id="stops", title="Stops", topic="transportation", description="Some stops.",
                        columns={"id": "Stop id.", "name": "Stop name.", "geometry": "Where it is."},
                        source_page="https://example.org/stops", update_frequency="daily",
                        sources={"https://example.org/stops": "septa"}, model="stg_septa__stops", **kw)


DAY1 = datetime(2026, 12, 1, 4, 0, tzinfo=UTC)
DAY2 = datetime(2026, 12, 2, 4, 0, tzinfo=UTC)


def test_first_publish_writes_current_file_and_stac(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)  # no tippecanoe: tiles are skipped
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    res = publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    folder = tmp_path / "public" / "transportation" / "stops"
    assert (folder / "stops.parquet").exists() and res.version == "2026-12-01"
    assert res.pmtiles is None and res.rows == 2 and res.null_geometries == 0
    doc = json.loads((folder / "collection.json").read_text())
    assert doc["description"] == "Some stops." and doc["table:row_count"] == 2
    cols = {c["name"]: c for c in doc["table:columns"]}
    assert cols["name"]["description"] == "Stop name." and cols["geometry"]["type"] == "geometry"
    assert doc["assets"]["stops"]["file:checksum"].startswith("1220")
    assert doc["extent"]["spatial"]["bbox"][0] == [-75.16, 39.95, -75.15, 39.95]


def test_same_rows_in_another_order_publish_nothing(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    build(con, src, [(2, "b", -75.15), (1, "a", -75.16)])
    res = publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY2)
    assert res.changed == [] and res.version is None
    snaps = tmp_path / "public" / "transportation" / "stops" / "snapshots"
    assert [p.name for p in snaps.iterdir()] == ["snapshot_date=2026-12-01"]


def test_each_change_is_a_dated_snapshot_beside_the_current_file(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    build(con, src, [(1, "a", -75.16), (3, "c", -75.14)])
    res = publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY2)
    folder = tmp_path / "public" / "transportation" / "stops"
    assert res.version == "2026-12-02"
    rows = con.execute(f"select snapshot_date::varchar, count(*) from read_parquet('{folder}/snapshots/*/*.parquet', "
                       "hive_partitioning = true) group by 1 order by 1").fetchall()
    assert rows == [("2026-12-01", 1), ("2026-12-02", 2)]
    assert con.execute(f"select count(*) from '{folder}/stops.parquet'").fetchone()[0] == 2
    doc = json.loads((folder / "collection.json").read_text())
    assert doc["assets"]["snapshot-2026-12-01"]["roles"] == ["history"]
    assert doc["assets"]["snapshot-2026-12-01"]["href"] == "./snapshots/snapshot_date=2026-12-01/stops.parquet"
    assert doc["assets"]["stops"]["version"] == "2026-12-02" and doc["version"] == "2026-12-02"
    # a second change on the same day replaces that day's snapshot
    build(con, src, [(4, "d", -75.13)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY2)
    assert con.execute(f"select count(*) from '{folder}/snapshots/snapshot_date=2026-12-02/stops.parquet'").fetchone()[0] == 1


def test_yearly_publishes_only_the_years_that_changed_and_keeps_no_snapshots(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    b = tmp_path / "build" / "stg_stops"
    build(con, b / "year=2024" / "data_0.parquet", [(1, "a", -75.16)])
    build(con, b / "year=2025" / "data_0.parquet", [(2, "b", -75.15)])
    publish.publish(item(yearly=True), b, LocalStore(tmp_path / "public"), now=DAY1)
    build(con, b / "year=2025" / "data_0.parquet", [(2, "b", -75.15), (5, "e", -75.12)])
    res = publish.publish(item(yearly=True), b, LocalStore(tmp_path / "public"), now=DAY2)
    folder = tmp_path / "public" / "transportation" / "stops"
    assert res.changed == ["2025"] and res.unchanged == ["2024"]
    assert (folder / "year=2024" / "stops.parquet").exists()
    assert not (folder / "snapshots").exists()
    assert res.rows == 3


def test_a_yearly_item_cannot_ask_for_snapshots():
    assert item(yearly=True).snapshots is False and item().snapshots is True
    with pytest.raises(ValueError, match="no snapshots"):
        item(yearly=True, snapshots=True)


def test_catalog_links_every_collection(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    publish.write_catalog(LocalStore(tmp_path / "public"))
    cat = json.loads((tmp_path / "public" / "catalog.json").read_text())
    assert [link["href"] for link in cat["links"] if link["rel"] == "child"] == ["./transportation/stops/collection.json"]
    docs = [(link["href"], link["type"]) for link in cat["links"] if link["rel"] == "describedby"]
    assert docs == [("./README.md", "text/markdown"), ("./docs/index.html", "text/html")]
    assert cat["stac_extensions"] == [publish.PORTOLAN] and cat["updated"] == "2026-12-01T04:00:00Z"
    readme = (tmp_path / "public" / "README.md").read_text()
    assert readme.startswith("# Philly Data Commons") and "[Stops](./transportation/stops/README.md)" in readme
    assert (tmp_path / "public" / "AGENTS.md").exists()


def test_spatial_files_are_geoparquet_1_1_with_a_bbox_covering(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    out = tmp_path / "public" / "transportation" / "stops" / "stops.parquet"
    geo = json.loads(pq.read_schema(out).metadata[b"geo"])
    assert geo["version"] == "1.1.0" and geo["columns"]["geometry"]["geometry_types"] == ["Point"]
    assert geo["columns"]["geometry"]["covering"]["bbox"]["xmin"] == ["bbox", "xmin"]
    assert pq.read_schema(out).field("geometry").type == "binary"  # plain WKB, as before
    # every source column keeps its name and values; bbox is added after them
    assert [r[0] for r in con.execute(f"describe select * from '{out}'").fetchall()] == ["id", "name", "geometry", "bbox"]
    assert sorted(con.execute(f"select id, name, ST_AsText(geometry), bbox.xmin from '{out}'").fetchall()) == [
        (1, "a", "POINT (-75.16 39.95)", -75.16), (2, "b", "POINT (-75.15 39.95)", -75.15)]
    stats = pq.ParquetFile(out).metadata.row_group(0).column(3).statistics
    assert stats.has_min_max and stats.min == -75.16


def test_a_file_in_the_old_format_is_rewritten_once_without_a_snapshot(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16)])
    store = LocalStore(tmp_path / "public")
    publish.publish(item(), src, store, now=DAY1)
    folder = tmp_path / "public" / "transportation" / "stops"
    doc = json.loads((folder / "collection.json").read_text())
    del doc["assets"]["stops"]["pdc:format"]  # as published before GeoParquet 1.1
    (folder / "collection.json").write_text(json.dumps(doc))
    res = publish.publish(item(), src, store, now=DAY2)
    assert res.changed == [] and res.reformatted == [""] and res.version is None
    doc = json.loads((folder / "collection.json").read_text())
    assert doc["assets"]["stops"]["pdc:format"] == publish.GEOPARQUET
    assert doc["assets"]["stops"]["version"] == "2026-12-01" and doc["version"] == "2026-12-01"
    assert [p.name for p in (folder / "snapshots").iterdir()] == ["snapshot_date=2026-12-01"]
    res = publish.publish(item(), src, store, now=DAY2)  # and only once
    assert res.reformatted == [] and res.unchanged == [""]


def test_collection_has_the_portolan_metadata_and_files(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    folder = tmp_path / "public" / "transportation" / "stops"
    doc = json.loads((folder / "collection.json").read_text())
    assert publish.PORTOLAN in doc["stac_extensions"]
    assert [p["name"] for p in doc["providers"]] == [publish.PUBLISHERS["septa"]["name"], "Philly Data Commons"]
    assert doc["providers"][-1]["roles"][-1] == "host"
    rels = {link["rel"]: link["href"] for link in doc["links"]}
    assert rels["via"] == rels["license"] == "https://example.org/stops"
    assert rels["root"] == rels["parent"] == "../../catalog.json"
    assert rels["describedby"] == "./README.md" and rels["agents"] == "./AGENTS.md"
    assert doc["assets"]["thumbnail"]["type"] == "image/png" and (folder / "thumbnail.png").stat().st_size > 0
    assert all(a.get("description") for a in doc["assets"].values())
    readme = (folder / "README.md").read_text()
    assert readme.startswith("# Stops\n") and "## License" in readme and "## Provenance" in readme
    assert "| `name` | string | Stop name. |" in readme
    # a second run with the same rows writes nothing: same collection, same README, same thumbnail
    before = {p: p.read_bytes() for p in folder.rglob("*") if p.is_file()}
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY2)
    assert {p: p.read_bytes() for p in folder.rglob("*") if p.is_file()} == before


def test_null_and_empty_geometries_are_published_as_they_are(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    src.parent.mkdir()
    con.execute(f"copy (select * from (values (1, 'a', ST_Point(-75.16, 39.95)), (2, 'b', ST_GeomFromText('POINT EMPTY')), "
                f"(3, 'c', null::geometry)) t(id, name, geometry)) to '{src}' (format parquet)")
    res = publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    out = tmp_path / "public" / "transportation" / "stops" / "stops.parquet"
    assert res.rows == 3 and res.null_geometries == 1
    assert con.execute(f"select id, ST_AsText(geometry), bbox.xmin from '{out}' order by id").fetchall() == [
        (1, "POINT (-75.16 39.95)", -75.16), (2, "POINT EMPTY", None), (3, None, None)]


def tile_fields(path) -> dict[str, list[str]]:
    """layer -> its feature property names, from a PMTiles v3 file's metadata (vector_layers)."""
    data = path.read_bytes()
    offset, length = struct.unpack_from("<QQ", data, 24)
    meta = data[offset:offset + length]
    meta = json.loads(gzip.decompress(meta) if data[97] == 2 else meta)
    return {layer["id"]: sorted(layer["fields"]) for layer in meta["vector_layers"]}


@pytest.mark.skipif(shutil.which("tippecanoe") is None, reason="tippecanoe is not installed")
def test_tiles_carry_the_tables_columns_and_not_bbox(tmp_path):
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    assert tile_fields(tmp_path / "public" / "transportation" / "stops" / "stops.pmtiles") == {"stops": ["id", "name"]}


@pytest.mark.skipif(shutil.which("tippecanoe") is None, reason="tippecanoe is not installed")
def test_yearly_tiles_and_thumbnail_show_the_newest_year_even_when_an_older_one_changed(tmp_path):
    con = publish.connect()
    b = tmp_path / "build" / "stg_stops"
    build(con, b / "year=2024" / "data_0.parquet", [(1, "a", -75.16), (4, "d", -75.13)])
    build(con, b / "year=2025" / "data_0.parquet", [(2, "b", -75.15), (5, "e", -75.12)])
    publish.publish(item(yearly=True), b, LocalStore(tmp_path / "public"), now=DAY1)
    build(con, b / "year=2024" / "data_0.parquet", [(1, "a", -75.16), (4, "d", -75.13), (3, "c", -75.14)])  # late
    res = publish.publish(item(yearly=True), b, LocalStore(tmp_path / "public"), now=DAY2)
    assert res.changed == ["2024"]
    doc = json.loads((tmp_path / "public" / "transportation" / "stops" / "collection.json").read_text())
    assert doc["assets"]["stops-tiles"]["title"] == "Vector tiles (2025)"
    assert doc["assets"]["thumbnail"]["title"] == "Preview (2025)"


def test_style_and_thumbnail_are_deterministic(tmp_path):
    con = publish.connect()
    src = tmp_path / "stops.parquet"
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    assert publish._thumbnail(con, src, tmp_path / "a.png") and publish._thumbnail(con, src, tmp_path / "b.png")
    assert (tmp_path / "a.png").read_bytes() == (tmp_path / "b.png").read_bytes()
    style = publish._style(item(), ["Point"])
    assert style["version"] == 8 and style["sources"]["data"]["url"] == "../stops.pmtiles"
    assert [layer["type"] for layer in style["layers"]] == ["circle"]


def test_a_day_with_no_geometry_in_any_row_publishes_nothing_and_keeps_the_last_file(tmp_path, monkeypatch):
    """A geocoder down on the first day leaves every geometry null: there is nothing to publish yet,
    and on a later day the file published before stays, without failing the run."""
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    src.parent.mkdir(parents=True)
    unlocated = (f"copy (select i as id, 'x' as name, ST_Point(cast(null as double), cast(null as double)) as geometry "
                 f"from range(3) t(i)) to '{src}' (format parquet)")
    con.execute(unlocated)
    store = LocalStore(tmp_path / "public")
    res = publish.publish(item(), src, store, now=DAY1)
    assert res.unlocated == [""] and res.changed == [] and res.collection is None
    assert not (tmp_path / "public" / "transportation" / "stops").exists()
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    publish.publish(item(), src, store, now=DAY1)
    con.execute(unlocated)
    res = publish.publish(item(), src, store, now=DAY2)
    assert res.unlocated == [""] and res.changed == [] and res.rows == 2
    doc = json.loads((tmp_path / "public" / "transportation" / "stops" / "collection.json").read_text())
    assert doc["version"] == "2026-12-01" and doc["assets"]["stops"]["table:row_count"] == 2


def test_rows_without_a_geometry_publish_beside_located_ones(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    src.parent.mkdir(parents=True)
    con.execute(f"copy (select i as id, 'x' as name, case when i > 0 then ST_Point(-75.16 + i * 0.01, 39.95) end "
                f"as geometry from range(3) t(i)) to '{src}' (format parquet)")
    res = publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    assert res.changed == [""] and res.rows == 3 and res.null_geometries == 1
    out = tmp_path / "public" / "transportation" / "stops" / "stops.parquet"
    assert json.loads(pq.read_schema(out).metadata[b"geo"])["version"] == "1.1.0"


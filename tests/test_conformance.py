"""A published catalog conforms to the Portolan profile (rashid) and to STAC (stac-validator).

Publishes a small catalog of each kind this project has (points with snapshots, polygons by year, a
table with no geometry, points of which some are null, and a day when none could be located), then
runs both validators on it as a reader would. PMTiles, and with them
the style and the rel:pmtiles link, are checked when tippecanoe is installed (CI installs it).
"""

import json
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from phl_data_commons.lib import publish
from phl_data_commons.lib.store import LocalStore

FIXTURES = Path(__file__).parent / "fixtures"
DAY1 = datetime(2026, 12, 1, 4, 0, tzinfo=UTC)
DAY2 = datetime(2026, 12, 2, 4, 0, tzinfo=UTC)


def catalog(root: Path) -> Path:
    con = publish.connect()
    build = root / "build"
    for year in (2024, 2025):
        out = build / "stg_phila__areas" / f"year={year}" / "data_0.parquet"
        out.parent.mkdir(parents=True)
        con.execute(f"copy (select i as id, ST_Buffer(ST_Point(-75.2 + (i % 15) * 0.02, 39.9 + (i // 15) * 0.02), 0.005) "
                    f"as geometry from range({year - 2000} * 10) t(i)) to '{out}' (format parquet)")
    con.execute(f"copy (select i as id, 'stop ' || i as name, ST_Point(-75.2 + (i % 20) * 0.01, 39.9 + (i // 20) * 0.01) "
                f"as geometry from range(400) t(i)) to '{build}/stops.parquet' (format parquet)")
    con.execute(f"copy (select i as district, i * 2.5 as value from range(10) t(i)) to '{build}/counts.parquet' (format parquet)")
    # events located by a geocoder: some rows not located, then a day when the geocoder was down
    con.execute(f"copy (select i as id, timestamptz '2026-12-01 17:00:00+00' + i * interval 1 day as start_at, "
                f"case when i % 3 > 0 then ST_Point(-75.2 + i * 0.001, 39.95) end as geometry from range(30) t(i)) "
                f"to '{build}/events.parquet' (format parquet)")
    con.execute(f"copy (select i as id, timestamptz '2026-12-01 17:00:00+00' + i * interval 1 day as start_at, "
                f"ST_Point(cast(null as double), cast(null as double)) as geometry from range(30) t(i)) "
                f"to '{build}/events_unlocated.parquet' (format parquet)")
    store = LocalStore(root / "public")
    page = "https://opendataphilly.org/datasets/example/"
    common = {"description": "Test rows.", "update_frequency": "daily", "sources": {page: "phila"}}
    stops = publish.Item(id="stops", title="Stops", topic="transportation", model="stg_septa__stops",
                         columns={"id": "Id.", "name": "Name.", "geometry": "Where."},
                         **{**common, "sources": {page: "septa"}})
    events = publish.Item(id="events", title="Events", topic="health_human_services", model="stg_sharing_excess__events",
                          columns={"id": "Id.", "start_at": "When.", "geometry": "Where, when located."},
                          **{**common, "sources": {page: "sharing_excess"}})
    for now in (DAY1, DAY2):  # the second run publishes nothing new, and must stay conformant
        publish.publish(stops, build / "stops.parquet", store, now=now)
        publish.publish(publish.Item(id="areas", title="Areas", topic="boundaries", model="stg_phila__areas",
                                     columns={"id": "Id.", "geometry": "Shape.", "year": "Year."}, yearly=True, **common),
                        build / "stg_phila__areas", store, now=now)
        publish.publish(publish.Item(id="counts", title="Counts", topic="indicators", model="counts", spatial=False,
                                     columns={"district": "District.", "value": "Value."}, **common),
                        build / "counts.parquet", store, now=now)
        publish.publish(events, build / ("events.parquet" if now == DAY1 else "events_unlocated.parquet"), store,
                        now=now)
        publish.write_catalog(store)
    return root / "public"


def test_rashid_finds_no_error_and_no_warning(tmp_path):
    """rashid, with the Portolan schema pass and every data check on the local files."""
    root = catalog(tmp_path)
    run = subprocess.run([shutil.which("rashid"), "check", "--json", "--schema", "--data-scope", "local", str(root)],
                         check=False, capture_output=True, text=True)
    report = json.loads(run.stdout)
    findings = [f"{f['severity']} {f['rule_id']} {f['path']}: {f['message']}" for f in report["findings"]
                if f["severity"] in ("error", "warning")]
    assert findings == [] and report["passed"], "\n".join(findings) or run.stderr


def test_stac_validator_passes_every_object(tmp_path):
    """stac-validator, recursively, with every extension schema. One schema is mapped to a local
    stand-in: the Portolan profile schema is draft-07 with tuple-form `items`, which stac-validator
    4.9.1 cannot load (it raises inside `referencing`). rashid validates against the real one above."""
    root = catalog(tmp_path)
    run = subprocess.run([shutil.which("stac-validator"), "validate", "--recursive",
                          "--schema-map", publish.PORTOLAN, str(FIXTURES / "portolan-schema-stand-in.json"),
                          str(root / "catalog.json")], check=False, capture_output=True, text=True)
    results = json.loads(run.stdout[run.stdout.index("["):run.stdout.rindex("]") + 1])
    assert len(results) == 5 and all(r["valid_stac"] for r in results), run.stdout

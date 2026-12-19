"""Landing rows with dlt, as Parquet under the raw root, and copying them back for dbt.

    <raw root>/<publisher>/<table>/rows/*.parquet          a whole table, replaced on each load
    <raw root>/<publisher>/<table>/rows_<year>/*.parquet   one year of a table loaded by year
    <raw root>/<publisher>/<table>/<cache>/*.parquet       a lookup an asset keeps across runs (see cached)

The raw root is a file:// URL locally and gs://<bucket>/raw when deployed (PDC_RAW_URL); dlt's
filesystem destination takes both.
"""

from __future__ import annotations

import json
import shutil
import tempfile
from pathlib import Path

import dlt
from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.destinations import filesystem

from .config import data_root, public_url, raw_is_remote, raw_url

NAMES = NamingConvention()  # dlt's own snake_case, so a column hint and its data agree


def pipeline(publisher: str, table: str, name: str = "") -> dlt.Pipeline:
    """The dlt pipeline that lands a table at <raw root>/<publisher>/<table>/. name: a pipeline
    of its own (a table loaded by year runs one per year)."""
    return dlt.pipeline(
        pipeline_name=f"pdc_{publisher}_{table}" + (f"_{name}" if name else ""),
        pipelines_dir=str(data_root() / ".dlt"),
        destination=filesystem(bucket_url=f"{raw_url().rstrip('/')}/{publisher}"),
        dataset_name=table,
        progress="log",
    )


def landed(p: dlt.Pipeline, table: str = "rows") -> int:
    """How many rows the pipeline's last run landed in a table."""
    return p.last_trace.last_normalize_info.row_counts.get(table, 0)


def cached(publisher: str, table: str, name: str) -> list[dict]:
    """The rows of a lookup table an asset landed beside its table on an earlier run, at
    <raw root>/<publisher>/<table>/<name>/, read back (from the bucket when deployed): a cache that
    outlives the table's own replace, so a value is computed once and never again. The asset lands
    it again, whole, with pipeline(...).run(rows, table_name=name, write_disposition="replace").
    Empty on the first run. dbt never reads it (the staging models read rows*/)."""
    import pyarrow.parquet as pq

    from .store import open_store

    store = open_store(raw_url())
    files = store.list(f"{publisher}/{table}/{name}/", ".parquet")
    if not files:
        return []
    with tempfile.TemporaryDirectory() as tmp:
        for i, rel in enumerate(files):
            store.get_file(rel, Path(tmp) / f"{i}.parquet")
        rows = pq.read_table(tmp).to_pylist()
    return [{k: v for k, v in r.items() if not k.startswith("_dlt")} for r in rows]


def feature_row(feature: dict, skip: frozenset[str] = frozenset()) -> dict:
    """One GeoJSON feature as one row: its properties, names in snake_case, and its geometry as
    GeoJSON text in `geometry`. The names are normalized here, with the same rule as the column
    hints: dlt alone would keep a double underscore (ArcGIS's Shape__Area) that a hint spells
    shape_area."""
    row = {NAMES.normalize_identifier(k): v for k, v in (feature.get("properties") or {}).items() if k not in skip}
    geom = feature.get("geometry")
    row["geometry"] = json.dumps(geom, separators=(",", ":")) if geom else None
    return row


def stage_raw(raw_paths: list[str]) -> int:
    """Copy the raw rows of these tables (<publisher>/<table>) from the bucket to local disk for
    dbt, replacing any older copy. A no-op when the raw root is already local. Returns the number
    of files."""
    if not raw_is_remote():
        return 0
    from .store import GcsStore

    store = GcsStore(raw_url())
    local = data_root() / "raw"
    n = 0
    for path in raw_paths:
        shutil.rmtree(local / path, ignore_errors=True)
        n += len(store.download_prefix(f"{path}/rows", local, suffix=".parquet"))
    return n


def stage_snapshots(ids: list[str]) -> int:
    """Copy each published collection's snapshots to <data root>/snapshots/<id>/snapshot_date=.../,
    where the dbt history models read them. Returns the number of files."""
    from .store import open_store

    store = open_store(public_url())
    folders = {c.split("/")[1]: c.rsplit("/", 1)[0] for c in store.list(suffix="/collection.json") if c.count("/") == 2}
    local = data_root() / "snapshots"
    n = 0
    for cid in ids:
        shutil.rmtree(local / cid, ignore_errors=True)
        if cid not in folders:  # never published: no snapshots yet
            continue
        prefix = f"{folders[cid]}/snapshots/"
        for rel in store.list(prefix, ".parquet"):
            store.get_file(rel, local / cid / rel[len(prefix):])
            n += 1
    return n

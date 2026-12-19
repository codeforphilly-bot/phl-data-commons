"""The published files: for each dbt model whose YAML has meta.published, the asset
published/<id>, which versions the model's file into <public>/<topic>/<id>/ with its STAC
collection.json; and published/catalog, the root catalog.json over all of them.

What to publish, and its id, topic and title, live in the model's YAML beside its column
descriptions (see components/staged_dbt.py). Each published asset also depends on the staging
models its model is built from, so the blocking check on stg_phila__shooting_victims stops the
marts built from it too. Publishing a file whose rows did not change writes nothing.
"""

import json

import dagster as dg

from phl_data_commons.components.staged_dbt import PUBLISHED
from phl_data_commons.lib import config, publish
from phl_data_commons.lib.store import open_store

CATALOG = dg.AssetKey(["published", "catalog"])


def sources_of(p: dict, every: list[dict]) -> dict[str, str]:
    """Where a published model's rows come from, as source page -> publisher: its own source page,
    and those of the staging models it is built from. The publisher is the first part of a staging
    model's name (stg_<publisher>__<table>)."""
    staging = {q["model"]: q for q in every if q["model"].startswith("stg_")}
    publisher = {q["source_page"]: m.removeprefix("stg_").split("__")[0] for m, q in staging.items() if q.get("source_page")}
    pages = {staging[m]["source_page"] for m in p["staging"] if staging.get(m, {}).get("source_page")}
    pages |= {p["source_page"]} if p.get("source_page") else set()
    return {page: publisher[page] for page in sorted(pages)}


def published_asset(model: dg.AssetKey, p: dict, sources: dict[str, str]) -> dg.AssetsDefinition:
    key = dg.AssetKey(["published", p["id"]])
    freshness = config.FRESHNESS.get((p.get("update_frequency") or "").strip().lower())
    spec = dg.AssetSpec(
        key, deps=[model, *(dg.AssetKey(m) for m in p["staging"] if m != model.path[-1])], group_name="published", tags={"topic": p["topic"]},
        kinds={"parquet", "stac"} | ({"geoparquet", "pmtiles"} if p["geometry"] else set()),
        description=f"{p['title']}: the published, versioned files and their STAC collection.json.",
        freshness_policy=dg.FreshnessPolicy.time_window(fail_window=freshness) if freshness else None,
    )
    checks = [dg.AssetCheckSpec("no_null_geometries", asset=key, description="Every published row has a geometry.")]

    @dg.multi_asset(name=f"publish_{p['id']}", specs=[spec], check_specs=checks if p["geometry"] else [])
    def _publish():
        item = publish.Item(id=p["id"], title=p["title"], topic=p["topic"], description=p["description"],
                            columns=p["columns"], source_page=p.get("source_page"),
                            update_frequency=p.get("update_frequency"), spatial=p["geometry"],
                            yearly=p["by_year"], snapshots=p.get("snapshots"), sources=sources, model=p["model"])
        build = config.build_root() / (p["model"] if p["by_year"] else f"{p['model']}.parquet")
        res = publish.publish(item, build, open_store(config.public_url()))
        undescribed = [c for c, text in p["columns"].items() if not text]
        yield dg.MaterializeResult(asset_key=key, metadata={
            "rows": res.rows, "version": res.version or "unchanged",
            "changed": ", ".join(c or "current" for c in res.changed) or "nothing",
            "reformatted": ", ".join(c or "current" for c in res.reformatted) or "none",
            "unchanged": ", ".join(c or "current" for c in res.unchanged) or "none",
            "not_located": ", ".join(c or "current" for c in res.unlocated) or "none",
            "collection": res.collection, "pmtiles": res.pmtiles or "not built",
            "undescribed_columns": ", ".join(undescribed) or "none"})
        if p["geometry"]:
            yield dg.AssetCheckResult(asset_key=key, check_name="no_null_geometries", passed=res.null_geometries == 0,
                                      severity=dg.AssetCheckSeverity.WARN,
                                      metadata={"rows_without_geometry": res.null_geometries})

    return _publish


@dg.definitions
def defs(context: dg.ComponentLoadContext) -> dg.Definitions:
    models = [spec for path in ("dbt/transform", "dbt/history")
              for spec in context.build_defs(path).resolve_all_asset_specs() if PUBLISHED in spec.metadata]
    every = [spec.metadata[PUBLISHED].value for spec in models]
    assets = [published_asset(spec.key, spec.metadata[PUBLISHED].value, sources_of(spec.metadata[PUBLISHED].value, every))
              for spec in models]

    @dg.asset(key=CATALOG, deps=[a.key for a in assets], group_name="published", kinds={"stac"},
              description="The root STAC catalog.json, linking every published collection.")
    def catalog() -> dg.MaterializeResult:
        store = open_store(config.public_url())
        out = publish.write_catalog(store)
        links = json.loads(store.read_text("catalog.json"))["links"]
        return dg.MaterializeResult(metadata={"catalog": out, "collections": sum(link["rel"] == "child" for link in links)})

    return dg.Definitions(assets=[*assets, catalog])

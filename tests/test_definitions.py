"""The whole project loads (dbt parse only), with the names and public addresses it promises."""

import dagster as dg

from phl_data_commons.components.staged_dbt import PUBLISHED
from phl_data_commons.definitions import defs

GRAPH = defs.resolve_asset_graph()

# Every collection published, as <topic>/<id>: live sites read these paths, so a change here
# breaks them. Each folder holds <id>.parquet and collection.json (and, when spatial, <id>.pmtiles;
# when not by year, snapshots/), beside catalog.json and docs/index.html at the root.
PUBLISHED_PATHS = sorted([
    "boundaries/city_limits", "boundaries/council_districts_2024", "boundaries/neighborhoods",
    "boundaries/pa_house_districts_2022", "boundaries/pa_senate_districts_2022", "boundaries/police_districts",
    "boundaries/political_wards", "boundaries/school_catchments_elementary", "boundaries/zip_codes",
    "elections_politics/polling_places", "elections_politics/polling_places_history",
    "indicators/district_year_indicators", "land_use_zoning/zoning_descriptions",
    "public_safety/philly_gun_violence_dashboard_shootings", "public_safety/philly_gun_violence_dashboard_stats",
    "public_safety/shooting_victims", "transportation/bike_network", "transportation/septa_regional_rail_stations",
    # added with the plain-asset layout
    "transportation/indego_stations", "economy/li_demolitions", "public_safety/li_imm_dang", "public_safety/li_unsafe",
    "public_safety/ppd_complainant_demographics", "public_safety/ppd_complaint_disciplines",
    "public_safety/ppd_complaints", "public_safety/ppd_complaints_history",
    # promoted from the Open Data Philly listings ported from ODP-Portolan
    "boundaries/political_divisions", "property/real_estate_tax_balances_zip_code",
    "transportation/septa_highspeed_stations", "transportation/septa_trolley_stations",
    "arts_culture_history/landmark_alias", "arts_culture_history/landmark_points",
    "arts_culture_history/landmark_poly", "boundaries/census_block_groups_1990",
    "boundaries/census_block_groups_2000", "boundaries/census_block_groups_2010",
    "boundaries/census_block_groups_2020", "boundaries/census_blocks_2000", "boundaries/census_blocks_2010",
    "boundaries/census_blocks_2020", "boundaries/census_tracts_1990", "boundaries/census_tracts_2000",
    "boundaries/census_tracts_2010", "boundaries/census_tracts_2020", "boundaries/council_districts_1990",
    "boundaries/council_districts_2000", "boundaries/council_districts_2016", "economy/li_business_licenses",
    "economy/real_estate_transfers", "environment/historic_streams_arc", "environment/historic_streams_poly",
    "environment/ppr_tree_inventory", "environment/service_requests_311",
    "health_human_services/lhhp_lead_certifications", "land_use_zoning/land_use", "land_use_zoning/li_permits",
    "land_use_zoning/zoning_basedistricts", "land_use_zoning/zoning_overlays", "property/dor_parcel",
    "property/li_building_footprints", "property/opa_properties_public",
    "property/real_estate_tax_balances_census_tract", "property/real_estate_tax_balances_council_district",
    "property/vacant_indicators_bldg", "property/vacant_indicators_land", "public_safety/crime_incidents",
    "public_safety/li_violations", "transportation/septa_highspeed_lines",
    "transportation/septa_regional_rail_lines", "transportation/septa_regional_rail_station_summary",
    "transportation/septa_ridership_by_mode", "transportation/septa_ridership_by_route",
    "transportation/septa_transit_routes", "transportation/septa_transit_stops",
    "transportation/septa_trolley_lines", "transportation/street_centerline",
    # free food, as PHLASK scraped it before
    "health_human_services/share_food_program_food_sites", "health_human_services/sharing_excess_distribution_events",
])


def published() -> dict[str, dict]:
    out = {}
    for key in GRAPH.get_all_asset_keys():
        meta = GRAPH.get(key).metadata.get(PUBLISHED)
        if meta:
            out[f"{meta.value['topic']}/{meta.value['id']}"] = meta.value
    return out


def test_the_published_paths_are_pinned():
    assert sorted(published()) == PUBLISHED_PATHS
    keys = {k.to_user_string() for k in GRAPH.get_all_asset_keys() if k.path[0] == "published"}
    assert keys == {f"published/{p.split('/')[1]}" for p in PUBLISHED_PATHS} | {"published/catalog", "published/docs"}


def test_each_source_is_publisher_then_table_and_feeds_its_staging_model():
    for publisher, table in [("phila", "council_districts_2024"), ("phila", "shooting_victims"),
                             ("phila", "li_demolitions"), ("septa", "regional_rail_stations"), ("septa", "trolley_stations"),
                             ("indego", "stations"),
                             ("share_food_program", "food_sites"), ("sharing_excess", "distribution_events")]:
        node = GRAPH.get(dg.AssetKey([publisher, table]))
        assert node.group_name == publisher
        assert dg.AssetKey([publisher, table]) in GRAPH.get(dg.AssetKey(f"stg_{publisher}__{table}")).parent_keys
    assert GRAPH.get(dg.AssetKey(["phila", "shooting_victims"])).partitions_def is not None
    schema = GRAPH.get(dg.AssetKey("stg_phila__council_districts_2024")).metadata["dagster/column_schema"]
    assert all(c.description for c in schema.columns)


def test_shooting_victims_publishes_by_year_behind_a_blocking_check():
    p = published()["public_safety/shooting_victims"]
    assert p["by_year"] and p["model"] == "stg_phila__shooting_victims" and p["geometry"]
    spec = GRAPH.get_check_spec(dg.AssetCheckKey(dg.AssetKey("stg_phila__shooting_victims"), "partitions_never_shrink"))
    assert spec.blocking
    for mart in ["public_safety/philly_gun_violence_dashboard_shootings", "public_safety/philly_gun_violence_dashboard_stats",
                 "indicators/district_year_indicators"]:  # so the blocking check stops them too
        key = dg.AssetKey(["published", mart.split("/")[1]])
        assert dg.AssetKey("stg_phila__shooting_victims") in GRAPH.get(key).parent_keys
    assert not published()["public_safety/ppd_complaints"]["geometry"]
    assert published()["elections_politics/polling_places_history"]["snapshots"] is False


def test_schedules_and_jobs_keep_their_names():
    repo = defs.get_repository_def()
    by_year = ["shooting_victims", "crime_incidents", "li_permits", "li_violations", "real_estate_transfers",
               "service_requests_311"]
    assert {s.name for s in repo.schedule_defs} == {"nightly_refresh"} | {f"nightly_{t}_years" for t in by_year}
    for s in repo.schedule_defs:
        assert s.default_status == dg.DefaultScheduleStatus.RUNNING
    refresh = repo.get_job("refresh").asset_layer.selected_asset_keys
    assert not {dg.AssetKey(["phila", t]) for t in by_year} & refresh
    assert dg.AssetKey(["phila", "opa_properties_public"]) in refresh  # loaded whole, nightly
    assert {dg.AssetKey(["indego", "stations"]), dg.AssetKey(["published", "docs"])} <= refresh


def test_the_docs_page_comes_after_every_dbt_model():
    docs = dg.AssetKey(["published", "docs"])
    ancestors, todo = set(), [docs]
    while todo:
        for parent in GRAPH.get(todo.pop()).parent_keys:
            if parent not in ancestors:
                ancestors.add(parent)
                todo.append(parent)
    models = {k for k in GRAPH.get_all_asset_keys() if "dbt" in (GRAPH.get(k).kinds or set())} - {docs}
    assert models <= ancestors


def test_every_table_loaded_by_year_publishes_by_year_behind_a_blocking_check():
    for table in ["shooting_victims", "crime_incidents", "li_permits", "li_violations", "real_estate_transfers",
                  "service_requests_311"]:
        assert GRAPH.get(dg.AssetKey(["phila", table])).partitions_def is not None
        [p] = [p for p in published().values() if p["id"] == table]
        assert p["by_year"] and p["model"] == f"stg_phila__{table}"
        spec = GRAPH.get_check_spec(dg.AssetCheckKey(dg.AssetKey(f"stg_phila__{table}"), "partitions_never_shrink"))
        assert spec.blocking

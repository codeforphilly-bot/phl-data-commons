"""The loaders, against recorded responses (tests/fixtures): no request leaves the machine."""

import json
import re
from datetime import date

import dagster as dg
import duckdb
import pytest
import responses

from phl_data_commons.defs.phila import arcgis, carto
from phl_data_commons.defs.share_food_program import food_sites
from phl_data_commons.defs.sharing_excess import distribution_events
from phl_data_commons.lib.land import cached
from tests.conftest import FIXTURES, fixture


def loader(defs: dg.Definitions, key: list[str]) -> dg.AssetsDefinition:
    return next(a for a in defs.assets if dg.AssetKey(key) in a.keys)


def test_arcgis_layer_pages_until_the_flag_is_gone(arcgis_layer, data_root, instance):
    result = dg.materialize([arcgis.phila_arcgis], selection=[dg.AssetKey(["phila", "council_districts_2024"])], instance=instance)
    assert result.success
    [mat] = result.get_asset_materialization_events()
    assert mat.materialization.metadata["rows"].value == 10
    pages = [c for c in arcgis_layer.calls if "resultOffset" in c.request.url]
    assert len(pages) == 3  # 4 + 4 + 2: the last page has no exceededTransferLimit
    rows = duckdb.sql(f"select * from '{data_root}/raw/phila/council_districts_2024/rows/*.parquet'")
    assert "geometry" in rows.columns and "shape_area" in rows.columns and "shape__area" not in rows.columns
    geom = rows.fetchall()[0][rows.columns.index("geometry")]
    assert geom.startswith('{"type":"Polygon"')


def test_carto_table_lands_typed_columns(carto_sql, data_root, instance):
    whole = loader(carto.phila_carto, ["phila", "polling_places"])
    result = dg.materialize([whole], selection=[dg.AssetKey(["phila", "polling_places"])], instance=instance)
    assert result.success
    rows = duckdb.sql(f"select * from '{data_root}/raw/phila/polling_places/rows/*.parquet'")
    assert "the_geom_webmercator" not in rows.columns and "geometry" in rows.columns


def test_a_year_of_shooting_victims_lands_in_its_own_table(carto_sql, data_root, instance):
    years = loader(carto.phila_carto, ["phila", "shooting_victims"])
    result = dg.materialize([years], partition_key="2024", instance=instance)
    assert result.success
    [mat] = result.get_asset_materialization_events()
    assert mat.materialization.metadata["rows"].value == 7
    assert mat.materialization.metadata["source_count"].value == 7
    cols = duckdb.sql(f"select * from '{data_root}/raw/phila/shooting_victims/rows_2024/*.parquet'").columns
    assert "datex" in cols and "the_geom_webmercator" not in cols and "geometry" in cols
    sql = [c.request.url for c in carto_sql.calls if "OFFSET" in c.request.url]
    assert len(sql) == 1 and "date_+%3E%3D+%272024-01-01%27" in sql[0]


def test_another_publishers_arcgis_list_lands_under_its_own_name(data_root, instance):
    """SEPTA's layers go through the same loader as the City's, from defs/septa/arcgis_layers.yaml."""
    from phl_data_commons.defs.septa import arcgis as septa

    layer = "https://services2.arcgis.com/9U43PSoL47wawX5S/arcgis/rest/services/SEPTA_-_Regional_Rail_Stations/FeatureServer/0"
    meta = {**fixture("arcgis_layer.json"), "maxRecordCount": 2000}
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, re.compile(re.escape(layer) + r"\?"), json=meta)
        rsps.add(responses.GET, re.compile(re.escape(layer) + r"/query"), body=(FIXTURES / "arcgis_page_8.geojson").read_text())
        result = dg.materialize([septa.septa_arcgis], selection=[dg.AssetKey(["septa", "regional_rail_stations"])],
                                instance=instance)
    assert result.success
    [mat] = result.get_asset_materialization_events()
    assert mat.materialization.asset_key == dg.AssetKey(["septa", "regional_rail_stations"])
    assert mat.materialization.metadata["rows"].value == 2
    assert (data_root / "raw" / "septa" / "regional_rail_stations" / "rows").is_dir()


def test_an_arcgis_layer_is_refetched_only_when_its_last_edit_date_changes(data_root, instance):
    """The loader records editingInfo.lastEditDate; a later load that finds the same value requests no rows."""
    layer = "https://services2.arcgis.com/9U43PSoL47wawX5S/arcgis/rest/services/SEPTA_-_Regional_Rail_Stations/FeatureServer/0"
    key = dg.AssetKey(["septa", "regional_rail_stations"])

    def load(edited: int):
        from phl_data_commons.defs.septa import arcgis as septa

        meta = {**fixture("arcgis_layer.json"), "editingInfo": {"lastEditDate": edited}}
        with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
            rsps.add(responses.GET, re.compile(re.escape(layer) + r"\?"), json=meta)
            query = rsps.add(responses.GET, re.compile(re.escape(layer) + r"/query"),
                             body=(FIXTURES / "arcgis_page_8.geojson").read_text())
            result = dg.materialize([septa.septa_arcgis], selection=[key], instance=instance)
        assert result.success
        [mat] = result.get_asset_materialization_events()
        return query.call_count, {k: v.value for k, v in mat.materialization.metadata.items()}

    assert load(1797040635586) == (1, {"rows": 2, "refetched": True, "last_edit": 1797040635586})
    assert load(1797040635586) == (0, {"rows": 2, "refetched": False, "last_edit": 1797040635586})
    assert load(1797999999999) == (1, {"rows": 2, "refetched": True, "last_edit": 1797999999999})


def test_an_arcgis_layer_is_refetched_when_its_rows_are_gone(data_root, instance):
    """The same lastEditDate does not skip a load when the raw rows were removed since."""
    import shutil

    layer = "https://services2.arcgis.com/9U43PSoL47wawX5S/arcgis/rest/services/SEPTA_-_Regional_Rail_Stations/FeatureServer/0"
    key = dg.AssetKey(["septa", "regional_rail_stations"])
    from phl_data_commons.defs.septa import arcgis as septa

    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, re.compile(re.escape(layer) + r"\?"), json=fixture("arcgis_layer.json"))
        query = rsps.add(responses.GET, re.compile(re.escape(layer) + r"/query"),
                         body=(FIXTURES / "arcgis_page_8.geojson").read_text())
        assert dg.materialize([septa.septa_arcgis], selection=[key], instance=instance).success
        shutil.rmtree(data_root / "raw" / "septa" / "regional_rail_stations" / "rows")
        assert dg.materialize([septa.septa_arcgis], selection=[key], instance=instance).success
        assert query.call_count == 2


def test_share_food_program_lands_approved_markers_in_the_city_without_free_text(data_root, instance):
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, food_sites.URL, body=(FIXTURES / "share_food_program_features.json").read_text())
        result = dg.materialize([food_sites.food_sites], instance=instance)
    assert result.success
    [mat] = result.get_asset_materialization_events()
    assert mat.materialization.metadata["rows"].value == 2  # the last marker is not approved
    assert mat.materialization.metadata["outside_philadelphia"].value == 1  # Norristown
    rows = duckdb.sql(f"select * from '{data_root}/raw/share_food_program/food_sites/rows/*.parquet' order by id")
    assert "description" not in rows.columns  # free text that can name a person
    first, second = (dict(zip(rows.columns, r, strict=True)) for r in rows.fetchall())
    assert first["id"] == 85 and first["open_days"] == "Wednesday, Saturday" and first["category_ids"] == "5,8"
    assert first["service_area"] == "City of Philadelphia" and first["visit_frequency"] == "Once per distribution"
    assert isinstance(first["lat"], float) and isinstance(first["lng"], float)
    # an address with no city or state, kept because its marker is inside the City's extent
    assert second["address"] == "320 Arch Street" and second["service_area"] is None
    assert second["title"].startswith("Friends Pantry & Community Fridge")
    assert second["open_days"] == "Wednesday, Thursday, Friday, Saturday, Sunday"
    assert first["hours"] is None and first["hours_outcome"] is None  # no ANTHROPIC_API_KEY: not read


def test_sharing_excess_expands_repeating_events_into_occurrences():
    rows = distribution_events.occurrences((FIXTURES / "sharing_excess_calendar.ics").read_bytes(), date(2026, 12, 19))
    assert all("description" not in r for r in rows)  # free text that has named volunteers
    by_uid = {}
    for r in rows:
        by_uid.setdefault(r["uid"], []).append(r)
    weekly = [(r["start_at"].isoformat(), r["summary"]) for r in by_uid["weekly0001@google.com"]]
    assert weekly == [  # 12-19 is excluded (EXDATE); 12-12 was moved an hour later on its own
        ("2026-12-05T17:00:00+00:00", "Carroll Park Pop-Up"),
        ("2026-12-12T18:00:00+00:00", "Carroll Park Pop-Up (one hour later)"),
        ("2026-12-26T17:00:00+00:00", "Carroll Park Pop-Up")]
    assert {r["rrule"] for r in by_uid["weekly0001@google.com"]} == {"FREQ=WEEKLY;UNTIL=20261227T045959Z;BYDAY=SA"}
    monthly = by_uid["monthly0001@google.com"]  # no end date: expanded up to a year after the load day
    assert len(monthly) == 13 and monthly[-1]["start_at"].isoformat() == "2027-11-27T17:00:00+00:00"
    assert monthly[5]["start_at"].isoformat() == "2027-04-24T16:00:00+00:00"  # 12 pm in Philadelphia, EDT
    [single] = by_uid["single0001@google.com"]
    assert single["rrule"] is None and single["location"].startswith("Malcolm X Memorial Park, 5200 Larchwood Ave")
    [allday] = by_uid["allday0001@google.com"]
    assert allday["all_day"] and allday["start_at"].isoformat() == "2027-01-01T05:00:00+00:00"


def test_sharing_excess_lands_one_row_per_occurrence_in_philadelphia(data_root, instance, no_waiting):
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, distribution_events.URL, body=(FIXTURES / "sharing_excess_calendar.ics").read_bytes())
        rsps.add(responses.GET, PARK_URL, body=(FIXTURES / "ais_search.json").read_text())
        rsps.add(responses.GET, re.compile(re.escape(distribution_events.AIS) + ".*"), status=500)  # AIS down for the rest
        result = dg.materialize([distribution_events.distribution_events], instance=instance)
    assert result.success  # a failed lookup leaves coordinates empty; the asset still succeeds
    [mat] = result.get_asset_materialization_events()
    meta = {k: v.value for k, v in mat.materialization.metadata.items()}
    assert meta["outside_philadelphia"] == 2 and meta["no_location"] == 1  # Camden, and one with no location
    assert meta["ais_lookups"] == 3 and meta["ais_failed"] == 2 and meta["rows_geocoded"] == 1
    rows = duckdb.sql(f"select * from '{data_root}/raw/sharing_excess/distribution_events/rows/*.parquet'")
    assert "description" not in rows.columns
    [(n, distinct, philadelphia)] = duckdb.sql("select count(*), count(distinct (uid, start_at)), "
                                               "count(*) filter (where location like '%Philadelphia, PA%') from rows").fetchall()
    assert n == distinct == philadelphia and n >= 5  # the repeating event with no end grows with the load day
    types = dict(duckdb.sql(f"select column_name, column_type from (describe select * from "
                            f"'{data_root}/raw/sharing_excess/distribution_events/rows/*.parquet')").fetchall())
    assert types["start_at"] == types["end_at"] == "TIMESTAMP WITH TIME ZONE"


def test_ais_query_keeps_the_street_or_the_corner():
    q = distribution_events.ais_query
    assert q("Malcolm X Memorial Park, 5200 Larchwood Ave, Philadelphia, PA 19143, USA") == "5200 LARCHWOOD AVE"
    assert q("South 52nd Street & Larchwood Avenue, S 52nd St & Larchwood Ave, Philadelphia, PA 19143, USA") == \
        "S 52ND ST AND LARCHWOOD AVE"
    assert q("Rittenhouse Square, Philadelphia, PA, USA") == "RITTENHOUSE SQUARE"


def ais_calls(rsps):
    return [c for c in rsps.calls if c.request.url.startswith(distribution_events.AIS)]


def events_at(*locations):
    return [{"location": loc} for loc in locations]


PARK = "Malcolm X Memorial Park, 5200 Larchwood Ave, Philadelphia, PA 19143, USA"
CORNER = "S 48th St & Florence Ave, Philadelphia, PA 19143, USA"
PARK_URL = distribution_events.AIS + "5200%20LARCHWOOD%20AVE"
CORNER_URL = distribution_events.AIS + "S%2048TH%20ST%20AND%20FLORENCE%20AVE"


@pytest.fixture
def no_waiting(monkeypatch):
    waits = []
    monkeypatch.setattr(distribution_events.clock, "sleep", waits.append)
    return waits


def test_geocoding_asks_ais_once_per_location_ever_without_a_key(data_root, no_waiting):
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, PARK_URL, body=(FIXTURES / "ais_search.json").read_text())
        rsps.add(responses.GET, CORNER_URL, status=404, json={"status": 404, "error": "Not Found"})
        rows = events_at(PARK, PARK, CORNER)
        counts = distribution_events.geocode(rows)
        calls = ais_calls(rsps)
        assert len(calls) == 2 and "Authorization" not in calls[0].request.headers
        assert "phl-data-commons" in calls[0].request.headers["User-Agent"]
    assert counts["ais_lookups"] == 2 and counts["ais_cache_hits"] == 0 and counts["ais_failed"] == 0
    assert counts["ais_unmatched"] == 1 and json.loads(counts["ais_match_types"]) == {"exact": 1, "unmatched": 1}
    assert no_waiting == [distribution_events.AIS_PAUSE]  # one pause, between the two lookups
    assert rows[0] == {"location": PARK, "lat": 39.9531, "lng": -75.2271, "geocode_match": "exact"}
    assert rows[2]["lat"] is None and rows[2]["geocode_match"] == "unmatched"
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:  # next run: from the lookup table
        again = events_at(PARK, CORNER)
        counts = distribution_events.geocode(again)
        assert ais_calls(rsps) == [] and again[0]["lng"] == -75.2271
    assert counts["ais_lookups"] == 0 and counts["ais_cache_hits"] == 2
    assert {c["query"] for c in cached("sharing_excess", "distribution_events", "geocodes")} == \
        {"5200 LARCHWOOD AVE", "S 48TH ST AND FLORENCE AVE"}


def test_a_key_only_raises_the_pace_and_stays_out_of_the_url(data_root, no_waiting, monkeypatch):
    monkeypatch.setenv("PDC_AIS_KEY", "test-key")
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, PARK_URL, body=(FIXTURES / "ais_search.json").read_text())
        rsps.add(responses.GET, CORNER_URL, status=404, json={})
        distribution_events.geocode(events_at(PARK, CORNER))
        calls = ais_calls(rsps)
    assert calls[0].request.headers["Authorization"] == "Gatekeeper-Key test-key"
    assert all("test-key" not in c.request.url for c in calls)
    assert no_waiting == [distribution_events.AIS_PAUSE_WITH_KEY]


def test_a_429_is_waited_out_as_retry_after_says(data_root, no_waiting):
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, PARK_URL, status=429, headers={"Retry-After": "7"})
        rsps.add(responses.GET, PARK_URL, body=(FIXTURES / "ais_search.json").read_text())
        rows = events_at(PARK)
        counts = distribution_events.geocode(rows)
        assert len(ais_calls(rsps)) == 2
    assert no_waiting == [7.0] and counts["rate_limited"] == 1 and rows[0]["geocode_match"] == "exact"


def test_a_lookup_that_keeps_failing_is_left_for_the_next_run(data_root, no_waiting):
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, PARK_URL, status=503)  # no Retry-After: 5, 10, 20 seconds
        rows = events_at(PARK)
        counts = distribution_events.geocode(rows)
        assert len(ais_calls(rsps)) == distribution_events.AIS_ATTEMPTS
    assert no_waiting == [5.0, 10.0, 20.0] and counts["ais_failed"] == 1 and rows[0]["lat"] is None
    assert cached("sharing_excess", "distribution_events", "geocodes") == []  # not kept: tried again next run


def test_the_cap_stops_lookups(data_root, no_waiting, monkeypatch):
    monkeypatch.setenv("PDC_AIS_MAX_LOOKUPS", "1")
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, PARK_URL, body=(FIXTURES / "ais_search.json").read_text())
        rsps.add(responses.GET, CORNER_URL, status=404, json={})
        counts = distribution_events.geocode(events_at(PARK, CORNER))
        assert len(ais_calls(rsps)) == 1
    assert counts["ais_lookups"] == 1 and counts["ais_over_cap"] == 1

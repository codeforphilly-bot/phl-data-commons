"""Shared fixtures. No test reaches the network: every request is answered from tests/fixtures,
which hold small recorded responses from the City's public ArcGIS and Carto services."""

import json
import re
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import dagster as dg
import pytest
import responses

FIXTURES = Path(__file__).parent / "fixtures"
SERVICES = "https://services.arcgis.com/fLeGjb7u4uXqeF9q/arcgis/rest/services"
LAYER = f"{SERVICES}/Council_Districts_2024/FeatureServer/0"
CARTO = "https://phl.carto.com/api/v2/sql"


def fixture(name: str):
    return json.loads((FIXTURES / name).read_text())


@pytest.fixture
def instance():
    """A Dagster instance for one test, closed (and its temp folder removed) when the test ends.
    dg.materialize without one can pick up an instance an earlier test already closed."""
    with dg.instance_for_test() as inst:
        yield inst


@pytest.fixture
def data_root(tmp_path, monkeypatch):
    """A fresh PDC_DATA_ROOT per test, and no key for a paid or keyed service (a test that needs one
    sets a fake one), so no test reaches AIS or a model."""
    monkeypatch.setenv("PDC_DATA_ROOT", str(tmp_path))
    for name in ("PDC_RAW_URL", "PDC_PUBLIC_URL", "PDC_AIS_KEY", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    return tmp_path


@pytest.fixture
def arcgis_layer():
    """The council districts layer, served four features per page (three pages, as recorded)."""
    meta = fixture("arcgis_layer.json")
    meta["maxRecordCount"] = 4

    def query(request):
        q = {k: v[0] for k, v in parse_qs(urlparse(request.url).query).items()}
        if q.get("returnCountOnly") == "true":
            return 200, {}, json.dumps(fixture("arcgis_count.json"))
        offset = int(q.get("resultOffset", 0))
        assert q["resultRecordCount"] == "4" and q["f"] == "geojson"
        page = FIXTURES / f"arcgis_page_{offset}.geojson"
        body = page.read_text() if page.exists() else json.dumps({"type": "FeatureCollection", "features": []})
        return 200, {}, body

    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, re.compile(re.escape(LAYER) + r"\?"), json=meta)
        rsps.add_callback(responses.GET, re.compile(re.escape(LAYER) + r"/query"), callback=query)
        yield rsps


@pytest.fixture
def carto_sql():
    """The shootings table: field list, counts, and 7 recorded rows paged by LIMIT/OFFSET."""
    rows = fixture("carto_rows.geojson")

    def sql(request):
        q = parse_qs(urlparse(request.url).query)["q"][0]
        if "LIMIT 0" in q:
            return 200, {}, json.dumps(fixture("carto_fields.json"))
        if q.startswith("SELECT count(*)"):
            return 200, {}, json.dumps({"rows": [{"n": 18124}]})
        if q.startswith("SELECT left("):
            return 200, {}, json.dumps({"rows": [{"y": "2024", "n": 7}, {"y": "2025", "n": 955}]})
        limit, offset = map(int, re.search(r"LIMIT (\d+) OFFSET (\d+)", q).groups())
        page = {**rows, "features": rows["features"][offset:offset + limit]}
        return 200, {}, json.dumps(page)

    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add_callback(responses.GET, re.compile(re.escape(CARTO)), callback=sql)
        yield rsps

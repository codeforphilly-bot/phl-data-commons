import html
import re

import dagster as dg
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.land import pipeline

# The WP Go Maps API behind https://www.sharefoodprogram.org/find-food/find-a-food-site/: every
# marker of map 3. The path ends in the plugin's own encoding of the filter {"map_id": "3"}.
URL = ("https://www.sharefoodprogram.org/wp-json/wpgmza/v1/features/"
       "base64eJyrVkrLzClJLVKyUqqOUcpNLIjPTIlRsopRMo5R0gEJFGeUFni6FAPFomOBAsmlxSX5uW6ZqTkpELFapVoABaMWvA")
HEADERS = {"User-Agent": "phl-data-commons (https://github.com/CodeForPhilly/phl-data-commons)"}
# The map's "Open On" filter: the day each category id stands for, as the map page names them.
DAYS = {"1": "Monday", "4": "Tuesday", "5": "Wednesday", "6": "Thursday", "7": "Friday", "8": "Saturday",
        "9": "Sunday"}
# The map's two custom fields, asked of partner pantries, by id.
FIELDS = {8: "service_area", 9: "visit_frequency"}


def text(value: str) -> str | None:
    """HTML as plain text: tags out, entities decoded, whitespace collapsed."""
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", value or "")).split()) or None


def row(marker: dict) -> dict:
    # Each custom field's value repeats its question in bold before a <br>; keep the answer.
    answers = {f["id"]: f["value"].split("<br>", 1)[-1] for f in marker.get("custom_field_data") or []}
    return {
        "id": int(marker["id"]),
        "title": text(marker["title"]),
        "address": text(marker["address"]),
        "lat": float(marker["lat"]),
        "lng": float(marker["lng"]),
        "open_days": ", ".join(DAYS[c] for c in sorted(marker["categories"], key=int) if c in DAYS) or None,
        "category_ids": ",".join(marker["categories"]) or None,
        **{name: text(answers.get(fid, "")) for fid, name in FIELDS.items()},
        # Not landed: `description`, free text (hours and phone numbers, and in a few markers a
        # coordinator's name or an email address, which can be a person's), and the fields every
        # marker leaves empty or at the map's default (link, pic, category, icon, anim, ...).
    }


@dg.asset(key=["share_food_program", "food_sites"], group_name="share_food_program", kinds={"dlt", "parquet"})
def food_sites() -> dg.MaterializeResult:
    """Every food site on the Share Food Program's "Find a Food Site" map: partner pantries,
    community fridges and other places to get free food in and around Philadelphia.

    The map is a WordPress plugin (WP Go Maps); its API returns every marker at once. Only
    approved markers are kept, as the map shows them. PHLASK scraped the same API before.
    """
    resp = requests.get(URL, headers=HEADERS, timeout=60)
    rows = [row(m) for m in resp.json()["markers"] if m.get("approved") == "1"]
    load = pipeline("share_food_program", "food_sites")
    load.run(rows, table_name="rows", write_disposition="replace", loader_file_format="parquet",
             columns={c: {"data_type": "text"} for c in ("open_days", "category_ids", *FIELDS.values())})
    return dg.MaterializeResult(metadata={"rows": len(rows)})

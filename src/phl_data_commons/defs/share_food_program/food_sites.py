import html
import json
import os
import re

import dagster as dg
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib import hours
from phl_data_commons.lib.land import cached, pipeline
from phl_data_commons.lib.publish import PHILADELPHIA_BBOX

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
CITY = re.compile(r"\bPhiladelphia,?\s+(PA|Pennsylvania)\b|\bPA\s+191\d\d\b", re.IGNORECASE)
STATE = re.compile(r"\b(PA|NJ|DE|NY|MD|Pennsylvania|New Jersey|Delaware)\b")


def text(value: str) -> str | None:
    """HTML as plain text: tags out, entities decoded, whitespace collapsed."""
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", value or "")).split()) or None


def in_philadelphia(marker: dict) -> bool:
    """In the City of Philadelphia: the address names Philadelphia, PA (or a 191xx ZIP). An address
    that names no state at all (a bare street line) counts when its marker is inside the City's
    extent. Sites the map lists in the suburbs and in New Jersey are left out."""
    address = text(marker["address"]) or ""
    if CITY.search(address):
        return True
    x0, y0, x1, y1 = PHILADELPHIA_BBOX
    return not STATE.search(address) and x0 <= float(marker["lng"]) <= x1 and y0 <= float(marker["lat"]) <= y1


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
        # coordinator's name or an email address, which can be a person's): only the hours read out
        # of it are (opening_hours). Nor the fields every marker leaves empty or at the map's
        # default (link, pic, category, icon, anim, ...).
    }


HOURS = {"hours": "text", "hours_outcome": "text", "open_24_7": "bool", "appointment_required": "text",
         "hours_other_conditions": "bool", "hours_extracted_by": "text"}


def description(marker: dict) -> str:
    """The marker's description as plain text, its lines kept apart. Held in memory only."""
    return text(re.sub(r"(?i)<br\s*/?>|</p>", " | ", marker.get("description") or "")) or ""


def opening_hours(markers: list[dict], context: dg.AssetExecutionContext) -> tuple[list[dict], dict]:
    """The HOURS columns for each marker, read out of its description by a Claude model (lib/hours.py),
    and what the run did. Only a description never seen before (by its hash) reaches the model; the
    answers are kept beside the rows in raw/share_food_program/food_sites/hours_cache/. With no
    ANTHROPIC_API_KEY, nothing is sent and the columns are empty."""
    if not os.environ.get("ANTHROPIC_API_KEY"):
        context.log.info("ANTHROPIC_API_KEY is not set: opening hours are not extracted.")
        return [dict.fromkeys(HOURS) for _ in markers], {"hours": "not extracted (no ANTHROPIC_API_KEY)"}
    import anthropic

    model = os.environ.get("PDC_EXTRACT_MODEL") or hours.DEFAULT_MODEL
    cap = int(os.environ.get("PDC_EXTRACT_MAX_CALLS") or hours.MAX_CALLS)
    cache = cached("share_food_program", "food_sites", "hours_cache")
    texts = [description(m) for m in markers]
    run = hours.extract(texts, cache, anthropic.Anthropic(), model, cap)
    if run.new:
        pipeline("share_food_program", "food_sites").run(
            cache + run.new, table_name="hours_cache", write_disposition="replace", loader_file_format="parquet",
            columns={"extracted_at": {"data_type": "timestamp"}})
    out = []
    for t in texts:
        found = run.by_key.get(hours.key(t, model)) if t else \
            {"outcome": "no_hours_in_text", "periods": [], "open_24_7": False,
             "appointment_required": "not_stated", "other_conditions": False}
        out.append(dict.fromkeys(HOURS) if found is None else {
            "hours": json.dumps(found["periods"]), "hours_outcome": found["outcome"],
            "open_24_7": found["open_24_7"], "appointment_required": found["appointment_required"],
            "hours_other_conditions": found["other_conditions"],
            "hours_extracted_by": f"{model} {hours.PROMPT_VERSION}" if t else None})
    meta = {"hours_model": model, "hours_cache_hits": run.cache_hits, "hours_calls": run.calls,
            "hours_failures": run.failures, "hours_over_cap": run.over_cap,
            "hours_input_tokens": run.input_tokens, "hours_output_tokens": run.output_tokens,
            "hours_errors": json.dumps(run.errors)}
    if run.failures or run.over_cap:
        context.log.warning(f"Opening hours: {run.failures} failed, {run.over_cap} over the cap of {cap} calls.")
    return out, meta


@dg.asset(key=["share_food_program", "food_sites"], group_name="share_food_program", kinds={"dlt", "parquet"})
def food_sites(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Every food site in the City of Philadelphia on the Share Food Program's "Find a Food Site"
    map: partner pantries, community fridges and other places to get free food.

    The map is a WordPress plugin (WP Go Maps); its API returns every marker at once. Only
    approved markers are kept, as the map shows them, and only those in the city (see
    in_philadelphia). Opening hours are read out of each site's free-text description by a
    Claude model when ANTHROPIC_API_KEY is set (opening_hours). PHLASK scraped the same API before.
    """
    resp = requests.get(URL, headers=HEADERS, timeout=60)
    approved = [m for m in resp.json()["markers"] if m.get("approved") == "1"]
    markers = [m for m in approved if in_philadelphia(m)]
    found, meta = opening_hours(markers, context)
    rows = [{**row(m), **h} for m, h in zip(markers, found, strict=True)]
    load = pipeline("share_food_program", "food_sites")
    load.run(rows, table_name="rows", write_disposition="replace", loader_file_format="parquet",
             columns={**{c: {"data_type": "text"} for c in ("open_days", "category_ids", *FIELDS.values())},
                      **{c: {"data_type": t} for c, t in HOURS.items()}})
    return dg.MaterializeResult(metadata={"rows": len(rows), "outside_philadelphia": len(approved) - len(rows),
                                          **meta})

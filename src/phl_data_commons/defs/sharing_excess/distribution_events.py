import os
import re
import time as clock
from datetime import UTC, date, datetime, time, timedelta
from urllib.parse import quote
from zoneinfo import ZoneInfo

import dagster as dg
import icalendar
import recurring_ical_events
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.land import cached, pipeline

# The public Google Calendar embedded as the "Pop-up Distribution Calendar" on
# https://www.sharingexcess.com/find-food, read as iCalendar.
CALENDAR = "c_d43974649dbbaa8699b3583c8aa847737aecda4539202c423471282eedd44bbc@group.calendar.google.com"
URL = f"https://calendar.google.com/calendar/ical/{CALENDAR.replace('@', '%40')}/public/basic.ics"
HEADERS = {"User-Agent": "phl-data-commons (https://github.com/CodeForPhilly/phl-data-commons)"}
LOCAL = ZoneInfo("America/New_York")  # the calendar's own time zone (X-WR-TIMEZONE)
AHEAD = timedelta(days=365)  # a repeating event with no end date is expanded this far past the load day
# The calendar covers every city Sharing Excess serves and has no city field: a location is in
# Philadelphia when it names Philadelphia, PA or a 191xx ZIP.
CITY = re.compile(r"\bPhiladelphia,?\s+(PA|Pennsylvania)\b|\bPA\s+191\d\d\b", re.IGNORECASE)
# The City's Address Information System (AIS), which geocodes Philadelphia addresses and
# intersections. It asks each application for a key (docs/APIUSAGE.md in CityOfPhiladelphia/ais):
# with no PDC_AIS_KEY set, nothing is geocoded and the coordinates are empty.
AIS = "https://api.phila.gov/ais/v1/search/"
AIS_PAUSE = 0.5  # seconds between requests
AIS_CLIENT = requests.Client(raise_for_status=False).session  # retries, but a 404 is an answer
# The parts of a location after the street that AIS does not need.
TAIL = re.compile(r"^(USA|United States|Philadelphia|Pennsylvania|PA(\s+\d{5}(-\d{4})?)?)$", re.IGNORECASE)


def instant(value: date | datetime) -> datetime:
    """A DTSTART or DTEND as a UTC instant. An all-day date, or a time with no zone, is in the
    calendar's own time zone."""
    if not isinstance(value, datetime):
        value = datetime.combine(value, time())
    return (value if value.tzinfo else value.replace(tzinfo=LOCAL)).astimezone(UTC)


def occurrences(ics: bytes, today: date) -> list[dict]:
    """One row per occurrence of every event in the calendar, past ones included, up to a year
    after today: a repeating event (RRULE) is expanded into its dates, without the dates it
    excludes (EXDATE) and with the occurrences edited one by one (RECURRENCE-ID) as edited."""
    cal = icalendar.Calendar.from_ical(ics)
    rules = {str(e["UID"]): e["RRULE"].to_ical().decode() for e in cal.walk("VEVENT") if "RRULE" in e}
    end = datetime.combine(today, time(), UTC) + AHEAD
    rows = []
    for e in recurring_ical_events.of(cal).between(datetime(1970, 1, 1, tzinfo=UTC), end):
        start = e["DTSTART"].dt
        finish = e["DTEND"].dt if "DTEND" in e else start + e["DURATION"].dt if "DURATION" in e else None
        rows.append({
            "uid": str(e["UID"]),
            "start_at": instant(start),
            "end_at": instant(finish) if finish else None,
            "all_day": not isinstance(start, datetime),
            "summary": str(e.get("SUMMARY", "")) or None,
            "location": str(e.get("LOCATION", "")) or None,
            "status": str(e.get("STATUS", "")) or None,
            "rrule": rules.get(str(e["UID"])),
            "created": instant(e["CREATED"].dt) if "CREATED" in e else None,
            "last_modified": instant(e["LAST-MODIFIED"].dt) if "LAST-MODIFIED" in e else None,
            "sequence": int(e.get("SEQUENCE", 0)),
            # Not landed: DESCRIPTION, free text that has held volunteers' names, emails and phone
            # numbers; ATTACH (links to flyers in Google Drive).
        })
    return sorted(rows, key=lambda r: (r["start_at"], r["uid"]))


def ais_query(location: str) -> str | None:
    """What to ask AIS for a location as listed: its street address (the last part that starts with
    a number), or else its last part (a corner, "N 59th St & W Girard Ave", or a place name), with
    the city, state, ZIP and country taken off. Venue names before the street are dropped."""
    parts = [p.strip() for p in location.split(",") if p.strip()]
    while parts and TAIL.match(parts[-1]):
        parts.pop()
    if not parts:
        return None
    street = next((p for p in reversed(parts) if p[0].isdigit()), parts[-1])
    street = re.sub(r"\s+Philadelphia$", "", street, flags=re.IGNORECASE).replace(" & ", " and ")
    return " ".join(street.upper().split())


def ais_lookup(query: str, key: str) -> dict:
    """One AIS search: the first feature's point (WGS 84) and AIS's match_type; no point when AIS
    finds nothing or only estimates the place (match_type "unmatched")."""
    resp = AIS_CLIENT.get(AIS + quote(query), headers={**HEADERS, "Authorization": f"Gatekeeper-Key {key}"},
                          timeout=30)
    if resp.status_code not in (200, 404):  # 404: AIS found nothing
        resp.raise_for_status()
    features = resp.json().get("features") if resp.status_code == 200 else None
    match = features[0].get("match_type") if features else "unmatched"
    lng, lat = features[0]["geometry"]["coordinates"][:2] if features and match != "unmatched" else (None, None)
    return {"query": query, "lat": lat, "lng": lng, "match_type": match,
            "geocoded_at": datetime.now(UTC)}


def geocode(rows: list[dict], context: dg.AssetExecutionContext | None = None) -> dict:
    """Add lat, lng and geocode_match to each row from its location, through AIS. Each query is
    asked once: answers are kept in a lookup table beside the rows (raw/.../geocodes/), read back
    on the next run, so only a location never seen before reaches AIS. Returns counts."""
    known = {c["query"]: c for c in cached("sharing_excess", "distribution_events", "geocodes")}
    queries = {r["location"]: ais_query(r["location"]) for r in rows}
    key = os.environ.get("PDC_AIS_KEY")
    new = sorted({q for q in queries.values() if q and q not in known})
    if new and not key and context:
        context.log.info(f"PDC_AIS_KEY is not set: {len(new)} locations not geocoded.")
    for q in new if key else []:
        known[q] = ais_lookup(q, key)
        clock.sleep(AIS_PAUSE)
    for r in rows:
        hit = known.get(queries[r["location"]])
        r["lat"], r["lng"] = (hit["lat"], hit["lng"]) if hit else (None, None)
        r["geocode_match"] = hit["match_type"] if hit else None
    if new and key:
        pipeline("sharing_excess", "distribution_events").run(
            list(known.values()), table_name="geocodes", write_disposition="replace", loader_file_format="parquet",
            columns={"lat": {"data_type": "double"}, "lng": {"data_type": "double"},
                     "match_type": {"data_type": "text"}, "geocoded_at": {"data_type": "timestamp"}})
    return {"geocoded": sum(r["lat"] is not None for r in rows), "ais_requests": len(new) if key else 0}


@dg.asset(key=["sharing_excess", "distribution_events"], group_name="sharing_excess", kinds={"dlt", "parquet"})
def distribution_events(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Every free food pop-up distribution in Philadelphia on Sharing Excess's public calendar, one
    row per occurrence: each event as listed, and each date of a repeating one.

    Sharing Excess deletes an event from the calendar when it will not take place, so the rows
    are the events listed on the day of the load. The calendar also lists other cities; an event
    whose location does not name Philadelphia (or has none) is left out. Locations are geocoded
    with the City's AIS when PDC_AIS_KEY is set (see geocode). PHLASK read the same calendar
    before.
    """
    resp = requests.get(URL, headers=HEADERS, timeout=60)
    every = occurrences(resp.content, datetime.now(UTC).date())
    rows = [r for r in every if CITY.search(r["location"] or "")]
    counts = geocode(rows, context)
    load = pipeline("sharing_excess", "distribution_events")
    load.run(rows, table_name="rows", write_disposition="replace", loader_file_format="parquet",
             columns={"end_at": {"data_type": "timestamp"}, "location": {"data_type": "text"},
                      "rrule": {"data_type": "text"}, "created": {"data_type": "timestamp"},
                      "last_modified": {"data_type": "timestamp"}, "lat": {"data_type": "double"},
                      "lng": {"data_type": "double"}, "geocode_match": {"data_type": "text"}})
    return dg.MaterializeResult(metadata={
        "rows": len(rows), "outside_philadelphia": len(every) - len(rows),
        "no_location": sum(not r["location"] for r in every), **counts})

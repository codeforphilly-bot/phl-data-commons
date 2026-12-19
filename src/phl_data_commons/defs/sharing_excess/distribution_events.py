import json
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
# intersections (CityOfPhiladelphia/ais, docs/APIUSAGE.md). Public requests share a reduced rolling
# rate limit per client IP; a key (PDC_AIS_KEY) only raises it. Its responses carry no rate-limit
# headers, so the pace is set here, well under the limit, and a 429 or 503 is waited out.
AIS = "https://api.phila.gov/ais/v1/search/"
AIS_PAUSE = 1.1  # seconds between lookups without a key
AIS_PAUSE_WITH_KEY = 0.25  # and with one
AIS_ATTEMPTS = 4  # a lookup answered 429 or 503 is tried this many times in all
AIS_MAX_WAIT = 60.0  # the longest wait for one Retry-After, in seconds
AIS_MAX_LOOKUPS = 300  # per run, unless PDC_AIS_MAX_LOOKUPS says otherwise
AIS_CLIENT = requests.Client(raise_for_status=False, request_max_attempts=1).session  # retried below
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


def retry_after(resp, attempt: int) -> float:
    """How long to wait before trying again: the Retry-After header in seconds when it gives one,
    else 5, 10, 20 seconds; never more than AIS_MAX_WAIT."""
    value = resp.headers.get("Retry-After", "")
    wait = float(value) if value.replace(".", "", 1).isdigit() else 5.0 * 2**attempt
    return min(wait, AIS_MAX_WAIT)


def ais_lookup(query: str, key: str | None, counts: dict) -> dict | None:
    """One AIS search: the first feature's point (WGS 84) and AIS's match_type; no point when AIS
    finds nothing (404, or match_type "unmatched"). None when AIS gives no answer after
    AIS_ATTEMPTS tries or fails otherwise: the query stays out of the cache, to be tried next run."""
    headers = {**HEADERS, **({"Authorization": f"Gatekeeper-Key {key}"} if key else {})}  # never in the URL
    for attempt in range(AIS_ATTEMPTS):
        try:
            resp = AIS_CLIENT.get(AIS + quote(query), headers=headers, timeout=30)
        except requests.RequestException:
            return None
        if resp.status_code in (429, 503):
            counts["rate_limited"] += 1
            if attempt + 1 < AIS_ATTEMPTS:
                clock.sleep(retry_after(resp, attempt))
            continue
        if resp.status_code not in (200, 404):  # 404: AIS found nothing
            return None
        try:
            features = resp.json().get("features") if resp.status_code == 200 else None
        except ValueError:
            return None
        match = features[0].get("match_type") if features else "unmatched"
        lng, lat = features[0]["geometry"]["coordinates"][:2] if features and match != "unmatched" else (None, None)
        return {"query": query, "lat": lat, "lng": lng, "match_type": match, "geocoded_at": datetime.now(UTC)}
    return None


def geocode(rows: list[dict]) -> dict:
    """Add lat, lng and geocode_match to each row from its location, through AIS. Each query is
    asked once, ever: answers are kept in a lookup table beside the rows (raw/.../geocodes/), read
    back on the next run, so only a location never seen before reaches AIS, at AIS_PAUSE apart (or
    AIS_PAUSE_WITH_KEY), at most PDC_AIS_MAX_LOOKUPS a run. A query that fails is left out of the
    table and its rows' coordinates empty, to be tried on the next run. Returns counts."""
    known = {c["query"]: c for c in cached("sharing_excess", "distribution_events", "geocodes")}
    queries = {r["location"]: ais_query(r["location"]) for r in rows}
    key = os.environ.get("PDC_AIS_KEY") or None
    cap = int(os.environ.get("PDC_AIS_MAX_LOOKUPS") or AIS_MAX_LOOKUPS)
    distinct = sorted({q for q in queries.values() if q})
    new = [q for q in distinct if q not in known]
    counts = {"ais_cache_hits": len(distinct) - len(new), "ais_lookups": 0, "ais_failed": 0, "ais_over_cap": 0,
              "rate_limited": 0}
    added = False
    for q in new:
        if counts["ais_lookups"] >= cap:
            counts["ais_over_cap"] += 1
            continue
        if counts["ais_lookups"]:
            clock.sleep(AIS_PAUSE_WITH_KEY if key else AIS_PAUSE)
        counts["ais_lookups"] += 1
        found = ais_lookup(q, key, counts)
        if found is None:
            counts["ais_failed"] += 1
        else:
            known[q], added = found, True
    for r in rows:
        hit = known.get(queries[r["location"]])
        r["lat"], r["lng"] = (hit["lat"], hit["lng"]) if hit else (None, None)
        r["geocode_match"] = hit["match_type"] if hit else None
    if added:
        pipeline("sharing_excess", "distribution_events").run(
            list(known.values()), table_name="geocodes", write_disposition="replace", loader_file_format="parquet",
            columns={"lat": {"data_type": "double"}, "lng": {"data_type": "double"},
                     "match_type": {"data_type": "text"}, "geocoded_at": {"data_type": "timestamp"}})
    matches: dict[str, int] = {}
    for q in distinct:
        if q in known:
            matches[known[q]["match_type"]] = matches.get(known[q]["match_type"], 0) + 1
    return {**counts, "ais_key": bool(key), "ais_match_types": json.dumps(dict(sorted(matches.items()))),
            "ais_unmatched": matches.get("unmatched", 0), "rows_geocoded": sum(r["lat"] is not None for r in rows)}


@dg.asset(key=["sharing_excess", "distribution_events"], group_name="sharing_excess", kinds={"dlt", "parquet"})
def distribution_events(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Every free food pop-up distribution in Philadelphia on Sharing Excess's public calendar, one
    row per occurrence: each event as listed, and each date of a repeating one.

    Sharing Excess deletes an event from the calendar when it will not take place, so the rows
    are the events listed on the day of the load. The calendar also lists other cities; an event
    whose location does not name Philadelphia (or has none) is left out. Locations are geocoded
    with the City's AIS, each once (see geocode). PHLASK read the same calendar before.
    """
    resp = requests.get(URL, headers=HEADERS, timeout=60)
    every = occurrences(resp.content, datetime.now(UTC).date())
    rows = [r for r in every if CITY.search(r["location"] or "")]
    counts = geocode(rows)
    if counts["ais_failed"] or counts["ais_over_cap"]:
        context.log.warning(f"AIS: {counts['ais_failed']} lookups failed and {counts['ais_over_cap']} were over "
                            "the cap; their rows have no coordinates and are tried again next run.")
    load = pipeline("sharing_excess", "distribution_events")
    load.run(rows, table_name="rows", write_disposition="replace", loader_file_format="parquet",
             columns={"end_at": {"data_type": "timestamp"}, "location": {"data_type": "text"},
                      "rrule": {"data_type": "text"}, "created": {"data_type": "timestamp"},
                      "last_modified": {"data_type": "timestamp"}, "lat": {"data_type": "double"},
                      "lng": {"data_type": "double"}, "geocode_match": {"data_type": "text"}})
    return dg.MaterializeResult(metadata={
        "rows": len(rows), "outside_philadelphia": len(every) - len(rows),
        "no_location": sum(not r["location"] for r in every), **counts})

import re
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import dagster as dg
import icalendar
import recurring_ical_events
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.land import pipeline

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


@dg.asset(key=["sharing_excess", "distribution_events"], group_name="sharing_excess", kinds={"dlt", "parquet"})
def distribution_events() -> dg.MaterializeResult:
    """Every free food pop-up distribution in Philadelphia on Sharing Excess's public calendar, one
    row per occurrence: each event as listed, and each date of a repeating one.

    Sharing Excess deletes an event from the calendar when it will not take place, so the rows
    are the events listed on the day of the load. The calendar also lists other cities; an event
    whose location does not name Philadelphia (or has none) is left out. PHLASK read the same
    calendar before.
    """
    resp = requests.get(URL, headers=HEADERS, timeout=60)
    every = occurrences(resp.content, datetime.now(UTC).date())
    rows = [r for r in every if CITY.search(r["location"] or "")]
    load = pipeline("sharing_excess", "distribution_events")
    load.run(rows, table_name="rows", write_disposition="replace", loader_file_format="parquet",
             columns={"end_at": {"data_type": "timestamp"}, "location": {"data_type": "text"},
                      "rrule": {"data_type": "text"}, "created": {"data_type": "timestamp"},
                      "last_modified": {"data_type": "timestamp"}})
    return dg.MaterializeResult(metadata={
        "rows": len(rows), "outside_philadelphia": len(every) - len(rows),
        "no_location": sum(not r["location"] for r in every)})

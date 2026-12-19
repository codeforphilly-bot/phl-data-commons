"""Opening hours read by a model (lib/hours.py), the food_sites asset's use of it, and the model
comparison script, all against a fake client: no request reaches a model."""

import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import anthropic
import dagster as dg
import duckdb
import pytest
import responses

from phl_data_commons.defs.share_food_program import food_sites
from phl_data_commons.lib import hours
from phl_data_commons.lib.land import cached

FIXTURES = Path(__file__).parent / "fixtures"
LABELLED = {c["id"]: c for c in json.loads((FIXTURES / "hours_labelled.json").read_text())["cases"]}
SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "compare_hours_models.py"
spec = importlib.util.spec_from_file_location("compare_hours_models", SCRIPT)
compare_hours_models = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare_hours_models)


class FakeClient:
    """Answers like the Messages API: the labelled answer when the request's description is a labelled
    one, else answer(text). Records the descriptions it was sent, and the other request fields."""

    def __init__(self, answer=None, stop_reason="end_turn"):
        self.sent, self.requests = [], []
        self.answer, self.stop_reason = answer, stop_reason
        self.messages = SimpleNamespace(create=self.create)

    def create(self, **kw):
        text = kw["messages"][0]["content"].removeprefix("<description>").removesuffix("</description>")
        self.sent.append(text)
        self.requests.append({k: v for k, v in kw.items() if k != "messages"})
        case = next((c for c in LABELLED.values() if hours.normalize(c["description"]) == text), None)
        out = case["expected"] if case else self.answer(text)
        return SimpleNamespace(stop_reason=self.stop_reason, content=[SimpleNamespace(type="text", text=json.dumps(out))],
                               usage=SimpleNamespace(input_tokens=100, output_tokens=40, cache_read_input_tokens=600,
                                                     cache_creation_input_tokens=0))


def no_hours(_text):
    return LABELLED["no-hours"]["expected"]


def test_the_request_asks_for_the_schema_and_caps_tokens():
    client = FakeClient()
    call = hours.extract_one(client, "claude-haiku-5-5", LABELLED["third-saturday"]["description"])
    assert call.output == LABELLED["third-saturday"]["expected"] and call.error is None
    req = client.requests[0]
    assert req["model"] == "claude-haiku-5-5" and req["max_tokens"] == hours.MAX_TOKENS
    assert req["output_config"]["format"] == {"type": "json_schema", "schema": hours.SCHEMA}
    assert req["system"][0]["cache_control"] == {"type": "ephemeral"}


@pytest.mark.parametrize("bad", [
    {"day": "Mon", "open": "09:00", "close": "215-555-0100", "weeks_of_month": [], "until_food_runs_out": False},
    {"day": "Mon", "open": "11:00", "close": "09:00", "weeks_of_month": [], "until_food_runs_out": False},
    {"day": "Mon", "open": "09:00", "close": "09:00", "weeks_of_month": [], "until_food_runs_out": False},
    {"day": "Mon", "open": "25:00", "close": "26:00", "weeks_of_month": [], "until_food_runs_out": False},
    {"day": "Someday", "open": "09:00", "close": "10:00", "weeks_of_month": [], "until_food_runs_out": False},
    {"day": "Mon", "open": "09:00", "close": "10:00", "weeks_of_month": [6], "until_food_runs_out": False},
    {"day": "Mon", "open": "09:00", "close": "10:00", "weeks_of_month": [], "until_food_runs_out": False,
     "note": "call jane@example.org"},
])
def test_answers_that_break_the_shape_or_carry_contact_details_are_refused(bad):
    out = {"outcome": "extracted", "periods": [bad], "open_24_7": False, "appointment_required": "no",
           "other_conditions": False}
    with pytest.raises(hours.InvalidOutput):
        hours.validate(out)


def test_validate_normalizes_case_and_order():
    out = hours.validate({"outcome": "Extracted", "appointment_required": "No", "open_24_7": False,
                          "other_conditions": False, "periods": [
                              {"day": "sat", "open": "09:00", "close": "11:00", "weeks_of_month": [3, 1],
                               "until_food_runs_out": False},
                              {"day": "Wed", "open": "12:00", "close": "14:00", "weeks_of_month": [],
                               "until_food_runs_out": False}]})
    assert out["outcome"] == "extracted" and out["appointment_required"] == "no"
    assert [(p["day"], p["weeks_of_month"]) for p in out["periods"]] == [("Wed", []), ("Sat", [1, 3])]


def test_a_failed_call_is_counted_not_cached():
    run = hours.extract(["Mondays 9 - 11 AM"], [], FakeClient(no_hours, stop_reason="max_tokens"), "m")
    assert run.calls == 1 and run.failures == 1 and run.new == [] and run.errors == {"stop_reason max_tokens": 1}


def test_unchanged_text_is_never_sent_again_and_a_change_is_sent_once():
    texts = [c["description"] for c in LABELLED.values()]
    first = FakeClient()
    run = hours.extract(texts, [], first, "claude-haiku-5-5")
    assert run.calls == len(texts) and len(run.new) == len(texts) and run.failures == 0
    # the cache holds keys and answers only, never the text
    assert not any(t[:20] in json.dumps(run.new, default=str) for t in texts)
    second = FakeClient()
    again = hours.extract(texts, run.new, second, "claude-haiku-5-5")
    assert second.sent == [] and again.cache_hits == len(texts)
    third = FakeClient(no_hours)
    changed = hours.extract([*texts[:-1], texts[-1] + " Closed Dec 25."], run.new, third, "claude-haiku-5-5")
    assert len(third.sent) == 1 and changed.calls == 1
    # a new model (or prompt or schema version) reads everything again, on purpose
    fourth = FakeClient()
    assert hours.extract(texts, run.new, fourth, "claude-sonnet-5-5").calls == len(texts)


def test_the_cap_stops_calls():
    run = hours.extract([f"Mondays {h} AM" for h in range(1, 8)], [], FakeClient(no_hours), "m", max_calls=3)
    assert run.calls == 3 and run.over_cap == 4


def test_food_sites_without_a_key_sends_nothing_and_lands_empty_hours(data_root, instance, monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setattr(anthropic, "Anthropic", lambda **kw: pytest.fail("no client without a key"))
    rows = materialize(instance, data_root)
    assert all(r["hours"] is None and r["hours_outcome"] is None for r in rows)


def test_food_sites_reads_hours_once_and_keeps_only_the_answers(data_root, instance, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
    client = FakeClient(lambda text: LABELLED["weekly-two-days"]["expected"])
    monkeypatch.setattr(anthropic, "Anthropic", lambda **kw: client)
    rows = materialize(instance, data_root)
    assert len(client.sent) == 2  # two sites in the city, each description once
    first = next(r for r in rows if r["id"] == 85)
    assert json.loads(first["hours"])[0] == {"day": "Wed", "open": "12:00", "close": "14:00", "weeks_of_month": [],
                                            "until_food_runs_out": False}
    assert first["hours_outcome"] == "extracted" and first["hours_extracted_by"] == "claude-haiku-5-5 hours-v1"
    cache = cached("share_food_program", "food_sites", "hours_cache")
    assert len(cache) == 2 and set(cache[0]) >= {"key", "model", "periods", "outcome"}
    raw = (FIXTURES / "share_food_program_features.json").read_text()
    for m in json.loads(raw)["markers"]:  # no description text anywhere in what was landed
        snippet = food_sites.description(m)[:15]
        assert not snippet or snippet not in json.dumps(cache, default=str) + json.dumps(rows, default=str)
    client.sent.clear()
    materialize(instance, data_root)
    assert client.sent == []  # the second run, same descriptions: no model call


def materialize(instance, data_root) -> list[dict]:
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.GET, food_sites.URL, body=(FIXTURES / "share_food_program_features.json").read_text())
        result = dg.materialize([food_sites.food_sites], instance=instance)
    assert result.success
    rel = duckdb.sql(f"select * from '{data_root}/raw/share_food_program/food_sites/rows/*.parquet'")
    return [dict(zip(rel.columns, r, strict=True)) for r in rel.fetchall()]


def test_the_comparison_scores_models_against_labels_and_the_reference(tmp_path):
    labelled = {k: (c["description"], c["expected"]) for k, c in LABELLED.items()}
    live = {"85": "Wednesdays 12 - 2 PM", "86": "Saturdays 9 - 11 AM"}
    clients = {"claude-haiku-5-5": FakeClient(no_hours),
               "claude-opus-5-5": FakeClient(lambda t: LABELLED["weekly-two-days"]["expected"])}

    class Router:  # one fake per model
        messages = SimpleNamespace(create=lambda **kw: clients[kw["model"]].create(**kw))

    results = compare_hours_models.compare(Router(), list(clients), labelled, live, "claude-opus-5-5", max_calls=100)
    haiku, opus = results["claude-haiku-5-5"], results["claude-opus-5-5"]
    assert haiku["accuracy"]["all_fields"] == len(LABELLED) and haiku["valid"] == len(LABELLED) + 2
    assert opus["agreement_with_reference"]["all_fields"] == 2
    assert haiku["agreement_with_reference"]["outcome"] == 0  # no_hours_in_text against extracted
    assert haiku["cost_usd"] == pytest.approx((len(LABELLED) + 2) * (100 * 0.10 + 40 * 0.50 + 600 * 0.01) / 1e6)
    text = compare_hours_models.report(results, "claude-opus-5-5")
    assert "live, disagreements: outcome 2" in text and "Wednesdays" not in json.dumps(results, default=str)
    with pytest.raises(SystemExit):
        compare_hours_models.compare(Router(), list(clients), labelled, live, "claude-opus-5-5", max_calls=5)

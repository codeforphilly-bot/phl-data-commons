"""Compare Claude models at reading food sites' opening hours, to find the cheapest that reads them well.

    export ANTHROPIC_API_KEY=...   # or `ant auth login`; never put a key in a file here
    uv run python scripts/compare_hours_models.py --models claude-haiku-5-5 claude-sonnet-5-5 claude-opus-5-5

It runs the extraction the food_sites asset runs (lib/hours.py: same prompt, schema and checks) for
each model over:

- the labelled synthetic descriptions in tests/fixtures/hours_labelled.json, scored against the hours
  a careful reader wrote down (accuracy), and
- every current description of a Philadelphia site on the Share Food Program map, fetched once and
  held in memory (unless --no-live), scored against the reference model (--reference, by default the
  last of --models) as agreement.

It prints, per model: answers that passed the checks, accuracy and agreement per field, disagreements
as counts, tokens and the cost from PRICES. It writes only the structured answers (keyed by case id
or the map's marker id) and the metrics to --out, never a description. It is not run by CI or by the
nightly job. It spends money: one call per description per model, at most --max-calls in all.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from phl_data_commons.lib import hours

FIXTURE = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "hours_labelled.json"
FIELDS = ["outcome", "periods", "open_24_7", "appointment_required", "other_conditions"]
# USD per million tokens: input, output, cache read, cache write (5 minutes). From
# https://platform.claude.com/docs/en/about-claude/pricing, read 2026-12-19 (Haiku 5.5: prompts up to
# 100,000 tokens). Check the page before trusting a cost.
PRICES = {
    "claude-haiku-5-5": (0.10, 0.50, 0.01, 0.125),
    "claude-sonnet-5-5": (2.00, 10.00, 0.10, 2.50),
    "claude-opus-5-5": (4.00, 20.00, 0.20, 5.00),
}


def cost(model: str, calls: list[hours.Call]) -> float | None:
    if model not in PRICES:
        return None
    p_in, p_out, p_read, p_write = PRICES[model]
    return sum(c.input_tokens * p_in + c.output_tokens * p_out + c.cache_read_tokens * p_read
               + c.cache_write_tokens * p_write for c in calls) / 1_000_000


def score(answers: dict[str, dict | None], truth: dict[str, dict | None]) -> dict:
    """Per field, how many answers match truth, over the cases where both exist; and all fields at once."""
    both = [k for k in answers if answers[k] is not None and truth.get(k) is not None]
    out = {f: sum(answers[k][f] == truth[k][f] for k in both) for f in FIELDS}
    out["all_fields"] = sum(all(answers[k][f] == truth[k][f] for f in FIELDS) for k in both)
    out["compared"] = len(both)
    return out


def compare(client, models: list[str], labelled: dict[str, tuple[str, dict]], live: dict[str, str],
            reference: str, max_calls: int) -> dict:
    """Run every model over both sets. Returns, per model, its answers (no text) and metrics."""
    total = len(models) * (len(labelled) + len(live))
    if total > max_calls:
        raise SystemExit(f"{total} calls would exceed --max-calls {max_calls}")
    results = {}
    for model in models:
        calls, answers = {}, {"labelled": {}, "live": {}}
        for name, items in (("labelled", {k: t for k, (t, _) in labelled.items()}), ("live", live)):
            for k, text in items.items():
                call = hours.extract_one(client, model, text)
                calls[f"{name}:{k}"] = call
                answers[name][k] = call.output
        errors: dict[str, int] = {}
        for c in calls.values():
            if c.output is None:
                errors[c.error or "?"] = errors.get(c.error or "?", 0) + 1
        results[model] = {
            "answers": answers,
            "calls": len(calls),
            "valid": sum(c.output is not None for c in calls.values()),
            "errors": errors,
            "input_tokens": sum(c.input_tokens + c.cache_read_tokens + c.cache_write_tokens for c in calls.values()),
            "output_tokens": sum(c.output_tokens for c in calls.values()),
            "cost_usd": cost(model, list(calls.values())),
            "accuracy": score(answers["labelled"], {k: e for k, (_, e) in labelled.items()}),
        }
    for model in models:
        results[model]["agreement_with_reference"] = score(results[model]["answers"]["live"],
                                                           results[reference]["answers"]["live"])
    return results


def report(results: dict, reference: str) -> str:
    lines = [f"reference for agreement: {reference}", ""]
    for model, r in results.items():
        acc, agr = r["accuracy"], r["agreement_with_reference"]
        cost_text = f"${r['cost_usd']:.4f}" if r["cost_usd"] is not None else "unknown (not in PRICES)"
        lines += [f"{model}",
                  f"  passed checks: {r['valid']}/{r['calls']}  errors: {r['errors'] or 'none'}",
                  f"  tokens in/out: {r['input_tokens']}/{r['output_tokens']}  cost: {cost_text}",
                  f"  labelled, correct of {acc['compared']}: " + ", ".join(f"{f} {acc[f]}" for f in [*FIELDS, "all_fields"]),
                  f"  live, agreeing with the reference of {agr['compared']}: "
                  + ", ".join(f"{f} {agr[f]}" for f in [*FIELDS, "all_fields"]),
                  "  live, disagreements: " + ", ".join(f"{f} {agr['compared'] - agr[f]}" for f in FIELDS), ""]
    return "\n".join(lines)


def live_descriptions() -> dict[str, str]:
    """marker id -> description text of every approved Philadelphia site on the map, in memory only."""
    from dlt.sources.helpers import requests

    from phl_data_commons.defs.share_food_program import food_sites as fs

    markers = requests.get(fs.URL, headers=fs.HEADERS, timeout=60).json()["markers"]
    return {m["id"]: fs.description(m) for m in markers
            if m.get("approved") == "1" and fs.in_philadelphia(m) and fs.description(m)}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--models", nargs="+", default=list(PRICES))
    ap.add_argument("--reference", help="the model others are compared with on live text (default: the last)")
    ap.add_argument("--no-live", action="store_true", help="only the labelled synthetic descriptions")
    ap.add_argument("--max-calls", type=int, default=400)
    ap.add_argument("--out", type=Path, default=Path(os.environ.get("PDC_DATA_ROOT", "data")) / "hours-compare")
    args = ap.parse_args(argv)
    import anthropic

    reference = args.reference or args.models[-1]
    if reference not in args.models:
        ap.error("--reference must be one of --models")
    cases = json.loads(FIXTURE.read_text())["cases"]
    labelled = {c["id"]: (c["description"], c["expected"]) for c in cases}
    live = {} if args.no_live else live_descriptions()
    results = compare(anthropic.Anthropic(), args.models, labelled, live, reference, args.max_calls)
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "results.json").write_text(json.dumps(results, indent=1, default=str) + "\n")
    text = report(results, reference)
    (args.out / "summary.txt").write_text(text + "\n")
    print(text)
    print(f"wrote {args.out}/results.json and summary.txt (structured answers and metrics only)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

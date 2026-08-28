"""Send your OWN batch history to batchwatch.

    python -m batchwatch.backfill --provider openai --days 90 --dry-run
    python -m batchwatch.backfill --provider gemini --days 90

WHY THIS EXISTS
===============
Without it the funnel has five steps, and the fifth one kills it:

    read the front page -> ask for a key -> install the client ->
    wire it into production code -> RUN A BATCH JOB AND WAIT

A new user cannot contribute today. They can contribute the day after
tomorrow, when their pipeline happens to run. Most never come back.

But they already have the data. Every batch job they have ever run is
sitting in their provider's job list with a start time, an end time and
a request count - exactly the schema batchwatch measures. This tool
reads their own history and sends it in one go: one minute instead of
two days, hundreds of measurements instead of one, and no change to
their production code.

WHAT IT READS, AND WHAT IT DOES NOT
===================================
It READS your provider key, from the environment, so it can call your
provider's job list. The key stays on your machine and is never sent to
batchwatch. The tool prints that on every run, so you do not have to
take our word for it.

It does NOT download your output files. It could - the model name is on
every line of them - but those lines also contain the model's RESPONSES.
Reading them to fill in one field would break the promise the whole
product rests on: that the client never touches your payload. So the
model name is never guessed, and a job whose model cannot be identified
honestly is skipped with a reason rather than filled in (#30: we never
fabricate data).

    openai   the model is NOT on the batch object. Use --model when the
             whole run is one model, or set metadata.model on the job.
    gemini   the model IS on the job object. Nothing extra needed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

BATCHWATCH_URL = os.environ.get("BATCHWATCH_URL", "https://batchwatch.dev")
CHUNK = 500  # /v1/calls/complete takes at most 500 records per request

# Provider status -> batchwatch status. Only terminal states are a
# measurement; a job still running has no duration to report.
OPENAI_STATUS = {
    "completed": "completed",
    "failed": "failed",
    "expired": "expired",
    "cancelled": "cancelled",
}

# Google's own docs contradict each other on the prefix: the batch guide
# polls metadata.state with JOB_STATE_*, the REST reference describes a
# flat state with BATCH_STATE_*. The batchwatch prober accepts both for
# that reason. Verified live 2026-08-26: the real answer uses
# BATCH_STATE_.
GEMINI_STATE = {
    "BATCH_STATE_SUCCEEDED": "completed", "JOB_STATE_SUCCEEDED": "completed",
    "BATCH_STATE_FAILED": "failed", "JOB_STATE_FAILED": "failed",
    "BATCH_STATE_CANCELLED": "cancelled", "JOB_STATE_CANCELLED": "cancelled",
    "BATCH_STATE_EXPIRED": "expired", "JOB_STATE_EXPIRED": "expired",
}


# A REAL User-Agent, and not for politeness.
#
# Python's default is "Python-urllib/3.x". Cloudflare bans it by browser
# signature at the edge: every POST came back 403 with Cloudflare error
# 1010 - before reaching our worker at all. Measured, both ways:
#
#   default UA   -> 403
#   this UA      -> 201 accepted
#
# The dry-run could never catch it, because a dry-run does not POST. The
# first honest test of a sender is sending something.
UA = "batchwatch-backfill/1.0 (+https://batchwatch.dev)"


def _rfc3339(v: str | None) -> int | None:
    """RFC3339 -> unix seconds (UTC). Sub-second precision is truncated."""
    if not v:
        return None
    t = v.rstrip("Z").split(".", 1)[0]
    try:
        return int(time.mktime(time.strptime(t, "%Y-%m-%dT%H:%M:%S"))
                   - time.timezone)
    except ValueError:
        return None


# ------------------------------------------------------------- openai

def fetch_openai(token: str, since: int, cap: int) -> list[dict]:
    out: list[dict] = []
    after = None
    while len(out) < cap:
        url = "https://api.openai.com/v1/batches?limit=100"
        if after:
            url += f"&after={after}"
        req = urllib.request.Request(
            url, headers={"authorization": f"Bearer {token}",
                          "user-agent": UA})
        try:
            with urllib.request.urlopen(req, timeout=45) as r:
                page = json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            sys.exit(f"OpenAI responded {e.code}: "
                     f"{e.read().decode('utf-8', 'replace')[:300]}")
        data = page.get("data") or []
        if not data:
            break
        for b in data:
            if (b.get("created_at") or 0) < since:
                return out
            out.append(b)
        if not page.get("has_more"):
            break
        after = data[-1]["id"]
    return out[:cap]


def _openai_end(b: dict) -> int | None:
    for f in ("completed_at", "failed_at", "expired_at", "cancelled_at"):
        if b.get(f):
            return int(b[f])
    return None


def map_openai(b: dict, model: str | None) -> tuple[dict | None, str | None]:
    status = OPENAI_STATUS.get(b.get("status") or "")
    if status is None:
        return None, f"still running ({b.get('status')})"
    start, end = b.get("created_at"), _openai_end(b)
    if not start or not end:
        return None, "missing start or end time"
    if end < start:
        return None, "end before start"
    m = model or ((b.get("metadata") or {}).get("model"))
    if not m:
        return None, "no model name (use --model, or set metadata.model)"
    counts = b.get("request_counts") or {}
    return {
        "mode": "batch", "provider": "openai", "model": str(m)[:100],
        "endpoint": b.get("endpoint") or None,
        "requests": counts.get("total") or None,
        "started_at": int(start), "ended_at": int(end), "status": status,
    }, None


# ------------------------------------------------------------- gemini
#
#   GET /v1beta/batches?pageSize=100   header: x-goog-api-key
#   -> { operations: [ {name, metadata, done} ], nextPageToken }
#        metadata.model      "models/gemini-2.5-flash"
#        metadata.createTime RFC3339
#        metadata.endTime    RFC3339
#        metadata.state      "BATCH_STATE_SUCCEEDED"
#        metadata.batchStats.requestCount
#
# Verified against a live account, not against the docs. This also
# confirms something the batchwatch prober had marked unverified: that
# endTime is actually present. It is, under metadata.

def fetch_gemini(token: str, since: int, cap: int) -> list[dict]:
    """Every batch job newer than `since`.

    PAGINATES TO EXHAUSTION, and that is not a detail. The list is
    newest-first and a page is 100. Reading page one and stopping gives
    a complete-LOOKING answer that is silently partial - it already cost
    this project a wrongly closed task. Never conclude absence from one
    page.
    """
    out: list[dict] = []
    page_token, pages = None, 0
    while len(out) < cap and pages < 200:
        url = ("https://generativelanguage.googleapis.com/v1beta/batches"
               "?pageSize=100")
        if page_token:
            url += f"&pageToken={page_token}"
        req = urllib.request.Request(
            url, headers={"x-goog-api-key": token, "user-agent": UA})
        try:
            with urllib.request.urlopen(req, timeout=45) as r:
                page = json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            sys.exit(f"Gemini responded {e.code}: "
                     f"{e.read().decode('utf-8', 'replace')[:300]}")
        pages += 1
        for o in page.get("operations") or []:
            md = o.get("metadata") or {}
            if (_rfc3339(md.get("createTime")) or 0) < since:
                return out
            out.append(o)
        page_token = page.get("nextPageToken")
        if not page_token:
            break
    return out[:cap]


def map_gemini(op: dict, _model: str | None = None) -> tuple[dict | None, str | None]:
    md = op.get("metadata") or {}
    status = GEMINI_STATE.get(md.get("state") or "")
    if status is None:
        return None, f"still running ({md.get('state')})"
    start, end = _rfc3339(md.get("createTime")), _rfc3339(md.get("endTime"))
    if not start or not end:
        return None, "missing createTime or endTime"
    if end < start:
        return None, "endTime before createTime"
    model = (md.get("model") or "").split("/")[-1]   # strip "models/"
    if not model:
        return None, "no model on the job object"
    stats = md.get("batchStats") or {}
    reqs = stats.get("requestCount")
    return {
        # The API's provider enum says "google", not "gemini".
        "mode": "batch", "provider": "google", "model": model[:100],
        "endpoint": "/v1beta/models:batchGenerateContent",
        "requests": int(reqs) if reqs else None,
        "started_at": start, "ended_at": end, "status": status,
    }, None


PROVIDERS = {
    "openai": (fetch_openai, map_openai),
    "gemini": (fetch_gemini, map_gemini),
}
ENV_KEY = {"openai": "OPENAI_API_KEY", "gemini": "GEMINI_API_KEY"}


def send(records: list[dict], key: str) -> tuple[int, int]:
    ok = bad = 0
    for i in range(0, len(records), CHUNK):
        part = records[i:i + CHUNK]
        # Idempotency-Key per chunk: a rerun after a dropped connection
        # must not count the same jobs twice.
        ident = (f"backfill-{part[0]['provider']}-{part[0]['started_at']}"
                 f"-{len(part)}-{part[-1]['ended_at']}")
        req = urllib.request.Request(
            f"{BATCHWATCH_URL}/v1/calls/complete",
            data=json.dumps(part).encode("utf-8"),
            headers={"content-type": "application/json",
                     "authorization": f"Bearer {key}",
                     "idempotency-key": ident,
                     "user-agent": UA})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                body = json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            print(f"  chunk {i // CHUNK + 1}: HTTP {e.code} "
                  f"{e.read().decode('utf-8', 'replace')[:200]}")
            bad += len(part)
            continue
        a = len(body.get("accepted") or [])
        r_ = len(body.get("rejected") or [])
        ok += a
        bad += r_
        print(f"  chunk {i // CHUNK + 1}: {a} accepted, {r_} rejected")
        for x in (body.get("rejected") or [])[:3]:
            print(f"      rejected: {json.dumps(x)[:180]}")
    return ok, bad


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="python -m batchwatch.backfill",
        description="Send your own batch history to batchwatch.")
    p.add_argument("--provider", default="openai", choices=sorted(PROVIDERS))
    p.add_argument("--days", type=int, default=90)
    p.add_argument("--model", default=None,
                   help="model name, when the whole run is one model (openai)")
    p.add_argument("--only-models", default=None,
                   help="comma-separated allowlist; everything else is skipped")
    p.add_argument("--limit", type=int, default=5000)
    p.add_argument("--dry-run", action="store_true",
                   help="print every record that would be sent, and send nothing")
    a = p.parse_args(argv)

    fetch, mapper = PROVIDERS[a.provider]
    env_name = ENV_KEY[a.provider]
    provider_key = os.environ.get(env_name)
    bw_key = os.environ.get("BATCHWATCH_API_KEY")

    # THE DISCLOSURE COMES FIRST, every run, not just --dry-run. It is
    # not a formality: this tool reads a provider credential, and that
    # belongs on the screen of the person running it - not only in a
    # README they may not have read.
    print("batchwatch backfill")
    print(f"  reads:  {env_name} from the environment, to fetch YOUR job")
    print(f"          list at {a.provider}. The key stays on this machine")
    print("          and is never sent to batchwatch.")
    print("  sends:  start time, end time, model, endpoint, request count,")
    print("          status. Not prompts, not responses, not file contents.")
    print("  does NOT download your output files - they contain responses.")
    print()

    if not provider_key:
        print(f"{env_name} is not set.", file=sys.stderr)
        return 2
    if not bw_key and not a.dry_run:
        print("BATCHWATCH_API_KEY is not set. Get one at "
              f"{BATCHWATCH_URL}/#join, or run with --dry-run.", file=sys.stderr)
        return 2

    allow = None
    if a.only_models:
        allow = {m.strip() for m in a.only_models.split(",") if m.strip()}

    since = int(time.time()) - a.days * 86400
    print(f"fetching batch jobs from the last {a.days} days ...")
    jobs = fetch(provider_key, since, a.limit)
    print(f"  {len(jobs)} jobs in the list\n")

    records, skipped = [], {}
    for j in jobs:
        rec, why = mapper(j, a.model)
        if rec is None:
            skipped[why] = skipped.get(why, 0) + 1
            continue
        if allow is not None and rec["model"] not in allow:
            k = f"not in --only-models ({rec['model']})"
            skipped[k] = skipped.get(k, 0) + 1
            continue
        records.append(rec)

    if skipped:
        print("skipped:")
        for why, n in sorted(skipped.items(), key=lambda x: -x[1]):
            print(f"  {n:5d}  {why}")
        print()

    if not records:
        print("nothing to send.")
        return 0

    if a.dry_run:
        # EVERY record, not a sample. The front page's privacy argument
        # ("the box on the left is the entire submission") is only
        # credible if you can see YOUR OWN first.
        print(f"--dry-run: {len(records)} records would be sent to "
              f"{BATCHWATCH_URL}/v1/calls/complete\n")
        for rec in records:
            print("  " + json.dumps(rec, sort_keys=True))
        print("\nnothing was sent. Drop --dry-run to send.")
        return 0

    print(f"sending {len(records)} records in chunks of {CHUNK} ...")
    ok, bad = send(records, bw_key)
    print(f"\n{ok} accepted, {bad} rejected.")
    print(f"check your coverage: {BATCHWATCH_URL}/v1/keys/current")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())

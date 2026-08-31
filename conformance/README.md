# Client SDK conformance

Every batchwatch client library promises the **same surface**: ask for advice,
decide whether to batch, measure a call, spool offline, read your own
contributions, subscribe to outage alerts, and — the part the epic was named
after — run the batch for you with a **deadline guard** and a **poll loop**.

Nothing used to test that all nine SDKs actually *had* that surface. Each SDK
had its own good tests (fail-open, idempotency, no-content, spool, verdict
accuracy), but no test asked *"does every language expose the same thing?"* — so
a feature could land in Python, its card be closed in good faith, and the other
eight silently lag. That is precisely what happened: the poll loop and the
deadline guard shipped in **Python only** while the tracking card read as done
(Vikunja #305).

This directory is the durable fix.

## Files

| File | Role |
| --- | --- |
| [`manifest.json`](manifest.json) | The **declarative source of truth**: the capabilities the client contract promises, and — per language — the exact symbol that proves each one, plus any explicit, justified exemptions. |
| [`check.py`](check.py) | The **language-agnostic checker**: reads the manifest, greps each SDK's own source (and its own tests), fails on any unexplained gap. Tree-walk + regex only, no toolchains. |
| [`tests/test_check.py`](tests/test_check.py) | The checker's **self-test**, including the DoD positive control — remove a feature from one SDK and confirm the check goes red. |

## Running it

```bash
python clients/conformance/check.py            # verify; exit 1 on a gap
python clients/conformance/check.py --list      # print the full matrix
python clients/conformance/check.py --json       # machine-readable
python -m unittest discover -s clients/conformance/tests -p 'test_*.py'
```

CI runs both on every `clients/**` change (the `conformance` job in
[`.github/workflows/clients.yml`](../../.github/workflows/clients.yml)).

## The two rules that keep it honest

1. **Per-language patterns, never a loose cross-language match.** A loose
   `grep -ri subscribe` is exactly how a comment in one file read as an
   implementation in another. Each capability names a distinct symbol regex per
   language, matched only against that language's source roots — and, where a
   `test_detect` is given, also against its tests, because *presence is not
   behaviour* (#305 DoD item 3).

2. **Exemptions are explicit and justified.** A capability a language genuinely
   cannot or should not carry gets a keyed entry in `manifest.json`'s
   `exemptions` with a reason. A recorded exemption is fine; a **silent** gap is
   the defect this whole directory exists to stop. (There are currently none —
   C++ carries the full surface with a blocking, sleep-based poll loop.)

## Adding a language or a capability

- **New language** → add it to `languages` and `roots` in the manifest, then
  satisfy (or exempt) every capability. CI is red until you do.
- **New capability** → add it to `capabilities` with a detect pattern for every
  language, then implement it in all nine (or exempt with a reason). CI is red
  until you do.

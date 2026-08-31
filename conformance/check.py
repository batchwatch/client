#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Client SDK conformance check — the durable fix for card #305.

Every batchwatch client library promises the same surface. Nothing tested that
they actually all HAVE it, so a feature could land in Python, the card be closed
in good faith, and the other eight silently lag — which is exactly what happened
(the poll loop and deadline guard shipped in Python only). This script is the
guard that stops that recurring: it reads ``manifest.json`` — the declarative
list of promised capabilities — and, for each capability × language, greps that
SDK's OWN source for a language-specific symbol and that SDK's OWN tests for the
behaviour being exercised. An unexplained gap fails the build.

Design notes, each earned:

* **Per-language patterns, never a loose cross-language match.** The card is
  explicit: a loose ``grep -ri subscribe`` is what let a comment in one file
  read as an implementation in another. Every capability carries a distinct
  regex per language, matched only against that language's source roots.

* **Presence AND a test.** DoD item 3: "each is exercised by a test in its own
  language, not merely present in the source. Presence is exactly what let this
  drift." So a capability with a ``test_detect`` entry must ALSO be found in the
  language's test tree, not just its source.

* **Exemptions are explicit and justified.** A recorded exemption (with a
  reason, in the manifest) is fine; a silent gap is the defect. An exempt
  capability×language is reported as ``EXEMPT`` with its reason and does not
  fail.

* **Only tree-walk + regex.** No toolchains needed, so it runs anywhere the
  repo is checked out — the one job that can vet all nine languages on a runner
  that has none of their compilers installed.

Usage::

    python clients/conformance/check.py            # verify; exit 1 on a gap
    python clients/conformance/check.py --list      # print the full matrix
    python clients/conformance/check.py --json       # machine-readable result

Run from the repo root (or anywhere — paths in the manifest are repo-relative
and resolved against the repo root inferred from this file's location).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
MANIFEST = os.path.join(HERE, "manifest.json")

# Directories we never descend into when gathering a language's source/tests:
# build output, vendored deps, VCS. Keeping this tight means the grep sees only
# hand-written SDK code, so a stray match in a build artifact cannot mask a gap.
_SKIP_DIRS = frozenset([
    "node_modules", "target", "vendor", ".bundle", "bin", "obj",
    "dist", "build", "__pycache__", ".git", ".dart_tool", "packages",
])

# Per-language source-file extensions. A test file is any source file under a
# test root (plus Go's _test.go convention, handled separately).
_EXTS = {
    "python": (".py",),
    "typescript": (".ts",),
    "go": (".go",),
    "rust": (".rs",),
    "ruby": (".rb",),
    "php": (".php",),
    "java": (".java",),
    "dotnet": (".cs",),
    "cpp": (".cpp", ".hpp", ".h", ".cc"),
}


class Gap(Exception):
    pass


def _read_manifest():
    with open(MANIFEST, encoding="utf-8") as fh:
        return json.load(fh)


def _iter_files(roots, exts, *, want_tests, test_suffix=None):
    """Yield absolute paths of files under ``roots`` matching ``exts``.

    ``want_tests`` selects test files vs source files. A file is a "test" when
    its root is a test root (the caller passes only test roots then) OR — for Go,
    where source and test share a directory — its name ends with ``test_suffix``.
    """
    for root in roots:
        abs_root = os.path.join(REPO_ROOT, root)
        if not os.path.isdir(abs_root):
            continue
        for dirpath, dirnames, filenames in os.walk(abs_root):
            dirnames[:] = [d for d in dirnames if d not in _SKIP_DIRS]
            for name in filenames:
                if not name.endswith(exts):
                    continue
                if test_suffix is not None:
                    is_test = name.endswith(test_suffix)
                    if want_tests != is_test:
                        continue
                yield os.path.join(dirpath, name)


def _read_all_text(paths):
    chunks = []
    for p in paths:
        try:
            with open(p, encoding="utf-8", errors="replace") as fh:
                chunks.append(fh.read())
        except OSError:
            continue
    return "\n".join(chunks)


def _patterns(spec):
    """Normalise a detect/test_detect spec to a list of compiled regexes.

    A capability's ``detect`` for a language may be a single pattern (one symbol)
    or a LIST of patterns (e.g. subscribe/subscriptions/unsubscribe) — ALL of
    which must be present. This preserves the AND semantics: a language that has
    ``subscribe`` but not ``unsubscribe`` is not conformant.
    """
    if isinstance(spec, str):
        spec = [spec]
    return [re.compile(p) for p in spec]


def evaluate(manifest):
    """Return (rows, ok). rows: list of (cap_id, lang, status, detail)."""
    languages = manifest["languages"]
    roots = manifest["roots"]
    exemptions = manifest.get("exemptions", {})
    rows = []
    ok = True

    # Cache the concatenated source/test text per language so we read each file
    # once, not once per capability.
    src_cache, test_cache = {}, {}
    for lang in languages:
        r = roots[lang]
        exts = _EXTS[lang]
        suffix = r.get("test_suffix")
        # Source: the src roots, excluding Go's _test.go files.
        src_files = list(_iter_files(r["src"], exts, want_tests=False,
                                     test_suffix=suffix))
        # Tests: the test roots. For Go the test root == src root, so filter by
        # the _test.go suffix; for everyone else the test root is separate and
        # every file in it is a test.
        test_files = list(_iter_files(r["test"], exts, want_tests=True,
                                      test_suffix=suffix))
        src_cache[lang] = _read_all_text(src_files)
        test_cache[lang] = _read_all_text(test_files)

    for cap in manifest["capabilities"]:
        cap_id = cap["id"]
        detect = cap["detect"]
        test_detect = cap.get("test_detect", {})
        cap_exempt = exemptions.get(cap_id, {})
        for lang in languages:
            reason = cap_exempt.get(lang)
            if reason:
                rows.append((cap_id, lang, "EXEMPT", reason))
                continue

            src = src_cache[lang]
            missing = [pat.pattern for pat in _patterns(detect[lang])
                       if not pat.search(src)]
            if missing:
                ok = False
                rows.append((cap_id, lang, "MISSING",
                             "source has no " + ", ".join(missing)))
                continue

            tpat = test_detect.get(lang)
            if tpat:
                if not _patterns(tpat)[0].search(test_cache[lang]):
                    ok = False
                    rows.append((cap_id, lang, "UNTESTED",
                                 "no test matches /%s/" % tpat))
                    continue

            rows.append((cap_id, lang, "OK", ""))
    return rows, ok


_SYMBOL = {"OK": ".", "EXEMPT": "e", "MISSING": "X", "UNTESTED": "t"}


def _print_matrix(manifest, rows):
    languages = manifest["languages"]
    by_cap = {}
    for cap_id, lang, status, _ in rows:
        by_cap.setdefault(cap_id, {})[lang] = status
    width = max(len(c["id"]) for c in manifest["capabilities"])
    head = " " * (width + 2) + " ".join(l[:4].ljust(4) for l in languages)
    print(head)
    for cap in manifest["capabilities"]:
        cells = []
        for lang in languages:
            st = by_cap.get(cap["id"], {}).get(lang, "?")
            cells.append(_SYMBOL.get(st, "?").ljust(4))
        print(cap["id"].ljust(width + 2) + " ".join(cells))
    print("\nlegend: . OK   e EXEMPT (recorded)   X MISSING   t PRESENT-BUT-UNTESTED")


def main(argv=None):
    ap = argparse.ArgumentParser(description="Client SDK conformance check (#305)")
    ap.add_argument("--list", action="store_true",
                    help="print the full capability x language matrix")
    ap.add_argument("--json", action="store_true",
                    help="emit the result as JSON")
    args = ap.parse_args(argv)

    manifest = _read_manifest()
    rows, ok = evaluate(manifest)

    if args.json:
        print(json.dumps({
            "ok": ok,
            "rows": [{"capability": c, "language": l, "status": s,
                      "detail": d} for (c, l, s, d) in rows],
        }, indent=2))
        return 0 if ok else 1

    if args.list:
        _print_matrix(manifest, rows)
        print()

    problems = [r for r in rows if r[2] in ("MISSING", "UNTESTED")]
    exempt = [r for r in rows if r[2] == "EXEMPT"]
    for cap_id, lang, _status, reason in exempt:
        print("EXEMPT  %-20s %-11s — %s" % (cap_id, lang, reason))
    if not problems:
        n = len(manifest["capabilities"]) * len(manifest["languages"])
        print("conformance OK: %d capability x language cells satisfied "
              "(%d exempt)." % (n, len(exempt)))
        return 0
    print("\nCONFORMANCE FAILURES (%d):" % len(problems))
    for cap_id, lang, status, detail in problems:
        print("  %-8s %-20s %-11s %s" % (status, cap_id, lang, detail))
    print("\nEvery gap above must be implemented in that language, or given an "
          "explicit\nexemption with a reason in clients/conformance/manifest.json.")
    return 1


if __name__ == "__main__":
    sys.exit(main())

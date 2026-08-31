# -*- coding: utf-8 -*-
"""Self-test for the conformance checker (card #305 DoD item 1).

    "Positive control: remove a feature from one SDK and confirm the job goes
     red. A conformance check that has never failed is not known to work."

So this file does exactly that: it runs the real checker against the real repo
(it must be GREEN), then makes a temporary copy of the whole ``clients/`` tree
with one capability's symbol renamed out of one language, points the checker's
roots at the copy, and asserts the checker now reports that exact gap and exits
non-zero. It also proves the two subtler teeth: an implementation present in
SOURCE but with NO test still fails (DoD item 3), and a recorded EXEMPTION is
honoured rather than flagged.

Pure standard library so it runs on a bare runner (no pip)."""
from __future__ import annotations

import copy
import os
import re
import shutil
import sys
import tempfile
import unittest

# check.py lives one directory up (clients/conformance/); make it importable
# whether the tests are discovered from the repo root or from tests/ itself.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import check  # noqa: E402


class ConformanceCheckerTests(unittest.TestCase):
    def test_the_real_repo_is_conformant(self):
        """The live tree must pass — this is the check doing its day job."""
        manifest = check._read_manifest()
        rows, ok = check.evaluate(manifest)
        problems = [r for r in rows if r[2] in ("MISSING", "UNTESTED")]
        self.assertTrue(
            ok,
            "the repo is not conformant; gaps: %s"
            % [(c, l, s, d) for (c, l, s, d) in problems])

    def test_manifest_covers_every_declared_language(self):
        """Every capability must name a detect pattern for every language, so a
        new language cannot be added to the list and silently skip a row."""
        manifest = check._read_manifest()
        langs = set(manifest["languages"])
        for cap in manifest["capabilities"]:
            self.assertEqual(
                set(cap["detect"]), langs,
                "capability %r does not list every language in `detect`"
                % cap["id"])

    def _evaluate_against(self, manifest):
        rows, ok = check.evaluate(manifest)
        return rows, ok

    def test_removing_a_feature_from_one_sdk_goes_red(self):
        """The DoD positive control, run for real against a throwaway copy.

        We copy the whole clients/ tree, rename ``pub fn key_status`` out of the
        Rust client, repoint REPO_ROOT/the manifest roots at the copy, and assert
        the checker reports read_own/rust MISSING and would exit 1.
        """
        with tempfile.TemporaryDirectory() as tmp:
            # Copy the whole clients/ tree so relative roots resolve unchanged.
            dst_clients = os.path.join(tmp, "clients")
            shutil.copytree(os.path.join(check.REPO_ROOT, "clients"),
                            dst_clients)
            # Break ONE capability in ONE language: hide key_status in Rust.
            rust = os.path.join(dst_clients, "rust", "src", "client.rs")
            with open(rust, encoding="utf-8") as fh:
                text = fh.read()
            text2 = re.sub(r"pub fn key_status\b",
                           "pub fn key_status_REMOVED", text, count=1)
            self.assertNotEqual(text, text2, "fixture did not rename anything")
            with open(rust, "w", encoding="utf-8") as fh:
                fh.write(text2)

            manifest = check._read_manifest()
            old_root = check.REPO_ROOT
            try:
                check.REPO_ROOT = tmp
                rows, ok = self._evaluate_against(manifest)
            finally:
                check.REPO_ROOT = old_root

        self.assertFalse(ok, "the checker stayed green after a feature was removed")
        gap = [(c, l, s) for (c, l, s, _d) in rows
               if c == "read_own" and l == "rust"]
        self.assertEqual(gap, [("read_own", "rust", "MISSING")],
                         "the checker did not pinpoint the removed feature")

    def test_present_but_untested_still_fails(self):
        """DoD item 3: presence is not enough — a capability with a test_detect
        that no test satisfies is UNTESTED, and that fails."""
        with tempfile.TemporaryDirectory() as tmp:
            dst_clients = os.path.join(tmp, "clients")
            shutil.copytree(os.path.join(check.REPO_ROOT, "clients"),
                            dst_clients)
            # Wipe the read-own test in Python so the source symbol is still
            # present but no test exercises /v1/calls/mine.
            for name in os.listdir(os.path.join(dst_clients, "python", "tests")):
                if "read_own" in name:
                    os.remove(os.path.join(dst_clients, "python", "tests", name))

            manifest = check._read_manifest()
            old_root = check.REPO_ROOT
            try:
                check.REPO_ROOT = tmp
                rows, ok = self._evaluate_against(manifest)
            finally:
                check.REPO_ROOT = old_root

        self.assertFalse(ok)
        status = {(c, l): s for (c, l, s, _d) in rows}
        self.assertEqual(status[("read_own", "python")], "UNTESTED")

    def test_a_recorded_exemption_is_honoured(self):
        """An explicit, justified exemption is treated as satisfied — a recorded
        exemption is fine; only a SILENT gap is the defect."""
        manifest = copy.deepcopy(check._read_manifest())
        # Pretend cpp is exempt from partial_completion with a reason.
        manifest.setdefault("exemptions", {}).setdefault(
            "partial_completion", {})["cpp"] = "test exemption reason"
        rows, _ok = self._evaluate_against(manifest)
        cell = [(s, d) for (c, l, s, d) in rows
                if c == "partial_completion" and l == "cpp"]
        self.assertEqual(cell, [("EXEMPT", "test exemption reason")])


if __name__ == "__main__":
    unittest.main()

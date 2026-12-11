"""Golden output: the whole data of both generators on the test fixtures, compared as text with a file.

These tests fail on ANY change of data.json or backports/data.json content, key order included, and on any change of
the warnings printed while building. That is intended: a refactor must leave them green; a deliberate change of the
data shows up here as a diff, and that diff is what a reviewer reads. After a deliberate change, regenerate the files
and commit them with the change:

    REGENERATE_GOLDEN=1 python3 -m unittest discover -s .github/pr-dashboard/tests -k Golden
"""

import difflib
import json
import os
import unittest
from unittest import mock

import helpers as h  # noqa: E402  (helpers puts the generators on sys.path)
import backports as bp  # noqa: E402
import generate as g  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")


def warnings_of(fn):
    """(fn(), [the lines it printed to stderr])."""
    with h.warnings_printed() as warned:
        out = fn()
    return out, warned


def generate_output():
    """generate.build() on the two PR fixtures (exact durations; one PR per author count), pools read."""
    out = {}
    for name, nodes, now in (("exact", h.fixture_nodes, h.FIXTURE_NOW), ("authors", h.author_nodes, h.NOW)):
        with mock.patch.object(g, "fetch_pools", lambda *a: (sorted(h.FP), sorted(h.MT))), \
                mock.patch.object(g, "fetch_prs", lambda *a, nodes=nodes: nodes()):
            data, warnings = warnings_of(lambda now=now: g.build("t", "o", "r", now))
        out[name] = {"data": data, "warnings": warnings}
    return out


def backports_output():
    """backports.build() on the raw fixture: every board read, none read, one board failing the check, the search cap."""
    partial = h.raw_fixture(eligibility=h.EL)
    partial["boards"]["1.2"]["statusOptions"] = ["Todo", "Complete"]
    cases = (("boards", h.raw_fixture(eligibility=h.EL)), ("noBoards", h.raw_fixture("HTTP 403", eligibility=h.EL)),
             ("oneBoardUnread", partial), ("searchCap", h.raw_fixture(eligibility=h.EL) | {"eligibilityCount": 1001}))
    out = {}
    with h.boards_patch():
        for name, raw in cases:
            data, warnings = warnings_of(lambda raw=raw: bp.build(raw, h.NOW, fetch=h.fake_fetch))
            out[name] = {"data": data, "warnings": warnings}
    return out


class OutputGoldenTest(unittest.TestCase):
    def check(self, name, output):
        path = os.path.join(FIXTURES, name)
        text = json.dumps(output, indent=1) + "\n"
        if os.environ.get("REGENERATE_GOLDEN"):
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
        with open(path, encoding="utf-8") as f:
            want = f.read()
        if text != want:
            diff = "".join(difflib.unified_diff(want.splitlines(True), text.splitlines(True), name, "now", n=3))
            self.fail(f"the output differs from tests/fixtures/{name} (regenerate command in this file's docstring):\n"
                      + diff[:6000])

    def test_generate_data_and_warnings(self):
        self.check("golden_generate.json", generate_output())

    def test_backports_data_and_warnings(self):
        self.check("golden_backports.json", backports_output())


if __name__ == "__main__":
    unittest.main()

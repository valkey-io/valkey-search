"""Reading the bot's formats: sweep PR bodies, sweep and revert PRs, eligibility comments, and the boards' Status
field. A format that looks changed is a warning, not an empty answer.
"""

import unittest

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    BODY, BOT, ELIG, NOW, board_warning, boards_patch, comments_node, fake_fetch, raw_fixture, warnings_printed,
)
import backports as bp  # noqa: E402


# The release boards these tests are written for (helpers.TEST_BOARDS) replace backports.BOARDS while they run.
_boards = boards_patch()


def setUpModule():
    _boards.start()


def tearDownModule():
    _boards.stop()


class SweepBodyTest(unittest.TestCase):
    """parse_sweep_body(): the Applied, Skipped and Needs attention tables, and signs the format changed."""

    def test_sections(self):
        rows = bp.parse_sweep_body(BODY)
        self.assertEqual([r["number"] for r in rows["applied"]], [937, 626])
        self.assertEqual(rows["applied"][0]["title"], "Fix a | b parsing")
        self.assertEqual(rows["applied"][0]["detail"], "conflicts resolved by Claude Code")
        self.assertEqual([r["number"] for r in rows["skipped"]], [1485])
        self.assertEqual(rows["attention"][0]["outcome"], "skipped-conflict")
        self.assertIn("src/a.cc", rows["attention"][0]["detail"])

    def test_footer_ends_sections(self):
        rows = bp.parse_sweep_body(BODY)
        self.assertNotIn(9999, [r["number"] for sec in rows.values() for r in sec])

    def test_format_problems(self):
        def problems(body):
            out = []
            bp.parse_sweep_body(body, out)
            return out
        self.assertEqual(problems(BODY.replace("| not a pr | junk | x |\n", "")), [])
        self.assertEqual(problems(""), [])
        self.assertEqual(problems("## Applied\n\n| Source PR | Title | Detail |\n|---|---|---|\n"), [])  # empty section
        self.assertEqual(problems("## Applied\n| :--- | --- | ---: |\n"), [])
        self.assertTrue(any("unknown section" in p for p in problems("## Successful\n| #1 | t | d |")))
        self.assertTrue(any("no Applied" in p for p in problems("some text, no tables")))
        self.assertTrue(any("not understood" in p for p in problems("## Applied\n| PR 12 | t | d |")))
        self.assertTrue(any("not understood" in p for p in problems(BODY)))  # the junk row

    def test_odd_bodies(self):
        for body in (None, "", "no tables at all", "## Applied\n\n| Source PR | Title | Detail |\n|---|---|---|\n"):
            self.assertEqual(bp.parse_sweep_body(body), {"applied": [], "skipped": [], "attention": []})
        # Heading case and a missing trailing pipe.
        rows = bp.parse_sweep_body("## APPLIED\n| #12 | t | d\n## Other\n| #13 | t | d |")
        self.assertEqual([r["number"] for r in rows["applied"]], [12])

    def test_list_instead_of_table(self):
        out = []
        rows = bp.parse_sweep_body("## Applied\n\n- #12: fix a thing\n- #13: another\n\n## Skipped\n\nNone.\n", out)
        self.assertEqual(rows["applied"], [])
        self.assertEqual(out, ["applied has 2 lines with a #<number> outside a table row, not counted"])
        out = []
        bp.parse_sweep_body(BODY.replace("| not a pr | junk | x |\n", ""), out)
        self.assertEqual(out, [])  # the real format: no problem

    def test_loose_line_next_to_table_rows(self):
        table = "| Source PR | Title | Result |\n| --- | --- | --- |\n| #1 | one | ok |\n"
        out = []
        rows = bp.parse_sweep_body(f"## Applied\n{table}- #2: two\n", out)  # a list item next to the table
        self.assertEqual(([r["number"] for r in rows["applied"]], out),
                         ([1], ["applied has 1 line with a #<number> outside a table row, not counted"]))
        # Skipped and Needs attention the same way, also next to a table row that does not parse.
        out = []
        bp.parse_sweep_body(f"## Skipped\n{table}* #3 skipped\n## Needs attention\n{table}| x | y | z |\n#4 and #5\n", out)
        self.assertEqual(out, ["1 table row under attention not understood",
                               "skipped has 1 line with a #<number> outside a table row, not counted",
                               "attention has 1 line with a #<number> outside a table row, not counted"])
        # A header, a blank line or prose without #<number> stays valid; an unknown section is reported as such.
        out = []
        bp.parse_sweep_body(f"## Applied\n\n{table}\nAI resolution details are posted as comments.\n\n## Other\n- #9\n", out)
        self.assertEqual(out, ['unknown section "Other"'])


class SweepPrTest(unittest.TestCase):
    """release_of() and reverted_sweep(): which PRs are bot sweeps and which revert one."""

    def test_release_of(self):
        pr = {"headRefName": "agent/backport/sweep/1.3", "baseRefName": "1.3",
              "author": {"__typename": "Bot", "login": "valkeyrie-ops"}, "title": "[backport] Backport sweep for 1.3"}
        self.assertEqual(bp.release_of(pr), "1.3")
        # A person's fix PR into the sweep branch is not a sweep.
        self.assertIsNone(bp.release_of(pr | {"author": {"login": "someone"}}))
        # A person whose login starts with the bot's is not the bot.
        self.assertIsNone(bp.release_of(pr | {"author": {"__typename": "User", "login": "valkeyrie-ops-contributor"}}))
        self.assertIsNone(bp.release_of(pr | {"baseRefName": "agent/backport/sweep/1.3"}))
        self.assertIsNone(bp.release_of(pr | {"title": "Revert \"[backport] Backport sweep for 1.3\""}))

    def test_reverted_sweep(self):
        pr = {"headRefName": "revert-1152-agent/backport/sweep/1.2", "baseRefName": "1.2", "mergedAt": "2026-06-18T17:54:43Z"}
        self.assertEqual(bp.reverted_sweep(pr), (1152, "1.2"))
        self.assertIsNone(bp.reverted_sweep(pr | {"mergedAt": None}))  # an unmerged revert reverts nothing
        self.assertIsNone(bp.reverted_sweep(pr | {"baseRefName": "1.3"}))


class EligibilityTest(unittest.TestCase):
    """parse_eligibility() and suggestions(): the releases the bot's comments name."""

    def test_parse(self):
        self.assertEqual(bp.parse_eligibility(ELIG.format("`1.3`")), ["1.3"])
        self.assertEqual(bp.parse_eligibility(ELIG.format("`1.2`, `1.1` and `1.0`")), ["1.2", "1.1", "1.0"])
        self.assertEqual(bp.parse_eligibility(ELIG.format("`1.2` and `1.0`")), ["1.2", "1.0"])
        for bad in ("1.2", "`1.2`, `1.1`", "`1.2` or `1.0`", "`1.2` `1.0`"):
            self.assertIsNone(bp.parse_eligibility(ELIG.format(bad)), bad)
        self.assertIsNone(bp.parse_eligibility("text\n" + ELIG.format("`1.2`")))  # marker not first

    def test_suggestions(self):
        prs = [{"number": 1, "url": "https://x/1", "comments": {"totalCount": 2, "nodes": [
                   {"author": BOT, "body": ELIG.format("`1.2`")},
                   {"author": BOT, "body": ELIG.format("`1.1` and `1.0`")}]}},  # two comments: union
               {"number": 2, "url": "https://x/2", "comments": {"totalCount": 1, "nodes": [
                   {"author": {"__typename": "User", "login": "valkeyrie-ops-fan"}, "body": ELIG.format("`1.2`")}]}},
               {"number": 3, "url": "https://x/3", "comments": {"totalCount": 1, "nodes": [
                   {"author": BOT, "body": "<!-- valkey-ci-agent:backport-eligibility -->\nThis PR may be eligible for `1.2`."}]}},
               {"number": 4, "url": "https://x/4", "comments": {"totalCount": 1, "nodes": [{"author": BOT, "body": "Sweep note"}]}},
               {"number": 5, "url": "https://x/5", "comments": {"totalCount": 150, "nodes": [{"author": BOT, "body": "x"}]}}]
        got, problems = bp.suggestions(prs)
        self.assertEqual(got, {1: {"1.2", "1.1", "1.0"}})  # a person's marker comment does not count
        self.assertEqual([p["number"] for p in problems], [3, 5])
        self.assertIn("does not parse", problems[0]["problem"])

    def test_marker_drift_and_unread_comments(self):
        unmarked = "<!-- valkey-ci-agent:backport-suggestion -->\nThis PR looks eligible for backport to `1.2`."
        got, problems = bp.suggestions([comments_node(1, unmarked)])
        self.assertEqual(got, {})
        self.assertEqual([p["number"] for p in problems], [1])
        self.assertIn("marker", problems[0]["problem"])
        # 150 comments, one eligibility comment among the newest 100: an older one may name more releases.
        got, problems = bp.suggestions([comments_node(2, ELIG.format("`1.3`"), total=150)])
        self.assertEqual((got, [p["number"] for p in problems]), ({2: {"1.3"}}, [2]))
        # ... unless the comments read already name every release.
        got, problems = bp.suggestions([comments_node(3, ELIG.format("`1.3`, `1.2`, `1.1` and `1.0`"), total=150)])
        self.assertEqual(problems, [])
        # A sweep PR's long comment list is not a source PR's.
        got, problems = bp.suggestions([comments_node(4, "x", total=300, base="agent/backport/sweep/1.3")])
        self.assertEqual((got, problems), ({}, []))


class BoardFormatTest(unittest.TestCase):
    """board_problem(): a board whose Status field or values changed is not used, with a warning."""

    def test_status_options_checked_per_board(self):
        items = [{"number": 1, "status": "Done"}]
        self.assertIsNone(bp.board_problem(items, ["Todo", "To Be Backported", "Done"]))
        self.assertIn('"To be backported"', bp.board_problem(items, ["Done", "Backport requested"]))
        self.assertIn('"Done"', bp.board_problem([{"number": 1, "status": "To be backported"}], ["To be backported", "Shipped"]))
        self.assertIn("Status", bp.board_problem(items, None))
        # Through build: the board is not used and the page says so.
        raw = raw_fixture()
        raw["boards"]["1.3"]["statusOptions"] = ["Done", "Backport requested"]
        with warnings_printed() as warned:
            d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertIn("To be backported", d["boardProblems"]["1.3"])
        self.assertFalse(d["perRelease"]["1.3"]["boardRead"])
        self.assertEqual(warned, [board_warning("1.3", 69, d["boardProblems"]["1.3"])])

    def test_renamed_status_field(self):
        # fieldValueByName(name:"Status") returns null for every item when the field is renamed.
        raw = raw_fixture(board_items=[{"number": n, "status": None, "statusAt": None,
                                        "pr": {"number": n, "title": "t", "url": "https://x", "state": "MERGED",
                                               "mergedAt": "2026-12-09T00:00:00Z", "author": None}} for n in (1, 3)])
        with warnings_printed() as warned:
            d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertEqual(warned, [board_warning("1.3", 69, 'no PR on the board has a "Status" value '
                                                           "(the field may be missing or renamed)")])
        self.assertFalse(d["boardsRead"])
        self.assertIn("Status", d["boardProblems"]["1.3"])
        self.assertFalse(d["perRelease"]["1.3"]["boardRead"])
        self.assertIsNone(d["perRelease"]["1.3"]["marked"])
        self.assertNotIn("waiting", {r["state"] for r in d["rows"]})
        self.assertNotIn("backported", {r["state"] for r in d["rows"]})

    def test_renamed_status_values(self):
        raw = raw_fixture(board_items=[{"number": 3, "status": "Backport me", "statusAt": None,
                                        "pr": {"number": 3, "title": "t", "url": "https://x", "state": "MERGED",
                                               "mergedAt": "2026-12-09T00:00:00Z", "author": None}}])
        with warnings_printed() as warned:
            d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertEqual(warned, [board_warning("1.3", 69, 'no PR on the board has board status "To be backported" or '
                                                           '"Done" (the Status values may have been renamed)')])
        self.assertIn("renamed", d["boardProblems"]["1.3"])
        self.assertFalse(d["perRelease"]["1.3"]["boardRead"])


if __name__ == "__main__":
    unittest.main()

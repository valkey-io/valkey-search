"""backports.fetch_raw() and build(): what is read from GitHub, and the page data built from it."""

import unittest
from unittest import mock

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    BOT, EL, ELIG, NO_BOARDS_WARNING, NOW, TEST_BOARDS, FakeApi, auto_comment, boards_patch, card, comments_node,
    fake_fetch, node, raw_fixture, review, user, warnings_printed,
)
import backports as bp  # noqa: E402
import generate  # noqa: E402


# The release boards these tests are written for (helpers.TEST_BOARDS) replace backports.BOARDS while they run.
_boards = boards_patch()


def setUpModule():
    _boards.start()


def tearDownModule():
    _boards.stop()


class BuildTest(unittest.TestCase):
    """build(): rows, release summaries, open sweeps and recently backported from the raw answers."""

    def test_with_board(self):
        d = bp.build(raw_fixture(eligibility=EL), NOW, fetch=fake_fetch)
        self.assertTrue(d["boardsRead"])
        states = {(r["number"], r["release"]): r["state"] for r in d["rows"]}
        self.assertEqual(states, {(1, "1.3"): "backported", (2, "1.3"): "open-sweep", (3, "1.3"): "waiting",
                                  (5, "1.3"): "not-merged", (8, "1.3"): "suggested", (8, "1.2"): "suggested"})
        per = d["perRelease"]["1.3"]
        self.assertEqual((per["states"]["waiting"], per["states"]["not-merged"]), (1, 1))
        self.assertEqual(per["recentBackported"], 1)
        self.assertEqual(per["doneOutOfScope"], 1)  # #7: Done card, nothing else
        self.assertEqual(d["recent"], [{"number": 1, "release": "1.3"}])
        self.assertEqual(d["openSweeps"][0]["number"], 51)
        self.assertEqual(d["openSweeps"][0]["applied"], [2])
        self.assertEqual(d["openSweeps"][0]["fixes"], [4])
        self.assertEqual([(f["number"], f["sweep"]) for f in d["sweepFixes"]], [(4, 51)])
        self.assertEqual(per["states"]["open-sweep"], 1)
        url = {r["number"]: r["url"] for r in d["rows"]}
        self.assertEqual(url[5], "https://github.com/o/r/pull/5")  # a non-https URL never reaches an href

    def test_degrades_without_board(self):
        d = bp.build(raw_fixture("HTTP 403 reading project 69", eligibility=EL), NOW, fetch=fake_fetch)
        self.assertFalse(d["boardsRead"])
        self.assertIn("403", d["boardError"])
        per = d["perRelease"]["1.3"]
        self.assertIsNone(per["marked"])
        self.assertFalse(per["boardRead"])
        states = {(r["number"], r["release"]): r["state"] for r in d["rows"]}
        self.assertEqual(states, {(1, "1.3"): "merged", (2, "1.3"): "open-sweep", (8, "1.3"): "suggested", (8, "1.2"): "suggested"})
        self.assertEqual(d["recent"], [])

    def test_sweep_body_drift(self):
        raw = raw_fixture()
        raw["sweeps"][0]["body"] = "## Successful\n| #1 | t | |\n"
        with warnings_printed() as warned:
            d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertEqual([w["number"] for w in d["sweepWarnings"]], [50])
        self.assertTrue(any("Successful" in p for p in d["sweepWarnings"][0]["problems"]))
        self.assertEqual(warned, ['warning: sweep #50 (1.3, merged) body: unknown section "Successful"; '
                                  "no Applied, Skipped or Needs attention section"])
        raw["sweeps"][0]["body"] = "## Applied\n\n| Source PR | Title | Detail |\n|---|---|---|\n"
        with warnings_printed() as warned:
            self.assertEqual(bp.build(raw, NOW, fetch=fake_fetch)["sweepWarnings"], [])  # an empty section is valid
        self.assertEqual(warned, [])

    def test_eligibility_drift(self):
        bad = [{"number": 9, "url": "https://x/9", "comments": {"totalCount": 1, "nodes": [
            {"author": BOT, "body": "<!-- valkey-ci-agent:backport-eligibility -->\nEligible: 1.2"}]}}]
        with warnings_printed() as warned:
            d = bp.build(raw_fixture(eligibility=bad), NOW, fetch=fake_fetch)
        self.assertEqual([w["number"] for w in d["eligibilityWarnings"]], [9])
        self.assertEqual(warned, ["warning: PR #9: the bot's eligibility comment does not parse"])

    def test_search_cap_is_reported(self):
        raw = raw_fixture() | {"eligibilityCount": 1001}
        with warnings_printed() as warned:
            d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertTrue(any("at most 1000" in w["problem"] for w in d["eligibilityWarnings"]))
        # The warning is about the search, not a PR: no "PR #None".
        self.assertEqual(warned, ["warning: the search for merged PRs found 1001 but returns at most 1000, "
                                  "so some PRs' comments were not read"])

    def test_closed_only_caveat_does_not_expire(self):
        raw = raw_fixture()
        raw["sweeps"].append(dict(raw["sweeps"][0], number=52, state="CLOSED", mergedAt=None, closedAt="2026-01-02T00:00:00Z",
                                  body="## Applied\n| #9 | old | |\n"))
        raw["boards"]["1.3"]["items"].append({"number": 9, "status": "Done", "statusAt": "2026-01-03T00:00:00Z",
                                              "pr": {"number": 9, "title": "t9", "url": "https://x/9", "state": "MERGED",
                                                     "mergedAt": "2025-12-01T00:00:00Z", "baseRefName": "main", "author": None}})
        d = bp.build(raw, NOW, fetch=fake_fetch)
        per = d["perRelease"]["1.3"]
        self.assertEqual((per["closedOnlyBackported"], per["recentBackported"]), (1, 1))
        self.assertIn({"number": 9, "release": "1.3"}, d["recent"])  # Done 341 days ago, still listed

    def test_boards_read_needs_every_configured_board(self):
        raw = raw_fixture()
        del raw["boards"]["1.1"]
        d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertEqual((d["boardsRead"], d["overview"]["boardsRead"], d["overview"]["unreadBoards"]), (False, False, ["1.1"]))

    def test_open_sweeps_are_read_with_the_review_fields(self):
        """Open sweep PRs are read by number with generate.PR_FIELDS, the fields shape() reads on the reviewers page."""
        asked = []
        bp.build(raw_fixture(), NOW, fetch=lambda nums, fields: asked.append(fields) or fake_fetch(nums, fields))
        self.assertIn(generate.PR_FIELDS, asked)
        f = generate.PR_FIELDS
        self.assertEqual(f.count("{"), f.count("}"))
        self.assertIn("nodes {" + f + "}", generate.PR_QUERY)
        # The connection sizes in the query are the constants the truncation flags compare with.
        for conn, size in (("reviewRequests(first:", generate.REQ_MAX), ("reviews(last:", generate.REVIEWS_MAX),
                           ("comments(first:", generate.COMMENTS_MAX), ("recentComments: comments(last:", generate.RECENT_MAX),
                           ("recentCommits: commits(last:", generate.COMMITS_READ),
                           ("timelineItems(itemTypes:[REVIEW_REQUESTED_EVENT], last:", generate.EVENTS_MAX)):
            self.assertIn(f"{conn}{size})", f)

    def test_open_sweep_rows_use_the_pools_fallback(self):
        """Without the pools file, an open sweep row is shaped as the reviewers page shapes it (pools_known=False):
        a current approval by the auto-assigned maintainer is a plain "reviewer" approval, not a maintainer one."""
        sweep_node = node(51, author="valkeyrie-ops", comments=[auto_comment(mt="maint")],
                          reviews=[review(user("maint"), "APPROVED", "2026-11-02T00:00:00Z")])

        def fetch(nums, fields):
            return {**fake_fetch(nums, fields), **({51: sweep_node} if 51 in nums else {})}

        def row(pools, token="t"):
            with mock.patch.object(generate, "fetch_pools", lambda *a: pools):
                d = bp.build(raw_fixture(), NOW, token=token, owner="o", repo="r", fetch=fetch)
            (p,) = [p for p in d["openSweeps"] if p["number"] == 51]
            self.assertIs(d["poolsMissing"], pools is None or token is None)
            return p["stage"], p["approvals"], [r["approvalTag"] for r in p["reviewers"]]

        self.assertEqual(row(([], ["maint"])), ("merge", ["maintainer"], ["maintainer"]))
        fallback = generate.shape(sweep_node, set(), set(), NOW, pools_known=False)
        want = (fallback["stage"], fallback["approvals"], [r["approvalTag"] for r in fallback["reviewers"]])
        self.assertEqual(want, ("reviewer", ["reviewer"], ["reviewer"]))
        self.assertEqual(row(None), want)  # the pools file could not be read
        self.assertEqual(row(None, token=None), want)  # no token: the pools file is not read at all


class FetchTest(unittest.TestCase):
    """fetch_raw() and fetch_board(): the searches, the reads by number, and the boards."""

    def test_comments_found_by_the_merged_pr_search(self):
        # #20 carries the bot's comment and was merged in the window; a commenter: search would not return it.
        api = FakeApi([comments_node(20, ELIG.format("`1.3`"))], {})
        with api, warnings_printed() as warned:
            raw = bp.fetch_raw("t", "o", "r", None, NOW)
        self.assertEqual(warned, [NO_BOARDS_WARNING])
        self.assertEqual(api.searches[-1], "repo:o/r is:pr is:merged base:main merged:>=2026-08-12")
        self.assertFalse(any("commenter:" in q for q in api.searches))
        raw["repo"] = "o/r"
        d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertEqual({(r["number"], r["release"]): r["state"] for r in d["rows"]}, {(20, "1.3"): "suggested"})
        self.assertEqual((d["windowDays"], d["windowFrom"]), (120, "2026-08-12"))

    def test_older_tracked_pr_gets_its_comments_read(self):
        # #30 was merged before the window and has a marked card on 1.3; its comment suggests 1.2 as well.
        # #31 is older, has only a Done card, so nothing tracks it and its comments are not read.
        boards = {n: {"options": ["Todo", "To be backported", "Done"], "items": []} for n in TEST_BOARDS.values()}
        boards[69]["items"] = [card(30, "To be backported"), card(31, "Done")]
        api = FakeApi([], {30: comments_node(30, ELIG.format("`1.3` and `1.2`")),
                           31: comments_node(31, ELIG.format("`1.3`"))}, boards)
        with api:
            raw = bp.fetch_raw("t", "o", "r", "board-token", NOW)
        self.assertEqual(api.number_reads, [[30]])
        raw["repo"] = "o/r"
        d = bp.build(raw, NOW, fetch=fake_fetch)
        states = {(r["number"], r["release"]): r["state"] for r in d["rows"]}
        self.assertEqual(states, {(30, "1.3"): "waiting", (30, "1.2"): "suggested"})
        self.assertEqual((d["eligibilityWindowPRs"], d["eligibilityExtraPRs"]), (0, 1))

    def test_empty_project_token_gives_the_no_boards_page(self):
        api = FakeApi([], {})
        with api, warnings_printed() as warned:
            raw = bp.fetch_raw("t", "o", "r", "", NOW)
        self.assertEqual((api.board_calls, raw["boardError"]), ([], bp.NO_PROJECT_TOKEN))
        self.assertEqual(warned, [NO_BOARDS_WARNING])

    def test_board_permission_degrades(self):
        def fake_request(url, token, body=None, attempts=3):
            return {"data": {"organization": {"projectV2": None}},
                    "errors": [{"type": "FORBIDDEN", "message": "Resource not accessible by integration"}]}
        old = generate.request
        generate.request = fake_request
        try:
            with self.assertRaises(bp.BoardUnavailable):
                bp.fetch_board("t", 69, "o/r")
        finally:
            generate.request = old

    def test_board_other_error_fails(self):
        def fake_request(url, token, body=None, attempts=3):
            return {"errors": [{"type": "SOMETHING_ELSE", "message": "boom"}]}
        old = generate.request
        generate.request = fake_request
        try:
            with self.assertRaises(RuntimeError):
                bp.fetch_board("t", 69, "o/r")
        finally:
            generate.request = old


class ReleaseBoardsTest(unittest.TestCase):
    """BOARDS (release -> project number) is the only place a release board is configured."""

    def test_every_configured_release_is_read_and_listed(self):
        boards = {n: {"options": ["Todo", bp.MARKED_LABEL, bp.DONE_LABEL], "items": []} for n in bp.BOARDS.values()}
        api = FakeApi([comments_node(8, ELIG.format("`9.9`"))], {}, boards)
        with api:
            raw = bp.fetch_raw("t", "o", "r", "board-token", NOW)
        self.assertEqual(api.board_calls, list(bp.BOARDS.values()))  # one read per configured board
        raw["repo"] = "o/r"
        d = bp.build(raw, NOW, fetch=fake_fetch)
        per = d["perRelease"]
        self.assertEqual({rel: per[rel]["project"] for rel in bp.BOARDS}, bp.BOARDS)
        self.assertTrue(all(per[rel]["boardRead"] for rel in bp.BOARDS))
        # A release the bot names that has no board: listed, never read, and not counted as an unread board.
        self.assertEqual((per["9.9"]["project"], per["9.9"]["boardRead"]), (None, False))
        self.assertEqual((d["boardsRead"], d["overview"]["unreadBoards"]), (True, []))


if __name__ == "__main__":
    unittest.main()

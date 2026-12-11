"""Which (source PR, release) pairs are tracked, and the state of each: tracked_pairs(), pair_state() and classify().
"""

import unittest
from unittest import mock

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    MERGED_SRC, boards_patch, cards, raw_fixture, sweep,
)
import backports as bp  # noqa: E402


# The release boards these tests are written for (helpers.TEST_BOARDS) replace backports.BOARDS while they run.
_boards = boards_patch()


def setUpModule():
    _boards.start()


def tearDownModule():
    _boards.stop()


class StatesTest(unittest.TestCase):
    """pair_state(): the first rule that applies, as numbered in its docstring."""

    def st(self, sweeps, status, reverts=None, sources=None, suggested=None):
        out = bp.classify(sweeps, reverts or {}, status, sources, suggested)
        return {k: (v["state"], v["sweep"]) for k, v in out.items()}, out

    def test_rules(self):
        sweeps = [
            sweep(10, "1.2", "merged", "2026-06-01T00:00:00Z", applied=[1, 2]),
            sweep(11, "1.2", "merged", "2026-06-05T00:00:00Z", applied=[3]),
            sweep(12, "1.2", "closed", "2026-06-06T00:00:00Z", applied=[4, 5]),
            sweep(13, "1.2", "open", "2026-06-07T00:00:00Z", applied=[6, 2], attention=[7], skipped=[8]),
            sweep(14, "1.2", "merged", "2026-06-08T00:00:00Z", applied=[9]),
        ]
        status = {"1.2": cards(n20="To be backported", n6="To be backported", n5="Done", n9="Done", n3="Todo")}
        got, out = self.st(sweeps, status, reverts={11: {"number": 99}})
        got = {n: v for (n, rel), v in got.items()}
        self.assertEqual(got[1], ("merged", 10))       # merged sweep, card not Done: not backported
        self.assertEqual(got[2], ("open-sweep", 13))   # open sweep wins over an older merged one
        self.assertEqual(got[3], ("reverted", 11))
        self.assertEqual(out[(3, "1.2")]["revert"], 99)
        self.assertEqual(got[4], ("closed", 12))
        self.assertEqual(got[5], ("backported", None))  # closed sweep, card Done
        self.assertEqual(out[(5, "1.2")]["closedOnly"], [12])
        self.assertEqual(got[6], ("open-sweep", 13))
        self.assertEqual(got[7], ("attention", 13))
        self.assertEqual(got[8], ("skipped", 13))
        self.assertEqual(got[9], ("backported", 14))
        self.assertIsNone(out[(9, "1.2")]["closedOnly"])
        self.assertEqual(got[20], ("waiting", None))
        self.assertTrue(out[(6, "1.2")]["marked"])
        self.assertFalse(out[(1, "1.2")]["marked"])

    def test_done_beats_open_sweep(self):
        # #568 on 1.1: Needs attention in the open sweep, card Done.
        sweeps = [sweep(13, "1.1", "open", "2026-06-07T00:00:00Z", applied=[1], attention=[2], skipped=[3])]
        got, _ = self.st(sweeps, {"1.1": cards(n1="Done", n2="Done", n3="Done")})
        self.assertEqual({k[0]: v[0] for k, v in got.items()}, {1: "backported", 2: "backported", 3: "backported"})

    def test_done_beats_reverted(self):
        got, out = self.st([sweep(11, "1.2", "merged", "2026-06-05T00:00:00Z", applied=[3])],
                           {"1.2": cards(n3="Done")}, reverts={11: {"number": 99}})
        self.assertEqual(got[(3, "1.2")], ("backported", None))
        self.assertIsNone(out[(3, "1.2")]["closedOnly"])  # it was in a merged sweep, not only a closed one

    def test_unmerged_source(self):
        # #1291 on 1.2: closed without merging, card "To be backported".
        status = {"1.2": cards(n1="To be backported", n2="To be backported", n3="To be backported")}
        sources = {1: {"state": "CLOSED", "mergedAt": None}, 2: {"state": "OPEN", "mergedAt": None}, 3: MERGED_SRC}
        got, _ = self.st([], status, sources=sources)
        self.assertEqual({k[0]: v[0] for k, v in got.items()}, {1: "not-merged", 2: "not-merged", 3: "waiting"})
        # Source state unknown (not read): stays waiting rather than guessing.
        got, _ = self.st([], {"1.2": cards(n4="To be backported")})
        self.assertEqual(got[(4, "1.2")][0], "waiting")
        # An unmerged source PR that a merged sweep lists keeps the sweep's word.
        got, _ = self.st([sweep(5, "1.2", "merged", "2026-06-01T00:00:00Z", applied=[6])], {"1.2": {}},
                         sources={6: {"state": "CLOSED", "mergedAt": None}})
        self.assertEqual(got[(6, "1.2")][0], "merged")

    def test_sweep_fix(self):
        # #1672: merged into agent/backport/sweep/1.1, listed under Applied in open #1095, no card.
        fix = {"state": "MERGED", "mergedAt": "2026-07-01T00:00:00Z", "baseRefName": "agent/backport/sweep/1.1"}
        sweeps = [sweep(1095, "1.1", "open", "2026-06-02T00:00:00Z", applied=[1672, 631])]
        got, _ = self.st(sweeps, {"1.1": cards(n631="To be backported")}, sources={1672: fix, 631: MERGED_SRC})
        self.assertEqual(got[(1672, "1.1")], ("sweep-fix", 1095))
        self.assertEqual(got[(631, "1.1")], ("open-sweep", 1095))
        # Even with a Done card it is a fix to the sweep, not a backport.
        got, _ = self.st(sweeps, {"1.1": cards(n1672="Done")}, sources={1672: fix})
        self.assertEqual(got[(1672, "1.1")][0], "sweep-fix")

    def test_suggestions(self):
        sugg = {1: {"1.2"}, 2: {"1.2"}, 3: {"1.2"}, 4: {"1.2"}, 5: {"2.0"}, 6: {"1.2", "1.1"}}
        status = {"1.2": cards(n2="To be backported", n3="Done", n4="In progress", n6="Done"), "1.1": {}}
        got, out = self.st([], status, sources={n: MERGED_SRC for n in range(1, 7)}, suggested=sugg)
        self.assertEqual(got[(1, "1.2")][0], "suggested")   # no card
        self.assertEqual(got[(2, "1.2")][0], "waiting")     # card marked
        self.assertEqual(got[(3, "1.2")][0], "backported")  # card Done
        self.assertEqual(got[(4, "1.2")][0], "other-status")  # on the board in another status
        self.assertEqual(got[(5, "2.0")][0], "suggested")   # no board for 2.0
        self.assertFalse(out[(5, "2.0")]["boardRead"])
        self.assertEqual(got[(6, "1.1")][0], "suggested")   # #1396: Done on one board, no card on another
        self.assertEqual(got[(6, "1.2")][0], "backported")
        self.assertTrue(out[(1, "1.2")]["suggested"])

    def test_done_alone_is_not_tracked(self):
        got, _ = self.st([], {"1.3": cards(n1="Done", n2="Todo")})
        self.assertEqual(got, {})

    def test_two_releases_two_rows(self):
        sweeps = [sweep(1, "1.2", "open", "2026-06-01T00:00:00Z", applied=[5]),
                  sweep(2, "1.3", "merged", "2026-06-01T00:00:00Z", applied=[5])]
        got, _ = self.st(sweeps, None)
        self.assertEqual(got[(5, "1.2")][0], "open-sweep")
        self.assertEqual(got[(5, "1.3")][0], "merged")

    def test_without_boards(self):
        sweeps = [sweep(1, "1.2", "closed", "2026-06-01T00:00:00Z", applied=[5]),
                  sweep(2, "1.2", "merged", "2026-06-02T00:00:00Z", applied=[6])]
        got, out = self.st(sweeps, None, suggested={7: {"1.2"}})
        self.assertEqual(got[(5, "1.2")][0], "closed")
        self.assertEqual(got[(6, "1.2")][0], "merged")      # never "backported" without the board
        self.assertEqual(got[(7, "1.2")][0], "suggested")
        self.assertIsNone(out[(5, "1.2")]["marked"])
        self.assertFalse({"waiting", "backported"} & {v[0] for v in got.values()})

    def test_reverted_then_carried_again(self):
        sweeps = [sweep(1, "1.2", "merged", "2026-06-01T00:00:00Z", applied=[5]),
                  sweep(2, "1.2", "merged", "2026-06-03T00:00:00Z", applied=[5])]
        got, _ = self.st(sweeps, None, reverts={1: {"number": 3}})
        self.assertEqual(got[(5, "1.2")], ("merged", 2))


class TrackedPairsTest(unittest.TestCase):
    """tracked_pairs(): the one definition of a tracked pair."""

    def test_tracked_pairs_is_the_one_definition(self):
        """fetch_raw() reads the comments of the PRs tracked_numbers() names, and classify() makes a row of every
        pair tracked_pairs() names: widening the rule in tracked_pairs() widens both."""
        raw = raw_fixture()
        on_board = {rel: {it["number"]: it for it in b["items"]} for rel, b in raw["boards"].items()}
        sweeps = [{"release": bp.release_of(pr), "rows": bp.parse_sweep_body(pr["body"])} for pr in raw["sweeps"]]
        pairs = bp.tracked_pairs(sweeps, on_board, {})
        self.assertEqual(bp.tracked_numbers(raw["sweeps"], raw["boards"]), {n for n, _ in pairs})
        self.assertEqual(pairs, {(1, "1.3"), (2, "1.3"), (4, "1.3"), (3, "1.3"), (5, "1.3")})  # not #7: Done only
        full = [dict(s, number=i, state="merged", at="x") for i, s in enumerate(sweeps)]
        self.assertEqual(set(bp.classify(full, {}, on_board)), pairs)
        with mock.patch.object(bp, "tracked_pairs", lambda *a: pairs | {(99, "1.3")}):
            self.assertIn(99, bp.tracked_numbers(raw["sweeps"], raw["boards"]))
            self.assertIn((99, "1.3"), bp.classify(full, {}, on_board))


if __name__ == "__main__":
    unittest.main()

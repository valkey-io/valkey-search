"""The aggregates of data.json: summarize(), people() (the reviewer queues), authors(), and the exact durations beside
the rounded ones.
"""

import unittest
from datetime import datetime, timezone

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    AUTHOR_COUNTS, D, FP, MT, NOW, author_data, author_nodes, fixture_data, node, review, user,
)
import generate as g  # noqa: E402


class SummaryTest(unittest.TestCase):
    """summarize(): the top-level counts; which groups overlap and which add up to the open PRs."""

    def shape(self, n):
        return g.shape(n, FP, MT, NOW)

    def test_idle_buckets_compare_unrounded(self):
        # 7.04 and 6.96 days both round to 7.0; only the first is over 7.
        prs = [self.shape(node(number=n, created=c, committed=c))
               for n, c in ((1, "2026-12-02T23:00:00Z"), (2, "2026-12-03T01:00:00Z"))]
        self.assertEqual([p["idleDays"] for p in prs], [7.0, 7.0])
        self.assertEqual(g.summarize(prs, NOW)["idleHuman"][">7d"], 1)

    def test_idle_ranges_exclusive_and_sum_to_open(self):
        # Idle exactly 7, 14 and 30 days, a hair over each, 0 and 100 days.
        idle_days = (0, 7, 7.01, 14, 14.01, 30, 30.01, 100)
        prs = []
        for i, d in enumerate(idle_days):
            ts = datetime.fromtimestamp(NOW.timestamp() - d * 86400, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            prs.append(self.shape(node(number=i, created=ts, committed=ts)))
        s = g.summarize(prs, NOW)
        self.assertEqual(s["idleHumanRanges"], {"<=7d": 2, "7-14d": 2, "14-30d": 2, ">30d": 2})
        self.assertEqual(sum(s["idleHumanRanges"].values()), s["open"])
        self.assertEqual(s["idleHuman"], {">7d": 6, ">14d": 4, ">30d": 2})  # cumulative figures unchanged
        self.assertEqual(s["idleHumanRanges"][">30d"], s["idleHuman"][">30d"])

    def test_failing_and_conflict_overlap_count(self):
        prs = [self.shape(node(number=1, rollup="FAILURE", mergeable="CONFLICTING")),
               self.shape(node(number=2, rollup="FAILURE")), self.shape(node(number=3, mergeable="CONFLICTING"))]
        s = g.summarize(prs, NOW)
        self.assertEqual((s["failing"], s["conflicts"], s["failingAndConflict"]), (2, 2, 1))

    def test_turns_add_up_and_tag_counts(self):
        rv = lambda who, st: review(user(who), st, D(5))
        prs = [g.shape(node(number=n, **kw), FP, MT, NOW) for n, kw in enumerate([
            dict(reviews=[rv("mt1", "APPROVED"), rv("fp1", "APPROVED")]), dict(reviews=[rv("fp1", "APPROVED")]),
            dict(reviews=[rv("zed", "APPROVED")]), dict(draft=True), dict()], 1)]
        s = g.summarize(prs, NOW)
        self.assertEqual(s["stages"], {"draft": 1, "merge": 1, "author": 0, "first": 1, "reviewer": 2})
        self.assertEqual(sum(s["stages"].values()), s["open"])
        self.assertEqual(s["approvalTags"], {"maintainer": 1, "first-pass": 2, "reviewer": 1})
        self.assertEqual((s["approvalTagsFirstPassOrReviewer"], s["approvalTagsMaintainerAndOther"]), (3, 1))
        self.assertEqual(s["stages"]["first"], s["noHumanReview"])

    def test_two_non_maintainer_tags_count_one_pr(self):
        rv = lambda who: review(user(who), "APPROVED", D(5))
        prs = [g.shape(node(number=1, reviews=[rv("fp1"), rv("zed")]), FP, MT, NOW),
               g.shape(node(number=2, reviews=[rv("zed")]), FP, MT, NOW)]
        self.assertEqual(prs[0]["approvals"], ["first-pass", "reviewer"])
        s = g.summarize(prs, NOW)
        self.assertEqual(s["approvalTags"], {"maintainer": 0, "first-pass": 1, "reviewer": 2})
        # A PR with both non-maintainer tags is one PR, not two.
        self.assertEqual((s["approvalTagsFirstPassOrReviewer"], s["approvalTagsMaintainerAndOther"]), (2, 0))

    def test_turn_values(self):
        # The old stages of the same fixture were review, review, approved, draft.
        d = fixture_data()
        self.assertEqual([(p["number"], p["stage"], p["approvals"]) for p in d["prs"]],
                         [(1, "first", []), (2, "reviewer", []), (3, "reviewer", ["first-pass"]), (4, "draft", [])])
        # #2: mt1 commented, then the head commit (no linked user, so the author's) answered it.
        self.assertEqual(d["summary"]["stages"], {"draft": 1, "merge": 0, "author": 0, "first": 1, "reviewer": 2})


class PeopleTest(unittest.TestCase):
    """people(): one queue per reviewer, its waits and counts."""

    def test_queue_rows_repeat_the_reviewer_row(self):
        """A person's queue entry is the reviewer row minus login and pool (PERSON_ROW_FIELDS): a field added to the
        reviewer row fails here until it is added to PERSON_ROW_FIELDS or named as left out."""
        p = g.shape(node(requested=[user("fp1")], reviews=[review(user("fp1"), "COMMENTED", "2026-11-02T00:00:00Z")]),
                    FP, MT, NOW)
        row = g.people([p], sorted(FP), sorted(MT))[0]["prs"][0]
        self.assertEqual(list(row), ["number", *g.PERSON_ROW_FIELDS])
        self.assertEqual(set(p["reviewers"][0]) - set(g.PERSON_ROW_FIELDS), {"login", "pool"})
        self.assertEqual({k: row[k] for k in g.PERSON_ROW_FIELDS}, {k: p["reviewers"][0][k] for k in g.PERSON_ROW_FIELDS})

    def test_waits_only_over_requested_rows(self):
        n1 = node(number=1, requested=[user("fp1")], events=[(user("fp1"), "2026-11-30T00:00:00Z")])
        n2 = node(number=2, reviews=[review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")])
        n3 = node(number=3, reviews=[review(user("fp1"), "APPROVED", "2026-12-01T00:00:00Z")])
        prs = [g.shape(n, FP, MT, NOW) for n in (n1, n2, n3)]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        self.assertEqual((u["total"], u["awaiting"], u["requestedNow"]), (3, 2, 1))
        self.assertEqual((u["oldestWait"], u["medianWait"]), (10.0, 10.0))
        self.assertEqual([r["number"] for r in u["prs"]], [1, 2, 3])  # requested, not re-requested, reviewed

    def test_drafts_left_out_of_waits(self):
        n1 = node(number=1, requested=[user("fp1")], events=[(user("fp1"), "2026-11-30T00:00:00Z")])
        n2 = node(number=2, draft=True, requested=[user("fp1")], events=[(user("fp1"), "2026-09-01T00:00:00Z")])
        n3 = node(number=3, draft=True, requested=[user("fp1")])  # no request date, but a draft
        prs = [g.shape(n, FP, MT, NOW) for n in (n1, n2, n3)]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        self.assertEqual((u["awaiting"], u["requestedNow"]), (3, 3))  # drafts still on the queue
        self.assertEqual((u["oldestWait"], u["medianWait"], u["unknownWait"]), (10.0, 10.0, 0))

    def test_no_pools_puts_everyone_outside_a_pool(self):
        prs = [g.shape(node(requested=[user("fp1"), user("mt1")]), set(), set(), NOW)]
        self.assertEqual({u["pool"] for u in g.people(prs, [], [])}, {"other"})


class AuthorsTest(unittest.TestCase):
    """authors(): one entry per author, the turn counts (AUTHOR_TURN_FIELDS) and their order."""

    def test_counts_and_order(self):
        a = {x["login"]: x for x in author_data()["authors"]}
        # Most open PRs first, then login (case-insensitive): alice 3, carol 2, then bob, Dave, valkeyrie-ops.
        self.assertEqual([x["login"] for x in author_data()["authors"]], ["alice", "carol", "bob", "Dave", "valkeyrie-ops"])
        # alice: #1 needs first review, #2 waiting on reviewer (fp1 requested changes, then the head commit), #3 draft. bob: mt1 approved, merge.
        # carol: fp1 approved (reviewer) and a draft. Dave: zed commented, author silent. valkeyrie-ops: no review.
        want = {"alice": (3, 0, 1, 1, 0, 1, 2, 1, 2), "bob": (1, 0, 0, 0, 1, 0, 0, 1, 1), "carol": (2, 0, 1, 0, 0, 1, 0, 0, 0),
                "Dave": (1, 1, 0, 0, 0, 0, 0, 0, 0), "valkeyrie-ops": (1, 0, 0, 1, 0, 0, 0, 0, 0)}
        self.assertEqual({k: tuple(a[k][f] for f in AUTHOR_COUNTS) for k in a}, want)
        self.assertEqual(a["valkeyrie-ops"]["kind"], "bot")
        self.assertEqual(a["alice"]["kind"], "user")
        # PRs oldest first; oldest and median age in exact seconds as of the generation time.
        self.assertEqual(a["alice"]["prs"], [1, 3, 2])
        self.assertEqual((a["alice"]["oldest"], a["alice"]["oldestAgeSeconds"]), (1, 39 * 86400.0))
        self.assertEqual(a["alice"]["medianAgeSeconds"], 2 * 86400.0)
        self.assertEqual(a["carol"]["medianAgeSeconds"], 39 * 86400.0)

    def test_groups_that_must_not_overlap(self):
        d = author_data()
        prs = {p["number"]: p for p in d["prs"]}
        for a in d["authors"]:
            ps = [prs[n] for n in a["prs"]]
            groups = [{p["number"] for p in ps if p["stage"] == k} for k in g.STAGES]
            self.assertEqual(sum(map(len, groups)), len(set().union(*groups)), a["login"])
            # The five turns add up to the author's open PRs.
            self.assertEqual(len(set().union(*groups)), a["open"])
            self.assertEqual(a["waitingOnAuthor"] + a["waitingOnReviewer"] + a["needsFirstReview"] + a["waitingOnMerge"]
                             + a["drafts"], a["open"])
            # Needs first review is exactly the no-human-review rule.
            self.assertEqual(a["needsFirstReview"], sum(1 for p in ps if not p["draft"] and not p["humanReviewed"]))
            self.assertEqual(a["failingOrConflict"],
                             len({p["number"] for p in ps if p["checks"] == "fail" or p["conflict"]}))
        # Every PR is under exactly one author, so the authors' open PRs add up to the open count.
        self.assertEqual(sum(a["open"] for a in d["authors"]), d["summary"]["open"])
        self.assertEqual(sorted(n for a in d["authors"] for n in a["prs"]), sorted(prs))

    def test_build_adds_only_authors(self):
        orig = g.fetch_pools, g.fetch_prs
        g.fetch_pools, g.fetch_prs = (lambda *a: (["fp1"], ["mt1"])), (lambda *a: author_nodes())
        try:
            data = g.build("t", "o", "r", NOW)
        finally:
            g.fetch_pools, g.fetch_prs = orig
        self.assertEqual(list(data), ["repo", "poolsMissing", "generatedAt", "generatedAtIso", "stageLabels", "summary",
                                      "people", "prs", "authors", "backports"])
        self.assertEqual(data["authors"], g.authors(data["prs"], NOW))


class ExactDurationsTest(unittest.TestCase):
    """The exact values beside the rounded days: seconds from each event to the generation time."""

    def test_exact_values(self):
        d = fixture_data()
        s = d["summary"]
        ages = sorted([1.42 * 3600, 47.28 * 3600, 39 * 86400, 24 * 3600])
        self.assertAlmostEqual(s["medianAgeSeconds"], (ages[1] + ages[2]) / 2, places=3)
        self.assertEqual(s["oldest"]["number"], 3)
        self.assertEqual(s["oldest"]["ageSeconds"], 39 * 86400.0)
        # PR 3's latest activity is an approval 5 minutes after the generation time: -300 seconds.
        idle = sorted([1.42 * 3600, 1.15 * 3600, -300.0, 24 * 3600])
        self.assertAlmostEqual(s["medianIdleHumanSeconds"], (idle[1] + idle[2]) / 2, places=3)
        r = {(p["number"], x["login"]): x for p in d["prs"] for x in p["reviewers"]}
        self.assertEqual(r[(1, "fp1")]["waitSeconds"], 4799.75)  # fractional request time
        self.assertEqual(r[(2, "mt1")]["statusAt"], "2026-12-09T00:00:01Z")
        self.assertEqual(r[(3, "fp1")]["statusAt"], "2026-12-10T00:05:00Z")
        self.assertEqual(r[(3, "fp2")]["statusAt"], "2026-12-08T00:01:00Z")  # dismissed: submitted time
        self.assertIsNone(r[(3, "mt1")]["waitSeconds"])
        self.assertIsNone(r[(3, "mt1")]["statusAt"])
        fp1 = next(u for u in d["people"] if u["login"] == "fp1")
        self.assertEqual(fp1["oldestWaitSeconds"], 82152.0)  # 22.82 hours
        self.assertEqual(fp1["medianWaitSeconds"], (4799.75 + 82152.0) / 2)
        fp2 = next(u for u in d["people"] if u["login"] == "fp2")  # only a draft: no wait statistics
        self.assertEqual((fp2["oldestWaitSeconds"], fp2["medianWaitSeconds"]), (None, None))

    def test_exact_median_straddling_a_day(self):
        # Two waits, 23 h 30 min and 24 h 10 min: the exact median is 23 h 50 min (rounded fields say 1.0 day).
        prs = [g.shape(node(number=n, requested=[user("fp1")], events=[(user("fp1"), at)]), FP, MT, NOW)
               for n, at in ((1, "2026-12-09T00:30:00Z"), (2, "2026-12-08T23:50:00Z"))]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        self.assertEqual((u["medianWait"], u["oldestWait"]), (1.0, 1.0))
        self.assertEqual(u["medianWaitSeconds"], 85800.0)
        self.assertEqual(u["oldestWaitSeconds"], 87000.0)


if __name__ == "__main__":
    unittest.main()

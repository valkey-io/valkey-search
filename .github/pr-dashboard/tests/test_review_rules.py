"""The rules of one PR: generate.shape() and the rule functions it calls (the reviewer rows, activity, whose move,
checks, the turn and approval tags, the star).
"""

import io
import unittest
from contextlib import redirect_stderr
from datetime import datetime, timezone

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    D, FP, MT, NOW, auto_comment, bot, node, read_src, review, say, user,
)
import generate as g  # noqa: E402


class ReviewerRowTest(unittest.TestCase):
    """Who is a reviewer, auto or manual, which pool, their standing review, and when they were requested."""

    def shape(self, n):
        return g.shape(n, FP, MT, NOW)

    def test_bots_excluded_by_typename_and_stem(self):
        n = node(requested=[bot("copilot"), user("fp1")],
                 reviews=[review(bot("newapp"), "APPROVED", "2026-11-02T00:00:00Z"),
                          review(user("coderabbitai"), "COMMENTED", "2026-11-02T00:00:00Z"),
                          review(user("greptile-apps"), "COMMENTED", "2026-11-02T00:00:00Z")])
        p = self.shape(n)
        self.assertEqual([r["login"] for r in p["reviewers"]], ["fp1"])
        self.assertFalse(p["humanReviewed"])

    def test_author_review_does_not_count(self):
        p = self.shape(node(reviews=[review(user("alice"), "COMMENTED", "2026-11-02T00:00:00Z")]))
        self.assertEqual(p["reviewers"], [])
        self.assertFalse(p["humanReviewed"])

    def test_ghost_author(self):
        p = self.shape(node(author=None))
        self.assertEqual((p["author"], p["authorKind"]), ("(ghost)", "ghost"))

    def test_auto_manual_and_pools_from_separate_comments(self):
        n = node(requested=[user("fp1"), user("mt1"), user("fp2"), user("zed")],
                 comments=[auto_comment(fp="fp1", at="2026-11-01T01:00:00Z"),
                           auto_comment(mt="mt1", at="2026-11-20T00:00:00Z")])
        r = {x["login"]: x for x in self.shape(n)["reviewers"]}
        self.assertEqual((r["fp1"]["via"], r["fp1"]["pool"]), ("auto", "first-pass"))
        self.assertEqual((r["mt1"]["via"], r["mt1"]["pool"]), ("auto", "maintainer"))
        self.assertEqual((r["fp2"]["via"], r["fp2"]["pool"]), ("manual", "first-pass"))
        self.assertEqual(r["zed"]["pool"], "other")
        # No request events: each auto pick waits from its own comment.
        self.assertEqual(r["fp1"]["waitDays"], 39.0)
        self.assertEqual(r["mt1"]["waitDays"], 20.0)
        self.assertIsNone(r["fp2"]["waitDays"])

    def test_wait_from_last_request_event(self):
        n = node(requested=[user("fp1")],
                 events=[(user("fp1"), "2026-11-01T00:00:00Z"), (user("fp1"), "2026-12-05T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertTrue(r["requestedNow"])
        self.assertEqual(r["waitDays"], 5.0)

    def test_reviewed_without_request_has_no_wait(self):
        n = node(reviews=[review(user("mt1"), "COMMENTED", "2026-12-01T00:00:00Z")],
                 events=[(user("mt1"), "2026-11-01T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertFalse(r["requestedNow"])
        self.assertIsNone(r["waitDays"])
        self.assertEqual(r["lastReviewDays"], 9.0)
        self.assertFalse(r["reviewed"])

    def test_latest_review_wins(self):
        n = node(reviews=[review(user("mt1"), "CHANGES_REQUESTED", "2026-11-02T00:00:00Z"),
                          review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                          review(user("fp1"), "COMMENTED", "2026-11-03T00:00:00Z")])
        r = {x["login"]: x for x in self.shape(n)["reviewers"]}
        self.assertEqual(r["mt1"]["status"], "Approved")
        self.assertTrue(r["mt1"]["reviewed"])
        self.assertEqual(r["fp1"]["status"], "Commented")
        self.assertFalse(r["fp1"]["reviewed"])

    def test_comment_after_approval_keeps_approval(self):
        n = node(reviews=[review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                          review(user("mt1"), "COMMENTED", "2026-11-05T00:00:00Z")])
        p = self.shape(n)
        r = p["reviewers"][0]
        self.assertEqual((r["status"], r["reviewed"]), ("Approved", True))
        self.assertEqual(r["lastReviewDays"], 35.0)  # the comment (Nov 5) is still the latest review
        self.assertEqual((p["stage"], p["approvals"]), ("merge", ["maintainer"]))  # their own comment is not feedback

    def test_later_changes_request_replaces_approval(self):
        n = node(reviews=[review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                          review(user("mt1"), "CHANGES_REQUESTED", "2026-11-04T00:00:00Z"),
                          review(user("mt1"), "COMMENTED", "2026-11-05T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["status"], r["reviewed"]), ("Changes requested", False))

    def test_later_approval_outranks_dismissed_review(self):
        # As on #1700: the dismissed review keeps its own (earlier) time.
        n = node(reviews=[review(user("mt1"), "DISMISSED", "2026-11-13T03:49:36Z"),
                          review(user("mt1"), "APPROVED", "2026-11-13T23:31:04Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["status"], r["reviewed"]), ("Approved", True))

    def test_dismissed_approval_is_not_reviewed(self):
        n = node(reviews=[review(user("mt1"), "DISMISSED", "2026-11-03T00:00:00Z"),
                          review(user("mt1"), "COMMENTED", "2026-11-05T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["status"], r["reviewed"]), ("Pending", False))

    def test_auto_comment_needs_trusted_author(self):
        rv = [review(user("outsider"), "APPROVED", "2026-11-02T00:00:00Z")]
        forged = auto_comment(mt="outsider", author=user("mallory"), association="NONE")
        for assoc in ("NONE", "CONTRIBUTOR", "FIRST_TIME_CONTRIBUTOR", None):
            p = self.shape(node(reviews=rv, comments=[dict(forged, authorAssociation=assoc)]))
            r = p["reviewers"][0]
            self.assertEqual((r["via"], r["pool"], p["stage"], p["approvals"]), ("manual", "other", "reviewer", ["reviewer"]), assoc)
        for assoc in ("OWNER", "MEMBER", "COLLABORATOR"):
            p = self.shape(node(reviews=rv, comments=[dict(forged, authorAssociation=assoc)]))
            r = p["reviewers"][0]
            self.assertEqual((r["via"], r["pool"], p["stage"], p["approvals"]), ("auto", "maintainer", "merge", ["maintainer"]), assoc)
        # A GraphQL Bot counts whatever its association.
        p = self.shape(node(reviews=rv, comments=[auto_comment(mt="outsider", association="NONE")]))
        self.assertEqual(p["reviewers"][0]["via"], "auto")

    def test_quoted_auto_comment_does_not_count(self):
        quoted = dict(auto_comment(fp="fp2", author=user("m"), association="MEMBER"))
        quoted["body"] = "> **First Pass Reviewer: @fp2**\n\nThanks!"
        n = node(requested=[user("fp2")], comments=[quoted])
        self.assertEqual(self.shape(n)["reviewers"][0]["via"], "manual")
        quoted["body"] = "> - **First Pass Reviewer: @fp2** — please review"
        n = node(requested=[user("fp2")], comments=[quoted])
        self.assertEqual(self.shape(n)["reviewers"][0]["via"], "manual")
        # The workflow's real format is a bulleted line.
        indented = dict(quoted, body="**Reviewers for this PR**\n\n- **First Pass Reviewer: @fp2** — please review")
        n = node(requested=[user("fp2")], comments=[indented])
        self.assertEqual(self.shape(n)["reviewers"][0]["via"], "auto")

    def test_re_request_needs_request_after_latest_review(self):
        # #1714-like: requested, then a COMMENTED review; GitHub keeps the request.
        n = node(requested=[user("fp1")], events=[(user("fp1"), "2026-11-13T23:41:48Z")],
                 reviews=[review(user("fp1"), "COMMENTED", "2026-11-17T23:15:07Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["requestedNow"], r["reRequested"], r["requestedAt"]), (True, False, "2026-11-13T23:41:48Z"))
        self.assertEqual(r["waitDays"], 26.0)  # wait still measured from that request
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "commented; GitHub still lists them as requested"))
        # #1256 / #1570-like: reviewed, then requested again later.
        n = node(requested=[user("fp1")], events=[(user("fp1"), "2026-11-01T00:00:00Z"), (user("fp1"), "2026-11-25T00:00:00Z")],
                 reviews=[review(user("fp1"), "COMMENTED", "2026-11-20T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["reRequested"], r["waitDays"], r["move"]), (True, 15.0, "reviewer"))
        # CHANGES_REQUESTED: re-requested after the changes request, and the reverse order.
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-20T00:00:00Z")]
        r = self.shape(node(requested=[user("fp1")], reviews=cr, events=[(user("fp1"), "2026-11-25T00:00:00Z")]))["reviewers"][0]
        self.assertEqual((r["reRequested"], r["move"], r["moveWhy"]), (True, "reviewer", "re-requested after their review"))
        r = self.shape(node(requested=[user("fp1")], reviews=cr, events=[(user("fp1"), "2026-11-10T00:00:00Z")]))["reviewers"][0]
        self.assertEqual((r["reRequested"], r["move"], r["moveWhy"]),
                         (False, "unclear", "changes requested; GitHub still lists them as requested"))
        # Same instant is not "later".
        r = self.shape(node(requested=[user("fp1")], reviews=cr, events=[(user("fp1"), "2026-11-20T00:00:00Z")]))["reviewers"][0]
        self.assertFalse(r["reRequested"])
        # The auto-assign comment stands in for a missing request event.
        n = node(requested=[user("fp1")], comments=[auto_comment(fp="fp1", at="2026-11-25T00:00:00Z")], reviews=cr)
        self.assertTrue(self.shape(n)["reviewers"][0]["reRequested"])

    def test_status_time_is_the_standing_review(self):
        n = node(reviews=[review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                          review(user("mt1"), "COMMENTED", "2026-11-05T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["statusDays"], r["lastReviewDays"], r["dismissed"]), (37.0, 35.0, False))
        r = self.shape(node(reviews=[review(user("mt1"), "DISMISSED", "2026-11-03T00:00:00Z")]))["reviewers"][0]
        self.assertEqual((r["status"], r["dismissed"]), ("Pending", True))

    def test_forged_comment_gives_no_wait_fallback(self):
        n = node(requested=[user("fp2")],
                 comments=[auto_comment(fp="fp2", author=user("mallory"), association="NONE")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["via"], r["waitDays"]), ("manual", None))

    def test_truncation_flagged(self):
        p = self.shape(node(totals={"req": 31, "reviews": 101, "comments": 101, "events": 101}))
        self.assertEqual(p["truncated"], ["review requests", "reviews", "comments", "request events"])
        self.assertEqual(self.shape(node())["truncated"], [])


class ActivityTest(unittest.TestCase):
    """Human activity: who was active last, idle, and what answers a review (merge commits do not)."""

    def shape(self, n):
        return g.shape(n, FP, MT, NOW)

    def row(self, **kw):
        return g.shape(node(**kw), FP, MT, NOW)

    def test_others_active_ignores_reviewers_own_activity(self):
        rv = [review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")]
        own = {"author": user("fp1"), "body": "", "createdAt": "2026-12-05T00:00:00Z"}
        other = {"author": user("alice"), "body": "", "createdAt": "2026-12-03T00:00:00Z"}
        bot_c = {"author": bot("coderabbitai"), "body": "", "createdAt": "2026-12-08T00:00:00Z"}
        r = self.shape(node(reviews=rv, comments=[own, bot_c]))["reviewers"][0]
        self.assertIsNone(r["othersActiveDays"])  # only their own comment and a bot since
        r = self.shape(node(reviews=rv, comments=[own, other]))["reviewers"][0]
        self.assertEqual(r["othersActiveDays"], 7.0)
        r = self.shape(node(reviews=rv, committed="2026-12-06T00:00:00Z"))["reviewers"][0]
        self.assertEqual(r["othersActiveDays"], 4.0)  # a head commit counts as the author's

    def test_last_human_activity_actor_and_kind(self):
        rv = [review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")]
        bob = {"author": user("bob"), "body": "", "createdAt": "2026-12-03T00:00:00Z"}
        lh = lambda **kw: self.shape(node(**kw))["lastHuman"]
        self.assertEqual(lh(), {"login": "alice", "kind": "opened", "isAuthor": True})  # commit ties creation
        self.assertEqual(lh(reviews=rv), {"login": "fp1", "kind": "review", "isAuthor": False})
        self.assertEqual(lh(reviews=rv, comments=[bob]), {"login": "bob", "kind": "comment", "isAuthor": False})
        self.assertEqual(lh(reviews=rv, comments=[bob], committed="2026-12-04T00:00:00Z"),
                         {"login": "alice", "kind": "commit", "isAuthor": True})
        bot_c = {"author": bot("coderabbitai"), "body": "", "createdAt": "2026-12-09T00:00:00Z"}
        self.assertEqual(lh(reviews=rv, comments=[bot_c])["login"], "fp1")  # bots never count

    def test_head_commit_attributed_to_its_author(self):
        rv = [review(user("fp1"), "CHANGES_REQUESTED", "2026-12-01T00:00:00Z")]
        # The reviewer pushed the head commit themselves: nobody else was active.
        p = self.shape(node(reviews=rv, committed="2026-12-06T00:00:00Z", commit_author="fp1"))
        r = p["reviewers"][0]
        self.assertEqual(p["lastHuman"], {"login": "fp1", "kind": "commit", "isAuthor": False})
        self.assertEqual((r["othersActiveDays"], r["authorActiveDays"]), (None, None))
        self.assertEqual(r["move"], "author")
        # A third person's commit counts as someone else, not as the author.
        r = self.shape(node(reviews=rv, committed="2026-12-06T00:00:00Z", commit_author="carol"))["reviewers"][0]
        self.assertEqual((r["othersActiveDays"], r["authorActiveDays"], r["move"]), (4.0, None, "unclear"))
        # GitHub could not resolve a login: the PR author.
        p = self.shape(node(reviews=rv, committed="2026-12-06T00:00:00Z", commit_author=""))
        self.assertEqual(p["lastHuman"]["login"], "alice")
        self.assertEqual(p["reviewers"][0]["authorActiveDays"], 4.0)

    def test_merge_head_commit_is_not_an_answer(self):
        # #1744-like: changes requested, then only a 2-parent "Merge branch main" head commit.
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")]
        kw = dict(reviews=cr, committed="2026-11-21T00:00:00Z", commit_author="alice")
        p = self.shape(node(parents=2, **kw))
        r = p["reviewers"][0]
        self.assertEqual(p["lastHuman"], {"login": "alice", "kind": "merge", "isAuthor": True})
        self.assertEqual((p["lastHumanActivityAt"], p["idleDays"]), ("2026-11-21T00:00:00Z", 19.0))  # idle unchanged
        self.assertEqual((r["authorActiveDays"], r["othersActiveDays"], r["mergeSinceReview"]), (None, None, True))
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "since their review, others added only merge commits (last 10 commits read)"))
        # The same commit with one parent is an answer.
        r = self.shape(node(parents=1, **kw))["reviewers"][0]
        self.assertEqual((r["authorActiveDays"], r["move"]), (19.0, "reviewer"))
        # A merge plus an author comment: the comment still counts.
        c = {"author": user("alice"), "body": "", "createdAt": "2026-11-20T00:00:00Z"}
        r = self.shape(node(parents=2, comments=[c], **kw))["reviewers"][0]
        self.assertEqual((r["authorActiveDays"], r["move"]), (20.0, "reviewer"))
        # Commented, only a merge since.
        cm = [review(user("fp1"), "COMMENTED", "2026-11-19T00:00:00Z")]
        r = self.shape(node(parents=2, reviews=cm, committed="2026-11-21T00:00:00Z"))["reviewers"][0]
        self.assertEqual(r["moveWhy"], "commented, not re-requested; since then others added only merge commits (last 10 commits read)")

    def test_human_idle_ignores_bots(self):
        n = node(committed="2026-11-01T00:00:00Z",
                 comments=[{"author": bot("coderabbitai"), "body": "", "createdAt": "2026-12-09T23:00:00Z"},
                           {"author": user("bob"), "body": "", "createdAt": "2026-11-20T00:00:00Z"}],
                 reviews=[review(user("greptile-apps"), "COMMENTED", "2026-12-09T22:00:00Z")])
        p = self.shape(n)
        self.assertEqual(p["lastHumanActivityAt"], "2026-11-20T00:00:00Z")
        self.assertEqual(p["idleDays"], 20.0)

    def test_idle_never_exceeds_age(self):
        # Head commit made long before the PR was opened, and no other activity.
        p = self.shape(node(created="2026-11-20T00:00:00Z", committed="2026-09-01T00:00:00Z"))
        self.assertEqual(p["lastHumanActivityAt"], "2026-11-20T00:00:00Z")
        self.assertEqual((p["ageDays"], p["idleDays"]), (20.0, 20.0))

    def test_real_commit_before_merge_head_counts(self):
        # #1744-like: changes requested, author commit, then a merge head 27 s later.
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:17:05Z")]
        recent = [("2026-11-18T00:00:00Z", "alice", 1), ("2026-11-20T18:46:28Z", "alice", 1),
                  ("2026-11-20T18:46:55Z", "alice", 2)]
        p = self.row(reviews=cr, committed="2026-11-20T18:46:55Z", commit_author="alice", parents=2, recent=recent)
        r = p["reviewers"][0]
        self.assertEqual(p["lastHuman"]["kind"], "merge")  # head still sets last activity and idle
        self.assertEqual(p["lastHumanActivityAt"], "2026-11-20T18:46:55Z")
        self.assertEqual((r["authorActiveDays"], r["mergeSinceReview"], r["move"]), (19.2, False, "reviewer"))

    def test_only_merges_among_fetched_commits(self):
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")]
        recent = [("2026-11-10T00:00:00Z", "alice", 1), ("2026-11-20T00:00:00Z", "alice", 2), ("2026-11-21T00:00:00Z", "bob", 2)]
        r = self.row(reviews=cr, committed="2026-11-21T00:00:00Z", parents=2, recent=recent)["reviewers"][0]
        self.assertEqual((r["authorActiveDays"], r["othersActiveDays"], r["mergeSinceReview"]), (None, None, True))
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "since their review, others added only merge commits (last 10 commits read)"))
        # A reviewer's own non-merge commit after the review means it is not "only merges".
        recent.append(("2026-11-22T00:00:00Z", "fp1", 1))
        # The reviewer's own non-merge commit does not hide the others' merges.
        r = self.row(reviews=cr, committed="2026-11-22T00:00:00Z", recent=recent)["reviewers"][0]
        self.assertTrue(r["mergeSinceReview"])
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "since their review, others added only merge commits (last 10 commits read)"))

    def test_after_author_uses_timestamps_not_rounded_days(self):
        # Reviewer comment 65 minutes after the author's commit: Unclear at every generation time.
        n = node(reviews=[review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")],
                 comments=[{"author": user("fp1"), "body": "", "createdAt": "2026-11-20T19:51:00Z"}],
                 committed="2026-11-20T18:46:00Z", commit_author="alice")
        for minutes in range(0, 240, 6):
            now = datetime.fromtimestamp(NOW.timestamp() + minutes * 60, timezone.utc)
            r = g.shape(n, FP, MT, now)["reviewers"][0]
            self.assertEqual((r["activeAfterAuthor"], r["move"]), (True, "unclear"), minutes)


class WhoseMoveTest(unittest.TestCase):
    """whose_move(): whose move a reviewer row waits on, and why; anything the data cannot tell is unclear."""

    AP = "2026-11-20T00:00:00Z"

    def shape(self, n):
        return g.shape(n, FP, MT, NOW)

    def row(self, **kw):
        return g.shape(node(**kw), FP, MT, NOW)

    def test_whose_move(self):
        cr = lambda at="2026-12-01T00:00:00Z": [review(user("fp1"), "CHANGES_REQUESTED", at)]
        cm = [review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")]
        bob = {"author": user("bob"), "body": "", "createdAt": "2026-12-03T00:00:00Z"}
        cases = [
            (dict(requested=[user("fp1")]), "reviewer", "requested, no review yet"),
            (dict(requested=[user("fp1")], draft=True), "author", "draft"),
            (dict(requested=[user("fp1")], reviews=cm, events=[(user("fp1"), "2026-12-02T00:00:00Z")]),
             "reviewer", "re-requested after their review"),
            (dict(requested=[user("fp1")], reviews=cm, events=[(user("fp1"), "2026-11-20T00:00:00Z")]),
             "unclear", "commented; GitHub still lists them as requested"),
            (dict(requested=[user("fp1")], reviews=cm), "unclear", "commented; GitHub still lists them as requested"),
            (dict(reviews=[review(user("fp1"), "APPROVED", "2026-12-01T00:00:00Z")], draft=True), "done", "approved"),
            (dict(reviews=cr(), committed="2026-12-05T00:00:00Z"), "reviewer", "author active since their last review"),
            (dict(reviews=cr()), "author", "nothing from anyone else since their last review"),
            (dict(reviews=cr(), comments=[bob]), "unclear", "others active since their last review, author not"),
            (dict(reviews=cm, comments=[bob]), "unclear", "commented, not re-requested, PR active since"),
            (dict(reviews=cm), "unclear", "commented, not re-requested, nothing from others since"),
            (dict(reviews=[review(user("fp1"), "DISMISSED", "2026-12-01T00:00:00Z")]), "unclear",
             "no standing review and not requested"),
        ]
        for kw, who, why in cases:
            r = self.shape(node(**kw))["reviewers"][0]
            self.assertEqual((r["move"], r["moveWhy"]), (who, why), kw)

    def test_reviewer_spoke_after_author_answer(self):
        # #1744-like: changes requested, author replies in a review, reviewer comments again later.
        n = node(reviews=[review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:17:05Z"),
                          review(user("alice"), "COMMENTED", "2026-11-19T00:28:50Z")],
                 comments=[{"author": user("fp1"), "body": "", "createdAt": "2026-11-20T19:51:14Z"}],
                 committed="2026-11-20T18:46:55Z", parents=2)
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "author answered, then this reviewer was active again"))
        # Without the reviewer's later comment the author's reply makes it the reviewer's move.
        n["comments"]["nodes"] = n["recentComments"]["nodes"] = []
        self.assertEqual(self.shape(n)["reviewers"][0]["move"], "reviewer")

    def test_approved_then_re_requested_is_reviewers_move(self):
        n1 = dict(number=1, requested=[user("fp1")], reviews=[review(user("fp1"), "APPROVED", self.AP)],
                  events=[(user("fp1"), "2026-11-01T00:00:00Z"), (user("fp1"), "2026-11-25T00:00:00Z")])
        p = self.row(**n1)
        r = p["reviewers"][0]
        self.assertEqual((r["status"], r["reRequested"], r["reviewed"]), ("Approved", True, True))
        self.assertEqual((r["move"], r["moveWhy"]), ("reviewer", "re-requested after their review"))
        self.assertEqual((p["stage"], p["approvals"]), ("reviewer", ["first-pass"]))  # the turn still reads the approval
        u = g.people([p], sorted(FP), sorted(MT))[0]
        # Counts unchanged: Awaiting is "not approved".
        self.assertEqual((u["awaiting"], u["requestedNow"], u["oldestWait"], u["unhealthy"]), (0, 0, None, 0))
        self.assertEqual(u["prs"][0]["move"], "reviewer")
        # On a draft the same row is the author's move.
        r = self.row(draft=True, **n1)["reviewers"][0]
        self.assertEqual((r["reviewed"], r["move"], r["moveWhy"]), (True, "author", "draft"))

    def test_others_axis_wording(self):
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")]
        cm = [review(user("fp1"), "COMMENTED", "2026-11-19T00:00:00Z")]
        own_c = {"author": user("fp1"), "body": "", "createdAt": "2026-11-25T00:00:00Z"}
        # Reviewer's own later comment, nobody else.
        for rv, want in ((cr, ("author", "nothing from anyone else since their last review")),
                         (cm, ("unclear", "commented, not re-requested, nothing from others since"))):
            p = self.row(reviews=rv, comments=[own_c])
            r = p["reviewers"][0]
            self.assertEqual((r["move"], r["moveWhy"]), want)
            self.assertEqual(p["lastHuman"]["login"], "fp1")  # the last-activity line names this reviewer
        # Reviewer's own non-merge commit, then the author's merge.
        recent = [("2026-11-20T00:00:00Z", "fp1", 1), ("2026-11-21T00:00:00Z", "alice", 2)]
        for rv, want in ((cr, ("unclear", "since their review, others added only merge commits (last 10 commits read)")), (cm, ("unclear", "commented, not re-requested; since then others added only merge commits (last 10 commits read)"))):
            r = self.row(reviews=rv, committed="2026-11-21T00:00:00Z", commit_author="alice", parents=2,
                         recent=recent)["reviewers"][0]
            self.assertEqual((r["mergeSinceReview"], r["move"], r["moveWhy"]), (True,) + want)
        # Reviewer's own merge is the only later commit: nobody else was active.
        recent = [("2026-11-10T00:00:00Z", "alice", 1), ("2026-11-21T00:00:00Z", "fp1", 2)]
        for rv, want in ((cr, ("author", "nothing from anyone else since their last review")),
                         (cm, ("unclear", "commented, not re-requested, nothing from others since"))):
            r = self.row(reviews=rv, committed="2026-11-21T00:00:00Z", commit_author="fp1", parents=2,
                         recent=recent)["reviewers"][0]
            self.assertEqual((r["mergeSinceReview"], r["move"], r["moveWhy"]), (False,) + want)

    def test_approved_with_older_request_stays_no_action(self):
        for at in ("2026-11-10T00:00:00Z", self.AP):  # earlier, and the same instant
            p = self.row(requested=[user("fp1")], reviews=[review(user("fp1"), "APPROVED", self.AP)],
                         events=[(user("fp1"), at)])
            r = p["reviewers"][0]
            self.assertEqual((r["reRequested"], r["reviewed"], r["move"]), (False, True, "done"), at)
            self.assertEqual(g.people([p], sorted(FP), sorted(MT))[0]["awaiting"], 0)

    def test_reviewer_commit_after_author_answer(self):
        # Changes requested, author comments, then the reviewer pushes the head commit.
        n = node(reviews=[review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")],
                 comments=[{"author": user("alice"), "body": "", "createdAt": "2026-11-20T00:00:00Z"}],
                 committed="2026-11-22T00:00:00Z", commit_author="fp1")
        r = g.shape(n, FP, MT, NOW)["reviewers"][0]
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "author answered, then this reviewer was active again"))

    def test_merge_reason_does_not_name_a_branch(self):
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")]
        r = g.shape(node(reviews=cr, committed="2026-11-21T00:00:00Z", parents=2), FP, MT, NOW)["reviewers"][0]
        self.assertEqual(r["moveWhy"], "since their review, others added only merge commits (last 10 commits read)")

    def test_dismissed_and_still_requested_says_dismissed(self):
        r = self.row(requested=[user("fp1")], reviews=[review(user("fp1"), "DISMISSED", self.AP)],
                     events=[(user("fp1"), "2026-11-10T00:00:00Z")])["reviewers"][0]
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "review dismissed; GitHub still lists them as requested"))


class ChecksTest(unittest.TestCase):
    """check_state() and the merge state: the facts of the Checks column."""

    def shape(self, n):
        return g.shape(n, FP, MT, NOW)

    def test_checks_need_action(self):
        only_action = {"checkRunCountsByState": [{"state": "ACTION_REQUIRED", "count": 1}, {"state": "SUCCESS", "count": 9}]}
        p = self.shape(node(rollup="FAILURE", contexts=only_action))
        self.assertEqual((p["checks"], p["failedChecks"], p["checksNeedAction"]), ("fail", 1, True))
        self.assertEqual(g.summarize([p], NOW)["failing"], 1)  # still failing CI in the counts
        mixed = {"checkRunCountsByState": [{"state": "ACTION_REQUIRED", "count": 1}, {"state": "FAILURE", "count": 4}]}
        p = self.shape(node(rollup="FAILURE", contexts=mixed))
        self.assertEqual((p["failedChecks"], p["checksNeedAction"]), (5, False))
        ctx_err = {"checkRunCountsByState": [{"state": "ACTION_REQUIRED", "count": 1}],
                   "statusContextCountsByState": [{"state": "ERROR", "count": 1}]}
        self.assertFalse(self.shape(node(rollup="FAILURE", contexts=ctx_err))["checksNeedAction"])
        self.assertFalse(self.shape(node(rollup="SUCCESS", contexts=only_action))["checksNeedAction"])

    def test_failed_check_count(self):
        ctx = {"checkRunCountsByState": [{"state": "FAILURE", "count": 2}, {"state": "TIMED_OUT", "count": 1},
                                         {"state": "SUCCESS", "count": 9}, {"state": "SKIPPED", "count": 3}],
               "statusContextCountsByState": [{"state": "ERROR", "count": 1}, {"state": "PENDING", "count": 4}]}
        self.assertEqual(self.shape(node(rollup="FAILURE", contexts=ctx))["failedChecks"], 4)
        self.assertIsNone(self.shape(node())["failedChecks"])  # no counts read

    def test_checks_and_mergeable(self):
        self.assertEqual(self.shape(node(rollup="ERROR"))["checks"], "fail")
        self.assertEqual(self.shape(node(rollup="EXPECTED"))["checks"], "pending")
        p = self.shape(node(mergeable="UNKNOWN"))
        self.assertEqual((p["mergeable"], p["conflict"]), ("UNKNOWN", False))
        self.assertTrue(self.shape(node(mergeable="CONFLICTING"))["conflict"])


class TurnTest(unittest.TestCase):
    """The turn (data.json stage: draft, merge, author, first, reviewer, first rule that applies) and the approval tags, with approval_state(): an approval is stale after a non-merge commit."""

    def turn(self, pools_known=True, fp=FP, mt=MT, **kw):
        p = g.shape(node(**kw), fp, mt, NOW, pools_known=pools_known)
        return p["stage"], p["approvals"]

    def shape(self, n):
        return g.shape(n, FP, MT, NOW)

    def test_rules_and_tags(self):
        rv = lambda who, st, day: review(user(who), st, D(day))
        merge_head = dict(committed=D(6), parents=2, recent=[(D(1), "alice", 1), (D(6), "alice", 2)])
        cases = [
            ("maintainer approval current", dict(reviews=[rv("mt1", "APPROVED", 5)]), ("merge", ["maintainer"])),
            ("first-pass approval only", dict(reviews=[rv("fp1", "APPROVED", 5)]), ("reviewer", ["first-pass"])),
            ("first-pass approval, newer comment by another, author silent",
             dict(reviews=[rv("fp1", "APPROVED", 5), rv("mt1", "COMMENTED", 6)]), ("author", ["first-pass"])),
            ("approval then a non-merge commit", dict(reviews=[rv("fp1", "APPROVED", 5)], committed=D(6)), ("reviewer", [])),
            ("approval then only a base-branch merge", dict(reviews=[rv("mt1", "APPROVED", 5)], **merge_head),
             ("merge", ["maintainer"])),
            ("approval plus a standing change request, author active since",
             dict(reviews=[rv("fp1", "CHANGES_REQUESTED", 4), rv("mt1", "APPROVED", 5)], comments=[say("alice", D(6))]),
             ("reviewer", ["maintainer"])),
            ("bot review only", dict(reviews=[review(bot("coderabbitai"), "CHANGES_REQUESTED", D(5))]), ("first", [])),
            ("the author's own comments and reviews do not count",
             dict(reviews=[rv("alice", "COMMENTED", 5)], comments=[say("alice", D(6))]), ("first", [])),
            ("dismissed review only", dict(reviews=[rv("mt1", "DISMISSED", 5)]), ("reviewer", [])),
            # A maintainer approval later than the feedback means the PR is accepted as it stands.
            ("maintainer approval later than another's comment, author silent",
             dict(reviews=[rv("fp1", "COMMENTED", 4), rv("mt1", "APPROVED", 5)]), ("merge", ["maintainer"])),
            ("comment later than the maintainer approval, author silent",
             dict(reviews=[rv("mt1", "APPROVED", 5), rv("fp1", "COMMENTED", 6)]), ("author", ["maintainer"])),
            ("first-pass approval later than another's comment, author silent",
             dict(reviews=[rv("mt1", "COMMENTED", 4), rv("fp1", "APPROVED", 5)]), ("author", ["first-pass"])),
            ("a standing change request blocks merge whatever its date",
             dict(reviews=[rv("fp1", "CHANGES_REQUESTED", 4), rv("mt1", "APPROVED", 5)]), ("author", ["maintainer"])),
            # Nearby inputs.
            ("reviewer commented, later approved", dict(reviews=[rv("fp1", "COMMENTED", 3), rv("fp1", "APPROVED", 5)]),
             ("reviewer", ["first-pass"])),
            ("approval after the last commit by a reviewer who earlier requested changes",
             dict(reviews=[rv("mt1", "CHANGES_REQUESTED", 3), rv("mt1", "APPROVED", 5)], committed=D(4)),
             ("merge", ["maintainer"])),
            ("commit with no linked GitHub user after the approval",
             dict(reviews=[rv("mt1", "APPROVED", 5)], committed=D(6), recent=[(D(6), None, 1)]), ("reviewer", [])),
            ("one real commit among base-branch merges after the approval",
             dict(reviews=[rv("mt1", "APPROVED", 5)], committed=D(8), parents=2,
                  recent=[(D(6), "alice", 2), (D(7), "alice", 1), (D(8), "alice", 2)]), ("reviewer", [])),
            ("feedback from a reviewer outside the pools, author silent", dict(reviews=[rv("zed", "COMMENTED", 5)]),
             ("author", [])),
            ("author comment but no commit after the feedback",
             dict(reviews=[rv("mt1", "CHANGES_REQUESTED", 5)], comments=[say("alice", D(6))]), ("reviewer", [])),
            ("author review reply after the feedback",
             dict(reviews=[rv("zed", "COMMENTED", 5), rv("alice", "COMMENTED", 6)]), ("reviewer", [])),
            ("two maintainers: the latest current approval is later than the feedback",
             dict(reviews=[rv("mt1", "APPROVED", 5), rv("fp1", "COMMENTED", 6), rv("mt2", "APPROVED", 7)]),
             ("merge", ["maintainer", "first-pass"][:1])),
            ("feedback at the same second as the maintainer approval is not later",
             dict(reviews=[rv("fp1", "COMMENTED", 5), rv("mt1", "APPROVED", 5)]), ("merge", ["maintainer"])),
            ("another reviewer's comment after the author's answer", dict(
                reviews=[rv("mt1", "CHANGES_REQUESTED", 4), rv("fp1", "COMMENTED", 7)], comments=[say("alice", D(6))]),
             ("author", [])),
            ("approval tags from both pools and outside", dict(
                reviews=[rv("zed", "APPROVED", 5), rv("fp1", "APPROVED", 5), rv("mt1", "APPROVED", 5)]),
             ("merge", ["maintainer", "first-pass", "reviewer"])),
            ("draft with a current maintainer approval", dict(draft=True, reviews=[rv("mt1", "APPROVED", 5)]),
             ("draft", ["maintainer"])),
        ]
        for name, kw, want in cases:
            self.assertEqual(self.turn(**kw), want, name)

    def test_stage_precedence(self):
        rv = lambda who, st: review(user(who), st, "2026-11-02T00:00:00Z")
        cases = [
            (dict(draft=True, reviews=[rv("mt1", "APPROVED")]), "draft"),
            (dict(reviews=[rv("mt1", "APPROVED"), rv("fp1", "CHANGES_REQUESTED")]), "author"),
            (dict(reviews=[rv("mt1", "APPROVED"), rv("fp1", "APPROVED")]), "merge"),
            (dict(reviews=[rv("fp1", "APPROVED")]), "reviewer"),
            (dict(reviews=[rv("zed", "CHANGES_REQUESTED")]), "author"),  # any human reviewer's feedback counts
            (dict(), "first"),
        ]
        for kw, want in cases:
            self.assertEqual(self.shape(node(**kw))["stage"], want, kw)

    def test_pools_unavailable(self):
        # Without the pools file every current approval is a plain reviewer's, even one named by an auto-assign comment.
        kw = dict(reviews=[review(user("mt1"), "APPROVED", D(5))], comments=[auto_comment(mt="mt1")])
        self.assertEqual(self.turn(pools_known=False, fp=set(), mt=set(), **kw), ("reviewer", ["reviewer"]))
        self.assertEqual(self.turn(fp=set(), mt=set(), **kw), ("merge", ["maintainer"]))
        orig = g.fetch_pools, g.fetch_prs
        g.fetch_pools, g.fetch_prs = (lambda *a: None), (lambda *a: [node(**kw)])
        try:
            with redirect_stderr(io.StringIO()):
                data = g.build("t", "o", "r", NOW)
        finally:
            g.fetch_pools, g.fetch_prs = orig
        self.assertEqual((data["poolsMissing"], data["prs"][0]["stage"], data["prs"][0]["approvals"]),
                         (True, "reviewer", ["reviewer"]))
        self.assertIn("every current approval shows as &check; reviewer", read_src("reviewers.html"))

    def test_stale_approval_on_the_reviewer_row(self):
        p = g.shape(node(reviews=[review(user("fp1"), "APPROVED", D(5))], committed=D(6)), FP, MT, NOW)
        r = p["reviewers"][0]
        self.assertEqual((r["status"], r["staleApproval"], r["approvalTag"]), ("Approved", True, None))
        row = g.people([p], sorted(FP), sorted(MT))[0]["prs"][0]
        self.assertEqual((row["staleApproval"], row["approvalTag"]), (True, None))


class StarTest(unittest.TestCase):
    """new_author_activity(): the star on a reviewer's own pill, the PR author answered after their latest review."""

    def row(self, login="fp1", **kw):
        p = g.shape(node(**kw), FP, MT, NOW)
        return next(r for r in p["reviewers"] if r["login"] == login), p

    def star(self, **kw):
        r, _ = self.row(**kw)
        return r["newAuthorActivity"], r["newAuthorActivityKind"], r["newAuthorActivityAt"]

    def test_cases(self):
        rv = lambda who, st, day: review(user(who), st, D(day))
        merge_only = dict(committed=D(6), parents=2, recent=[(D(1), "alice", 1), (D(6), "alice", 2)])
        cases = [
            ("author commit after the review", dict(reviews=[rv("fp1", "COMMENTED", 5)], committed=D(6)),
             (True, "commit", D(6))),
            ("only a base-branch merge after the review", dict(reviews=[rv("fp1", "COMMENTED", 5)], **merge_only),
             (False, None, None)),
            ("author comment after the review", dict(reviews=[rv("fp1", "CHANGES_REQUESTED", 5)], comments=[say("alice", D(7))]),
             (True, "comment", D(7))),
            ("author review reply after the review",
             dict(reviews=[rv("fp1", "COMMENTED", 5), rv("alice", "COMMENTED", 7)]), (True, "review", D(7))),
            ("another reviewer's comment after the review",
             dict(reviews=[rv("fp1", "COMMENTED", 5), rv("mt1", "COMMENTED", 7)], comments=[say("mt1", D(7))]),
             (False, None, None)),
            ("no review yet", dict(requested=[user("fp1")], committed=D(6)), (False, None, None)),
            ("draft", dict(draft=True, reviews=[rv("fp1", "COMMENTED", 5)], committed=D(6)), (False, None, None)),
            ("dismissed review", dict(reviews=[rv("fp1", "DISMISSED", 5)], committed=D(6)), (False, None, None)),
            # Nearby inputs.
            ("reviewed twice, author activity only between the two",
             dict(reviews=[rv("fp1", "COMMENTED", 3), rv("fp1", "COMMENTED", 5)], comments=[say("alice", D(4))]),
             (False, None, None)),
            ("author activity at the same second as the review",
             dict(reviews=[rv("fp1", "COMMENTED", 5)], comments=[say("alice", D(5))]), (False, None, None)),
            ("a commit by someone other than the author after the review",
             dict(reviews=[rv("fp1", "COMMENTED", 5)], committed=D(6), recent=[(D(6), "bob", 1)]), (False, None, None)),
            ("a commit with no linked GitHub user counts as the author's",
             dict(reviews=[rv("fp1", "COMMENTED", 5)], committed=D(6), recent=[(D(6), None, 1)]), (True, "commit", D(6))),
        ]
        for name, kw, want in cases:
            self.assertEqual(self.star(**kw), want, name)

    def test_approval_then_author_commit(self):
        r, p = self.row(reviews=[review(user("fp1"), "APPROVED", D(5))], committed=D(6))
        self.assertEqual((r["newAuthorActivity"], r["staleApproval"], p["approvals"]), (True, True, []))

    def test_both_kinds_name_the_latest_and_the_other(self):
        r, p = self.row(reviews=[review(user("fp1"), "COMMENTED", D(5))], committed=D(6),
                        comments=[say("alice", D(7)), say("alice", D(8))])
        self.assertEqual((r["newAuthorActivityKind"], r["newAuthorActivityAt"], r["newAuthorActivityAlso"]),
                         ("comment", D(8), [["commit", D(6)]]))
        row = g.people([p], sorted(FP), sorted(MT))[0]["prs"][0]
        self.assertEqual({k: row[k] for k in ("newAuthorActivity", "newAuthorActivityKind", "newAuthorActivityAt")},
                         {"newAuthorActivity": True, "newAuthorActivityKind": "comment", "newAuthorActivityAt": D(8)})


if __name__ == "__main__":
    unittest.main()

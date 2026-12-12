"""Review Tracking, Author View and Home: their scripts run in node on the page data."""

import html
import json
import re
import unittest
from datetime import datetime, timezone

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    D, FP, GEN_ISO, HOSTILE, MT, NEARBY, NOW, assert_page_says, author_data, author_nodes, fixture_data, layout,
    main_panels, needs_node, node, read_src, review, reviewers_page, reviewers_src, run_page, say, site_data, user,
)
import generate as g  # noqa: E402


class DurationTest(unittest.TestCase):
    """Every duration on the pages: exact time from the event to generatedAtIso, whole hours under a day, then whole days."""

    DECIMAL = re.compile(r"\d\.\d+\s*[dh]\b|NaN")

    @needs_node
    def test_nearby_inputs(self):
        got = reviewers_page(f"console.log(JSON.stringify({json.dumps([t for t, _ in NEARBY])}.map(t => dur(since(t)))));")
        self.assertEqual(got, [want for _, want in NEARBY])
        # The generation time, not the browser clock: a page generated a day later prints a day more.
        got = reviewers_page('console.log(JSON.stringify(dur(since("2026-12-09T00:00:00Z"))));', gen="2026-12-11T00:00:00Z")
        self.assertEqual(got, "2d")

    @needs_node
    def test_table_cells_and_tooltips(self):
        d = fixture_data()
        prs = {p["number"]: p for p in d["prs"]}
        rows = {(u["login"], r["number"]): r for u in d["people"] for r in u["prs"]}
        items = [(rows[("fp1", 1)], prs[1], "fp1"), (rows[("fp1", 2)], prs[2], "fp1"), (rows[("mt1", 2)], prs[2], "mt1"),
                 (rows[("fp1", 3)], prs[3], "fp1"), (rows[("fp2", 3)], prs[3], "fp2"), (rows[("mt1", 3)], prs[3], "mt1"),
                 (rows[("fp2", 4)], prs[4], "fp2")]
        got = layout(items)
        cells = [(o["shared"]["age"], o["shared"]["idle"]) for o in got]
        td = lambda x: f'<td class="num">{x}</td>'
        self.assertEqual(cells[0], (td("1h"), td("1h")))      # opened 1.42 h ago (rounded data: "2h")
        self.assertEqual(cells[1], (td("1d"), td("1h")))      # 1.97 days ("2d"); idle 1.15 h ("<1h")
        self.assertEqual(cells[3], (td("39d"), td("<1h")))  # idle: an approval 5 minutes after the generation time
        self.assertEqual(cells[6], (td("1d"), td("1d")))      # exactly 24 hours
        self.assertTrue(got[0]["shared"]["title"].startswith('<td class="pr-title">'), got[0]["shared"]["title"])
        tips = [o["tip"] for o in got]
        self.assertEqual(tips[0], "Not reviewed yet \u00b7 requested 1h ago \u00b7 assigned manually")  # fractional seconds
        self.assertEqual(tips[1], "Not reviewed yet \u00b7 requested 22h ago \u00b7 assigned manually")  # 22.82 h ("1d")
        self.assertEqual(tips[2], "Commented 23h ago \u00b7 re-requested 12h ago \u00b7 assigned manually")  # 23 h 59 min 59 s
        self.assertEqual(tips[3], "Approved &lt;1h ago \u00b7 assigned manually")  # 5 minutes after the generation time
        self.assertEqual(tips[4], "Review dismissed (submitted 1d ago) \u00b7 not requested now \u00b7 assigned manually")  # 47 h 59 min
        self.assertEqual(tips[5], "Not reviewed yet \u00b7 requested, date unknown \u00b7 assigned manually")  # null
        for o in got:
            self.assertIsNone(self.DECIMAL.search(json.dumps(o)), o)

    @needs_node
    def test_cards_and_person_summary(self):
        # The page runs on site_data(), which is fixture_data() plus the top-level fields.
        got = reviewers_page("""console.log(JSON.stringify({cards: cards.map(c => c[1]),
  people: DATA.people.map(u => [u.login, ...[...personHtml(u).matchAll(/<b>([^<]*)<\\/b><span class="lbl">(oldest|median) wait/g)].map(m => m[1])])}));""")
        # median age: (24 h + 47.28 h) / 2 = 35.64 h; oldest 39 days; median idle (1.15 h + 1.42 h) / 2 = 1.29 h.
        self.assertEqual([got["cards"][1], got["cards"][2], got["cards"][-1]],
                         ["1d", '<a href="https://x/3">39d</a>', "1h"])
        # fp1: waits 1.33 h and 22.82 h, oldest 22h, median 12.08 h. mt1: one wait (re-request, 12 h).
        self.assertEqual(got["people"], [["fp1", "22h", "12h"], ["fp2", "-", "-"], ["mt1", "12h", "12h"]])
        self.assertIsNone(self.DECIMAL.search(json.dumps(got)))
        # Median of two waits straddling 24 hours (23 h 30 min, 24 h 10 min): exact median 23 h 50 min.
        prs = [g.shape(node(number=n, requested=[user("fp1")], events=[(user("fp1"), at)]), FP, MT, NOW)
               for n, at in ((1, "2026-12-09T00:30:00Z"), (2, "2026-12-08T23:50:00Z"))]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        got = reviewers_page(f"console.log(JSON.stringify([dur({json.dumps(u['oldestWaitSeconds'])}), dur({json.dumps(u['medianWaitSeconds'])})]));")
        self.assertEqual(got, ["1d", "23h"])

    @needs_node
    def test_sort_follows_printed_values(self):
        # Pairs in the same 0.1-day step that print different values. In each pair the lower PR number is the
        # one a rounded sort (tie, then PR number) puts first: #1 22.5 h above #2 21.5 h (both 0.9 d) is wrong
        # youngest first; #3 167 h ("6d") above #4 169 h ("7d"), both 7.0 d, is wrong oldest first.
        hours = {1: 22.5, 2: 21.5, 3: 167, 4: 169, 5: 400}
        iso = lambda h: datetime.fromtimestamp(NOW.timestamp() - h * 3600, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        prs = [g.shape(node(number=n, created=iso(h), committed=iso(h)), FP, MT, NOW) for n, h in hours.items()]
        self.assertEqual([p["ageDays"] for p in prs[:4]], [0.9, 0.9, 7.0, 7.0])
        self.assertEqual([p["idleDays"] for p in prs[:4]], [0.9, 0.9, 7.0, 7.0])
        data = {"repo": "o/r", "poolsMissing": False, "generatedAt": "2026-12-10 00:00 UTC",
                "generatedAtIso": "2026-12-10T00:00:00Z", "stageLabels": g.STAGES,
                "summary": g.summarize(prs, NOW), "people": g.people(prs, sorted(FP), sorted(MT)), "prs": prs}
        heads = re.findall(r'<th( class="num")? data-k="(\w+)"><button type="button">([^<]+)</button>',
                           read_src("reviewers.html"))
        # Header clicks call the page's own handlers.
        body = """
const rows = () => FAKE.tbody.innerHTML.split("<tr>").slice(1).map(r =>
  [+r.match(/>#(\\d+)</)[1], ...[...r.matchAll(/<td class="num">([^<]*)<\\/td>/g)].map(m => m[1])]);
const out = {initial: rows()};
FAKE.click("Age"); out.ageAsc = rows(); FAKE.click("Age"); out.ageDesc = rows();
FAKE.click("Idle"); out.idleDesc = rows(); FAKE.click("Idle"); out.idleAsc = rows();
console.log(JSON.stringify(out));"""
        got = run_page("reviewers.html", data, body, pre=f"globalThis.HEADS = {json.dumps(heads)};\n")
        oldest_first = [5, 4, 3, 1, 2]
        self.assertEqual([r[0] for r in got["initial"]], oldest_first)  # default view: Age, oldest first
        self.assertEqual([r[0] for r in got["ageDesc"]], oldest_first)
        self.assertEqual([r[0] for r in got["idleDesc"]], oldest_first)
        self.assertEqual([r[0] for r in got["ageAsc"]], oldest_first[::-1])
        self.assertEqual([r[0] for r in got["idleAsc"]], oldest_first[::-1])
        self.assertEqual(got["ageAsc"][:2], [[2, "21h", "21h"], [1, "22h", "22h"]])
        self.assertEqual(got["ageDesc"][1:3], [[4, "7d", "7d"], [3, "6d", "6d"]])
        # The oldest card picks by the exact open time too: #4 (169 h), not #3 (167 h), though both round to 7.0 days.
        self.assertEqual(g.summarize(prs[:4], NOW)["oldest"]["number"], 4)


class ReviewerQueueTest(unittest.TestCase):
    """The reviewer queues: each reviewer's own review pill, the star, the other reviewers."""

    AP = "2026-11-20T00:00:00Z"

    def row(self, login="fp1", **kw):
        p = g.shape(node(**kw), FP, MT, NOW)
        return next(r for r in p["reviewers"] if r["login"] == login), p

    @needs_node
    def test_rendered_per_reviewer_cells(self):
        ev = lambda *ts: [(user("fp1"), t) for t in ts]
        AP = self.AP
        cases = [
            ("not reviewed, requested", dict(requested=[user("fp1"), user("mt1")], events=ev("2026-11-30T00:00:00Z")),
             dict(cls="mute", label="not reviewed", tip="Not reviewed yet \u00b7 requested 10d ago \u00b7 assigned manually")),
            ("commented, re-requested", dict(requested=[user("fp1")], reviews=[review(user("fp1"), "COMMENTED", AP)],
                                              events=ev("2026-11-25T00:00:00Z")),
             dict(cls="info", label="commented, re-requested",
                  tip="Commented 20d ago \u00b7 re-requested 15d ago \u00b7 assigned manually")),
            ("approved", dict(reviews=[review(user("fp1"), "APPROVED", AP)]),
             dict(cls="ok", label="approved", tip="Approved 20d ago \u00b7 assigned manually")),
            ("dismissed", dict(reviews=[review(user("fp1"), "DISMISSED", "2026-11-03T00:00:00Z")]),
             dict(cls="mute", label="dismissed", tip="Review dismissed (submitted 37d ago) \u00b7 not requested now \u00b7 assigned manually")),
            ("requested, no date", dict(requested=[user("fp1")]),
             dict(cls="mute", label="not reviewed", tip="Not reviewed yet \u00b7 requested, date unknown \u00b7 assigned manually")),
        ]
        items = []
        for _, kw, _ in cases:
            p = g.shape(node(**kw), FP, MT, NOW)
            r = g.people([p], sorted(FP), sorted(MT))
            row = next(u for u in r if u["login"] == "fp1")["prs"][0]
            items.append((row, p, "fp1"))
        got = layout(items)
        for (name, _, want), o in zip(cases, got):
            self.assertEqual({k: o[k] for k in want}, want, name)
            self.assertNotRegex(o["tip"], r"Review dismissed \d")
        # Other reviewers: same pills as the Reviewers column, minus this person; "none" when alone.
        self.assertIn("mt1: not reviewed", got[0]["others"])
        self.assertNotIn("fp1", got[0]["others"])
        self.assertEqual(got[1]["others"], '<span class="mute">none</span>')
        # Headers: ten columns, the review column named after the reviewer.
        heads = layout([(items[0][0], items[0][1], "Aksha1812"), (items[0][0], items[0][1], "allenss-amazon")])
        base = ["PR", "Title", "Author", "Age", "Idle", None, "Other reviewers", "Checks", "Status"]
        for o, login in zip(heads, ("Aksha1812", "allenss-amazon")):
            self.assertEqual(o["head"], [h or f"{login}'s review" for h in base])
        self.assertEqual(layout([(items[0][0], items[0][1], "<b>x</b>")])[0]["head"][5], "&lt;b&gt;x&lt;/b&gt;'s review")

    @needs_node
    def test_star_only_in_the_reviewers_own_column(self):
        _, p = self.row(reviews=[review(user("fp1"), "COMMENTED", "2026-12-08T00:00:00Z")],
                        committed="2026-12-09T19:00:00Z", comments=[say("alice", "2026-12-09T22:00:00Z")])
        _, q = self.row(number=2, reviews=[review(user("fp1"), "COMMENTED", "2026-12-08T00:00:00Z")])
        rows = {pr["number"]: g.people([pr], sorted(FP), sorted(MT))[0]["prs"][0] for pr in (p, q)}
        got = reviewers_page(f"""
const p = {json.dumps(p)}, rows = {json.dumps(rows)};
console.log(JSON.stringify([theirReviewCell(rows[1]), theirReviewCell(rows[2]), reviewerCell(p), prCells(p).stage]));""")
        star = re.findall(r'<span class="star" role="img" aria-label="([^"]*)" title="([^"]*)">\u2605</span>', got[0])
        self.assertEqual(star, [("new author activity since this review",
                                 "The author commented 2h ago, after this review. They also pushed 5h ago.")])
        # The pill and its star stay on one line.
        self.assertRegex(got[0], r'^<td><span class="nowrap"><span class="pill info"[^>]*>commented</span><span class="star"')
        self.assertNotIn("star", got[1])
        self.assertNotIn("\u2605", got[2] + got[3])  # not in Other reviewers / Reviewers, not in Status
        for name in ("authors.html", "main.html", "shared.js"):
            self.assertNotIn("starCell", read_src(name))
        self.assertIn("<dt>&#9733; (star)</dt>", read_src("reviewers.html"))

    def test_star_key_above_the_queues(self):
        """One visible key for the star, outside the collapsed legend, before the queue rows, in the rows' glyph and class."""
        src = read_src("reviewers.html")
        self.assertEqual(src.count('id="starKey"'), 1, 'expected exactly one id="starKey" in reviewers.html')
        # The <p> attributes in either order, and a line break allowed before the star span.
        keys = re.findall(r'<p(?=[^>]*\bclass="sub")(?=[^>]*\bid="starKey")[^>]*>\s*<span class="star"[^>]*>([^<]*)</span>', src)
        self.assertEqual(len(keys), 1, 'expected one <p class="sub" id="starKey"> starting with a <span class="star">')
        para = re.search(r'<p(?=[^>]*\bid="starKey")[^>]*>.*?</p>', src, re.S)
        self.assertIsNotNone(para, "starKey paragraph not found in reviewers.html")
        self.assertNotIn("style=", para.group(0))  # styled in shared.css
        glyph = re.search(r'function starCell.*?<span class="star"[^>]*>(\\u[0-9a-f]{4})</span>`', src, re.S)
        self.assertIsNotNone(glyph, "starCell's star span (a \\uXXXX glyph) not found in reviewers.html")
        self.assertEqual(html.unescape(keys[0]), glyph.group(1).encode().decode("unicode_escape"))
        key = src.index('id="starKey"')
        legend = re.search(r'<details class="legend">.*?</details>', src, re.S)
        self.assertFalse(legend.start() <= key < legend.end())
        self.assertLess(key, src.index('<div id="people">'))
        for name in ("authors.html", "backports.html", "main.html"):
            self.assertNotIn("starKey", read_src(name))

    @needs_node
    def test_stale_approval_reads_stale_and_is_muted(self):
        p = g.shape(node(reviews=[review(user("fp1"), "APPROVED", D(5)), review(user("mt1"), "APPROVED", D(7))],
                         committed=D(6)), FP, MT, NOW)
        stale = next(r for r in p["reviewers"] if r["login"] == "fp1")
        row = g.people([p], sorted(FP), sorted(MT))
        own = next(x for x in row if x["login"] == "fp1")["prs"][0]
        got = reviewers_page(f"const p = {json.dumps(p)}, own = {json.dumps(own)};\n"
                      "console.log(JSON.stringify([reviewerCell(p), theirReviewCell(own)]));")
        self.assertTrue(stale["staleApproval"])
        pills = re.findall(r'<span class="pill (\w+)" title="([^"]*)">([^<]*)</span>', got[0])
        self.assertIn(("mute", "first-pass pool, manual, approved 35d ago, code changed since", "fp1: approved, stale"), pills)
        self.assertIn(("ok", "maintainer pool, manual", "mt1: approved"), pills)
        self.assertRegex(got[1], r'<span class="pill mute" title="Approved \d+d ago, code changed since[^"]*">approved, stale</span>')

    @needs_node
    def test_hostile_login_in_tag_and_star_tooltips(self):
        p = {"stage": "merge", "approvals": ["maintainer"], "reviewers": [
            {"login": HOSTILE, "approvalTag": "maintainer", "statusAt": "2026-12-08T00:00:00Z"}]}
        row = {"login": HOSTILE, "status": "Commented", "statusAt": "2026-12-08T00:00:00Z", "dismissed": False,
               "reRequested": False, "requestedNow": False, "reviewed": True, "via": "manual", "staleApproval": False,
               "newAuthorActivity": True, "newAuthorActivityKind": "comment", "newAuthorActivityAt": "2026-12-09T22:00:00Z",
               "newAuthorActivityAlso": [["commit", "2026-12-09T19:00:00Z"]]}
        got = reviewers_page(f"console.log(JSON.stringify([stageCell({json.dumps(p)}), theirReviewCell({json.dumps(row)})]));")
        for html in got:
            self.assertNotIn("<img", html)
            for title in re.findall(r'title="([^"]*)"', html):
                self.assertNotIn("<", title)
        self.assertIn("&quot;&gt;&lt;img src=x", got[0])  # the login is in the tag tooltip, escaped
        self.assertIn("after this review", got[1])


class StatusColumnTest(unittest.TestCase):
    """The Status column, its filters and sort, the turn cards, and the page labels."""

    @needs_node
    def test_status_cell(self):
        self.assertEqual(list(g.STAGES), ["draft", "merge", "author", "first", "reviewer"])  # rule order
        self.assertEqual(list(g.STAGES.values()), ["Draft", "Waiting on merge", "Waiting on author", "Needs first review",
                                                   "Waiting on reviewer"])
        page = reviewers_src()
        self.assertIn("${esc(STAGE_LABEL[p.stage])}", page)  # the turn pill reads the label from stageLabels
        p = {"stage": "merge", "approvals": ["first-pass", "maintainer"], "reviewers": [
            {"login": "mt1", "approvalTag": "maintainer", "statusAt": "2026-12-08T00:00:00Z"},
            {"login": "mt2", "approvalTag": "maintainer", "statusAt": "2026-12-09T00:00:00Z"},
            {"login": "fp1", "approvalTag": "first-pass", "statusAt": "2026-12-09T20:00:00Z"},
            {"login": "fp2", "approvalTag": None, "statusAt": "2026-12-01T00:00:00Z"}]}
        got = reviewers_page(f"console.log(JSON.stringify([stageCell({json.dumps(p)}), stageCell({{stage: 'first', approvals: [], reviewers: []}})]));")
        pills = re.findall(r'<span class="pill (\w+)" title="([^"]*)">([^<]*)</span>', got[0])
        # One turn pill, then the tags in display order (maintainer first) whatever order the data lists them in.
        self.assertEqual([(c, t) for c, _, t in pills], [("ok", "Waiting on merge"), ("ok", "\u2713 maintainer"),
                                                         ("ok", "\u2713 first pass")])
        self.assertEqual(pills[1][1], "mt1 approved 2d ago. mt2 approved 1d ago. No commits other than merge commits came after them, so these approvals from the maintainer pool still count.")
        self.assertEqual(pills[2][1], "fp1 approved 4h ago. No commits other than merge commits came after it, so this approval from the first-pass pool still counts.")
        self.assertEqual(got[0].count('class="pill'), 3)  # the stale fp2 approval gives no tag
        self.assertEqual(re.findall(r">([^<]*)</span>", got[1]), ["Needs first review"])

    def test_template_labels(self):
        page = reviewers_src()
        for label in ("CI passing", "CI failing", "CI running", "no CI", "merge conflict", "merge check pending",
                      "Not reviewed yet", "What do these columns mean?", "assigned manually", "not after their latest review",
                      "unsuccessful checks", ", re-requested", "not requested now", "requested, date unknown",
                      "&lt;login&gt;'s review", "<dt>Durations</dt>", "<dt>Other reviewers</dt>",
                      '<dt>Durations</dt><dd><p>Every age, idle time, wait and "N ago" on the page is measured from the event to the time the page was generated, shown in the "Generated" line.</p><p>Under a day it is rounded down to whole hours, such as "4h", or "&lt;1h" under an hour. From one day on it is rounded down to whole days, such as "1d" or "120d".</p></dd>',
                      # Ends at </p>: the owner removed the hover note and wants nothing in its place (the legend explains each hover).
                      "plus their own review and the other reviewers.</p>",
                      "Oldest and median are taken over awaiting PRs that are requested now, are not drafts and have a known date.",
                      "GitHub reports the head commit's check rollup as successful", "CI needs action",
                      "<h3>PRs by whose turn</h3>", "Each open PR has exactly one status", "<dt>Status</dt>",
                      '<button type="button">Status</button>', "No current approval", "Any turn"):
            assert_page_says(self, page, label)

    def test_plain_comments_rule_is_not_repeated(self):
        js = read_src("shared.js")
        self.assertIn("needs first review (non-draft)", js)
        for page in ("shared.js", "reviewers.html", "authors.html"):
            self.assertNotIn("plain PR comments", read_src(page), page)
        # The rule itself is in one place.
        src = read_src("generate.py", "generator")
        self.assertEqual(src.count('("Commented", "Changes requested")'), 1)
        self.assertIn("feedback = feedback_times(reviewers, latest)", src)

    def test_status_tips_are_short(self):
        """The status hovers give only the reason: no "acts next", no semicolon, one short sentence."""
        tips = re.search(r"const STAGE_TIP = \{(.*?)\n\};", read_src("shared.js"), re.S).group(1)
        lines = re.findall(r'^  \w+: "(.*)",$', tips, re.M)
        self.assertEqual(len(lines), len(g.STAGES))
        for tip in lines:
            self.assertNotRegex(tip, r"acts? next|;", tip)
            self.assertEqual(tip.count(". "), 0, tip)

    def test_legends_have_no_semicolons(self):
        """The owner finds clauses stitched with semicolons hard to read. HTML entities such as &lt; are not prose."""
        legend = re.search(r"const STATUS_LEGEND = `(.*?)`;", read_src("shared.js"), re.S).group(1)
        texts = {"STATUS_LEGEND": legend}
        for page in ("reviewers.html", "authors.html", "backports.html"):
            for i, block in enumerate(re.findall(r'<details class="legend".*?</details>', read_src(page), re.S)):
                texts[f"{page} legend {i}"] = block
        self.assertEqual(len(texts), 5)
        for name, text in texts.items():
            self.assertNotIn(";", re.sub(r"&#?\w+;", "", text), name)

    @needs_node
    def test_status_legend_is_shared_and_says_the_comments_rule_once(self):
        """Review Tracking and Author View render the same Status entry (STATUS_LEGEND), and each legend states the
        plain-comments rule exactly once, in that entry."""
        rule = "A plain comment on the PR does not count as a review."
        got = {}
        for page in ("reviewers.html", "authors.html"):
            static = re.search(r'<details class="legend">.*?</details>', read_src(page), re.S).group(0)
            self.assertIn('<dt>Status</dt><dd id="statusLegend"></dd>', static, page)
            got[page] = run_page(page, site_data(), "console.log(JSON.stringify(FAKE.els.statusLegend.innerHTML));")
            self.assertEqual((static + got[page]).count(rule), 1, page)
        self.assertEqual(got["reviewers.html"], got["authors.html"])
        self.assertIn("<b>Waiting on merge</b> means", got["reviewers.html"])

    @needs_node
    def test_turn_cards_in_rule_order(self):
        got = run_page("reviewers.html", site_data(), 'console.log(JSON.stringify(FAKE.els.cards.innerHTML));')
        labels = re.findall(r'<div class="k">([^<]*)</div>', got)
        self.assertFalse(any("\u2713" in k for k in labels))
        turns = [i for i, k in enumerate(labels) if k.split(" (")[0] in
                 ("drafts", "waiting on merge", "waiting on author", "needs first review", "waiting on reviewer")]
        self.assertEqual([labels[i].split(" (")[0] for i in turns],
                         ["drafts", "waiting on merge", "waiting on author", "needs first review", "waiting on reviewer"])
        self.assertEqual(turns, list(range(turns[0], turns[0] + 5)))  # next to each other

    @needs_node
    def test_status_filter_and_sort_on_reviewers_page(self):
        rv = lambda who, st: review(user(who), st, D(5))
        prs = [g.shape(node(number=n, **kw), FP, MT, NOW) for n, kw in enumerate([
            dict(reviews=[rv("fp1", "APPROVED")]), dict(reviews=[rv("mt1", "APPROVED")]), dict(),
            dict(reviews=[rv("zed", "COMMENTED")]), dict(draft=True), dict(reviews=[rv("zed", "APPROVED")])], 1)]
        data = {"repo": "o/r", "poolsMissing": False, "generatedAt": "x", "generatedAtIso": GEN_ISO, "stageLabels": g.STAGES,
                "summary": g.summarize(prs, NOW), "people": g.people(prs, sorted(FP), sorted(MT)), "prs": prs}
        heads = re.findall(r'<th( class="num")? data-k="(\w+)"><button type="button">([^<]+)</button>',
                           read_src("reviewers.html"))
        body = r"""
const nums = () => [...FAKE.tbody.innerHTML.matchAll(/>#(\d+)</g)].map(m => +m[1]);
const out = {};
FAKE.click("Status"); out.asc = nums(); FAKE.click("Status"); out.desc = nums();
FAKE.els.fStage.value = "reviewer"; render(); out.reviewer = nums();
FAKE.els.fStage.value = ""; FAKE.els.fTag.value = "first-pass"; render(); out.fp = nums();
FAKE.els.fTag.value = "none"; render(); out.none = nums(); out.count = FAKE.els.count.textContent;
out.stageOpts = FAKE.els.fStage.innerHTML; out.tagOpts = FAKE.els.fTag.innerHTML;
console.log(JSON.stringify(out));"""
        got = run_page("reviewers.html", data, body, pre=f"globalThis.HEADS = {json.dumps(heads)};\n")
        # Rule order (draft, merge, author, first, reviewer); within a turn the strongest tag first, then PR number.
        self.assertEqual(got["asc"], [5, 2, 4, 3, 1, 6])
        self.assertEqual(got["desc"], [6, 1, 3, 4, 2, 5])
        self.assertEqual(sorted(got["reviewer"]), [1, 6])
        self.assertEqual(got["fp"], [1])
        self.assertEqual((sorted(got["none"]), got["count"]), ([3, 4, 5], "3 of 6 PRs"))
        self.assertEqual(re.findall(r">([^<]+)</option>", got["stageOpts"]), list(g.STAGES.values()))
        self.assertEqual(re.findall(r">([^<]+)</option>", got["tagOpts"]), ["\u2713 maintainer", "\u2713 first pass",
                                                                           "\u2713 reviewer"])


class AuthorViewTest(unittest.TestCase):
    """Author View: one row per author, the expanded PRs, filters, sort and labels."""

    @needs_node
    def test_sort_state_in_button_name(self):
        """The Author View headings are not th, so the active sort and its direction are in the button's name;
        a th heading (Review Tracking) gets no aria-label: aria-sort already says it there."""
        heads = re.findall(r'<div( class="num")? data-k="(\w+)"><button type="button">([^<]+)</button>',
                           read_src("authors.html"))
        data = {k: author_data()[k] for k in g.SITE_PAGES[2][2]}
        body = r"""
const names = () => Object.fromEntries(FAKE.heads.filter(h => h.button["aria-label"]).map(h => [h.label, h.button["aria-label"]]));
const out = {initial: names(), sort: FAKE.heads.find(h => h["aria-sort"]).label};
FAKE.click("Open PRs"); out.flipped = names(); FAKE.click("Oldest"); out.moved = names();
console.log(JSON.stringify(out));"""
        got = run_page("authors.html", data, body, pre=f"globalThis.HEADS = {json.dumps(heads)}; globalThis.HEAD_TAG = 'DIV';\n")
        self.assertEqual((got["initial"], got["sort"]), ({"Open PRs": "Open PRs, sorted descending"}, "Open PRs"))
        self.assertEqual(got["flipped"], {"Open PRs": "Open PRs, sorted ascending"})
        self.assertEqual(got["moved"], {"Oldest": "Oldest, sorted descending"})
        th = re.findall(r'<th( class="num")? data-k="(\w+)"><button type="button">([^<]+)</button>', read_src("reviewers.html"))
        body = r"""FAKE.click("Age");
console.log(JSON.stringify(FAKE.heads.map(h => [h.label, h["aria-sort"] || null, h.button["aria-label"] || null])));"""
        got = run_page("reviewers.html", {k: v for k, v in site_data().items() if k not in ("authors", "backports")}, body, pre=f"globalThis.HEADS = {json.dumps(th)};\n")
        self.assertEqual([g_ for g_ in got if g_[1]], [["Age", "ascending", None]])
        self.assertFalse([g_ for g_ in got if g_[2]])

    @needs_node
    def test_authors_page(self):
        heads = re.findall(r'<div( class="num")? data-k="(\w+)"><button type="button">([^<]+)</button>',
                           read_src("authors.html"))
        self.assertEqual([h[2] for h in heads], ["Author", "Open PRs", "Waiting on author", "Waiting on reviewer",
                                                 "Needs first review", "Waiting on merge", "Drafts", "Failing / conflicted",
                                                 "Oldest", "Median age"])
        data = {k: author_data()[k] for k in g.SITE_PAGES[2][2]}
        body = r"""
const who = () => [...FAKE.els.authorRows.innerHTML.matchAll(/<div class="who">([^<]*)<\/div>/g)].map(m => m[1]);
const out = {initial: who(), count: FAKE.els.count.textContent, html: FAKE.els.authorRows.innerHTML};
FAKE.click("Oldest"); out.oldest = who();
FAKE.click("Author"); out.az = who(); FAKE.click("Author"); out.za = who();
FAKE.els.q.value = "ALI"; drawAuthors(); out.filtered = who(); out.fcount = FAKE.els.count.textContent;
FAKE.els.q.value = ""; FAKE.els.fStage.value = "author"; drawAuthors(); out.turn = who();
out.turnRows = [...FAKE.els.authorRows.innerHTML.matchAll(/>#(\d+)</g)].map(m => +m[1]);
FAKE.els.fStage.value = ""; FAKE.els.fTag.value = "maintainer"; drawAuthors(); out.tag = who();
FAKE.els.fTag.value = "none"; drawAuthors(); out.none = who();
FAKE.els.fTag.value = ""; FAKE.click("Waiting on author"); out.byAuthorTurn = who();
const c = prCells(prByNum[1]); out.shared1 = [c.pr, c.title, c.age, c.idle, c.checks, c.stage];
console.log(JSON.stringify(out));"""
        got = run_page("authors.html", data, body, pre=f"globalThis.HEADS = {json.dumps(heads)};\n")
        self.assertEqual(got["initial"], ["alice", "carol", "bob", "Dave", "valkeyrie-ops"])
        self.assertEqual(got["count"], "5 of 5 authors")
        self.assertEqual(got["oldest"][:3], ["alice", "carol", "bob"])  # 39 days each, then open PRs, then login
        self.assertEqual(got["az"], ["alice", "bob", "carol", "Dave", "valkeyrie-ops"])
        self.assertEqual(got["za"], got["az"][::-1])
        self.assertEqual((got["filtered"], got["fcount"]), (["alice"], "1 of 5 authors"))
        # The turn and tag filters keep only matching PRs, and only authors who have one.
        self.assertEqual((got["turn"], got["turnRows"]), (["Dave"], [7]))
        self.assertEqual(got["tag"], ["bob"])
        self.assertEqual(got["none"], ["valkeyrie-ops", "Dave", "carol", "alice"])  # still sorted Z to A by Author
        # Sorting on a turn column: most waiting on author first, then open PRs, then login.
        self.assertEqual(got["byAuthorTurn"], ["Dave", "alice", "carol", "bob", "valkeyrie-ops"])
        # One expandable row per author; its summary numbers in the header order.
        rows = got["html"].split('<details class="person">')[1:]
        stats = [re.findall(r"<b>([^<]*)</b>", r) for r in rows]
        self.assertEqual(stats[0], ["3", "0", "1", "1", "0", "1", "2", "39d", "2d"])  # alice
        # Expanded: PR | Title | Age | Idle | Reviewers | Checks | Status, cells from prCells, no Author column.
        self.assertEqual(re.findall(r'<th(?: class="num")?>([^<]*)</th>', rows[0]),
                         ["PR", "Title", "Age", "Idle", "Reviewers", "Checks", "Status"])
        alice_rows = rows[0].split("<tbody>")[1].split("<tr>")[1:]
        self.assertEqual([re.search(r">#(\d+)<", r).group(1) for r in alice_rows], ["1", "3", "2"])
        self.assertEqual([r.count("<td") for r in alice_rows], [7, 7, 7])
        # The same cells, in the same order, as every other PR table; Reviewers sits between Idle and Checks.
        shared = got["shared1"]
        self.assertIn("".join(shared[:4]) + "<td>", alice_rows[0])
        self.assertIn("</td>" + "".join(shared[4:]) + "</tr>", alice_rows[0])
        self.assertNotIn("https://github.com/alice", rows[0].split("<tbody>")[1])  # no Author cell
        for want in ("fp1: changes requested", "CI failing", "merge conflict", '<span class="pill info" title="The author responded to feedback'):
            self.assertIn(want, alice_rows[2])
        # A user links to their PRs on GitHub and their profile; the bot gets neither, as in the Author column.
        self.assertIn("author%3Aalice", rows[0])
        self.assertIn('<a href="https://github.com/alice">alice</a>', rows[0])
        self.assertNotIn("<a href", rows[4].split("<table")[0].split("</summary>")[1])
        self.assertIn("by valkeyrie-ops. 0 failing CI, 0 with a merge conflict.", rows[4])

    @needs_node
    def test_authors_page_hostile_login_singular_and_case(self):
        ns = author_nodes()
        ns[4]["author"] = user('<img src=x onerror=alert(1)>"Ev')
        prs = [g.shape(n, FP, MT, NOW) for n in ns]
        d = author_data()
        d.update({"summary": g.summarize(prs, NOW), "prs": prs, "authors": g.authors(prs, NOW)})
        data = {k: d[k] for k in g.SITE_PAGES[2][2]}
        body = r"""
const who = () => [...FAKE.els.authorRows.innerHTML.matchAll(/<div class="who">([^<]*)<\/div>/g)].map(m => m[1]);
const out = {html: FAKE.els.authorRows.innerHTML};
FAKE.els.q.value = "dave"; drawAuthors(); out.lower = who(); FAKE.els.q.value = "DAVE"; drawAuthors(); out.upper = who();
FAKE.els.q.value = "aLiCe"; drawAuthors(); out.mixed = who();
console.log(JSON.stringify(out));"""
        got = run_page("authors.html", data, body)
        self.assertNotIn("<img", got["html"])
        self.assertIn("&lt;img src=x onerror=alert(1)&gt;&quot;Ev", got["html"])
        # The login filter ignores letter case both ways.
        self.assertEqual((got["lower"], got["upper"], got["mixed"]), (["Dave"], ["Dave"], ["alice"]))
        # One PR reads "1 open PR by", more read "N open PRs by".
        self.assertIn("1 open PR by", got["html"])
        self.assertIn("3 open PRs by", got["html"])
        self.assertNotIn("1 open PRs", got["html"])

    def test_authors_page_labels(self):
        src = read_src("authors.html")
        for label in ("<dt>Open PRs</dt>", "<dt>Waiting on author</dt>", "<dt>Waiting on reviewer</dt>",
                      "<dt>Needs first review</dt>", "<dt>Waiting on merge</dt>", "<dt>Drafts</dt>", "<dt>Failing / conflicted</dt>",
                      "<dt>Overlaps</dt>", "<dt>Oldest / median age</dt>", "<dt>Expanded rows</dt>", "<dt>Durations</dt>",
                      "<dt>Bots</dt>", "<dt>Status</dt>", "A PR with both counts once",
                      "They never overlap and add up to Open PRs. Failing / conflicted can overlap any of them, drafts included."):
            assert_page_says(self, src, label)

    def test_sort_buttons_stay_on_narrow_screens(self):
        # Inside @media (max-width: 760px): the people-head headers are hidden (Review Tracking's is decorative), but
        # Author View's #authorsHead, which holds the sort buttons, is shown as a row of buttons and never hidden.
        css = read_src("shared.css")
        start = css.index("@media (max-width: 760px) {")
        block = re.sub(r"/\*.*?\*/", "", css[css.index("{", start) + 1:css.index("\n}", start)], flags=re.S)
        rules = {sel.strip(): body for sel, body in re.findall(r"([^{}]+)\{([^{}]*)\}", block)}
        self.assertIn("display: none", rules[".people-head"])
        self.assertIn("display: flex", rules["#authorsHead"])
        for sel, body in rules.items():
            if "#authorsHead" in sel:
                self.assertNotIn("display: none", body, sel)
        self.assertIn('<div class="people-head" id="authorsHead">', read_src("authors.html"))
        self.assertIn('<div class="people-head" aria-hidden="true">', reviewers_src())

    def test_authors_legend_says_bots_are_left_out(self):
        src = read_src("authors.html")
        self.assertIn("<dt>Reviewers</dt><dd><p>Every human reviewer of the PR", src)
        self.assertIn("Bot and AI reviewers are left out", src)


class HomeTest(unittest.TestCase):
    """Home: one panel per dashboard with numbers read from the linked pages, and the old-link forwarding."""

    @needs_node
    def test_main_page(self):
        data = {k: site_data()[k] for k in g.SITE_PAGES[0][2]}
        got = run_page("main.html", data, 'console.log(JSON.stringify({panels: FAKE.els.panels.innerHTML, '
                       'sub: FAKE.els.sub.innerHTML, foot: FAKE.els.foot.innerHTML}));', root="./")
        panels = main_panels(got)
        # One panel per dashboard in the nav's order, all three in one row of equal panels.
        self.assertEqual([(h, n) for h, n, _, _, _ in panels], [("./reviewers/", "Review Tracking"),
                         ("./backports/", "Backport Tracking"), ("./authors/", "Author View")])
        self.assertEqual(got["panels"].count('<a class="dpanel" '), 3)
        # The note about the backports number sits inside the Backport Tracking panel, not under Author View.
        self.assertEqual([n for _, n, _, _, body in panels if 'id="bpNote"' in body], ["Backport Tracking"])
        self.assertIn("not available", panels[1][3])  # no backports data in this run: no number
        self.assertEqual(panels[1][2], [])
        # Review Tracking: four of that page's own cards, each with the same number and its counted term.
        rev = run_page("reviewers.html", site_data(), 'console.log(JSON.stringify(FAKE.els.cards.innerHTML));')
        card = re.compile(r'<div class="card" role="group" aria-label="[^"]*"><div class="v">(.*?)</div><div class="k">([^<]*)</div></div>')
        rev_cards = card.findall(rev)
        self.assertEqual(len(rev_cards), 11)
        self.assertEqual([(v, k) for v, k, _ in panels[0][2]], [(v, k.split(" (")[0]) for v, k in (rev_cards[i] for i in (0, 6, 7, 1))])
        self.assertEqual(panels[0][2][1][2], rev_cards[6][1])  # the whole label is the tooltip
        s = data["summary"]
        self.assertEqual([v for v, _, _ in panels[0][2]], [str(s["open"]), str(s["stages"]["first"]), str(s["stages"]["reviewer"]), "1d"])
        # Author View: the authors it lists and the sum of its Waiting on author column.
        self.assertEqual([(v, k) for v, k, _ in panels[2][2]],
                         [(str(len(data["authors"])), "authors with open PRs"),
                          (str(sum(a["waitingOnAuthor"] for a in data["authors"])), "PRs waiting on author")])
        self.assertIn("Generated 2026-12-10 00:00 UTC", got["sub"])
        self.assertIn('<a href="./data.json">data.json</a>', got["foot"])
        # Every panel is a link that keyboard users see focused.
        self.assertIn("a.dpanel:focus-visible", read_src("shared.css"))

    def test_main_page_leads_with_the_project(self):
        src = read_src("main.html")
        self.assertIn("<title>Valkey Search</title>", src)
        self.assertEqual(re.findall(r"<h1\b[^>]*>([^<]*)</h1>", src), ["Valkey Search"])
        # The project first, then the Dev portal with the dashboards: its heading is the page's only h2.
        self.assertEqual(re.findall(r"<h2\b[^>]*>([^<]*)</h2>", src), ["Dev portal"])
        # The documentation link: this exact URL, once, the href of the page's main action, above the Dev portal section.
        self.assertEqual(src.count("https://valkey.io/topics/search/"), 1)
        cta = re.search(r"<a\b(?=[^>]*\bclass=\"cta\")[^>]*\bhref=\"https://valkey\.io/topics/search/\"", src)
        self.assertIsNotNone(cta)
        start = src.index('<section class="dashsec"')
        self.assertLess(cta.start(), start)
        # The freshness line and the out-of-date warning are about the dashboards' data: inside their section.
        sec = src[start:src.index("</section>", start)]
        for el in ('id="sub"', 'id="stale"', 'id="panels"'):
            self.assertIn(el, sec)
        # The summary paragraph: once, inside the intro, before the Dev portal (its words are not pinned).
        intro = re.search(r'<header class="intro">.*?</header>', src, re.S)
        self.assertEqual(src.count('<p class="summary">'), 1)
        self.assertIn('<p class="summary">', intro.group(0))
        self.assertLess(intro.end(), start)
        self.assertIn("a.cta:focus-visible", read_src("shared.css"))

    @needs_node
    def test_main_page_source_link(self):
        # The source link's words are in the HTML; the script sets only its href, from the data's repository.
        data = {k: site_data()[k] for k in g.SITE_PAGES[0][2]}
        got = run_page("main.html", data, "console.log(JSON.stringify({href: FAKE.els.src.href}));", root="./")
        self.assertEqual(got["href"], f"https://github.com/{data['repo']}")

    @needs_node
    def test_main_page_panel_words(self):
        data = {k: site_data()[k] for k in g.SITE_PAGES[0][2]}
        got = run_page("main.html", data, 'console.log(JSON.stringify({panels: FAKE.els.panels.innerHTML}));', root="./")
        panels = {name: (nums, text) for _, name, nums, text, _ in main_panels(got)}
        # Author View's counted term is that page's own column heading.
        heads = re.findall(r'<button type="button">([^<]+)</button>', read_src("authors.html"))
        self.assertEqual(panels["Author View"][0][1][1], "PRs waiting on author")
        self.assertIn("Waiting on author", heads)
        for name, what in (("Review Tracking", "For reviewers: "), ("Backport Tracking", "For backporters: "), ("Author View", "For authors: ")):
            self.assertIn(what, panels[name][1], name)


if __name__ == "__main__":
    unittest.main()

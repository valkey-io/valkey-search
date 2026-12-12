"""Backport Tracking and Home's Backport Tracking panel: the scripts run in node on the page data."""

import json
import os
import re
import tempfile
import unittest
from unittest import mock

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    EL, NOW, TABLES_JS, TEST_BOARDS, all_boards_renamed, backports_page, board_warning, boards_patch, bp_panel, fake_fetch,
    needs_node, raw_fixture, read_src, release_tables_data, site_data, summary_of, sweep, warnings_printed,
)
import backports as bp  # noqa: E402
import generate  # noqa: E402


# The release boards these tests are written for (helpers.TEST_BOARDS) replace backports.BOARDS while they run.
_boards = boards_patch()


def setUpModule():
    _boards.start()


def tearDownModule():
    _boards.stop()


class BackportPageTest(unittest.TestCase):
    """Backport Tracking: escaping, the release summaries and notes, the tables, the four steps, and no board status stated where the board was not read."""

    def test_page_escapes(self):
        with open(os.path.join(generate.PAGES_DIR, "backports.html"), encoding="utf-8") as f:
            page = generate.render(f.read(), bp.build(raw_fixture(), NOW, fetch=fake_fetch))
        self.assertNotIn("<img src=x", page)
        self.assertNotIn("javascript:", page)
        self.assertEqual(page.count("SHARED-BEGIN"), 0)  # the site's shared assets, not a copy
        self.assertEqual(page.count('src="../assets/shared.js"'), 1)
        self.assertNotIn("<style", page)
        self.assertIn("Not backported yet", page)
        self.assertNotIn("Waiting to be backported", page)
        self.assertIn('id="how"', page)
        self.assertNotIn("by hand)", page)

    @needs_node
    def test_pools_note(self):
        """The note above Open sweep PRs shows only when an open sweep's rows were shaped without the pools file."""
        self.assertEqual(bp.open_sweep_rows([], set(), None, None, "o", "r", NOW), ([], False))  # no open sweep
        self.assertIn('id="poolsNote" hidden', read_src("backports.html"))  # the fake DOM makes any id on demand
        for pools, missing in ((([], ["maint"]), False), (None, True)):
            with mock.patch.object(generate, "fetch_pools", lambda *a, pools=pools: pools):
                d = bp.build(raw_fixture(), NOW, token="t", owner="o", repo="r", fetch=fake_fetch)
            self.assertTrue(d["openSweeps"])
            self.assertIs(d["poolsMissing"], missing)
            self.assertIs(backports_page(d, "console.log(JSON.stringify(FAKE.els.poolsNote.hidden));"), not missing)

    @needs_node
    def test_counted_sentences_read_right_for_one_and_several(self):
        """The fix PR line and the closed-sweep pill are worded to fit one item as well as several."""
        d = bp.build(raw_fixture(), NOW, fetch=fake_fetch)
        self.assertEqual(len(d["sweepFixes"]), 1)
        fixes = backports_page(d, "console.log(JSON.stringify(FAKE.els.fixes.innerHTML));")
        self.assertTrue(fixes.startswith("A fix PR that targets a sweep branch is not a backport"), fixes)
        row = dict(d["rows"][0], sweep=None)
        for closed, want in (([52], "only in closed sweep #52"), ([52, 53], "only in closed sweeps #52, #53")):
            cell = backports_page(d, f"console.log(JSON.stringify(sweepCell({json.dumps(dict(row, closedOnly=closed))})));")
            self.assertIn(f">{want}</span>", cell)

    @needs_node
    def test_release_summaries_and_notes(self):
        """Run the page's scripts (shared.js, then its own) in node against a fake DOM and read the cards and notes."""
        raw = raw_fixture()
        raw["sweeps"][0]["body"] = "## Successful\n| #1 | t | |\n"
        raw["boards"]["1.3"]["url"] = "javascript:alert(1)"
        with warnings_printed() as warned:
            d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertEqual([w.split(" body:")[0] for w in warned], ["warning: sweep #50 (1.3, merged)"])
        got = backports_page(d,
                       "console.log(JSON.stringify({cards: FAKE.els.rels.innerHTML, fmt: FAKE.els.formatNote.textContent,"
                       " fmtHidden: FAKE.els.formatNote.hidden, nav: FAKE.els.nav.innerHTML, links: FAKE.els.boardLinks.innerHTML}));")
        self.assertIn("<b>0</b> waiting<", got["cards"])          # shown even at 0
        self.assertIn("in an open sweep (none open)", got["cards"]) # shown even at 0
        self.assertNotIn(" skipped<", got["cards"])       # 0: left out
        self.assertIn("<b>1</b> waiting<", summary_of(got["cards"], "1.3"))
        self.assertNotIn("javascript:", got["cards"])
        self.assertNotIn("javascript:", got["links"])
        self.assertFalse(got["fmtHidden"])
        self.assertIn("#50", got["fmt"])
        self.assertIn('aria-current="page">Backport Tracking</a>', got["nav"])

    @needs_node
    def test_no_board_status_without_the_board(self):
        d = bp.build(raw_fixture("HTTP 403 reading project 69", eligibility=EL), NOW, fetch=fake_fetch)
        got = backports_page(d, "console.log(JSON.stringify({cards: FAKE.els.rels.innerHTML}));")
        self.assertIn("</b> suggested<", got["cards"])
        self.assertIn("</b> sweep merged<", got["cards"])
        self.assertNotIn("not on the board", got["cards"])
        self.assertNotIn("no board status", got["cards"])
        self.assertNotIn("board status not Done", got["cards"])
        self.assertNotIn("board status is not Done", got["cards"])
        self.assertIn("the board was not read", got["cards"])
        # The suggested pill's tooltip states no board status either.
        js = ("const r = DATA.rows.find(r => r.state === 'suggested'); console.log(JSON.stringify({tip: stateTip(r),"
              " merged: stateTip(DATA.rows.find(r => r.state === 'merged'))}));")
        tips = backports_page(d, js)
        for t in tips.values():
            self.assertNotIn("not on the board", t)
            self.assertNotIn("no board status", t)
            self.assertNotIn("is not Done", t)
            self.assertIn("board was not read", t)

    @needs_node
    def test_recent_fold_and_waiting_tooltip(self):
        raw = raw_fixture()
        raw["sweeps"].append(dict(raw["sweeps"][0], number=52, state="CLOSED", mergedAt=None, closedAt="2026-12-02T00:00:00Z",
                                  body="## Applied\n| #3 | three | |\n"))
        items = raw["boards"]["1.3"]["items"]
        for n in range(100, 125):  # 25 Done pairs, all listed in the merged sweep #50
            items.append({"number": n, "status": "Done", "statusAt": f"2026-12-0{1 + n % 8}T00:00:00Z",
                          "pr": {"number": n, "title": f"t{n}", "url": f"https://x/{n}", "state": "MERGED",
                                 "mergedAt": "2026-11-01T00:00:00Z", "baseRefName": "main", "author": None}})
        raw["sweeps"][0]["body"] += "".join(f"| #{n} | t | |\n" for n in range(100, 125))
        d = bp.build(raw, NOW, fetch=fake_fetch)
        got = backports_page(d, "console.log(JSON.stringify({top: FAKE.els.recentTop.innerHTML, more: FAKE.els.recentMore.innerHTML,"
                          " fold: FAKE.els.recentFold.hidden, btn: FAKE.els.recentToggle.textContent,"
                          " tip: stateTip(DATA.rows.find(r => r.number === 3))}));")
        self.assertEqual((got["top"].count("<tr>"), got["more"].count("<tr>")), (20, 6))
        self.assertFalse(got["fold"])
        self.assertEqual(got["btn"], "Show 6 more (26 in all)")
        self.assertIn('No open sweep lists it, and no merged sweep lists it under "Applied". Closed sweep #52 listed it', got["tip"])

    @needs_node
    def test_hostile_release_name_in_the_table_headers(self):
        """A release name comes from GitHub (a sweep's base branch): it must not reach the column keys unescaped."""
        hostile = '9.9"><img src=x onerror="alert(1)">'
        d = json.loads(json.dumps(release_tables_data()).replace('"1.1"', json.dumps(hostile)))
        self.assertIn(hostile, d["releases"])
        got = backports_page(d, 'const before = FAKE.els.allTbl.innerHTML; sortBy("all", "s" + %s);'
                          ' console.log(JSON.stringify({before, after: FAKE.els.allTbl.innerHTML, sections: FAKE.els.rels.innerHTML}));'
                       % json.dumps(hostile))
        key = 'data-k="s9.9&quot;&gt;&lt;img src=x onerror=&quot;alert(1)&quot;&gt;"'
        for html in (got["before"], got["after"], got["sections"]):
            self.assertNotIn("<img", html)
        self.assertIn(key, got["before"])
        self.assertIn(key + ' aria-sort="ascending"', got["after"])  # sorting by that column works

    @needs_node
    def test_per_release_and_across_tables_add_up(self):
        d = release_tables_data()
        got = backports_page(d, TABLES_JS)
        self.assertEqual(got["rels"], ["1.3", "1.2", "1.1", "1.0"])  # newest first
        st = got["start"]
        unfinished = [(r["number"], r["release"]) for r in d["rows"] if r["state"] != "backported"]
        # The per-release tables hold exactly the pairs not backported yet; All releases every PR among them.
        self.assertEqual(sorted((n, rel) for rel, ns in st["rel"].items() for n in ns or []), sorted(unfinished))
        self.assertEqual(sorted(st["all"]), sorted({n for n, _ in unfinished}))
        self.assertEqual(st["rel"]["1.0"], None)  # nothing outstanding: no table
        self.assertIn("Nothing is outstanding. Every tracked pair of 1.0 has board status Done.", got["sections"])
        self.assertEqual(len(unfinished), d["overview"]["unfinished"])
        self.assertIn(f"{len(unfinished)} (source PR, release) pairs, with 4 in 1.3, 1 in 1.2, 1 in 1.1 and 0 in 1.0.", got["totals"])
        self.assertIn(f"one row for each of the {len(set(st['all']))} source PRs", got["totals"])
        self.assertEqual(st["count"], f"{len(unfinished)} of {len(unfinished)} pairs, {len(st['all'])} of {len(st['all'])} source PRs")
        # Release columns newest first, no Target release column; #1: backported on 1.3 (grey), suggested on 1.1;
        # #2 is tracked for 1.3 only, so its other cells are empty.
        heads = re.findall(r'<button type="button">([^<]*)</button>', st["allHtml"])
        self.assertEqual(heads, ["PR", "Title", "Author", "Merged", "1.3", "1.2", "1.1", "1.0"])
        self.assertNotIn("Target release", got["sections"] + st["allHtml"])
        row = lambda n: re.search(rf'>#{n}</a></td>(.*?)</tr>', st["allHtml"], re.S).group(1)
        cells = lambda n: re.findall(r"<td[^>]*>(.*?)</td>", row(n))[3:]
        c1 = cells(1)
        self.assertIn('class="mute"', c1[0]); self.assertIn(">backported<", c1[0])
        self.assertEqual((c1[1], c1[3]), ("", ""))
        self.assertIn(">suggested<", c1[2])
        self.assertIn("in open sweep #51", cells(2)[0])
        self.assertEqual(cells(2)[1:], ["", "", ""])
        # Filter: nothing matches in any table; a state filter keeps only PRs with a pair in that state.
        self.assertEqual((got["none"]["all"], [v for v in got["none"]["rel"].values() if v]), ([], []))
        self.assertIn("No source PRs match these filters.", got["none"]["allHtml"])
        self.assertTrue(got["none"]["allCount"].startswith("0 of "))
        self.assertEqual(sorted(got["sugg"]["all"]), [1, 8])
        self.assertEqual(got["sugg"]["rel"]["1.3"], [8])
        # Sorting, per table: first click on PR sorts largest first, the next flips it; a release column by state.
        self.assertEqual(got["byNumber"]["rel"]["1.3"], [8, 5, 3, 2])
        self.assertEqual(got["byNumberDown"]["rel"]["1.3"], [2, 3, 5, 8])
        self.assertEqual(got["by11"]["all"][0], 1)  # the only PR tracked for 1.1

    @needs_node
    def test_tables_without_the_boards(self):
        d = release_tables_data(boards=False)
        got = backports_page(d, TABLES_JS)
        st = got["start"]
        self.assertEqual(sum(len(v or []) for v in st["rel"].values()), d["overview"]["unfinished"])
        self.assertEqual(st["rel"]["1.0"], [9])
        self.assertNotIn("Nothing is outstanding", got["sections"])
        self.assertIn("board not read", got["sections"])
        self.assertNotIn(">backported<", st["allHtml"])  # without the boards nothing is backported

    def test_four_steps_at_the_top(self):
        src = read_src("backports.html")
        how = re.search(r'<section id="how"[^>]*>(.*?)</section>', src, re.S).group(1)
        self.assertLess(src.index('<section id="how"'), src.index('id="unfinTitle"'))  # before any table
        self.assertEqual(src.count('id="how"'), 1)
        self.assertEqual(src.count(">How backporting works<"), 1)  # the old section further down is gone
        strip = how.split('<details')[0]
        steps = re.findall(r'<li class="step"><span class="actor">([^<]*)</span><b>([^<]*)</b>\s*<p>(.*?)</p>\s*<div class="spills">(.*?)</div></li>', strip, re.S)
        self.assertEqual([(a, b) for a, b, _, _ in steps], [("Bot", "Bot suggests"), ("Maintainer", "Maintainer marks it"),
                         ("Bot, then a maintainer", "Bot opens a sweep PR"), ("Bot", "Board status turns Done")])
        self.assertEqual([re.findall(r">([^<]+)</span>", p) for _, _, _, p in steps],
                         [["suggested"], ["waiting"], ["in open sweep", "needs attention", "skipped", "sweep merged"], ["backported"]])
        # Each step's sentence names who acts and what marks the step done.
        for (_, _, text, _), facts in zip(steps, (("valkeyrie-ops", "release branches it thinks the fix applies to"),
                                                  ("project board", '"To be backported"', "the only"),
                                                  ('"[backport] Backport sweep for &lt;release&gt;"', "reviews and merges"),
                                                  ("on the release branch", "Done", "usually within the hour"))):
            for f in facts:
                self.assertIn(f, text)
        # The details stay, collapsed, right under the strip.
        details = re.search(r'<details class="legend" id="howDetails"><summary>Details and exceptions</summary>(.*?)</details>', how, re.S).group(1)
        for f in ("once a day", "last seven days", "highly confident", "manual-backport.yml", "write access to valkey-ci-agent",
                  "poller", "Applied, Skipped or Needs attention", "cherry-picked by hand", 'id="howNote"',
                  # One row per step, titled as its card in the strip, then one row per note.
                  "<dt>1. Bot suggests</dt>", "<dt>2. Maintainer marks it</dt>", "<dt>3. Bot opens a sweep PR</dt>",
                  "<dt>4. Board status turns Done</dt>", '<dd id="boardsWhat">', '<dd id="howReads">', '<dd id="howStates">'):
            self.assertIn(f, details)

    @needs_node
    def test_no_card_on_the_page(self):
        for d in (release_tables_data(), release_tables_data(boards=False)):
            got = backports_page(d, "console.log(JSON.stringify(Object.values(FAKE.els).map(e => e.innerHTML + ' ' + e.textContent)"
                              ".concat(DATA.rows.map(stateTip))));")
            static = re.sub(r"<script>.*?</script>", "", read_src("backports.html"), flags=re.S)
            for text in got + [static]:
                self.assertIsNone(re.search(r"\bcards?\b", text, re.I), re.search(r".{60}\bcards?\b.{60}", text, re.I | re.S))
        self.assertNotIn('"card"', json.dumps(release_tables_data()["rows"]))
        self.assertIn("boardStatus", release_tables_data()["rows"][0])
        self.assertIn("other-status", bp.STATES)

    @needs_node
    def test_no_board_status_for_rows_of_an_unread_release(self):
        """Every board failed the check, or only 1.2 did: no legend entry or tooltip states a board status for its rows."""
        def raw():
            r = raw_fixture(eligibility=EL)
            sweep = r["sweeps"][0]
            # 1.3: #7 (board status Done) only in a closed sweep. 1.2: #9 (Done) in a merged sweep that was reverted.
            r["sweeps"].append(dict(sweep, number=52, state="CLOSED", mergedAt=None, closedAt="2026-12-06T00:00:00Z",
                                    body="## Applied\n| #7 | seven | |\n"))
            r["sweeps"].append(dict(sweep, number=53, baseRefName="1.2", headRefName="agent/backport/sweep/1.2",
                                    title="[backport] Backport sweep for 1.2", body="## Applied\n| #9 | nine | |\n| #6 | six | |\n"))
            r["reverts"] = [{"number": 54, "url": "https://x/54", "mergedAt": "2026-12-07T00:00:00Z", "baseRefName": "1.2",
                             "headRefName": "revert-53-agent/backport/sweep/1.2"}]
            done = lambda n: {"number": n, "status": "Done", "statusAt": "2026-12-06T00:00:00Z", "pr": {
                "number": n, "title": f"t{n}", "url": f"https://x/{n}", "state": "MERGED", "mergedAt": "2026-12-01T00:00:00Z",
                "baseRefName": "main", "author": None}}
            r["boards"]["1.2"]["items"] = [done(9), done(6)]
            for b in r["boards"].values():
                b["statusOptions"] = ["To be backported", "Done"]
            return r
        partial = raw()
        partial["boards"]["1.2"]["statusOptions"] = ["Todo", "Complete"]
        legend = re.search(r'<details class="legend">(.*?)</details>', read_src("backports.html"), re.S).group(1)
        entries = dict(re.findall(r"<dt>(.*?)</dt><dd>(.*?)</dd>", legend))
        # A board status the page states; "cannot say what its board status is" is the statement that it cannot.
        fact = re.compile(r"board status|not on the board|is on the board|on the board with|\bcard\b", re.I)
        for r, unread in ((all_boards_renamed(raw()), ["1.0", "1.1", "1.2", "1.3"]), (partial, ["1.2"])):
            with warnings_printed() as warned:
                d = bp.build(r, NOW, fetch=fake_fetch)
            self.assertEqual(warned, [board_warning(rel, TEST_BOARDS[rel], d["boardProblems"][rel]) for rel in unread])
            self.assertEqual(d["overview"]["unreadBoards"], unread)
            got = backports_page(d, "console.log(JSON.stringify({tips: DATA.rows.filter(r => r.state !== 'backported')"
                              ".map(r => [r.release, r.state, stateTip(r)]), cards: FAKE.els.rels.innerHTML}));")
            states = {s for rel, s, _ in got["tips"] if rel in unread}
            self.assertTrue(({"merged", "closed", "reverted"} if len(unread) > 1 else {"reverted"}) <= states, states)
            for rel, state, tip in got["tips"]:
                if rel in unread:
                    self.assertIsNone(fact.search(tip.replace("cannot say what its board status is", "")), tip)
                    self.assertIn("the board was not read", tip)
            for rel in unread:
                for tip in re.findall(r'title="([^"]*)"', summary_of(got["cards"], rel)):
                    self.assertIsNone(fact.search(tip.replace("cannot say what its board status is", "")), tip)
            # The legend entry of every state an unread release's rows can have covers the board not being read.
            for state in states:
                dd = entries[{"merged": "sweep merged", "closed": "sweep closed", "open-sweep": "in open sweep #N",
                              "attention": "needs attention"}.get(state, state)]
                if re.search(r"board status is not Done|is Done", dd):
                    self.assertIn("the board was not read", dd, state)
            self.assertIn("whose board was not read is never called backported", entries["backported"])


class HomeBackportsTest(unittest.TestCase):
    """Home's backports number is Backport Tracking's own number, from the same run's backports/data.json."""

    def main_and_backports(self, raw):
        """Build the backports data from raw, Home from it, and run both pages: (Home's panel, the page's counts, data).
        The only warnings allowed are the ones for the boards build() does not use."""
        with warnings_printed() as warned:
            d = bp.build(raw, NOW, fetch=fake_fetch)
        self.assertEqual(warned, [board_warning(rel, TEST_BOARDS[rel], p) for rel, p in d["boardProblems"].items()])
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "backports"))
            with open(os.path.join(out, "backports", "data.json"), "w", encoding="utf-8") as f:
                json.dump(d, f)
            summary = generate.read_backports(out)
        data = {k: site_data()[k] for k in generate.SITE_PAGES[0][2] if k != "backports"} | {"backports": summary}
        main = bp_panel(data)
        page = backports_page(d, "console.log(JSON.stringify({count: FAKE.els.count.textContent, tables: Object.keys(TABLES),"
                           " rows: Object.fromEntries(DATA.releases.map(r => [r, Math.max(0, ((FAKE.els['relTbl-' + r]?.innerHTML || '').match(/<tr>/g) || []).length - 1)]))}));")
        return main, page, d

    def main_with(self, obj):
        """read_backports on a data.json holding obj (None when it is refused, with one warning), then the main page
        in node."""
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "backports"))
            with open(os.path.join(out, "backports", "data.json"), "w", encoding="utf-8") as f:
                f.write(obj if isinstance(obj, str) else json.dumps(obj))
            with warnings_printed() as warned:
                summary = generate.read_backports(out)
        self.assertEqual(len(warned), 0 if summary else 1, obj)
        self.assertTrue(all(w.startswith("warning: backports data not available (") for w in warned), warned)
        data = {k: site_data()[k] for k in generate.SITE_PAGES[0][2] if k != "backports"} | {"backports": summary}
        return summary, bp_panel(data)

    @needs_node
    def test_home_number_matches_backport_tracking(self):
        gen = r"from its data generated \d{4}-\d\d-\d\d \d\d:\d\d UTC"
        for raw, words, note in (
                (raw_fixture(eligibility=EL), "not backported yet (board status not Done)", gen + r"\.$"),
                (raw_fixture("HTTP 403", eligibility=EL), "tracked (boards not read", gen + r"\. The boards were not read \(HTTP 403\)\.$"),
                # Every board read, none passed the format check ("Done" renamed): no boardError, no board used.
                (all_boards_renamed(raw_fixture(eligibility=EL)), "tracked (boards not read",
                 gen + "\\. No board was used\\. See the note on Backport Tracking\\.$")):
            main, page, d = self.main_and_backports(raw)
            n = main["nums"][0][0]
            # The per-release tables' rows added up: the main page's number.
            self.assertEqual(sum(page["rows"].values()), int(n))
            self.assertTrue(page["count"].startswith(f"{n} of {n} pairs, "), page["count"])
            self.assertIn(words, main["nums"][0][2])
            self.assertRegex(main["note"], note)
            self.assertRegex(main["note"], r"^(Not backported yet|Tracked) is the number of rows in the per-release tables of Backport Tracking added up")
            self.assertNotIn("undefined", main["note"])
            # The panel gives the counts; what was not read is said only in the note.
            self.assertEqual([(v, k) for v, k, _ in main["nums"][1:]], [(str(d["overview"]["suggested"]),
                             "suggested, waiting on a maintainer" if d["overview"]["boardsRead"] else "suggested"), ("1", "open sweep PR")])
            self.assertNotIn("not read", main["text"])

    def test_missing_or_malformed_backports_data(self):
        with tempfile.TemporaryDirectory() as out:
            with warnings_printed() as warned:
                self.assertIsNone(generate.read_backports(out))
            self.assertIn("No such file or directory", warned[0])
            os.makedirs(os.path.join(out, "backports"))
            for body, why in (("{", "Expecting property name"), ('{"overview": {"pairs": "3"}}', "not a generation time"),
                              ("[]", "not a JSON object")):
                with open(os.path.join(out, "backports", "data.json"), "w", encoding="utf-8") as f:
                    f.write(body)
                with warnings_printed() as warned:
                    self.assertIsNone(generate.read_backports(out), body)
                self.assertEqual(len(warned), 1)
                self.assertIn(why, warned[0])
                self.assertTrue(warned[0].endswith("; the main page shows no backports numbers"))

    @needs_node
    def test_partial_boards_label_for_unread_releases(self):
        for unread, words in ((["1.3"], "plus every tracked pair of 1.3 (board not read)"),
                              (["1.2", "1.3"], "plus every tracked pair of 1.2 and 1.3 (boards not read)")):
            raw = raw_fixture(eligibility=EL)
            for rel in unread:
                raw["boards"][rel]["statusOptions"] = ["Done", "Backport requested"]
            main, page, d = self.main_and_backports(raw)
            self.assertEqual((d["overview"]["anyBoardRead"], d["overview"]["boardsRead"], d["overview"]["unreadBoards"]),
                             (True, False, unread))
            label = f"not backported yet (board status not Done), {words}"
            n, short, tip = main["nums"][0]
            self.assertEqual(sum(page["rows"].values()), int(n))
            self.assertEqual((short, tip), ("not backported yet", label))
            self.assertIn("not read, so ", main["note"])
            got = backports_page(d, "console.log(JSON.stringify({t: FAKE.els.unfinTitle.textContent, s: FAKE.els.unfinSub.textContent}));")
            self.assertEqual(got["t"], label[0].upper() + label[1:])
            self.assertIn(f"plus every tracked pair of {' and '.join(unread)}. ", got["s"])
            self.assertIn("so the page cannot say which of those are Done", got["s"])
        # Every board read, and none read: the wording of before.
        main, _, _ = self.main_and_backports(raw_fixture(eligibility=EL))
        self.assertEqual(main["nums"][0][2], "not backported yet (board status not Done)")
        main, _, d = self.main_and_backports(raw_fixture("HTTP 403", eligibility=EL))
        self.assertEqual(main["nums"][0][1:], ("tracked backports", "tracked (boards not read, so Done pairs are included)"))
        got = backports_page(d, "console.log(JSON.stringify({t: FAKE.els.unfinTitle.textContent}));")
        self.assertEqual(got["t"], "Tracked backports (boards not read)")

    @needs_node
    def test_incomplete_or_mistyped_backports_data_falls_back(self):
        good = {"generatedAt": "2026-12-10 18:15 UTC", "generatedAtIso": "2026-12-10T18:15:06Z", "windowDays": 120,
                "boardError": None, "overview": {"pairs": 3, "unfinished": 2, "suggested": 1, "anyBoardRead": True,
                                                 "boardsRead": False, "unreadBoards": ["1.3"], "releases": 4, "openSweeps": 1}}
        summary, main = self.main_with(good)
        self.assertEqual(summary["overview"], good["overview"])
        self.assertIn("plus every tracked pair of 1.3", main["nums"][0][2])
        # Two incomplete objects: refused, and the main page says the numbers were not available.
        first = {"generatedAt": "x", "overview": {"pairs": 1, "unfinished": 1, "releases": 1}}
        second = dict(first, overview=dict(first["overview"], anyBoardRead=True, boardsRead=False, openSweeps=0))
        bad = [first, second, "", "[]", '"x"', "null"]
        wrong = {"generatedAt": ["x", "2026-12-10", None, 5], "generatedAtIso": ["2026-12-10 18:15 UTC", None],
                 "windowDays": ["120", -1, True, None], "boardError": [5, ["x"]], "overview": [None, [], "x"]}
        bad += [dict(good, **{k: v}) for k, vs in wrong.items() for v in vs]
        bad += [{k: v for k, v in good.items() if k != key} for key in ("generatedAt", "generatedAtIso", "windowDays", "overview")]
        owrong = {"pairs": ["3", None, -1, True, 1.5], "unfinished": ["2", None, 4], "suggested": ["1", None, -1, False], "releases": ["4", None, False],
                  "openSweeps": ["1", None, -2], "anyBoardRead": [1, "true", None], "boardsRead": [0, "false", None],
                  "unreadBoards": [None, "1.3", [3], {"1.3": 1}, []]}
        bad += [dict(good, overview=dict(good["overview"], **{k: v})) for k, vs in owrong.items() for v in vs]
        bad += [dict(good, overview=dict(good["overview"], boardsRead=True)),  # every board read, yet 1.3 unread
                dict(good, overview=dict(good["overview"], anyBoardRead=False, boardsRead=True, unreadBoards=[]))]
        for obj in bad:
            summary, main = self.main_with(obj)
            self.assertIsNone(summary, obj)
            self.assertEqual(main["nums"], [], obj)
            self.assertEqual(main["note"], "The backports data of this run could not be read, so no backports number is shown.")
            self.assertIn("Its numbers were not available when this page was built.", main["text"])

    def test_backports_page_loads_the_versioned_site_assets(self):
        with tempfile.TemporaryDirectory() as out:
            generate.write_assets(out)
            page = generate.version_assets(read_src("backports.html"), generate.asset_versions())
            for name, v in generate.asset_versions().items():
                self.assertIn(f'"../assets/{name}?v={v}"', page)
                self.assertTrue(os.path.exists(os.path.join(out, "assets", name)))


if __name__ == "__main__":
    unittest.main()

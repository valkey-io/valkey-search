"""Every table on the pages: the header has as many cells as a row, and the row that says nothing matches spans them
all. A column added to a header but not to the row (or the other way round, or with the old colspan) fails here."""

import re
import unittest

import helpers as h  # noqa: E402  (helpers puts the generators on sys.path)
from helpers import author_data, needs_node, read_src, reviewers_page, run_page  # noqa: E402
import backports as bp  # noqa: E402
import generate as g  # noqa: E402


def heads_in(html):
    """The number of header cells of the (first) table in html."""
    return len(re.findall(r"<th\b", html.split("</thead>")[0]))


def first_row(html):
    """(cells, colspan or None) of the first body row in html."""
    row = html.split("<tbody>")[-1].split("<tr>")[1].split("</tr>")[0]
    span = re.search(r'colspan="(\d+)"', row)
    return len(re.findall(r"<td\b", row)), int(span.group(1)) if span else None


def static_table(template, table_id):
    """The static <table id=...> of a template, up to its </thead>."""
    return re.search(rf'<table id="{table_id}">(.*?</thead>)', read_src(template), re.S).group(1)


def backports_data(**changes):
    raw = h.raw_fixture(**changes)
    with h.boards_patch():
        return bp.build(raw, h.NOW, fetch=h.fake_fetch)


class TableShapeTest(unittest.TestCase):
    def assertShape(self, name, heads, row, empty=None):
        self.assertEqual(row, (heads, None), f"{name}: a row has as many cells as the header")
        if empty is not None:
            self.assertEqual(empty, (1, heads), f"{name}: the empty row spans every column")

    @needs_node
    def test_all_open_prs(self):
        got = reviewers_page('const row = FAKE.tbody.innerHTML; FAKE.els.q.value = "#999999"; render();'
                             " console.log(JSON.stringify([row, FAKE.tbody.innerHTML]));")
        self.assertShape("All open PRs", heads_in(static_table("reviewers.html", "prs")),
                         first_row("<tbody>" + got[0]), first_row("<tbody>" + got[1]))

    @needs_node
    def test_per_reviewer_and_per_author(self):
        got = reviewers_page('console.log(JSON.stringify(FAKE.els.people.innerHTML));')
        table = got.split('<table class="ptable"')[1]
        self.assertShape("a reviewer's PRs", heads_in(table), first_row(table))
        data = {k: author_data()[k] for k in g.SITE_PAGES[2][2]}
        got = run_page("authors.html", data, "console.log(JSON.stringify(FAKE.els.authorRows.innerHTML));")
        table = got.split('<table class="ptable"')[1]
        self.assertShape("an author's PRs", heads_in(table), first_row(table))

    @needs_node
    def test_backport_tables(self):
        body = ("const out = {all: FAKE.els.allTbl.innerHTML, rel: FAKE.els['relTbl-1.3'].innerHTML, open: FAKE.tbody.innerHTML,"
                " recent: FAKE.els.recentTop.innerHTML};"
                ' FAKE.els.q.value = "#999999"; render(); out.allNone = FAKE.els.allTbl.innerHTML;'
                " out.relNone = FAKE.els['relTbl-1.3'].innerHTML; console.log(JSON.stringify(out));")
        got = h.backports_page(backports_data(eligibility=h.EL), body)
        for name in ("all", "rel"):
            self.assertShape(name, heads_in(got[name]), first_row(got[name]), first_row(got[name + "None"]))
        # Open sweep PRs and Recently backported: a static header, rows from the script.
        open_heads = heads_in(static_table("backports.html", "open"))
        recent_heads = heads_in(static_table("backports.html", "recent"))
        self.assertShape("Open sweep PRs", open_heads, first_row("<tbody>" + got["open"]))
        self.assertShape("Recently backported", recent_heads, first_row("<tbody>" + got["recent"]))
        # Their empty rows: no open sweep, and no board read.
        raw_none = h.raw_fixture("HTTP 403")
        raw_none["sweeps"] = raw_none["sweeps"][:1]
        with h.boards_patch():
            d = bp.build(raw_none, h.NOW, fetch=h.fake_fetch)
        got = h.backports_page(d, "console.log(JSON.stringify({open: FAKE.tbody.innerHTML, recent: FAKE.els.recentTop.innerHTML}));")
        self.assertEqual(first_row("<tbody>" + got["open"]), (1, open_heads), "Open sweep PRs: the empty row spans every column")
        self.assertEqual(first_row("<tbody>" + got["recent"]), (1, recent_heads),
                         "Recently backported: the empty row spans every column")


if __name__ == "__main__":
    unittest.main()

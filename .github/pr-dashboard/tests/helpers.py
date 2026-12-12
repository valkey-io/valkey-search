"""Test data builders and runners shared by the test files. unittest discover does not collect this file (no test_
prefix). It puts the generators' directory (generator/) on sys.path, so a test file imports it before generate and backports.

Review side: node() builds a GraphQL PR node; fixture_nodes() and author_nodes() are the two PR fixtures;
site_data() is the data a page embeds; run_page() runs a page's whole script in node on FAKE_DOM, reviewers_page()
the Review Tracking page on site_data(). Backports side: raw_fixture() builds fetch_raw()'s answers, fake_fetch()
answers reads by number, FakeApi stands in for the GitHub API in fetch_raw(), backports_page() runs Backport
Tracking."""

import functools
import html
import io
import json
import os
import re
import shutil
import subprocess
import sys
import unittest
from contextlib import contextmanager, redirect_stderr
from datetime import datetime, timezone
from unittest import mock

DASHBOARD_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")  # .github/pr-dashboard
sys.path.insert(0, os.path.join(DASHBOARD_DIR, "generator"))
import backports as bp  # noqa: E402
import generate as g  # noqa: E402

NOW = datetime(2026, 12, 10, tzinfo=timezone.utc)


FP, MT = {"fp1", "fp2"}, {"mt1", "mt2"}


NODE_MISSING = "node not installed"


def needs_node(test):
    """Skip a test that runs node when node is missing, but fail it on GitHub Actions,
    so a runner image without node cannot silently drop these tests."""
    if shutil.which("node"):
        return test
    if os.environ.get("GITHUB_ACTIONS"):
        @functools.wraps(test)
        def fail(self):
            self.fail(f"{NODE_MISSING} on GitHub Actions; this test must run there")
        return fail
    return unittest.skip(NODE_MISSING)(test)


def user(login):
    return {"__typename": "User", "login": login}


def bot(login):
    return {"__typename": "Bot", "login": login}


def review(actor, state, at):
    return {"author": actor, "state": state, "submittedAt": at}


def node(number=1, author="alice", draft=False, requested=(), reviews=(), comments=(), events=(),
         rollup="SUCCESS", mergeable="MERGEABLE", committed="2026-11-01T00:00:00Z",
         created="2026-11-01T00:00:00Z", totals=None, commit_author=None, contexts=None, parents=None,
         recent=None):
    """A GraphQL PR node as fetch_prs() reads it, for shape().

    requested: reviewer actors (user() / bot()) requested now. reviews: review() dicts. comments: PR comments (say(),
    auto_comment()). events: [(reviewer actor, time)] review requests in the timeline. rollup: the head commit's check
    rollup state; mergeable: GitHub's mergeable value. committed: the head commit's time; commit_author: its linked
    user's login ("" for no linked user, None to leave the field out); parents: its parent count (2 = a merge commit);
    contexts: the rollup's check contexts. recent: [(time, login, parents)] the recent commits. totals: totalCount
    overrides, keys "req", "reviews", "comments", "events" (a total above the nodes listed = a truncated read).
    """
    totals = totals or {}
    commit = {"committedDate": committed, "statusCheckRollup": {"state": rollup}}
    if commit_author is not None:
        commit["author"] = {"user": {"login": commit_author} if commit_author else None}
    if parents is not None:
        commit["parents"] = {"totalCount": parents}
    if contexts is not None:
        commit["statusCheckRollup"]["contexts"] = contexts
    return {
        "number": number, "title": f"PR {number}", "url": f"https://x/{number}", "isDraft": draft,
        "createdAt": created, "mergeable": mergeable,
        "author": user(author) if author else None,
        "reviewRequests": {"totalCount": totals.get("req", len(requested)),
                           "nodes": [{"requestedReviewer": r} for r in requested]},
        "reviews": {"totalCount": totals.get("reviews", len(reviews)), "nodes": list(reviews)},
        "comments": {"totalCount": totals.get("comments", len(comments)), "nodes": list(comments)},
        "recentComments": {"nodes": list(comments)},
        "commits": {"nodes": [{"commit": commit}]},
        **({"recentCommits": {"nodes": [{"commit": {"committedDate": t, "author": {"user": {"login": who} if who else None},
                                                    "parents": {"totalCount": np}}} for t, who, np in recent]}}
           if recent is not None else {}),
        "timelineItems": {"totalCount": totals.get("events", len(events)),
                          "nodes": [{"createdAt": at, "requestedReviewer": r} for r, at in events]},
    }


def auto_comment(fp=None, mt=None, at="2026-11-01T01:00:00Z", author=None, association="NONE"):
    body = ""
    if fp:
        body += f"**First Pass Reviewer: @{fp}**\n"
    if mt:
        body += f"**Maintainer Reviewer: @{mt}**\n"
    return {"author": author or bot("github-actions"), "authorAssociation": association, "body": body, "createdAt": at}


def read_src(name, folder=g.PAGES_DIR):
    """A source file's text: name in folder, relative to .github/pr-dashboard (a page template or asset by default)."""
    with open(os.path.join(DASHBOARD_DIR, folder, name), encoding="utf-8") as f:
        return f.read()


def reviewers_src():
    """The reviewers page's code: the shared script it loads, then its own template."""
    return read_src("shared.js") + read_src("reviewers.html")


def assert_page_says(test, page, text):
    """Fail test with the missing text, not the whole page, when the page source no longer contains text."""
    if text not in page:
        test.fail(f"the page no longer says: {text}")


def page_script(template, data, root="../"):
    """A rendered page's scripts in load order, with the shared script it loads put inline."""
    page = g.render(read_src(template), data)
    blocks = re.findall(r'<script(?: src="([^"]+)")?>(.*?)</script>', page, re.S)
    # Every page: its DATA block, the shared script, its own code.
    want = ["", root + "assets/shared.js", ""]
    assert [src for src, _ in blocks] == want, blocks
    return "\n".join(read_src(os.path.basename(src)) if src else body for src, body in blocks)


def run_node(js):
    """Run a JavaScript program in node and return what it prints. When node fails, the test fails with node's own
    error message (the end of its stderr), not with the whole program."""
    out = subprocess.run(["node", "-e", js], capture_output=True, text=True)
    if out.returncode:
        raise AssertionError("page script failed in node:\n" + out.stderr[-2000:])
    return out.stdout


def reviewers_page(body, gen=None):
    """Run the whole Review Tracking page (shared.js and its own script) on site_data(), then body, which can call
    any of the page's functions and prints JSON. gen: another generation time (generatedAtIso)."""
    data = site_data()
    if gen:
        data["generatedAtIso"] = gen
    return run_page("reviewers.html", data, body)


def layout(items):
    """Run the page's own cell functions in node. items: [(row, pr, login)].

    Returns, per item, this reviewer's review pill (class, text, tooltip), the
    Other reviewers cell, the shared cells, and the per-reviewer header for that login."""
    return reviewers_page(f"const items = {json.dumps(items)};" + """
console.log(JSON.stringify(items.map(([r, p, login]) => {
  const pill = theirReviewCell(r).match(/<span class="pill (\\w+)" title="([^"]*)">([^<]*)<\\/span>/);
  return {cls: pill[1], tip: pill[2], label: pill[3], others: reviewerCell(p, login),
          shared: prCells(p), head: personHead(login)};
})));""")


GEN_ISO = "2026-12-10T00:00:00Z"


# The fetch time keeps its microseconds; generatedAtIso (and every exact value) uses the whole second.
FIXTURE_NOW = datetime(2026, 12, 10, 0, 0, 0, 654321, tzinfo=timezone.utc)


# Nearby inputs: (event timestamp, what the page prints) as of GEN_ISO.
NEARBY = [
    ("2026-12-10T00:00:00Z", "<1h"),       # exactly 0 seconds
    ("2026-12-09T23:00:01Z", "<1h"),       # 59 min 59 s
    ("2026-12-09T23:00:00Z", "1h"),        # exactly 1 hour
    ("2026-12-09T00:01:00Z", "23h"),       # 23 h 59 min
    ("2026-12-09T00:00:00Z", "1d"),        # exactly 24 hours
    ("2026-12-08T00:01:00Z", "1d"),        # 47 h 59 min
    ("2026-12-09T22:59:59.999Z", "1h"),    # fractional seconds, 1 h 0 min 0.001 s
    ("2026-12-09T23:00:00.001Z", "<1h"),   # fractional seconds, 59 min 59.999 s
    (None, "-"),                           # null timestamp
    ("2026-12-10T00:05:00Z", "<1h"),       # 5 minutes after the generation time
    ("2026-12-09T22:34:48Z", "1h"),        # 1.42 hours
    ("2026-12-09T01:10:48Z", "22h"),       # 22.82 hours
    ("2026-12-08T00:43:12Z", "1d"),        # 1.97 days
]


def fixture_nodes():
    """PRs whose rounded day values print a different hour or day than the exact time."""
    ev = lambda login, at: (user(login), at)
    return [
        node(number=1, created="2026-12-09T22:34:48Z", committed="2026-12-09T22:34:48Z",
             requested=[user("fp1")], events=[ev("fp1", "2026-12-09T22:40:00.250Z")]),
        node(number=2, created="2026-12-08T00:43:12Z", committed="2026-12-09T22:51:00Z",
             requested=[user("fp1"), user("mt1")], reviews=[review(user("mt1"), "COMMENTED", "2026-12-09T00:00:01Z")],
             events=[ev("fp1", "2026-12-09T01:10:48Z"), ev("mt1", "2026-12-09T12:00:00Z")]),
        node(number=3, created="2026-11-01T00:00:00Z", committed="2026-11-02T00:00:00Z",
             requested=[user("mt1")],
             reviews=[review(user("fp1"), "APPROVED", "2026-12-10T00:05:00Z"),
                      review(user("fp2"), "DISMISSED", "2026-12-08T00:01:00Z")]),
        node(number=4, draft=True, created="2026-12-09T00:00:00Z", committed="2026-12-09T00:00:00Z",
             requested=[user("fp2")], events=[ev("fp2", "2026-12-09T00:00:00Z")]),
    ]


def fixture_data():
    prs = [g.shape(n, FP, MT, FIXTURE_NOW) for n in fixture_nodes()]
    return {"summary": g.summarize(prs, FIXTURE_NOW), "people": g.people(prs, sorted(FP), sorted(MT)), "prs": prs}


def site_data():
    """fixture_data() with the top-level fields build() adds, as generate.py writes it."""
    d = fixture_data()
    d.update({"repo": "o/r", "poolsMissing": False, "generatedAt": "2026-12-10 00:00 UTC",
              "generatedAtIso": GEN_ISO, "stageLabels": g.STAGES, "authors": g.authors(d["prs"], FIXTURE_NOW),
              "backports": None})
    return d


# A fake DOM with just what the page scripts touch: elements by id, the PR table's header cells and tbody.
# An element has a box (offsetLeft 0, clientWidth 300, scrollLeft 0); its querySelector records the selector as `queried`
# and answers a child 60 wide that starts at 400.
FAKE_DOM = """globalThis.FAKE = (() => {
  const el = () => ({value: "", checked: true, innerHTML: "", textContent: "", hidden: false, addEventListener() {}, setAttribute() {},
    offsetLeft: 0, clientWidth: 300, scrollLeft: 0,
    querySelector(sel) { this.queried = sel; return {offsetLeft: 400, offsetWidth: 60}; }});
  const els = {}, tbody = el();
  // HEADS (optional, set before this): [[num, key, label]] header cells; FAKE.click(label) clicks one. HEAD_TAG
  // (optional): their tagName, "TH" by default. A cell's button keeps its attributes (h.button).
  const attrs = o => Object.assign(o, {setAttribute(a, v) { o[a] = v; }, removeAttribute(a) { delete o[a]; }});
  const heads = (globalThis.HEADS || []).map(([num, k, label]) => { const h = attrs({label, dataset: {k},
    tagName: globalThis.HEAD_TAG || "TH", classList: {contains: c => c === "num" && !!num}});
    h.button = attrs({textContent: label, addEventListener: (e, f) => { h.click = f; }});
    h.querySelector = () => h.button; return h; });
  globalThis.document = {getElementById: id => els[id] ??= el(), querySelectorAll: () => heads, querySelector: () => tbody};
  return {els, tbody, heads, click: label => heads.find(h => h.label === label).click()};
})();
"""


def run_page(template, data, body, root="../", pre=""):
    """Run a rendered page's scripts in node on FAKE_DOM, then body; returns what body prints as JSON."""
    js = pre + FAKE_DOM + page_script(template, data, root) + "\n{\n" + body + "\nprocess.exit(0);\n}"
    return json.loads(run_node(js))


def main_panels(got):
    """[(href, name, [(value, label, tooltip)], panel text, panel HTML)] of the main page's panels (got["panels"])."""
    out = []
    for h, name, body in re.findall(r'<a class="dpanel" href="([^"]*)"><span class="dname">([^<]*)</span>(.*?)</a>', got["panels"], re.S):
        nums = [(v, html.unescape(k), html.unescape(t or "")) for t, v, k in
                re.findall(r'<div class="hn"(?: title="([^"]*)")?><b>(.*?)</b><span>([^<]*)</span></div>', body)]
        out.append((h, name, nums, html.unescape(re.sub(r"<[^>]+>", " ", body)), body))
    return out


def author_nodes():
    """Authors with every per-author count: alice (3 PRs), carol (2), bob, Dave and the bot valkeyrie-ops."""
    cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-20T00:00:00Z")]
    ops = node(number=5, author="x", created="2026-12-01T00:00:00Z", committed="2026-12-01T00:00:00Z")
    ops["author"] = bot("valkeyrie-ops")
    return [
        node(number=1, author="alice", created="2026-11-01T00:00:00Z", requested=[user("fp1")]),
        node(number=2, author="alice", created="2026-12-09T12:00:00Z", committed="2026-12-09T12:00:00Z",
             reviews=cr, rollup="FAILURE", mergeable="CONFLICTING"),
        node(number=3, author="alice", draft=True, created="2026-12-08T00:00:00Z", committed="2026-12-08T00:00:00Z",
             rollup="FAILURE"),
        node(number=4, author="bob", reviews=[review(user("mt1"), "APPROVED", "2026-11-21T00:00:00Z")],
             mergeable="CONFLICTING"),
        ops,
        node(number=6, author="carol", reviews=[review(user("fp1"), "APPROVED", "2026-11-21T00:00:00Z")]),
        node(number=7, author="Dave", reviews=[review(user("zed"), "COMMENTED", "2026-11-21T00:00:00Z")]),
        node(number=8, author="carol", draft=True),
    ]


def author_data():
    prs = [g.shape(n, FP, MT, NOW) for n in author_nodes()]
    return {"repo": "o/r", "poolsMissing": False, "generatedAt": "2026-12-10 00:00 UTC", "generatedAtIso": GEN_ISO,
            "stageLabels": g.STAGES, "summary": g.summarize(prs, NOW), "people": g.people(prs, sorted(FP), sorted(MT)),
            "prs": prs, "authors": g.authors(prs, NOW)}


AUTHOR_COUNTS = ("open", "waitingOnAuthor", "waitingOnReviewer", "needsFirstReview", "waitingOnMerge", "drafts", "failing",
                 "conflicts", "failingOrConflict")


def say(who, at):
    """A plain PR comment by a user."""
    return {"author": user(who), "authorAssociation": "NONE", "body": "x", "createdAt": at}


D = lambda day, hh="00": f"2026-11-{day:02d}T{hh}:00:00Z"


HOSTILE = '"><img src=x onerror=alert(1)>'


# The release boards these tests are written for. backports.BOARDS is replaced by this while they run, so adding or
# removing a release in BOARDS does not change what the fixtures mean.
TEST_BOARDS = {"1.0": 36, "1.1": 34, "1.2": 58, "1.3": 69}


def backports_page(data, body):
    """The backports page's scripts run in node on FAKE_DOM; body prints JSON."""
    return run_page("backports.html", data, body)


def summary_of(rels_html, rel):
    """One release's summary (the counts above its table) from the page's per-release sections."""
    return re.search(rf'<ul class="relcounts" aria-label="Release {re.escape(rel)} counts">(.*?)</ul>', rels_html, re.S).group(1)


def bp_panel(data):
    """The main page's Backport Tracking panel: {"nums": [(value, label, tooltip)], "text", "note"}."""
    got = run_page("main.html", data, "console.log(JSON.stringify({panels: FAKE.els.panels.innerHTML,"
                   " note: FAKE.els.bpNote.textContent}));", root="./")
    panel = [p for p in main_panels(got) if p[1] == "Backport Tracking"][0]
    return {"nums": panel[2], "text": panel[3], "note": got["note"]}


BODY = """# Backport sweep for 1.0

Automated cherry-picks from PRs marked "To be backported".

## Applied

| Source PR | Title | Detail |
|---|---|---|
| #937 | Fix a \\| b parsing | [conflicts resolved by Claude Code](https://x/c1) |
| #626 | Add policy |  |
| not a pr | junk | x |

AI resolution details are posted as comments on this PR when available.

## Skipped

| Source PR | Title | Reason |
|---|---|---|
| #1485 | make dev config mutable | no net change |

## Needs attention

<details><summary>1 candidate(s)</summary>

| Source PR | Title | Outcome | Reason |
|---|---|---|---|
| #629 | Avoid deadlock | skipped-conflict | target branch lacks conflicted file(s): src/a.cc |

</details>

---
*Generated by valkey-ci-agent using Claude Code.*
| #9999 | after the footer | x |
"""


def sweep(number, release, state, at, applied=(), skipped=(), attention=()):
    return {"number": number, "release": release, "state": state, "at": at,
            "rows": {"applied": [{"number": n, "title": "", "detail": ""} for n in applied],
                     "skipped": [{"number": n, "title": "", "detail": "why"} for n in skipped],
                     "attention": [{"number": n, "title": "", "outcome": "skipped-conflict", "detail": "c"} for n in attention]}}


def cards(**by_number):
    """{number: card} from number=status pairs, e.g. cards(n5="Done")."""
    return {int(k[1:]): {"status": v, "at": "2026-12-01T00:00:00Z"} for k, v in by_number.items()}


MERGED_SRC = {"state": "MERGED", "mergedAt": "2026-05-01T00:00:00Z", "baseRefName": "main"}


ELIG = "<!-- valkey-ci-agent:backport-eligibility -->\nThis PR looks eligible for backport to {}.\n\n> why\n\nA maintainer should confirm."


BOT = {"__typename": "Bot", "login": "valkeyrie-ops"}


def raw_fixture(board_error=None, board_items=None, eligibility=()):
    """fetch_raw()'s answer for backports.build(): sweeps #50 (merged) and #51 (open) on 1.3, every TEST_BOARDS board.

    board_error: the boardError text; when set, no board was read. board_items: the 1.3 board's items
    ([{"number", "status", "statusAt", "pr"}]), default four cards (#1 and #7 Done, #3 and #5 To be backported).
    eligibility: the PRs whose bot eligibility comments were read (such as EL).
    """
    def pr(number, base, state, body, merged=None, closed=None, author="valkeyrie-ops"):
        return {"number": number, "title": f"[backport] Backport sweep for {base}", "url": f"https://x/{number}",
                "state": state, "body": body, "createdAt": "2026-12-01T00:00:00Z", "mergedAt": merged,
                "closedAt": closed, "headRefName": f"agent/backport/sweep/{base}", "baseRefName": base,
                "author": {"__typename": "Bot", "login": author}}
    sweeps = [pr(50, "1.3", "MERGED", "## Applied\n| #1 | <img src=x onerror=alert(1)> | |\n", merged="2026-12-05T00:00:00Z"),
              pr(51, "1.3", "OPEN", "## Applied\n| #2 | two | |\n| #4 | sweep fix | |\n")]
    src = lambda n, **kw: {"number": n, "title": f"t{n}", "url": f"https://x/{n}", "state": "MERGED", "baseRefName": "main",
                           "mergedAt": "2026-12-09T00:00:00Z", "author": {"__typename": "User", "login": "a"}} | kw
    items = board_items if board_items is not None else [
        {"number": 1, "status": "Done", "statusAt": "2026-12-05T00:30:00Z", "pr": src(1)},
        {"number": 3, "status": "To be backported", "statusAt": "2026-12-09T00:00:00Z", "pr": src(3)},
        {"number": 5, "status": "To be backported", "statusAt": "2026-12-09T00:00:00Z",
         "pr": src(5, state="CLOSED", mergedAt=None, url="javascript:alert(1)")},
        {"number": 7, "status": "Done", "statusAt": "2026-12-09T00:00:00Z", "pr": src(7)}]
    # Every configured board, as fetch_raw reads them: only 1.3 has cards.
    board = {rel: {"project": num, "title": "b", "url": f"https://x/b{num}", "items": []} for rel, num in TEST_BOARDS.items()}
    board["1.3"] = {"project": 69, "title": "b", "url": "https://x/b", "items": items}
    return {"repo": "o/r", "sweeps": sweeps, "reverts": [], "eligibility": list(eligibility),
            "boards": {} if board_error else board, "boardError": board_error}


def all_boards_renamed(raw):
    """Every board read, with its option "Done" renamed "Finished", so every board fails the format check."""
    for b in raw["boards"].values():
        b["statusOptions"] = ["To be backported", "Finished"]
        for it in b["items"]:
            it["status"] = "Finished" if it["status"] == "Done" else it["status"]
    return raw


def fake_fetch(nums, fields):
    out = {}
    for n in nums:
        if n < 50:
            out[n] = {"number": n, "title": f"src {n}", "url": f"https://x/{n}", "state": "MERGED",
                      "baseRefName": "agent/backport/sweep/1.3" if n == 4 else "main",
                      "mergedAt": "2026-12-01T00:00:00Z", "author": {"__typename": "User", "login": "dev"}}
        else:  # the open sweep, in the shape of generate.PR_FIELDS
            out[n] = {"number": n, "title": "[backport] Backport sweep for 1.3", "url": f"https://x/{n}", "isDraft": False,
                      "createdAt": "2026-12-01T00:00:00Z", "mergeable": "MERGEABLE",
                      "author": {"__typename": "Bot", "login": "valkeyrie-ops"},
                      "reviewRequests": {"totalCount": 0, "nodes": []}, "reviews": {"totalCount": 0, "nodes": []},
                      "comments": {"totalCount": 0, "nodes": []}, "recentComments": {"nodes": []},
                      "recentCommits": {"nodes": []}, "commits": {"nodes": []},
                      "timelineItems": {"totalCount": 0, "nodes": []}}
    return out


EL = [{"number": 8, "url": "https://x/8", "comments": {"totalCount": 1, "nodes": [{"author": BOT, "body": ELIG.format("`1.3` and `1.2`")}]}}]


class FakeApi:
    """generate.graphql and generate.request stand-ins for fetch_raw: sweeps, the merged-PR search, by-number reads
    and boards. Records every query and search string it was asked."""

    def __init__(self, window_prs, by_number, boards=None, issue_count=None):
        self.window_prs, self.by_number, self.boards = window_prs, by_number, boards or {}
        self.issue_count = len(window_prs) if issue_count is None else issue_count
        self.searches, self.board_calls, self.number_reads = [], [], []

    def graphql(self, token, query, variables):
        if "defaultBranchRef" in query:
            return {"repository": {"defaultBranchRef": {"name": "main"}}}
        if "search(" in query:
            self.searches.append(variables["q"])
            nodes = self.window_prs if "comments(last:100)" in query else []
            return {"search": {"issueCount": self.issue_count, "pageInfo": {"hasNextPage": False, "endCursor": None},
                               "nodes": nodes}}
        nums = [int(n) for n in re.findall(r"pullRequest\(number:(\d+)\)", query)]
        self.number_reads.append(nums)
        return {"repository": {f"p{n}": self.by_number[n] for n in nums if n in self.by_number}}

    def request(self, url, token, body=None, attempts=3):
        v = json.loads(body)["variables"]
        self.board_calls.append(v["number"])
        b = self.boards[v["number"]]
        return {"data": {"organization": {"projectV2": {
            "title": "b", "url": "https://x/b", "statusField": {"__typename": "ProjectV2SingleSelectField",
                                                                "options": [{"name": o} for o in b["options"]]},
            "items": {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": b["items"]}}}}}

    def __enter__(self):
        self.orig = g.graphql, g.request
        g.graphql, g.request = self.graphql, self.request
        return self

    def __exit__(self, *a):
        g.graphql, g.request = self.orig


def comments_node(n, *bodies, total=None, base="main"):
    nodes = [{"author": BOT, "body": b} for b in bodies]
    return {"number": n, "url": f"https://x/{n}", "baseRefName": base,
            "comments": {"totalCount": len(nodes) if total is None else total, "nodes": nodes}}


def card(n, status, merged="2026-01-01T00:00:00Z"):
    return {"updatedAt": "2026-12-01T00:00:00Z", "status": {"name": status, "updatedAt": "2026-12-01T00:00:00Z"},
            "content": {"__typename": "PullRequest", "number": n, "title": f"t{n}", "url": f"https://x/{n}",
                        "state": "MERGED", "mergedAt": merged, "baseRefName": "main",
                        "repository": {"nameWithOwner": "o/r"}, "author": {"__typename": "User", "login": "a"}}}


def release_tables_data(boards=True):
    """1.3: #1 backported, #2, #3, #5, #8 not yet. 1.2: #8 suggested. 1.1: #1 suggested (backported on 1.3).
    1.0: #9 only, board status Done (nothing outstanding); without the boards #9 is a suggested row like the rest."""
    el = EL + [{"number": 1, "url": "https://x/1", "comments": {"totalCount": 1, "nodes": [{"author": BOT, "body": ELIG.format("`1.1`")}]}},
               {"number": 9, "url": "https://x/9", "comments": {"totalCount": 1, "nodes": [{"author": BOT, "body": ELIG.format("`1.0`")}]}}]
    raw = raw_fixture(None if boards else "HTTP 403", eligibility=el)
    if boards:
        raw["boards"]["1.0"]["items"] = [{"number": 9, "status": "Done", "statusAt": "2026-12-09T00:00:00Z", "pr": {
            "number": 9, "title": "t9 " + "very long title " * 30, "url": "https://x/9", "state": "MERGED",
            "mergedAt": "2026-12-01T00:00:00Z", "baseRefName": "main", "author": None}}]
    return bp.build(raw, NOW, fetch=fake_fetch)


TABLES_JS = """
const tr = id => ((FAKE.els[id]?.innerHTML || "").split("<tbody>")[1] || "").split("</tbody>")[0];
const nums = id => [...tr(id).matchAll(/<tr><td class="num"><a href="[^"]*">#(\\d+)<\\/a>/g)].map(m => +m[1]);
const snap = () => ({all: nums("allTbl"), rel: Object.fromEntries(RELS.map(r => [r, FAKE.els["relTbl-" + r] ? nums("relTbl-" + r) : null])),
  allHtml: FAKE.els.allTbl.innerHTML, allCount: FAKE.els.allCount.textContent, count: FAKE.els.count.textContent});
const out = {rels: RELS, sections: FAKE.els.rels.innerHTML, totals: FAKE.els.totals.textContent, start: snap()};
FAKE.els.q.value = "zzz-nothing"; render(); out.none = snap();
FAKE.els.q.value = ""; FAKE.els.fState.value = "suggested"; render(); out.sugg = snap();
FAKE.els.fState.value = ""; sortBy("1.3", "number"); out.byNumber = snap(); sortBy("1.3", "number"); out.byNumberDown = snap();
sortBy("all", "s1.1"); out.by11 = snap();
console.log(JSON.stringify(out));
"""



def boards_patch():
    """A patch that replaces backports.BOARDS with TEST_BOARDS (start it in setUpModule, stop it in tearDownModule)."""
    return mock.patch.dict(bp.BOARDS, TEST_BOARDS, clear=True)


# What fetch_raw() prints when the run has no PROJECT_TOKEN.
NO_BOARDS_WARNING = ("warning: project boards not read (no PROJECT_TOKEN was given to this run); "
                     "the page shows the bot's comments and the sweeps only")


def board_warning(rel, project, problem):
    """The line backports.read_boards() prints for a board it does not use."""
    return f"warning: board {rel} (project {project}): {problem}; its waiting and backported rows are left out"


@contextmanager
def warnings_printed():
    """Capture what the code inside the block prints to stderr; the yielded list holds its lines afterwards.
    A test that makes the code warn asserts the warnings this way, so a green run prints none."""
    lines, buf = [], io.StringIO()
    with redirect_stderr(buf):
        yield lines
    lines.extend(line for line in buf.getvalue().splitlines() if line)

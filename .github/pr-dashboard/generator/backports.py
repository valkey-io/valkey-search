#!/usr/bin/env python3
"""Build the backport progress page (backports/index.html plus backports/data.json).

The backport bot (valkey-ci-agent, running as the GitHub App valkeyrie-ops)
cherry-picks merged PRs whose board status on a release's organisation project board
has Status "To be backported", and opens one "[backport] Backport sweep for
<release>" PR per release from agent/backport/sweep/<release>. This page joins
four sources per release branch:

- the bot's eligibility comments on merged PRs (the releases it suggests),
- the sweep PRs and the tables in their bodies (Applied, Skipped, Needs attention),
- revert PRs of a sweep (head revert-<N>-agent/backport/sweep/<release>),
- the project boards (optional: they need a token that can read organisation
  projects; without one the page says so and shows everything else).

A (source PR, release) pair is tracked when the bot's comment names the
release, its board status on that board is "To be backported", or a sweep lists
it. It counts as backported only when its board status on that board is "Done".

Standard library only. Env: GITHUB_TOKEN (required), TARGET_REPO (default
valkey-io/valkey-search), PROJECT_TOKEN (optional: the token that reads the
boards; missing or empty means the boards are not read). Run it before
generate.py with the same --out, so the main page can show this page's
numbers. Design notes: ../docs/backport-tracking.md.
"""

import argparse
import json
import os
import re
import sys
import urllib.error
from datetime import datetime, timedelta, timezone

# The review side lives in generate.py: the HTTP and GraphQL helpers and the API call count, parse_ts and is_bot,
# shape(), fetch_pools() and PR_FIELDS for the open sweep PRs (the same cells as the reviewers page), STAGES, and
# writing a page with the shared assets. Run as a script, this file's directory is on sys.path already.
import generate  # noqa: E402

# Release branch -> project number in the valkey-io organisation. Source of
# truth: repos.yml in valkey-io/valkey-ci-agent (also BACKPORTING.md). The
# "Valkey-search 2.0" board (project 105) is not in repos.yml, so the bot does
# not sweep it and it is not listed here.
BOARDS = {"1.0": 36, "1.1": 34, "1.2": 58, "1.3": 69}
PROJECT_OWNER = "valkey-io"
SWEEP_HEAD = "agent/backport/sweep/"
SWEEP_TITLE = "[backport] Backport sweep for "
BOT_LOGIN = "valkeyrie-ops"
# The two board status values the bot acts on: the label as the boards spell it (and as warnings name it), and the
# lower-case value it is matched with. The bot compares the Status value case-insensitively (1.0 and 1.1 say "To Be
# Backported"). The page script spells the same labels in BOARD_MARKED and BOARD_DONE (a test ties them).
MARKED_LABEL, DONE_LABEL = "To be backported", "Done"
MARKED, DONE = MARKED_LABEL.lower(), DONE_LABEL.lower()
RECENT_DAYS = 30
# Recently backported shows this many rows; the rest are folded behind one control on the page.
RECENT_SHOWN = 20
# The bot's eligibility comments are read on PRs merged into the default branch in the last WINDOW_DAYS days
# (the bot itself finds PRs this way, eligibility.py: is:merged base:<default> merged:<window>), and on every
# older PR a board or a sweep tracks. A suggestion on an older PR that nothing else tracks is not shown.
WINDOW_DAYS = 120
# The search API returns at most this many results per query.
SEARCH_CAP = 1000

# The states of a (source PR, release) pair, in display order (the release summaries, the page's STATE table); the
# rule order that picks a pair's state is in pair_state().
STATES = ("suggested", "waiting", "not-merged", "other-status", "open-sweep", "merged", "attention", "skipped",
          "reverted", "closed", "backported")
SECTIONS = {"## applied": "applied", "## skipped": "skipped", "## needs attention": "attention"}

SWEEP_SEARCH = """
query($q:String!, $cursor:String) {
  search(query:$q, type:ISSUE, first:50, after:$cursor) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest {
      number title url state body createdAt mergedAt closedAt headRefName baseRefName
      author { __typename login }
    } }
  }
}"""

BOARD_QUERY = """
query($owner:String!, $number:Int!, $cursor:String) {
  organization(login:$owner) {
    projectV2(number:$number) {
      title url
      statusField: field(name:"Status") { __typename ... on ProjectV2SingleSelectField { options { name } } }
      items(first:100, after:$cursor) {
        pageInfo { hasNextPage endCursor }
        nodes {
          updatedAt
          status: fieldValueByName(name:"Status") { ... on ProjectV2ItemFieldSingleSelectValue { name updatedAt } }
          content { __typename ... on PullRequest {
            number title url state mergedAt baseRefName repository { nameWithOwner } author { __typename login } } }
        }
      }
    }
  }
}"""

ELIGIBILITY_SEARCH = """
query($q:String!, $cursor:String) {
  search(query:$q, type:ISSUE, first:50, after:$cursor) {
    issueCount
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest {
      number url baseRefName
      comments(last:100) { totalCount nodes { author { __typename login } body } }
    } }
  }
}"""
COMMENT_FIELDS = "number url baseRefName comments(last:100) { totalCount nodes { author { __typename login } body } }"

# The date the "How backporting works" text on the page and in docs/backport-tracking.md
# was last checked against valkey-ci-agent's docs/backport.md and scripts/backport/.
PROCESS_CHECKED = "2026-12-10"

SOURCE_FIELDS = "number title url state mergedAt baseRefName author { __typename login }"


def https(url):
    """url when it is an https:// address, else None (so no other scheme reaches an href)."""
    return url if isinstance(url, str) and url.startswith("https://") else None


class BoardUnavailable(Exception):
    """The token cannot read organisation project boards (permission or scope)."""


# --- parsing sweep bodies -------------------------------------------------

def split_row(line):
    """Cells of one markdown table row; "\\|" inside a cell is a literal pipe (the bot escapes it so)."""
    s = line.strip()
    if s.startswith("|"):
        s = s[1:]
    if s.endswith("|") and not s.endswith("\\|"):
        s = s[:-1]
    cells, cur, i = [], "", 0
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s) and s[i + 1] == "|":
            cur += "|"
            i += 2
            continue
        if s[i] == "|":
            cells.append(cur.strip())
            cur = ""
        else:
            cur += s[i]
        i += 1
    cells.append(cur.strip())
    return cells


def parse_sweep_body(body, problems=None):
    """{"applied": [...], "skipped": [...], "attention": [...]}: rows of the three sections.

    Each row: {"number", "title", "detail"} (attention rows also "outcome").
    A section starts at its "## " heading and ends at the next "## " heading
    or the "---" footer; rows whose first cell has no "#<number>" are ignored.
    When problems is a list, signs that the bot's body format changed are
    appended to it: an unknown "## " heading, table rows in a known section
    that do not parse, every line in a known section with "#<number>" text
    outside a table row (for example rows turned into a list, all of them or
    only some), or a non-empty body with none of the three sections. A known section with no rows and no "#<number>" is
    not a problem.
    """
    out = {"applied": [], "skipped": [], "attention": []}
    cur, seen, unparsed, loose = None, False, {}, {}
    problems = [] if problems is None else problems
    for line in (body or "").splitlines():
        s = line.strip()
        if s.startswith("## ") or s == "---":
            cur = SECTIONS.get(s.lower())
            seen = seen or cur is not None
            if s.startswith("## ") and cur is None:
                problems.append(f'unknown section "{s[3:].strip()[:60]}"')
            continue
        if cur and not s.startswith("|") and re.search(r"#\d+\b", s):
            loose[cur] = loose.get(cur, 0) + 1  # "#<number>" outside a table row, for example a list item
        if not cur or not s.startswith("|"):
            continue
        cells = split_row(s)
        m = re.match(r"^\[?#(\d+)\b", cells[0]) if cells else None
        if not m or len(cells) < 3:
            header = cells and cells[0].lower() == "source pr"
            if not header and not all(re.fullmatch(r":?-+:?", c) for c in cells if c):
                unparsed[cur] = unparsed.get(cur, 0) + 1
            continue
        row = {"number": int(m.group(1)), "title": cells[1]}
        if cur == "attention":
            row["outcome"] = cells[2] if len(cells) > 3 else ""
            row["detail"] = cells[3] if len(cells) > 3 else cells[2]
        else:
            row["detail"] = re.sub(r"^\[(.*)\]\([^)]*\)$", r"\1", cells[2])
        out[cur].append(row)
    for sec, k in unparsed.items():
        problems.append(f"{k} table row{'s' if k > 1 else ''} under {sec} not understood")
    for sec, k in loose.items():  # whether or not other rows of the section parsed: these PRs are not counted
        problems.append(f"{sec} has {k} line{'s' if k > 1 else ''} with a #<number> outside a table row, not counted")
    if (body or "").strip() and not seen:
        problems.append("no Applied, Skipped or Needs attention section")
    return out


# --- the bot's eligibility comments ---------------------------------------

# scripts/backport/eligibility.py render_comment(): the marker line, then
# "This PR looks eligible for backport to `1.2`, `1.1` and `1.0`." (one name,
# or "a, b and c"), then an optional quote, optional bullets, and a footer.
ELIGIBILITY_MARKER = "<!-- valkey-ci-agent:backport-eligibility -->"
ELIGIBILITY_LINE = re.compile(r"^This PR looks eligible for backport to (`[^`\s]+`(?:(?:, `[^`\s]+`)* and `[^`\s]+`)?)\.$")


def parse_eligibility(body):
    """Releases named by one eligibility comment, or None when it has the marker but does not parse."""
    lines = [l.strip() for l in (body or "").strip().splitlines()]
    if len(lines) < 2 or lines[0] != ELIGIBILITY_MARKER:
        return None
    m = ELIGIBILITY_LINE.match(lines[1])
    return re.findall(r"`([^`]+)`", m.group(1)) if m else None


def is_bot_author(author):
    """The author is the backport bot (a GraphQL Bot whose login starts with BOT_LOGIN)."""
    a = author or {}
    return a.get("__typename") == "Bot" and (a.get("login") or "").lower().startswith(BOT_LOGIN)


ELIGIBILITY_PHRASE = "eligible for backport"


def suggestions(prs, releases=None):
    """({source PR number: set of releases}, [problems]) from PR nodes with their last comments.

    Only comments by the bot that carry the marker count. A PR with two such
    comments gets the union of their releases. Signs that the bot's format
    changed are problems, not empty suggestions: a marker comment that does
    not parse, and a bot comment that says "eligible for backport" without
    the marker. When only the newest comments of a PR were read, an unseen
    comment could name more releases, so that is a problem too, unless the
    comments read already name every release in releases. Sweep PRs (base
    agent/backport/sweep/...) are not source PRs and are skipped.
    """
    releases = tuple(BOARDS) if releases is None else releases
    out, problems = {}, []
    for pr in prs:
        if (pr.get("baseRefName") or "").startswith(SWEEP_HEAD):
            continue
        conn = pr.get("comments") or {}
        nodes = [c for c in conn.get("nodes") or [] if c]
        note = lambda p: problems.append({"number": pr["number"], "url": https(pr.get("url")), "problem": p})
        for c in nodes:
            body = c.get("body") or ""
            if not is_bot_author(c.get("author")):
                continue
            if ELIGIBILITY_MARKER not in body:
                if ELIGIBILITY_PHRASE in body.lower():
                    note(f'a comment by the bot says "{ELIGIBILITY_PHRASE}" but has no {ELIGIBILITY_MARKER} marker')
                continue
            rels = parse_eligibility(body)
            if rels is None:
                note("the bot's eligibility comment does not parse")
                continue
            out.setdefault(pr["number"], set()).update(rels)
        total = conn.get("totalCount") or 0
        if total > len(nodes) and not set(releases) <= out.get(pr["number"], set()):
            note(f"only the last {len(nodes)} of {total} comments were read, so an older eligibility comment may be missed")
    return out, problems


def release_of(pr):
    """Release branch of a sweep PR, or None when it is not a bot sweep into its own release."""
    head, base = pr.get("headRefName") or "", pr.get("baseRefName") or ""
    if head.startswith(SWEEP_HEAD) and head[len(SWEEP_HEAD):] == base and is_bot_author(pr.get("author")) \
            and (pr.get("title") or "").startswith(SWEEP_TITLE):
        return base
    return None


def reverted_sweep(pr):
    """(sweep number, release) when pr is a merged GitHub "Revert" PR of a sweep, else None."""
    m = re.match(r"^revert-(\d+)-" + re.escape(SWEEP_HEAD) + r"(.+)$", pr.get("headRefName") or "")
    if m and pr.get("mergedAt") and m.group(2) == pr.get("baseRefName"):
        return int(m.group(1)), m.group(2)
    return None


def sweep_state(pr):
    """"merged", "open" or "closed" (closed without merging) of a sweep PR."""
    return "merged" if pr.get("mergedAt") else ("open" if pr.get("state") == "OPEN" else "closed")


# --- state rules ----------------------------------------------------------

def norm(v):
    """A board status value as it is matched: stripped and lower case ("" for none)."""
    return (v or "").strip().lower()


def tracked_pairs(sweeps, on_board, suggested):
    """The (source PR number, release) pairs the page tracks, the one definition: a sweep body for that release lists
    the PR (under Applied, Skipped or Needs attention), its board status on that release's board is "To be
    backported", or the bot's eligibility comment names the release. Board status Done alone does not track a pair:
    the boards also hold PRs that were simply part of the release.

    sweeps: [{"release", "rows"}] (rows as parse_sweep_body returns them). on_board: {release: {number: {"status"}}}
    for the boards to use, or None. suggested: {number: set of releases}.
    """
    pairs = set()
    for s in sweeps:
        for sec in ("applied", "skipped", "attention"):
            pairs.update((r["number"], s["release"]) for r in s["rows"][sec])
    for rel, items in (on_board or {}).items():
        pairs.update((n, rel) for n, c in items.items() if norm(c.get("status")) == MARKED)
    for n, rels in suggested.items():
        pairs.update((n, rel) for rel in rels)
    return pairs


def pair_state(n, rel, sweeps, reverts, status_now, src):
    """(state, sweep, sweep row) of one tracked pair: the first rule that applies. The numbers in the code are these
    rules; STATES is in display order, not in this order.
      0. the PR was merged into a sweep branch: sweep-fix (a fix to the sweep, not a backport)
      1. board status Done: backported (the page's one test for it); classify() adds closedOnly, naming the
         sweeps when the only sweeps that listed it were closed unmerged
      2. under Applied in the open sweep: open-sweep
      3. under Applied in a merged sweep: merged (the board status is not Done yet), or
         reverted when every such sweep was reverted
      4. under Needs attention / Skipped in the open sweep: attention / skipped
      5. board status "To be backported": waiting, or not-merged when GitHub reports the
         source PR as open or closed (the bot cherry-picks merged PRs only)
      6. on the board in any other status: other-status
      7. under Applied in a closed sweep: closed (latest)
      8. under Needs attention / Skipped in a merged or closed sweep: attention / skipped (latest)
      9. only the bot's comment names it: suggested

    status_now: the PR's board status on this release's board, lower case ("" when it is not on the board or has no
    Status), or None when the board was not read. src: the source PR node ({} when not read).
    """
    def latest(states, sec):
        hits = [(s, r) for s in sweeps if s["release"] == rel and s["state"] in states
                for r in s["rows"][sec] if r["number"] == n]
        return max(hits, key=lambda h: (h[0]["at"] or "", h[0]["number"])) if hits else (None, None)

    newest = lambda hs: max(hs, key=lambda h: (h[0]["at"], h[0]["number"]))
    merged = [(sw, row) for sw in sweeps if sw["release"] == rel and sw["state"] == "merged"
              for row in sw["rows"]["applied"] if row["number"] == n]
    live = [h for h in merged if h[0]["number"] not in reverts]
    # 0. Merged into a sweep branch: a fix to the sweep, not a backport.
    if (src.get("baseRefName") or "").startswith(SWEEP_HEAD):
        return ("sweep-fix",) + latest(("open", "merged", "closed"), "applied")
    # 1. Board status Done.
    if status_now == DONE:
        return ("backported",) + (newest(live) if live else (None, None))
    # 2. Under Applied in the open sweep.
    s, r = latest(("open",), "applied")
    if s:
        return "open-sweep", s, r
    # 3. Under Applied in a merged sweep; reverted when every such sweep was reverted.
    if merged:
        return ("merged",) + newest(live) if live else ("reverted",) + newest(merged)
    # 4. Under Needs attention or Skipped in the open sweep.
    for state in ("attention", "skipped"):
        s, r = latest(("open",), state)
        if s:
            return state, s, r
    # 5. Board status "To be backported": waiting, or not-merged when the source PR is open or closed unmerged.
    if status_now == MARKED:
        unmerged = src.get("state") in ("OPEN", "CLOSED") and not src.get("mergedAt")
        return ("not-merged" if unmerged else "waiting"), None, None
    # 6. On the board with any other board status.
    if status_now:
        return "other-status", None, None
    # 7. Under Applied in a closed sweep (the latest).
    s, r = latest(("closed",), "applied")
    if s:
        return "closed", s, r
    # 8. Under Needs attention or Skipped in a merged or closed sweep (the latest).
    for state in ("attention", "skipped"):
        s, r = latest(("merged", "closed"), state)
        if s:
            return state, s, r
    # 9. Only the bot's comment names it.
    return "suggested", None, None


def classify(sweeps, reverts, status, sources=None, suggested=None):
    """One row per tracked (source PR, release) pair (tracked_pairs), with its state (pair_state).

    sweeps: list of {"number", "release", "state" (open/merged/closed), "at" (time
      merged, closed or opened), "rows" (parse_sweep_body output)}.
    reverts: {sweep number: revert PR {"number", "mergedAt"}}.
    status: {release: {source PR number: {"status": the PR's board status,
      "at": when that value was set}}} for the releases whose board was read; a
      release missing here (or status None) has no board data, so none of its
      rows is called waiting or backported.
    sources: {source PR number: {"state", "mergedAt", "baseRefName", ...}} (may be partial).
    suggested: {source PR number: set of releases the bot's eligibility comment names}.

    Returns {(number, release): {...}}. The state is the first rule of pair_state() that applies (numbered in its
    docstring); closedOnly names the sweeps of a backported pair whose only sweeps were closed unmerged.
    """
    sources, suggested = sources or {}, suggested or {}
    out = {}
    for n, rel in tracked_pairs(sweeps, status, suggested):
        read = status is not None and rel in status
        c = (status[rel].get(n) if read else None) or {}
        status_now = norm(c.get("status")) if read else None  # "" = not on the board, or on it without a Status
        listed = [s for s in sweeps if s["release"] == rel
                  and any(r["number"] == n for sec in s["rows"].values() for r in sec)]
        state, s, r = pair_state(n, rel, sweeps, reverts, status_now, sources.get(n) or {})
        closed_only = sorted(x["number"] for x in listed) if state == "backported" and listed and all(
            x["state"] == "closed" for x in listed) else None
        out[(n, rel)] = {
            "state": state, "sweep": s["number"] if s else None,
            "revert": reverts.get(s["number"], {}).get("number") if s and state == "reverted" else None,
            "outcome": (r or {}).get("outcome"), "detail": (r or {}).get("detail"),
            "rowTitle": (r or {}).get("title"),
            "marked": None if not read else status_now == MARKED,
            "boardStatus": None if not read else c.get("status"), "boardStatusAt": c.get("at") if read else None,
            "boardRead": read, "suggested": rel in suggested.get(n, ()), "closedOnly": closed_only,
            "listedIn": [{"number": x["number"], "state": x["state"]} for x in sorted(listed, key=lambda x: x["number"])],
        }
    return out


# --- fetching -------------------------------------------------------------

def search_all(token, q, query=SWEEP_SEARCH, counts=None):
    """Every node of a search; counts["issueCount"] gets GitHub's total when the query asks for it."""
    nodes, cursor = [], None
    while True:
        conn = generate.graphql(token, query, {"q": q, "cursor": cursor})["search"]
        if counts is not None and "issueCount" in conn:
            counts["issueCount"] = conn["issueCount"]
        nodes.extend(n for n in conn["nodes"] if n)
        if not conn["pageInfo"]["hasNextPage"]:
            return nodes
        cursor = conn["pageInfo"]["endCursor"]


def fetch_board(token, number, repo_full):
    """(title, url, items, options) of one organisation project board: items are
    [{"number", "status", "statusAt", "updatedAt", "pr"}] for the PRs of repo_full on it, options the names of its
    Status field's options (None when it has no single-select "Status" field).

    Raises BoardUnavailable when the token may not read organisation projects;
    any other failure (5xx after retries, network) propagates and fails the run.
    """
    items, cursor, title, url = [], None, None, None
    while True:
        try:
            data = generate.request(f"{generate.API}/graphql", token, json.dumps(
                {"query": BOARD_QUERY, "variables": {"owner": PROJECT_OWNER, "number": number, "cursor": cursor}}).encode())
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                raise BoardUnavailable(f"HTTP {e.code} reading project {number}")
            raise
        errs = data.get("errors") or []
        if errs:
            kinds = {e.get("type") for e in errs}
            if kinds & {"FORBIDDEN", "INSUFFICIENT_SCOPES", "NOT_FOUND"} or any(
                    "not accessible" in (e.get("message") or "").lower() for e in errs):
                raise BoardUnavailable(f"project {number}: {errs[0].get('type')}: {errs[0].get('message')}")
            raise RuntimeError(f"GraphQL errors: {errs}")
        proj = ((data.get("data") or {}).get("organization") or {}).get("projectV2")
        if proj is None:
            raise BoardUnavailable(f"project {number} not visible to this token")
        title, url = proj["title"], proj["url"]
        sf = proj.get("statusField") or {}
        # None: the board has no single-select field named "Status"; else the names of its options.
        options = [o.get("name") for o in sf.get("options") or []] if sf.get("__typename") == "ProjectV2SingleSelectField" else None
        conn = proj["items"]
        for it in conn["nodes"]:
            c = it.get("content") or {}
            if c.get("__typename") != "PullRequest" or (c.get("repository") or {}).get("nameWithOwner") != repo_full:
                continue
            st = it.get("status") or {}
            items.append({"number": c["number"], "status": st.get("name"), "statusAt": st.get("updatedAt"),
                          "updatedAt": it.get("updatedAt"), "pr": c})
        if not conn["pageInfo"]["hasNextPage"]:
            return title, url, items, options
        cursor = conn["pageInfo"]["endCursor"]


def board_problem(items, options=()):
    """Why a board's Status data cannot be trusted, or None.

    options: the names of the Status field's options as read from the board,
    None when the board has no single-select "Status" field, or () when they
    were not read (old raw data). The bot compares the values
    case-insensitively, so a missing "To be backported" or "Done" option means
    the bot's own values changed, even while PRs on the board still hold one of them.
    fieldValueByName(name:"Status") returns null for every item when the field
    is missing or renamed; no item with a known value means the values changed.
    """
    if options is None:
        return 'the board has no single-select "Status" field (it may have been renamed)'
    if options:
        names = {norm(o) for o in options}
        missing = [label for label in (MARKED_LABEL, DONE_LABEL) if label.lower() not in names]
        if missing:
            want = " or ".join('"' + m + '"' for m in missing)
            return f"the Status field has no {want} option (its options: {', '.join(options)[:200]})"
    if not items:
        return None
    if all(it.get("status") is None for it in items):
        return 'no PR on the board has a "Status" value (the field may be missing or renamed)'
    if not any(norm(it.get("status")) in (MARKED, DONE) for it in items):
        return (f'no PR on the board has board status "{MARKED_LABEL}" or "{DONE_LABEL}" '
                "(the Status values may have been renamed)")
    return None


def fetch_by_number(token, owner, repo, numbers, fields):
    """{number: PR node with fields} for the PRs of owner/repo with these numbers, 40 per query; a number GitHub does
    not know is left out."""
    out = {}
    nums = sorted(set(numbers))
    for i in range(0, len(nums), 40):
        chunk = nums[i:i + 40]
        q = "query($owner:String!, $repo:String!) { repository(owner:$owner, name:$repo) { " + " ".join(
            f"p{n}: pullRequest(number:{n}) {{ {fields} }}" for n in chunk) + " } }"
        data = generate.graphql(token, q, {"owner": owner, "repo": repo})["repository"]
        out.update({n: data[f"p{n}"] for n in chunk if data.get(f"p{n}")})
    return out


NO_PROJECT_TOKEN = "no PROJECT_TOKEN was given to this run"


def tracked_numbers(sweeps, boards):
    """Source PRs that a sweep or a board tracks (tracked_pairs without the suggestions, which are not read yet), from
    the raw API answers: fetch_raw() reads their comments even when they were merged before the window.
    Every board read counts here, also one that later fails board_problem()."""
    parsed = [{"release": release_of(pr), "rows": parse_sweep_body(pr.get("body"))} for pr in sweeps if release_of(pr)]
    on_board = {rel: {it["number"]: it for it in b["items"]} for rel, b in boards.items()}
    return {n for n, _ in tracked_pairs(parsed, on_board, {})}


def fetch_raw(token, owner, repo, board_token, now):
    """Every API answer the page is built from, kept as-is so it can be recounted.

    board_token None or empty: the boards are not read (the documented page without boards).
    """
    full = f"{owner}/{repo}"
    sweeps = search_all(token, f'repo:{full} is:pr in:title "Backport sweep for"')
    reverts = search_all(token, f'repo:{full} is:pr is:merged in:title "Revert" "Backport sweep for"')
    boards, board_error = {}, None
    if not board_token:
        board_error = NO_PROJECT_TOKEN
    else:
        try:
            for rel, num in BOARDS.items():
                title, url, items, options = fetch_board(board_token, num, full)
                boards[rel] = {"project": num, "title": title, "url": url, "items": items, "statusOptions": options}
        except BoardUnavailable as e:
            board_error = str(e)
            boards = {}
    if board_error:
        print(f"warning: project boards not read ({board_error}); the page shows the bot's comments and the sweeps only",
              file=sys.stderr)
    # The bot's eligibility comments, found the way the bot finds PRs (eligibility.py: merged into the default
    # branch in a time window), one search page per 50 PRs with their last 100 comments. Not commenter:, which
    # misses most of them. Then the same comments of every older PR a sweep or a board tracks, 40 per call.
    default = generate.graphql(token, "query($o:String!,$r:String!){repository(owner:$o,name:$r){defaultBranchRef{name}}}",
                               {"o": owner, "r": repo})["repository"]["defaultBranchRef"]["name"]
    since = (now - timedelta(days=WINDOW_DAYS)).strftime("%Y-%m-%d")
    q = f"repo:{full} is:pr is:merged base:{default} merged:>={since}"
    counts = {}
    eligibility = search_all(token, q, ELIGIBILITY_SEARCH, counts)
    extra_nums = tracked_numbers(sweeps, boards) - {n["number"] for n in eligibility}
    extra = list(fetch_by_number(token, owner, repo, extra_nums, COMMENT_FIELDS).values()) if extra_nums else []
    return {"sweeps": sweeps, "reverts": reverts, "eligibility": eligibility, "eligibilityExtra": extra,
            "eligibilityQuery": q, "eligibilityCount": counts.get("issueCount"), "defaultBranch": default,
            "windowDays": WINDOW_DAYS, "windowFrom": since, "boards": boards, "boardError": board_error}


# --- building -------------------------------------------------------------

def read_sweeps(raw, gh):
    """(sweeps, warnings) from the sweep search: one entry per bot sweep PR into its own release, with its state
    (sweep_state), the time it merged, closed or opened ("at") and its parsed body ("rows"). A body whose format looks
    changed gives a warning entry, also printed."""
    sweeps, warnings = [], []
    for pr in raw["sweeps"]:
        rel = release_of(pr)
        if not rel:
            continue
        st = sweep_state(pr)
        problems = []
        rows = parse_sweep_body(pr.get("body"), problems)
        url = https(pr.get("url")) or f"{gh}/pull/{pr['number']}"
        if problems:
            warnings.append({"number": pr["number"], "url": url, "release": rel, "state": st, "problems": problems})
            print(f"warning: sweep #{pr['number']} ({rel}, {st}) body: {'; '.join(problems)}", file=sys.stderr)
        sweeps.append({"number": pr["number"], "release": rel, "state": st, "url": url,
                       "title": pr["title"], "createdAt": pr["createdAt"], "mergedAt": pr.get("mergedAt"),
                       "closedAt": pr.get("closedAt"),
                       "at": pr.get("mergedAt") or pr.get("closedAt") or pr["createdAt"], "rows": rows})
    return sweeps, warnings


def read_reverts(raw, sweeps):
    """{sweep number: {"number", "url", "mergedAt"}}: the merged GitHub "Revert" PR of each sweep found, into the
    sweep's own release."""
    by_num = {s["number"]: s for s in sweeps}
    reverts = {}
    for pr in raw["reverts"]:
        hit = reverted_sweep(pr)
        if hit and hit[0] in by_num and by_num[hit[0]]["release"] == hit[1]:
            reverts[hit[0]] = {"number": pr["number"], "url": https(pr.get("url")), "mergedAt": pr["mergedAt"]}
    return reverts


def read_suggestions(raw):
    """(read, suggested, warnings): the PRs whose comments were read ({number: node}; the merged-PR search first,
    then the older tracked PRs), the releases the bot's comments suggest (suggestions()), and the format warnings,
    also printed. A search that found more PRs than it returns (SEARCH_CAP) is a warning too."""
    read = {}
    for pr in (raw.get("eligibility") or []) + (raw.get("eligibilityExtra") or []):
        read.setdefault(pr["number"], pr)
    suggested, warnings = suggestions(list(read.values()))
    if (raw.get("eligibilityCount") or 0) > SEARCH_CAP:
        warnings.append({"number": None, "url": None, "problem":
                         f"the search for merged PRs found {raw['eligibilityCount']} but returns at most {SEARCH_CAP}, so some PRs' comments were not read"})
    for w in warnings:
        # The search-cap warning is about no PR in particular (number None), as on the page.
        about = f"PR #{w['number']}: " if w["number"] else ""
        print(f"warning: {about}{w['problem']}", file=sys.stderr)
    return read, suggested, warnings


def read_boards(raw):
    """(status, board_prs, problems) from the boards read.

    status: {release: {number: {"status", "at"}}} of the boards that pass board_problem(), or None when no board was
    read (boardError). board_prs: {number: PR node} of every board read, also those that fail the check (they spare
    reading those PRs by number). problems: {release: why its board is not used}, each also printed.
    """
    if raw.get("boardError") is not None:
        return None, {}, {}
    status, board_prs, problems = {}, {}, {}
    for rel, b in raw["boards"].items():
        for it in b["items"]:
            board_prs[it["number"]] = it["pr"]
        problem = board_problem(b["items"], b.get("statusOptions", ()))
        if problem:
            problems[rel] = problem
            print(f"warning: board {rel} (project {b['project']}): {problem}; "
                  "its waiting and backported rows are left out", file=sys.stderr)
            continue
        status[rel] = {it["number"]: {"status": it["status"], "at": it.get("statusAt")} for it in b["items"]}
    return status, board_prs, problems


def source_rows(states, sources, gh):
    """(rows, fixes): one page row per classified pair, sorted by release then number, with its source PR's fields;
    pairs in state sweep-fix go to fixes instead (they are fixes to a sweep, not backports)."""
    rows, fixes = [], []
    for (n, rel), st in sorted(states.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        src = sources.get(n) or {}
        author = src.get("author") or {}
        row = {
            "number": n, "release": rel, "url": https(src.get("url")) or f"{gh}/pull/{n}",
            "title": src.get("title") or st["rowTitle"] or "", "author": author.get("login") or "(ghost)",
            "authorKind": "user" if author and not generate.is_bot(author) else ("ghost" if not author else "bot"),
            "mergedAt": src.get("mergedAt"), "sourceState": src.get("state"), "base": src.get("baseRefName"), **st,
        }
        row.pop("rowTitle")
        (fixes if st["state"] == "sweep-fix" else rows).append(row)
    return rows, fixes


def open_sweep_rows(sweeps, fix_keys, fetch, token, owner, repo, now):
    """The open sweep PRs as the reviewers page shapes them (generate.shape), plus their release and the source PRs
    their body lists. Reads, only when a sweep is open: the reviewer pools file (when there is a token) and the open
    sweep PRs by number with generate.PR_FIELDS. Returns (rows, pools missing: rows were shaped without the pools)."""
    open_nums = [s["number"] for s in sweeps if s["state"] == "open"]
    if not open_nums:
        return [], False
    by_num = {s["number"]: s for s in sweeps}
    pools = generate.fetch_pools(token, owner, repo) if token else None
    fp, mt = pools or ([], [])
    nodes = fetch(open_nums, generate.PR_FIELDS)  # the same fields as the reviewers page, so the same cells
    out = []
    for num in sorted(open_nums):
        sw = by_num[num]
        p = generate.shape(nodes[num], set(fp), set(mt), now, pools_known=pools is not None)
        p["url"] = https(p.get("url")) or sw["url"]
        p["release"] = sw["release"]
        applied = [r["number"] for r in sw["rows"]["applied"]]
        p["applied"] = [x for x in applied if (x, sw["release"]) not in fix_keys]
        p["fixes"] = [x for x in applied if (x, sw["release"]) in fix_keys]
        p["attention"] = [r["number"] for r in sw["rows"]["attention"]]
        p["skipped"] = [r["number"] for r in sw["rows"]["skipped"]]
        out.append(p)
    return out, pools is None


def done_recently(row, now):
    """The pair's board status was set (the closest the API gives to "became Done") in the last RECENT_DAYS days."""
    return bool(row["boardStatusAt"]) and generate.parse_ts(row["boardStatusAt"]) >= now - timedelta(days=RECENT_DAYS)


def recently_backported(rows, now):
    """Recently backported: backported rows done_recently(), newest first. A Done pair whose only sweeps were closed
    unmerged stays listed whatever its age, so its caveat cannot leave the page while the pair counts as backported."""
    return sorted((r for r in rows if r["state"] == "backported" and (done_recently(r, now) or r["closedOnly"])),
                  key=lambda r: r["boardStatusAt"] or "", reverse=True)


def per_release(raw, rows, fixes, sweeps, reverts, status, board_problems, recent, now):
    """(releases, perRelease): every release a sweep, BOARDS or a row names, in version order, and per release its
    counts by state and the board facts the page prints (docs/backport-tracking.md, "data.json")."""
    releases = sorted({s["release"] for s in sweeps} | set(BOARDS) | {r["release"] for r in rows},
                      key=lambda r: [int(x) if x.isdigit() else 0 for x in r.split(".")])
    in_scope = {(r["number"], r["release"]) for r in rows} | {(f["number"], f["release"]) for f in fixes}
    per = {}
    for rel in releases:
        rr = [r for r in rows if r["release"] == rel]
        ss = [s for s in sweeps if s["release"] == rel]
        on_board = (status or {}).get(rel)  # {PR number: its board status}, None when the board was not used
        per[rel] = {
            "states": {k: sum(1 for r in rr if r["state"] == k) for k in STATES},
            "boardRead": on_board is not None, "boardProblem": board_problems.get(rel),
            "marked": None if on_board is None else sum(1 for c in on_board.values() if norm(c["status"]) == MARKED),
            "suggested": sum(1 for r in rr if r["suggested"]),
            "doneOutOfScope": None if on_board is None else sum(
                1 for n, c in on_board.items() if norm(c["status"]) == DONE and (n, rel) not in in_scope),
            "openSweeps": [s["number"] for s in ss if s["state"] == "open"],
            "mergedSweeps": sum(1 for s in ss if s["state"] == "merged"),
            "closedSweeps": sum(1 for s in ss if s["state"] == "closed"),
            "revertedSweeps": sum(1 for s in ss if s["number"] in reverts),
            "recentBackported": sum(1 for r in recent if r["release"] == rel and done_recently(r, now)),
            "closedOnlyBackported": sum(1 for r in rr if r["state"] == "backported" and r["closedOnly"]),
            "project": BOARDS.get(rel),
            "boardUrl": https((raw["boards"].get(rel) or {}).get("url")),
        }
    return releases, per


def build(raw, now, token=None, owner=None, repo=None, fetch=None):
    """backports/data.json from the raw API answers of fetch_raw(), in named steps (each prints its own warnings).

    It reads more on the way, through fetch(numbers, fields) -> {number: PR node} (default: fetch_by_number with
    token, owner and repo): the source PRs no board gives, and, when a sweep is open, the open sweep PRs; and then
    also the reviewer pools file through generate.fetch_pools (only with a token).
    """
    fetch = fetch or (lambda nums, fields: fetch_by_number(token, owner, repo, nums, fields))
    gh = f"https://github.com/{raw.get('repo', '')}"
    sweeps, sweep_warnings = read_sweeps(raw, gh)
    reverts = read_reverts(raw, sweeps)
    read, sugg, elig_warnings = read_suggestions(raw)
    status, board_prs, board_problems = read_boards(raw)
    # Source PRs: a board gives the PRs on it (every pair it tracks); the others are read by number.
    sources = dict(board_prs)
    need = {n for n, _ in tracked_pairs(sweeps, None, sugg)} - set(sources)
    sources.update(fetch(need, SOURCE_FIELDS) if need else {})
    states = classify(sweeps, reverts, status, sources, sugg)
    rows, fixes = source_rows(states, sources, gh)
    open_prs, pools_missing = open_sweep_rows(sweeps, {(f["number"], f["release"]) for f in fixes}, fetch, token, owner, repo, now)
    recent = recently_backported(rows, now)
    releases, per = per_release(raw, rows, fixes, sweeps, reverts, status, board_problems, recent, now)
    unfinished = [r for r in rows if r["state"] != "backported"]
    # Releases with a board configured whose board status this run did not use (not read, missing, or failed the check).
    unread = [rel for rel in releases if not per[rel]["boardRead"] and per[rel]["project"]]
    return {
        "repo": raw.get("repo"), "generatedAt": now.strftime("%Y-%m-%d %H:%M UTC"),
        "generatedAtIso": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "recentDays": RECENT_DAYS, "recentShown": RECENT_SHOWN,
        "boardsRead": not unread, "boardError": raw.get("boardError"),
        "boardProblems": board_problems, "sweepWarnings": sweep_warnings, "eligibilityWarnings": elig_warnings,
        "eligibilityPRs": len(read), "eligibilityWindowPRs": len(raw.get("eligibility") or []),
        "eligibilityExtraPRs": len(raw.get("eligibilityExtra") or []), "suggestedPRs": len(sugg),
        "windowDays": raw.get("windowDays", WINDOW_DAYS), "windowFrom": raw.get("windowFrom"),
        "defaultBranch": raw.get("defaultBranch"),
        # What the main page shows about this page; the same numbers this page shows (see docs/backport-tracking.md).
        "overview": {
            "pairs": len(rows), "unfinished": len(unfinished),
            "suggested": sum(1 for r in rows if r["state"] == "suggested"),
            "anyBoardRead": any(p["boardRead"] for p in per.values()),
            "boardsRead": not unread, "unreadBoards": unread,
            "releases": len(releases), "openSweeps": len(open_prs),
        },
        "processChecked": PROCESS_CHECKED,
        "releases": releases, "perRelease": per, "rows": rows, "sweepFixes": fixes,
        "openSweeps": open_prs, "poolsMissing": pools_missing, "recent": [{"number": r["number"], "release": r["release"]} for r in recent],
        "sweeps": [{k: v for k, v in s.items() if k != "rows"} | {"counts": {k: len(v) for k, v in s["rows"].items()}}
                   for s in sorted(sweeps, key=lambda s: s["number"])],
        "reverts": reverts, "stageLabels": generate.STAGES,
    }


def main():
    """The workflow's "Generate backports page" step: python3 backports.py --out <dir>, before generate.py."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="_site", help="output directory; the page goes to <out>/backports/")
    ap.add_argument("--raw", help="also write the raw API answers to this file (for recounts)")
    args = ap.parse_args()
    token, owner, repo = generate.target_repo()
    now = datetime.now(timezone.utc)
    # Missing or empty: the boards are not read, and the page says so (the workflow passes an unset secret as "").
    raw = fetch_raw(token, owner, repo, os.environ.get("PROJECT_TOKEN") or None, now)
    raw["repo"] = f"{owner}/{repo}"
    data = build(raw, now, token, owner, repo)
    data["apiCalls"] = generate.API_CALLS["n"]
    out = os.path.join(args.out, "backports")
    generate.write_page("backports.html", os.path.join(out, "index.html"), data)
    generate.write_assets(args.out)
    with open(os.path.join(out, "data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)
    if args.raw:
        with open(args.raw, "w", encoding="utf-8") as f:
            json.dump(raw | {"generatedAtIso": data["generatedAtIso"]}, f, indent=1)
    waiting = sum(1 for r in data["rows"] if r["state"] == "waiting")
    print(f"{len(data['rows'])} source PR rows ({waiting} waiting), {len(data['openSweeps'])} open sweeps, "
          f"comments of {data['eligibilityPRs']} PRs read ({data['eligibilityWindowPRs']} merged since {data['windowFrom']}, "
          f"{data['eligibilityExtraPRs']} older tracked), {data['suggestedPRs']} with a suggestion, "
          f"boards {'read' if data['boardsRead'] else 'NOT fully read'}, {data['apiCalls']} API calls -> {out}/")


if __name__ == "__main__":
    main()

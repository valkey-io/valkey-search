#!/usr/bin/env python3
"""Build the PR dashboard site (static HTML pages plus data.json).

Reads open PRs and the reviewer pools (.github/reviewer-pools.json) from the
upstream repo once and writes the site into <out>: index.html (main page),
reviewers/index.html, authors/index.html, assets/ (shared CSS and JS) and
data.json. backports.py writes backports/ into the same <out> first; the main
page shows that page's numbers from backports/data.json. It reads no
issue. Definitions are this dashboard's own; see ../docs/overview.md.

Standard library only. Env: GITHUB_TOKEN (required), TARGET_REPO
(default valkey-io/valkey-search).
"""

import argparse
import base64
import hashlib
import json
import os
import re
import shutil
import statistics
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

API = "https://api.github.com"
# The page templates and the shared assets (pages/ next to this generator/ directory).
PAGES_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "pages")
PLACEHOLDER = "/*__DATA__*/null"
# Pages of the site: (template, output path under <out>, the data.json keys the page embeds).
SITE_PAGES = (
    ("main.html", "index.html", ("repo", "generatedAt", "generatedAtIso", "stageLabels", "summary", "authors", "backports")),
    ("reviewers.html", "reviewers/index.html",
     ("repo", "poolsMissing", "generatedAt", "generatedAtIso", "stageLabels", "summary", "people", "prs")),
    ("authors.html", "authors/index.html",
     ("repo", "generatedAt", "generatedAtIso", "stageLabels", "summary", "authors", "prs")),
)
# Loaded by every page from <out>/assets/.
ASSETS = ("shared.css", "shared.js")

# Nested connection sizes. A PR past REQ_MAX, REVIEWS_MAX, COMMENTS_MAX or EVENTS_MAX is flagged as truncated.
# Reviews use last:100 (newest kept), not latestReviews: latestReviews drops a
# person's review once they are re-requested.
REQ_MAX, REVIEWS_MAX, COMMENTS_MAX, RECENT_MAX, EVENTS_MAX = 30, 100, 100, 50, 100
# Recent commits read to find who answered a review (merge commits skipped).
COMMITS_READ = 10

# The fields read for each open PR. backports.py reads its open sweep PRs with the same fields, so their cells match.
PR_FIELDS = """
        number title url isDraft createdAt mergeable
        author { __typename login }
        reviewRequests(first:%(REQ_MAX)d) { totalCount nodes { requestedReviewer {
          __typename ... on User { login } ... on Bot { login } } } }
        reviews(last:%(REVIEWS_MAX)d) { totalCount nodes { author { __typename login } state submittedAt } }
        comments(first:%(COMMENTS_MAX)d) { totalCount nodes { author { __typename login } authorAssociation body createdAt } }
        recentComments: comments(last:%(RECENT_MAX)d) { nodes { author { __typename login } createdAt } }
        recentCommits: commits(last:%(COMMITS_READ)d) { nodes { commit { committedDate author { user { login } } parents { totalCount } } } }
        commits(last:1) { nodes { commit { committedDate author { user { login } } parents { totalCount }
          statusCheckRollup { state contexts(first:1) {
            checkRunCountsByState { state count } statusContextCountsByState { state count } } } } } }
        timelineItems(itemTypes:[REVIEW_REQUESTED_EVENT], last:%(EVENTS_MAX)d) { totalCount nodes {
          ... on ReviewRequestedEvent { createdAt requestedReviewer {
            __typename ... on User { login } ... on Bot { login } } } } }
      """ % {"REQ_MAX": REQ_MAX, "REVIEWS_MAX": REVIEWS_MAX, "COMMENTS_MAX": COMMENTS_MAX, "RECENT_MAX": RECENT_MAX,
             "COMMITS_READ": COMMITS_READ, "EVENTS_MAX": EVENTS_MAX}

PR_QUERY = """
query($owner:String!, $repo:String!, $cursor:String) {
  repository(owner:$owner, name:$repo) {
    pullRequests(states:OPEN, first:25, after:$cursor, orderBy:{field:CREATED_AT, direction:ASC}) {
      pageInfo { hasNextPage endCursor }
      nodes {""" + PR_FIELDS + """}
    }
  }
}"""

# Auto-assign comments, as posted by the reviewer auto-assign workflow
# ("- **First Pass Reviewer: @x** ..."). The marker must start the line, after
# an optional list bullet, so a quoted ("> - **...") copy does not count.
FP_RE = re.compile(r"(?m)^[ \t]*(?:[-*+][ \t]+)?\*\*First Pass Reviewer:\s*@([A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)\*\*")
MT_RE = re.compile(r"(?m)^[ \t]*(?:[-*+][ \t]+)?\*\*Maintainer Reviewer:\s*@([A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)\*\*")
# Only these may post an auto-assign comment that counts; anyone else's
# well-formed comment is ignored so it cannot steer auto/manual, pool or stage.
TRUSTED_ASSOCIATIONS = ("OWNER", "MEMBER", "COLLABORATOR")
BOT_STEMS = ("coderabbit", "greptile", "sonarcloud", "codecov", "dependabot", "github-actions")
STATE_MAP = {"APPROVED": "Approved", "CHANGES_REQUESTED": "Changes requested", "COMMENTED": "Commented"}
# Turn values (data.json "stage"), in rule order: who acts next. See turn() and docs/review-tracking.md.
STAGES = {
    "draft": "Draft",
    "merge": "Waiting on merge",
    "author": "Waiting on author",
    "first": "Needs first review",
    "reviewer": "Waiting on reviewer",
}
# The per-author count of each turn (data.json "authors"), in the order the fields are written (the Author View
# columns, author's own to-do first). One entry per turn in STAGES.
AUTHOR_TURN_FIELDS = {"author": "waitingOnAuthor", "reviewer": "waitingOnReviewer", "first": "needsFirstReview",
                      "merge": "waitingOnMerge", "draft": "drafts"}
# Approval tags (data.json "approvals"), in display order, and the pool each one stands for.
APPROVAL_TAGS = ("maintainer", "first-pass", "reviewer")
POOL_TAG = {"maintainer": "maintainer", "first-pass": "first-pass", "other": "reviewer"}
IDLE_BUCKETS = (7, 14, 30)
# Check-run and status-context states counted as "failed" in the failing-check
# count. They are the states GitHub's rollup treats as a failure.
FAILED_RUN_STATES = ("FAILURE", "TIMED_OUT", "CANCELLED", "STARTUP_FAILURE", "ACTION_REQUIRED")
FAILED_CONTEXT_STATES = ("FAILURE", "ERROR")


def is_bot(actor):
    """actor: a GraphQL {__typename, login} dict, or a bare login."""
    if not actor:
        return True
    if isinstance(actor, dict):
        if actor.get("__typename") == "Bot":
            return True
        actor = actor.get("login")
        if not actor:
            return True
    low = actor.lower()
    # GraphQL drops the "[bot]" suffix; the stems catch apps that post as users.
    return low.endswith("[bot]") or any(s in low for s in BOT_STEMS)


# --- fetching -------------------------------------------------------------------

# API requests made by this process (a retry of the same request is not counted again); printed by main().
API_CALLS = {"n": 0}


def request(url, token, body=None, attempts=3):
    """One GitHub API request (GET, or POST with body), the decoded JSON answer. A 5xx or network error is retried
    (attempts in all, waiting 2, 4 ... seconds); any other HTTP error, or the last failure, raises. Counted in API_CALLS."""
    API_CALLS["n"] += 1
    req = urllib.request.Request(url, data=body, headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "valkey-search-pr-dashboard",
    })
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:2000]
            print(f"HTTP {e.code} from {url} (attempt {attempt}): {detail}", file=sys.stderr)
            if e.code < 500 or attempt == attempts:
                raise
        except urllib.error.URLError as e:
            print(f"{e.reason} from {url} (attempt {attempt})", file=sys.stderr)
            if attempt == attempts:
                raise
        time.sleep(2 ** attempt)


def graphql(token, query, variables):
    """The data of one GraphQL query; raises when GitHub answers with errors."""
    data = request(f"{API}/graphql", token, json.dumps({"query": query, "variables": variables}).encode())
    if data.get("errors"):
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data["data"]


def fetch_prs(token, owner, repo):
    """Every open PR node of owner/repo (PR_QUERY, 25 per page, oldest first)."""
    nodes, cursor = [], None
    while True:
        conn = graphql(token, PR_QUERY, {"owner": owner, "repo": repo, "cursor": cursor})["repository"]["pullRequests"]
        nodes.extend(conn["nodes"])
        if not conn["pageInfo"]["hasNextPage"]:
            return nodes
        cursor = conn["pageInfo"]["endCursor"]


def fetch_pools(token, owner, repo):
    """Return (first_pass, maintainers), or None when the file is missing or its content unusable.

    Only those two cases degrade (warning, everyone "not in a pool"). Any other
    failure (5xx after retries, 403, 429, network, timeout) raises, so the run
    fails and the last good page stays up instead of publishing wrong pools.
    A padded or repeated login is repaired with a warning instead.
    """
    try:
        data = request(f"{API}/repos/{owner}/{repo}/contents/.github/reviewer-pools.json", token)
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
        reason = "file not found (HTTP 404)"
    else:
        try:
            pools, warnings = parse_pools(data["content"])
            for w in warnings:
                print(f"warning: reviewer pools: {w}", file=sys.stderr)
            return pools
        except (ValueError, KeyError, TypeError) as e:  # bad base64 or JSON, wrong shape, missing key
            reason = f"unusable content: {e!r}"
    print(f"warning: reviewer pools unavailable ({reason}), everyone is shown as not in a pool", file=sys.stderr)
    return None


def parse_pools(content):
    """((first_pass, maintainers), warnings) from the pools file's base64 content as the contents API returns it.

    Raises ValueError, KeyError or TypeError when the content is unusable (bad base64 or JSON, not an object, a
    missing key, a value that is not a list of non-empty logins). A padded login is stripped, a repeated one dropped
    after its first occurrence (so a login in both pools stays first-pass), and two that differ only in case are both
    kept; each repair is a warning.
    """
    # GitHub wraps the base64 at 60 columns; drop ASCII whitespace, then decode strictly.
    pools = json.loads(base64.b64decode(re.sub(r"[ \t\n\r\f\v]+", "", content), validate=True))
    if not isinstance(pools, dict):
        raise ValueError("not a JSON object")
    out, warnings, seen, folded = [], [], {}, {}
    for key in ("firstPass", "maintainers"):
        lst = pools[key]
        if not isinstance(lst, list) or not all(isinstance(x, str) and x.strip() for x in lst):
            raise ValueError(f"{key} must be a list of non-empty logins")
        kept = []
        for raw in lst:
            login = raw.strip()
            if login != raw:
                warnings.append(f"login {raw!r} in {key} has surrounding whitespace, using {login!r}")
            if login in seen:  # keep the first, so a login in both pools stays first-pass
                warnings.append(f"login {login!r} in {key} is already in {seen[login]}, dropped the repeat")
                continue
            first = folded.setdefault(login.lower(), (login, key))
            if first[0] != login:  # matching is exact-case, so keep both spellings
                warnings.append(f"login {login!r} in {key} differs only in case from {first[0]!r} "
                                f"in {first[1]}, kept both")
            seen[login] = key
            kept.append(login)
        out.append(kept)
    return tuple(out), warnings


# --- small helpers ----------------------------------------------------------------

def trusted(comment):
    """An auto-assign comment counts only from a Bot or a repo owner/member/collaborator."""
    actor = comment.get("author") or {}
    return actor.get("__typename") == "Bot" or comment.get("authorAssociation") in TRUSTED_ASSOCIATIONS


def parse_ts(s):
    """A GitHub timestamp ("2026-12-10T00:00:00Z") as an aware datetime."""
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def days(now, ts):
    """Days from timestamp ts to now, unrounded."""
    return (now - parse_ts(ts)).total_seconds() / 86400


def exact_seconds(now, ts):
    """Exact seconds from ts to the generation time as data.json shows it (generatedAtIso, whole seconds).

    The page computes its durations from the same instant, so these and the page agree.
    Negative when ts is later than the generation time (clock skew)."""
    return (now.replace(microsecond=0) - parse_ts(ts)).total_seconds()


def rnd(x):
    """x rounded to 0.1 (the ...Days fields of data.json), None stays None."""
    return None if x is None else round(x, 1)


def iso(t):
    """A datetime as data.json writes times: UTC, whole seconds, with a "Z"."""
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


# --- one PR: its facts and rules ----------------------------------------------
# shape() assembles a PR's data.json entry from the helpers below, in this order. Each helper reads only its
# arguments. The rules a maintainer is likely to change: reviewer_pool (auto/manual and pool), approval_state
# (stale or current approval and its tag), feedback_times and turn (whose turn it is), whose_move (a reviewer
# row's move) and new_author_activity (the star).

def auto_assignments(comments):
    """The picks of the reviewer auto-assign comments: {"fp", "fpAt", "mt", "mtAt"} (logins and comment times, None
    when absent). Only trusted comments count. The first-pass and maintainer picks are kept apart because they can
    come from different comments; for each, the last comment in the list that names one wins."""
    auto = {"fp": None, "fpAt": None, "mt": None, "mtAt": None}
    for c in comments:
        if not trusted(c):
            continue
        body = c.get("body") or ""
        fp, mt = FP_RE.search(body), MT_RE.search(body)
        if fp:
            auto["fp"], auto["fpAt"] = fp.group(1), c["createdAt"]
        if mt:
            auto["mt"], auto["mtAt"] = mt.group(1), c["createdAt"]
    return auto


def requested_reviewers(requests):
    """Logins GitHub lists as requested reviewers now (reviewRequests nodes), bots and teams left out."""
    out = []
    for r in requests:
        rr = r.get("requestedReviewer")
        if rr and rr.get("login") and not is_bot(rr):
            out.append(rr["login"])
    return out


def human_reviews(reviews):
    """(login, submittedAt or "", review) of each submitted review by a human: bots and pending reviews left out."""
    for r in reviews:
        actor = r.get("author")
        if not actor or is_bot(actor) or r.get("state") == "PENDING":
            continue
        yield actor["login"], r.get("submittedAt") or "", r


def reviews_by_person(reviews):
    """(latest, standing), each {login: review}.

    latest: the person's newest review of any kind (for "reviewed N d ago").
    standing: their newest APPROVED / CHANGES_REQUESTED / DISMISSED review, or the newest COMMENTED one when they have
    none; a comment after an approval leaves the approval standing. GitHub dismisses a review by changing that review's
    own state to DISMISSED (submittedAt unchanged), so a later approval still outranks it.
    """
    latest, standing = {}, {}
    for login, at, r in human_reviews(reviews):
        if login not in latest or at >= (latest[login].get("submittedAt") or ""):
            latest[login] = r
        cur = standing.get(login)
        weight = r.get("state") != "COMMENTED"
        if cur is None or (weight, at) >= (cur.get("state") != "COMMENTED", cur.get("submittedAt") or ""):
            standing[login] = r
    return latest, standing


def head_commit(node):
    """The PR's head commit node ({} when GitHub gives none)."""
    return (node["commits"]["nodes"] or [{}])[0].get("commit") or {}


def commit_login(commit, author):
    """Who a commit counts for: its author's GitHub login, or the PR author when GitHub cannot resolve one
    (an unlinked email)."""
    return ((commit.get("author") or {}).get("user") or {}).get("login") or author


def is_merge(commit):
    """A commit with two or more parents is a merge commit (for example the base branch merged in)."""
    return ((commit.get("parents") or {}).get("totalCount") or 1) > 1


def human_activity(node, author):
    """[(time, login, kind)] of the PR's human activity; kind is "opened", "review", "comment", "commit" or "merge".

    Opening the PR counts, so idle <= age. Comments are the first COMMENTS_MAX and the last RECENT_MAX. The head commit
    counts, a merge commit too: it sets idle and last activity, but who answered a review is read from commits_read().
    The list order is opened, reviews, comments, head commit; max() keeps the earliest of equal times.
    """
    human = [(node["createdAt"], author, "opened")]
    human += [(at, login, "review") for login, at, _ in human_reviews(node["reviews"]["nodes"]) if at]
    for c in node["comments"]["nodes"] + node["recentComments"]["nodes"]:
        if c.get("author") and not is_bot(c["author"]):
            human.append((c["createdAt"], c["author"].get("login"), "comment"))
    commit = head_commit(node)
    if commit.get("committedDate"):
        human.append((commit["committedDate"], commit_login(commit, author), "merge" if is_merge(commit) else "commit"))
    return [(parse_ts(t), who, kind) for t, who, kind in human]


def commits_read(node, author):
    """[(time, login, is_merge)] of the newest COMMITS_READ commits (recentCommits; the head commit alone when the node
    has no recentCommits)."""
    recent = [c.get("commit") or {} for c in (node.get("recentCommits") or node["commits"])["nodes"]]
    return [(parse_ts(c["committedDate"]), commit_login(c, author), is_merge(c)) for c in recent if c.get("committedDate")]


def answers_of(human, commits):
    """[(time, login)] of the activity that can answer a review: opening, reviews, comments, and the commits read
    that are not merge commits."""
    return [(t, who) for t, who, kind in human if kind not in ("commit", "merge")] \
        + [(t, who) for t, who, merge in commits if not merge]


def last_requests(events):
    """{login: time of their newest review-request event} (the timelineItems nodes)."""
    last = {}
    for ev in events:
        login = ((ev or {}).get("requestedReviewer") or {}).get("login")
        if login and (login not in last or parse_ts(ev["createdAt"]) > parse_ts(last[login])):
            last[login] = ev["createdAt"]
    return last


def truncated_lists(node):
    """The PR's lists that are longer than the query reads (data.json "truncated", the page's "partial data")."""
    limits = (("reviewRequests", REQ_MAX, "review requests"), ("reviews", REVIEWS_MAX, "reviews"),
              ("comments", COMMENTS_MAX, "comments"), ("timelineItems", EVENTS_MAX, "request events"))
    return [name for key, size, name in limits if node[key]["totalCount"] > size]


def reviewer_pool(login, auto, fp_pool, mt_pool):
    """(via, pool) of one reviewer. via: "auto" when an auto-assign comment names them, else "manual". pool:
    "first-pass" or "maintainer" when the comment picked them as that, or, for a manual reviewer, when the pools
    file lists them there; else "other"."""
    via = "auto" if login in (auto["fp"], auto["mt"]) else "manual"
    if login == auto["fp"] or (via == "manual" and login in fp_pool):
        return via, "first-pass"
    if login == auto["mt"] or (via == "manual" and login in mt_pool):
        return via, "maintainer"
    return via, "other"


def request_since(login, requested, last_request, auto):
    """When this reviewer's current request started, or None when GitHub does not list them as requested now (or
    gives no date): their newest request event, or for an auto pick with no event read (older than the newest
    EVENTS_MAX events) its auto-assign comment."""
    if login not in requested:
        return None
    return last_request.get(login) or (auto["fpAt"] if login == auto["fp"] else None) \
        or (auto["mtAt"] if login == auto["mt"] else None)


def activity_since_review(login, review, answers, commits, author, now):
    """What others did after this reviewer's latest review:
    (othersActiveDays, authorActiveDays, mergeSinceReview, activeAfterAuthor, ownActiveDays) of the reviewer row.

    othersActiveDays / authorActiveDays: days since the newest answer by anyone else / by the author after the review.
    mergeSinceReview: among the commits read, others added merge commits after the review and no other commit.
    activeAfterAuthor: the reviewer's own newest answer is later than the author's (compared on timestamps, not
    rounded days, so the move cannot flip between runs). ownActiveDays: days since the reviewer's own newest answer.
    """
    own = [t for t, who in answers if who == login]
    own_days = rnd((now - max(own)).total_seconds() / 86400) if own else None
    others = author_since = None
    merge_since = after_author = False
    if review.get("submittedAt"):
        rt = parse_ts(review["submittedAt"])
        after = [(t, who) for t, who in answers if who != login and t > rt]
        merge_since = any(m and who != login and t > rt for t, who, m in commits) \
            and not any(not m and who != login and t > rt for t, who, m in commits)
        others = rnd((now - max(t for t, _ in after)).total_seconds() / 86400) if after else None
        by_author = [t for t, who in after if who == author]
        author_since = rnd((now - max(by_author)).total_seconds() / 86400) if by_author else None
        after_author = bool(by_author and own and max(own) > max(by_author))
    return others, author_since, merge_since, after_author, own_days


def reviewer_rows(author, requested, latest, standing, last_request, auto, answers, commits, fp_pool, mt_pool, now):
    """The base row of every human reviewer of the PR (requested now, or with a review; never the author), sorted by
    login. shape() then adds the star, approval and move fields to each row."""
    rows = []
    for login in sorted({x for x in requested + list(latest) if x and x != author}):
        via, pool = reviewer_pool(login, auto, fp_pool, mt_pool)
        review, stand = latest.get(login) or {}, standing.get(login) or {}
        status = STATE_MAP.get(stand.get("state"), "Pending")
        since = request_since(login, requested, last_request, auto)
        # A COMMENTED review does not clear a pending request on GitHub, so a current request plus a review is a
        # re-request only when the request is later than the person's latest review.
        re_requested = bool(since and review.get("submittedAt") and parse_ts(since) > parse_ts(review["submittedAt"]))
        others, author_since, merge_since, after_author, own_days = \
            activity_since_review(login, review, answers, commits, author, now)
        rows.append({
            "login": login, "via": via, "pool": pool, "status": status,
            "reviewed": status == "Approved",
            "requestedNow": login in requested, "waitDays": rnd(days(now, since)) if since else None,
            "lastReviewDays": rnd(days(now, review["submittedAt"])) if review.get("submittedAt") else None,
            "othersActiveDays": others, "authorActiveDays": author_since,
            "requestedAt": since, "reRequested": re_requested, "mergeSinceReview": merge_since, "ownActiveDays": own_days,
            "activeAfterAuthor": after_author,
            "statusDays": rnd(days(now, stand["submittedAt"])) if stand.get("submittedAt") else None,
            "dismissed": stand.get("state") == "DISMISSED",
            # Exact values beside the rounded ones: the standing review's time and the wait in seconds.
            "statusAt": stand.get("submittedAt") or None, "waitSeconds": exact_seconds(now, since) if since else None,
        })
    return rows


def author_answers(human, commits, author):
    """[(time, kind)] of the PR author's own answers: their comments and reviews, and their non-merge commits among
    the commits read ("commit")."""
    return [(t, kind) for t, who, kind in human if who == author and kind in ("comment", "review")] \
        + [(t, "commit") for t, who, merge in commits if who == author and not merge]


def new_author_activity(review_at, author_acts, draft, dismissed):
    """The star fields of a reviewer row: the PR author answered (author_answers) after this reviewer's latest review
    (review_at). Never on a draft, before a first review, or after a dismissed review.
    Returns {"newAuthorActivity", "newAuthorActivityKind", "newAuthorActivityAt", "newAuthorActivityAlso"}."""
    newer = [] if draft or dismissed or not review_at else [(t, k) for t, k in author_acts if t > parse_ts(review_at)]
    per_kind = {}
    for t, k in newer:
        per_kind[k] = max(per_kind.get(k, t), t)
    ordered = sorted(per_kind.items(), key=lambda kv: kv[1], reverse=True)
    return {
        "newAuthorActivity": bool(ordered),
        "newAuthorActivityKind": ordered[0][0] if ordered else None,
        "newAuthorActivityAt": iso(ordered[0][1]) if ordered else None,
        # The latest of each other kind, newest first: [kind, time].
        "newAuthorActivityAlso": [[k, iso(t)] for k, t in ordered[1:]],
    }


def approval_state(row, last_code_at, pools_known):
    """(staleApproval, approvalTag) of a reviewer row: the one place where an approval is stale or current.

    A standing approval is stale when a commit that is not a merge commit (among the commits read; last_code_at is
    the newest of them, or None) is later than it. A current approval gives the tag of the reviewer's pool (POOL_TAG),
    or "reviewer" for everyone when the pools file was not read. Any other status: (False, None).
    """
    if row["status"] != "Approved":
        return False, None
    if last_code_at is not None and row["statusAt"] and last_code_at > parse_ts(row["statusAt"]):
        return True, None
    return False, POOL_TAG[row["pool"]] if pools_known else "reviewer"


def check_state(commit):
    """(checks, failedChecks, checksNeedAction) from the head commit's check rollup.

    checks: "pass", "fail", "pending" or "none". failedChecks: the checks and status contexts in a failed state, or
    None when GitHub gave no counts. checksNeedAction: every unsuccessful check is only waiting for someone to act
    (for example DCO).
    """
    roll = commit.get("statusCheckRollup") or {}
    checks = {"SUCCESS": "pass", "FAILURE": "fail", "ERROR": "fail",
              "PENDING": "pending", "EXPECTED": "pending"}.get(roll.get("state"), "none")
    ctx = roll.get("contexts") or {}
    failed_checks, needs_action = None, False
    if "checkRunCountsByState" in ctx or "statusContextCountsByState" in ctx:
        failed_checks = sum(x["count"] for x in ctx.get("checkRunCountsByState") or [] if x["state"] in FAILED_RUN_STATES) \
            + sum(x["count"] for x in ctx.get("statusContextCountsByState") or [] if x["state"] in FAILED_CONTEXT_STATES)
        action = sum(x["count"] for x in ctx.get("checkRunCountsByState") or [] if x["state"] == "ACTION_REQUIRED")
        needs_action = checks == "fail" and failed_checks > 0 and action == failed_checks
    return checks, failed_checks, needs_action


def shape(node, fp_pool, mt_pool, now, pools_known=True):
    """One open PR's entry in data.json "prs", from its GraphQL node (PR_FIELDS).

    fp_pool, mt_pool: sets of logins from the pools file; pools_known: False when that file could not be read.
    now: the generation time. backports.py shapes its open sweep PRs with this too.
    """
    author_actor = node.get("author") or {}
    author = author_actor.get("login") or "(ghost)"
    auto = auto_assignments(node["comments"]["nodes"])
    requested = requested_reviewers(node["reviewRequests"]["nodes"])
    latest, standing = reviews_by_person(node["reviews"]["nodes"])
    reviewed_by_human = any(login != author for login in latest)
    human = human_activity(node, author)
    commits = commits_read(node, author)
    answers = answers_of(human, commits)
    last_t, last_who, last_kind = max(human, key=lambda h: h[0])
    last_human = iso(last_t)

    reviewers = reviewer_rows(author, requested, latest, standing, last_requests(node["timelineItems"]["nodes"]), auto,
                              answers, commits, fp_pool, mt_pool, now)
    author_acts = author_answers(human, commits, author)
    code_times = [t for t, _, merge in commits if not merge]
    last_code = max(code_times) if code_times else None
    for r in reviewers:
        r.update(new_author_activity((latest.get(r["login"]) or {}).get("submittedAt"), author_acts, node["isDraft"],
                                     r["dismissed"]))
    for r in reviewers:
        r["staleApproval"], r["approvalTag"] = approval_state(r, last_code, pools_known)

    # The turn (data.json "stage").
    approvals = [k for k in APPROVAL_TAGS if any(r["approvalTag"] == k for r in reviewers)]
    feedback = feedback_times(reviewers, latest)
    author_after = bool(feedback) and any(who == author and t > max(feedback) for t, who in answers)
    # The latest current maintainer approval, for "no feedback later than that approval".
    mt_at = max((parse_ts(r["statusAt"]) for r in reviewers if r["approvalTag"] == "maintainer" and r["statusAt"]),
                default=None)
    stage = turn(node["isDraft"], feedback, author_after, reviewed_by_human, mt_at,
                 any(r["status"] == "Changes requested" for r in reviewers))

    checks, failed_checks, needs_action = check_state(head_commit(node))
    for r in reviewers:
        r["move"], r["moveWhy"] = whose_move(r, node["isDraft"])

    return {
        "number": node["number"], "title": node["title"], "url": node["url"],
        "author": author, "authorKind": "ghost" if not author_actor else ("bot" if is_bot(author_actor) else "user"),
        "draft": node["isDraft"], "createdAt": node["createdAt"],
        "lastHumanActivityAt": last_human,
        "lastHuman": {"login": last_who, "kind": last_kind, "isAuthor": last_who == author},
        "ageDays": rnd(days(now, node["createdAt"])),
        "idleDays": rnd(days(now, last_human)),
        "checks": checks, "failedChecks": failed_checks, "checksNeedAction": needs_action, "mergeable": node.get("mergeable") or "UNKNOWN",
        "conflict": node.get("mergeable") == "CONFLICTING",
        "stage": stage, "approvals": approvals,
        "humanReviewed": reviewed_by_human, "reviewers": reviewers,
        "truncated": truncated_lists(node),
    }


def feedback_times(reviewers, latest):
    """Feedback, the one place it is defined: the times of the human reviewers whose standing GitHub review is a
    comment or a change request (each one's newest review). Only reviews count: a review without an approval says
    there is more to do, while a plain PR comment is too vague to read as feedback."""
    return [parse_ts(latest[r["login"]]["submittedAt"]) for r in reviewers
            if r["status"] in ("Commented", "Changes requested") and (latest.get(r["login"]) or {}).get("submittedAt")]


def turn(draft, feedback, author_after, reviewed, maintainer_at, changes_requested):
    """The PR's turn (data.json "stage"): the first rule that applies, in STAGES order.

    feedback: the times of the human reviewers' standing comments and change requests (each reviewer's newest
    review); author_after: the author was active after the newest of them; reviewed: some human other than the
    author has reviewed; maintainer_at: the time of the latest current maintainer-pool approval, or None;
    changes_requested: some human reviewer's standing review is a change request (it blocks merge whatever its
    date). A maintainer who approves after another reviewer's feedback has accepted the PR as it stands.
    """
    if draft:
        return "draft"
    if maintainer_at is not None and not changes_requested and not any(t > maintainer_at for t in feedback):
        return "merge"
    if feedback and not author_after:
        return "author"
    if not reviewed:
        return "first"
    return "reviewer"


def whose_move(r, draft):
    """Whose move a reviewer row waits on: (who, why).

    who is "author", "reviewer", "done" or "unclear". The rule reads only the
    reviewer's standing review, whether GitHub lists them as requested now, and
    who has been active on the PR since their latest review. It never guesses:
    anything it cannot tell from those is "unclear".
    """
    status, since = r["status"], r["authorActiveDays"]
    if r["reviewed"] and r["requestedNow"] and r["reRequested"]:
        # Approved, then GitHub asked them again: the request asks for another look, so it is their move. Awaiting
        # still counts this row as approved (Reviewed = standing approval).
        if draft:
            return "author", "draft"
        return "reviewer", "re-requested after their review"
    if r["reviewed"]:
        return "done", "approved"
    if draft:
        return "author", "draft"
    if r["requestedNow"]:
        if r["lastReviewDays"] is None:
            return "reviewer", "requested, no review yet"
        if r["reRequested"]:
            return "reviewer", "re-requested after their review"
        # Still listed as requested, but the request is not later than their
        # latest review (or its time is unknown): not a re-request.
        if status == "Commented":
            return "unclear", "commented; GitHub still lists them as requested"
        if status == "Changes requested":
            return "unclear", "changes requested; GitHub still lists them as requested"
        if r["dismissed"]:
            return "unclear", "review dismissed; GitHub still lists them as requested"
        return "unclear", "reviewed; GitHub still lists them as requested"
    if status == "Changes requested":
        if since is not None:
            # Any non-merge activity by them (comment, review, own commit) after
            # the author's latest activity: the data cannot say whose move it is.
            if r["activeAfterAuthor"]:
                return "unclear", "author answered, then this reviewer was active again"
            return "reviewer", "author active since their last review"
        if r["othersActiveDays"] is not None:
            return "unclear", "others active since their last review, author not"
        if r["mergeSinceReview"]:
            return "unclear", f"since their review, others added only merge commits (last {COMMITS_READ} commits read)"
        return "author", "nothing from anyone else since their last review"
    if status == "Commented":
        if r["othersActiveDays"] is not None:
            return "unclear", "commented, not re-requested, PR active since"
        if r["mergeSinceReview"]:
            return "unclear", f"commented, not re-requested; since then others added only merge commits (last {COMMITS_READ} commits read)"
        return "unclear", "commented, not re-requested, nothing from others since"
    return "unclear", "no standing review and not requested"


# --- aggregates: summary, people, authors ------------------------------------------

def median(xs):
    """The median rounded to 0.1, or None for no values."""
    return rnd(statistics.median(xs)) if xs else None


def exact_median(xs):
    """The median, unrounded (the ...Seconds fields), or None for no values."""
    return statistics.median(xs) if xs else None


def idle_ranges(idle):
    """Exclusive ranges over unrounded idle days: <=7, (7, 14], (14, 30], >30."""
    edges = (0,) + IDLE_BUCKETS
    out = {}
    for i, lo in enumerate(edges):
        hi = edges[i + 1] if i + 1 < len(edges) else None
        key = f"<={hi}d" if lo == 0 else (f"{lo}-{hi}d" if hi else f">{lo}d")
        out[key] = sum(1 for x in idle if (lo == 0 or x > lo) and (hi is None or x <= hi))
    return out


def summarize(prs, now):
    """data.json "summary": the top-level counts of the shaped PRs (shape()); now: the generation time.
    Which counts overlap and which add up to the open PRs: docs/review-tracking.md, "Page"."""
    ages = [p["ageDays"] for p in prs]
    # By the exact open time: two PRs in the same 0.1-day step must not put the younger one here.
    oldest = min(prs, key=lambda p: parse_ts(p["createdAt"]), default=None)
    # Unrounded, so a PR idle 7.04 days counts as over 7.
    idle = [days(now, p["lastHumanActivityAt"]) for p in prs]
    return {
        "open": len(prs),
        "medianAge": median(ages),
        "oldest": {"number": oldest["number"], "ageDays": oldest["ageDays"], "url": oldest["url"],
                   "ageSeconds": exact_seconds(now, oldest["createdAt"])} if oldest else None,
        "noHumanReview": sum(1 for p in prs if not p["draft"] and not p["humanReviewed"]),
        "failing": sum(1 for p in prs if p["checks"] == "fail"),
        "conflicts": sum(1 for p in prs if p["conflict"]),
        "mergePending": sum(1 for p in prs if p["mergeable"] == "UNKNOWN"),
        "drafts": sum(1 for p in prs if p["draft"]),
        "stages": {k: sum(1 for p in prs if p["stage"] == k) for k in STAGES},
        # PRs per approval tag; a PR can have several, and any turn.
        "approvalTags": {k: sum(1 for p in prs if k in p["approvals"]) for k in APPROVAL_TAGS},
        "approvalTagsFirstPassOrReviewer": sum(1 for p in prs if {"first-pass", "reviewer"} & set(p["approvals"])),
        "approvalTagsMaintainerAndOther": sum(1 for p in prs if "maintainer" in p["approvals"] and len(p["approvals"]) > 1),
        # Cumulative (a PR idle 40 days is in all three); kept for tracking.
        "idleHuman": {f">{d}d": sum(1 for x in idle if x > d) for d in IDLE_BUCKETS},
        # Non-overlapping ranges with the same boundaries; they sum to "open".
        "idleHumanRanges": idle_ranges(idle),
        "failingAndConflict": sum(1 for p in prs if p["checks"] == "fail" and p["conflict"]),
        "medianIdleHuman": median(idle),
        "truncated": sum(1 for p in prs if p["truncated"]),
        # Exact medians in seconds, beside the rounded ones above, for the page to print.
        "medianAgeSeconds": exact_median([exact_seconds(now, p["createdAt"]) for p in prs]),
        "medianIdleHumanSeconds": exact_median([exact_seconds(now, p["lastHumanActivityAt"]) for p in prs]),
    }


# The fields of a reviewer row (shape()) that each person's queue repeats (data.json people[].prs, after "number"),
# in this order. login and pool are left out: the queue entry already says whose queue it is and their pool.
PERSON_ROW_FIELDS = (
    "via", "status", "reviewed", "requestedNow", "waitDays", "lastReviewDays", "othersActiveDays", "authorActiveDays",
    "statusDays", "dismissed", "requestedAt", "reRequested", "mergeSinceReview", "ownActiveDays", "activeAfterAuthor",
    "statusAt", "waitSeconds", "staleApproval", "approvalTag", "newAuthorActivity", "newAuthorActivityKind",
    "newAuthorActivityAt", "newAuthorActivityAlso", "move", "moveWhy",
)


def people(prs, fp_pool, mt_pool):
    """data.json "people": one queue per reviewer (every PR where they are a reviewer row), first-pass pool first,
    then the maintainer pool (each in the pools file's order), then everyone else by login.

    fp_pool, mt_pool: the pools file's lists (empty when it was not read).
    """
    q = {}
    for p in prs:
        for r in p["reviewers"]:
            q.setdefault(r["login"], {})[p["number"]] = r
    by_num = {p["number"]: p for p in prs}
    order = fp_pool + mt_pool + sorted(x for x in q if x not in fp_pool and x not in mt_pool)
    out = []
    for login in order:
        if login not in q:
            continue
        rows = q[login]
        awaiting = [n for n, r in rows.items() if not r["reviewed"]]
        requested = [n for n in awaiting if rows[n]["requestedNow"]]
        # Drafts are not ready for review, so they stay out of wait statistics.
        timed = [n for n in requested if not by_num[n]["draft"]]
        waits = [rows[n]["waitDays"] for n in timed if rows[n]["waitDays"] is not None]
        exact_waits = [rows[n]["waitSeconds"] for n in timed if rows[n]["waitSeconds"] is not None]

        def order_key(item):
            n, r = item
            # Awaiting first, longest wait first, then not-re-requested, then reviewed.
            return (r["reviewed"], not r["requestedNow"], -(r["waitDays"] or 0), n)

        out.append({
            "login": login,
            "pool": "first-pass" if login in fp_pool else "maintainer" if login in mt_pool else "other",
            "total": len(rows),
            "awaiting": len(awaiting),
            "requestedNow": len(requested),
            "unknownWait": len(timed) - len(waits),
            "oldestWait": max(waits) if waits else None,
            "medianWait": median(waits),
            "oldestWaitSeconds": max(exact_waits) if exact_waits else None,
            "medianWaitSeconds": exact_median(exact_waits),
            "auto": sum(1 for r in rows.values() if r["via"] == "auto"),
            "manual": sum(1 for r in rows.values() if r["via"] == "manual"),
            "unhealthy": sum(1 for n in awaiting if by_num[n]["checks"] == "fail" or by_num[n]["conflict"]),
            "prs": [{"number": n, **{k: r[k] for k in PERSON_ROW_FIELDS}} for n, r in sorted(rows.items(), key=order_key)],
        })
    return out


def authors(prs, now):
    """Per-author counts: one entry per login with an open PR (bots and automation accounts included).

    Order: most open PRs first, then login. The five turn counts (waitingOnAuthor, waitingOnReviewer,
    needsFirstReview, waitingOnMerge, drafts) never overlap and add up to open; failing, conflicts and
    failingOrConflict can overlap any of them.
    """
    by = {}
    for p in prs:
        by.setdefault(p["author"], []).append(p)
    out = []
    for login, ps in by.items():
        ps = sorted(ps, key=lambda p: (parse_ts(p["createdAt"]), p["number"]))  # oldest first
        ages = [exact_seconds(now, p["createdAt"]) for p in ps]
        out.append({
            "login": login, "kind": ps[0]["authorKind"],
            "open": len(ps),
            **{f: sum(1 for p in ps if p["stage"] == k) for k, f in AUTHOR_TURN_FIELDS.items()},
            "failing": sum(1 for p in ps if p["checks"] == "fail"),
            "conflicts": sum(1 for p in ps if p["conflict"]),
            "failingOrConflict": sum(1 for p in ps if p["checks"] == "fail" or p["conflict"]),
            "oldest": ps[0]["number"],
            "oldestAgeSeconds": ages[0],
            "medianAgeSeconds": exact_median(ages),
            "prs": [p["number"] for p in ps],
        })
    out.sort(key=lambda a: (-a["open"], a["login"].lower(), a["login"]))
    return out


# --- the site ---------------------------------------------------------------------

def render(template, data):
    """The template with its one /*__DATA__*/null placeholder replaced by data as JSON; raises unless there is exactly one."""
    if template.count(PLACEHOLDER) != 1:
        raise RuntimeError(f"template must contain exactly one {PLACEHOLDER}")
    # Escaping every "<" keeps a title like "<!--<script>" or "</script>" from
    # changing how the HTML parser reads the <script> block.
    blob = json.dumps(data, separators=(",", ":")).replace("<", "\\u003c")
    return template.replace(PLACEHOLDER, blob)


def build(token, owner, repo, now):
    """data.json from GitHub: the pools file (fetch_pools) and every open PR (fetch_prs), shaped and aggregated.
    "backports" is None here; main() fills it from backports/data.json (read_backports)."""
    pools = fetch_pools(token, owner, repo)
    fp_pool, mt_pool = pools or ([], [])
    prs = [shape(n, set(fp_pool), set(mt_pool), now, pools_known=pools is not None)
           for n in fetch_prs(token, owner, repo)]
    return {
        "repo": f"{owner}/{repo}", "poolsMissing": pools is None,
        "generatedAt": now.strftime("%Y-%m-%d %H:%M UTC"),
        "generatedAtIso": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "stageLabels": STAGES,
        "summary": summarize(prs, now), "people": people(prs, fp_pool, mt_pool), "prs": prs,
        "authors": authors(prs, now),
        "backports": None,  # main() fills it from backports/data.json (read_backports)
    }


def asset_versions():
    """{asset name: the first 10 hex digits of its sha256}. Pages load assets/<name>?v=<this>, so a browser
    holding an older cached copy (GitHub Pages sends max-age=600) fetches the new one with the new HTML."""
    out = {}
    for name in ASSETS:
        with open(os.path.join(PAGES_DIR, name), "rb") as f:
            out[name] = hashlib.sha256(f.read()).hexdigest()[:10]
    return out


def version_assets(page, versions):
    """Add ?v=<version> to the page's one reference to each asset; fail when a template does not have exactly one."""
    for name, v in versions.items():
        ref = f'assets/{name}"'
        if page.count(ref) != 1:
            raise RuntimeError(f"page must reference assets/{name} exactly once")
        page = page.replace(ref, f'assets/{name}?v={v}"')
    return page


def write_assets(out):
    """Copy the shared assets (ASSETS) into <out>/assets/."""
    os.makedirs(os.path.join(out, "assets"), exist_ok=True)
    for name in ASSETS:
        shutil.copyfile(os.path.join(PAGES_DIR, name), os.path.join(out, "assets", name))


# What the main page shows about the backports page (backports.py writes it first, into the same <out>).
BACKPORT_KEYS = ("generatedAt", "generatedAtIso", "overview", "windowDays", "boardError")


def backports_problem(d):
    """Why backports/data.json cannot go on the main page, or None: every field main.html reads (and every field
    copied to it), with its type, and the combinations of the board flags the page's wording relies on."""
    def count(x):
        return isinstance(x, int) and not isinstance(x, bool) and x >= 0

    def time_ok(x, fmt):
        try:
            return isinstance(x, str) and datetime.strptime(x, fmt) is not None
        except ValueError:
            return False

    if not isinstance(d, dict):
        return "not a JSON object"
    if not time_ok(d.get("generatedAt"), "%Y-%m-%d %H:%M UTC") or not time_ok(d.get("generatedAtIso"), "%Y-%m-%dT%H:%M:%SZ"):
        return "generatedAt or generatedAtIso is not a generation time"
    if not count(d.get("windowDays")) or not (d.get("boardError") is None or isinstance(d["boardError"], str)):
        return "windowDays is not a count or boardError is not a string or null"
    s = d.get("overview")
    if not isinstance(s, dict):
        return "overview is not an object"
    bad = [k for k in ("pairs", "unfinished", "suggested", "releases", "openSweeps") if not count(s.get(k))]
    bad += [k for k in ("anyBoardRead", "boardsRead") if not isinstance(s.get(k), bool)]
    unread = s.get("unreadBoards")
    if not isinstance(unread, list) or not all(isinstance(r, str) for r in unread):
        bad.append("unreadBoards")
    if bad:
        return f"overview {', '.join(bad)} missing or of the wrong type"
    if s["unfinished"] > s["pairs"]:
        return "overview unfinished is larger than pairs"
    if s["boardsRead"] and (not s["anyBoardRead"] or unread):
        return "overview says every board was read but also that some were not"
    if s["anyBoardRead"] and not s["boardsRead"] and not unread:
        return "overview says some boards were not read but names none"
    return None


def read_backports(out):
    """The backports page's own numbers from <out>/backports/data.json, or None (with a warning) when that file is
    missing or malformed: the main page then says the backports numbers are not available."""
    path = os.path.join(out, "backports", "data.json")
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        problem = backports_problem(d)
        if problem:
            raise ValueError(problem)
        return {k: d.get(k) for k in BACKPORT_KEYS}
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        print(f"warning: backports data not available ({path}: {e}); the main page shows no backports numbers",
              file=sys.stderr)
        return None


def write_page(template, path, data):
    """Render one template of PAGES_DIR with data (render()) and write it to path, creating its directory.
    The asset references are versioned before the data goes in, so a PR title cannot add or hide a reference."""
    with open(os.path.join(PAGES_DIR, template), encoding="utf-8") as f:
        page = render(version_assets(f.read(), asset_versions()), data)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(page)


def write_site(out, data):
    """Write every page, the shared assets and data.json into out. All pages come from the same data."""
    for template, path, keys in SITE_PAGES:
        write_page(template, os.path.join(out, path), {k: data[k] for k in keys})
    write_assets(out)
    with open(os.path.join(out, "data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)


def target_repo():
    """(token, owner, repo) from the environment, as the workflow sets it: GITHUB_TOKEN (the run stops without it)
    and TARGET_REPO (default valkey-io/valkey-search)."""
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        sys.exit("GITHUB_TOKEN is required")
    owner, repo = os.environ.get("TARGET_REPO", "valkey-io/valkey-search").split("/")
    return token, owner, repo


def main():
    """The workflow's "Generate site" step: python3 generate.py --out <dir>, after backports.py wrote <dir>/backports."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="_site", help="output directory")
    args = ap.parse_args()
    token, owner, repo = target_repo()

    data = build(token, owner, repo, datetime.now(timezone.utc))
    # backports.py runs first with the same --out; its numbers go on the main page.
    data["backports"] = read_backports(args.out)
    write_site(args.out, data)
    s = data["summary"]
    print(f"{s['open']} open PRs, {len(data['people'])} people, {len(data['authors'])} authors, "
          f"median age {s['medianAge']}d, {API_CALLS['n']} API calls -> {args.out}/")


if __name__ == "__main__":
    main()

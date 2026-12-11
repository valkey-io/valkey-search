# Author View

This note describes how Author View (`authors/`) works today and why.

## Purpose

One expandable row per author with at least one open PR, showing how their reviews are going.
It uses the same PR data as [Review Tracking](review-tracking.md), so the turn, approval tags and checks
of a PR are the same on both pages.

## Data and columns

`authors()` in `generator/generate.py` builds `authors` in `data.json` from the shaped PRs. Bots and
automation accounts are included, because their PRs are open PRs too; their names are not linked.

| Column | Field | Meaning |
|---|---|---|
| Open PRs | `open` | the author's open PRs, drafts included |
| Waiting on author, Waiting on reviewer, Needs first review, Waiting on merge | `waitingOnAuthor`, `waitingOnReviewer`, `needsFirstReview`, `waitingOnMerge` | PRs with that [turn](review-tracking.md#status-turn-and-approval-tags) (`AUTHOR_TURN_FIELDS`) |
| Drafts | `drafts` | PRs with the draft turn |
| Failing / conflicted | `failingOrConflict` | PRs failing CI or with a merge conflict, counted once; `failing` and `conflicts` hold each count alone |
| Oldest, Median age | `oldestAgeSeconds`, `medianAgeSeconds` | age of the oldest open PR, and the median over all open PRs |

The five turn columns never overlap and add up to Open PRs. Failing / conflicted can overlap any of
them. Each PR has one author, so the Open PRs of all authors add up to the open count.

Default order is most open PRs first, then login. A login search, the turn filter and the approval-tag
filter keep only the matching PRs and the authors who have one. An expanded row lists the author's PRs,
oldest first, with the cells of All open PRs except Author.

## Known limits

The page has the limits of Review Tracking's data, since it is built from it.

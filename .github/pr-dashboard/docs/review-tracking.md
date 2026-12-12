# Review Tracking

This note describes how Review Tracking (`reviewers/`) works today and why. Rules shared with other
pages (bots, durations) are in the [overview](overview.md#shared-rules).

## Purpose

The page shows every open PR with its age, author, reviewers, checks and whose turn it is, each
reviewer's queue, and headline counts. It is built only from GitHub's pull request data and the
reviewer pools file. Its definitions are this dashboard's own and are not kept in step with other
reviewer reports, so counts elsewhere can differ.

## Data

`fetch_prs()` reads every open PR of `TARGET_REPO` with `PR_FIELDS`. Per PR it reads up to 30 review
requests, the newest 100 reviews, the first 100 comments (where the auto-assign comment is) and the
newest 50, the newest 100 review-request events, the newest 10 commits (`COMMITS_READ`) and the head
commit with its check rollup. A PR with more items than a list holds is marked **partial data**
(`truncated_lists()`).

### Reviewer pools

`fetch_pools()` reads `.github/reviewer-pools.json`: an object with `firstPass` and `maintainers`, each
a list of logins. `parse_pools()` repairs small slips with a warning (whitespace around a login, a
login listed twice; a login in both lists counts as first-pass). If the file is missing (404) or
unusable, the run still publishes: everyone is "Not in a pool", `poolsMissing` is true and the page
shows a note. Any other read failure fails the run.

## Rules

### Reviewers

- **Reviewers of a PR**: currently requested reviewers plus anyone who has submitted a review, minus
  the author and bots.
- **Auto or manual** (`auto_assignments()`): auto if a comment has a line starting
  `**First Pass Reviewer: @x**` or `**Maintainer Reviewer: @x**` (`FP_RE`, `MT_RE`), otherwise manual.
  The comment counts only when its author is a GraphQL `Bot` (an app account, not any login that
  `is_bot()` matches) or has association OWNER, MEMBER or COLLABORATOR (`TRUSTED_ASSOCIATIONS`;
  `trusted()`), so an outside commenter cannot change the assignment.
- **Pool** (`reviewer_pool()`): first-pass or maintainer from a counted auto-assign comment, otherwise
  from the pools file; anyone else is "Not in a pool" (`other` in `data.json`).
- **Status**: the person's latest review that is not a comment (approved, changes requested,
  dismissed), else their latest comment review, else pending. An approval followed by a comment stays
  Approved. A dismissed review keeps its original time, so a later approval outranks it.
- **Awaiting**: on the person's queue and not Approved. A stale approval still counts as Approved here.
  **Requested now**: awaiting and listed by GitHub
  as requested.
- **Wait**: for requested-now rows, the time since the person's latest review-request event, else since
  their auto-assign comment, else unknown. Oldest and median wait use non-draft rows with a known date.

### Activity

- **Age**: time since the PR was opened.
- **Idle** (`human_activity()`): time since the latest of the PR's creation, a non-bot review, a
  non-bot comment, or the head commit's commit date. Idle is never more than age.
- **Idle ranges** (`idle_ranges()`, `IDLE_BUCKETS`): 7 days or less, over 7 to 14, over 14 to 30, over
  30. Each PR is in exactly one, so the ranges add up to the open count.
- **Commit author**: the commit's GitHub login, or the PR author when GitHub cannot link the commit.
- **Author active after X**: a comment or review by the PR author, or a non-merge commit by them among
  the newest 10 commits, strictly later than X. A merge commit has two or more parents.

### Status: turn and approval tags

The Status cell holds one turn pill, then a tag for each kind of current approval.

- **Feedback** (`feedback_times()`): a human reviewer whose standing review is a comment or a change
  request, at the time of their newest review. A plain PR comment is not feedback: a review without an
  approval says there is more to do, while a plain comment is too vague to read that way.
- **Current approval** (`approval_state()`): a standing approval with no non-merge commit after it
  among the newest 10 commits. Other approvals are **stale**: no tag, and the pill reads
  "approved, stale".
- **Turn** (`turn()`, `stage`), the first rule that applies, in `STAGES` order:
  1. `draft`: the PR is a draft.
  2. `merge` (Waiting on merge): a maintainer-pool reviewer has a current approval, no standing
     change request exists, and no feedback is later than the latest current maintainer approval.
  3. `author` (Waiting on author): there is feedback and the author was not active after the newest.
  4. `first` (Needs first review): no human other than the author has reviewed.
  5. `reviewer` (Waiting on reviewer): everything else.
- **Approval tags** (`approvals`, `APPROVAL_TAGS`): `maintainer`, `first-pass`, `reviewer` (outside
  both pools), one per pool with a current approval. A PR can have several tags and any turn. Without
  the pools file every approval is `reviewer`, so no PR is Waiting on merge.

### Checks

`check_state()` reads GitHub's rollup for the head commit: passing (SUCCESS), failing (FAILURE or
ERROR), running (PENDING or EXPECTED), or no CI. A failing pill counts the unsuccessful check runs
(`FAILED_RUN_STATES`) and status contexts (`FAILED_CONTEXT_STATES`). When all of them are
ACTION_REQUIRED, the pill reads "CI needs action" and the PR still counts as failing. A merge conflict
is `mergeable` CONFLICTING; UNKNOWN shows as "merge check pending" and is not counted.

### The star

In a reviewer's own column, ★ marks that the author was active after that reviewer's latest review
(`new_author_activity()`), by the "author active after" rule. It is not shown on a draft, before a
first review, or on a dismissed review. Above the queues, the page shows a short key for the star; the full
definition stays in the "What do these columns mean?" legend.

## Page

- **Headline cards** (`cards` in `shared.js`, from `summarize()`): open PRs, median age, oldest, one
  card per turn, failing CI, merge conflicts and median idle. The turn cards never overlap and add up
  to the open count. Failing CI and conflicts can overlap, and both cards give the overlap
  (`failingAndConflict`). The approval tags are counted in the "PRs by whose turn" panel.
- **Reviewer queues** (`people()`): one row per reviewer with awaiting count, oldest and median wait,
  auto and manual counts, and awaiting PRs that fail CI or have a conflict. Expanded, it lists the PRs
  with the columns of All open PRs plus the person's review and the other reviewers.
- **All open PRs**: one row per PR. Filters: text (number, title, author or reviewer), turn, approval
  tag, checks, and whether drafts are included.

## data.json

| Key | Built by |
|---|---|
| `repo`, `generatedAt`, `generatedAtIso`, `poolsMissing`, `stageLabels` | `build()` |
| `summary` | `summarize()` |
| `people` | `people()`; each queue row has the fields in `PERSON_ROW_FIELDS` |
| `prs` | `shape()`, one per open PR, with its reviewer rows from `reviewer_rows()` |

Reviewer rows also carry fields the page does not show: `move` and `moveWhy` (whose move it is, from
`whose_move()`) and the activity fields from `activity_since_review()`. Each PR also carries `lastHuman`
(who and what set Idle). No page uses them; they are in `data.json` for tools that read it.

## Known limits

- Only the newest 10 commits are read, so an older commit is not seen when deciding whether an approval
  is stale or the author answered.
- Review-request events past the newest 100 are not read; that person's wait then falls back to the
  auto-assign comment or is unknown.
- A dismissed review's dismissal time is not read, only when it was submitted.
- A plain PR comment is never feedback; only GitHub reviews are. The author's comment after feedback
  counts as an answer and hands the turn back to the reviewers.

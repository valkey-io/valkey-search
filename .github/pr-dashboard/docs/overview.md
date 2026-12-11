# Overview

This note describes how the dashboard works today and why. It and the notes below describe the current
code, not a requirement on future changes.

- [README](../README.md): what the site is, how to run it and how it deploys.
- [Review Tracking](review-tracking.md), [Backport Tracking](backport-tracking.md),
  [Author View](author-view.md): one note per dashboard.

## One run

A run is two generators writing into one output directory (`_site` in the workflow):

1. `generator/backports.py --out _site` writes `backports/index.html`, `backports/data.json` and
   `assets/`.
2. `generator/generate.py --out _site` writes `index.html` (Home), `reviewers/index.html`,
   `authors/index.html`, `assets/` and `data.json`.

`backports.py` runs first so that `generate.py` can read `_site/backports/data.json`
(`read_backports()`) and show Backport Tracking's own numbers on Home. If that file is missing or fails
`backports_problem()`, `generate.py` logs a warning, sets `backports` in `data.json` to `null`, and Home
says those numbers were not available.

`backports.py` imports `generate` (same folder) for the HTTP and GraphQL helpers, `is_bot()`,
`fetch_pools()`, `shape()`, `PR_FIELDS` and `write_page()`. Open sweep PRs on Backport Tracking are
therefore read and shaped exactly like the PRs of Review Tracking.

### Templates and assets

- Each page is a template in `pages/` with exactly one `/*__DATA__*/null` placeholder. `render()`
  replaces it with the page's data as JSON (every `<` escaped) and fails if there is not exactly one.
- `SITE_PAGES` lists generate.py's three pages: template, output path, and the `data.json` keys each
  embeds. Backport Tracking embeds its whole `backports/data.json`.
- Embedding the data lets a page work when opened from a local folder (`file://`). Links between pages
  are relative because the site is served under a path prefix.
- `pages/shared.css` and `pages/shared.js` are copied to `assets/`. Every page references each one
  exactly once; `version_assets()` adds `?v=` plus the first 10 hex digits of the file's SHA-256.
  GitHub Pages lets browsers cache assets for 10 minutes, and the version keeps a cached older
  `shared.js` from meeting a newer page.
- `shared.js` holds what the pages share: the navigation (`PAGES`), the freshness line, the duration
  helpers, table sorting, the PR table cells (`prCells`, `stageCell`, `reviewerCell`, `checksCell`)
  and Review Tracking's headline cards, which Home also uses.

## Data sources

| Source | Read by | Needs |
|---|---|---|
| Open PRs (GraphQL, `PR_FIELDS`) | `generate.py`; `backports.py` for open sweep PRs | `GITHUB_TOKEN` |
| `.github/reviewer-pools.json` (REST) | both | `GITHUB_TOKEN` |
| Merged PRs, their comments, sweep and revert PRs (GraphQL search) | `backports.py` | `GITHUB_TOKEN` |
| Release project boards (Projects v2) | `backports.py` | `PROJECT_TOKEN` (optional) |

All data comes from `TARGET_REPO` (default `valkey-io/valkey-search`), never from the repository the
workflow runs in. No issue is read. A failure that could hide data (5xx after retries, a network
error, an unexpected GraphQL error) fails the run, so the last good site stays up. The documented
exceptions are a missing or unusable pools file ([Review Tracking](review-tracking.md#reviewer-pools))
and boards that cannot be read ([Backport Tracking](backport-tracking.md#project-boards)).

## Shared rules

- **Bots** (`is_bot()`): an account GraphQL types as `Bot`, a login ending in `[bot]`, or a login
  containing one of `BOT_STEMS` (`coderabbit`, `greptile`, `sonarcloud`, `codecov`, `dependabot`,
  `github-actions`). The stems catch apps that GraphQL reports without the suffix. Bots are not
  reviewers and do not count as human activity.
- **Turn and approval tags**: every PR table on every page shows the same Status cell, from the
  `stage` and `approvals` fields `shape()` computes. The rules are in
  [Review Tracking](review-tracking.md#status-turn-and-approval-tags).
- **Durations**: every age, idle time, wait and "N ago" is the time since the event as of the
  generation time (`generatedAtIso`), not the reader's clock. Under a day it is cut down to whole
  hours ("<1h" under an hour), otherwise to whole days. The pages compute it from timestamps;
  medians come from exact fields in seconds. The `...Days` fields in `data.json` are rounded to
  0.1 day and are not used for printed durations.
- **Links**: Backport Tracking puts only `https://` URLs from its data into an `href`: `https()` in
  `backports.py` when it writes the data, and `httpsUrl` in `backports.html` when the page reads it.

## Home

Home (`pages/main.html`) starts with a short pointer to Valkey Search: its name, one line on what it
is, a link to its documentation on valkey.io and to the source on GitHub, and one summary paragraph.
Its words are plain HTML at the top of `main.html`, taken from the repository description,
`README.md`, the documentation page, the query language page, the `FT.HYBRID` page and the
`FT.AGGREGATE` and `FT.CURSOR` command references; the script sets only the
source link's address. The Dev portal sentence is the one exception: it is in the `freshLine(...)`
call in `main.html`'s script.

Underneath, the Dev portal section holds the freshness line, the out-of-date warning and one panel per
dashboard. Home shows no number of its own. The panels are in the navigation's order, each with a link
and that dashboard's headline numbers:

- Review Tracking: open PRs, needs first review, waiting on reviewer, median age, picked by key
  from the same headline cards (`summary`).
- Backport Tracking: not backported yet (`overview.unfinished`), suggested, open sweep PRs, from
  `backports` in `data.json`. A note under the panel says what was not read.
- Author View: authors with open PRs (the length of `authors`) and PRs waiting on author
  (`summary.stages.author`).

## Adding a page

A page today is a template in `pages/`, an entry in `SITE_PAGES` (or, like Backport Tracking, its own
generator that calls `write_page()`), an entry in `PAGES` in `shared.js` for the navigation, and a
panel on Home if it has headline numbers.

## Where things are

Python names are in `generator/generate.py` unless marked `backports.py`. Page names are in
`pages/shared.js` unless a template is named. Tests are `file.Class` under `tests/`.
`test_site.WhereThingsAreTest` checks that every name in this table exists.
`tests/test_output_golden.py` compares the whole data of both generators with `tests/fixtures/`.

| Rule | Python | Page | Tests |
|---|---|---|---|
| Current or stale approval | `approval_state()`, `commits_read()`, `PR_FIELDS` | `staleNote`, `revLabel`, `revClass`, `stageCell`; `reviewStatus` (`reviewers.html`) | `test_review_rules.TurnTest`, `test_review_pages.ReviewerQueueTest` |
| Turn | `STAGES` (rule order), `turn()`, `shape()`, `feedback_times()`, `AUTHOR_TURN_FIELDS` | `STAGE_CLASS`, `STAGE_TIP`, `TURN_CARD_LABEL`; legends of `reviewers.html` and `authors.html` | `test_review_rules.TurnTest`, `test_vocabulary.VocabularyTest`, `test_aggregates.AuthorsTest` |
| Approval tags | `APPROVAL_TAGS`, `POOL_TAG`, `approval_state()` | `TAG_ORDER`, `TAG_LABEL`, `TAG_WHO` | `test_review_rules.TurnTest`, `test_vocabulary.VocabularyTest` |
| Auto or manual, pool | `auto_assignments()`, `FP_RE`, `MT_RE`, `TRUSTED_ASSOCIATIONS`, `reviewer_pool()`, `fetch_pools()`, `parse_pools()` | `POOL_TITLE` (`reviewers.html`) | `test_review_rules.ReviewerRowTest`, `test_pools.PoolsTest` |
| Bots | `is_bot()`, `BOT_STEMS` | | `test_review_rules.ReviewerRowTest` |
| Idle and its ranges | `human_activity()`, `IDLE_BUCKETS`, `idle_ranges()` | `IDLE` (`reviewers.html`) | `test_review_rules.ActivityTest`, `test_aggregates.SummaryTest`, `test_vocabulary.VocabularyTest` |
| Whose move (`data.json` only) | `whose_move()`, `activity_since_review()` | | `test_review_rules.WhoseMoveTest` |
| The star | `new_author_activity()`, `author_answers()` | `starCell` (`reviewers.html`) | `test_review_rules.StarTest`, `test_review_pages.ReviewerQueueTest` |
| CI states | `check_state()`, `FAILED_RUN_STATES`, `FAILED_CONTEXT_STATES` | `CHECKS`, `checksCell` | `test_review_rules.ChecksTest` |
| PR and reviewer row fields | `shape()`, `reviewer_rows()`, `PERSON_ROW_FIELDS` | | `test_aggregates.PeopleTest`, `test_output_golden` |
| Columns of All open PRs | | `prCells`; `render()` (`reviewers.html`) | `test_page_tables.TableShapeTest` |
| Headline cards, Home's numbers | `summarize()` | `cards`, `CARDS_NOTE`; `rev` (`main.html`) | `test_review_pages.HomeTest`, `test_review_pages.StatusColumnTest` |
| Data each page embeds | `SITE_PAGES` | | `test_site.SiteTest` |
| Board status names | `MARKED_LABEL`, `DONE_LABEL` (`backports.py`) | `BOARD_MARKED`, `BOARD_DONE` (`backports.html`); `BP_UNFINISHED` | `test_vocabulary.VocabularyTest`, `test_backport_parsing.BoardFormatTest` |
| Release boards | `BOARDS` (`backports.py`) | | `test_backport_build.ReleaseBoardsTest` |
| Tracked pairs | `tracked_pairs()` (`backports.py`) | | `test_backport_states.TrackedPairsTest` |
| State of a pair | `pair_state()` (rule order), `STATES` (display order) (`backports.py`) | `STATE` (`backports.html`) | `test_backport_states.StatesTest`, `test_vocabulary.VocabularyTest` |

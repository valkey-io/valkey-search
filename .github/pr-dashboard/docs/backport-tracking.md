# Backport Tracking

This note describes how Backport Tracking (`backports/`) works today and why. Rules shared with other
pages are in the [overview](overview.md#shared-rules).

## Purpose

Per release branch of valkey-io/valkey-search, the page shows which merged PRs the backport bot
suggested or a maintainer marked for backport, how far each has got, and what was backported recently.
`generator/backports.py` writes it to `backports/index.html` and `backports/data.json`.

## How backporting works

The page shows these four steps at the top, with the state pills of each step, and the full text in a
collapsed "Details and exceptions" block. The process belongs to
[valkey-ci-agent](https://github.com/valkey-io/valkey-ci-agent) and this repository's `BACKPORTING.md`;
the page's text was last checked against them on the date in `PROCESS_CHECKED`.

1. After a PR merges into main, the bot (`valkeyrie-ops`) may comment on it with
   the release branches it thinks the fix applies to.
2. A maintainer adds the PR to that release's project board with Status "To be backported".
   That status is the only thing the automated sweep acts on.
3. The bot cherry-picks marked PRs and opens or updates one "[backport] Backport sweep for <release>" PR
   into the release branch. Its body lists what was Applied, Skipped or Needs attention.
   A maintainer reviews and merges it.
4. Once the PR's commits are on the release branch, a bot job sets its board status to "Done",
   usually within the hour.

A PR's **board status** is the value of the Status field of the release's project board. The release
boards are `BOARDS` (1.0 = project 36, 1.1 = 34, 1.2 = 58, 1.3 = 69), taken from valkey-ci-agent's
`repos.yml`.

## Data

`fetch_raw()` reads, then `build()` turns the answers into the page data in a fixed order of steps
(`read_sweeps`, `read_reverts`, `read_suggestions`, `read_boards`, `classify`, `source_rows`,
`open_sweep_rows`, `recently_backported`, `per_release`).

- **Eligibility comments**: a search for PRs merged into the default branch in the last 120 days
  (`WINDOW_DAYS`), as the bot itself finds PRs, plus every older PR a board or a sweep tracks. A comment
  counts only when the bot wrote it (`is_bot_author()`) and it starts with `ELIGIBILITY_MARKER`.
- **Sweep PRs**: a title search, kept when the head is `agent/backport/sweep/<base>`, the author is the bot
  (`is_bot_author()`) and the title starts with `SWEEP_TITLE` (`release_of()`). `parse_sweep_body()` reads
  the three tables of the body.
- **Reverts**: merged PRs from `revert-<N>-agent/backport/sweep/<base>` where N is a sweep into that base.
- **Project boards** (optional): every item of each board that is a PR of `TARGET_REPO`, with its board
  status and when it was last set.
- **Open sweep PRs**: read with Review Tracking's `PR_FIELDS` and shaped by `shape()`, so their Status
  cell follows the same rules.

### Project boards

The boards are organisation projects, which the workflow's `GITHUB_TOKEN` cannot read, so they need
`PROJECT_TOKEN`. When it is missing or empty, or a board read is refused, the run logs a warning and
still publishes. The page then says at the top that it shows only the bot's comments and the sweep PRs:
no pair is called waiting or backported, and the release summaries drop those lines. Any other read
failure fails the run.

## Rules

- **Tracked pairs** (`tracked_pairs()`): one row per (source PR, release) pair that the bot's comment
  names, that has board status "To be backported", or that a sweep body lists. Board status Done alone
  adds no row, because the boards also hold PRs that were simply part of the release
  (`doneOutOfScope` counts them). A PR merged into a sweep branch is a fix to that sweep: it is listed
  apart and counted nowhere.
- **State of a pair** (`pair_state()`), the first rule that applies:
  1. **backported**: the board status is Done.
  2. **in open sweep**: under Applied in the release's open sweep.
  3. **sweep merged**: under Applied in a merged sweep that was not reverted; **reverted** when every
     such sweep was reverted.
  4. **needs attention** / **skipped**: under that table in the open sweep.
  5. **waiting**: board status "To be backported" and no sweep has it; **source not merged** when the
     source PR is open or closed unmerged.
  6. **not marked** (`other-status`): on the board with any other board status.
  7. **sweep closed**: under Applied only in a sweep closed without merging.
  8. **needs attention** / **skipped** from a merged or closed sweep.
  9. **suggested**: only the bot's comment names this release.

  Without the boards, rules 1, 5 and 6 cannot apply. `STATES` holds the display order.
- **Format checks**: the bot's formats may change, so these log a warning and show a note at the top
  instead of losing rows silently. A board fails `board_problem()` when it has no single-select "Status"
  field, lacks the "To be backported" or "Done" option, has only empty statuses, or has no PR with
  either value; that board is then not used. A sweep body with an unknown heading or rows that do not
  parse, a bot comment with the marker but an unexpected sentence (or the phrase without the marker),
  and a merged-PR search over `SEARCH_CAP` results are also reported.

## Page

- **How backporting works**: the four steps above (`#how`).
- **All releases**: one row per source PR with a pair not backported yet, one column per release.
- **Per release**, newest first: a summary of the pairs in each state and a table of the pairs not
  backported yet. These tables together hold the pairs counted in `overview.unfinished`, the number Home
  shows.
- **Open sweep PRs**: Review Tracking's PR columns without Author, plus Release and Source PRs (the
  counts of the sweep body's tables).
- **Recently backported**: pairs set to Done in the last 30 days (`RECENT_DAYS`), and Done pairs whose
  only sweeps were closed unmerged; the newest 20 (`RECENT_SHOWN`) show, the rest behind one button.
- One text filter and one state filter apply to All releases and the per-release tables. Open sweep PRs
  and Recently backported are not filtered.

## data.json

`build()` writes the page data and `main()` adds `apiCalls`. The main keys:

| Key | What |
|---|---|
| `generatedAtIso`, `windowDays`, `windowFrom`, `defaultBranch` | the run |
| `overview` | what Home shows: `pairs`, `unfinished`, `suggested`, `anyBoardRead`, `boardsRead`, `unreadBoards`, `releases`, `openSweeps` |
| `boardsRead`, `boardError`, `boardProblems` | whether the boards were read and used |
| `sweepWarnings`, `eligibilityWarnings` | format check notes |
| `perRelease.<release>` | the release summary, with `states` counts by state key |
| `rows` | one per tracked pair, with `state`, `boardStatus` and the sweep that lists it |
| `sweepFixes`, `openSweeps`, `recent`, `sweeps`, `reverts` | the other tables |
| `poolsMissing` | true when an open sweep's rows were shaped without the reviewer pools file (it could not be read) |

`backports.py --raw <file>` also writes the answers `fetch_raw()` read (the searches, the boards and the comments).
The source PRs, open sweep PRs and pools file that `build()` reads afterwards are not in it.

## Known limits

- The release branches are not read, so a board status set to Done by hand counts as backported, and a
  PR that no comment, board or sweep names is not seen.
- The `backport` label is not read; the bot does not act on it.
- A source PR with more than 100 comments may hide an older bot comment; the page notes it.
- The "Valkey-search 2.0" board (project 105) is not in `repos.yml` and is not read.

# PR dashboards

Three dashboards about the pull requests of
[valkey-io/valkey-search](https://github.com/valkey-io/valkey-search), published as one static
GitHub Pages site. A scheduled workflow reads GitHub's data, writes HTML pages plus `data.json`, and
deploys them.

- **Review Tracking**: every open PR with its age, author, reviewers, checks and whose turn it is,
  plus each reviewer's queue and top-level statistics.
- **Backport Tracking**: per release branch, which merged PRs are suggested or marked for backport
  and how far each has got.
- **Author View**: each author's open PRs and how their reviews are going.

A **Home** page says in a few lines what Valkey Search is, with a link to its documentation on
valkey.io; under it, a Dev portal section links the three dashboards with each one's headline
numbers.

## Folders

- `generator/`: the two Python generators, `generate.py` (Home, Review Tracking, Author View) and
  `backports.py` (Backport Tracking). Python 3.9 or later, standard library only.
- `pages/`: the HTML templates and the CSS and JavaScript every page shares.
- `tests/`: `unittest` tests. The tests that run page JavaScript need `node`; without it they are
  skipped locally and fail on GitHub Actions. `.github/workflows/pr-dashboard-tests.yml` runs them on every
  pull request that changes `.github/pr-dashboard/` or either dashboard workflow.
- `docs/`: design notes.

The workflow is `.github/workflows/pr-review-dashboard.yml`.

## Run locally

From the repository root, with the [GitHub CLI](https://cli.github.com/) signed in:

```sh
python3 -m unittest discover -s .github/pr-dashboard/tests
GITHUB_TOKEN=$(gh auth token) python3 .github/pr-dashboard/generator/backports.py --out _site
GITHUB_TOKEN=$(gh auth token) python3 .github/pr-dashboard/generator/generate.py --out _site
python3 -m http.server 8000 --bind 127.0.0.1 --directory _site
```

Then open <http://127.0.0.1:8000/>. Opening `_site/index.html` straight from the folder works too.

`backports.py` runs first because `generate.py` reads `_site/backports/data.json` to put
Backport Tracking's numbers on Home. Run alone, `generate.py` still writes its pages and Home says
those numbers were not available.

Environment:

- `GITHUB_TOKEN` (required): read access to public data is enough.
- `TARGET_REPO` (optional, default `valkey-io/valkey-search`): the repository to read.
- `PROJECT_TOKEN` (optional, `backports.py` only): a token that can read the release project boards.
  Add `PROJECT_TOKEN=$(gh auth token)` if your token has `read:project`.

## Deployment

The workflow runs at minutes 7, 27 and 47 of every hour and on manual dispatch. It runs the tests;
then `backports.py` and `generate.py` write `_site`, in that order, and the workflow deploys `_site`
with `actions/upload-pages-artifact` and `actions/deploy-pages`. A failed run deploys nothing, so the last
good site stays up. The build job has a repository guard (`if:` in the workflow), so in a fork with
Actions enabled it is skipped.

One-time setup by a repository admin:

1. Set **Settings > Pages > Build and deployment > Source** to **GitHub Actions**.
2. Optionally, add the repository secret `PROJECT_READER` with a token that can read the valkey-io
   organisation's project boards, such as a classic personal access token with the `read:project`
   scope. The workflow's own `GITHUB_TOKEN` cannot read organisation projects. The workflow passes the
   secret on as it is, so a GitHub App is not enough by itself: its installation tokens expire after
   an hour, and the workflow has no step that mints one per run. Without the secret, Backport Tracking
   still publishes without the board data ([Project boards](docs/backport-tracking.md#project-boards)).
3. Run the workflow once from **Actions > PR Review Dashboard > Run workflow**.

GitHub runs scheduled workflows only from the default branch.

## Design notes

- [Overview](docs/overview.md): how a run turns GitHub data into the site, the rules the pages share,
  and where each rule lives in the code.
- [Review Tracking](docs/review-tracking.md)
- [Backport Tracking](docs/backport-tracking.md)
- [Author View](docs/author-view.md)

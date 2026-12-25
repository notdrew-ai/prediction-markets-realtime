# 0030. What a run printed is kept in the repo

- **Status:** accepted
- **Date:** 2026-12-25

## Context
Every number in the README and in these records links to the run it came from. Two things
were wrong with that:

- **The links would die.** GitHub deletes the logs of a public repo's runs after 90 days, and
  [since October 2026](https://github.blog/changelog/2026-08-27-actions-retention-will-cover-checks-workflow-runs-and-statuses)
  the runs themselves too. 90 days is also the most a public repo can set. From 2027-03-17 on,
  one link after another would have led nowhere.
- **Not everyone could read them.** GitHub shows a run's page to anyone, but its log only to
  people who are signed in. The numbers are in the log.

## Decision
- **Each linked run has a page here,** `measurements/runs/<run id>.md`: what ran, when, on which
  commit, how it ended, and what its steps printed. [One list](../../measurements/runs/README.md)
  has them all.
- **The docs link to the page, and the page to the run on GitHub,** for as long as there is one.
- **`scripts/keep_runs.py` writes the pages** from GitHub's API. It leaves out the steps that
  only set up the runner, and the progress of downloads and image builds, and it folds long JSON
  over several lines. Everything else is as the run printed it.
- **A test holds the docs to it:** it fails if a linked run has no page, or if a document links
  to a run on GitHub directly.

## Alternatives
- **A release with every log in it,** one zip per run: complete, but nobody unpacks a zip to check
  one number. It would also take a workflow that may write to the repo.
- **The whole logs in Git:** 3.9 MB for the 57 runs linked today. Without the setup and the
  progress it's 0.8 MB, and the numbers aren't buried.
- **Only the numbers,** as the summaries in `measurements/` do: they stay, but they don't show
  what else the run said.

## Consequences
- A pull request that links to a new run saves its page too, once the run is over:
  `uv run python scripts/keep_runs.py` keeps every linked run that has none yet.
- While a run still exists, anyone who's signed in can compare its page with it. After that the
  page is a copy that I made, and nothing outside this repo vouches for it.

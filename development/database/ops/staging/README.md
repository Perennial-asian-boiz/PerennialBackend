# Staging pipeline scripts

The scripts that run the staging pipeline from a Mac. They live outside the repo, in
`~/perennial-staging/`, and this folder holds copies so the team can read and reuse them.
Copy a changed script back to `~/perennial-staging/` to put it in use.

| File | What it does |
|---|---|
| `publish.sh` | The weekly publish (`run-pipeline`, then the score jobs), or only the score jobs (`--jobs`), and posts both results to Discord. |
| `scheduled-run.sh` | Started by launchd. `daily` runs `publish.sh --jobs`; `weekly` runs `publish.sh`, then the company summaries. Skips a run outside 18:00 to 21:00 or while another run is going. |
| `com.perennial.staging.daily.plist` | launchd job: weekdays at 18:00 Mac time. |
| `com.perennial.staging.weekly.plist` | launchd job: Sundays at 18:00 Mac time. |

## The score jobs

Prices, fundamentals and sentiment run on their own, so one failing doesn't stop the others.
Fair values needs that run's fundamentals. Scores needs that run's fundamentals and sentiment.
This is the same rule as the repo's `--job daily` (`DAILY_STEPS` in `src/pipeline/scheduler.py`).
Sentiment runs in a Docker container, so Docker Desktop must be running.

## Setup

- Secrets stay out of the repo. The scripts read them from `~/perennial-staging/*.env`
  (`pipeline.env`, `ops.env`, `migrator-ops.env`, `discord.env`; each `chmod 600`).
  Never commit those files.
- `CHECKOUT` in `publish.sh` names the deployed backend checkout under `~/perennial-staging/`.
- In the plists, replace `/Users/YOU` with your home folder, copy them to
  `~/Library/LaunchAgents/`, and load each one with `launchctl load <plist>`.
- The Mac has to be awake at 18:00. A missed run is not made up later.

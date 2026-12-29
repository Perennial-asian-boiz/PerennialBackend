#!/bin/bash
# Scheduled staging runs, started by launchd (added 2026-11-30).
#
#   scheduled-run.sh daily    score refresh: prices -> fundamentals -> fair_values -> sentiment -> scores
#                             (publish.sh --jobs). Weekdays, 6:00 pm Mac time.
#   scheduled-run.sh weekly   new watchlist publication, then the same jobs (publish.sh),
#                             then company descriptions. Sundays, 6:00 pm Mac time.
#
# launchd jobs: ~/Library/LaunchAgents/com.perennial.staging.{daily,weekly}.plist
# Output:       ~/perennial-staging/logs/scheduled-<mode>-<UTC time>.out
#
# Guards, so a run never starts at a bad moment:
#   * not before FIRST_DAY;
#   * only within LATE_HOURS of the scheduled hour. launchd fires a missed job when the Mac
#     wakes, and a refresh that starts the next morning would run during working hours;
#   * never while another publish.sh or the sentiment container is running.
# A skipped run only means the site keeps the previous data.
#
# SCHEDULED_DRY_RUN=1 checks the guards and tools, prints the plan, and runs nothing.

set -uo pipefail
export PATH="/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"

STAGING="$HOME/perennial-staging"
MODE="${1:-}"
FIRST_DAY=20261201
START_HOUR=18
LATE_HOURS=3

case "$MODE" in daily|weekly) ;; *) echo "usage: $0 daily|weekly" >&2; exit 2 ;; esac

mkdir -p "$STAGING/logs"
OUT="$STAGING/logs/scheduled-$MODE-$(date -u +%Y%m%dT%H%MZ).out"
exec >>"$OUT" 2>&1
echo "scheduled $MODE run, $(date '+%a %F %H:%M %Z')"

skip() { echo "skipped: $1"; exit 0; }

dry="${SCHEDULED_DRY_RUN:-}"
if [[ -z "$dry" ]]; then
    [[ "$(date +%Y%m%d)" -ge "$FIRST_DAY" ]] || skip "before the first scheduled day ($FIRST_DAY)"
    hour=$((10#$(date +%H)))
    (( hour >= START_HOUR && hour < START_HOUR + LATE_HOURS )) \
        || skip "outside the start window (${START_HOUR}:00 to $((START_HOUR + LATE_HOURS)):00); a missed run is not made up"
fi
pgrep -f "$STAGING/publish.sh" >/dev/null || pgrep -f 'publish\.sh' >/dev/null && skip "another publish.sh is running"
docker info >/dev/null 2>&1 || { echo "Docker is not running; the sentiment step will fail and report it"; }
[[ -n "$(docker ps --filter name=perennial-sentiment -q 2>/dev/null)" ]] && skip "the sentiment container is already running"

CHECKOUT=$(sed -n 's/^CHECKOUT="${CHECKOUT:-$STAGING\/\(.*\)}"$/\1/p' "$STAGING/publish.sh")
echo "checkout: ${CHECKOUT:-unknown}"

if [[ -n "$dry" ]]; then
    for tool in docker python3 curl caffeinate /opt/homebrew/opt/postgresql@17/bin/psql; do
        command -v "$tool" >/dev/null && echo "found $tool" || echo "MISSING $tool"
    done
    [[ -x "$STAGING/$CHECKOUT/.venv/bin/python" ]] && echo "found the checkout's python" || echo "MISSING the checkout's python"
    echo "dry run: would run publish.sh $([[ $MODE == daily ]] && echo --jobs)$([[ $MODE == weekly ]] && echo ' then the summaries job')"
    exit 0
fi

if [[ "$MODE" == daily ]]; then
    "$STAGING/publish.sh" --jobs
    rc=$?
else
    "$STAGING/publish.sh"
    rc=$?
    # Company descriptions change only with new annual reports. Run them even if the
    # publish failed: they don't depend on it.
    (set -a; . "$STAGING/pipeline.env"; set +a
     cd "$STAGING/$CHECKOUT/development/backend" && ../../.venv/bin/python -m src.ingestion.cli summaries)
    echo "summaries exit=$?"
fi
echo "exit=$rc, $(date '+%F %H:%M %Z')"
exit "$rc"

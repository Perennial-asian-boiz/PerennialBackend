#!/bin/bash
# Run a staging publish, refresh the scores, and post to two Discord channels:
# the watchlist message to the publications webhook, the scores message to the scores webhook.
#
#   ~/perennial-staging/publish.sh           run-pipeline and seed_identity, post the publication,
#                                            then the jobs (prices -> fundamentals -> fair_values -> sentiment -> scores),
#                                            then post the scores
#   ~/perennial-staging/publish.sh --jobs    only the score jobs, on the current publication, then post the scores
#   ~/perennial-staging/publish.sh --last    post the current publication and scores to their channels (no run)
#   ~/perennial-staging/publish.sh --test    post a test message to each channel (no run, no database)
#
# Needs ~/perennial-staging/discord.env (chmod 600) with
#   DISCORD_WEBHOOK_URL='https://discord.com/api/webhooks/<redacted>'          (publications)
#   DISCORD_SCORES_WEBHOOK_URL='https://discord.com/api/webhooks/<redacted>'   (scores)
# Without DISCORD_SCORES_WEBHOOK_URL the scores go to the publications channel.
# The URLs are never printed. CHECKOUT picks the deployed checkout (default deploy-0019).
# The jobs run in order; a failed job holds back only the jobs that read its output; sentiment runs in the scorer container
# (staging-0019-runbook.md step 10 must have been done once). Full runs keep the Mac awake.

set -uo pipefail

STAGING="$HOME/perennial-staging"
CHECKOUT="${CHECKOUT:-$STAGING/deploy-0033-140}"
PSQL=/opt/homebrew/opt/postgresql@17/bin/psql

post() {  # $1 = publications or scores, $2 = the message
    local code
    code=$(
        set -a; . "$STAGING/discord.env"; set +a
        url=$DISCORD_WEBHOOK_URL
        if [[ "$1" == scores ]]; then
            url=${DISCORD_SCORES_WEBHOOK_URL:-}
            [[ -n "$url" ]] || { echo "no DISCORD_SCORES_WEBHOOK_URL; scores go to the publications channel" >&2
                                 url=$DISCORD_WEBHOOK_URL; }
        fi
        python3 -c 'import json, sys; print(json.dumps({"content": sys.argv[1], "allowed_mentions": {"parse": []}}))' "$2" |
            curl -sS -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' \
                -X POST --data-binary @- "$url"
    )
    if [[ "$code" == 2* ]]; then
        echo "posted to Discord $1 ($code)"
    else
        echo "Discord $1 post failed (HTTP $code)" >&2
        return 1
    fi
}

as_pg() {
    (set -a; . "$STAGING/ops.env"; set +a; "$PSQL" "$OPS_DATABASE_URL" -X -At -F '|' "$@")
}

summary() {  # $1 = publication id (digits only)
    local row id version created buckets degraded current
    row=$(as_pg -c "
        SELECT p.id,
               p.ranking_version,
               to_char(p.created_at AT TIME ZONE 'America/Los_Angeles', 'Mon DD, HH24:MI'),
               (SELECT string_agg(replace(k, '_', ' ') || ' ' || jsonb_array_length(v), ' · ' ORDER BY k)
                  FROM jsonb_each(p.output) AS e(k, v)
                 WHERE jsonb_typeof(v) = 'array' AND k <> 'errors'),
               EXISTS (SELECT 1 FROM perennial.publication_events ev
                        WHERE ev.publication_id = p.id AND ev.kind = 'degraded'),
               EXISTS (SELECT 1 FROM perennial.current_publication c WHERE c.publication_id = p.id)
          FROM perennial.publications p
         WHERE p.id = $1") || return 1
    [[ -n "$row" ]] || { echo "publication $1 not found" >&2; return 1; }
    IFS='|' read -r id version created buckets degraded current <<<"$row"
    local status="all sources fresh"
    [[ "$degraded" == t ]] && status="⚠️ degraded (a source fell back to an older batch)"
    local live="live"
    [[ "$current" == t ]] || live="NOT live"
    printf '📈 **Watchlist update** · publication %s (%s), %s\n%s PT · %s\n%s' \
        "$id" "$version" "$live" "$created" "$buckets" "$status"
}

current_publication() {
    local id
    id=$(as_pg -c "SELECT publication_id FROM perennial.current_publication ORDER BY promoted_at DESC LIMIT 1") || return 1
    [[ "$id" =~ ^[0-9]+$ ]] || { echo "no current publication" >&2; return 1; }
    echo "$id"
}

scores_line() {  # $1 = publication id the scores should be judged on
    local row batch ok rec unav other
    row=$(as_pg -c "
        SELECT cs.batch_id,
               count(*) FILTER (WHERE c.status = 'ok'),
               count(*) FILTER (WHERE c.recommended),
               count(*) FILTER (WHERE c.status = 'unavailable'),
               count(*) FILTER (WHERE c.watchlist_publication_id IS DISTINCT FROM $1)
          FROM perennial.current_scores cs
          JOIN perennial.company_scores c ON c.batch_id = cs.batch_id
         WHERE cs.channel = 'production'
         GROUP BY cs.batch_id") || return 1
    [[ -n "$row" ]] || { echo "🧮 scores: none served yet"; return 0; }
    IFS='|' read -r batch ok rec unav other <<<"$row"
    local line="🧮 scores: ${ok} scored · ${rec} recommended · ${unav} unavailable (batch ${batch})"
    [[ "$other" -gt 0 ]] && line+=" · ⚠️ ${other} judged on another publication"
    echo "$line"
}

# ── the score jobs ───────────────────────────────────────

STEP_TIMES=()
FAILED_STEP=""

step() {  # $1 = name, then the command
    local name=$1 t0 rc
    shift
    t0=$(date +%s)
    echo "== $name ($(date -u +%H:%MZ))" | tee -a "$LOG"
    "$@" 2>&1 | tee -a "$LOG"
    rc=${PIPESTATUS[0]}
    STEP_TIMES+=("$name $(( ($(date +%s) - t0 + 59) / 60 ))m")
    return "$rc"
}

job_native() {  # fundamentals or scores, with the checkout's private venv
    (set -a; . "$STAGING/pipeline.env"; set +a
     cd "$CHECKOUT/development/backend" && ../../.venv/bin/python -m src.pipeline.scheduler --once --job "$1")
}

job_sentiment() {  # in the scorer container; the fixed name refuses a second run at the same time
    # The social collectors write next to themselves (mastodon_servers.json, logs), and the
    # checkout is mounted read-only: give them a writable copy of sentiment/ that keeps those
    # files between runs (no --delete). Added 2026-11-21 for Mastodon collection.
    local social="$STAGING/social-work/sentiment"
    mkdir -p "$social" && rsync -a --exclude __pycache__ "$CHECKOUT/development/backend/sentiment/" "$social/" || return 1
    docker run --rm --name perennial-sentiment --platform linux/arm64 \
        -v perennial-scorer-venv:/venv -v perennial-hf:/hf -e HF_HOME=/hf -e HF_HUB_OFFLINE=1 \
        -v "$CHECKOUT":/repo:ro -v "$STAGING":"$STAGING":ro \
        -v "$social":/repo/development/backend/sentiment -w /repo/development/backend python:3.12-slim \
        sh -c 'set -a; . "$0"; set +a; exec /venv/bin/python -B -m src.pipeline.scheduler --once --job sentiment' \
        "$STAGING/pipeline.env"
}

sentiment_ready() {
    docker info >/dev/null 2>&1 || { echo "Docker isn't running"; return 1; }
    docker volume inspect perennial-scorer-venv perennial-hf >/dev/null 2>&1 \
        || { echo "scorer volumes missing (staging-0019-runbook.md step 10)"; return 1; }
    [[ -z "$(docker ps -q --filter name=perennial-sentiment)" ]] \
        || { echo "a sentiment run is already going"; return 1; }
}

run_jobs() {  # in order; a failed step holds back only the steps that read what it stores
    # prices, fundamentals and sentiment need nothing from each other, so each runs whatever
    # happened to the others. fair_values reads the fundamentals; scores reads the
    # fundamentals and the sentiment (with its events). Same rule as the repo's
    # `--job daily` (scheduler.DAILY_STEPS). Changed 2026-12-09 from "stop at the first failure".
    local why fund=0 sent=0
    # S3-01 price snapshots (added 2026-11-27). Never fatal: the job exits 1 with no run
    # while the NYSE session is open, and nothing below depends on it.
    step prices job_native prices \
        || echo "prices: no new snapshot (market open, or the job failed); the site keeps the previous closes" | tee -a "$LOG"
    if step fundamentals job_native fundamentals; then
        fund=1
        # Fair value ranges from the fundamentals just stored (added 2026-12-08, migration 0032).
        # Never fatal: the scores don't depend on it, and the site keeps the previous ranges.
        step fair_values job_native fair_values \
            || echo "fair_values: the job failed; the site keeps the previous fair value ranges" | tee -a "$LOG"
    else
        FAILED_STEP=fundamentals
        echo "fundamentals failed: fair_values and scores are skipped; sentiment still runs" | tee -a "$LOG"
    fi
    if why=$(sentiment_ready); then
        if step sentiment job_sentiment; then sent=1; else FAILED_STEP="${FAILED_STEP:+$FAILED_STEP and }sentiment"; fi
    else
        FAILED_STEP="${FAILED_STEP:+$FAILED_STEP and }sentiment ($why)"
        echo "$why" | tee -a "$LOG"
    fi
    if (( fund && sent )); then
        step scores job_native scores || { FAILED_STEP=scores; return 1; }
        return 0
    fi
    echo "scores skipped: it needs this run's fundamentals and sentiment" | tee -a "$LOG"
    return 1
}

jobs_report() {  # $1 = run_jobs exit code, $2 = publication id
    if [[ "$1" -eq 0 ]]; then
        scores_line "$2" || echo "🧮 scores refreshed (summary query failed; see $LOG)"
        echo "steps: ${STEP_TIMES[*]}"
    else
        echo "⚠️ Score refresh failed at **${FAILED_STEP}**. The site keeps the previous scores; steps that don't depend on it still ran (${STEP_TIMES[*]}). Rerun with \`publish.sh --jobs\`; see $LOG"
    fi
}

# ── modes ────────────────────────────────────────────────

case "${1:-}" in
    --test)
        trc=0
        post publications "🧪 Test from publish.sh: the publications webhook works." || trc=1
        post scores "🧪 Test from publish.sh: the scores webhook works." || trc=1
        exit $trc
        ;;
    --last)
        id=$(current_publication) || exit 1
        msg=$(summary "$id") || exit 1
        smsg="🧮 **Scores** · publication $id"$'\n'"$(scores_line "$id")"
        echo "$msg"; echo "$smsg"
        lrc=0
        post publications "$msg" || lrc=1
        post scores "$smsg" || lrc=1
        exit $lrc
        ;;
    ""|--jobs) ;;
    *) echo "usage: $0 [--jobs | --last | --test]" >&2; exit 2 ;;
esac

# Long runs: keep the Mac from idle-sleeping (closing the lid still sleeps it).
if [[ -z "${PUBLISH_AWAKE:-}" ]] && command -v caffeinate >/dev/null; then
    PUBLISH_AWAKE=1 exec caffeinate -i /bin/bash "$0" "$@"
fi

mkdir -p "$STAGING/logs"
LOG="$STAGING/logs/publish-$(date -u +%Y%m%dT%H%MZ).log"
start=$(date +%s)
echo "checkout: $CHECKOUT ($(git -C "$CHECKOUT" log --oneline -1 2>/dev/null))" | tee -a "$LOG"

if [[ "${1:-}" == --jobs ]]; then
    id=$(current_publication) || exit 1
    run_jobs; jrc=$?
    mins=$(( ($(date +%s) - start) / 60 ))
    msg="🧮 **Scores refresh** · publication $id"$'\n'"$(jobs_report "$jrc" "$id")"$'\n'"took ${mins} min"
    echo; echo "$msg"
    post scores "$msg"
    exit "$jrc"
fi

(
    set -a; . "$STAGING/pipeline.env"; set +a
    cd "$CHECKOUT/development/backend" && ../../.venv/bin/python -m src.ingestion.cli run-pipeline
) 2>&1 | tee -a "$LOG"
rc=${PIPESTATUS[0]}

id=$(grep -o '"publication_id": [0-9][0-9]*' "$LOG" | tail -1 | grep -o '[0-9]*$')
if [[ $rc -eq 0 && -n "$id" ]]; then
    # The identity seeds rerun after every publish (checklist 2.6a), as the migrator.
    (set -a; . "$STAGING/migrator-ops.env"; set +a
     cd "$CHECKOUT" && .venv/bin/python development/database/ops/seed_identity.py) 2>&1 | tee -a "$LOG"
    msg=$(summary "$id") || msg="📈 **Watchlist update** · publication $id published (summary query failed; see $LOG)"
    msg+=$'\n'"took $(( ($(date +%s) - start) / 60 )) min"
    # The watchlist message goes out now; the scores message follows the jobs.
    echo; echo "$msg"
    post publications "$msg"
    # The score jobs come only after the publish, so their universe is the new publication.
    jstart=$(date +%s)
    run_jobs; jrc=$?
    smsg="🧮 **Scores refresh** · publication $id"$'\n'"$(jobs_report "$jrc" "$id")"
    smsg+=$'\n'"took $(( ($(date +%s) - jstart) / 60 )) min"
    [[ $jrc -eq 0 ]] || rc=1
    echo; echo "$smsg"
    post scores "$smsg"
else
    # Only codes and messages, as the pipeline logs them; never URLs or keys.
    mins=$(( ($(date +%s) - start) / 60 ))
    reason=$(grep -o '"message": "[^"]*\(failed\|error\)[^"]*"' "$LOG" | tail -2 | sed 's/"message": //; s/"//g' | tr '\n' ' ')
    msg="❌ **Publish failed** after ${mins} min (exit $rc). The previous publication and scores stay live."
    [[ -n "$reason" ]] && msg+=$'\n'"$reason"
    echo; echo "$msg"
    post publications "$msg"
    post scores "🧮 **Scores refresh** skipped: the publish failed, so the previous scores stay live."
fi
exit $rc

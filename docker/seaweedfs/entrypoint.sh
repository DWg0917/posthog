#!/bin/sh
set -eu

weed_bin="${WEED_BIN:-/usr/bin/weed}"
weed_master="${POSTHOG_WEED_MASTER:-${WEED_MASTER:-127.0.0.1:9333}}"
# Viper treats WEED_MASTER as an override for all master.* settings, including volume growth.
unset WEED_MASTER
ready_file="${SEAWEEDFS_READY_FILE:-/tmp/posthog-seaweedfs-ready}"

replication="${POSTHOG_WEED_REPLICATION:-001}"
case "$replication" in
    000|001) ;;
    *) echo "Expected SeaweedFS replication 000 or 001." >&2; exit 1 ;;
esac

configure_s3() {
    printf 's3.configure -access_key=%s -secret_key=%s -user=posthog -actions=Admin -apply\ns3.configure -access_key=%s -secret_key=%s -user=session-replay -actions=Read:posthog,Write:posthog,List:posthog -apply\ns3.configure -access_key=%s -secret_key=%s -user=cymbal -actions=Read:posthog-files/symbolsets*,Write:posthog-files/symbolsets*,List:posthog-files -apply\ns3.configure -access_key=%s -secret_key=%s -user=batch-stage -actions=Read:posthog-stage,Write:posthog-stage,List:posthog-stage -apply\ns3.bucket.create -name posthog-stage\ns3.bucket.create -name posthog-files\ns3.bucket.create -name posthog\ns3.bucket.create -name ai-blobs\n' \
        "$OBJECT_STORAGE_ACCESS_KEY_ID" "$OBJECT_STORAGE_SECRET_ACCESS_KEY" \
        "$SESSION_REPLAY_ACCESS_KEY_ID" "$SESSION_REPLAY_SECRET_ACCESS_KEY" \
        "$CYMBAL_ACCESS_KEY_ID" "$CYMBAL_SECRET_ACCESS_KEY" \
        "$BATCH_EXPORT_STAGE_ACCESS_KEY_ID" "$BATCH_EXPORT_STAGE_SECRET_ACCESS_KEY" \
        | "$weed_bin" shell -master="$weed_master" >/dev/null 2>&1 || true
    if [ -n "$cohort_rule" ]; then
        printf 's3.configure -access_key=%s -secret_key=%s -user=cohort-checkpoints -actions=Read:posthog-cohorts,Write:posthog-cohorts,List:posthog-cohorts -apply\ns3.bucket.create -name posthog-cohorts\n' \
            "$COHORT_CHECKPOINT_ACCESS_KEY_ID" "$COHORT_CHECKPOINT_SECRET_ACCESS_KEY" \
            | "$weed_bin" shell -master="$weed_master" >/dev/null 2>&1 || true
    fi
    if [ -n "${REPLAY_EXPORT_ACCESS_KEY_ID:-}" ]; then
        printf 's3.configure -access_key=%s -secret_key=%s -user=replay-exports -actions=Write:posthog-files/exports/mp4/*,Write:posthog-files/exports/webm/*,Write:posthog-files/exports/gif/* -apply\n' \
            "$REPLAY_EXPORT_ACCESS_KEY_ID" "$REPLAY_EXPORT_SECRET_ACCESS_KEY" \
            | "$weed_bin" shell -master="$weed_master" >/dev/null 2>&1 || true
    fi
    if [ -n "$attachment_rule" ]; then
        printf 's3.configure -access_key=%s -secret_key=%s -user=email-attachments -actions=Read:posthog-files/email-attachments/*,Write:posthog-files/email-attachments/* -apply\n' \
            "$EMAIL_ATTACHMENT_ACCESS_KEY_ID" "$EMAIL_ATTACHMENT_SECRET_ACCESS_KEY" \
            | "$weed_bin" shell -master="$weed_master" >/dev/null 2>&1 || true
    fi
}

volume_rules_ready() {
    config="$(printf 'fs.configure\n' | "$weed_bin" shell -master="$weed_master" 2>/dev/null)" || return 1
    printf '%s\n' "$config" | grep -q '"locations"' || return 1
    ready=0
    for spec in /: /buckets/posthog-stage/batch-exports/:2d /buckets/posthog-files/batch-exports/:2d \
        /buckets/posthog/session_recordings/30d/:30d /buckets/posthog/session_recordings/90d/:90d \
        /buckets/posthog/session_recordings/6m/:180d /buckets/posthog/session_recordings/1y/:1y \
        /buckets/posthog/session_recordings/5y/:5y $attachment_rule $cohort_rule; do
        prefix=${spec%:*}
        ttl=${spec#*:}
        rule="$(printf '%s\n' "$config" | awk -F'"' -v prefix="$prefix" '
            $2 == "locationPrefix" {
                selected = $4 == prefix
                if (selected) found = 1
            }
            selected && $2 == "replication" { replication = $4 }
            selected && $2 == "ttl" { ttl = $4 }
            selected && $2 == "volumeGrowthCount" {
                sub(/^[^:]+:[[:space:]]*/, "")
                growth = $0 + 0
            }
            END { if (found) print replication ":" growth ":" ttl }
        ')"
        case "$rule" in
            "$replication:0:$ttl"|"$replication:2:$ttl") continue ;;
            '')
                if [ "${SEAWEEDFS_BOOTSTRAP_ENABLED:-false}" = "true" ]; then
                    printf 'fs.configure -locationPrefix=%s -volumeGrowthCount=0 -replication=%s%s -apply\n' \
                        "$prefix" "$replication" "${ttl:+ -ttl=$ttl}" | "$weed_bin" shell -master="$weed_master" >/dev/null 2>&1 || true
                fi ;;
            *) echo "Check the existing storage rule for $prefix. Preserving it." >&2 ;;
        esac
        ready=1
    done
    return "$ready"
}

wait_for_storage() {
    while true; do
        if ! volume_rules_ready; then
            sleep 2
            continue
        fi
        buckets="$(printf 's3.bucket.list\n' | "$weed_bin" shell -master="$weed_master" 2>/dev/null || true)"
        buckets="$(printf '%s\n' "$buckets" | awk '{print $1}')"
        identities="$(printf 's3.configure\n' | "$weed_bin" shell -master="$weed_master" 2>/dev/null || true)"
        if printf '%s' "$buckets" | grep -Fxq posthog \
            && printf '%s' "$buckets" | grep -Fxq posthog-files \
            && printf '%s' "$buckets" | grep -Fxq posthog-stage \
            && printf '%s' "$buckets" | grep -Fxq ai-blobs \
            && printf '%s' "$identities" | grep -Fq "$OBJECT_STORAGE_ACCESS_KEY_ID" \
            && printf '%s' "$identities" | grep -Fq "$SESSION_REPLAY_ACCESS_KEY_ID" \
            && printf '%s' "$identities" | grep -Fq "$BATCH_EXPORT_STAGE_ACCESS_KEY_ID" \
            && printf '%s' "$identities" | grep -Fq "$CYMBAL_ACCESS_KEY_ID" \
            && { [ -z "$cohort_rule" ] || { printf '%s' "$buckets" | grep -Fxq posthog-cohorts \
                && printf '%s' "$identities" | grep -Fq "$COHORT_CHECKPOINT_ACCESS_KEY_ID"; }; } \
            && { [ -z "${REPLAY_EXPORT_ACCESS_KEY_ID:-}" ] || printf '%s' "$identities" | grep -Fq "$REPLAY_EXPORT_ACCESS_KEY_ID"; } \
            && { [ -z "$attachment_rule" ] || printf '%s' "$identities" | grep -Fq "$EMAIL_ATTACHMENT_ACCESS_KEY_ID"; }; then
            touch "$ready_file"
            return
        fi
        if [ "${SEAWEEDFS_BOOTSTRAP_ENABLED:-false}" = "true" ]; then
            configure_s3
        fi
        sleep 2
    done
}

: "${OBJECT_STORAGE_ACCESS_KEY_ID:?OBJECT_STORAGE_ACCESS_KEY_ID must be configured}"
: "${OBJECT_STORAGE_SECRET_ACCESS_KEY:?OBJECT_STORAGE_SECRET_ACCESS_KEY must be configured}"
: "${SESSION_REPLAY_ACCESS_KEY_ID:?SESSION_REPLAY_ACCESS_KEY_ID must be configured}"
: "${SESSION_REPLAY_SECRET_ACCESS_KEY:?SESSION_REPLAY_SECRET_ACCESS_KEY must be configured}"

: "${BATCH_EXPORT_STAGE_ACCESS_KEY_ID:?}" "${BATCH_EXPORT_STAGE_SECRET_ACCESS_KEY:?}"
: "${CYMBAL_ACCESS_KEY_ID:?}" "${CYMBAL_SECRET_ACCESS_KEY:?}"
cohort_rule=''
if [ -n "${COHORT_CHECKPOINT_ACCESS_KEY_ID:-}${COHORT_CHECKPOINT_SECRET_ACCESS_KEY:-}" ]; then
    : "${COHORT_CHECKPOINT_ACCESS_KEY_ID:?}" "${COHORT_CHECKPOINT_SECRET_ACCESS_KEY:?}"
    cohort_rule=/buckets/posthog-cohorts/:4d
fi
if [ -n "${REPLAY_EXPORT_ACCESS_KEY_ID:-}${REPLAY_EXPORT_SECRET_ACCESS_KEY:-}" ]; then
    : "${REPLAY_EXPORT_ACCESS_KEY_ID:?}" "${REPLAY_EXPORT_SECRET_ACCESS_KEY:?}"
fi
attachment_rule=''
if [ -n "${EMAIL_ATTACHMENT_ACCESS_KEY_ID:-}${EMAIL_ATTACHMENT_SECRET_ACCESS_KEY:-}" ]; then
    : "${EMAIL_ATTACHMENT_ACCESS_KEY_ID:?}" "${EMAIL_ATTACHMENT_SECRET_ACCESS_KEY:?}"
    attachment_rule=/buckets/posthog-files/email-attachments/:37d
fi
rm -f "$ready_file"
wait_for_storage &
exec "$weed_bin" "$@"

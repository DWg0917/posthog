#!/bin/sh
set -eu
set -f

BROKERS="${KAFKA_HOSTS:-kafka:9092}"
REPLICATION_FACTOR="${KAFKA_TOPIC_REPLICATION_FACTOR:-1}"
TOPIC_LIST_FILE="${KAFKA_TOPIC_LIST_FILE:-/topics.txt}"
EVENT_PARTITIONS="${KAFKA_EVENT_PARTITIONS:-1}"
SKIP_BOOTSTRAP="${PERSONHOG_SKIP_BOOTSTRAP:-0}"
managed="${KAFKA_MANAGED_TOPICS:-0}"
case "$managed" in
    0|1) ;;
    *) echo "Invalid managed topic policy" >&2; exit 1 ;;
esac
case "$SKIP_BOOTSTRAP" in
    0|1) ;;
    *) echo "Invalid PersonHog bootstrap mode" >&2; exit 1 ;;
esac
case "$EVENT_PARTITIONS" in
    ''|0*|*[!0-9]*|????*) echo "KAFKA_EVENT_PARTITIONS must be between 1 and 999" >&2; exit 1 ;;
esac
case "$REPLICATION_FACTOR" in
    1|3) ;;
    *) echo "KAFKA_TOPIC_REPLICATION_FACTOR must be 1 or 3" >&2; exit 1 ;;
esac

echo "Waiting for Kafka brokers to accept connections..."
elapsed=0
until existing="$(rpk topic list --brokers "$BROKERS" 2>/dev/null)"; do
    if [ "$elapsed" -ge 60 ]; then
        echo "Timed out waiting for Kafka brokers" >&2
        rpk topic list --brokers "$BROKERS" || true
        exit 1
    fi
    sleep 2
    elapsed=$((elapsed + 2))
done

topics="$(awk 'NF && $1 !~ /^#/ && !seen[$1]++ {print $1}' "$TOPIC_LIST_FILE" - <<'TOPICS'
personhog_updates
personhog_changelog_relay_dlq
flags_cache_invalidation_dlq
cdp_cyclotron_hog
cdp_internal_events
cdp_ses_webhooks
ingestion-errortracking-main
ingestion-errortracking-main-dlq
ingestion-errortracking-overflow
ingestion-traces
logs_ingestion
metrics_ingestion
session_recording_snapshot_item_events
TOPICS
)"
current_topic_layout() {
    printf '%s\n' "$existing" | awk -v topic="$topic" '$1 == topic { print $2, $3; exit }'
}

check_bootstrap_layout() {
    if { [ "$REPLICATION_FACTOR" = 3 ] || [ "$managed" = 1 ]; } && [ -n "$current" ] && [ "${current% *}" != 1 ]; then
        echo "The PersonHog bootstrap topic must have exactly one partition. Check the active generation." >&2
        exit 1
    fi
}

if [ "$SKIP_BOOTSTRAP" = 0 ]; then
    topic=personhog_updates
    current="$(current_topic_layout)"
    check_bootstrap_layout
fi

created=0
updated=0
for topic in $topics; do
    if [ "$topic" = personhog_updates ] && [ "$SKIP_BOOTSTRAP" = 1 ]; then
        continue
    fi
    case "$topic" in
        events_plugin_ingestion|clickhouse_events_json|\
        logs_ingestion|clickhouse_logs|ingestion-traces|clickhouse_traces|\
        metrics_ingestion|clickhouse_metrics) partitions="$EVENT_PARTITIONS" ;;
        *) partitions=1 ;;
    esac
    current="$(current_topic_layout)"
    if [ -z "$current" ]; then
        if rpk topic create "$topic" --brokers "$BROKERS" -p "$partitions" -r "$REPLICATION_FACTOR"; then
            created=$((created + 1))
            continue
        fi
        existing="$(rpk topic list --brokers "$BROKERS")"
        current="$(current_topic_layout)"
    fi
    case "$current" in
        ''|*[!0-9\ ]*|' '*|*' ') echo "Unable to confirm partitions and replicas for $topic" >&2; exit 1 ;;
    esac
    if [ "$topic" = personhog_updates ]; then
        check_bootstrap_layout
    fi
    if [ "$managed" = 1 ] && { [ "${current#* }" != "$REPLICATION_FACTOR" ] || [ "${current% *}" -lt "$partitions" ]; }; then
        echo "Check existing partition and replica counts for $topic before continuing. No change applied to this topic." >&2
        exit 1
    fi
    if [ "${current% *}" -lt "$partitions" ]; then
        echo "Existing topic $topic has ${current% *} partitions. Review partition routing before expanding to $partitions." >&2
    fi
    if [ "${current#* }" -lt "$REPLICATION_FACTOR" ]; then
        rpk topic alter-config "$topic" --brokers "$BROKERS" --set "replication.factor=$REPLICATION_FACTOR"
        updated=$((updated + 1))
    fi
done

if [ "$SKIP_BOOTSTRAP" = 0 ]; then
    settings="$(rpk topic describe personhog_updates -c --brokers "$BROKERS")"
    policy="$(printf '%s\n' "$settings" | awk '$1 == "cleanup.policy" {print $2;exit}')"
    if [ "$REPLICATION_FACTOR" = 3 ] || [ "$managed" = 1 ]; then
        # The writer may be offline longer than event retention. Keep the last state per person.
        if [ "$policy" != compact ]; then
            rpk topic alter-config personhog_updates --set cleanup.policy=compact --brokers "$BROKERS"
        fi
    elif [ "$policy" != compact ] && [ "$policy" != compact,delete ] && [ "$policy" != delete,compact ]; then
        rpk topic alter-config personhog_updates --set cleanup.policy=compact,delete --brokers "$BROKERS"
    fi
fi
echo "Topics ready. Created $created, raised replication on $updated."

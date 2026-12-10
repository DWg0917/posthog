# Hobby ingestion scaling

The hobby deployment defaults to eight partitions for `events_plugin_ingestion` and `clickhouse_events_json`, four `ingestion-general` replicas, and eight consumers on each of the two ClickHouse event Kafka tables.
Set `INGESTION_TOPIC_PARTITIONS`, `CLICKHOUSE_KAFKA_CONSUMERS`, and `INGESTION_GENERAL_REPLICAS` in `.env` to change the sizing. Consumers cannot exceed the partition count.
The Kafka broker remains a single broker with replication factor one.

`deploy.sh` applies the Kafka Engine consumer configuration after services start.
The consumer script checks both topics have enough partitions and saves the live Engine and materialized view definitions before changing them.
It replaces only the Kafka Engine tables and materialized views with external `TO` destinations; the event storage tables are retained.
Consumer group names and committed offsets are retained.
If a replacement fails, the script attempts to restore that pair's original definitions and returns an error.
Consumption pauses during replacement. Kafka's at-least-once delivery can replay uncommitted messages during a restart; verify unique event UUIDs as well as row counts.

`bin/scale_hobby_consumers.py --apply` checks the existing topic counts and idempotently adds any missing partitions before changing the ClickHouse Engine tables. The deployment script calls it automatically. Inspect the current counts with `sudo docker exec posthog-kafka-1 rpk topic list`.
Drain the ingestion groups before manually increasing partitions because partition expansion can move a message key to a different partition.
For topics with exactly one partition, this manual command adds seven partitions:

```sh
sudo docker exec posthog-kafka-1 rpk topic add-partitions events_plugin_ingestion clickhouse_events_json --num 7
```

Do not repeat the manual command without checking counts: `--num` means additional partitions.
Partitions cannot be reduced in place.

To apply the consumer settings to an existing eight-partition installation:

```sh
python3 bin/scale_hobby_consumers.py --apply --partitions 16 --consumers 12 --backup-dir "$PWD/share/ingestion-backups"
sudo docker compose --env-file .env -f docker-compose.hobby.yml up -d --no-deps --scale ingestion-general=6 ingestion-general
```

To inspect the plan and save definitions without changing the tables, omit `--apply`.
To reduce consumer threads after a trial, use `--consumers 1`; partitions stay unchanged.
The script is specific to the hobby deployment's Compose container names and two event Engine tables.

## Measuring ingestion

```sh
python3 bin/ingestion_benchmark.py \
  --url https://example.com/batch/ \
  --rate 1000 --seconds 60 --workers 50 \
  --output /tmp/ingestion-benchmark.jsonl
```

Run this on the deployment host.
It reads the selected project's capture token from PostgreSQL without printing it.
Each request contains 100 synthetic events by default, with 512 bytes of payload plus event metadata.
Person processing is enabled and IDs rotate through 10,000 synthetic users.
Each run uses unique event names, person IDs and event UUIDs.
The chosen project receives real test events and person records; use `--team-id` to select a dedicated test project.

The sender reuses HTTPS connections and verifies TLS certificates.
`--workers` is the maximum number of concurrent requests, not a target number of simultaneously active users.
`--rate` specifies events per second; skipped submissions and HTTP timeouts are reported rather than silently retried.
The run stops scheduling when more than 10% of the last 20 completed requests fail.
Each run is limited to 500,000 events.

The JSONL output includes resource snapshots taken during sending, Kafka group offsets and lag, HTTP latency, and row/unique UUID counts from both ClickHouse event storage paths.
HTTP acceptance is distinct from successful storage.
Latency percentiles measure batch HTTP requests, not per-event time to storage.
`drain_s` includes final verification and monitor shutdown time, so it is not an ingestion latency percentile.

Use `--connect-address 127.0.0.1` for a server-local control measurement.
The URL hostname remains the HTTP Host and TLS SNI, and certificate verification remains enabled.
This includes the proxy, capture and ingestion path but bypasses the public network path.
Compare it with the same workload using normal DNS before attributing HTTPS timeouts to Kafka consumption.
Server-local results share CPU with the load generator and do not establish public ingress capacity or long-duration production capacity.

## Three-host deployment with a separate Kafka and ClickHouse host

[中文部署说明](../tools/overseas_deploy/README.zh-CN.md)

The overseas deployment renderer uses the Hobby app stack, a dedicated Redpanda host, and a ClickHouse host with two shards and two replicas per shard. Each machine has its own Compose bridge. Connections between machines use the destination host's VPC address and published port. The existing ingestion gateway accepts `POST /batch` and forwards it to Capture over the app host's bridge. An SDK is optional.

Use this workflow for a fresh installation. It does not move events, Kafka offsets, ClickHouse volumes, or application state from an existing Hobby stack. Run the commands from the same PostHog checkout on each machine with Python 3 and Docker Compose v2.

### Prepare the hosts

1. Copy [the topology example](../tools/overseas_deploy/topology.example.json) to a private config directory. Set the three distinct host addresses. Use VPC addresses for `app_ip`, `kafka_ip`, and `clickhouse_ip`. `app_public_bind_ip` controls the app gateway's HTTP and HTTPS binds. Leave it at `0.0.0.0` when the cloud public IP maps to a private NIC. Set the public domain in the app's Hobby environment as usual.
2. Resolve `clickhouse_query_host` and the four `ch-s1-r1`, `ch-s1-r2`, `ch-s2-r1`, and `ch-s2-r2` names under `clickhouse_instance_domain` to the ClickHouse host's private IP. Put `ca.crt` on the app and ClickHouse hosts in `clickhouse_certificate_dir`. Put `server.crt` and `server.key` in that directory on the ClickHouse host. The leaf certificate must cover the query name, four private DNS names and four short Compose names. Allow the ClickHouse container user to read the key. Do not copy the key to the app host.
3. On the ClickHouse host, mount two independent data disks at `clickhouse_disk_a` and `clickhouse_disk_b`. Create `s1-r1` and `s2-r2` on A and `s1-r2` and `s2-r1` on B, with write permission for the ClickHouse container. Put `kafka_data_dir` on a mounted data disk on the Kafka host and make it writable for the Redpanda container. Preserve the Hobby PostgreSQL certificate mounts and GeoIP file on the app host.
4. Configure network rules for app and ClickHouse to Kafka on 9092, app to ClickHouse on 8443, 9440 and 19441–19444, and ZooKeeper traffic on 2181, 2888 and 3888 among the three private hosts. If using Kafka UI with the schema registry, allow app to Kafka on 8081. Publish HTTP and HTTPS for PostHog through the app gateway. Keep data ports private.
5. Supply the normal Hobby environment on the app host, including fixed `POSTHOG_APP_IMAGE`, `POSTHOG_NODE_IMAGE`, and `POSTHOG_FEATURE_FLAGS_IMAGE` references from the same checkout. Set fresh database, Redis, application, object storage, and ClickHouse credentials. On the ClickHouse host set the same `CLICKHOUSE_APP_PASSWORD`, `CLICKHOUSE_API_PASSWORD`, `CLICKHOUSE_DICT_READER_PASSWORD`, and `CLICKHOUSE_DEFAULT_PASSWORD` in its deployment environment. Use owner-only permissions for both env files and generated app JSON.

### Render and start the stacks

Use a local path such as `$PWD/overseas-runtime` for the generated files. The files use absolute paths from the host where they were rendered. The component tag identifies the locally built Rust and Livestream images and should match the revision used for the application and Node images.

```sh
# App host
python3 tools/overseas_deploy/render.py app --topology ./topology.json \
  --env-file ./app.env --component-tag "$(git rev-parse --short=12 HEAD)" \
  --output ./overseas-runtime
docker compose -f overseas-runtime/app.json config --quiet
docker compose -f overseas-runtime/app.json up -d zookeeper
docker compose -f overseas-runtime/app.json build

# Kafka host
python3 tools/overseas_deploy/render.py kafka --topology ./topology.json --output ./overseas-runtime
docker compose -f overseas-runtime/kafka.json config --quiet
docker compose -f overseas-runtime/kafka.json up -d --wait

# ClickHouse host
python3 tools/overseas_deploy/render.py clickhouse --topology ./topology.json --output ./overseas-runtime
python3 tools/overseas_deploy/render.py check-disks --topology ./topology.json
docker compose --env-file ./clickhouse.env -f overseas-runtime/clickhouse.json config --quiet
docker compose --env-file ./clickhouse.env -f overseas-runtime/clickhouse.json up -d --wait

# App host, after all four ClickHouse services report healthy
docker compose -f overseas-runtime/app.json up -d
docker compose -f overseas-runtime/app.json logs migrate migrate-cyclotron kafka-init
```

The app stack waits for topic creation and the Cyclotron and PostHog migration containers before it starts Capture and the workers. The migration checks that all four ClickHouse replicas are reachable, then runs the PostHog migrations. To enable an optional Hobby profile, pass the corresponding `--profile` to Compose. Re-render after environment or topology changes.

### Check the first deployment

- Send a small batch through your existing sender to a dedicated PostHog test project. Choose enough distinct IDs to reach both shards. Check that event UUIDs are present exactly once through the PostHog query, both shards receive writes, and both replicas per shard converge.
- During a test on an isolated environment, stop one ClickHouse replica and query both shards. Repeat with the two instances on one data disk, then restart them and check for replication lag and pending Distributed inserts. Kafka and ClickHouse each still have a host-level single point of failure in this layout.
- Pick `kafka_retention_ms` for the recovery time you need, using observed Kafka bytes per hour and disk headroom. Monitor consumer lag, disk usage and ClickHouse replication queues. The existing Hobby scaling script expects local Kafka and ClickHouse containers on the app host. Do not run it against this layout.

The renderer and fresh install checks are specific to this three-host topology. Confirm service startup and the fault scenarios in an isolated environment before routing production traffic.

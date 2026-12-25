# Self-managed multi-host deployment

This tool renders a private Docker Compose stack per host. Choose the [compact layout](#deploy-to-five-or-six-dedicated-hosts) to separate Kafka and ClickHouse on five or six machines. The [multi-shard pilot](#tencent-cloud-multi-shard-pilot) uses three shared data hosts and can add three ClickHouse machines. Provision cloud machines, disks, firewall rules, DNS and the load balancer separately.

The isolated Linux lab runs two application stacks, a load balancer and multiple data services on a single kernel. Stopping containers tests process failure. Validate the VPC, CLB, separate machines and availability zones independently. The system-disk backup procedure below is an operator-run, maintenance-window snapshot and restore drill. It is not online point-in-time recovery (PITR), scheduled backup automation, or proof of high availability. The `status` command reports local Compose container state; it does not send alerts.

## Deploy to five or six dedicated hosts

Start with [cluster.compact.example.json](cluster.compact.example.json) for a **new** cluster. It defaults to six machines with one ClickHouse shard and two replicas. To use five machines, keep only the first entry in `clickhouse_addresses`. Both layouts require a separate load balancer. An address must belong to exactly one host. Keep the host names, disk paths, shared credentials and Kafka IDs stable across releases.

| Host | Services | What continues during maintenance |
| --- | --- | --- |
| `app-1` and `app-2` | Each runs Caddy, Web, primary and standby event Capture, consumers, workers, PersonHog, a RedBeat candidate, etcd and ZooKeeper | Drain one host at a time. Its peer can serve events and web requests. Consumers rebalance and singleton jobs can pause during takeover. |
| `infra` | PostgreSQL with one Patroni member, Redis, flag cache, Valkey, SeaweedFS, Temporal, etcd and ZooKeeper | This host is a single point of failure. A short PostgreSQL interruption can leave event acceptance available while processing waits. A full host outage also takes out caches, storage and scheduling. |
| `kafka` | Dedicated Apache Kafka with KRaft | `kafka_brokers: 1` uses one broker and one controller. `3` runs three of each on this same host, with separate ports and volumes, replication factor 3 and minimum ISR 2. Both choices lose the queue when the host fails. |
| `ch-1` and optional `ch-2` | ClickHouse and the local export staging router | Writes and recent reads prefer the first replica. Main event queries prefer the second when present. With one replica, analytics and ingestion into ClickHouse wait for recovery. |

Size Kafka retention for the longest expected interruption plus catch-up time and budget for replication. For planned maintenance of the Kafka machine, drain traffic and wait for producers and consumers to finish. Stop the stack with Compose so brokers finish their controlled shutdown before the controllers stop. Keep the original data volumes and KRaft IDs when restarting. The example uses one day and six partitions per new event topic. Set `event_partitions` before initialization. The two application hosts and `infra` each hold one vote in both coordination groups. Keep at least two of those three machines healthy.

`clickhouse_write_ack` defaults to `one` so one remaining replica can accept inserts. A sudden disk loss can lose inserts before replication. `majority` uses [ClickHouse insert quorum](https://clickhouse.com/docs/reference/settings/session-settings/insert-quorum) and needs both replicas for quorum writes in a two-replica shard. Verify the insert path and replication delay under the intended workload. An HTTP success from Capture does not confirm replication. For additional shards on a fresh installation, supply `extra_clickhouse_shards` as an array of equal-length address arrays. With two replicas, the next pair is `ch-3` and `ch-4`. Changing the shard count, replica count, broker count or placement of existing data requires a separate migration plan.

### Prepare a compact release

From the same checkout path on a trusted Linux machine with Docker Compose, copy the example to a new private directory. Replace the example addresses, client networks, domain and trusted proxy network before generating credentials. Include both app addresses and the infrastructure address in `client_cidrs`.

```bash
umask 077
ROOT="$HOME/.config/posthog-compact"
install -d -m 700 "$ROOT"
cp -n tools/self_managed_deploy/cluster.compact.example.json "$ROOT/cluster.json"
```

Use `lb` when the trusted proxy sets forwarded headers. Use `lb-source` and omit `--trusted-proxy-cidr` when the load balancer preserves the client address. Review the plan's private firewall rules and separate health checks. Prepare a valid `GeoLite2-City.mmdb` in `$ROOT/share` at mode 0644 here and on both app hosts.

```bash
bin/render-self-managed-compose plan --cluster "$ROOT/cluster.json" --ingress lb
bin/render-self-managed-compose init-config --cluster "$ROOT/cluster.json" \
  --domain posthog.example.com --trusted-proxy-cidr 10.20.0.30/32 --output "$ROOT/endpoints.json"
bin/render-self-managed-compose init-env --endpoints "$ROOT/endpoints.json" --output "$ROOT/app.env"
python3 -B -m tools.self_managed_deploy.config_release prepare \
  --cluster "$ROOT/cluster.json" --endpoints "$ROOT/endpoints.json" \
  --env-file "$ROOT/app.env" --ingress lb --geoip-directory "$ROOT/share" \
  --directory "$ROOT/release-1"
```

Retain the printed manifest SHA-256 independently. Transfer the manifest and only the target node's JSON to `$ROOT/release-1` on each host using a private channel. Use mode 0700 for directories and 0600 for private files. Keep the same checkout path everywhere. Protect the application environment, encryption keys, Kafka identity and original endpoints with the backups. Reuse them on upgrades.

On each data host mount the dedicated filesystem specified in `storage_roots`. The defaults are `/mnt/infra`, `/mnt/kafka` and `/mnt/clickhouse` on their respective machines. Confirm the actual disk ID and free space. Make Docker startup depend on those mounts, for example with a systemd `RequiresMountsFor=` dependency on each relevant host. Give the deploy account permission to create volume directories there. The tool checks for a non-root filesystem, symlinks, mismatched existing Docker volumes and missing paths. It never formats the disk.

Set `NODE` and `RELEASE_SHA256` on every host. Run from the checkout. Verification rejects a host with addresses assigned to two compact nodes, including secondary IPs. Leave the Compose project name unchanged. The function below operates only on that host's Compose file.

```bash
ROOT="$HOME/.config/posthog-compact"
FILE="$ROOT/release-1/$NODE.json"
python3 -B -m tools.self_managed_deploy.config_release verify \
  --directory "$ROOT/release-1" --node "$NODE" --manifest-sha256 "$RELEASE_SHA256" \
  --on-host --prepare-storage
posthog_node() { bin/self-managed-deploy --compose "$FILE" "$@"; }
posthog_node preflight
```

Build the required local images on Linux with `posthog_node build` or [import the matching image bundle](#reuse-locally-built-images) before starting services. Pin the same application build on both app hosts.

### Start and maintain a compact cluster

For a **fresh cluster** complete each row before moving on. Run each command on the indicated target with its verified file. Use `--yes` only after confirming the destination. No script provisions machines or changes load balancer settings.

| Order | Where | Commands |
| --- | --- | --- |
| 1 | Both apps and `infra` | `posthog_node coordination-up` on each host. This starts etcd and ZooKeeper without waiting for all three hosts. Confirm the quorum before proceeding. |
| 2 | `infra` | `posthog_node up`, then `posthog_node temporal-init --yes`, `posthog_node up --temporal` and `posthog_node temporal-namespace-init --yes`. |
| 3 | `kafka` | `posthog_node kafka-format --yes` for new Kafka storage, then `posthog_node up`. The format command checks node and cluster identity and refuses conflicting data. |
| 4 | Each `ch-N` | `posthog_node up`. Wait for every configured replica. |
| 5 | `app-1` only | `posthog_node migrate --yes` once for shared schemas, topics, PersonHog and schedules. Stop if any step fails. |
| 6 | First `app-1`, then `app-2` | `posthog_node up`, then `posthog_node app-check` and `posthog_node storage-check`. |
| 7 | All hosts | `posthog_node status`, adding `--temporal` on `infra`. Run `posthog_node cluster-check` on each data host after consumers have joined. |

Terminate TLS on the load balancer and send the original Host header to each private Caddy listener on port 80. Configure separate rules for two pools containing both app hosts. In the [CLB health checks](https://intl.cloud.tencent.com/zh/document/product/214/39251) use HTTP GET, the product domain, and success status 200. For Tencent Cloud use `ingress.routing.tencent_clb_paths` from `plan`. Add the paths as separate rules on the same HTTPS listener and domain with the indicated backend pool and health check. Keep the leading `=` on exact matches. Tencent Cloud uses the [longest matching prefix](https://intl.cloud.tencent.com/zh/document/product/214/9032) when no exact path matches. For example, use `=/e` and `/e/` so that `/export` stays in the web pool. The generic `capture_paths` list uses a different wildcard syntax.

- Send `/e`, `/batch`, `/capture`, `/i/v0` and their subpaths, plus `/i/v1/analytics/events` with or without its trailing slash, to the event pool. Check `/_capture_readyz`. It checks the local primary. The local standby can take traffic during detection.
- Give `/i/v0/ai` and its subpaths precedence over `/i/v0`. Route them and all remaining traffic to the web pool. Check `/_readyz?role=web`. This checks PostgreSQL, the cache and frontend assets independently of event Capture. Verify that the load balancer preserves the query parameter.
- Exercise both origins before enabling traffic. Verify the public HTTPS certificate, client IP handling and firewall separately. Keep backend listeners, brokers, coordinators and databases private. Keep event UUIDs stable across SDK retries. Leave automatic POST retries on the external load balancer disabled.

New compact endpoint files enable `capture_v1_retry`. On a transport failure before a response, Caddy can retry once on the local standby for a first-attempt v1 analytics POST with a request UUID and a known body length of 1 through 99,999 bytes. Caddy [buffers the request](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy) before sending it. This rule excludes streaming requests with an `Incremental` header, later attempts and legacy routes. HTTP error responses pass through. The limit applies to each concurrent request. A primary can commit an event before losing the connection. A retry can duplicate it, including in the recent tables. For workloads that prefer surfacing an ambiguous failure, set `capture_v1_retry` to `false` in the private endpoints before preparing the release. A missing setting keeps retries after a partial send disabled. During a full application host failure the local proxy also stops. Configure SDK queueing and bounded retries, and reconcile event UUIDs after recovery.

For a full planned shutdown, drain both load balancer pools, let producers and consumers finish, and stop application work while leaving the coordination services running. Stop the ClickHouse stacks with Compose while Kafka and ZooKeeper remain available. Allow up to two minutes for each ClickHouse server to drain and check its exit code. Stop Kafka after all ClickHouse consumers have left. Stop the infrastructure stack while both app hosts still provide etcd and ZooKeeper. Compose stops object storage and Temporal before their database router, then PostgreSQL before etcd. Stop app coordination last. To restart, bring coordination up first and reuse all existing disks, identities and schemas. Skip fresh installation steps. Verify queues, storage and both pools before sending traffic.

For planned application maintenance, check the peer's two health endpoints, both application checks, data health, consumer lag and available capacity. Set the target's weight to zero in **both** pools and wait for connections to drain. Confirm the peer serves the original session and new events. Roll the target with the verified release and `posthog_node up`. Check group membership, PersonHog leases, one active scheduler and event IDs in ClickHouse before restoring weight. Recover both coordination members on that host before working on the next host. For rollback keep the previous signed-off configuration and matching images and verify database compatibility.

Use [the monitoring commands](#monitor-the-deployment) on every compact node, including each `ch-N`. Publish `app-check` on apps and `cluster-check` on data nodes. On `infra` use `posthog_node storage-audit --bucket posthog-files` with a populated, idle bucket. The compact storage check expects one copy. A successful audit cannot recover a lost disk. Monitor disk space and latency, Kafka ISR and lag, replication queues, available object volume slots, ARP capacity and both CLB target groups.

Take coordinated off-host backups with writes quiesced and consumers caught up. Include the dedicated disks, Docker volumes on **both** apps (etcd and ZooKeeper included), all infrastructure databases, object contents and metadata, Kafka controller and broker data, every ClickHouse shard, credentials and configuration manifests. Test recovery in an isolated network and record the actual recovery point and elapsed time. The system-disk-only procedure below cannot capture dedicated data disks.

### Scale analytics processors

In the private endpoints file, set `"analytics_worker_discovery": "docker-dns"` before preparing a compact release. Static discovery remains the default. Use the matching ingestion-consumer image on both application hosts. Keep the processor on one private Compose network with the default ports, health check and no published port or fixed container name.

Roll out the new main, historical and overflow consumers on one application host at a time, starting with a single processor. Wait for every group to stabilize and catch up before moving to the next host. This first change can reassign Kafka partitions.

To expand an existing pool, run the following on **each** application host as the same deployment account that runs `up`. Set `FILE` to its verified private Compose file. The target is the total on that host. Five on each of two hosts gives ten Node.js processors sharing the work from the three consumer lanes. The command leaves Kafka partitions, Rust consumers and ClickHouse consumer counts unchanged.

```bash
bin/self-managed-deploy scale-analytics --compose "$FILE" --processors 5
```

Start with a small increase. Check memory, CPU, database connections and lag on both the input and output topics. The command verifies the current processor image and configuration, adds replicas without rebuilding or replacing existing containers and checks the addresses seen by all three consumers. After verification it saves the target in `~/.local/state/posthog/<project>.processors`. Future `bin/self-managed-deploy up` operations reuse this count. Raw `docker compose up` does not consult that file.

A failed check can leave extra containers running with the previous saved count. Inspect the project and [discovery metrics](../../rust/ingestion-consumer/README.md#discover-workers-on-a-compose-network). Fix the cause and rerun with the same target. Confirm that every processor handles events and that offsets advance before increasing capacity again.

For a planned reduction, verify capacity on the peer and wait for both stages to catch up. Roll each local consumer onto a list of surviving instances that excludes all departing addresses. For one survivor, use its unique, resolvable container name as the temporary `WORKER_SERVICE_NAME`. Check the new membership, successful delivery to the survivor and zero in-flight work on departing processors. Stop and remove only those verified, drained containers. Restore discovery by service name, wait for stable assignments, then rerun `scale-analytics` with the number already running to record the change. The command refuses to stop a live replica. Keep the release manifest intact throughout.

### Check the disposable compact lab

Use an isolated Linux test host, unused private subnets and a new numbered project. Preload matching local application and service images and set `GEOIP` to a readable `GeoLite2-City.mmdb`. Bootstrap refuses existing project resources and never builds or pulls images. The lab uses private project volumes and internal networks. It simulates the two load balancer pools with Caddy.

```bash
umask 077
LAB="$HOME/posthog-compact-lab41"
PROJECT=posthog-cluster-lab41
python3 -B -m tools.self_managed_deploy.compact_lab --directory "$LAB" --project "$PROJECT" \
  --subnet 10.41.1.0/24 --app-subnet 10.41.2.0/24 --brokers 1 --replicas 2 \
  --bootstrap --geoip "$GEOIP" >"$HOME/compact-lab41-bootstrap.log" 2>&1
compact_test() { python3 -B -m tools.self_managed_deploy.compact_probe --directory "$LAB" --project "$PROJECT" "$@"; }
compact_test --create-admin --scenario baseline
```

Use `--create-admin` on the first run only. The credentials stay in the private lab directory. The baseline verifies the fresh event layout, replica routes, event IDs, person versions, analytics, real file downloads and a scheduled task. After it succeeds, run the following one at a time. Stop on the first failure and check the affected services before resuming.

```bash
compact_test --scenario sdk
for scenario in capture-1 capture-2 crash-1 crash-2 app-1 app-2 ch-1 ch-2 postgresql redis; do
    compact_test --scenario "$scenario" --exercise-failover || break
done
```

`capture-N` stops one primary gracefully. `crash-N` forces its exit. `app-N` drains both pools and stops that app's entire service group. `ch-N` requires two replicas. For a separate five-host rehearsal choose a new lab number, directory and subnets, set `--replicas 1 --brokers 3`, skip `ch-N` and run `kafka-broker` and `kafka-controller` with `--exercise-failover`. Those two drills require three broker/controller pairs. They test the remaining in-sync replicas and a new controller epoch on one host.

In either lab, `compact_test --scenario kafka-host --exercise-failover` stops all broker and controller processes together. Expect a retryable response during the outage. For a v1 batch, inspect the per-event `result` even on HTTP 200. The property definition workers wait for a broker listener before starting again. The drill checks that none restarts more than once. The probe restores Kafka using the original containers, submits the same event and request IDs on attempt 2, then reconciles every physical copy. This tests an interruption with disks intact. Disk loss requires a separate recovery exercise.

Use `ch-backlog` only in the single-replica lab. It stops ClickHouse, waits for Kafka to report queued messages with no active ClickHouse consumers, restores the service, then checks the three tables and consumer lag. The `postgresql` and `redis` drills each interrupt one service and require web checks to fail while both event checks stay healthy. During a PostgreSQL outage a Node.js worker can exit. Standard compact workers that depend on PostgreSQL retry the database connection after a three-second delay before relaunching. The PostgreSQL drill rejects repeated restarts or replacement of any Node.js worker. The `sdk` scenario also exercises eight legacy single-event and batch paths.

For short load and offline restore checks, run the commands below only on a healthy lab. Use a fresh private backup directory and record the printed manifest SHA-256 independently as `BACKUP_SHA256` before replay.

```bash
python3 -B -m tools.self_managed_deploy.load_probe --compact --directory "$LAB" --project "$PROJECT" --seconds-per-rate 10
for target in app-1 app-2; do
    python3 -B -m tools.self_managed_deploy.load_probe --compact --directory "$LAB" --project "$PROJECT" \
        --capture-failover "$target" --exercise-failover || break
done
python3 -B -m tools.self_managed_deploy.restore_probe --compact --directory "$LAB" --project "$PROJECT" --save-to "$LAB/backup"
python3 -B -m tools.self_managed_deploy.restore_probe --replay-from "$LAB/backup" --manifest-sha256 "$BACKUP_SHA256"
```

The short load uses synthetic event batches at 100, 300, 600 and 1,000 events per second. It reports request latency and checks UUIDs on each physical table copy. Each load failover drill sends batches of 50 v1 events at 1,000 events per second for 20 seconds. It forces one primary to exit, checks local standby traffic and removal from the event pool, verifies raw rows on every replica, and starts the failed process again. The client does not retry a failed batch. Run these drills one at a time and inspect any failure before continuing.

The logical restore covers application PostgreSQL, the behavioral cohorts database when present and the three event tables from one shard. It does not restore all services or test real CVM, zone or CLB failure. When all probes have finished and the lab is healthy, stop it in dependency order. This keeps the coordination groups up until the data services stop. It preserves containers, volumes and private files. Inspect any application exit warnings. A forced exit (137), a missing container or an unexpected data service exit fails the check.

```bash
python3 -B -m tools.self_managed_deploy.compact_lab --directory "$LAB" --project "$PROJECT" --stop
```

## Tencent Cloud multi-shard pilot

For a new isolated deployment, use `cluster.multi.example.json` in place of `cluster.example.json` throughout this guide. The five-host instructions below describe the smaller single-shard layout. The multi-shard example adds three dedicated Linux hosts. Keep the same checkout path on all hosts. Render on each host or [prepare the whole set](#prepare-and-verify-a-configuration-release) on a trusted Linux machine. No existing data moves when the topology changes. Never apply a different shard count or node order to an existing cluster without a migration and restore plan.

| Hosts | Workload |
| --- | --- |
| app-1, app-2 | CLB backends running Caddy, API, capture and workers. Both run Celery beat with a shared RedBeat lock. |
| data-1, data-2, data-3 | ClickHouse shard 01, ZooKeeper, three Apache Kafka brokers and three KRaft controllers, PostgreSQL, caches, object storage and Temporal |
| ch-4, ch-5, ch-6 | ClickHouse shard 02, using the first three hosts for ZooKeeper and Kafka |

Place one replica of each shard in each of three availability zones where available. Spread the application hosts across two zones. Use private IPs and isolate all host-network services from the internet. The CLB should terminate HTTPS and forward HTTP to both Caddy listeners with the product Host header, including on health checks. Use the observed backend connection mode to select `lb` or `lb-source`. The addresses below are examples.

For each additional ClickHouse host, repeat the data rendering, preflight and startup steps below using the corresponding name (for example `--node ch-4`). Start all six data hosts before migrations. Run Temporal initialization on data-1 only. The application router checks all replicas on native port 9000 and HTTP port 8123. Each can coordinate a distributed query. Distributed tables route to both shards. Within each shard, `posthog_writable` and `posthog_primary_replica` prefer the first replica and `posthog` prefers the other two. All three clusters keep all replicas available for failover. The priority settings do not enforce write fencing or guarantee read-after-write consistency. Check actual table engines, replica lag and queries before relying on these settings.

Run the explicit `build` step on the target Linux servers only. The self-managed application uses `EE_SOURCE=docker/oss-placeholder` in both Docker stages. The standard Docker build keeps its upstream default. The `up` command passes `--no-build`. Complete the build before running initialization or migration commands. Use the same revision on both app servers.

Prefer a separate Linux builder or a dedicated build filesystem. A full rebuild can require tens of GiB in temporary layers while the current images and database volumes remain in use. The build command checks Docker's data root and a separate local containerd disk when present. It checks again every second and requests cancellation below 12 GiB free. Set `--build-reserve-gib 18` to leave more headroom. Specify `--build-storage /path/to/storage` once per filesystem to override discovery on the builder. The monitor can only see local filesystems and cancellation takes time. Keep independent disk alerts and reserve space for ongoing ingestion.

Use a fresh database. Local access registers its own four access models under the historical Django app label required by existing migration dependencies. The local migration also creates the tables used by the core SCIM provisioning and request log models. The migration guard rejects an existing enterprise migration history. Switching an existing deployment to this schema is unsupported. Before initialization the migration command checks that Django loads the local app without enterprise settings and runs Django system checks. Both checks use the Web server's unprivileged account. If the image cannot import the application, check the build context. Source files must be readable and directories traversable by the container's `nobody` user. Keep credentials outside the build context.

Organizations without a platform plan use the local feature catalog without contacting a subscription server. The [platform console](#manage-organizations-and-subscriptions) can limit optional features and AI calls per organization. Organization membership, roles and resource permissions still apply. This does not implement payment processing, invoicing or every Cloud feature. Test user and service account permissions in staging before onboarding users.

## Reuse locally built images

Build once on a trusted Linux host. When all builds finish, export the locally built tags required by the rendered services. Repeat `--compose` for each distinct workload. Use private Compose files and choose a new directory outside the checkout.

```bash
ROOT="$HOME/.config/posthog-deploy"
python3 -m tools.self_managed_deploy.image_bundle pack \
  --compose "$ROOT/app-1.json" --compose "$ROOT/data-1.json" --directory "$ROOT/bundle"
```

Keep an independent, access-controlled copy of the bundle before releasing the builder. Transfer the printed manifest SHA-256 to the target through a separate trusted channel and set `MANIFEST_SHA256` to that value. Keep the directory at mode 0700 and both files at 0600. Each target uses its own rendered Compose file and must match the builder's Linux architecture.

```bash
ROOT="$HOME/.config/posthog-deploy"
python3 -m tools.self_managed_deploy.image_bundle verify \
  --compose "$ROOT/app-2.json" --directory "$ROOT/bundle" --manifest-sha256 "$MANIFEST_SHA256"
python3 -m tools.self_managed_deploy.image_bundle install \
  --compose "$ROOT/app-2.json" --directory "$ROOT/bundle" --manifest-sha256 "$MANIFEST_SHA256"
```

Verification checks the manifest, archive digest and required tags. Installation checks the platform, refuses to replace a tag with a different image and verifies the imported IDs. It loads the entire bundle when any tag is missing. Reserve room for both the archive and unpacked layers. Use `--reserve-gib` to adjust the free space threshold. Pull third-party images separately. The bundle contains image layers and a manifest. Back up deployment configuration, secrets, mounted files and persistent data separately.

Ingestion can register a new group type outside Django. Self-managed application hosts cache project group types and confirmed empty mappings for five seconds after a successful lookup. A database outage can still trigger the existing last-known-good fallback. Allow previously cached results up to five minutes to expire when upgrading.

## Organization access and sign-in

Use the same application settings on both hosts. Keep login and mail credentials in the private copy of `endpoints.json` used to render the app hosts. Data hosts do not need those credentials. The first registered person creates the initial organization. Creating additional organizations from the product requires `"multi_org_enabled": true` and an active signed-in person. A platform operator with the `manage` role can provision organizations separately from the console. This setting defaults to false. Organization membership and project permissions still apply.

Configure mail delivery before enforcing SAML or OpenID Connect (OIDC). The first time someone uses an identity, they need the verification code sent to the account mailbox. Add an `smtp` object to the app configuration. For example, a relay that trusts the application network can use the following settings.

```json
{
  "smtp": {
    "host": "smtp.example.com",
    "security": "starttls",
    "from_email": "login@example.com"
  }
}
```

Use `starttls` for STARTTLS (port 587) or `tls` for TLS on connect (port 465). An explicit integer `port` overrides either default. For authenticated delivery, provide both `username` and `password` inside `smtp`. The web, Celery worker and Temporal Django worker receive the settings. Avoid service-specific overrides for the same fields. Confirm delivery to a test mailbox through each web origin.

1. Set the public HTTPS origin before registering providers. In organization settings, verify the email domain using its DNS challenge. Keep an administrator with access outside any domain being changed.
2. For SAML, an organization admin can download `/api/saml/metadata` from the installation. The entity ID is the site URL. Configure the identity provider to sign assertions and send them to `/complete/saml/`. Register the provider's entity ID, sign-in URL and public X.509 certificate for the verified domain.
3. For OIDC, register the callback `/complete/oidc/`. Configure the HTTPS issuer, client ID and secret. Test sign-in and the email challenge in a separate browser session before requiring this provider. Google login is optional. Provide `google_oauth_client_id` and `google_oauth_client_secret` together for the web service and register `/complete/google-oauth2/`.
4. For directory sync, enable SCIM for the provider and give the directory the displayed base URL and one-time bearer token. Test a non-admin account and group in the intended organization. Check role assignment, deprovisioning and rejection of a rotated token.
5. For cross-app access (XAA), use an HTTPS site URL and the same `OIDC_RSA_PRIVATE_KEY` on both app servers. The local installation exposes XAA settings when both prerequisites are present. An organization admin must configure a trusted issuer and restrict the OAuth clients and scopes. Verify a signed ID-JAG exchange for a member on a verified domain, then check that replaying the grant and using a deactivated membership both fail. Enabling the settings alone does not authorize any issuer.

## Run scheduled and event-triggered workflows

New endpoint files contain `workflow_signing_keys`. Both app hosts must use the same values. Each purpose has its own random 48-byte key in lowercase hex. With both schedulers running, the shared beat lock schedules a sweep each minute. Workers claim due runs in the database. The plugin workers write invocation results to ClickHouse, and a separate matcher on each host wakes workflows waiting for a matching event or person.

For an upgrade, back up the existing private endpoints file. Add only the missing settings. Generate the workflow key set once with `tools.self_managed_deploy.workflows.generate_workflow_keys()` in a private process. Keep existing signing keys for issued links. For rotation, place the new key first and the previous one second, separated by a comma. Retire the old key when the issued tokens or links have expired. Never share a key across purposes.

For attachment uploads, set `email_attachment_access_key_id` and `email_attachment_secret_access_key` to separate random hex values of 20 and 32 bytes. Render the data hosts first and check that all filers agree on replication `001` and TTL `37d` for `/buckets/posthog-files/email-attachments/`. Render both app hosts. The plugin uses this prefix for project-scoped files and Valkey to track uploaded bytes. Uploads use the HTTPS product origin with a signed PUT bound to the file length and SHA-256. Keep the product Host header in the load balancer. Mail delivery still requires a sender and transport.

In an isolated dual-app lab, add `--workflows` to `app_probe`. The test creates two temporary workflows. It checks one schedule across two scheduler ticks, verifies consumption of a different person's event before sending the match, checks the selected branch and counters, and archives the workflows. Allow several minutes. It sends no email.

## Prepare cohort membership storage

Fresh endpoints set `dedicated_cohort_database` to `true`. The app-1 migration command applies the six baseline SQLx migrations and any later migrations to `behavioral_cohorts` through the PostgreSQL router. Both app hosts use that database for membership writes and flag reads. Versioned writes prevent an older Kafka delivery from reverting a newer membership. This setting does not enable realtime evaluation, sweeps, or backfills.

On each app host, `operations up` and `operations status` check the active plugin container's database name, write privileges, required tables, and migration history with read-only statements. On a data host, `cluster-check` reports membership and trigger group health and lag. A stable group can still be idle. Verify a membership change and the applied offset before enabling triggers.

Existing endpoints without this setting keep their current connection paths. Before opting in, check for `public.cohort_membership` in the existing application database and any overridden databases. If populated, plan a separate data migration with writers paused and validated row counts. Never switch a populated installation to an empty store. Remove conflicting connection overrides, render both hosts, run migrations on app-1 and then roll both hosts. Include `behavioral_cohorts` in backups and restore drills.

### Enable real-time cohorts

Use the same private endpoints file on every host. Generate it with both `app_addresses` so the ClickHouse reader can allow the two private router addresses. Existing endpoints need a separate `cohort_checkpoint_access_key_id` and `cohort_checkpoint_secret_access_key`, plus a 64-character lowercase hex `clickhouse_cohorts_password` for backfills. Use independent random values as in `env_config.py`. Keep these credentials out of shell arguments and source control.

Start with one disposable project. Render and apply the data configuration before the app configuration at each step. Keep the project list identical across both app hosts throughout an update.

1. Set `realtime_cohort_teams` to a list of project IDs, for example `[7]`. The default `realtime_cohort_mode` is `stream`. The special value `"*"` for the team list covers every project. Omitting the list leaves the extra services off.
2. Run the Kafka initializer on app-1. Check the two shufflers, the processor owner in etcd and a successful checkpoint upload to `posthog-cohorts`. Verify a merged identity on different partitions and a restore on the other host. On upgrades, first verify the processor has the historical identity register and inspect outstanding backfill runs. Use the `manage_cohort_backfill_runs inventory` management command before acknowledging that state.
3. After those checks, set `cohort_register_verified` to `true` and `realtime_cohort_mode` to `backfill`. The seeder reads only `events`, `person`, `person_distinct_id_overrides` and `flag_evaluations` through the ClickHouse router. This mode also enables versioned membership sweeps. Verify a bounded backfill, all 64 reconciliation markers and the resulting membership before exposing flag targeting.
4. Check for unaudited runs in `reconciling` before switching to `serve`. This starts the finalizer on a two-minute schedule and can stamp existing runs ready. Set `cohort_person_seed_budget_bytes` to a positive per-run limit based on measured seed sizes and free broker capacity. Allow for concurrent runs and replication. Person records in the processor have no TTL in this mode. Monitor the state volume and its backups.

Each host runs one guarded processor candidate. A single active instance owns 64 logical partitions. A planned shutdown releases the etcd lease after the writers finish. An abrupt stop leaves a 45-second lease plus restore time. Keep both the etcd state and checkpoint objects in disaster recovery plans. The processor checks for recent checkpoints within six hours. A missing local store with prior progress requires durable recovery. Investigate a failed restore before restarting the writer. Never clear the owner or store keys to force startup.

The four live inputs each have 64 partitions and one day of retention. The seed topic has 64 partitions and the reconciliation topic has three physical partitions. Both retain seven days of messages. Each topic has three replicas. Allow capacity for all 323 additional partitions on each broker. Size upstream event retention for the longest anticipated shuffler outage. A longer retention window on the derived topics cannot recover lost upstream events.

Run `cluster-check` on a data host. The processor uses explicit partition assignments, so its groups can show `Empty` with no consumer group members. Check each partition's committed position against the broker range, lag, the active lease and sweep progress. A nonzero seed lag may reflect the ten-minute ordering delay while a historical scan waits for live events.

With backfills enabled, `cluster-check` also reads reconciliation counts from the local PostgreSQL node. `cohort_backfills.awaiting_observation` counts runs waiting for partition outcomes. A run that received a `partial_coverage` refusal fails this check while it remains in reconciliation, even when Kafka lag is zero. Review `manage_cohort_backfill_runs inventory` and the seeder logs before retrying. A recovery boundary must fall within the history held by every partition. Use the latest required start time across partitions or restore the missing history. A `blocked` run also fails the check. Check the missing prerequisites before retrying.

`cohort_backfills.trailing` counts runs with a final partial day. `trailing_due` counts those with at least one unconfirmed chunk past its release time. Check the project's time zone and allow the day to close plus its grace period. A completed run confirms that the seeder finished sending its chunks. The processor can still have pending work. In a quiet lab, check `realtime_cohorts.cohort_stream_seeds_lag` and the other input lags, then verify membership with a targeted flag through both the SDK and the test evaluation API.

In the isolated dual-app lab, add `--realtime-cohorts` to `app_probe` after enabling serving for the test project. The check captures three historical profiles, waits for their events and person properties in ClickHouse, creates a mixed cohort, and checks both flag endpoints before and after a live event. It archives its synthetic flag and cohort. Test events and profiles remain in the project. Allow up to 35 minutes for cohort readiness. The two backfill tasks wait five and seven minutes respectively before starting. A behavioral run can stay in `trailing` until the last partial day closes.

To exercise failover, use `--cohort-failover` in place of `--realtime-cohorts`. It waits for another uploaded checkpoint, stops only the active lab processor with zero grace time, submits a new event, and checks the takeover and restore metrics. It then starts the old instance, checks the current owner and verifies the flag decisions. Finally it merges two synthetic identities, checks that both resolve to the same person and verifies that both stop matching after the surviving profile changes. An independent matching person stays in the cohort. Expect an interruption to real-time cohort processing in this lab during the test.

## Choose the event write mode before the first migration

Fresh endpoints generated by `init-config` set `native_json_dual_write` to `false`. Use the same endpoints file on both application servers. The original `events_json_mv` still consumes `clickhouse_events_json` and feeds the primary events table. The single-write migration plan records 0289 without executing its DDL. Schema synchronization also omits `sharded_events_json`, `writable_events_json`, `events_json`, `kafka_events_json_native_json` and `events_json_table_mv`. Both nine-day recent pipelines stay in place. Existing native JSON data stays on disk. HogQL and batch exports use the original schema even when explicitly asked to use native JSON.

To keep both long-term writes on a fresh installation, set `native_json_dual_write` to `true` before rendering. Older endpoints without this field retain dual writes. Treat the choice as fixed for the lifetime of this installation. Changing the file after migration does not rerun 0289, create or remove tables, or backfill missing rows. Never regenerate endpoints to upgrade an existing installation. The migration command checks the five objects and the primary view on the self-managed cluster before completing. A mismatch requires investigation before starting workers.

## Select the Kafka backend for a new cluster

The multi-shard example selects `"kafka_backend": "apache"`. Each of the three data hosts runs a broker and a KRaft controller in separate processes with separate disks or volumes. The small read-only `kafka-client` container runs diagnostics with `rpk`. ZooKeeper remains in use by ClickHouse. The single-shard example and configurations that omit `kafka_backend` keep Redpanda. Both backends accept Kafka clients on private TCP 9092.

Select the backend before `init-config`. Remove `kafka_preallocation_mib` when selecting Apache Kafka. Copy the same private endpoints file to all hosts. It contains the cluster ID and the identity of each controller directory. Back it up with the volumes. Changing engines, IDs, addresses or node order on a populated cluster requires an explicit migration or recovery plan. Keep both broker and controller ports within the trusted VPC. Their listeners use plaintext.

For Apache Kafka, render the data configurations, check the dedicated storage on each of the three broker hosts and run this once on each host before `operations up`. Substitute the host's own file name.

```bash
python3 -m tools.self_managed_deploy.operations kafka-format \
  --compose "$HOME/.config/posthog-deploy/data-1.json" --yes
```

Formatting initializes an empty volume and checks existing metadata. A nonempty directory with missing metadata or mismatched identities stops startup. If a disk goes missing, restore the expected volume and follow the Kafka recovery procedure. Do not initialize a replacement cluster over an existing installation.

After all three hosts join, check the metadata quorum, controller identities and catch-up timestamps. `cluster-check` also verifies that each partition has a leader and all three assigned brokers in sync. The generated settings require two in-sync replicas for writes with `acks=all` and disable unclean leader election. Check producer acknowledgments for each workload.

## Monitor one Kafka cluster

Event definitions and properties reach PostgreSQL independently of ClickHouse ingestion. Each definition worker reads one ordered batch at a time and writes chunks in parallel. It commits Kafka offsets only after the writes succeed. A restart can repeat an upsert. Both topics default to a one-second drain interval, with a three-second ceiling. The local PersonHog router resolves group properties.

Roll out the matching worker image and configuration together on both application hosts. Older images do not commit offsets with automatic commits disabled. Check both consumer groups and confirm the new event by name in the project's event definitions after capture.

With local features enabled, project members can edit event and property descriptions, verify or hide definitions, and choose an event owner from the project. Verification unhides the definition. Hiding removes verification and its attribution. The project also has tag management and definition query counts. Query counts come from `app_metrics2` and include only usage collected while tracking was enabled.

New Redpanda nodes set `kafka_preallocation_mib` to 1 MiB by default. The supported range is 1 to 32 MiB. The setting controls the allocation step for a growing segment. It leaves topic retention unchanged. Check the active cluster configuration on existing nodes. If you change `segment_fallocation_step` there, use bytes, verify the reported value and follow any required rolling restart one broker at a time. Check leaderless and under-replicated partitions and compare consumer offsets before moving to the next broker.

The generated data nodes use the same private brokers for the MSK and WarpStream aliases. New self-managed cluster migrations record 0227 without its six duplicate objects. This setting is independent of the event storage mode. The original application metrics, log entries and TopHog routes stay active. Invocation results use their own consumer.

On upgraded clusters, `cluster-check` reports a monitoring layout fault on each node with duplicate objects or a missing primary route. Run the following preview on each ClickHouse host with its own data manifest.

```bash
python3 -m tools.self_managed_deploy.shared_kafka --compose "$DATA_MANIFEST"
```

Review the broker list on every host and compare committed offsets and lag for each partition of the three topics with `rpk group describe`. Wait for the primary and secondary groups to catch up. Run the preview on all replicas before making changes. Use this only when all hosts use the same three brokers.

| Topic | Keep | Retire |
| --- | --- | --- |
| `clickhouse_app_metrics2` | `group1` | `clickhouse_app_metrics2_ws` |
| `log_entries` | `clickhouse_log_entries` | `clickhouse_log_entries_ws` |
| `clickhouse_tophog` | `clickhouse_tophog` | `clickhouse_tophog_ws` |

For a preview listing all six extra objects, rerun with `--apply --backup "$HOME/.config/posthog-deploy/monitoring-before.json"` on one host at a time. Use a fresh backup path in a private directory. The command verifies the local definitions and primary assignments, saves the six definitions and UUIDs, and detaches each view before its Kafka source. Wait for group membership to settle and check the primary offsets after each host. The retired groups should have zero members after the last host. Existing aggregates can contain duplicate counts. This procedure leaves historical rows and Kafka offsets intact.

If interrupted, compare the saved UUIDs with `system.detached_tables` before recovery. Reattach only matching detached objects using `ATTACH TABLE posthog.<name>` locally, Kafka sources first, then views. Resuming the old groups can replay retained messages. Run `cluster-check` and verify a new workflow's metrics after completing the upgrade.

## Repair query log archiving on existing hosts

The multi-shard writer hashes `initial_query_id`. This keeps the coordinator and its subqueries in one aggregation group. Fresh self-managed data tables expire query chains after 21 days. This is the diagnostic archive, separate from the event store. Upgrading a writer leaves existing data and retention rules in place.

An older v3 writer using a multi-shard `ops` cluster without a sharding key can prevent both the archive and `system.query_log` from flushing. Check every ClickHouse host before a rolling repair. Keep all replicas online and pause other schema changes. Preview on each host with the matching Compose file.

```bash
python3 -m tools.self_managed_deploy.query_archive --compose "$HOME/.config/posthog-deploy/data-1.json"
```

For a result of `would_switch`, run the command again with `--apply` on one host at a time. The tool checks the database engine, archive route, matching columns, replica health, cluster membership and pending writes. It creates an empty Distributed table and exchanges the two names. Keep `self_managed_query_log_archive_v3_standby` for rollback. A second preview should report `unchanged`. A run interrupted after creating the standby can resume with `--apply` after you check both definitions.

Run a marked query, confirm it appears in the host's `system.query_log`, then allow the archive buffer time to flush. After all hosts are ready, check `query_log_archive FINAL` across both shards and verify that each distributed query has one chain with the expected execution count. The repair cannot recover log entries that never reached disk. To undo the exchange, run the command with `--rollback`. Returning to the old writer can interrupt logging again on a multi-shard cluster.

## Inspect event storage

On an application server, run `docker compose -f "$HOME/.config/posthog-deploy/app-1.json" exec -T web python manage.py local_event_storage` for per-replica sizes, table TTL expressions and event write views. Use `--verify-writes` to check view placement against the configured mode. Add `--read-days 7` to inspect recent successful SELECTs when every replica exposes its query log. The optional search can scan a large log. It reports counts and last read times without exporting query text. Missing observations can reflect sampling, permissions or retention. An absent entry does not establish that a table is unused.

The current recent-event table definitions use a nine-day TTL based on insertion date. Batch exports and property discovery have readers. Check both the legacy and native JSON tables before changing ingestion. Physical replica bytes include redundancy. Distributed tables can report unknown sizes. Neither command removes data or changes retention.

## Choose the log and trace layout before the first migration

Fresh `init-config` endpoints set `shard_logs_and_traces` to `true`. Render every app host and the migrator from the same endpoints file. Kafka materialized views insert through `writable_logs34` and `writable_trace_spans` on the write pool. The shard key uses the project and trace ID, with the record UUID as a fallback for an empty trace ID. Related logs and spans go to the same shard. Each shard keeps three replicas. `logs_distributed` and `trace_spans_distributed` read a replica of every shard through the read pool. Attribute and volume summaries still use a single replication group.

Existing installations with no field or a value of `false` keep their shared replication group. Preserve this value during upgrades. Changing the switch does not move data. The migrator checks the Keeper paths before applying changes and checks the read tables, write tables and Kafka view targets on every node after migration. If it detects a conflict, restore the original configuration before retrying. Changing the number of shards on a populated cluster also requires a separate data migration.

## Query metrics and logs with PromQL and LogQL

When a cluster has both app addresses, `init-config` generates a separate `clickhouse_snuffle_password`. Each app host runs a private [Snuffle](https://github.com/PostHog/snuffle/releases/tag/v0.136.0) service. The image build checks the Linux binary and license against pinned SHA-256 digests. Build on amd64 or arm64 with access to the GitHub release assets and raw license. The service publishes no host port. Keep it behind Django and keep port 9091 off the CLB.

Use the normal PostHog session or scoped API authentication at `/api/projects/{project_id}/metrics/prometheus/api/v1/query` and `/api/projects/{project_id}/logs/loki/api/v1/query_range`. Django checks the project and supplies the reader credentials per request. Snuffle uses the local ClickHouse router. The reader can select the four metrics tables and the distributed log and label tables. Only the two app VPC addresses can connect as this reader. Check the actual source IPs if your VPC uses additional NAT.

Older endpoints without the new field keep their existing behavior. To add the service, set a new random 32-byte lowercase hex secret in the shared private endpoints file. Re-render all ClickHouse nodes and both app nodes. Apply the reader configuration one data node at a time, verify all six SELECT grants on every replica, then update one app node at a time. Keep the same secret on all nodes. Per-service Snuffle URL and credential overrides conflict with the local reader.

## Logs and traces retention

The default for new projects is 14 days. The local catalog allows 30 days and custom periods in 30-day increments up to 2,580 days. Configure logs and traces separately. Within each product, the first matching enabled rule sets the period for that record. An unmatched record uses the project's default. The per-record expiry on existing ClickHouse rows stays unchanged. The settings interface still enforces the update interval and project permissions.

The renderer configures the dashboard and Django together with `ingestion-logs` and `ingestion-traces`. If the corresponding consumer has a team allowlist or its retention kill switch is on, the renderer omits the rule editor for that product. Keep those overrides consistent on both app hosts. For an upgrade, inspect any enabled rules before restarting consumers. Roll one app host at a time. Confirm both application consumer groups and both ClickHouse groups have rejoined and are processing new messages.

In an isolated dual-app lab, this command creates a test project, restores the administrator's selected project and writes two logs and two spans. It checks each default and matched expiration time on all members of the record's replication group. It also checks that the distributed query returns each record exactly once. It leaves the test project in place for inspection.

```bash
python3 -m tools.self_managed_deploy.retention_probe \
  --directory "$LAB" --project "$PROJECT" --lab-address "$LB_IP" --sudo
```

## Replay video exports

New endpoint files include a dedicated Temporal encryption key and a write-only identity for MP4, WebM and GIF output. Keep all three values identical on every host. The two app stacks use the same Temporal activity queue. Each renderer runs one capture at a time with a two-CPU and 4 GiB memory limit. The recording API accepts a short-lived credential for the selected team. The renderer does not receive its signing key. The local feature catalog includes sampling, a minimum duration and a linked feature flag. Local access applies no monthly video count. Project permissions, format validation and resource limits still apply.

Build the `replay-renderer` target from `Dockerfile.node` alongside the other application images. Keep `docker/replay-seccomp.json` in the same checkout on each application host. The profile lets Chromium start its own sandbox as an unprivileged user. The renderer shares an internal network with only the recording API and the Temporal and object storage routers. The browser cannot fetch external resources, so an exported page can lack externally hosted images or styles.

On an older deployment without these keys, keep the existing endpoint file until you plan key rotation. Back it up with both app manifests. Provision an independent 32-byte hex `temporal_payload_key`, 20-byte hex `replay_export_access_key_id` and 32-byte hex `replay_export_secret_access_key`. Update storage first. Check all three S3 gateways accept writes to the three export prefixes and deny reads and writes elsewhere. Before switching the Temporal primary key, configure every existing Django worker and client to accept the new key with the `hex:` prefix in `TEMPORAL_FALLBACK_SECRET_KEYS`. Keep existing fallbacks for any open workflows. Drain one backend at a time, apply the new manifests and verify both workers before restoring traffic. This changes service configuration, so the image-only rollout command cannot perform the rotation.

To test report exports, add `--report-export` to both `app_lab` at render time and `app_probe` at test time. The lab load balancer joins each private browser network under the lab domain. Keep the public root certificate from that load balancer in `$LAB/lab-ca.pem`. The probe uses the lab host's NSS `certutil` tool (or the path supplied with `--certutil`) to create a new profile for each disposable browser. Run this step before the first manual export. A browser that has already rendered a page may have created a profile. The probe refuses to replace existing profiles. Only the two browser containers trust this root. The host trust store stays unchanged.

The probe checks HTTPS from both browsers, creates a dashboard with one synthetic tile, then downloads its PDF and both PNGs through signed URLs. A network-isolated container verifies the title, tile and value in the PDF and decodes the images. The probe archives its test items even if verification fails. With `--failover` the surviving stack must render and serve all three files.

In the isolated dual-app lab, add `--video-export` to `app_probe`. The check captures a synthetic recording, retrieves its playback text, requests all three formats, checks the download belongs to the expected project and export, and decodes multiple frames offline using FFprobe. With `--failover`, the surviving host must render and serve the files while one stack is stopped.

## Set query and replay capacity

Self-managed organizations can schedule any number of AI summaries. Generating a summary requires an AI gateway, organization consent, access to reports and AI, and available AI calls for the month. The provider may charge for each run. The summary can send insight results, including query rows, annotations, report instructions and project memory to the configured provider. The self-managed summary skips chart images. The quota endpoint reports the active count and a null limit.

User-written log queries have a default read budget of 150,000,000,000 bytes per query. If the instance setting `RATE_LIMIT_ENABLED` is on, personal API keys can request 100 recording lists and 100 snapshot reads per minute, up to 400 of each per hour. Changing these budgets does not turn on global rate limiting. A deployment can tune these independently of subscription status. Add the following object under `resource_limits` in the shared endpoints file, then render both application hosts. All values are optional positive integers.

```json
{"log_query_max_bytes":150000000000,"replay_requests_per_minute":100,"replay_requests_per_hour":400}
```

These settings do not change query permissions or the separate throttles on public links and signed-in browser sessions.

## Manage organizations and subscriptions

Use `/platform/` on a self-managed deployment with local access enabled. During an upgrade, back up PostgreSQL, review `python manage.py migrate platform_admin --plan` on one migrator using the new image and run the migration once before rolling out the application processes. Keep the schema when rolling back an image. Update both web hosts and workers before assigning a plan. New installations run the migrations during setup.

First verify the numeric ID of an existing active account. From one application host grant the minimum role needed and record the reason. This role covers every organization. Organization owners and Django staff do not receive it automatically.

```bash
docker compose -f "$HOME/.config/posthog-deploy/app-1.json" exec -T web python manage.py platform_operator \
  --user-id "$USER_ID" --role view --reason "Review monthly usage"
```

Use `view` for read-only access, `manage` for changes and statement exports, or `off` to revoke access. Use a signed-in browser session. Impersonation and API tokens cannot open the console. An operator with access to **Billing & usage** can also select **Platform console** there. After a role change, reload the page. Verify that a regular member cannot open `/platform/`.

1. In **套餐管理**, publish a plan with optional feature groups, an event warning threshold, an AI call limit and an example rate in CNY per million events. Copy a plan to change its terms. Archiving stops new assignments and renewals while existing subscriptions run to term.
2. In **企业管理**, provision a project for an existing account or select an existing organization. Creating an organization leaves the owner's current project and AI consent unchanged. New organizations start with AI processing and training off.
3. In **订阅管理**, assign or replace the single subscription, renew it or cancel it. Dates use UTC and include the last day. A pending, expired or cancelled plan withholds the optional groups. Keep the current plan active until the day you replace it. Project report schedules remain in **Subscriptions** inside each project. Revoking report access blocks deliveries and preserves history. Disabling an organization restricts member access while SDK capture continues.
4. In **AI 管理**, select a configured model and an optional lower monthly call limit. The application counts attempted model calls across projects, including failed calls. Zero blocks calls. A blank limit inherits the plan's limit. Separate organization consent is still required.
5. In **系统与告警**, check service connections and set the usage and expiry warnings shown in the console. Event warnings do not stop capture. In **操作审计**, expand an entry to check the operator, reason and changes. Keep secrets out of reasons.

In the organization detail, select a UTC month, choose **更新用量**, check the project breakdown and export the estimated JSON statement. The platform lists show the latest saved event counts and refresh time. Refresh them from the console or run the following command. Replace `--organization "$ORG_ID"` with `--all` to process all organizations sequentially. Omit `--month` for the current UTC month. No periodic refresh is installed by this command.

```bash
docker compose -f "$HOME/.config/posthog-deploy/app-1.json" exec -T web python manage.py platform_usage \
  --organization "$ORG_ID" --month 2026-01
```

## Estimate monthly event costs

The monthly event budget is for reporting and warnings. Projects can keep sending analytics events without a plan, after exceeding the budget and after a plan expires or is cancelled. AI chat limits apply separately. Project token checks, payload validation, rate limits and overload protection still apply.

When upgrading, render the application configuration again and roll out the primary, standby and AI event capture services on each host. They append `self-managed/` to the configured Redis key prefix for billing lookups, so restored billing sets under the old prefix cannot silently discard events. Keep the replay prefix unchanged. Verify a unique test event and its properties in the project after rollout. An HTTP success alone does not prove that a row was stored.

On a running application server, run the following command with an organization UUID and a UTC month. The example rate is 100 fen per million events. Omitting the price sets it to zero.

```bash
docker compose -f "$HOME/.config/posthog-deploy/app-1.json" exec -T web python manage.py local_usage_statement \
  --organization "$ORG_ID" --month 2026-01 --price-fen-per-million 100
```

The command reads current project membership, counts unique event UUIDs per project per UTC day and excludes product-generated events from the usage exclusion list and AI-prefixed events. It rounds the total once to the nearest fen. It runs up to 31 sequential queries against retained data. Late arrivals, deletion and project transfers can change the estimate. It prints JSON without saving a ledger, charging a payment method or sending a usage report.

In **Billing & usage**, organization administrators and owners can switch UTC months, refresh the estimate and download the displayed result as JSON. The total includes each environment’s event count. The online estimate uses the most recent organization rate effective by the selected month. Until the first such rate, it uses the deployment default at query time. Changing a rate in the console applies to the whole selected month and subsequent months until the next price change. Closed months cannot be edited there. Assigning a plan applies its rate only when explicitly selected. Expiry or cancellation does not reset that rate. Refresh the platform snapshot before comparing it with a live estimate.

For an online estimate, set `event_price_fen_per_million` in the shared endpoints file to a nonnegative integer. Both app servers must use the same price. Organization administrators and owners can request `GET /api/organizations/{id}/billing/statement/?month=YYYY-MM`. The default rate is zero. Members can read the local product catalog without a subscription server.

## Optional AI gateway

Open **Home** in a project to see the selected provider beside **PostHog AI 对话**. After organization approval, choose **近 7 天事件趋势** for daily counts or **对比最近两周** to compare two complete weeks. Both query this project locally. Without a provider, **本地事件查询** keeps both shortcuts and the user's chat history available. Organization approval and project query access still apply. Press Tab to search the project. Ordinary chat and model analysis require a configured provider. A missing reply is recovered by reading the saved turn, without submitting the question again.

In a disposable lab with `--chat-fixture`, the label **本地模拟模型** identifies the test model. Choose **测试中文对话** in a new conversation, then send `请继续第二轮测试`. The fixture checks specific prompts and returns fixed replies. It does not call a provider. The event counts still come from the project.

Each application host can run its own internal gateway. Build or install the local `private-posthog-ai-gateway:local` image on both hosts when you enable it. Omit `--ai-config` to leave it disabled. To opt in, store a JSON file outside the checkout with owner-only permissions on the two application hosts and pass `--ai-config "$HOME/.config/posthog-deploy/ai.json"` to each app render command.

```json
{"provider":"qwen","model":"qwen-plus","api_key":"replace-with-provider-key"}
```

Keep the AI file at mode 0600, owned by the account rendering the configuration. Use a regular file with the three required fields above. Add `"thinking": "enabled"` or `"thinking": "disabled"` only if the selected model supports that mode. Leave the field out to keep the provider default. This applies to chat and scheduled reports. The gateway maps the setting to Qwen's `enable_thinking` or to `thinking.type` for DeepSeek and Zhipu. Some models require thinking. Private chat and scheduled AI reports both request streaming output, including for [Qwen models that require it](https://help.aliyun.com/zh/model-studio/deep-thinking). Only answer text is used. A report needs a complete response with a normal stop. An incomplete stream, a refusal or a tool call cancels that generation attempt. Rebuild the gateway on both app hosts before using the setting.

For new installations, `init-config` creates a different `private_ai_tokens` entry for each app host. Reuse the same endpoints file across renders. An older installation without this field generates a temporary gateway token on every render. To keep credentials stable, set `private_ai_tokens` to an object with keys `app-1` and `app-2`, each holding an independently generated 32-byte secret in lowercase hex. During rotation, drain one CLB backend at a time and update that host's gateway and clients together. The gateway's health check runs locally without contacting the provider. Verify model access separately.

To offer additional models, set `routes` to a comma-separated string of up to 32 distinct `provider:model` pairs without spaces. Each model name can contain 1 to 96 letters, digits, dots, underscores or hyphens. For example, a DeepSeek deployment with `"routes": "deepseek:deepseek-chat,qwen:qwen-plus"` needs an independent `qwen_api_key` in the same private file. Supply exactly one `<provider>_api_key` for each additional provider. Keep the default key in `api_key`. Use only models approved for the data. Deploy the updated gateway and matching application settings on both hosts before selecting a route in the console. Reassign organizations before removing a route. Unavailable managed routes block new calls.

For OpenAI, set `provider` to `openai` and choose a [Chat Completions model](https://developers.openai.com/api/docs/models/gpt-4.1-mini) such as `gpt-4.1-mini`. Omit `thinking` whenever OpenAI is the default or an alternate provider. The gateway sets `store` to `false` and sends requests to `https://api.openai.com/v1/chat/completions`. To check event counts without sending them to OpenAI, use `/events` or `/事件` in private chat.

Select one of `deepseek`, `qwen` (Beijing), `zhipu` or `openai` and a model enabled for that account. The gateway selects the configured default for ordinary requests and accepts only listed `managed:` routes for organization overrides. It passes through messages, tool arguments and streamed responses. Only enable this if the selected provider may receive the data in prompts. The provider may bill for requests. The generated Compose file contains the provider key. Keep it private. No gateway port is published. The gateway accepts the local bearer token from web, worker and temporal-django-worker. It does not implement Anthropic Messages, Responses, embeddings, quotas or the full PostHog AI assistant.

Once the organization approves AI processing, private chat sends conversation text and shared project memory to the configured provider. Conversations belong to one user in one project. Each user can send up to 10 new messages per minute. Reconnecting or retrying the same message with the same conversation and trace ID does not count again. Project administrators can edit the shared memory. The prompt includes up to 5,000 characters of it, keeping both ends when the text is longer. Everyone with chat access to the project can use that context, so keep secrets out of it. Without a model, the home input searches the project.

In private chat, members with query access can request local event reports. `/events 7d` shows daily counts for all events. Add an exact event name after the range to filter, as in `/事件 2天 signup`. The report stays in the private conversation. It uses 1 to 31 calendar days in the project time zone, including today up to query time. Each day reports events and distinct IDs separately. A person may have several IDs.

Use `/compare 7d signup` or `/对比 7天 signup` to compare the last seven complete days against the seven days before them. Comparisons exclude today, group by project time and deduplicate IDs across each whole period. The change shows the absolute difference and the percentage when the earlier count was positive. Both periods use the same event filter.

The chat also recognizes local requests such as `最近7天的事件趋势`, `对比最近7天的“signup”事件量` and `Show daily event counts for the last 7 days`. Use slash commands for sensitive queries. Ordinary chat sends unrecognized text to the provider.

To request a model interpretation of daily counts, use `/analyze 7d signup` or `/分析 7天 signup`. To interpret a comparison, use `/analyze-compare 7d signup` or `/对比分析 7天 signup`. Put your question on the next line. The provider receives the question and dated counts. The application omits the event filter, individual IDs, properties, past messages and project memory from that request. Leave identifying information out of your question. Ordinary chat excludes earlier reports and their analysis turns. The model cannot issue queries or modify project data.

### Schedule AI reports

Configure the same provider and model on both application hosts. Once your organization approves AI data processing, open Subscriptions and choose an AI report. Email requires a sender and a mail transport. Slack requires an integration. Teams requires a supported webhook. Pausing an existing report remains possible if the provider is offline. Resuming a paused report normally triggers an immediate delivery.

The worker compares all event counts and unique people in two consecutive windows. It also lists the 50 most frequent current events and up to 50 events that stopped arriving, ranked by previous volume. To include one named event outside the top 50, end the prompt with `event "checkout_completed"` or `事件“支付完成”`. The worker requests that event’s counts for the same two periods with the creator’s query permissions. Fixed day ranges follow project time. The default window starts at the previous scheduled report's cutoff, or uses the subscription frequency on the first run. Manual tests leave this cutoff unchanged.

The provider receives the question, event names, counts and selected insight summaries. A report can include up to 20 insights across its selected dashboards and insights. Saved insights retain their own date ranges. Generic table results contribute only a row count. The model writes a text report using these figures. It cannot run arbitrary queries or produce chart images. Check important conclusions against the project data.

The worker checks organization approval, the creator's query and resource permissions, and the target before sending. Changes during generation can invalidate that delivery. Retries reuse the saved answer for the same delivery. Review delivery history after a provider outage or a permission change.

## Before production

Test a synthetic event from capture through Kafka and ClickHouse to the UI, then verify batch exports and replay. Repeat with a failed CLB backend, a stopped broker and a stopped replica in each shard, one fault at a time. Verify recovery and check for missing or duplicate events after every test. Exercise PostgreSQL promotion, cache failover, object storage recovery and scheduler handover separately. Verify a backup restore in an isolated network. Size compute and disks from measured load and retention before buying production capacity.

## Tencent Cloud validation environment

For the single-shard validation, use five temporary CVMs with private addresses in one VPC and a CLB for `lb` ingress. Place the three data nodes in separate zones and the two application nodes in at least two zones when testing zone loss. Size builders separately from the running services. Budget for current and previous images, the build cache, logs, replicated data and recovery headroom. A 150 GiB system disk shared by builds and all the lab services can fill during a rebuild. Monitor usage throughout each test. Account for retained snapshots and images when reviewing costs.

| CVM | Run | Persistent data |
| --- | --- | --- |
| `app-1` | Edge proxy/Caddy, web, capture, ingestion consumers, PersonHog, product and Celery workers, Celery beat | No PostHog database volumes expected; keep its private Compose and environment files backed up separately. |
| `app-2` | Same application services and Celery beat | No PostHog database volumes expected; keep its private Compose and environment files backed up separately. |
| `data-1` | PostgreSQL/Patroni, ClickHouse, the selected Kafka backend, ZooKeeper, etcd, Redis/Sentinel, flags Redis/Sentinel, Valkey/Sentinel, SeaweedFS, Temporal | Docker named volumes on a monitored data filesystem. |
| `data-2` | Same state services, as cluster members/replicas | Docker named volumes on a monitored data filesystem. |
| `data-3` | Same state services, as cluster members/replicas | Docker named volumes on a monitored data filesystem. |

Use the same Linux distribution release, Docker Engine, Compose v2, repository commit, VPC, and security-group rules on all five hosts. The repository does not provision CVMs, CBS disks, CLB, DNS, or Tencent Cloud credentials.

### Provision and prepare the hosts

1. Create one VPC and subnet. Create five temporary CVMs with private addresses and SSH access restricted to the operator's IP. Add a public CLB only for `lb` ingress. No extra CBS data disk is required for the first deployment smoke test.
2. Create security-group rules from `python3 -m tools.self_managed_deploy.cli plan --ingress lb`, `--ingress lb-source` or `--ingress direct`. Add the complete data-node mesh rules from the table below. Do not expose data ports to the public internet. Configure DNS according to the selected ingress mode.
3. For the first smoke test, use Docker's default `/var/lib/docker` on each system disk with sufficient headroom. Check free space during image builds and the event/query smoke test. If separately testing data-disk snapshots, attach CBS disks to data-1/2/3 and configure Docker `data-root` on those mounts using the optional steps below.
4. Install Git, Python 3, Docker Engine, and the Docker Compose v2 plugin on all five CVMs. For an Ubuntu or Debian image, follow Docker's [Engine installation guide](https://docs.docker.com/engine/install/ubuntu/) or [Debian guide](https://docs.docker.com/engine/install/debian/), then install `docker-compose-plugin` from Docker's package repository and verify `docker compose version`. Install the Compose plugin only after configuring the official Docker package repository.
5. Clone the same fork/repository on all five CVMs and check out one identical commit. Keep the commit fixed through the deployment and restore drill. The app renderer builds from this checkout, so each host needs the source tree and its build dependencies.
6. From a trusted operator host, generate `endpoints.json` and `app.env` once using the commands below. Transfer only the required private files to each CVM over an encrypted channel, set owner-only permissions, and do not put credentials in the Git repository or shell history.
7. Start the three data nodes, initialize Temporal schema/namespace once, then run the PostHog migration once from app-1 and start both app nodes. Use the sections below in order. Do not begin the restore drill until the normal deployment and end-to-end product smoke test pass.

During a host-failure drill, keep two of the three quorum members and at least one application host available. Verify capacity on the survivors and restore redundancy before the next fault.

### Optional dedicated CBS data disks

The shared data host pilot can use system disks for its first smoke test. The compact layout requires the configured data mounts. If you want to test recovery by detaching and reattaching data volumes, attach and initialize a CBS data disk to each data CVM. Follow Tencent's current [Linux data-disk initialization procedure](https://cloud.tencent.com/document/product/213/17487); identify the disk by its console ID/UUID and never format it by guessing a device name. Add its UUID to `/etc/fstab` mounted at `/mnt/posthog-data`, then configure Docker to store all named volumes on that mount:

```bash
sudo install -d -m 0755 /etc/docker /etc/systemd/system/docker.service.d
sudo tee /etc/docker/daemon.json >/dev/null <<'EOF'
{"data-root":"/mnt/posthog-data/docker"}
EOF
sudo tee /etc/systemd/system/docker.service.d/10-posthog-data-disk.conf >/dev/null <<'EOF'
[Unit]
RequiresMountsFor=/mnt/posthog-data
EOF
sudo systemctl daemon-reload
sudo mountpoint -q /mnt/posthog-data && findmnt /mnt/posthog-data && sudo systemctl restart docker && docker info --format '{{.DockerRootDir}}'
```

Run this before any Compose deployment when using the optional disks. Reboot once and confirm `findmnt` shows the CBS disk and `docker info` reports `/mnt/posthog-data/docker`. This keeps named Compose volumes on the disk that will be snapshotted and prevents Docker from starting before the required mount. The three data hosts must have stable private addresses; replace the example addresses in `cluster.json` with those addresses.

### Domain and ingress options

Choose exactly one ingress mode for both app nodes:

| Mode | DNS record | Routing and TLS | Limitation |
| --- | --- | --- | --- |
| `lb` | Product hostname to CLB VIP | CLB terminates HTTPS. The backend sees a load balancer IP and receives the client address in `X-Forwarded-For`. | Trust only the proxy source ranges. Caddy rejects other peers with HTTP 403 except for `/_readyz`. |
| `lb-source` | Product hostname to CLB VIP | CLB terminates HTTPS and preserves the client's source address. Caddy takes the address from the connection and ignores any client-supplied forwarding chain. | Requires private `app_addresses`, an empty trusted proxy list and network rules that prevent direct HTTP access to the origin. |
| `direct` | Create A records for both app CVM public IPs, or use a DNS provider that supports health-based failover. | Caddy on each app CVM terminates TLS; public TCP 80/443 reach the app nodes. | Ordinary DNS round-robin does not remove an unhealthy app node. |

In all three modes, Caddy lets browsers reuse JavaScript files named by `frontend/bin/stableChunkNames.mjs` for seven days. The rule applies to GET and HEAD responses with status 200 or 304 and the default one-hour public cache policy. A content change gives the script a new URL. Other files, including the SDK at a fixed URL, keep their existing cache policy.

On a self-managed installation with local features enabled and an empty `JS_URL`, a signed-in project homepage can reuse the build's module URLs and startup code from a versioned `/static/importMap-S*.js` file. The page still includes fresh user and project data as compact JSON. A build without the file keeps the map and startup code in the HTML. If the browser cannot load the file, it retries once with them inline.

During a rolling release, serve the new file on both app hosts before enabling the new manifest on either host. Keep the old files available until both hosts have switched. To compare download sizes, open the same project homepage with `?stable_chunks=inline` and then without it. This uses the same JavaScript chunks for both visits. The page removes the parameter after startup.

Check the address the backend actually sees. Tencent documents [client IP forwarding for IPv4 CLB](https://intl.cloud.tencent.com/zh/document/product/214/3728) for both short and persistent connections. In `lb` mode, Caddy parses the chain [from right to left](https://caddyserver.com/docs/caddyfile/options#trusted-proxies-strict). Use a listener that appends or overwrites the client address. A health-check source is separate from the list of proxies allowed to provide identity headers.

In both CLB modes, forward HTTPS requests only to the two private port 80 listeners. Redirect public HTTP to HTTPS at the CLB. Set the product hostname on backend requests and health checks. Use `GET /_readyz?role=origin` with expected status 200. Allow the [configured health-check source](https://cloud.tencent.com/document/product/214/65860) in the security group. Caddy sends the configured hostname, HTTPS scheme, port 443 and a single client IP to upstream services. Keep data CVMs private.

For an existing cluster, upgrade both app hosts before changing the CLB path. Check each private listener with the product Host header first. The origin check requires PostgreSQL, cache, readable frontend files and a 200 from the local event capture process at `/_readiness`. A timeout, redirect or draining process fails the check. Use `/_readyz?role=web` to isolate web failures. Verify delivery to Kafka and ClickHouse separately with test events.

Both CLB modes run a second internal event capture process on each app host. It uses the same image and broker configuration, with no published ports. Caddy prefers the primary and routes to the standby during the CLB detection window. Each event request goes to one process. If the connection fails before sending the request, Caddy can dial the other process. The [retry matcher](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy#load-balancing) limits retries after a successful connection to OPTIONS. A disconnected client may still need to retry with the original event ID. Upgrade the two capture processes one at a time.

## Prepare configuration

Check out the same PostHog commit on every host. Use one absolute checkout path throughout the cluster. Generated Compose files reference that path. Keep the generated credentials private.

For the shared data hosts in the multi-shard pilot, choose `cluster.multi.example.json` for two shards or `cluster.example.json` for one. Use [the compact sequence](#prepare-a-compact-release) for dedicated Kafka and infrastructure hosts. Copy the selected file to your private deployment directory, then replace the sample app and data addresses with private IPv4 addresses. Use unique IDs and names across hosts. Include the app and data clients in the private CIDRs allowed to access PostgreSQL.

New event, log, trace and metric topics use one partition per configured ClickHouse host by default. This applies to `events_plugin_ingestion`, `clickhouse_events_json`, `logs_ingestion`, `clickhouse_logs`, `ingestion-traces`, `clickhouse_traces`, `metrics_ingestion` and `clickhouse_metrics`. Set `service_environment_overrides.kafka-init.KAFKA_EVENT_PARTITIONS` in the endpoints JSON before initial setup to tune parallelism. Other topics default to one partition. Rerunning initialization does not repartition existing topics. The Kafka health check reports `signal_partition_warnings` for signal topics with fewer partitions than the main event topic. Review these warnings before changing a live cluster. Check actual partition assignments, consumer lag and broker load before increasing traffic.

The shared data host examples keep Kafka events for one hour, matching the Hobby Compose default. Set `kafka_retention_ms` to a longer value if the deployment needs a longer recovery window and has enough broker disk capacity.

Generate service credentials once on a trusted machine:

```bash
install -d -m 700 "$HOME/.config/posthog-deploy"
cp -n tools/self_managed_deploy/cluster.multi.example.json "$HOME/.config/posthog-deploy/cluster.json"
```

Inspect and edit the copied file before generating credentials. The following commands apply to a fresh cluster only.

```bash

python3 -m tools.self_managed_deploy.cli init-config \
  --cluster "$HOME/.config/posthog-deploy/cluster.json" \
  --domain posthog.example.com \
  --trusted-proxy-cidr 10.20.0.30/32 \
  --output "$HOME/.config/posthog-deploy/endpoints.json"

python3 -m tools.self_managed_deploy.cli init-env \
  --endpoints "$HOME/.config/posthog-deploy/endpoints.json" \
  --output "$HOME/.config/posthog-deploy/app.env"
```

For `lb`, add one `--trusted-proxy-cidr` argument for each trusted proxy network. Use canonical network prefixes or individual addresses. Omit the argument for `lb-source` and `direct`. Use the chosen `--ingress` mode on both hosts. For per-host rendering, copy `endpoints.json` to every data and application host and the same `app.env` to both app hosts. Do not run `init-config` or `init-env` again for an existing deployment. Keep its existing secrets.

Set `ENCRYPTION_SALT_KEYS` in the shared `app.env`. Keep the same ordered list of private 32-byte keys on both hosts. The renderer shares this list with the Django workers, plugins and log transformations. The metrics worker receives no field keys. Keep Temporal payload and workflow keys separate. Before updating a deployment that used different keys on different workers, preserve its backup and key history. Run `python manage.py audit_encrypted_field_keys --samples 0` with the existing web configuration and resolve unreadable fields before a rollout. Changing configuration cannot repair old encrypted rows.

### Prepare and verify a configuration release

On a trusted Linux machine with matching checkout and GeoIP paths, you can render both application hosts and all data hosts together. Use the existing private inputs. Include `--ai-config` only for an approved provider. The command checks every Compose file, including optional profiles, without starting any services.

```bash
ROOT="$HOME/.config/posthog-deploy"
python3 -B -m tools.self_managed_deploy.config_release prepare \
  --cluster "$ROOT/cluster.json" --endpoints "$ROOT/endpoints.json" \
  --env-file "$ROOT/app.env" --ingress lb --geoip-directory "$ROOT/share" \
  --directory "$ROOT/release-1"
```

Use a fresh output directory outside the checkout. A complete set has a `release.manifest.json` written after the last preflight. Keep the printed SHA-256 separately. Distribute the manifest and only the intended node's JSON file over a private channel. The rendered JSON contains credentials. Use mode 0700 on the destination directory and 0600 on files.

On each Linux target, set `NODE` to its assigned name and `RELEASE_SHA256` to the independently recorded digest. The host check requires `iproute2`. It rejects a mismatched address before calling Compose.

```bash
ROOT="$HOME/.config/posthog-deploy"
python3 -B -m tools.self_managed_deploy.config_release verify \
  --directory "$ROOT/release-1" --node "$NODE" --on-host \
  --manifest-sha256 "$RELEASE_SHA256"
```

Omit `--on-host` only for offline staging checks. Verify the selected source revision and image bundle separately. Use the verified JSON path for the operations below and skip their rendering steps. The release command leaves infrastructure, images, credentials and data in place.

### File downloads and batch export staging

The Temporal worker uses a dedicated key to stage batch exports in `posthog-stage`. Each ClickHouse host uses its own loopback router on port 18334 for stage uploads. The router's readiness endpoint listens on loopback port 8405. Keep both ports private. The application signs downloads in `posthog-files` using the public HTTPS origin without a bucket suffix. Caddy serves the signed files through that origin.

Fresh credentials include `batch_export_stage_access_key_id` and `batch_export_stage_secret_access_key`. For an older test installation, generate a separate pair with 20 and 32 random bytes respectively, encoded as hexadecimal. Add only the missing entries to the shared private endpoints file. Preserve all existing keys. Roll the storage nodes and verify the stage key against each before updating workers. It must read the staging bucket and receive HTTP 403 on the files and replay buckets.

Keep `POSTHOG_WEED_MASTER` as the address for the bootstrap shell. Passing `WEED_MASTER` to the server can hide the master's nested settings and prevent a new directory from getting its first writable volume. The entrypoint accepts the old name and removes it before starting SeaweedFS. The master allocates two logical volumes at a time with two copies each. The filer uses `volumeGrowthCount=0` and replication `001`. A nonzero growth count in older rules can keep allocating empty volumes.

On an existing deployment, back up the filer configuration and review the root, bucket, batch export and replay rules. Upgrade each storage node in turn. Verify the first write to a new retention period and reads through each node. Before changing a fixed growth count to zero, check the master's configuration and preserve each prefix, replication, TTL and all other settings. Verify the saved rules through all three filers and rotate the active master to clear cached counts. Check volume counts over several five-minute cycles. Startup preserves existing rules and never reclaims volumes.

New recordings under `posthog/session_recordings/` inherit the period in their path. The folders `30d`, `90d`, `6m`, `1y` and `5y` correspond to 30, 90, 180, 365 and 1,825 days. The six-month rule uses `180d` because SeaweedFS interprets a lowercase `m` as minutes. The local feature catalog advertises 60 months so the picker offers all five periods. Existing objects keep their previous TTL. Verify object metadata and a real recording through the playback API.

New objects under `batch-exports/` in the staging and files buckets receive a two-day storage TTL. The rule leaves older objects untouched. Review existing rules and retention separately before removing anything.

Keep generated files outside the repository. Restrict access to the directory and files because the Compose files contain database and storage credentials.

## Start the data services

On each data host, render its own Compose file. The example paths below assume the repository checkout is at the current directory. Start the base Compose stack on all three data hosts at the same time. etcd and Patroni need a quorum, so a single host can remain waiting for the other two:

```bash
python3 -m tools.self_managed_deploy.cli render-data-node \
  --cluster "$HOME/.config/posthog-deploy/cluster.json" \
  --endpoints "$HOME/.config/posthog-deploy/endpoints.json" \
  --node data-1 \
  --output "$HOME/.config/posthog-deploy/data-1.json"

python3 -m tools.self_managed_deploy.operations preflight --compose "$HOME/.config/posthog-deploy/data-1.json"
python3 -m tools.self_managed_deploy.operations build --compose "$HOME/.config/posthog-deploy/data-1.json"
```

For a fresh Apache Kafka installation, complete [storage initialization](#select-the-kafka-backend-for-a-new-cluster) on the three broker hosts before starting services. Skip this step for Redpanda and dedicated ClickHouse hosts.

```bash
python3 -m tools.self_managed_deploy.operations up --compose "$HOME/.config/posthog-deploy/data-1.json"
```

Use `data-2` and `data-3` as the node name and Compose file on the other hosts. After PostgreSQL has elected a primary and all three nodes are running, initialize the Temporal schemas once on data-1:

```bash
python3 -m tools.self_managed_deploy.operations temporal-init --compose "$HOME/.config/posthog-deploy/data-1.json" --yes
```

Start the Temporal server on data-1 first and wait for it to become healthy. It initializes shared cluster metadata. Then start the other two servers on their respective hosts.

```bash
python3 -m tools.self_managed_deploy.operations up --compose "$HOME/.config/posthog-deploy/data-1.json" --temporal
python3 -m tools.self_managed_deploy.operations up --compose "$HOME/.config/posthog-deploy/data-2.json" --temporal
python3 -m tools.self_managed_deploy.operations up --compose "$HOME/.config/posthog-deploy/data-3.json" --temporal
```

Then create Temporal's default namespace once on data-1:

```bash
python3 -m tools.self_managed_deploy.operations temporal-namespace-init --compose "$HOME/.config/posthog-deploy/data-1.json" --yes
```

## Start the application services

Place a valid `GeoLite2-City.mmdb` on each app host in the directory passed to `--geoip-directory`. Use a regular file with mode 0644 so the unprivileged containers can read it. You can also provide `GeoLite2-City.json` there. Preflight checks these files before startup. The default location is `share/` in the build context.

On each app host, render a local Compose file with the same endpoint and environment files. Choose `direct` when DNS points to the app hosts, or `lb` when DNS points to a load balancer.

```bash
python3 -m tools.self_managed_deploy.cli render \
  --endpoints "$HOME/.config/posthog-deploy/endpoints.json" \
  --env-file "$HOME/.config/posthog-deploy/app.env" \
  --ingress lb \
  --geoip-directory "$HOME/.config/posthog-deploy/share" \
  --node app-1 \
  --output "$HOME/.config/posthog-deploy/app-1.json"

python3 -m tools.self_managed_deploy.operations preflight --compose "$HOME/.config/posthog-deploy/app-1.json"
python3 -m tools.self_managed_deploy.operations build --compose "$HOME/.config/posthog-deploy/app-1.json"
```

On app-1, run the migrations and one-time initializers once. Temporal must be running and its namespace must exist before this command registers PostHog search attributes:

```bash
python3 -m tools.self_managed_deploy.operations migrate --compose "$HOME/.config/posthog-deploy/app-1.json" --yes
```

The migration step registers the subscription schedule on the Django worker queue. It checks for due insight, dashboard and AI report deliveries on the hour and half hour. Each scan selects only subscriptions whose delivery time has arrived. Creating a subscription shortly before its first scheduled time keeps that first delivery, even when it has only one occurrence. A custom start time between slots waits until the next scan. Manual deliveries remain immediate. Reapplying the schedule keeps an operator pause in place and does not trigger a delivery. Configure the delivery transport separately. On an existing installation, verify the active recipients and the next due dates before applying the schedule.

For a read-only check, run `docker compose -f "$HOME/.config/posthog-deploy/app-1.json" exec -T web python manage.py local_subscription_schedule` after startup. It checks the workflow, queue, zero-minute lookahead and upcoming half-hour scans. A missing, paused or misrouted schedule fails the check. On the first app host, use the same command with `--apply` to install or reconcile the schedule.

Then start the app services on both app hosts:

```bash
python3 -m tools.self_managed_deploy.operations up --compose "$HOME/.config/posthog-deploy/app-1.json"
```

Render and run the corresponding commands with `--node app-2` and `$HOME/.config/posthog-deploy/app-2.json` on app-2. Both schedulers compete for the same RedBeat lock through the Redis routers. Keep both routers pointed at the same Redis group and database. Check that only one scheduler publishes, stop the lock holder in staging, and verify that the other takes over after the lease expires. Repeat during a Redis promotion and check for duplicate deliveries. Redis failover can lose a lock, so tasks must tolerate retries. The legacy `--scheduler` option only affects older configuration files.

For direct ingress, DNS should direct traffic to both app hosts. DNS records do not provide health-based failover. For load balancer ingress, terminate HTTPS on the load balancer, forward HTTP to app-host port 80, and health-check `/_readyz?role=origin` on port 80. This mode leaves app port 443 unused. The lab checks every 3 seconds with a 2-second timeout and requires four consecutive failures before removing an origin. Tune CLB thresholds against the duration of a real election and the outage budget. Check that the original session survives while either host is unavailable.

The Redis, flags Redis and Valkey routers wait for a primary with at least one replica within the configured lag limit. Full cluster health requires two such replicas. Celery workers reconnect on channel errors during a promotion. Only the current RedBeat lock holder installs the static schedule or dispatches tasks. Both schedulers recheck their lock after a lost connection.

During PostgreSQL or cache promotion, the local routers hold new connections for up to 15 seconds when no primary is visible. They reject ambiguous elections and close connections to a demoted server. A request already in flight can still fail. Caddy retries a failed `GET /api/users/@me/` once on upstream HTTP 500, 502, 503 or 504. This rule excludes writes.

The private Node services check `/_ready` on their local HTTP port. With `SELF_MANAGED_REDIS_FAILOVER=true`, a required Redis client allows 15 seconds for an election from the first error. It resets its error count when Redis is ready again. A connection that continues to fail beyond the grace period and the ten-error limit can still stop the process. Check the Kafka group membership and offsets as well as the readiness endpoints after a promotion.

### Update cache router configuration

Use this procedure for a configuration change on the Redis, flags Redis or Valkey HAProxy service with the same local image. Start with a healthy cluster and keep the other application host serving traffic. Update the private manifest, then preview the affected routers.

```bash
APP="$HOME/.config/posthog-deploy/app-1.json"
python3 -B -m tools.self_managed_deploy.cache_rollout --compose "$APP"
```

Drain this host at the CLB and wait for active requests to finish. Run `python3 -B -m tools.self_managed_deploy.cache_rollout --compose "$APP" --apply`. The command adds a healthy instance of each affected router at the same service name, replaces the previous instance and checks that at least one router stayed up through the change. It scales back to one instance per service. Established connections can still close. Check session reads, cache writes and worker health before returning the host to the CLB. Repeat on the other host.

In a dual app lab the command drains the selected stack through the private lab load balancer. Use `--second` to select the second stack. Add `--sudo` for non-interactive Docker access. After an interruption, keep traffic on the peer, inspect the containers and resolve any failed health checks. Rerun the preview and `--apply` with the same manifest and stack. The command accepts one or two healthy instances per router and restores the lab route on success.

### Roll a Django image on one application host

Use this command for a prebuilt application image with the same Compose configuration and a backwards-compatible database schema. Keep the other app host healthy and in the load balancer. Finish the rollout on this host before building or deploying on the other. The command has no migration step. Run the migration procedure separately when needed and confirm that the previous image still works with the schema.

Build `private-posthog-app:local` on the target host or load a verified image under that tag. Keep capacity for one extra web process and one spare address in the private ingress network. The check compares the four running application containers and Caddy against Compose, compares the active Caddy configuration to its file and probes the current web process. The first command below is a dry run.

```bash
APP="$HOME/.config/posthog-deploy/app-1.json"
python3 -B -m tools.self_managed_deploy.rollout --compose "$APP"
python3 -B -m tools.self_managed_deploy.rollout --compose "$APP" --apply
```

The command starts a temporary web process with no published ports. Once that process passes readiness and the local image checks, Caddy sends web requests to its private IP. Capture and streaming keep their existing routes. Compose replaces web, the Celery worker, the Temporal Django worker and Celery beat. The command checks image IDs, restart counts and readiness, restores the original routes and stops its temporary process. Allow enough time for in-flight requests with `--drain-seconds` (default 30). Long-running requests and streams can still disconnect. Verify sessions, capture, queues and task execution after the change.

An image change retains the previous image under a unique local tag. On a replacement failure, the command tries to restore that image and the original routes. Leave the manifest, image tags and Caddy configuration unchanged during a rollout. If interrupted, check the recovery file next to the manifest and run `python3 -B -m tools.self_managed_deploy.rollout --compose "$APP" --recover`. The recovery command checks the release identity and running routes before taking action. Keep the temporary process running if recovery fails. Inspect container health and Caddy before retrying. Recovery only covers the local app services.

To rehearse a same-image restart in the isolated dual app lab, use the private lab `app.json` with `--apply --recreate`. Select the second stack with `--second`. Add `--sudo` when Docker requires non-interactive sudo. Check the other origin, live session and project query results throughout the exercise.

## Configure network access

Print the machine-readable port plan with:

```bash
python3 -m tools.self_managed_deploy.cli plan --ingress lb
```

Allow these TCP connections in the host firewall or cloud security groups. These are destination ports on the receiving hosts:

| Source | Destination | TCP ports | Purpose |
| --- | --- | --- | --- |
| Public clients | Load balancer | 443; optionally 80 | HTTPS ingress. Also open 80 on the load balancer only if it redirects HTTP to HTTPS. |
| Load balancer | Both app hosts | 80 | HTTP forwarding and `/_readyz?role=origin` health checks. Allow only the load balancer's source ranges. |
| Public clients | Both app hosts, direct mode only | 80, 443 | Caddy HTTP and HTTPS ingress. Do not use this rule in load balancer mode. |
| Both app hosts | Both app hosts | 50053 | PersonHog leader traffic within the private network. |
| Both app hosts | All data hosts | 2379, 5433, 6379-6381, 7233, 8008, 8123, 8333, 9000, 9092 | etcd, PostgreSQL, Redis, flags Redis, Valkey, Temporal, Patroni checks, ClickHouse, S3 and Kafka. |
| All data hosts | All data hosts | 2181, 2379, 2380, 2888, 3888, 5433, 6379-6381, 6933-6935, 6939, 7233-7235, 7243, 8008, 8084, 8123, 8333, 8888, 9000, 9009, 9092, 9333, 18084, 18333, 18888, 19333, 26379-26381 | Coordination, database replication and failover, broker and storage replication, and Temporal cluster membership. |
| Three broker hosts | Three broker hosts | 9093 for Apache Kafka or 33145 for Redpanda | KRaft controller traffic or Redpanda replication. |

Use `cli plan --ingress lb --cluster "$HOME/.config/posthog-deploy/cluster.json"` to include the selected backend and shard layout. The port plan is based on the current generated service configuration and the upstream service port settings. Temporal uses separate gRPC and membership ports for its internal services, so opening only 7233 between the data hosts is insufficient. Keep data ports private; do not expose them to the public internet. SSH and provider-management access are separate rules and are not included here. This port list has not yet been exercised across real hosts, so verify it during the first isolated deployment before applying it to production.

## Back up and restore the test cluster

The generated data-node Compose files use Docker named volumes. On the first smoke test these live under Docker's default `/var/lib/docker` on each data CVM's system disk. Keeping Docker `data-root` on a dedicated CBS disk is an optional alternative. Keep the matching PostHog commit, rendered Compose files, endpoint credentials, environment files, and node/IP mapping in a separate encrypted location. Snapshots contain secrets and data; restrict their IAM access and retention.

### Create a coordinated cold snapshot

This procedure deliberately stops ingestion and database writes. Schedule a maintenance window and use a separate trusted operator host with SSH access to the application and data hosts. Run the commands against each host's private Compose file:

1. Record the exact Git commit, the names and private IPs of all data nodes, including dedicated ClickHouse nodes, each data CVM ID and system-disk ID, and the location of the encrypted deployment configuration. If using optional CBS data disks, record those disk IDs too.
2. Stop both application stacks so they cannot accept new events or write to state services:

   ```bash
   python3 -m tools.self_managed_deploy.operations status --compose "$HOME/.config/posthog-deploy/app-1.json"
   docker compose -f "$HOME/.config/posthog-deploy/app-1.json" down
   docker compose -f "$HOME/.config/posthog-deploy/app-2.json" down
   ```

3. On each data host, capture status and stop the stack. Do not add `-v`; named volumes must remain on disk:

   ```bash
   python3 -m tools.self_managed_deploy.operations status --compose "$HOME/.config/posthog-deploy/data-1.json"
   docker compose -f "$HOME/.config/posthog-deploy/data-1.json" down
   sync
   ```

   Repeat on `data-2`, `data-3` and each additional ClickHouse host (`ch-4` through `ch-6` for two shards). Confirm every stack is stopped and run `sync` on each data host. Shut down all data CVMs before taking system-disk snapshots. For optional CBS data disks, keep the CVMs off while snapshots are created. This produces a coordinated cold recovery point. Tencent warns that snapshots do not include unflushed application or operating-system buffers; see [CBS snapshot consistency guidance](https://cloud.tencent.com/document/product/362/5755).

4. In the CBS console, create and label one snapshot for each data CVM system disk (or each optional CBS data disk) with a shared run identifier. Record the snapshot-to-node mapping and completion time. For system-disk snapshots, create a [custom image](https://cloud.tencent.com/document/product/213/4942) from each data node's system-disk snapshot so it can be used to launch an isolated CVM.
5. Start the data CVMs, then start the data Compose stacks on all three hosts with `python3 -m tools.self_managed_deploy.operations up --compose "$HOME/.config/posthog-deploy/data-N.json" --temporal` (replace `N` with 1, 2, and 3). On dedicated ClickHouse hosts, use each host's `ch-N.json` and omit `--temporal`. Wait for all replicas of every shard to recover, then start app-1 and app-2 with the documented `operations up` command. Confirm the application is serving and the CLB reports both backends healthy.
6. Record the maintenance duration and the snapshot IDs. Set a retention/expiry policy in the console. Snapshots in the same account and region are not protection against account or region loss; production recovery needs a separately controlled off-region/off-account copy and a tested retention policy.

This is a cold, full-disk backup, not a database-native logical export. It does not provide a 15-minute RPO while running and the coordinated stop causes downtime. Do not describe it as PITR. The actual recovery point is the recorded time at which all data-host snapshots completed while every application and data container was stopped.

### Restore drill in an isolated network

Never attach restored cluster disks while the original cluster can still write to its data. Use an isolated VPC/security group with no route from production and block public ingress.

1. For the no-extra-disk smoke-test path, launch one fresh temporary CVM per data host from the custom images made from the corresponding system-disk snapshots, in an isolated VPC using the same private CIDR and node IPs as the original cluster. For the optional dedicated-disk path, create one new CBS disk per data host from the corresponding snapshots and attach each to a fresh CVM, then mount each at the same Docker `data-root`. Do not run `docker compose down -v`, initialize empty volumes, or run migrations against the restored data.
2. Check out the recorded repository commit on each CVM. Restore the matching private deployment files with the original node identities, shard order, private addresses and service credentials, including all additional ClickHouse hosts. Keeping the same private addresses avoids changing the cluster membership addresses stored in the restored data.
3. Start the data services on the three restored quorum nodes with `python3 -m tools.self_managed_deploy.operations up --compose "$HOME/.config/posthog-deploy/data-N.json" --temporal` (replace `N` with 1, 2, and 3). Start each additional ClickHouse host with its own `ch-N.json` and no `--temporal`. Verify PostgreSQL primary/replica state, ClickHouse replicas, Kafka brokers and any KRaft controllers, Redis/Valkey Sentinel, SeaweedFS, and Temporal before starting the app hosts. A passing container health check alone does not prove cluster consistency.
4. Start app-1 and app-2 in the isolated network. Check login, project access, event ingestion, user identification, query results, dashboards, and any enabled replay/flags features. Compare event IDs and dashboard/query results with the pre-backup record.
5. Record time-to-service, data checks, failed steps, and the actual recovery point. Review the recovery evidence and account for the remaining isolated CVMs, disks and snapshots.

Use the cold restore drill to validate the entire deployment. The isolated logical test below covers selected databases and event tables only. PostgreSQL point-in-time recovery, full ClickHouse backups, Kafka replay and recovery of object storage still require separate verification.

### Check the disposable cluster lab

Use a private Linux test host. Set `LAB` to a new directory outside the checkout and `PROJECT` to `posthog-cluster-lab` with an optional numeric suffix. Keep this project name for every data Compose command. Render the disposable lab before starting any services.

```bash
python3 -B -m tools.self_managed_deploy.cluster_lab --directory "$LAB" --with-state
python3 -B -m tools.self_managed_deploy.app_lab --directory "$LAB" --data-project "$PROJECT" --build-manifest
python3 -B -m tools.self_managed_deploy.operations build --compose "$LAB/builds.json"
python3 -B -m tools.self_managed_deploy.app_lab --directory "$LAB" --data-project "$PROJECT" \
  --dual-app --exercise-restarts --chat-fixture --report-export
```

To run a second disposable lab on the same test host, choose a different numbered data project, a different directory and two unused private IPv4 /24 networks. For example, use `--subnet 10.40.1.0/24` for the initial data render and `--data-project posthog-cluster-lab9 --app-subnet 10.40.2.0/24` for the application render. This gives the app its own Compose project `posthog-app-lab9`. Let Compose read that name from `app.json`. Keep the default project name for existing app manifests. The labs still share a kernel, image tags, RAM and disk capacity.

Use `builds.json` only to build or package images. It contains one build per local image. Use `compose.json` for the data services and `app.json` for the applications. Provide the GeoIP database in `$LAB/share`. Load the data images before starting the base services. The following command keeps existing containers, waits for the three replicated data stacks and both ClickHouse shards, and checks the six local staging routers used by file exports. It leaves Temporal and initialization jobs stopped on a fresh lab.

For an Apache Kafka lab, add `--kafka-backend apache` to the initial `cluster_lab --with-state` command. Make the pinned Kafka image available on the lab host. Before starting the base services, run `python3 -B -m tools.self_managed_deploy.cluster_lab --directory "$LAB" --format-kafka "$PROJECT"` once. The lab initializes six independent volumes. The `cluster_probe --exercise-failover` drill stops one broker, the elected controller and each preferred ClickHouse writer in separate steps. It checks the new controller epoch and the event data through the surviving coordinators.

```bash
python3 -B -m tools.self_managed_deploy.cluster_lab --directory "$LAB" --start-base "$PROJECT"
```

After confirming PostgreSQL has a primary, initialize Temporal in order.

```bash
docker compose -p "$PROJECT" -f "$LAB/compose.json" --profile init run --rm --no-deps -T temporal-schema-setup-1
python3 -B -m tools.self_managed_deploy.cluster_lab --directory "$LAB" --start-temporal "$PROJECT"
```

The second command waits for the first Temporal server before starting its peers, then ensures the default namespace exists. Repeating it keeps existing containers. Migrate both shards before the cluster probe. Start both application stacks after the cluster probe. Use a dedicated test project with replay enabled and private administrator credentials. Both stacks need the same internal lab CA. Set `LB_IP` to the internal load balancer address. Add `--sudo` to the probes for non-interactive Docker access if needed.

Run this probe in a quiet six-node lab. It publishes 60 synthetic events across all six partitions, inspects the new event replication entries in ZooKeeper and compares the event IDs and identities on all three copies of each shard. It also queries the main event table through every available coordinator. Other event writes during the same interval can affect the writer check.

```bash
python3 -B -m tools.self_managed_deploy.cluster_probe --directory "$LAB" --project "$PROJECT"
```

Add `--exercise-failover` to stop and restore a broker and each preferred event writer in turn. The surviving writers on the affected shard can also serve reads while its first replica is unavailable. The two nine-day tables keep their separate primary-preferred query route. Before the next fault, the probe waits for all coordinators to clear [cached replica errors](https://clickhouse.com/docs/operations/system-tables/clusters) on preferred routes. Check `recovering_preferred_routes` and `max_route_recovery_seconds` even after replication catches up.

```bash
python3 -B -m tools.self_managed_deploy.restore_probe --directory "$LAB" --project "$PROJECT"
python3 -B -m tools.self_managed_deploy.app_probe --directory "$LAB" --project "$PROJECT" \
  --lab-address "$LB_IP" --livestream --temporal --file-export --failover
python3 -B -m tools.self_managed_deploy.data_host_probe --directory "$LAB" --project "$PROJECT" \
  --lab-address "$LB_IP" --node 1 --exercise-failover
```

For a browser smoke test, load the JavaScript SDK from the lab, send a pageview and a named event, then identify a synthetic user and send a second named event. Check the saved properties and confirm both distinct IDs resolve to the same person. Use `opt_out_useragent_filter: true` only in a headless test harness. Let the SDK send its batch before destroying the browser context.

If sign-in immediately navigates away, keep the SDK's normal persistence and call `posthog.identify` on the signed-in page when the user ID is available. Test the actual redirect and verify the `$identify` event separately. Receiving the other events does not confirm that the browser sent the identity change.

Add `--capture-failover app-1` to `app_probe` in a freshly rendered dual lab. Repeat with `app-2` after recovery. The drill stops only the selected primary event capture process. It checks that the standby accepts a batch, that the load balancer removes the degraded origin and that the original login survives. After restarting the primary it requires a new batch on that process and reconciles the event IDs and identities across all six ClickHouse replicas. The lab adds the `X-Lab-Capture` response header to identify the serving process. The deployment template omits it.

The data host failover probe posts batches of six events through the HTTPS capture endpoint before, during and after shutdown. It records failed requests and the slowest response. While the services are offline it checks each event ID and identity in all three event tables. After recovery it checks every replica for missing, duplicated or changed events. These synthetic events stay in the test project.

Both application hosts also perform repeated strong reads of the same synthetic person during shutdown and recovery. The probe stops the first comparison before updating the person and checks the new version on both hosts before starting the second comparison. A single failed read, wrong identity, stale value or unexpected version fails the drill even if later reads succeed. It checks the active leader lease at each transition.

For a paired outage in the six-node lab, add `--paired-shard` to `data_host_probe --exercise-failover`. This also stops the ClickHouse replica and staging router at the same position on the second shard. Nodes 1 and 4 are both preferred writers. Pairs 2 and 5 or 3 and 6 are preferred readers. The probe checks new replication log entries and reads the entire batch through each surviving coordinator. It waits for preferred routes to recover before reporting success. Run one pair at a time in a quiet lab. The probe compares application container IDs, start times and restart counts while the pair is down and after it returns. It also schedules a single test task five seconds into the drill. A separate queue holds the message for inspection. The other scheduler's Redis route must show a live lease, exactly one reservation and one matching message during the outage and after recovery. The probe then removes the test schedule and its queue. When real-time cohorts are enabled, the same processor must upload a fresh checkpoint during the outage. The download check also looks up the new event in the project's event definitions. A successful query and zero Kafka lag alone cannot establish that the catalog was updated.

Add `--definitions` to `app_probe` to create a synthetic event and a numeric group property under `pilot_warehouse`. The check uses one group type slot on its first run. It edits only the new event and event property, verifies the owner and a shared tag, and waits for matching values on the three replicas of one shard. It runs a single filtered trend and reconciles it with 30 daily query counts on both definitions. It also tests bulk hide and verification, then runs the event list with the saved columns and checks the original region and identity. The synthetic events, tags, group type and catalog edits remain in the lab.

Add `--analytics` to `app_probe` or `data_host_probe` to capture 13 events for four people over three completed days in the project time zone. During a failover drill this runs while one service group is offline. The check reads back event IDs, properties and identities before recalculating trends, region breakdowns, a three-step funnel, retention, paths, stickiness and lifecycle. It leaves these synthetic events in the test project.

The file export check verifies all 18 event IDs in HogQL and in `distributed_events_recent` before submitting the download. The recent table can receive a row after it appears in the main table. The export uses the recent table’s insertion time and excludes the end of the requested window. The check compares each downloaded ID, identity, sequence and region with the original input.

The restore check uses private temporary archives in shared memory. It restores PostgreSQL offline and compares 11 application tables including dashboards, tiles and saved insights. A separate cohort database adds membership, sweeps, consumer progress and migration history. For each shard the probe restores the main and both recent event tables into offline ClickHouse containers and compares row digests, including duplicates. Use a small, idle lab with synthetic data on both shards.

To retain the verified logical archives, choose a new private directory outside the repository. Record the printed SHA-256 separately and set `SNAPSHOT_SHA256` from that trusted record when checking the saved files.

```bash
SNAPSHOT="$HOME/.config/posthog-deploy/lab-snapshot-1"
python3 -B -m tools.self_managed_deploy.restore_probe \
  --directory "$LAB" --project "$PROJECT" --save-to "$SNAPSHOT"
python3 -B -m tools.self_managed_deploy.restore_probe \
  --replay-from "$SNAPSHOT" --manifest-sha256 "$SNAPSHOT_SHA256"
```

Replay verifies the complete archive set and checksums before launching offline containers. Keep the exact database images locally available by ID. Treat archives as sensitive. The saved files use filesystem permissions without backup encryption. A same-disk copy cannot survive disk loss. This check covers selected data and supplies no coordinated recovery point across services.

Run the load probe on the Linux lab host with an existing synthetic admin and both apps running. Use the private load balancer address. Add `--sudo` if Docker requires it. Keep logs private.

```bash
umask 077
python3 -Bu -m tools.self_managed_deploy.load_probe --directory "$LAB" --project "$PROJECT" --lab-address "$LB_IP"
```

The four 30-second windows target 100, 300, 600 and 1,000 events per second in batches of 50. Compare achieved throughput with the target. Latencies measure batch requests. Each window ends with an ID and identity check across both shards and their replicas in all three event tables. The probe leaves synthetic data in the lab.

For a short stability run, append `--minutes 2`. Choose 1–59 minutes or use `--hours` for 1–72 hours. Each cycle sends six events per second for 45 seconds, verifies them and samples the cluster. Slow checks can extend a cycle. A final sample covers the last idle interval. The probe checks a shared login on both hosts at the start of each ten-cycle block and at the end. It rejects container replacement, membership changes, new restarts, unhealthy containers and excessive lag. Check the final `complete` record, elapsed time, achieved rates and resource trends. The probe stops below 35 GiB free on the root filesystem or 6 GiB available memory. Monitor separate Docker volumes independently.

In the isolated cluster lab, the project smoke test sends a gauge through `/i/v1/metrics` and queries its run label through the project metrics API. Sum and average must both return exactly one point with the original value and unit. With Snuffle present, the same check looks up the unique run label in PromQL and the log body in LogQL. It rejects duplicate or mismatched results.

With Snuffle or the cohort seeder enabled, the application probe checks both ClickHouse routers against the reader addresses on all six replicas. It verifies Docker's current and reserved addresses before and after the outage. When upgrading an older lab with dynamic addresses, recreate each router with its configured static address before the drill. Keep the reader allowlists limited to those two addresses.

The application probe samples the original login during shutdown and recovery. An HTTP failure, unexpected origin or change of project fails the drill after recovery. With one stack offline, it checks the original login, a person update, a workflow, live events and an 18-event file download. To check chat history across both applications without contacting a provider, add `--chat-fixture` at lab render time. The fixture accepts synthetic prompts and checks the exact aggregate payloads. The probe sends a daily event and four historical events. It checks that a repeated ID counts once across two days, compares the two periods and verifies the model replies. The next ordinary question must exclude the earlier reports. It retries each turn and reconnects before checking the saved conversation. Keep the fixture separate from real provider configuration.

To check AI report delivery, pull `maildev/maildev:2.0.5` on the lab host. Include `--dual-app --chat-fixture --subscription-fixture` when rendering `app_lab`. Use a disposable project with synthetic data, organization approval for AI processing and no external SMTP or email credentials. OpenSSL generates two seven-day test certificates. Keep the manifest private and rerender the lab before the certificates expire.

On a **new, disposable** subscription lab, the following command creates the first administrator with a random password. The lab directory must be private. The command keeps credentials in `$LAB/test-admin.json` with mode `0600`. Omit `--create-admin` to reuse that account.

```bash
python3 -B -m tools.self_managed_deploy.pilot_smoke --directory "$LAB" --lab-address "$LB_IP" \
  --subscription-lab "$PROJECT" --create-admin
```

The probe accepts only a new email verification message for the generated test address. It submits the code through the regular verification API. Other login challenges stop the check. Enable replay and approve AI processing for the synthetic project before testing reports.

Run `app_probe` with `--subscription`. Each application stack uses its own internal TLS endpoint, MailDev mailbox and test model. The probe checks four event IDs and two people in ClickHouse, starts a manual delivery, checks the saved comparison and verifies that exactly one matching HTML email arrived across the mailboxes. With `--failover` the surviving application must complete delivery. The probe disables the test subscription and retains its delivery history. Test events remain in the project. The mailboxes cannot forward email. They lose their contents when stopped.

The data probe first verifies the cluster, cache append-only files, authenticated access and logical restores. Without `--exercise-failover` it stops there. With it, the probe stops the selected node's data services, tests the remaining pair and restarts the same containers. It records the Kafka leaders and epochs, checks session continuity and verifies each write on the recovered replicas. The probe checks both PersonHog registrations and confirms the active partition owner kept its lease throughout the outage and recovery.

Each app host runs its own etcd TCP router. It checks `/readyz` on all three data hosts. If a member fails, the router closes its connections so PersonHog can open a new lease stream against a healthy member. The changelog initializer and the cohort processor keep the three member addresses. Check the router on each host before restarting the PersonHog services, one host at a time.

The application hosts refresh the PersonHog producer's topic metadata every 500 ms so idle producers can follow partition leadership changes before the next write. The lease and transaction deadlines stay unchanged. Restore health before testing another node. These checks simulate service loss on a single machine. Validate cross-zone network failures, CLB behavior and disk recovery on separate CVMs.

## Monitor the deployment

On Linux, run checks directly on each Docker host. When the kernel exposes ARP counters, `preflight` warns at 90% of the IPv4 neighbor table limit. `cluster-check --prometheus` reports `posthog_cluster_arp_entries`, `posthog_cluster_arp_limit` and `posthog_cluster_arp_overflows_total` for the machine running the command. Alert on an increase in overflows. The counter is cumulative and can remain nonzero after recovery. If containers intermittently fail to resolve healthy services, check kernel logs for neighbor table overflows. Spread workloads across hosts or review the [Linux neighbor table limits](https://docs.kernel.org/networking/ip-sysctl.html) against peak usage during startup and failover. The tools leave kernel settings unchanged.

On each CLB backend, run `python3 -B -m tools.self_managed_deploy.operations app-check --compose "$HOME/.config/posthog-deploy/app-1.json" --prometheus` with that host's manifest. This binds the request to the configured private app IP and checks Caddy with the product Host header. It also checks Docker health for the primary and standby event capture processes. Refresh both processes and their Docker health checks before enabling alerts on an upgraded deployment. Omit `--prometheus` for JSON.

Alert on `posthog_cluster_origin_ok` or `posthog_cluster_containers_capture_standby_ready` falling to zero. A working primary can still serve traffic while the standby is down. Compare this local check with the CLB's backend health and a separate HTTPS request through the public domain to verify DNS, certificates and firewall rules.

To publish health checks through the node exporter textfile collector, run the applicable command once a minute on each monitored host. The directory must belong to the probe account, allow no other writers and be readable by node exporter. Use one command per collector directory. A run atomically replaces `posthog.prom`, including a timestamp and an export error indicator. A failed check returns a nonzero exit code.

```bash
python3 -B -m tools.self_managed_deploy.operations app-check \
  --compose "$ROOT/app-1.json" --textfile-directory "$COLLECTOR"
python3 -B -m tools.self_managed_deploy.operations cluster-check \
  --compose "$ROOT/data-1.json" --textfile-directory "$COLLECTOR"
```

Use the `posthog-node` Prometheus job for these app and main data hosts. In the shared data host layout, the main data hosts check dedicated ClickHouse replicas. Scrape their host metrics separately. In compact deployments, run `cluster-check` on each ClickHouse host as well as the infrastructure and Kafka hosts. Load `health.rules.yml` into Prometheus and configure an alert receiver. Check the expected target list against inventory. A missing collector, a failing check, persistent consumer lag, disk or volume pressure, ARP overflow and prolonged replica fallback have separate rules. Validate the rules from `tools/self_managed_deploy` with `promtool check rules health.rules.yml` and `promtool test rules health.rules.test.yml`. Test notification delivery before depending on the alerts.

Newly generated containers use up to three 10 MB JSON log files by default. Existing service-specific settings take precedence, including the larger limits inherited from the application Compose configuration. Apply changed logging settings by rolling containers one host at a time after confirming replica health. Keep monitoring Docker volumes and build storage separately. Log rotation does not limit their growth.

Use Tencent Cloud Monitor for CVM and CLB infrastructure signals; add CBS disk signals if optional data disks are attached. It is separate from the PostHog product/data services. Install the Tencent CVM monitoring agent on every host using the [official Linux instructions](https://cloud.tencent.com/document/product/248/6211). Confirm the agent appears online before relying on CPU, memory, and disk alerts. Tencent notes that CVM metrics depend on the agent and that TCP 80 must be allowed from the guest for metric reporting.

Create alert policies for:

| Scope | Watch | Initial response |
| --- | --- | --- |
| CVM | CPU, load, memory, filesystem usage, disk I/O, network throughput, and missing agent data | Investigate sustained saturation; warn before a filesystem reaches 80%, critical at 90%, and expand or clean up before the data disk fills. Tune thresholds after observing the test workload. |
| CBS | Disk health, read/write latency, IOPS/throughput near provisioned limits, and available capacity | Investigate rising latency or a disk nearing capacity; database health may degrade before disk usage reaches 100%. |
| CLB | Listener availability and unhealthy backend count | Alert when either app backend is unhealthy. Use HTTP path `/_readyz?role=origin` and expected status 200. Verify the health-check source range in the CVM security group. |
| PostHog containers | Local Compose state and Docker health | On each CVM, run the following command after deployment, after upgrades, and during an incident. Nonzero means at least one container is absent, stopped, starting, or unhealthy. |

```bash
python3 -m tools.self_managed_deploy.operations status --compose "$HOME/.config/posthog-deploy/app-1.json"
python3 -m tools.self_managed_deploy.operations status --compose "$HOME/.config/posthog-deploy/data-1.json"
```

Run `status` on the other application and data hosts too. On each of the three main data hosts, run the read-only cluster check after migrations and worker startup. Use the Compose file for that host.

```bash
python3 -m tools.self_managed_deploy.operations cluster-check --compose "$HOME/.config/posthog-deploy/data-1.json"
```

The command prints JSON. Add `--prometheus` for Prometheus text output. Exit code 0 means all checks passed. Exit code 1 means at least one check failed or could not run. A `probe_error` of 1 means the command could not obtain a usable response. Preserve stderr separately when collecting metrics. The command does not open a listener or send alerts.

- Check the local container set, including Temporal, along with the PostgreSQL timeline, synchronous standby, streaming replicas and replay lag. The replay lag limit matches Patroni's 1 MiB failover limit.
- Monitor `posthog_cluster_personhog_ok` and `posthog_cluster_personhog_owner`. The check reads one etcd revision and verifies one active partition, both leader registrations and both routers. The owner number identifies the app host.
- Watch the etcd leader, membership and quota, the three Sentinel groups, cache replication and persistence, and ZooKeeper responses. A ZooKeeper response confirms reachability only.
- Check Kafka broker availability, leadership, topic replication and consumer membership. Track lag over time for ClickHouse, PersonHog, property definitions, replay, logs, traces and metrics. A consumer lag of -1 means the summary was missing or incomplete. Check consumer readiness before interpreting lag. A single lag sample does not establish whether the workers are catching up.
- Check `archive_layout_faults` and `routing_faults` for missing or invalid routes. Watch changes in `system_log_flush_errors`, a cumulative total since the current servers started. The `read_fallback_shards` and `write_fallback_shards` gauges count shards using a lower-priority replica on the current sample. A fallback can be normal during recovery. Investigate persistent fallback on an otherwise healthy cluster.
- Verify all ClickHouse shards and replicas, event routes, replication delay and distributed queues. A previous queue error can remain visible on an idle replica. Check current read-only state, session expiry, pending work and active errors alongside the historical count. A broken distribution file fails the check even when the active queue is empty. Monitor changes in the cumulative lost part counter and inspect parts awaiting verification. When the private query service is configured, every replica must have the same two allowed source IPs, read-only profile and six table grants with no inherited roles. Disk usage triggers a warning at 80% and fails the check at 90%. Replica delays over 60 seconds also fail the check.
- Check the SeaweedFS master election, filer and S3 responses, two copies per volume and available volume slots. A free slot is an allocation limit, separate from free disk space. Expect `configured_filers` to be 3, `invalid_rules` and `fixed_growth_rules` to be 0. Rule counts include each filer's view of the shared configuration. Track changes in `empty_volumes` (both copies report no files, no deletions and at most eight bytes each). Investigate persistent `replica_stat_mismatches` by comparing current file contents. Writes and compaction can change the counters between probes. Neither metric authorizes deletion. Use `storage-check` on an application host to verify object contents and listings.
- Confirm that all three Temporal endpoints serve the same cluster. Check worker queues and run an application smoke test before declaring recovery.

Tune alerts against your workload. The CVM thresholds are starting points.

When an alert fires, preserve logs and status before restarting a stateful service. Follow the matching service's recovery procedure; do not use a whole-node `docker compose down -v` as a troubleshooting step.

### Investigate volume differences

Run this optional scan from a data host when the deployment reports different file counts or sizes across two copies. Use an idle bucket and a quiet maintenance window. The check walks every visible file in that bucket and briefly takes the SeaweedFS maintenance lock for each metadata scan. A large filer can make this expensive.

```bash
python3 -m tools.self_managed_deploy.operations storage-audit \
  --compose "$HOME/.config/posthog-deploy/data-1.json" --bucket posthog-files
```

The command runs `fs.verify` and two read-only `volume.fsck` scans. It checks missing chunk references and compares orphan counts and bytes per volume and host. The orphan scan excludes the last 15 minutes to allow pending uploads to finish. The command fails on missing copies, unreadable files, unexpected output, changing volume statistics or unexplained differences. An empty bucket with no volumes cannot establish replication coverage. The summary omits object paths and credentials.

A matching count and size can explain different volume statistics. It cannot establish byte-for-byte identity between every replica. Investigate persistent orphan reports with the filer and backup history. This command does not prune metadata, remove chunks or change volume contents.

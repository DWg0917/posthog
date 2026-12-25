import json
import tempfile
from copy import deepcopy
from pathlib import Path

import unittest

from tools.self_managed_deploy.app_lab import DOMAIN, add_report_routes, build_manifest, prepare_app
from tools.self_managed_deploy.renderer import REQUIRED_ENDPOINTS, _normalize_repository_paths, render_multihost_compose
from tools.self_managed_deploy.state_probe import require_lab
from tools.self_managed_deploy.workflows import MATCHER, generate_workflow_keys

ENDPOINTS = {
    "postgres_url": "postgres://posthog:secret@pg.internal:5432/posthog",
    "postgres_hosts": "10.20.0.11:5433,10.20.0.12:5433,10.20.0.13:5433",
    "postgres_superuser_password": "superuser-secret",
    "postgres_replication_password": "replication-secret",
    "clickhouse_hosts": "ch-1.internal:9000,ch-2.internal:9000,ch-3.internal:9000",
    "clickhouse_user": "app",
    "clickhouse_migrations_password": "synthetic-migration-password",
    "clickhouse_password": "secret",
    "kafka_hosts": "10.20.0.11:9092,10.20.0.12:9092,10.20.0.13:9092",
    "redis_hosts": "10.20.0.11:6379,10.20.0.12:6379,10.20.0.13:6379",
    "flags_redis_hosts": "10.20.0.11:6380,10.20.0.12:6380,10.20.0.13:6380",
    "redis_url": "rediss://:redis-secret@redis.internal:6380/0",
    "flags_redis_url": "rediss://:flags-redis-secret@flags-redis.internal:6380/0",
    "valkey_host": "valkey.internal",
    "valkey_port": 6381,
    "valkey_url": "redis://:valkey-secret@valkey-router:6381/0",
    "valkey_hosts": "10.20.0.11:6381,10.20.0.12:6381,10.20.0.13:6381",
    "seaweedfs_hosts": "10.20.0.11:8333,10.20.0.12:8333,10.20.0.13:8333",
    "seaweedfs_database_password": "seaweedfs-database-secret",
    "object_storage_endpoint": "https://s3.internal",
    "batch_export_stage_access_key_id": "stage-key",
    "batch_export_stage_secret_access_key": "stage-secret-example",
    "object_storage_access_key_id": "s3-access",
    "object_storage_secret_access_key": "s3-secret",
    "object_storage_region": "us-west-2",
    "object_storage_public_endpoint": "https://s3.public.internal",
    "session_replay_endpoint": "https://replay-s3.internal",
    "session_replay_access_key_id": "replay-access",
    "session_replay_secret_access_key": "replay-secret",
    "session_replay_region": "eu-west-1",
    "temporal_hosts": "10.20.0.11:7233,10.20.0.12:7233,10.20.0.13:7233",
    "temporal_database_password": "temporal-database-secret",
    "etcd_endpoints": "http://10.20.0.11:2379,http://10.20.0.12:2379,http://10.20.0.13:2379",
    "domain": "posthog.example.com",
    "trusted_proxy_cidrs": ["10.0.0.0/8"],
}


def compose_config() -> dict[str, object]:
    services: dict[str, object] = {
        "db": {"image": "postgres", "volumes": ["postgres-data:/data"]},
        "clickhouse": {"image": "clickhouse", "volumes": ["clickhouse-data:/data"]},
        "kafka": {"image": "redpanda"},
        "proxy": {
            "image": "caddy",
            "ports": ["80:80", "443:443"],
            "environment": {
                "CADDY_HOST": "https://posthog.example.com",
                "CADDYFILE": "{\n\n}\nlocalhost {\n    @objectstorage {\n        path /posthog\n        path /posthog/\n        path /posthog/*\n    }\n\n    handle @objectstorage {\n        reverse_proxy objectstorage:19000\n    }\n",
            },
            "depends_on": ["web"],
        },
        "web": {
            "image": "posthog",
            "command": "/compose/start",
            "volumes": [{"type": "bind", "source": "/checkout/compose", "target": "/compose"}],
            "environment": {
                "ENCRYPTION_SALT_KEYS": "a" * 32,
                "DATABASE_URL": "postgres://posthog:posthog@db:5432/posthog",
                "PERSONS_DB_READER_URL": "postgres://posthog:posthog@db:5432/posthog_persons",
                "CYCLOTRON_NODE_DATABASE_URL": "postgres://posthog:posthog@db:5432/cyclotron_node",
                "PGHOST": "db",
                "PGPORT": "5432",
                "PGUSER": "posthog",
                "PGPASSWORD": "posthog",
                "CLICKHOUSE_HOST": "clickhouse",
                "CLICKHOUSE_LOGS_CLUSTER_HOST": "clickhouse",
                "CLICKHOUSE_SECURE": "true",
                "KAFKA_HOSTS": "kafka:9092",
                "REDIS_URL": "redis://redis7:6379/",
                "LOGS_REDIS_HOST": "redis7",
                "LOGS_REDIS_PORT": "6379",
                "LOGS_REDIS_TLS": "false",
                "CDP_VALKEY_HOST": "valkey",
                "CDP_VALKEY_PORT": "6379",
                "OBJECT_STORAGE_ENDPOINT": "http://objectstorage:19000",
                "OBJECT_STORAGE_ACCESS_KEY_ID": "local-access",
                "OBJECT_STORAGE_SECRET_ACCESS_KEY": "local-secret",
                "OBJECT_STORAGE_PUBLIC_ENDPOINT": "https://posthog.example.com",
                "TEMPORAL_HOST": "temporal",
                "TEMPORAL_CLI_ADDRESS": "temporal:7233",
                "ETCD_ENDPOINTS": "http://etcd:2379",
            },
            "depends_on": ["db", "clickhouse", "kafka"],
        },
        "worker": {
            "image": "posthog",
            "command": "./bin/docker-worker-celery --with-embedded-scheduler",
            "environment": {"DATABASE_URL": "postgres://posthog:posthog@db:5432/posthog"},
        },
        "feature-flags": {
            "image": "ghcr.io/posthog/posthog/feature-flags:master",
            "build": {"context": "rust/", "args": {"BIN": "feature-flags"}},
            "environment": {"KAFKA_HOSTS": "kafka:9092"},
        },
        "temporal-django-worker": {
            "image": "posthog",
            "command": ["/compose/temporal-django-worker"],
            "volumes": [{"type": "bind", "source": "/checkout/compose", "target": "/compose"}],
            "environment": {"TEMPORAL_HOST": "temporal"},
        },
        "cymbal": {
            "image": "cymbal",
            "environment": {
                "PERSONS_URL": "postgres://posthog:posthog@db:5432/posthog",
                "ISSUE_BUCKETS_REDIS_URL": "redis://redis7:6379/",
            },
        },
        "livestream": {"image": "ghcr.io/posthog/posthog/livestream:master"},
        "streaming-consumer": {"image": "posthog", "depends_on": ["kafka"]},
        "ingestion-logs": {"image": "posthog-node", "environment": {"PLUGIN_SERVER_MODE": "ingestion-logs"}},
        "ingestion-sessionreplay": {
            "image": "posthog-node",
            "environment": {
                "SESSION_RECORDING_V2_S3_ENDPOINT": "http://seaweedfs:8333",
                "SESSION_RECORDING_V2_S3_ACCESS_KEY_ID": "any",
                "SESSION_RECORDING_V2_S3_SECRET_ACCESS_KEY": "any",
            },
        },
        "kafka-init": {"image": "redpanda", "command": ["-c", "rpk topic list --brokers kafka:9092"]},
        "personhog-etcd-init": {
            "image": "etcd",
            "entrypoint": ["etcdctl", "--endpoints=http://etcd:2379", "put", "/personhog/config/changelog", "{}"],
        },
        "personhog-tables-ready": {
            "image": "postgres",
            "environment": {"PGPASSWORD": "posthog"},
            "entrypoint": ["sh", "-c", "until psql -h db -U posthog -d posthog -tAc 'SELECT true'"],
        },
    }
    return {"services": services, "volumes": {"postgres-data": {}, "clickhouse-data": {}}}


class RenderMultihostComposeTest(unittest.TestCase):
    def test_lab_build_manifest_keeps_one_build_per_image_and_no_runtime_settings(self):
        data_image = {
            "image": "posthog-redis-ha:7.2-sentinel",
            "build": {"context": "/checkout", "dockerfile": "docker/redis-ha/Dockerfile"},
            "environment": {"PASSWORD": "unused-in-build"},
            "network_mode": "host",
        }
        data = {"services": {"redis": data_image, "flags-redis": data_image, "etcd": {"image": "etcd"}}}
        endpoints = {**ENDPOINTS, "domain": DOMAIN, "trusted_proxy_cidrs": []}
        manifest = build_manifest(compose_config(), endpoints, Path("/lab"), "posthog-cluster-lab2", data)
        images = {item["image"]: item["build"] for item in manifest["services"].values()}
        self.assertEqual(len(images), len(manifest["services"]))
        self.assertEqual(images[data_image["image"]], data_image["build"])
        self.assertEqual(
            images["private-posthog-app:local"]["args"],
            {
                "EE_SOURCE": "docker/oss-placeholder",
                "SELF_MANAGED_LOCAL_FEATURES": "true",
            },
        )
        self.assertEqual(images["private-posthog-node:local"]["args"]["EE_SOURCE"], "docker/oss-placeholder")
        self.assertEqual(images["private-posthog-feature-flags:local"]["args"]["BIN"], "feature-flags")
        self.assertNotIn("etcd", images)
        for item in manifest["services"].values():
            self.assertEqual(set(item), {"image", "build", "profiles"})
            self.assertEqual(item["profiles"], ["init"])
        self.assertNotIn("unused-in-build", json.dumps(manifest))
        self.assertNotIn(ENDPOINTS["postgres_url"], json.dumps(manifest))
        for invalid in (ENDPOINTS, {**endpoints, "service_environment_overrides": {"web": {"TEST": "1"}}}):
            with self.subTest(domain=invalid["domain"]), self.assertRaises(ValueError):
                build_manifest(compose_config(), invalid, Path("/lab"), "posthog-cluster-lab", data)

    def test_default_proxy_uses_a_pinned_caddy_release_and_honors_explicit_images(self):
        for supplied in ["caddy", "caddy:latest", "registry.example.com/proxy:custom"]:
            with self.subTest(supplied=supplied):
                config = compose_config()
                config["services"]["proxy"]["image"] = supplied
                image = render_multihost_compose(config, ENDPOINTS, "lb")["services"]["proxy"]["image"]
                if supplied.startswith("caddy"):
                    self.assertRegex(image, r"^caddy:\d+\.\d+\.\d+@sha256:[a-f0-9]{64}$")
                else:
                    self.assertEqual(image, supplied)

    def test_presigned_urls_start_at_the_origin_without_a_replay_bucket_prefix(self):
        for suffix in ("", "/", "/posthog", "/posthog/"):
            with self.subTest(suffix=suffix):
                endpoints = {**ENDPOINTS, "object_storage_public_endpoint": f"https://posthog.example.com{suffix}"}
                web = render_multihost_compose(compose_config(), endpoints, "lb")["services"]["web"]
                self.assertEqual(web["environment"]["OBJECT_STORAGE_PUBLIC_ENDPOINT"], "https://posthog.example.com")

    def test_numbered_app_lab_uses_separate_subnets_and_matches_its_data_project(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader", "networks": {"default": None}}
        endpoints = {**ENDPOINTS, "domain": DOMAIN, "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}}
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        data = {f"node-{i}": {"networks": {"default": {"ipv4_address": f"10.20.0.{10 + i}"}}} for i in (1, 2, 3)}
        (directory / "compose.json").write_text(json.dumps({"services": data}))

        def render(project: str, subnet: str):
            return prepare_app(
                config, endpoints, directory, project, cached_workers=False, dual_app=True, app_subnet=subnet
            )

        config["services"]["personhog-leader"]["environment"] = {"ETCD_ENDPOINTS": "http://etcd:2379"}
        config["services"]["capture"] = {"image": "capture"}
        config["services"]["proxy"]["environment"]["CADDYFILE"] += "    reverse_proxy capture:3000\n"
        project = "posthog-cluster-lab9"
        app = render(project, "10.21.0.0/24")
        self.assertEqual(app["name"], "posthog-app-lab9")
        self.assertIn("health_uri /_readyz?role=origin", app["configs"]["lab-lb"]["content"])
        for prefix in ("", "second-"):
            body = app["services"][prefix + "proxy"]["environment"]["CADDYFILE"]
            self.assertIn(f"reverse_proxy {prefix}capture:3000 {prefix}capture-standby:3000", body)
            self.assertEqual(body.count("header_down X-Lab-Capture {http.reverse_proxy.upstream.hostport}"), 1)
            self.assertEqual(app["services"][prefix + "capture"], app["services"][prefix + "capture-standby"])
            self.assertEqual(app["services"][prefix + "capture"]["environment"]["REDIS_KEY_PREFIX"], "self-managed/")
            self.assertEqual(
                app["services"][prefix + "web"]["environment"]["CAPTURE_INTERNAL_URL"], f"http://{prefix}capture:3000"
            )
        self.assertEqual(app["networks"]["default"]["name"], f"{project}_default")
        self.assertEqual(app["services"]["lab-lb"]["networks"]["origin"]["ipv4_address"], "10.21.0.10")
        for name, offset in (("ingress", 0), ("origin", 8), ("second-ingress", 16)):
            self.assertTrue(app["networks"][name]["internal"])
            self.assertEqual(app["networks"][name]["ipam"]["config"][0]["subnet"], f"10.21.0.{offset}/29")
        for prefix in ("", "second-"):
            self.assertIn("10.21.0.10/32", app["services"][prefix + "proxy"]["environment"]["CADDYFILE"])
            leader = app["services"][prefix + "personhog-leader"]
            self.assertEqual(leader["environment"]["ETCD_ENDPOINTS"], f"http://{prefix}etcd-router:2379")
            self.assertEqual(leader["depends_on"][prefix + "etcd-router"], {"condition": "service_healthy"})
            self.assertIn(prefix + "etcd-router", app["services"])
        (directory / "app.json").write_text(json.dumps(app))
        self.assertEqual(require_lab(directory, project)[1], "10.20.0.11")
        for key in ("name", "network"):
            bad = deepcopy(app)
            if key == "name":
                bad["name"] = "posthog-app-lab8"
            else:
                bad["networks"]["default"]["name"] = "posthog-cluster-lab8_default"
            (directory / "app.json").write_text(json.dumps(bad))
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "same data lab"):
                require_lab(directory, project)
        for subnet in ("10.20.0.0/24", "10.30.1.0/25", "8.8.8.0/24", "127.0.0.0/24", "169.254.0.0/24"):
            with self.subTest(subnet=subnet), self.assertRaises(ValueError):
                render(project, subnet)
        with self.assertRaisesRegex(ValueError, "numbered"):
            render("posthog-cluster-lab", "10.21.0.0/24")

    def test_event_capture_isolates_billing_keys_without_changing_replay_overflow(self):
        config = compose_config()
        for name in ("capture", "capture-ai", "replay-capture"):
            config["services"][name] = {"image": "capture", "environment": {"REDIS_KEY_PREFIX": "custom/"}}
        services = render_multihost_compose(config, ENDPOINTS, "direct")["services"]
        for name in ("capture", "capture-ai"):
            self.assertEqual(services[name]["environment"]["REDIS_KEY_PREFIX"], "custom/self-managed/")
        self.assertEqual(services["replay-capture"]["environment"]["REDIS_KEY_PREFIX"], "custom/")

    def test_load_balanced_origins_cannot_probe_another_hosts_capture(self):
        config = compose_config()
        config["services"]["capture"] = {"image": "capture"}
        override = {"web": {"CAPTURE_INTERNAL_URL": "http://other.example.com:3000"}}
        for mode in ("lb", "lb-source"):
            endpoints = {**ENDPOINTS, "service_environment_overrides": override}
            if mode == "lb-source":
                endpoints.pop("trusted_proxy_cidrs", None)
                endpoints["app_addresses"] = {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}
            with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, "CAPTURE_INTERNAL_URL"):
                render_multihost_compose(config, endpoints, mode)

    def test_report_browsers_resolve_only_the_lab_ingress_on_their_own_networks(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader", "networks": {"default": None}}
        config["services"]["browserless"] = {"image": "browser", "networks": {"browserless": None}}
        config["networks"] = {"browserless": {}}
        endpoints = {**ENDPOINTS, "domain": DOMAIN, "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}}
        with tempfile.TemporaryDirectory() as root:
            for enabled in (False, True):
                app = prepare_app(
                    config,
                    endpoints,
                    Path(root),
                    "posthog-cluster-lab",
                    cached_workers=False,
                    dual_app=True,
                    report_export=enabled,
                )
                networks = app["services"]["lab-lb"]["networks"]
                for name in ("browserless", "second-browserless"):
                    self.assertTrue(app["networks"][name]["internal"])
                    self.assertEqual(set(app["services"][name]["networks"]), {name})
                    self.assertEqual(networks.get(name), {"aliases": [DOMAIN]} if enabled else None)
        for prop, value in (("internal", False), ("external", True)):
            bad = deepcopy(app)
            bad["networks"]["second-browserless"][prop] = value
            with self.assertRaisesRegex(ValueError, "own internal network"):
                add_report_routes(bad)
        app["services"]["browserless"]["networks"]["default"] = None
        with self.assertRaisesRegex(ValueError, "own internal network"):
            add_report_routes(app)

    def test_lab_chat_uses_separate_internal_gateways_only_when_requested(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader", "networks": {"default": None}}
        endpoints = {**ENDPOINTS, "domain": DOMAIN, "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}}
        with tempfile.TemporaryDirectory() as root:
            app = prepare_app(
                config,
                endpoints,
                Path(root),
                "posthog-cluster-lab",
                cached_workers=False,
                dual_app=True,
                chat_fixture=True,
            )
        self.assertTrue(Path(app["configs"]["chat-fixture"]["file"]).is_file())
        tokens = set()
        for prefix in ("", "second-"):
            web = app["services"][prefix + "web"]["environment"]
            fixture = app["services"][prefix + "lab-chat"]
            self.assertNotIn("ports", fixture)
            self.assertIs(fixture["init"], True)
            self.assertEqual(web["AI_GATEWAY_API_KEY"], fixture["environment"]["LAB_CHAT_TOKEN"])
            self.assertEqual(web["AI_GATEWAY_URL"], f"http://{prefix}lab-chat:8080/v1")
            self.assertNotIn("PROVIDER_KEY", fixture["environment"])
            tokens.add(web["AI_GATEWAY_API_KEY"])
        self.assertEqual(len(tokens), 2)

    def test_both_app_hosts_use_their_own_clickhouse_proxy_in_the_lab(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader", "networks": {"default": None}}
        endpoints = {**ENDPOINTS, "domain": DOMAIN, "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}}
        with tempfile.TemporaryDirectory() as root:
            app = prepare_app(config, endpoints, Path(root), "posthog-cluster-lab", cached_workers=False, dual_app=True)
        for prefix in ("", "second-"):
            web = app["services"][prefix + "web"]
            self.assertNotIn(prefix + "lab-chat", app["services"])
            self.assertNotIn("AI_GATEWAY_URL", web["environment"])
            router = prefix + "app-clickhouse-router"
            self.assertEqual(web["environment"]["CLICKHOUSE_HOST"], router)
            self.assertEqual(web["environment"]["CLICKHOUSE_LOGS_CLUSTER_HOST"], router)
            self.assertEqual(web["depends_on"][router], {"condition": "service_healthy"})
            self.assertIn("http://127.0.0.1:8404/readyz", app["services"][router]["healthcheck"]["test"])

    def test_query_services_use_the_local_router_and_keep_credentials_in_django(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader", "networks": {"default": None}}
        endpoints = {
            **ENDPOINTS,
            "domain": DOMAIN,
            "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"},
            "clickhouse_snuffle_password": "c" * 64,
        }
        with tempfile.TemporaryDirectory() as root:
            app = prepare_app(config, endpoints, Path(root), "posthog-cluster-lab", cached_workers=False, dual_app=True)
        for prefix, ip in (("", "10.20.0.222"), ("second-", "10.20.0.223")):
            router = prefix + "app-clickhouse-router"
            self.assertEqual(app["services"][router]["networks"]["default"]["ipv4_address"], ip)
            bridge = app["services"][prefix + "snuffle"]
            self.assertEqual(bridge["environment"]["CH_ADDR"], router + ":9000")
            self.assertEqual(bridge["environment"]["CH_LOGS_TABLE"], "logs_distributed")
            self.assertEqual(bridge["environment"]["SNUFFLE_ALLOW_UNAUTHENTICATED"], "false")
            self.assertEqual(bridge["environment"]["SNUFFLE_SELF_SCRAPE_ENABLED"], "false")
            self.assertEqual(bridge["depends_on"], {router: {"condition": "service_healthy"}})
            self.assertNotIn("ports", bridge)
            self.assertNotIn(endpoints["clickhouse_snuffle_password"], json.dumps(bridge))
            for service in ("web", "worker", "celery-beat", "temporal-django-worker"):
                env = app["services"][prefix + service]["environment"]
                for key in ("SNUFFLE_APM", "SNUFFLE_METRICS"):
                    self.assertEqual(env[key + "_URL"], f"http://{prefix}snuffle:9091")
                    self.assertEqual(env[key + "_USER"], "self_managed_snuffle")
                    self.assertEqual(env[key + "_PASSWORD"], endpoints["clickhouse_snuffle_password"])
                for key in ("POSTHOG_FEATURE_FLAGS_FORCE_ENABLED", "PERSISTED_FEATURE_FLAGS"):
                    self.assertLessEqual(
                        {"logs-metrics-snuffle-api", "metrics-query-languages", "logs-settings-custom-retention"},
                        set(env[key].split(",")),
                    )
        self.assertNotIn(endpoints["clickhouse_snuffle_password"], json.dumps(app["services"]["migrator"]))

    def test_legacy_configs_do_not_advertise_promql_and_reject_mixed_credentials(self):
        services = render_multihost_compose(compose_config(), ENDPOINTS, "lb")["services"]
        self.assertNotIn("snuffle", services)
        self.assertNotIn("logs-metrics-snuffle-api", services["web"]["environment"]["PERSISTED_FEATURE_FLAGS"])
        for key in ("SNUFFLE_APM_URL", "SNUFFLE_METRICS_PASSWORD_FILE"):
            endpoints = {
                **ENDPOINTS,
                "clickhouse_snuffle_password": "a" * 64,
                "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"},
                "service_environment_overrides": {"web": {key: "unexpected"}},
            }
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "Snuffle"):
                render_multihost_compose(compose_config(), endpoints, "lb")

    def test_live_streams_share_authenticated_redis_and_recheck_permissions(self):
        config = compose_config()
        config["services"]["proxy"]["environment"]["CADDYFILE"] = (
            "{\n\n}\nlocalhost {\n    reverse_proxy livestream:8080 {\n        flush_interval -1\n    }\n}"
        )
        endpoints = {**ENDPOINTS, "livestream_authorization_signing_key": "b" * 96}
        services = render_multihost_compose(config, endpoints, "lb")["services"]
        env = services["livestream"]["environment"]
        self.assertEqual(env["LIVESTREAM_REDIS_ADDRESS"], "redis-router")
        self.assertEqual(env["LIVESTREAM_REDIS_PASSWORD"], "redis-secret")
        self.assertEqual(env["LIVESTREAM_REDIS_USE_PUB_SUB"], "true")
        self.assertEqual(env["LIVESTREAM_REDIS_REQUIRED"], "true")
        self.assertIn("redis-router", services["livestream"]["depends_on"])
        self.assertEqual(env["LIVESTREAM_JWT_AUTHORIZATION_URL"], "http://web:8000/api/livestream/authorize/")
        self.assertEqual(
            env["LIVESTREAM_AUTHORIZATION_SIGNING_KEYS"],
            services["web"]["environment"]["LIVESTREAM_AUTHORIZATION_SIGNING_KEYS"],
        )
        self.assertEqual(env["LIVESTREAM_TRUSTED_PROXIES"], services["web"]["environment"]["TRUSTED_PROXIES"] + "/32")
        self.assertIn("livestream-ingress:8080", services["proxy"]["environment"]["CADDYFILE"])
        self.assertEqual(services["livestream"]["networks"]["ingress"]["aliases"], ["livestream-ingress"])

    def test_primary_routers_start_closed_and_drop_sessions_to_demoted_servers(self):
        rendered = render_multihost_compose(compose_config(), ENDPOINTS, "lb")
        for name in ("redis", "flags-redis", "valkey", "postgres"):
            with self.subTest(router=name):
                config = rendered["configs"][name + "-haproxy"]["content"]
                self.assertEqual(config.count("init-state fully-down on-marked-down shutdown-sessions"), 3)
                target = "postgresql_primary_nodes" if name == "postgres" else "redis_primary_nodes"
                gate = "postgres-election" if name == "postgres" else "redis-election"
                wait = f"tcp-request content lua.await-primary if {{ nbsrv({target}) eq 0 }}"
                reject = f"tcp-request content reject unless {{ nbsrv({target}) eq 1 }}"
                self.assertLess(config.index(wait), config.index(reject))
                self.assertLess(config.index(reject), config.index(f"default_backend {target}"))
                self.assertIn(f'nbsrv("{target}")', rendered["configs"][gate]["content"])
                self.assertIn(
                    {"source": gate, "target": "/usr/local/etc/haproxy/election.lua"},
                    rendered["services"][name + "-router"]["configs"],
                )
                self.assertIn("http-request return status 503", config)
                self.assertIn("bind 127.0.0.1:8404", config)
                self.assertIn(
                    "http://127.0.0.1:8404/readyz", rendered["services"][name + "-router"]["healthcheck"]["test"]
                )

    def test_inline_config_change_only_recreates_its_consumers(self):
        config = compose_config()
        changed = {**ENDPOINTS, "postgres_hosts": ENDPOINTS["postgres_hosts"].replace("10.20.0.11", "10.20.0.14")}

        def revisions(endpoints):
            rendered = render_multihost_compose(config, endpoints, "lb", "app-1")
            return {
                name: service.get("labels", {}).get("io.posthog.config-revision")
                for name, service in rendered["services"].items()
            }

        previous = revisions(ENDPOINTS)
        self.assertEqual(previous, revisions(ENDPOINTS))
        current = revisions(changed)
        self.assertEqual({name for name in previous if previous[name] != current[name]}, {"postgres-router"})
        self.assertRegex(current["postgres-router"], r"^[a-f0-9]{64}$")
        self.assertIsNone(current["web"])

    def test_dual_host_services_use_distinct_advertised_private_addresses(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {
            "image": "leader",
            "entrypoint": ["/bin/sh", "-c", "POD_IP=$$(hostname -i) exec /usr/local/bin/personhog-leader"],
        }
        config["services"]["personhog-router-leader"] = {"image": "router"}
        for node, ip in (("app-1", "10.20.0.21"), ("app-2", "10.20.0.22")):
            app = render_multihost_compose(
                config, {**ENDPOINTS, "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}}, "lb", node
            )
            services = app["services"]
            self.assertEqual(services["proxy"]["ports"], [f"{ip}:80:80"])
            leader = services["personhog-leader"]
            self.assertEqual(leader["environment"]["POD_NAME"], f"personhog-leader-{node}")
            self.assertEqual(leader["environment"]["POD_IP"], ip)
            self.assertEqual(leader["entrypoint"], ["/usr/local/bin/personhog-leader"])
            self.assertEqual(leader["ports"], [f"{ip}:50053:50053"])
            self.assertEqual(leader["stop_grace_period"], "90s")
            self.assertEqual(leader["environment"]["KAFKA_PRODUCER_TOPIC_METADATA_REFRESH_INTERVAL_MS"], "500")
            router = services["personhog-router-leader"]
            self.assertEqual(router["entrypoint"], ["/usr/local/bin/personhog-router"])
            self.assertEqual(router["stop_grace_period"], "35s")
            self.assertEqual(services["personhog-router-leader"]["environment"]["POD_NAME"], f"router-{node}")

    def test_personhog_reconnects_through_healthy_etcd_members_on_each_host(self):
        config = compose_config()
        clients = ["personhog-" + name for name in ("leader", "router-leader", "changelog-relay", "identity", "writer")]
        for name in clients:
            config["services"][name] = {"image": name, "environment": {"ETCD_ENDPOINTS": "http://etcd:2379"}}
        addresses = {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}
        for node in addresses:
            app = render_multihost_compose(config, {**ENDPOINTS, "app_addresses": addresses}, "lb", node)
            services = app["services"]
            router = services["etcd-router"]
            self.assertNotIn("ports", router)
            self.assertIn("http://127.0.0.1:8404/readyz", router["healthcheck"]["test"])
            content = app["configs"]["etcd-haproxy"]["content"]
            self.assertIn("http-check send meth GET uri /readyz", content)
            self.assertIn("http-check expect status 200", content)
            self.assertIn("nbsrv(etcd_members) gt 0", content)
            self.assertEqual(content.count("on-marked-down shutdown-sessions"), 3)
            for index in range(1, 4):
                self.assertIn(f"server etcd{index} 10.20.0.1{index}:2379 check", content)
            for name in clients:
                self.assertEqual(services[name]["environment"]["ETCD_ENDPOINTS"], "http://etcd-router:2379")
                self.assertEqual(services[name]["depends_on"]["etcd-router"], {"condition": "service_healthy"})
            self.assertEqual(services["web"]["environment"]["ETCD_ENDPOINTS"], ENDPOINTS["etcd_endpoints"])
            if node == "app-1":
                self.assertIn(ENDPOINTS["etcd_endpoints"], services["personhog-etcd-init"]["entrypoint"][1])

    def test_coordinated_services_reject_per_host_identity_and_protocol_overrides(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader"}
        for key in (
            "ETCD_ENDPOINTS",
            "FENCING_LANES",
            "KAFKA_PRODUCER_TOPIC_METADATA_REFRESH_INTERVAL_MS",
            "GLOBAL_SHUTDOWN_TIMEOUT_SECS",
            "POD_IP",
            "KAFKA_HOSTS",
            "METRICS_PORT",
        ):
            endpoints = {
                **ENDPOINTS,
                "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"},
                "service_environment_overrides": {"personhog-leader": {key: "2"}},
            }
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, key):
                render_multihost_compose(config, endpoints, "lb")

    def test_rejects_stale_managed_endpoints(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader"}
        for key, value in (
            ("etcd_endpoints", "http://10.1.1.1:2379"),
            ("kafka_hosts", "10.20.0.13:9092,10.20.0.12:9092,10.20.0.99:9092"),
            ("app_addresses", {"app-1": "10.20.0.11", "app-2": "10.20.0.22"}),
        ):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, key):
                render_multihost_compose(
                    config,
                    {**ENDPOINTS, "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}, key: value},
                    "lb",
                )

    def test_no_container_address_fallback_or_public_leader_ports(self):
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader"}
        for value in (
            None,
            {},
            {"app-1": "10.0.0.1", "app-2": "10.0.0.1"},
            {"app-1": "8.8.8.8", "app-2": "10.0.0.1"},
            {"app-1": "0.0.0.0", "app-2": "10.0.0.1"},
            {"app-1": "127.0.0.1", "app-2": "10.0.0.1"},
        ):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "app_addresses"):
                render_multihost_compose(config, {**ENDPOINTS, "app_addresses": value}, "lb")

    def test_personhog_upgrade_uses_conditional_seed_instead_of_an_unconditional_put(self):
        init = render_multihost_compose(compose_config(), ENDPOINTS, "lb")["services"]["personhog-etcd-init"]
        self.assertEqual(init["entrypoint"][-1], "txn")
        self.assertNotIn("put", init["entrypoint"])

    def test_mounts_only_read_only_geoip_files_from_selected_directory(self):
        config = compose_config()
        config["services"]["feature-flags"]["volumes"] = [{"type": "bind", "source": "/default", "target": "/share"}]
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp).resolve()
            (directory / "GeoLite2-City.json").write_text('{"date":"2026-01-01"}')
            (directory / "endpoints.json").touch()
            rendered = render_multihost_compose(config, ENDPOINTS, "lb", geoip_directory=directory)
        for name, key in (("ingestion-logs", "MMDB_FILE_LOCATION"), ("livestream", "LIVESTREAM_MMDB_PATH")):
            service = rendered["services"][name]
            self.assertEqual(service["environment"][key], "/share/GeoLite2-City.mmdb")
            self.assertEqual(service["volumes"], rendered["services"]["feature-flags"]["volumes"])
        mounts = rendered["services"]["feature-flags"]["volumes"]
        self.assertEqual({m["target"] for m in mounts}, {"/share/GeoLite2-City.json", "/share/GeoLite2-City.mmdb"})
        for mount in mounts:
            self.assertTrue(mount["read_only"])
            self.assertFalse(mount["bind"]["create_host_path"])
            self.assertEqual(mount["source"], str(directory / Path(mount["target"]).name))

    def test_single_write_is_consistent_across_apps_and_missing_setting_keeps_dual_write(self):
        for config, expected in (
            ({}, "false"),
            ({"native_json_dual_write": True}, "false"),
            ({"native_json_dual_write": False}, "true"),
        ):
            for node in ("app-1", "app-2"):
                with self.subTest(config=config, node=node):
                    services = render_multihost_compose(
                        compose_config(), {**ENDPOINTS, **config}, "lb", node_name=node
                    )["services"]
                    for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
                        self.assertEqual(services[name]["environment"]["SELF_MANAGED_EVENTS_SINGLE_WRITE"], expected)
                        self.assertEqual(services[name]["environment"]["SELF_MANAGED_CLICKHOUSE_CLUSTER"], "true")

    def test_log_and_span_sharding_requires_an_explicit_mode_for_older_configurations(self):
        for override, expected in (
            ({}, "false"),
            ({"shard_logs_and_traces": False}, "false"),
            ({"shard_logs_and_traces": True}, "true"),
        ):
            for node in ("app-1", "app-2"):
                with self.subTest(node=node, override=override):
                    services = render_multihost_compose(
                        compose_config(), {**ENDPOINTS, **override}, "lb", node_name=node
                    )["services"]
                    for service in (
                        "web",
                        "worker",
                        "celery-beat",
                        "temporal-django-worker",
                        *(("migrator",) if node == "app-1" else ()),
                    ):
                        self.assertEqual(
                            services[service]["environment"]["SELF_MANAGED_SHARD_LOGS_AND_TRACES"], expected
                        )
        with self.assertRaisesRegex(ValueError, "shard_logs_and_traces"):
            render_multihost_compose(compose_config(), {**ENDPOINTS, "shard_logs_and_traces": "false"}, "lb")

    def test_only_primary_migration_job_has_named_collection_credentials(self):
        for node in ("app-1", "app-2"):
            with self.subTest(node=node):
                services = render_multihost_compose(compose_config(), ENDPOINTS, "lb", node_name=node)["services"]
                self.assertEqual("migrator" in services, node == "app-1")
                if "migrator" in services:
                    migrator = services.pop("migrator")
                    self.assertEqual(migrator["profiles"], ["init"])
                    self.assertEqual(migrator["environment"]["CLICKHOUSE_MIGRATIONS_USER"], "self_managed_migrations")
                    self.assertEqual(
                        migrator["environment"]["CLICKHOUSE_MIGRATIONS_PASSWORD"],
                        ENDPOINTS["clickhouse_migrations_password"],
                    )
                    self.assertEqual(migrator["environment"]["SELF_MANAGED_CLICKHOUSE_CLUSTER"], "true")
                self.assertNotIn(ENDPOINTS["clickhouse_migrations_password"], json.dumps(services))

    def test_provisions_logs_pool_credentials_when_source_only_supplies_host(self):
        config = compose_config()
        config["services"]["web"]["environment"]["CLICKHOUSE_LOGS_CLUSTER_HOST"] = "clickhouse"
        services = render_multihost_compose(config, ENDPOINTS, "direct")["services"]
        for name in ("web", "migrator"):
            env = services[name]["environment"]
            self.assertEqual(env["CLICKHOUSE_LOGS_CLUSTER_HOST"], "clickhouse-router")
            self.assertEqual(env["CLICKHOUSE_LOGS_CLUSTER_USER"], ENDPOINTS["clickhouse_user"])
            self.assertEqual(env["CLICKHOUSE_LOGS_CLUSTER_PASSWORD"], ENDPOINTS["clickhouse_password"])

    def test_shared_clickhouse_password_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "separate"):
            render_multihost_compose(
                compose_config(), dict(ENDPOINTS, clickhouse_migrations_password=ENDPOINTS["clickhouse_password"]), "lb"
            )

    def test_price_is_optional_and_consistent_across_hosts(self):
        for node in ("app-1", "app-2"):
            for override, expected in (({}, "0"), ({"event_price_fen_per_million": 318}, "318")):
                services = render_multihost_compose(compose_config(), {**ENDPOINTS, **override}, "lb", node_name=node)[
                    "services"
                ]
                for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
                    self.assertEqual(
                        services[name]["environment"]["SELF_MANAGED_EVENT_PRICE_FEN_PER_MILLION"], expected
                    )
        for value in (-1, True, "0", 1.2):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "event_price_fen_per_million"):
                render_multihost_compose(compose_config(), {**ENDPOINTS, "event_price_fen_per_million": value}, "lb")

    def test_organization_creation_is_opt_in_and_google_login_secrets_are_only_on_web(self):
        for node in ("app-1", "app-2"):
            defaults = render_multihost_compose(compose_config(), ENDPOINTS, "lb", node_name=node)["services"]
            self.assertEqual(defaults["web"]["environment"]["MULTI_ORG_ENABLED"], "false")
            self.assertNotIn("SOCIAL_AUTH_GOOGLE_OAUTH2_SECRET", defaults["web"]["environment"])
            config = {
                **ENDPOINTS,
                "multi_org_enabled": True,
                "google_oauth_client_id": "oauth.example.com",
                "google_oauth_client_secret": "example-secret",
            }
            services = render_multihost_compose(compose_config(), config, "lb", node_name=node)["services"]
            for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
                self.assertEqual(services[name]["environment"]["MULTI_ORG_ENABLED"], "true")
            self.assertEqual(services["web"]["environment"]["SOCIAL_AUTH_GOOGLE_OAUTH2_KEY"], "oauth.example.com")
            self.assertEqual(services["web"]["environment"]["SOCIAL_AUTH_GOOGLE_OAUTH2_SECRET"], "example-secret")
            for service_name, service in services.items():
                if service_name != "web":
                    self.assertNotIn("SOCIAL_AUTH_GOOGLE_OAUTH2_SECRET", service.get("environment", {}))
                    self.assertNotIn("SOCIAL_AUTH_GOOGLE_OAUTH2_KEY", service.get("environment", {}))

    def test_mail_delivery_uses_one_tls_mode_and_limits_secret_distribution(self):
        smtp = {"host": "smtp.example.com", "from_email": "login@example.com"}
        for security, port, use_ssl in (("starttls", "587", "false"), ("tls", "465", "true")):
            endpoints = {
                **ENDPOINTS,
                "smtp": {**smtp, "security": security, "username": "user", "password": "example$secret"},
            }
            for node in ("app-1", "app-2"):
                services = render_multihost_compose(compose_config(), endpoints, "lb", node_name=node)["services"]
                for name, service in services.items():
                    env = service.get("environment", {})
                    if name in {"web", "worker", "temporal-django-worker"}:
                        self.assertEqual(env["EMAIL_DEFAULT_FROM"], "login@example.com")
                        self.assertEqual(env["EMAIL_HOST_PASSWORD"], "example$$secret")
                        self.assertEqual(env["EMAIL_PORT"], port)
                        self.assertEqual(env["EMAIL_USE_SSL"], use_ssl)
                        self.assertNotEqual(env["EMAIL_USE_TLS"], use_ssl)
                    else:
                        self.assertNotIn("example$$secret", env.values())

        mail = {**smtp, "security": "starttls", "port": 2525}
        services = render_multihost_compose(compose_config(), {**ENDPOINTS, "smtp": mail}, "lb")["services"]
        self.assertEqual(services["web"]["environment"]["EMAIL_PORT"], "2525")
        self.assertEqual(services["web"]["environment"]["EMAIL_HOST_USER"], "")

    def test_rejects_ambiguous_or_invalid_smtp_config(self):
        smtp = {"host": "smtp.example.com", "from_email": "login@example.com", "security": "tls"}
        for invalid in (
            {"password": "example"},
            {"host": "smtp://mail"},
            {"port": True},
            {"port": 0},
            {"security": "plain"},
            {"from_email": "test@example.com\r\nFrom: other@example.com"},
            {"username": "example", "password": "example\nsecret"},
            {"unrecognized_key": False},
        ):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "smtp"):
                render_multihost_compose(compose_config(), {**ENDPOINTS, "smtp": {**smtp, **invalid}}, "lb")
        with self.assertRaisesRegex(ValueError, "overrides"):
            render_multihost_compose(
                compose_config(),
                {
                    **ENDPOINTS,
                    "smtp": smtp,
                    "service_environment_overrides": {"web": {"EMAIL_HOST": "other.example.com"}},
                },
                "lb",
            )

    def test_rejects_incomplete_or_ambiguous_identity_settings(self):
        for invalid in (
            {"multi_org_enabled": "false"},
            {"google_oauth_client_id": "example"},
            {"google_oauth_client_secret": "example"},
            {"google_oauth_client_id": "example", "google_oauth_client_secret": "$ENV"},
            {"service_environment_overrides": {"worker": {"MULTI_ORG_ENABLED": "true"}}},
        ):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "multi_org|google_oauth|MULTI_ORG"):
                render_multihost_compose(compose_config(), {**ENDPOINTS, **invalid}, "lb")

    def test_replay_writes_cannot_move_outside_retention_prefixes(self):
        for key in ("SESSION_RECORDING_V2_S3_BUCKET", "SESSION_RECORDING_V2_S3_PREFIX"):
            endpoints = {**ENDPOINTS, "service_environment_overrides": {"web": {key: "other"}}}
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "retention rules"):
                render_multihost_compose(compose_config(), endpoints, "lb")

    def test_refuses_ambiguous_dual_write_setting(self):
        with self.assertRaisesRegex(ValueError, "native_json_dual_write"):
            render_multihost_compose(compose_config(), {**ENDPOINTS, "native_json_dual_write": "false"}, "lb")

    def test_all_shards_accept_native_and_http_queries(self):
        endpoints = {**ENDPOINTS, "clickhouse_hosts": ",".join(f"10.20.0.{i}:9000" for i in range(11, 17))}
        rendered = render_multihost_compose(compose_config(), endpoints, "lb")
        self.assertEqual(rendered["services"]["kafka-init"]["environment"]["KAFKA_EVENT_PARTITIONS"], "6")
        cfg = rendered["configs"]["clickhouse-haproxy"]["content"]
        for port in (9000, 8123):
            self.assertIn(f"bind :{port}", cfg)
            for i in range(11, 17):
                self.assertIn(f"10.20.0.{i}:{port} check", cfg)
        self.assertIn("option httpchk GET /ping", cfg)

    def test_private_ai_is_opt_in_and_isolates_provider_credentials(self):
        self.assertNotIn("private-ai", render_multihost_compose(compose_config(), ENDPOINTS, "lb")["services"])
        for provider in ("deepseek", "qwen", "zhipu", "openai"):
            config = {"provider": provider, "model": "test-model", "api_key": "example-provider-key"}
            services = render_multihost_compose(compose_config(), ENDPOINTS, "lb", ai_config=config)["services"]
            gateway = services.pop("private-ai")
            self.assertEqual(gateway["image"], "private-posthog-ai-gateway:local")
            self.assertEqual(gateway["pull_policy"], "never")
            self.assertEqual(gateway["healthcheck"]["test"], ["CMD", "/gateway", "--healthcheck"])
            self.assertNotIn(config["api_key"], json.dumps(gateway["build"]))
            self.assertNotIn("ports", gateway)
            self.assertNotIn(config["api_key"], json.dumps(services))
            self.assertEqual(gateway["environment"]["PROVIDER"], provider)
            self.assertNotIn("THINKING_MODE", gateway["environment"])
            self.assertEqual(
                services["web"]["environment"]["AI_GATEWAY_API_KEY"], gateway["environment"]["GATEWAY_TOKEN"]
            )
            self.assertEqual(services["web"]["environment"]["SELF_MANAGED_AI_PROVIDER"], provider)
            self.assertEqual(services["web"]["environment"]["SELF_MANAGED_AI_MODEL"], gateway["environment"]["MODEL"])
            self.assertEqual(services["web"]["environment"]["AI_GATEWAY_URL"], "http://private-ai:8080/v1")

    def test_only_gateway_gets_alternate_provider_credentials(self):
        config = {
            "provider": "deepseek",
            "model": "demo",
            "api_key": "synthetic-primary",
            "routes": "deepseek:demo2,qwen:demo3,zhipu:demo4,openai:gpt-4.1-mini",
            "qwen_api_key": "synthetic-q",
            "zhipu_api_key": "synthetic-z",
            "openai_api_key": "synthetic-o",
        }
        services = render_multihost_compose(compose_config(), ENDPOINTS, "lb", ai_config=config)["services"]
        gateway = services.pop("private-ai")["environment"]
        self.assertEqual(gateway["SELF_MANAGED_AI_ROUTES"], config["routes"])
        self.assertEqual(gateway["QWEN_PROVIDER_KEY"], config["qwen_api_key"])
        self.assertEqual(gateway["ZHIPU_PROVIDER_KEY"], config["zhipu_api_key"])
        self.assertEqual(gateway["OPENAI_PROVIDER_KEY"], config["openai_api_key"])
        for service in ("web", "worker", "temporal-django-worker"):
            self.assertEqual(services[service]["environment"]["SELF_MANAGED_AI_ROUTES"], config["routes"])
        for key in ("api_key", "qwen_api_key", "zhipu_api_key", "openai_api_key"):
            self.assertNotIn(config[key], json.dumps(services))
        for invalid in [
            {"routes": "qwen:demo"},
            {"routes": "openai:gpt-4.1-mini"},
            {"provider": "openai", "thinking": "disabled"},
            {"routes": "openai:gpt-4.1-mini", "openai_api_key": "synthetic-o", "thinking": "enabled"},
            {"routes": "zhipu:demo", "zhipu_api_key": "synthetic-primary"},
            {"routes": "unknown:demo"},
            {"routes": "deepseek:../demo"},
            {"routes": "deepseek:a,deepseek:a"},
            {"qwen_api_key": "unused"},
            {"model": "managed:deepseek:extra"},
            {"routes": None},
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                render_multihost_compose(
                    compose_config(),
                    ENDPOINTS,
                    "lb",
                    ai_config={
                        "provider": "deepseek",
                        "model": "demo",
                        "api_key": "synthetic-primary",
                        **invalid,
                    },
                )

    def test_thinking_option_is_scoped_to_the_gateway(self):
        for provider in ("deepseek", "qwen", "zhipu"):
            for mode in ("enabled", "disabled"):
                config = {"provider": provider, "model": "test-model", "api_key": "synthetic", "thinking": mode}
                for node in ("app-1", "app-2"):
                    services = render_multihost_compose(compose_config(), ENDPOINTS, "lb", node, ai_config=config)[
                        "services"
                    ]
                    gateway = services.pop("private-ai")
                    self.assertEqual(gateway["environment"]["THINKING_MODE"], mode)
                    self.assertNotIn("THINKING_MODE", json.dumps(services))

    def test_rendering_does_not_rotate_or_share_gateway_tokens(self):
        config = {"provider": "deepseek", "model": "test-model", "api_key": "example-provider-key"}
        tokens = {"app-1": "a" * 64, "app-2": "b" * 64}
        for host, other in (("app-1", "app-2"), ("app-2", "app-1")):
            for _ in range(2):
                result = render_multihost_compose(
                    compose_config(), {**ENDPOINTS, "private_ai_tokens": tokens}, "lb", node_name=host, ai_config=config
                )
                services = result["services"]
                self.assertEqual(services["private-ai"]["environment"]["GATEWAY_TOKEN"], tokens[host])
                self.assertEqual(services["web"]["environment"]["AI_GATEWAY_API_KEY"], tokens[host])
                self.assertNotIn(tokens[other], json.dumps(result))
        for invalid in (None, {}, {"app-1": "a" * 64}, {**tokens, "app-2": "a" * 64}, {**tokens, "app-1": "short"}):
            with self.subTest(tokens=invalid), self.assertRaisesRegex(ValueError, "gateway tokens"):
                render_multihost_compose(
                    compose_config(), {**ENDPOINTS, "private_ai_tokens": invalid}, "lb", ai_config=config
                )

    def test_multiple_ports_or_alias_spellings_do_not_count_as_distinct_hosts(self):
        for key in ("kafka_hosts", "clickhouse_hosts"):
            endpoints = {**ENDPOINTS, key: "a.internal:9000,b.internal:9000,c.internal:9000,A.INTERNAL.:9001"}
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "unique"):
                render_multihost_compose(compose_config(), endpoints, "lb")

    def test_rejects_fewer_than_three_kafka_brokers_for_replicated_topics(self) -> None:
        endpoints = deepcopy(ENDPOINTS)
        endpoints["kafka_hosts"] = "kafka-1.internal:9092,kafka-2.internal:9092"

        with self.assertRaisesRegex(ValueError, "at least three unique Kafka brokers"):
            render_multihost_compose(deepcopy(compose_config()), endpoints, "direct")

    def test_rejects_fewer_than_three_clickhouse_nodes(self) -> None:
        endpoints = deepcopy(ENDPOINTS)
        endpoints["clickhouse_hosts"] = "ch-1.internal:9000,ch-2.internal:9000"

        with self.assertRaisesRegex(ValueError, "at least three unique ClickHouse nodes"):
            render_multihost_compose(deepcopy(compose_config()), endpoints, "direct")

    def test_rejects_public_postgres_hosts(self) -> None:
        endpoints = deepcopy(ENDPOINTS)
        endpoints["postgres_hosts"] = "8.8.8.8:5433,10.20.0.12:5433,10.20.0.13:5433"

        with self.assertRaisesRegex(ValueError, "private PostgreSQL data-node IPs"):
            render_multihost_compose(deepcopy(compose_config()), endpoints, "direct")

    def test_rejects_duplicate_clickhouse_nodes(self) -> None:
        endpoints = deepcopy(ENDPOINTS)
        endpoints["clickhouse_hosts"] = "ch-1.internal:9000,ch-2.internal:9000,ch-1.internal:9000"

        with self.assertRaisesRegex(ValueError, "at least three unique ClickHouse nodes"):
            render_multihost_compose(deepcopy(compose_config()), endpoints, "direct")

    def test_requires_clickhouse_user_created_by_data_node_configuration(self) -> None:
        endpoints = deepcopy(ENDPOINTS)
        endpoints["clickhouse_user"] = "posthog"

        with self.assertRaisesRegex(ValueError, "clickhouse_user must be app"):
            render_multihost_compose(deepcopy(compose_config()), endpoints, "direct")

    def test_normalizes_installer_paths_to_checkout_paths(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "rust").mkdir()
            (root / "docker/kafka").mkdir(parents=True)
            (root / "docker/kafka/topics.txt").touch()
            (root / "docker/kafka/init-topics.sh").touch()
            services = {
                "capture": {"build": {"context": str(root / "posthog/rust"), "dockerfile": "Dockerfile"}},
                "kafka-init": {
                    "volumes": [
                        {
                            "type": "bind",
                            "source": str(root / "posthog/docker/kafka/topics.txt"),
                            "target": "/topics.txt",
                        },
                        {
                            "type": "bind",
                            "source": str(root / "posthog/docker/kafka/init-topics.sh"),
                            "target": "/init-topics.sh",
                        },
                    ]
                },
            }

            _normalize_repository_paths(services, str(root))

        self.assertEqual(services["capture"]["build"]["context"], str((root / "rust").resolve()))
        self.assertEqual(
            services["kafka-init"]["volumes"][0]["source"], str((root / "docker/kafka/topics.txt").resolve())
        )
        self.assertEqual(
            services["kafka-init"]["volumes"][1]["source"], str((root / "docker/kafka/init-topics.sh").resolve())
        )

    def test_endpoint_example_contains_every_required_setting(self) -> None:
        example = json.loads(Path(__file__).with_name("endpoints.example.json").read_text())

        self.assertEqual(REQUIRED_ENDPOINTS - example.keys(), set())

    def test_removes_state_services_and_rewrites_app_connections(self) -> None:
        rendered = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct")
        services = rendered["services"]

        for service_name in ("db", "clickhouse", "kafka"):
            with self.subTest(service=service_name):
                self.assertNotIn(service_name, services)
        self.assertEqual(rendered["volumes"], {})
        environment = services["web"]["environment"]
        self.assertEqual(environment["DATABASE_URL"], "postgres://posthog:secret@postgres-router:5432/posthog")
        self.assertEqual(
            environment["PERSONS_DB_READER_URL"], "postgres://posthog:secret@postgres-router:5432/posthog_persons"
        )
        self.assertEqual(
            environment["CYCLOTRON_NODE_DATABASE_URL"],
            "postgres://posthog:secret@postgres-router:5432/cyclotron_node",
        )
        self.assertEqual(environment["PGHOST"], "postgres-router")
        self.assertEqual(environment["PGPORT"], "5432")
        self.assertEqual(environment["PGUSER"], "posthog")
        self.assertEqual(environment["PGPASSWORD"], "secret")
        self.assertEqual(environment["CLICKHOUSE_HOST"], "clickhouse-router")
        self.assertEqual(environment["CLICKHOUSE_USER"], "app")
        self.assertEqual(environment["CLICKHOUSE_PASSWORD"], ENDPOINTS["clickhouse_password"])
        self.assertEqual(environment["CLICKHOUSE_LOGS_CLUSTER_HOST"], "clickhouse-router")
        self.assertEqual(environment["CLICKHOUSE_SECURE"], "false")
        router = services["clickhouse-router"]
        self.assertEqual(router["image"], "haproxy:3.2.27-alpine")
        self.assertIn("ch-1.internal:9000", rendered["configs"]["clickhouse-haproxy"]["content"])
        self.assertIn("ch-2.internal:9000", rendered["configs"]["clickhouse-haproxy"]["content"])
        self.assertIn("ch-3.internal:9000", rendered["configs"]["clickhouse-haproxy"]["content"])
        self.assertEqual(rendered["services"]["seaweedfs-router"]["image"], "haproxy:3.2.27-alpine")
        seaweedfs_config = rendered["configs"]["seaweedfs-haproxy"]["content"]
        self.assertIn("10.20.0.11:8333", seaweedfs_config)
        self.assertIn("10.20.0.12:8333", seaweedfs_config)
        self.assertIn("10.20.0.13:8333", seaweedfs_config)
        temporal_config = rendered["configs"]["temporal-haproxy"]["content"]
        self.assertIn("10.20.0.11:7233", temporal_config)
        self.assertIn("10.20.0.12:7233", temporal_config)
        self.assertIn("10.20.0.13:7233", temporal_config)
        self.assertEqual(temporal_config.count("init-state fully-down on-marked-down shutdown-sessions"), 3)
        self.assertIn("nbsrv(temporal_nodes) gt 0", temporal_config)
        self.assertIn("option redispatch 1", temporal_config)
        self.assertIn("tcp-check expect binary 00000000020801", temporal_config)
        request = bytes.fromhex(temporal_config.split("tcp-check send-binary ")[1].splitlines()[0])
        self.assertIn(b"/grpc.health.v1.Health/Check", request)
        self.assertTrue(request.endswith(b"temporal.api.workflowservice.v1.WorkflowService"))
        self.assertIn("http://127.0.0.1:8404/readyz", services["temporal-router"]["healthcheck"]["test"])
        self.assertEqual(rendered["services"]["temporal-router"]["image"], "haproxy:3.2.27-alpine")
        postgres_router = services["postgres-router"]
        self.assertEqual(postgres_router["image"], "haproxy:3.2.27-alpine")
        self.assertIn("bind :5432", rendered["configs"]["postgres-haproxy"]["content"])
        self.assertIn("timeout server 30m", rendered["configs"]["postgres-haproxy"]["content"])
        self.assertIn("timeout client 30m", rendered["configs"]["postgres-haproxy"]["content"])
        self.assertIn("on-marked-down shutdown-sessions", rendered["configs"]["postgres-haproxy"]["content"])
        self.assertIn("server pg1 10.20.0.11:5433 check port 8008", rendered["configs"]["postgres-haproxy"]["content"])
        self.assertIn(
            "http-check send meth GET uri /primary ver HTTP/1.1", rendered["configs"]["postgres-haproxy"]["content"]
        )
        self.assertEqual(environment["KAFKA_HOSTS"], ENDPOINTS["kafka_hosts"])
        self.assertEqual(environment["REDIS_URL"], "redis://:redis-secret@redis-router:6379/0")
        self.assertEqual(environment["LOGS_REDIS_HOST"], "redis-router")
        self.assertEqual(environment["LOGS_REDIS_PORT"], "6379")
        self.assertEqual(environment["LOGS_REDIS_TLS"], "false")
        redis_router = services["redis-router"]
        self.assertEqual(redis_router["image"], "haproxy:3.2.27-alpine")
        redis_config = rendered["configs"]["redis-haproxy"]["content"]
        self.assertIn("server redis1 10.20.0.11:6379 check", redis_config)
        self.assertIn(
            "tcp-check send-binary 2a320d0a24340d0a415554480d0a2431320d0a72656469732d736563726574", redis_config
        )
        for cache in ("redis", "flags-redis", "valkey"):
            mounts = services[f"{cache}-router"]["configs"]
            self.assertIn({"source": "redis-election", "target": "/usr/local/etc/haproxy/election.lua"}, mounts)
            route = rendered["configs"][f"{cache}-haproxy"]["content"]
            self.assertIn(
                "tcp-check expect string role:master\n    tcp-check expect rstring min_slaves_good_slaves:[1-9]\n",
                route,
            )
            self.assertIn("tcp-request content lua.await-primary if { nbsrv(redis_primary_nodes) eq 0 }", route)
            self.assertIn("tcp-request content reject unless { nbsrv(redis_primary_nodes) eq 1 }", route)
            self.assertIn("on-marked-down shutdown-sessions", route)
        flags_redis_config = rendered["configs"]["flags-redis-haproxy"]["content"]
        self.assertIn("bind :6380", flags_redis_config)
        self.assertIn("server redis1 10.20.0.11:6380 check", flags_redis_config)
        self.assertIn(b"flags-redis-secret".hex(), flags_redis_config)
        valkey_config = rendered["configs"]["valkey-haproxy"]["content"]
        self.assertIn("bind :6381", valkey_config)
        self.assertIn("server redis1 10.20.0.11:6381 check", valkey_config)
        self.assertIn(b"*2\r\n$4\r\nAUTH\r\n$13\r\nvalkey-secret\r\n".hex(), valkey_config)
        self.assertEqual(environment["OBJECT_STORAGE_ENDPOINT"], "http://seaweedfs-router:8333")
        self.assertEqual(environment["OBJECT_STORAGE_ACCESS_KEY_ID"], ENDPOINTS["object_storage_access_key_id"])
        self.assertEqual(environment["OBJECT_STORAGE_SECRET_ACCESS_KEY"], ENDPOINTS["object_storage_secret_access_key"])
        self.assertEqual(environment["OBJECT_STORAGE_PUBLIC_ENDPOINT"], ENDPOINTS["object_storage_public_endpoint"])
        self.assertEqual(environment["BATCH_EXPORT_OBJECT_STORAGE_ENDPOINT"], "http://seaweedfs-router:8333")
        self.assertEqual(environment["BATCH_EXPORTS_FILE_DOWNLOAD_BUCKET"], "posthog-files")
        for app in ("web", "worker"):
            self.assertNotIn("BATCH_EXPORT_STAGE_SECRET_ACCESS_KEY", services[app]["environment"])
        temporal = services["temporal-django-worker"]["environment"]
        self.assertEqual(temporal["OBJECT_STORAGE_ENABLED"], "true")
        self.assertEqual(temporal["BATCH_EXPORT_STAGE_ACCESS_KEY_ID"], "stage-key")
        self.assertEqual(temporal["BATCH_EXPORT_STAGE_SECRET_ACCESS_KEY"], "stage-secret-example")
        self.assertEqual(temporal["BATCH_EXPORT_INTERNAL_STAGING_BUCKET"], "posthog-stage")
        self.assertEqual(temporal["BATCH_EXPORT_CLICKHOUSE_OBJECT_STORAGE_ENDPOINT"], "http://127.0.0.1:18334")
        self.assertEqual(environment["OBJECT_STORAGE_REGION"], ENDPOINTS["object_storage_region"])
        for service_name in ("web", "worker", "temporal-django-worker", "feature-flags"):
            with self.subTest(service=service_name):
                self.assertEqual(
                    services[service_name]["environment"]["FLAGS_REDIS_URL"],
                    "redis://:flags-redis-secret@flags-redis-router:6380/0",
                )
        replay_environment = services["ingestion-sessionreplay"]["environment"]
        self.assertEqual(replay_environment["SESSION_RECORDING_V2_S3_ENDPOINT"], "http://seaweedfs-router:8333")
        self.assertEqual(
            replay_environment["SESSION_RECORDING_V2_S3_ACCESS_KEY_ID"], ENDPOINTS["session_replay_access_key_id"]
        )
        self.assertEqual(
            replay_environment["SESSION_RECORDING_V2_S3_SECRET_ACCESS_KEY"],
            ENDPOINTS["session_replay_secret_access_key"],
        )
        self.assertEqual(environment["TEMPORAL_HOST"], "temporal-router")
        self.assertEqual(environment["TEMPORAL_CLI_ADDRESS"], "temporal-router:7233")
        self.assertEqual(services["worker"]["environment"]["TEMPORAL_HOST"], "temporal-router")
        self.assertEqual(environment["ETCD_ENDPOINTS"], ENDPOINTS["etcd_endpoints"])
        self.assertEqual(environment["CDP_VALKEY_HOST"], "valkey-router")
        self.assertEqual(environment["CDP_VALKEY_PASSWORD"], "valkey-secret")
        self.assertEqual(environment["CDP_VALKEY_PORT"], str(ENDPOINTS["valkey_port"]))
        self.assertEqual(
            services["cymbal"]["environment"]["PERSONS_URL"],
            "postgres://posthog:secret@postgres-router:5432/posthog",
        )
        self.assertEqual(
            services["cymbal"]["environment"]["ISSUE_BUCKETS_REDIS_URL"],
            "redis://:redis-secret@redis-router:6379/0",
        )
        self.assertEqual(services["kafka-init"]["profiles"], ["init"])
        self.assertEqual(services["kafka-init"]["environment"]["KAFKA_HOSTS"], ENDPOINTS["kafka_hosts"])
        self.assertEqual(services["kafka-init"]["environment"]["KAFKA_TOPIC_REPLICATION_FACTOR"], "3")
        self.assertEqual(services["kafka-init"]["environment"]["KAFKA_EVENT_PARTITIONS"], "3")
        self.assertIn(ENDPOINTS["etcd_endpoints"], services["personhog-etcd-init"]["entrypoint"][1])
        self.assertIn("postgres-router", services["personhog-tables-ready"]["entrypoint"][2])
        self.assertEqual(services["personhog-tables-ready"]["environment"]["PGPASSWORD"], "secret")
        self.assertNotIn("depends_on", services["streaming-consumer"])
        self.assertIn("reverse_proxy seaweedfs-router:8333", services["proxy"]["environment"]["CADDYFILE"])
        self.assertEqual(
            services["proxy"]["depends_on"],
            {
                "web": {"condition": "service_healthy"},
                "seaweedfs-router": {"condition": "service_healthy"},
            },
        )
        self.assertIn("/_readyz", services["web"]["healthcheck"]["test"][-1])
        self.assertNotIn("healthcheck", services["migrator"])
        web_dependencies = services["web"]["depends_on"]
        self.assertEqual(
            set(web_dependencies),
            {
                "clickhouse-router",
                "flags-redis-router",
                "postgres-router",
                "redis-router",
                "seaweedfs-router",
                "temporal-router",
                "valkey-router",
            },
        )
        self.assertTrue(all(dependency["condition"] == "service_healthy" for dependency in web_dependencies.values()))
        self.assertTrue(all(set(service.get("depends_on", {})) <= services.keys() for service in services.values()))

    def test_separates_migrations_and_the_celery_scheduler(self) -> None:
        services = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct")["services"]

        self.assertEqual(services["web"]["command"], ["./bin/docker-server"])
        self.assertNotIn("volumes", services["web"])
        self.assertEqual(services["worker"]["command"], ["./bin/docker-worker-celery"])
        self.assertEqual(services["celery-beat"]["command"], ["./bin/docker-worker-beat"])
        self.assertNotIn("profiles", services["celery-beat"])
        self.assertEqual(services["temporal-django-worker"]["command"], ["./bin/temporal-django-worker"])
        self.assertNotIn("volumes", services["temporal-django-worker"])

    def test_app_nodes_share_the_redbeat_lock_backend(self) -> None:
        app_1 = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct", node_name="app-1")
        app_2 = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct", node_name="app-2")

        self.assertIn("celery-beat", app_1["services"])
        self.assertNotIn("profiles", app_1["services"]["celery-beat"])
        for app in (app_1, app_2):
            beat = app["services"]["celery-beat"]
            self.assertNotIn("profiles", beat)
            self.assertEqual(beat["restart"], "unless-stopped")
            self.assertIn("redis-router", beat["environment"]["CELERY_REDBEAT_REDIS_URL"])
            self.assertEqual(app["services"]["worker"]["command"], ["./bin/docker-worker-celery"])
        self.assertEqual(
            app_1["services"]["celery-beat"]["environment"]["CELERY_REDBEAT_REDIS_URL"],
            app_2["services"]["celery-beat"]["environment"]["CELERY_REDBEAT_REDIS_URL"],
        )

    def test_one_shot_initialization_services_only_exist_on_primary_app_node(self) -> None:
        app_1 = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct", node_name="app-1")
        app_2 = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct", node_name="app-2")

        for service_name in ("kafka-init", "personhog-etcd-init", "personhog-tables-ready"):
            with self.subTest(service=service_name):
                self.assertIn(service_name, app_1["services"])
                self.assertNotIn(service_name, app_2["services"])

    def test_runtime_services_do_not_depend_on_init_profiles(self) -> None:
        config = deepcopy(compose_config())
        config["services"]["cyclotron-node-migrate"] = {"image": "migrate"}
        jobs = ("kafka-init", "personhog-etcd-init", "personhog-tables-ready", "cyclotron-node-migrate")
        config["services"]["streaming-consumer"] = {"image": "posthog", "depends_on": list(jobs)}
        config["services"]["web"]["depends_on"] = {
            name: {"condition": "service_completed_successfully"} for name in jobs
        }
        config["services"]["web"]["depends_on"]["personhog-router"] = {"condition": "service_started"}
        config["services"]["personhog-router"] = {"image": "router"}
        for name in ("app-1", "app-2"):
            services = render_multihost_compose(config, ENDPOINTS, "direct", node_name=name)["services"]
            for service in services.values():
                if not service.get("profiles"):
                    self.assertFalse(set(jobs).intersection(service.get("depends_on", {})))
            if name == "app-1":
                self.assertEqual(services["cyclotron-node-migrate"]["profiles"], ["init"])
                self.assertNotIn("ingress", services["migrator"]["networks"])
                self.assertNotIn("personhog-router", services["migrator"]["depends_on"])
            else:
                self.assertNotIn("cyclotron-node-migrate", services)

    def test_local_workflow_matchers_keep_signing_material_and_ports_out_of_the_consumer(self) -> None:
        config = compose_config()
        config["services"]["plugins"] = {
            "image": "posthog-node",
            "environment": {
                "SECRET_KEY": "not-a-real-key",
                "CYCLOTRON_NODE_DATABASE_URL": "postgres://db/cyclotron_node",
                "REDIS_URL": "redis://redis7:6379",
                "INTERNAL_API_SECRET": "unused",
                "KAFKA_HOSTS": "kafka:9092",
                "CDP_VALKEY_HOST": "valkey",
                "CDP_VALKEY_PORT": "6379",
            },
        }
        keys = generate_workflow_keys()
        previous = generate_workflow_keys()
        keys["workflows_cancel"] += "," + previous["workflows_cancel"]
        endpoints = {
            **ENDPOINTS,
            "workflow_signing_keys": keys,
            "email_attachment_access_key_id": "mail-key",
            "email_attachment_secret_access_key": "mail-secret",
        }
        for node in ("app-1", "app-2"):
            with self.subTest(node=node):
                svc = render_multihost_compose(config, endpoints, "lb", node_name=node)["services"]
                matcher = svc[MATCHER]
                self.assertEqual(matcher["image"], "private-posthog-node:local")
                self.assertEqual(matcher["environment"]["PLUGIN_SERVER_MODE"], "cdp-hogflow-subscription-matcher")
                self.assertEqual(matcher["environment"]["KAFKA_HOSTS"], ENDPOINTS["kafka_hosts"])
                self.assertEqual(
                    matcher["environment"]["CYCLOTRON_NODE_DATABASE_URL"],
                    "postgres://posthog:secret@postgres-router:5432/cyclotron_node",
                )
                self.assertEqual(matcher["environment"]["SELF_MANAGED_REDIS_FAILOVER"], "true")
                self.assertEqual(matcher["healthcheck"], svc["plugins"]["healthcheck"])
                self.assertNotIn("ports", matcher)
                self.assertNotIn("SECRET_KEY", matcher["environment"])
                self.assertNotIn("INTERNAL_API_SECRET", matcher["environment"])
                self.assertEqual(svc["plugins"]["environment"]["INTERNAL_API_BASE_URL"], "http://web:8000")
                env = svc["plugins"]["environment"]
                self.assertEqual(env["HOG_INVOCATION_RESULTS_ENABLED"], "true")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_TEAMS"], "*")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_VALKEY_HOST"], "valkey-router")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_VALKEY_PORT"], "6381")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_VALKEY_PASSWORD"], "valkey-secret")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_VALKEY_TLS"], "false")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_S3_BUCKET"], "posthog-files")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_S3_PREFIX"], "email-attachments")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_S3_ENDPOINT"], "http://seaweedfs-router:8333")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_S3_PUBLIC_ENDPOINT"], "https://posthog.example.com")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_S3_ACCESS_KEY_ID"], "mail-key")
                self.assertEqual(env["CDP_EMAIL_ATTACHMENTS_S3_SECRET_ACCESS_KEY"], "mail-secret")
                for name, service in svc.items():
                    if name != "plugins":
                        self.assertNotIn("mail-secret", json.dumps(service))
                        self.assertFalse(
                            any(key.startswith("CDP_EMAIL_ATTACHMENTS_") for key in service.get("environment", {}))
                        )
                        self.assertNotIn("HOG_INVOCATION_RESULTS_ENABLED", service.get("environment", {}))
                for purpose, value in keys.items():
                    if purpose == "email_links":
                        self.assertEqual(
                            {
                                n
                                for n, s in svc.items()
                                if s.get("environment", {}).get("CDP_LINK_SIGNING_KEYS") == value
                            },
                            {"plugins", MATCHER},
                        )
                        self.assertNotIn("ENCRYPTION_SALT_KEYS", matcher["environment"])
                        continue
                    name = purpose.upper() + "_JWT_SECRET"
                    holders = {n for n, s in svc.items() if s.get("environment", {}).get(name) == value}
                    self.assertEqual(holders, {"web", "worker", "temporal-django-worker", "plugins"})
                for name in ("worker", "celery-beat"):
                    self.assertEqual(svc[name]["environment"]["SELF_MANAGED_WORKFLOW_SCHEDULER"], "true")
                self.assertNotIn("SELF_MANAGED_WORKFLOW_SCHEDULER", svc["web"]["environment"])

    def test_workflow_keys_must_be_distinct_even_during_rotation(self) -> None:
        keys = generate_workflow_keys()
        for invalid in (
            {},
            {**keys, "workflows_cancel": "short"},
            {**keys, "workflows_cancel": keys["workflows_cancel"] + "," + keys["workflows_reschedule"]},
        ):
            with self.assertRaisesRegex(ValueError, "workflow"):
                render_multihost_compose(compose_config(), {**ENDPOINTS, "workflow_signing_keys": invalid}, "lb")
        with self.assertRaisesRegex(ValueError, "shared workflow"):
            render_multihost_compose(
                compose_config(),
                {
                    **ENDPOINTS,
                    "workflow_signing_keys": keys,
                    "service_environment_overrides": {"web": {"WORKFLOWS_CANCEL_JWT_SECRET": "wrong"}},
                },
                "lb",
            )
        self.assertNotIn(MATCHER, render_multihost_compose(compose_config(), ENDPOINTS, "lb")["services"])

    def test_cohort_writers_and_readers_share_the_migrated_database_on_both_hosts(self) -> None:
        config = compose_config()
        config["services"]["plugins"] = {}
        config["services"]["ingestion-ai"] = {
            "environment": {"BEHAVIORAL_COHORTS_DATABASE_URL": "postgres://db/posthog"}
        }
        endpoints = {**ENDPOINTS, "dedicated_cohort_database": True}
        url = "postgres://posthog:secret@postgres-router:5432/behavioral_cohorts"
        for node in ("app-1", "app-2"):
            with self.subTest(node=node):
                services = render_multihost_compose(config, endpoints, "lb", node_name=node)["services"]
                for name in ("plugins", "ingestion-ai"):
                    self.assertEqual(services[name]["environment"]["BEHAVIORAL_COHORTS_DATABASE_URL"], url)
                    self.assertIn("postgres-router", services[name]["depends_on"])
                self.assertEqual(services["plugins"]["environment"]["COHORT_MEMBERSHIP_VERSION_WRITES_ENABLED"], "true")
                self.assertEqual(services["feature-flags"]["environment"]["BEHAVIORAL_COHORTS_READ_DATABASE_URL"], url)
                if node == "app-2":
                    self.assertNotIn("behavioral-cohorts-migrate", services)
                    continue
                migrator = services["behavioral-cohorts-migrate"]
                self.assertEqual(migrator["environment"], {"BEHAVIORAL_COHORTS_DATABASE_URL": url})
                self.assertEqual(migrator["command"], ["behavioral-cohorts"])
                self.assertEqual(migrator["profiles"], ["init"])
                self.assertEqual(migrator["build"]["dockerfile"], "Dockerfile.sqlx-migrate")
                self.assertEqual(migrator["image"], "private-posthog-sqlx-migrate:local")
                self.assertEqual(migrator["restart"], "no")
                self.assertIn("postgres-router", migrator["depends_on"])

    def test_cohort_database_transition_is_explicit_for_existing_deployments(self) -> None:
        config = compose_config()
        config["services"]["plugins"] = {"environment": {"BEHAVIORAL_COHORTS_DATABASE_URL": "postgres://db/posthog"}}
        services = render_multihost_compose(config, ENDPOINTS, "lb")["services"]
        self.assertNotIn("behavioral-cohorts-migrate", services)
        self.assertTrue(services["plugins"]["environment"]["BEHAVIORAL_COHORTS_DATABASE_URL"].endswith("/posthog"))
        self.assertNotIn("COHORT_MEMBERSHIP_VERSION_WRITES_ENABLED", services["plugins"]["environment"])
        with self.assertRaisesRegex(ValueError, "dedicated_cohort_database"):
            render_multihost_compose(config, {**ENDPOINTS, "dedicated_cohort_database": "false"}, "lb")
        for service, key in (
            ("plugins", "COHORT_MEMBERSHIP_VERSION_WRITES_ENABLED"),
            ("feature-flags", "BEHAVIORAL_COHORTS_READ_DATABASE_URL"),
            ("behavioral-cohorts-migrate", "BEHAVIORAL_COHORTS_DATABASE_URL"),
        ):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "dedicated_cohort_database"):
                render_multihost_compose(
                    config,
                    {
                        **ENDPOINTS,
                        "dedicated_cohort_database": True,
                        "service_environment_overrides": {service: {key: "other"}},
                    },
                    "lb",
                )

    def test_app_two_drops_dependencies_on_one_time_init_services(self) -> None:
        config = deepcopy(compose_config())
        config["services"]["streaming-consumer"] = {"image": "posthog", "depends_on": ["kafka-init"]}

        services = render_multihost_compose(config, ENDPOINTS, "direct", node_name="app-2")["services"]

        self.assertNotIn("kafka-init", services)
        self.assertNotIn("depends_on", services["streaming-consumer"])

    def test_rejects_unknown_application_node(self) -> None:
        with self.assertRaisesRegex(ValueError, "app-1 or app-2"):
            render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct", node_name="app-3")

    def test_rust_workers_build_from_local_sources_and_probe_database_connections(self):
        config = compose_config()
        config["services"]["personhog-replica"] = {"build": {"args": {"BIN": "personhog-replica"}}}
        config["services"]["cyclotron-node-migrate"] = {"image": "ghcr.io/posthog/posthog/sqlx-migrate:master"}
        services = render_multihost_compose(config, ENDPOINTS, "direct", build_context="/checkout")["services"]
        for binary, databases in (("feature-flags", "persons behavioral-cohorts"), ("personhog-replica", "persons")):
            service = services[binary]
            self.assertEqual(
                service["build"],
                {
                    "context": "/checkout",
                    "dockerfile": "rust/Dockerfile.self-managed",
                    "args": {"BIN": binary, "SQLX_DATABASES": databases},
                },
            )
            self.assertEqual(service["image"], f"private-posthog-{binary}:local")
            self.assertEqual(service["pull_policy"], "never")
        self.assertEqual(services["personhog-replica"]["environment"]["PG_TEST_BEFORE_ACQUIRE"], "true")
        self.assertEqual(services["cyclotron-node-migrate"]["build"]["dockerfile"], "Dockerfile.sqlx-migrate")

    def test_small_definition_batches_flush_for_both_topics_and_keep_overrides(self) -> None:
        config = deepcopy(compose_config())
        for name in ("property-defs-rs", "property-defs-ai"):
            config["services"][name] = {"environment": {"KAFKA_HOSTS": "kafka:9092"}}
        endpoints = {**ENDPOINTS, "service_environment_overrides": {"property-defs-ai": {"MAX_ISSUE_PERIOD": 7}}}
        services = render_multihost_compose(config, endpoints, "direct")["services"]
        for name, period in (("property-defs-rs", "3"), ("property-defs-ai", "7")):
            environment = services[name]["environment"]
            self.assertEqual(environment["PRODUCER_DRAIN_INTERVAL_SECS"], "1")
            self.assertEqual(environment["MAX_ISSUE_PERIOD"], period)
            self.assertEqual(environment["KAFKA_CONSUMER_AUTO_COMMIT"], "false")
            self.assertEqual(environment["KAFKA_CONSUMER_OFFSET_RESET"], "earliest")
            self.assertEqual(environment["PERSONHOG_ADDR"], "http://personhog-router:50052")
            self.assertIn("http://127.0.0.1:3301/_readiness", services[name]["healthcheck"]["test"])
            self.assertEqual(environment["KAFKA_HOSTS"], ENDPOINTS["kafka_hosts"])
        self.assertNotIn("MAX_ISSUE_PERIOD", services["web"]["environment"])

    def test_definition_workers_require_post_write_commits_and_resolve_groups_on_their_host(self) -> None:
        config = compose_config()
        config["services"]["personhog-leader"] = {"image": "leader", "networks": {"default": None}}
        config["services"]["personhog-router"] = {"image": "router"}
        config["services"]["property-defs-rs"] = {"environment": {"KAFKA_HOSTS": "kafka:9092"}}
        endpoints = {**ENDPOINTS, "domain": DOMAIN, "app_addresses": {"app-1": "10.20.0.21", "app-2": "10.20.0.22"}}
        with tempfile.TemporaryDirectory() as root:
            app = prepare_app(config, endpoints, Path(root), "posthog-cluster-lab", cached_workers=False, dual_app=True)
        for prefix in ("", "second-"):
            env = app["services"][prefix + "property-defs-rs"]["environment"]
            self.assertEqual(env["PERSONHOG_ADDR"], f"http://{prefix}personhog-router:50052")
        overrides = {"property-defs-rs": {"KAFKA_CONSUMER_AUTO_COMMIT": "true"}}
        with self.assertRaisesRegex(ValueError, "after their database writes"):
            render_multihost_compose(config, {**ENDPOINTS, "service_environment_overrides": overrides}, "direct")

    def test_retention_features_match_both_consumers_and_preserve_other_flags(self) -> None:
        config = deepcopy(compose_config())
        config["services"]["ingestion-traces"] = {
            "image": "posthog-node",
            "environment": {"PLUGIN_SERVER_MODE": "ingestion-traces"},
        }
        endpoints = {
            **ENDPOINTS,
            "service_environment_overrides": {"web": {"PERSISTED_FEATURE_FLAGS": "other-flag"}},
        }
        flags = {
            "logs-settings-custom-retention",
            "logs-settings-retention-rules",
            "tracing-settings-retention",
            "tracing-settings-retention-rules",
        }
        services = render_multihost_compose(config, endpoints, "direct", build_context="/checkout")["services"]
        for name in ("web", "worker", "celery-beat", "temporal-django-worker", "migrator"):
            environment = services[name]["environment"]
            self.assertEqual(set(environment["POSTHOG_FEATURE_FLAGS_FORCE_ENABLED"].split(",")), flags)
            extra = {"other-flag"} if name in ("web", "migrator") else set()
            self.assertEqual(set(environment["PERSISTED_FEATURE_FLAGS"].split(",")), flags | extra)
        self.assertEqual(services["ingestion-logs"]["environment"]["LOGS_RETENTION_ENABLED_TEAMS"], "*")
        self.assertEqual(services["ingestion-traces"]["environment"]["TRACES_RETENTION_ENABLED_TEAMS"], "*")
        self.assertNotIn("LOGS_RETENTION_ENABLED_TEAMS", services["ingestion-metrics"]["environment"])

    def test_retention_rules_are_hidden_if_ingestion_cannot_enforce_them(self) -> None:
        for override in ({"LOGS_RETENTION_KILLSWITCH": "true"}, {"LOGS_RETENTION_ENABLED_TEAMS": "12"}):
            endpoints = {**ENDPOINTS, "service_environment_overrides": {"ingestion-logs": override}}
            with self.subTest(override=override):
                services = render_multihost_compose(deepcopy(compose_config()), endpoints, "direct")["services"]
                for key in ("PERSISTED_FEATURE_FLAGS", "POSTHOG_FEATURE_FLAGS_FORCE_ENABLED"):
                    self.assertEqual(services["web"]["environment"][key], "logs-settings-custom-retention")
                self.assertLessEqual(override.items(), services["ingestion-logs"]["environment"].items())

    def test_builds_application_and_node_images_from_the_checkout(self) -> None:
        services = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct", build_context="/checkout")
        services = services["services"]

        for name in ("web", "worker", "celery-beat", "temporal-django-worker"):
            self.assertEqual(services[name]["environment"]["OPT_OUT_CAPTURE"], "1")
            self.assertEqual(services[name]["build"]["args"]["EE_SOURCE"], "docker/oss-placeholder")
            self.assertEqual(services[name]["pull_policy"], "never")
            self.assertEqual(services[name]["environment"]["SELF_MANAGED_LOCAL_FEATURES"], "true")
        for name in ("ingestion-logs", "ingestion-metrics", "ingestion-sessionreplay"):
            self.assertEqual(services[name]["environment"]["SELF_MANAGED_REDIS_FAILOVER"], "true")
            self.assertIn("/_ready", services[name]["healthcheck"]["test"][-1])
        self.assertNotIn("SELF_MANAGED_REDIS_FAILOVER", services["web"]["environment"])
        for name in ("ingestion-logs", "ingestion-metrics", "livestream"):
            self.assertEqual(services[name]["pull_policy"], "never")
            self.assertTrue(services[name]["image"].startswith("private-posthog-"))
        self.assertEqual(
            services["ingestion-logs"]["build"],
            {
                "context": "/checkout",
                "dockerfile": "Dockerfile.node",
                "target": "node-runtime",
                "args": {"EE_SOURCE": "docker/oss-placeholder"},
            },
        )
        self.assertEqual(
            services["livestream"]["build"],
            {"context": "/checkout/livestream", "dockerfile": "Dockerfile.self-managed"},
        )

    def test_kafka_clients_use_the_full_broker_list_including_named_producer_slots(self) -> None:
        services = render_multihost_compose(compose_config(), ENDPOINTS, "direct")["services"]
        for name in ("ingestion-logs", "ingestion-metrics"):
            for client in (
                "CONSUMER",
                "PRODUCER",
                "INGESTION_DOWNSTREAM_PRODUCER",
                "INGESTION_SESSIONREPLAY_PRODUCER",
                "WARPSTREAM_METRICS_PRODUCER",
            ):
                self.assertEqual(
                    services[name]["environment"][f"KAFKA_{client}_METADATA_BROKER_LIST"], ENDPOINTS["kafka_hosts"]
                )
        for consumer in ("EVENT", "SESSION_RECORDING"):
            self.assertEqual(
                services["livestream"]["environment"][f"LIVESTREAM_CONSUMERS_{consumer}_BROKERS"],
                ENDPOINTS["kafka_hosts"],
            )
        self.assertNotIn("KAFKA_CONSUMER_METADATA_BROKER_LIST", services["web"]["environment"])

    def test_redis_pools_that_ignore_password_fields_receive_the_authenticated_url(self) -> None:
        config = compose_config()
        config["services"]["ingestion-logs"]["environment"]["LOGS_REDIS_HOST"] = "redis7"
        config["services"]["recording-api"] = {
            "image": "posthog-node",
            "environment": {"SESSION_RECORDING_API_REDIS_HOST": "redis7"},
        }
        services = render_multihost_compose(config, ENDPOINTS, "direct")["services"]
        url = "redis://:redis-secret@redis-router:6379/0"
        for role, prefix in (("ingestion-metrics", "METRICS"), ("ingestion-logs", "LOGS")):
            env = services[role]["environment"]
            self.assertEqual(env["REDIS_URL"], url)
            self.assertEqual(env[f"{prefix}_REDIS_HOST"], "")
            self.assertNotIn(f"{prefix}_REDIS_PASSWORD", env)
        self.assertEqual(services["recording-api"]["environment"]["SESSION_RECORDING_API_REDIS_HOST"], url)

    def test_encrypted_model_fields_use_the_same_key_order_on_both_hosts(self):
        config = compose_config()
        keys = "a" * 32 + "," + "b" * 32
        config["services"]["web"]["environment"]["ENCRYPTION_SALT_KEYS"] = keys
        config["services"]["ingestion-logs"]["environment"]["ENCRYPTION_SALT_KEYS"] = "00beef00" * 4
        config["services"]["plugins"] = {"image": "posthog-node"}
        for node in ("app-1", "app-2"):
            services = render_multihost_compose(config, ENDPOINTS, "lb", node_name=node)["services"]
            for name in ("web", "worker", "celery-beat", "temporal-django-worker", "ingestion-logs", "plugins"):
                with self.subTest(node=node, name=name):
                    self.assertEqual(services[name]["environment"]["ENCRYPTION_SALT_KEYS"], keys)
            if node == "app-1":
                self.assertEqual(services["migrator"]["environment"]["ENCRYPTION_SALT_KEYS"], keys)
            for name in ("ingestion-metrics", "proxy", "feature-flags"):
                self.assertNotIn("ENCRYPTION_SALT_KEYS", services[name]["environment"])

    def test_key_configuration_fails_closed_before_render(self):
        for value in [None, "", "short", "00beef00" * 4, "a" * 32 + ",", "a" * 32 + ",bad", "汉" * 32]:
            config = compose_config()
            config["services"]["web"]["environment"]["ENCRYPTION_SALT_KEYS"] = value
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "ENCRYPTION_SALT_KEYS"):
                render_multihost_compose(config, ENDPOINTS, "lb")
        for name in ("web", "temporal-django-worker", "ingestion-logs", "ingestion-metrics"):
            endpoints = {**ENDPOINTS, "service_environment_overrides": {name: {"ENCRYPTION_SALT_KEYS": "b" * 32}}}
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "ENCRYPTION_SALT_KEYS"):
                render_multihost_compose(compose_config(), endpoints, "lb")

    def test_adds_metrics_consumer_for_the_metrics_topic(self) -> None:
        services = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct")["services"]

        self.assertEqual(services["ingestion-metrics"]["environment"]["PLUGIN_SERVER_MODE"], "ingestion-metrics")

    def test_adds_dedicated_feature_flag_cache_consumer(self) -> None:
        services = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, "direct")["services"]
        consumer = services["flags-cache-builder"]

        self.assertEqual(
            consumer["build"],
            {
                "context": ".",
                "dockerfile": "rust/Dockerfile.self-managed",
                "args": {"BIN": "flags-cache-builder", "BUILD_FEATURES": "feature-flags/flags-cache-builder"},
            },
        )
        self.assertEqual(consumer["restart"], "unless-stopped")
        self.assertEqual(consumer["healthcheck"]["test"], ["CMD", "curl", "-f", "http://localhost:9090/_readiness"])
        self.assertEqual(consumer["environment"]["KAFKA_HOSTS"], ENDPOINTS["kafka_hosts"])
        self.assertEqual(
            consumer["environment"]["READ_DATABASE_URL"],
            "postgres://posthog:secret@postgres-router:5432/posthog",
        )
        self.assertEqual(
            consumer["environment"]["FLAGS_REDIS_URL"],
            "redis://:flags-redis-secret@flags-redis-router:6380/0",
        )
        self.assertEqual(consumer["environment"]["OBJECT_STORAGE_ENDPOINT"], "http://seaweedfs-router:8333")
        self.assertEqual(consumer["environment"]["AWS_ACCESS_KEY_ID"], ENDPOINTS["object_storage_access_key_id"])
        self.assertEqual(
            consumer["environment"]["AWS_SECRET_ACCESS_KEY"], ENDPOINTS["object_storage_secret_access_key"]
        )
        self.assertEqual(consumer["environment"]["OBJECT_STORAGE_REGION"], ENDPOINTS["object_storage_region"])
        self.assertEqual(consumer["environment"]["KAFKA_CONSUMER_TOPIC"], "flags_cache_invalidation")

    def test_requires_a_dedicated_flags_redis_endpoint(self) -> None:
        endpoints = dict(ENDPOINTS)
        endpoints.pop("flags_redis_url")

        with self.assertRaisesRegex(ValueError, "flags_redis_url"):
            render_multihost_compose(compose_config(), endpoints, "direct")

    def test_rejects_reusing_the_general_redis_endpoint_for_flags(self) -> None:
        endpoints = dict(ENDPOINTS, flags_redis_url=ENDPOINTS["redis_url"])

        with self.assertRaisesRegex(ValueError, "must use a dedicated Redis endpoint"):
            render_multihost_compose(compose_config(), endpoints, "direct")

    def test_requires_a_password_safe_for_the_redis_sentinel_configuration(self) -> None:
        endpoints = dict(ENDPOINTS, redis_url="redis://:password%20with%20spaces@redis.internal:6379/0")

        with self.assertRaisesRegex(ValueError, "URL-safe password"):
            render_multihost_compose(compose_config(), endpoints, "direct")

    def test_renders_both_ingress_modes(self) -> None:
        cases = (
            ("direct", "posthog.example.com, http://, https://"),
            ("lb", "http://posthog.example.com"),
        )
        for mode, expected_host in cases:
            with self.subTest(mode=mode):
                proxy_env = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, mode)["services"]["proxy"][
                    "environment"
                ]
                self.assertIn(expected_host + " {", proxy_env["CADDYFILE"])
                self.assertEqual(proxy_env["CADDY_HOST"], expected_host)
                expected_tls = (
                    ""
                    if mode == "direct"
                    else "servers {\n        trusted_proxies static 10.0.0.0/8\n        trusted_proxies_strict\n    }"
                )
                self.assertEqual(proxy_env["CADDY_TLS_BLOCK"], expected_tls)
                ports = render_multihost_compose(deepcopy(compose_config()), ENDPOINTS, mode)["services"]["proxy"][
                    "ports"
                ]
                self.assertEqual(ports, ["80:80"] if mode == "lb" else ["80:80", "443:443"])

    def test_rejects_unknown_ingress_mode(self) -> None:
        with self.assertRaisesRegex(ValueError, "ingress mode"):
            render_multihost_compose(compose_config(), ENDPOINTS, "guess")

    def test_requires_complete_external_endpoint_configuration(self) -> None:
        endpoints = dict(ENDPOINTS)
        endpoints.pop("session_replay_secret_access_key")

        with self.assertRaisesRegex(ValueError, "session_replay_secret_access_key"):
            render_multihost_compose(compose_config(), endpoints, "direct")

    def test_applies_service_specific_connection_settings(self) -> None:
        endpoints = dict(
            ENDPOINTS,
            service_environment_overrides={
                "web": {"POSTHOG_POSTGRES_DIRECT_HOST": "pg-direct.internal"},
                "ingestion-sessionreplay": {"KAFKA_PRODUCER_SECURITY_PROTOCOL": "SSL"},
            },
        )

        services = render_multihost_compose(compose_config(), endpoints, "direct")["services"]

        self.assertEqual(services["web"]["environment"]["POSTHOG_POSTGRES_DIRECT_HOST"], "pg-direct.internal")
        self.assertEqual(services["ingestion-sessionreplay"]["environment"]["KAFKA_PRODUCER_SECURITY_PROTOCOL"], "SSL")

    def test_propagates_redis_url_password_to_host_based_redis_clients(self) -> None:
        endpoints = dict(ENDPOINTS, redis_url="rediss://:redis-secret@redis.internal:6380/0")
        config = compose_config()
        config["services"]["ingestion-metrics"] = {
            "environment": {
                "METRICS_REDIS_HOST": "redis7",
                "METRICS_REDIS_PORT": "6379",
                "METRICS_REDIS_PASSWORD": "",
                "METRICS_REDIS_TLS": "false",
            }
        }
        config["services"]["plugins"] = {
            "environment": {"CDP_REDIS_HOST": "redis7", "CDP_REDIS_PORT": "6379", "CDP_REDIS_PASSWORD": ""}
        }

        rendered = render_multihost_compose(config, endpoints, "direct")["services"]
        environment = rendered["ingestion-metrics"]["environment"]

        self.assertEqual(environment["METRICS_REDIS_HOST"], "")
        self.assertEqual(environment["METRICS_REDIS_PORT"], "6379")
        self.assertEqual(environment["REDIS_URL"], "redis://:redis-secret@redis-router:6379/0")
        self.assertNotIn("METRICS_REDIS_PASSWORD", environment)
        self.assertEqual(environment["METRICS_REDIS_TLS"], "false")
        self.assertEqual(rendered["plugins"]["environment"]["CDP_REDIS_PASSWORD"], "redis-secret")
        self.assertEqual(
            rendered["plugins"]["environment"]["KAFKA_MSK_CDP_INTAKE_PRODUCER_SECURITY_PROTOCOL"], "plaintext"
        )

    def test_rejects_overrides_for_unknown_services(self) -> None:
        endpoints = dict(
            ENDPOINTS,
            service_environment_overrides={"unknown-service": {"KAFKA_PRODUCER_SECURITY_PROTOCOL": "SSL"}},
        )

        with self.assertRaisesRegex(ValueError, "unknown service"):
            render_multihost_compose(compose_config(), endpoints, "direct")

    def test_rejects_invalid_load_balancer_proxy_cidr(self) -> None:
        endpoints = dict(ENDPOINTS, trusted_proxy_cidrs=["not-a-cidr"])

        with self.assertRaisesRegex(ValueError, "trusted proxy CIDR"):
            render_multihost_compose(compose_config(), endpoints, "lb")

    def test_private_router_targets_must_be_plain_addresses_with_an_exact_port(self):
        for key in (
            "postgres_hosts",
            "redis_hosts",
            "flags_redis_hosts",
            "valkey_hosts",
            "seaweedfs_hosts",
            "temporal_hosts",
        ):
            hosts = ENDPOINTS[key].split(",")
            for bad in (
                hosts[0] + "?zone=test",
                hosts[0] + "#name",
                hosts[0].replace("10.20.", "10.\n20."),
                hosts[0].replace("10.20.0.11", "0.0.0.0"),
                "",
            ):
                endpoints = {**ENDPOINTS, key: ",".join([bad, *hosts[1:]])}
                with self.subTest(key=key, entry=bad), self.assertRaisesRegex(ValueError, key):
                    render_multihost_compose(compose_config(), endpoints, "lb")
        for key in ("postgres_hosts", "redis_hosts", "clickhouse_hosts"):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, key):
                render_multihost_compose(compose_config(), {**ENDPOINTS, key: ENDPOINTS[key] + ","}, "lb")

    def test_rejects_domain_values_that_are_not_hostnames(self) -> None:
        for value in (
            "https://posthog.example.com",
            "posthog.example.com/path",
            "posthog.example.com\n{}",
            "posthog.example.com?zone=a",
            "posthog.example.com#admin",
            "post\nhog.example.com",
            "posthog.example.com:0",
        ):
            with self.subTest(domain=value):
                endpoints = dict(ENDPOINTS, domain=value)
                with self.assertRaisesRegex(ValueError, "domain must be a hostname or IP address"):
                    render_multihost_compose(compose_config(), endpoints, "direct")


if __name__ == "__main__":
    unittest.main()

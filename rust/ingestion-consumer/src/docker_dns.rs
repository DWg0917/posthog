//! Docker gives each replica an A record, but the transport keeps one stream
//! per worker ID. A single service URL would pin the stream to one replica.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Result};
use common_dns::oob_domains::check_oob_domain;
use common_worker_routing::{
    reconcile_membership, HealthProbe, HttpReadyProbe, WorkerDiscovery, WorkerId, WorkerRegistry,
};
use futures::future::BoxFuture;
use futures::{stream, StreamExt};
use tokio::net::lookup_host;
use tokio::task::JoinHandle;
use tokio::time::{interval, timeout, Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;
use tracing::warn;

use crate::config::Config;

const REFRESH: Duration = Duration::from_secs(3);
const TIMEOUT: Duration = Duration::from_secs(2);
// Docker can reuse a departed replica's IP for a different service.
const MAX_STALE: Duration = Duration::from_secs(30);

struct AdmissionProbe {
    http: HttpReadyProbe,
    grpc_port: u16,
}

impl HealthProbe for AdmissionProbe {
    fn probe<'a>(&'a self, worker: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            if !self.http.probe(worker).await {
                return false;
            }
            let Some((base, _)) = worker.rsplit_once(':') else {
                return false;
            };
            let Ok(endpoint) = Endpoint::from_shared(format!("{base}:{}", self.grpc_port)) else {
                return false;
            };
            endpoint.connect_timeout(TIMEOUT).connect().await.is_ok()
        })
    }
}

pub struct DockerDnsDiscovery {
    service: String,
    port: u16,
    probe: Box<dyn HealthProbe>,
    last_answer: Option<Instant>,
}

fn private_workers(addresses: impl Iterator<Item = SocketAddr>) -> HashSet<WorkerId> {
    addresses
        .filter(|addr| matches!(addr, SocketAddr::V4(v4) if v4.ip().is_private()))
        .map(|addr| WorkerId::from(format!("http://{addr}")))
        .collect()
}

impl DockerDnsDiscovery {
    pub fn from_config(config: &Config) -> Result<Self> {
        let name = &config.worker_service_name;
        ensure!(
            check_oob_domain(name, "ingestion_docker_dns", None).is_none()
                && name.len() <= 63
                && name.starts_with(|c: char| c.is_ascii_alphabetic())
                && !name.ends_with('-')
                && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-'),
            "Set WORKER_SERVICE_NAME to a single Compose service name"
        );
        let grpc_port = if config.ingestion_worker_grpc_port_offset == 0 {
            config.ingestion_worker_grpc_port
        } else {
            config
                .worker_port
                .checked_add(config.ingestion_worker_grpc_port_offset)
                .ok_or_else(|| anyhow::anyhow!("Worker gRPC port out of range"))?
        };
        ensure!(
            config.worker_port != 0 && grpc_port != 0 && config.worker_port != grpc_port,
            "Use distinct nonzero worker HTTP and gRPC ports"
        );
        Ok(Self {
            service: name.clone(),
            port: config.worker_port,
            probe: Box::new(AdmissionProbe {
                http: HttpReadyProbe::new(TIMEOUT),
                grpc_port,
            }),
            last_answer: None,
        })
    }

    async fn refresh(&mut self, registry: &WorkerRegistry) {
        let answer = timeout(TIMEOUT, lookup_host((self.service.as_str(), self.port)))
            .await
            .ok()
            .and_then(|result| result.ok())
            .map(private_workers)
            .unwrap_or_default();
        self.apply(registry, answer).await;
    }

    async fn apply(&mut self, registry: &WorkerRegistry, answer: HashSet<WorkerId>) {
        if answer.is_empty() {
            warn!(service = %self.service, "No private IPv4 addresses from Docker DNS");
            if self
                .last_answer
                .is_some_and(|last| last.elapsed() >= MAX_STALE)
            {
                reconcile_membership(registry, &answer);
                self.last_answer = None;
            }
            return;
        }
        self.last_answer = Some(Instant::now());
        // The registry probes existing members and tracks failures. Only new
        // or returning replicas need admission before their first assignment.
        let current: HashSet<_> = registry.members().into_iter().collect();
        let current = &current;
        let probe = &self.probe;
        let desired = stream::iter(answer)
            .map(|worker| async move {
                if current.contains(&worker)
                    || timeout(TIMEOUT, probe.probe(&worker))
                        .await
                        .unwrap_or(false)
                {
                    Some(worker)
                } else {
                    None
                }
            })
            .buffer_unordered(8)
            .filter_map(std::future::ready)
            .collect()
            .await;
        reconcile_membership(registry, &desired);
    }

    async fn run(mut self, registry: Arc<WorkerRegistry>) {
        let mut timer = interval(REFRESH);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            self.refresh(&registry).await;
        }
    }
}

impl WorkerDiscovery for DockerDnsDiscovery {
    fn start(
        self: Box<Self>,
        registry: Arc<WorkerRegistry>,
        cancel: CancellationToken,
    ) -> Option<JoinHandle<()>> {
        Some(tokio::spawn(async move {
            tokio::select! {
                _ = cancel.cancelled() => {}
                _ = self.run(registry) => {}
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry_config::WorkerRegistryConfig;
    use envconfig::Envconfig;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Replica(Arc<AtomicBool>);

    impl HealthProbe for Replica {
        fn probe<'a>(&'a self, worker: &'a str) -> BoxFuture<'a, bool> {
            Box::pin(
                async move { worker != "http://172.19.0.5:6738" || self.0.load(Ordering::Relaxed) },
            )
        }
    }

    fn config() -> Config {
        Config::init_from_hashmap(&HashMap::from([
            (
                "WORKER_SERVICE_NAME".into(),
                "ingestion-analytics-processor".into(),
            ),
            ("WORKER_DISCOVERY_MODE".into(), "docker-dns".into()),
            ("WORKER_PORT".into(), "6738".into()),
        ]))
        .unwrap()
    }

    fn replicas(ids: &[u8]) -> HashSet<WorkerId> {
        private_workers(
            ids.iter()
                .map(|&id| SocketAddr::from(([172, 19, 0, id], 6738))),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn scaling_admits_ready_replicas_and_drains_replaced_addresses() {
        let config = config();
        let registry = WorkerRegistry::new(&[], WorkerRegistryConfig::from(&config));
        let mut dns = DockerDnsDiscovery::from_config(&config).unwrap();
        let ready = Arc::new(AtomicBool::new(false));
        dns.probe = Box::new(Replica(ready.clone()));
        dns.apply(&registry, replicas(&[5])).await;
        assert_eq!(registry.worker_count(), 0);
        dns.apply(&registry, replicas(&[1, 1, 3, 2, 4, 5])).await;
        assert_eq!(registry.healthy_workers().len(), 4);
        ready.store(true, Ordering::Relaxed);
        dns.apply(&registry, replicas(&[5, 4, 3, 2, 1])).await;
        assert_eq!(registry.healthy_workers().len(), 5);
        dns.apply(&registry, replicas(&[1, 2, 3, 4, 6])).await;
        assert!(registry.is_draining("http://172.19.0.5:6738"));
        assert_eq!(
            registry
                .healthy_workers()
                .into_iter()
                .collect::<HashSet<_>>(),
            replicas(&[1, 2, 3, 4, 6])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn lookup_failure_keeps_the_pool_only_until_the_stale_deadline() {
        let config = config();
        let registry = WorkerRegistry::new(&[], WorkerRegistryConfig::from(&config));
        let mut dns = DockerDnsDiscovery::from_config(&config).unwrap();
        dns.probe = Box::new(Replica(Arc::new(AtomicBool::new(true))));
        dns.apply(&registry, replicas(&[1])).await;
        tokio::time::advance(REFRESH).await;
        dns.apply(&registry, HashSet::new()).await;
        assert_eq!(registry.healthy_workers().len(), 1);
        tokio::time::advance(MAX_STALE).await;
        dns.apply(&registry, HashSet::new()).await;
        assert!(registry.healthy_workers().is_empty());
        dns.apply(&registry, replicas(&[1])).await;
        assert_eq!(registry.healthy_workers().len(), 1);
    }

    #[test]
    fn docker_discovery_accepts_only_service_names_and_private_ipv4_answers() {
        for name in [
            "",
            "processor:6738",
            "http://node",
            "a.example.com",
            "1234",
            "node-",
        ] {
            let mut config = config();
            config.worker_service_name = name.into();
            assert!(DockerDnsDiscovery::from_config(&config).is_err());
        }
        let addresses = [
            "127.0.0.1:6738",
            "169.254.169.254:6738",
            "203.0.113.5:6738",
            "[::1]:6738",
            "172.19.0.4:6738",
            "172.19.0.4:6738",
        ];
        let found = private_workers(addresses.iter().map(|s| s.parse().unwrap()));
        assert_eq!(
            found,
            HashSet::from([WorkerId::from("http://172.19.0.4:6738")])
        );
    }
}

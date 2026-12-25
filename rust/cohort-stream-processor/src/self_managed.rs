//! Two self-managed app hosts compete for the same static partition assignment.
//! Kafka's split stamp alone cannot distinguish processes with an identical ordinal.

use std::env;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use cohort_stream_processor::config::Config;
use etcd_client::{Client, Compare, CompareOp, ConnectOptions, PutOptions, Txn, TxnOp};
use tokio::time::{sleep, timeout};
use tracing::{error, info};
use uuid::Uuid;

const OWNER: &str = "/posthog/self-managed/cohorts/owner";
const STORE: &str = "/posthog/self-managed/cohorts/store";
const STANDBY: &str = "/tmp/cohort-standby";
const SLOT_MARKER: &str = ".self-managed-slot";
const LEASE_SECONDS: i64 = 45;
const SAFETY_WINDOW: Duration = Duration::from_secs(18);
const RETRY: Duration = Duration::from_secs(3);
const REQUEST: Duration = Duration::from_secs(4);

// Use one channel per member so retries visit distinct endpoints. Only repeat reads,
// renewals of the same lease and writes guarded by the current owner's unique ID.
async fn with_peer<C: Clone, T, F: Future<Output = Result<T>>>(
    peers: &mut [C],
    mut attempt: impl FnMut(C) -> F,
) -> Result<T> {
    ensure!(!peers.is_empty(), "No cohort lease endpoints configured");
    for remaining in (0..peers.len()).rev() {
        let failure = match timeout(REQUEST, attempt(peers[0].clone())).await {
            Ok(Ok(reply)) => return Ok(reply),
            Ok(Err(error)) => error,
            Err(elapsed) => elapsed.into(),
        };
        if remaining == 0 {
            return Err(failure);
        }
        tracing::warn!(%failure, "Trying another cohort lease endpoint");
        peers.rotate_left(1);
    }
    unreachable!()
}

async fn get(peers: &mut [Client], key: &'static str) -> Result<etcd_client::GetResponse> {
    with_peer(
        peers,
        |mut peer| async move { Ok(peer.get(key, None).await?) },
    )
    .await
}

async fn update_owned(peers: &mut [Client], txn: Txn) -> Result<bool> {
    with_peer(peers, |mut peer| {
        let txn = txn.clone();
        async move { Ok(peer.txn(txn).await?.succeeded()) }
    })
    .await
}

pub struct Lease {
    peers: Vec<Client>,
    owner: String,
    previous: Option<Uuid>,
    base: PathBuf,
    directory: Uuid,
    shutdown: Arc<AtomicBool>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
    }
}

impl Lease {
    pub fn require_state(&self) -> bool {
        self.previous.is_some()
    }

    pub async fn publish(&mut self) -> Result<()> {
        let txn = Txn::new()
            .when(vec![Compare::value(
                OWNER,
                CompareOp::Equal,
                self.owner.clone(),
            )])
            .and_then(vec![TxnOp::put(
                STORE,
                self.directory.as_bytes().to_vec(),
                None,
            )]);
        ensure!(
            update_owned(&mut self.peers, txn).await?,
            "Cohort lease lost while restoring the store"
        );
        let base = self.base.clone();
        let current = self.directory;
        tokio::task::spawn_blocking(move || {
            if let Err(error) = retire_stale_slots(&base, current) {
                tracing::warn!(%error, "Could not retire old cohort stores");
            }
        })
        .await?;
        Ok(())
    }

    pub async fn release_after_drain(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        let txn = Txn::new()
            .when(vec![Compare::value(
                OWNER,
                CompareOp::Equal,
                self.owner.clone(),
            )])
            .and_then(vec![TxnOp::delete(OWNER, None)]);
        if matches!(update_owned(&mut self.peers, txn).await, Ok(true)) {
            info!("Released the cohort lease after all consumers drained");
        } else {
            tracing::warn!("Cohort lease release unconfirmed, waiting for normal expiry");
        }
    }
}

fn store_dir(base: &Path, id: Uuid) -> PathBuf {
    base.join(id.to_string())
}

fn select_directory(base: &Path, previous: Option<Uuid>) -> Result<Uuid> {
    if let Some(id) = previous {
        match fs::symlink_metadata(store_dir(base, id)) {
            Ok(meta) => {
                ensure!(meta.is_dir(), "Expected a local cohort directory");
                return Ok(id);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    let directory = Uuid::new_v4();
    let path = store_dir(base, directory);
    fs::create_dir(&path)?;
    fs::write(path.join(SLOT_MARKER), directory.as_bytes())?;
    Ok(directory)
}

// A takeover cannot reuse a stale RocksDB. Retain the previous local generation and only
// retire directories this binary created, leaving pre-existing or unmarked storage alone.
fn retire_stale_slots(base: &Path, current: Uuid) -> std::io::Result<()> {
    let mut stale = Vec::new();
    for entry in fs::read_dir(base)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let Ok(id) = Uuid::parse_str(&entry.file_name().to_string_lossy()) else {
            continue;
        };
        if id == current || entry.path() != store_dir(base, id) {
            continue;
        }
        let marker = entry.path().join(SLOT_MARKER);
        let Ok(meta) = fs::symlink_metadata(&marker) else {
            continue;
        };
        if meta.is_file() && meta.len() == 16 && fs::read(marker)? == id.as_bytes() {
            stale.push((meta.modified()?, entry.path()));
        }
    }
    stale.sort_unstable();
    for (_, path) in stale.into_iter().rev().skip(1) {
        fs::remove_dir_all(path)?;
    }
    Ok(())
}

fn confirmed(lease: i64, id: i64, ttl: i64, key_lease: Option<i64>) -> bool {
    lease != 0 && id == lease && key_lease == Some(lease) && ttl > SAFETY_WINDOW.as_secs() as i64
}

async fn maintain(mut peers: Vec<Client>, lease: i64, tick: mpsc::Sender<Instant>) -> Result<()> {
    let mut stream = None;
    loop {
        let (sent, pong, key, live_stream) = with_peer(&mut peers, |mut peer| {
            let previous = stream.take();
            async move {
                let sent = Instant::now();
                let (mut keeper, mut responses) = match previous {
                    Some(stream) => stream,
                    None => peer.lease_keep_alive(lease).await?,
                };
                keeper.keep_alive().await?;
                let pong = responses.message().await?.context("Lease stream closed")?;
                let key = peer.get(OWNER, None).await?;
                Ok((sent, pong, key, (keeper, responses)))
            }
        })
        .await?;
        ensure!(
            confirmed(
                lease,
                pong.id(),
                pong.ttl(),
                key.kvs().first().map(|kv| kv.lease())
            ),
            "Cohort processor is no longer the owner"
        );
        tick.send(sent)?;
        stream = Some(live_stream);
        sleep(RETRY).await;
    }
}

// A stalled gRPC stream or Tokio executor must not keep a writer running past its lease.
// Measure from the request start so delayed responses never buy extra time.
fn guard(peers: Vec<Client>, lease: i64, granted: Instant) -> Result<Arc<AtomicBool>> {
    let shutdown = Arc::new(AtomicBool::new(false));
    let stopped = shutdown.clone();
    let (tx, rx) = mpsc::channel::<Instant>();
    std::thread::Builder::new()
        .name("cohort-lease".into())
        .spawn(move || {
            let mut last = granted;
            while let Some(remaining) = SAFETY_WINDOW.checked_sub(last.elapsed()) {
                match rx.recv_timeout(remaining) {
                    Ok(sent) if sent.elapsed() < SAFETY_WINDOW => last = sent,
                    _ => break,
                }
            }
            if stopped.load(Ordering::Acquire) {
                return;
            }
            eprintln!(
                "Cohort lease confirmation lost. Stopping before another host can take over."
            );
            std::process::exit(75);
        })?;
    tokio::spawn(async move {
        if let Err(error) = maintain(peers, lease, tx).await {
            error!(%error, "cohort lease renewal stopped");
        }
    });
    Ok(shutdown)
}

pub async fn acquire(mut config: Config) -> Result<(Lease, Config)> {
    ensure!(
        config.cohort_pod_count.get() == 1
            && config.split_claim()?.ownership().ordinal().get() == 0
            && config.cohort_reshard_from_pod_count.is_none()
            && config.durable_restore_enabled
            && config.checkpoint_enabled
            && !config.cohort_wipe_on_schema_mismatch
            && !config.wipe_store_on_start
            && !config.checkpoint_s3_bucket.is_empty(),
        "Self-managed failover requires one static split and durable shared checkpoints"
    );
    let base = PathBuf::from(&config.store_path);
    ensure!(base.is_absolute(), "Expected an absolute cohort store path");
    fs::create_dir_all(&base)?;
    let node = env::var("COHORT_HOST_ID")?;
    ensure!(
        matches!(node.as_str(), "app-1" | "app-2"),
        "Unexpected cohort host"
    );
    let endpoints = env::var("ETCD_ENDPOINTS")?;
    let options = ConnectOptions::new()
        .with_connect_timeout(REQUEST)
        .with_timeout(REQUEST);
    let mut peers = Vec::new();
    for endpoint in endpoints.split(',') {
        peers.push(Client::connect([endpoint], Some(options.clone())).await?);
    }
    let owner = format!("{node}/{}", Uuid::new_v4());
    info!(%node, "waiting for the cohort processor lease");
    loop {
        let current = get(&mut peers, OWNER).await?;
        if let Some(kv) = current.kvs().first() {
            ensure!(kv.lease() != 0, "Cohort owner has no lease");
            fs::write(STANDBY, b"standby")?;
            sleep(RETRY).await;
            continue;
        }
        let client = &mut peers[0];
        let granted = Instant::now();
        let lease = timeout(REQUEST, client.lease_grant(LEASE_SECONDS, None)).await??;
        ensure!(lease.ttl() >= LEASE_SECONDS, "Cohort lease too short");
        let txn = Txn::new()
            .when(vec![Compare::version(OWNER, CompareOp::Equal, 0)])
            .and_then(vec![TxnOp::put(
                OWNER,
                owner.clone(),
                Some(PutOptions::new().with_lease(lease.id())),
            )]);
        if !timeout(REQUEST, client.txn(txn)).await??.succeeded() {
            if !matches!(
                timeout(REQUEST, client.lease_revoke(lease.id())).await,
                Ok(Ok(_))
            ) {
                tracing::warn!("Unused cohort lease will expire without renewal");
            }
            sleep(RETRY).await;
            continue;
        }
        ensure!(
            granted.elapsed() < SAFETY_WINDOW,
            "Cohort lease confirmation delayed"
        );
        match fs::remove_file(STANDBY) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let shutdown = guard(peers.clone(), lease.id(), granted)?;
        let stored = get(&mut peers, STORE).await?;
        let previous = stored
            .kvs()
            .first()
            .map(|kv| Uuid::from_slice(kv.value()))
            .transpose()?;
        let directory = select_directory(&base, previous)?;
        let path = store_dir(&base, directory);
        config.store_path = path.join("live").to_string_lossy().into_owned();
        config.checkpoint_local_dir = path.join("checkpoints").to_string_lossy().into_owned();
        info!(%node, local = previous==Some(directory), "acquired the cohort processor lease");
        return Ok((
            Lease {
                peers,
                owner,
                previous,
                base,
                directory,
                shutdown,
            },
            config,
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_stalled_member_and_a_refused_connection_leave_time_to_confirm_the_same_lease(
    ) -> Result<()> {
        let mut peers = [1, 2, 3];
        let start = tokio::time::Instant::now();
        let active = with_peer(&mut peers, |member| async move {
            match member {
                1 => std::future::pending().await,
                2 => anyhow::bail!("connection refused"),
                _ => Ok(member),
            }
        })
        .await?;
        assert_eq!(active, 3);
        assert_eq!(peers[0], 3);
        assert_eq!(start.elapsed(), REQUEST);
        assert!(start.elapsed() + RETRY + REQUEST < SAFETY_WINDOW);
        Ok(())
    }

    #[tokio::test]
    async fn a_negative_ownership_check_cannot_be_overridden_by_another_member() -> Result<()> {
        let mut peers = [false, true, true];
        assert!(!with_peer(&mut peers, |owner| async move { Ok(owner) }).await?);
        assert_eq!(peers, [false, true, true]);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn missing_quorum_cannot_refresh_the_watchdog() {
        let start = tokio::time::Instant::now();
        let result: Result<()> = with_peer(&mut [1, 2, 3], |_| std::future::pending()).await;
        assert!(result.is_err());
        assert_eq!(start.elapsed(), REQUEST * 3);
        assert!(start.elapsed() + RETRY < SAFETY_WINDOW);
    }

    #[test]
    fn a_stale_or_expired_keepalive_cannot_extend_ownership() {
        assert!(confirmed(87, 87, 45, Some(87)));
        assert!(!confirmed(87, 87, 0, Some(87)));
        assert!(!confirmed(87, 87, 18, Some(87)));
        assert!(!confirmed(87, 98, 45, Some(87)));
        assert!(!confirmed(87, 87, 45, Some(98)));
        assert!(!confirmed(87, 87, 45, None));
    }

    #[test]
    fn cleanup_preserves_the_active_slot_one_backup_and_unrelated_data() -> Result<()> {
        let base = tempfile::tempdir()?;
        let unmarked = store_dir(base.path(), Uuid::new_v4());
        fs::create_dir(&unmarked)?;
        let other = store_dir(base.path(), Uuid::new_v4());
        fs::create_dir(&other)?;
        fs::write(other.join(SLOT_MARKER), Uuid::new_v4().as_bytes())?;
        let active = select_directory(base.path(), None)?;
        let one = select_directory(base.path(), None)?;
        let two = select_directory(base.path(), None)?;
        retire_stale_slots(base.path(), active)?;
        assert!(unmarked.exists() && other.exists());
        assert!(store_dir(base.path(), active).exists());
        assert_ne!(
            store_dir(base.path(), one).exists(),
            store_dir(base.path(), two).exists()
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_cannot_reopen_or_retire_an_unrelated_store() -> Result<()> {
        let base = tempfile::tempdir()?;
        let other = tempfile::tempdir()?;
        let id = Uuid::new_v4();
        fs::write(other.path().join(SLOT_MARKER), id.as_bytes())?;
        let link = store_dir(base.path(), id);
        std::os::unix::fs::symlink(other.path(), &link)?;
        assert!(select_directory(base.path(), Some(id)).is_err());
        retire_stale_slots(base.path(), Uuid::new_v4())?;
        assert!(link.is_symlink() && other.path().join(SLOT_MARKER).exists());
        Ok(())
    }

    #[test]
    fn only_the_last_published_store_can_reopen() -> Result<()> {
        let a = tempfile::tempdir()?;
        let b = tempfile::tempdir()?;
        let first = select_directory(a.path(), None)?;
        assert_eq!(select_directory(a.path(), Some(first))?, first);
        let second = select_directory(b.path(), Some(first))?;
        assert_ne!(first, second);
        let takeover = select_directory(a.path(), Some(second))?;
        assert_ne!(takeover, first);
        assert_ne!(takeover, second);
        assert_eq!(select_directory(a.path(), Some(takeover))?, takeover);
        Ok(())
    }
}

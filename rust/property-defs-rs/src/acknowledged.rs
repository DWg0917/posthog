use std::{sync::Arc, time::Duration};

use common_kafka::kafka_consumer::{RecvErr, SingleTopicConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use tokio::time::{sleep, sleep_until, Instant};
use tracing::warn;

use crate::{
    app_context::AppContext,
    batch_ingestion::process_batch,
    broker_disconnected,
    config::Config,
    metrics_consts::{EMPTY_EVENTS, EVENT_PARSE_ERROR, OFFSET_STORE_FAILURES},
    record_cache_metrics,
    types::{Event, Update},
    update_cache::Cache,
    Compactor,
};

// Exactly one task receives from this consumer. Stored offsets, including those for malformed
// records, stay local until all writes in this batch succeed. A crash can replay an upsert.
pub async fn consume_and_commit(
    config: Config,
    consumer: SingleTopicConsumer,
    cache: Arc<Cache>,
    context: Arc<AppContext>,
    handle: lifecycle::Handle,
) {
    let _guard = handle.process_scope();
    assert!(!config.consumer.kafka_consumer_auto_commit);
    let limit = config
        .compaction_batch_size
        .min(config.update_batch_size)
        .max(1);
    let period = Duration::from_secs(
        config
            .producer_drain_interval_secs
            .min(config.max_issue_period)
            .max(1),
    );
    let mut updates = Compactor::new(limit);
    let mut commit_pending = false;
    loop {
        let deadline = Instant::now() + period;
        let mut count = 0;
        while count < config.compaction_batch_size.max(1) && updates.batch.len() < limit {
            handle.report_healthy();
            let result = tokio::select! {
                biased;
                _ = handle.shutdown_recv() => return,
                _ = sleep_until(deadline) => break,
                result = consumer.json_recv::<Event>() => result,
            };
            match result {
                Ok((event, offset)) => {
                    if let Err(error) = offset.store() {
                        metrics::counter!(OFFSET_STORE_FAILURES).increment(1);
                        handle
                            .signal_failure(format!("Failed to track definition offset: {error}"));
                        return;
                    }
                    updates.add(&config, event);
                }
                Err(e) if broker_disconnected(&e) => {
                    sleep(Duration::from_millis(100)).await;
                    break;
                }
                Err(RecvErr::Empty) => metrics::counter!(EMPTY_EVENTS).increment(1),
                Err(RecvErr::Serde(_)) => metrics::counter!(EVENT_PARSE_ERROR).increment(1),
                Err(RecvErr::Kafka(e)) => {
                    handle.signal_failure(format!("Kafka error: {e}"));
                    return;
                }
            }
            count += 1;
        }
        if count > 0 {
            let mut batch: Vec<_> = updates.drain(&cache).collect();
            if !batch.is_empty() {
                batch.sort_unstable();
                record_cache_metrics(&config, &cache);
                if !persist(&config, &context, &cache, batch, &handle).await {
                    return;
                }
            }
            commit_pending = true;
        }
        if commit_pending {
            let client = consumer.clone();
            match tokio::task::spawn_blocking(move || client.commit()).await {
                Ok(Ok(())) | Ok(Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::NoOffset))) => {
                    commit_pending = false;
                }
                Ok(Err(error)) => {
                    metrics::counter!(OFFSET_STORE_FAILURES).increment(1);
                    warn!(%error, "Retrying definition offsets after the next poll");
                }
                Err(error) => {
                    handle.signal_failure(format!("Definition commit task failed: {error}"));
                    return;
                }
            }
        }
    }
}

async fn persist(
    config: &Config,
    context: &AppContext,
    cache: &Arc<Cache>,
    mut batch: Vec<Update>,
    handle: &lifecycle::Handle,
) -> bool {
    let start = Instant::now();
    let mut delay = Duration::from_millis(250);
    loop {
        if context
            .resolve_group_types_indexes(&mut batch)
            .await
            .is_ok()
            && process_batch(
                config,
                cache.clone(),
                &context.pool,
                context.read_pool.clone(),
                batch.clone(),
                handle,
            )
            .await
        {
            return true;
        }
        if start.elapsed() >= Duration::from_secs(90) {
            handle.signal_failure("Could not persist definitions, leaving offsets for replay");
            return false;
        }
        // Retry the original batch, including chunks that may have committed independently.
        // Filtering it through the in-memory cache again could mask a failed chunk.
        warn!(?delay, "Retrying definitions before committing offsets");
        tokio::select! {
            _ = handle.shutdown_recv() => return false,
            _ = sleep(delay) => {}
        }
        delay = (delay * 2).min(Duration::from_secs(5));
    }
}

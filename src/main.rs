use futures_util::StreamExt;
use subshard::{
    append_events_batch, parse_gateway_text, stream_key, target_subshard, TOTAL_SHARDS,
    TOTAL_SUBSHARDS,
};
use std::env;
use std::time::Duration;
use tokio::sync::mpsc;
use twilight_gateway::{Config, Intents, Message, Shard, ShardId};

const DEFAULT_BATCH_SIZE: usize = 4096;
const DEFAULT_FLUSH_INTERVAL_MS: u64 = 10;
const QUEUE_CAPACITY: usize = 16_384;

#[derive(Debug)]
struct QueuedEvent {
    stream_key: String,
    text: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    rustls::crypto::ring::default_provider()
        .install_default()
        .unwrap();

    let token = env::var("DISCORD_TOKEN")?;
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());
    let batch_size = env::var("BATCH_SIZE")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(DEFAULT_BATCH_SIZE)
        .max(1);
    let flush_interval_ms = env::var("BATCH_FLUSH_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_FLUSH_INTERVAL_MS)
        .max(1);

    let redis_client = redis::Client::open(redis_url)?;
    let redis_conn = redis_client.get_multiplexed_async_connection().await?;

    let (tx, mut rx) = mpsc::channel::<QueuedEvent>(QUEUE_CAPACITY);
    let writer = tokio::spawn(async move {
        if let Err(e) = batch_writer(redis_conn, &mut rx, batch_size, flush_interval_ms).await {
            tracing::warn!(?e, "redis batch writer stopped");
        }
    });

    let config = Config::new(token, Intents::all());
    let mut shard = Shard::with_config(ShardId::new(0, TOTAL_SHARDS), config);

    tracing::info!(
        "shard 0/{} -> {} subshards (batch_size={}, flush={}ms)",
        TOTAL_SHARDS,
        TOTAL_SUBSHARDS,
        batch_size,
        flush_interval_ms
    );

    while let Some(item) = shard.next().await {
        match item {
            Ok(Message::Text(text)) => {
                if let Some(event) = parse_queueable_event(text) {
                    if tx.send(event).await.is_err() {
                        tracing::warn!("batch writer channel closed");
                        break;
                    }
                }
            }
            Ok(_) => {}
            Err(source) => {
                tracing::warn!(?source, "gateway connection issue");
            }
        }
    }

    drop(tx);
    let _ = writer.await;

    Ok(())
}

fn parse_queueable_event(text: String) -> Option<QueuedEvent> {
    let payload = match parse_gateway_text(&text) {
        Ok(payload) => payload,
        Err(e) => {
            tracing::warn!(?e, "failed to parse gateway payload");
            return None;
        }
    };

    let Some(target_subshard) = target_subshard(&payload) else {
        return None;
    };

    let event_type = payload.t.as_deref().unwrap_or("UNKNOWN");
    let id_str = payload
        .d
        .as_ref()
        .and_then(|d| d.channel_id.as_deref().or(d.id.as_deref()))
        .unwrap_or("NONE");

    tracing::debug!("{}:{} -> {}", event_type, id_str, target_subshard);

    Some(QueuedEvent {
        stream_key: stream_key(target_subshard),
        text,
    })
}

async fn batch_writer(
    mut redis_conn: redis::aio::MultiplexedConnection,
    rx: &mut mpsc::Receiver<QueuedEvent>,
    batch_size: usize,
    flush_interval_ms: u64,
) -> anyhow::Result<()> {
    let mut batch: Vec<(String, String)> = Vec::with_capacity(batch_size);
    let mut flush_timer = tokio::time::interval(Duration::from_millis(flush_interval_ms));
    flush_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            maybe_event = rx.recv() => {
                match maybe_event {
                    Some(event) => {
                        batch.push((event.stream_key, event.text));
                        if batch.len() >= batch_size {
                            flush_batch(&mut redis_conn, &mut batch).await?;
                        }
                    }
                    None => break,
                }
            }
            _ = flush_timer.tick() => {
                if !batch.is_empty() {
                    flush_batch(&mut redis_conn, &mut batch).await?;
                }
            }
        }
    }

    if !batch.is_empty() {
        flush_batch(&mut redis_conn, &mut batch).await?;
    }

    Ok(())
}

async fn flush_batch(
    redis_conn: &mut redis::aio::MultiplexedConnection,
    batch: &mut Vec<(String, String)>,
) -> anyhow::Result<()> {
    if batch.is_empty() {
        return Ok(());
    }

    if let Err(e) = append_events_batch(redis_conn, batch).await {
        tracing::warn!(?e, count = batch.len(), "batch write failed");
    }

    batch.clear();
    Ok(())
}

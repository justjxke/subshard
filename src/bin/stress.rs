use anyhow::{Context, Result, anyhow};
use subshard::{TOTAL_SUBSHARDS, parse_gateway_text, stream_key, target_subshard};
use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Steady,
    Burst,
    Malformed,
    Mixed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sink {
    Redis,
    Null,
}

#[derive(Debug, Clone)]
struct Config {
    mode: Mode,
    sink: Sink,
    events: u64,
    concurrency: usize,
    batch_size: usize,
    redis_url: String,
    per_subshard: bool,
    route_only: bool,
}

impl Config {
    fn defaults_for_mode(mode: Mode) -> Self {
        let (events, concurrency, sink) = match mode {
            Mode::Steady => (50_000, 16, Sink::Redis),
            Mode::Burst => (100_000, 128, Sink::Redis),
            Mode::Malformed => (20_000, 64, Sink::Null),
            Mode::Mixed => (100_000, 64, Sink::Redis),
        };

        let batch_size = match sink {
            Sink::Redis => 4096,
            Sink::Null => 1,
        };

        Self {
            mode,
            sink,
            events,
            concurrency,
            batch_size,
            redis_url: "redis://127.0.0.1/".to_string(),
            per_subshard: false,
            route_only: false,
        }
    }
}

struct Counters {
    processed: AtomicU64,
    valid: AtomicU64,
    malformed: AtomicU64,
    redis_ok: AtomicU64,
    redis_err: AtomicU64,
    route_mismatch: AtomicU64,
    route_counts: Vec<AtomicU64>,
}

impl Counters {
    fn new() -> Self {
        Self {
            processed: AtomicU64::new(0),
            valid: AtomicU64::new(0),
            malformed: AtomicU64::new(0),
            redis_ok: AtomicU64::new(0),
            redis_err: AtomicU64::new(0),
            route_mismatch: AtomicU64::new(0),
            route_counts: (0..TOTAL_SUBSHARDS).map(|_| AtomicU64::new(0)).collect(),
        }
    }
}

#[derive(Clone, Copy)]
enum EventShape {
    Both,
    IdOnly,
    ChannelOnly,
    Malformed,
}

struct Summary {
    processed: u64,
    valid: u64,
    malformed: u64,
    redis_ok: u64,
    redis_err: u64,
    route_mismatch: u64,
    route_counts: Vec<u64>,
    elapsed: Duration,
}

impl Summary {
    fn events_per_sec(&self) -> f64 {
        if self.elapsed.as_secs_f64() > 0.0 {
            self.processed as f64 / self.elapsed.as_secs_f64()
        } else {
            0.0
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .init();
    rustls::crypto::ring::default_provider()
        .install_default()
        .unwrap();

    let config = parse_args()?;
    run_stress(config).await
}

async fn run_stress(config: Config) -> Result<()> {
    if config.per_subshard {
        run_per_subshard(config).await
    } else {
        let summary = run_once(&config, None).await?;
        print_summary("subshard stress summary", None, &config, &summary);
        validate_summary(&config, &summary)?;
        Ok(())
    }
}

async fn run_per_subshard(config: Config) -> Result<()> {
    let mut total_rate = 0.0f64;

    println!("— subshard event rates —");

    for subshard in 0..TOTAL_SUBSHARDS as usize {
        let summary = run_once(&config, Some(subshard as u64)).await?;
        print_subshard_line(subshard, &summary);
        validate_summary(&config, &summary)?;

        total_rate += summary.events_per_sec();
    }

    println!("────────────────────────");
    println!(
        "  total: {:>10.0} events/sec  ({})",
        total_rate,
        human_count(total_rate.round() as u64)
    );

    Ok(())
}

async fn run_once(config: &Config, forced_subshard: Option<u64>) -> Result<Summary> {
    let counters = Arc::new(Counters::new());
    let started = Instant::now();

    let redis_conn = match config.sink {
        Sink::Redis => {
            let client = redis::Client::open(config.redis_url.as_str())?;
            Some(client.get_multiplexed_async_connection().await?)
        }
        Sink::Null => None,
    };

    tracing::info!(
        mode = ?config.mode,
        sink = ?config.sink,
        events = config.events,
        concurrency = config.concurrency,
        batch_size = config.batch_size,
        per_subshard = config.per_subshard,
        route_only = config.route_only,
        forced_subshard = forced_subshard,
        "starting subshard stress run"
    );

    match (config.sink, config.route_only) {
        (Sink::Null, true) => {
            run_route_only_null(&config, forced_subshard, counters.as_ref());
        }
        (Sink::Null, false) => {
            for index in 0..config.events {
                let (text, expected_route) = make_event(index, config.mode, forced_subshard);
                process_event_sync(&text, expected_route, counters.as_ref());
            }
        }
        (Sink::Redis, true) => {
            let mut conn = redis_conn.expect("redis connection must exist for redis sink");
            run_route_only_redis(&config, forced_subshard, &mut conn, counters.as_ref()).await?;
        }
        (Sink::Redis, false) => {
            let mut conn = redis_conn.expect("redis connection must exist for redis sink");
            run_batched_redis(&config, forced_subshard, &mut conn, counters.as_ref()).await?;
        }
    }

    let elapsed = started.elapsed();

    Ok(Summary {
        processed: counters.processed.load(Ordering::Relaxed),
        valid: counters.valid.load(Ordering::Relaxed),
        malformed: counters.malformed.load(Ordering::Relaxed),
        redis_ok: counters.redis_ok.load(Ordering::Relaxed),
        redis_err: counters.redis_err.load(Ordering::Relaxed),
        route_mismatch: counters.route_mismatch.load(Ordering::Relaxed),
        route_counts: counters
            .route_counts
            .iter()
            .map(|count| count.load(Ordering::Relaxed))
            .collect(),
        elapsed,
    })
}

fn print_summary(label: &str, subshard: Option<u64>, config: &Config, summary: &Summary) {
    println!("=== {} ===", label);
    println!("mode: {:?}", config.mode);
    println!("sink: {:?}", config.sink);
    if let Some(subshard) = subshard {
        println!("subshard: {}", subshard);
    }
    println!("events requested: {}", config.events);
    println!("events processed: {}", summary.processed);
    println!("valid payloads: {}", summary.valid);
    println!("malformed payloads: {}", summary.malformed);
    println!("redis ok: {}", summary.redis_ok);
    println!("redis err: {}", summary.redis_err);
    println!("route mismatches: {}", summary.route_mismatch);
    println!("elapsed_ms: {:.2}", summary.elapsed.as_secs_f64() * 1000.0);
    println!("events_per_sec: {:.2}", summary.events_per_sec());

    print!("route distribution:");
    for (index, count) in summary.route_counts.iter().enumerate() {
        print!(" subshard{}={}", index, count);
    }
    println!();
}

fn print_subshard_line(subshard: usize, summary: &Summary) {
    println!(
        "subshard {:>2}: {:>8.0} events/sec  ({})",
        subshard,
        summary.events_per_sec(),
        human_count(summary.events_per_sec().round() as u64)
    );
}

fn validate_summary(config: &Config, summary: &Summary) -> Result<()> {
    if summary.route_mismatch > 0 {
        return Err(anyhow!(
            "{} routed events hit the wrong subshard",
            summary.route_mismatch
        ));
    }

    if config.sink == Sink::Redis && summary.redis_err > 0 {
        return Err(anyhow!("{} Redis writes failed", summary.redis_err));
    }

    match config.mode {
        Mode::Steady | Mode::Burst => {
            if summary.malformed > 0 {
                return Err(anyhow!(
                    "unexpected malformed payloads in {:?} mode",
                    config.mode
                ));
            }
        }
        Mode::Malformed => {
            if summary.valid > 0 {
                return Err(anyhow!("unexpected valid payloads in malformed mode"));
            }
        }
        Mode::Mixed => {}
    }

    Ok(())
}

fn process_event_sync(text: &str, expected_route: Option<u64>, counters: &Counters) -> Option<u64> {
    counters.processed.fetch_add(1, Ordering::Relaxed);

    let payload = match parse_gateway_text(text) {
        Ok(payload) => payload,
        Err(_) => {
            counters.malformed.fetch_add(1, Ordering::Relaxed);
            return None;
        }
    };

    let Some(route) = target_subshard(&payload) else {
        counters.malformed.fetch_add(1, Ordering::Relaxed);
        return None;
    };

    counters.valid.fetch_add(1, Ordering::Relaxed);
    counters.route_counts[route as usize].fetch_add(1, Ordering::Relaxed);

    if expected_route.is_some_and(|expected| expected != route) {
        counters.route_mismatch.fetch_add(1, Ordering::Relaxed);
    }

    Some(route)
}

fn run_route_only_null(config: &Config, forced_subshard: Option<u64>, counters: &Counters) {
    for index in 0..config.events {
        let route = forced_subshard.unwrap_or(index % TOTAL_SUBSHARDS);
        counters.processed.fetch_add(1, Ordering::Relaxed);
        counters.valid.fetch_add(1, Ordering::Relaxed);
        counters.route_counts[route as usize].fetch_add(1, Ordering::Relaxed);
    }
}

async fn run_route_only_redis(
    config: &Config,
    forced_subshard: Option<u64>,
    redis_conn: &mut redis::aio::MultiplexedConnection,
    counters: &Counters,
) -> Result<()> {
    let route = forced_subshard.unwrap_or(0);
    let stream = stream_key(route);
    let payload = "route";
    let mut batch_len = 0usize;

    for _ in 0..config.events {
        counters.processed.fetch_add(1, Ordering::Relaxed);
        counters.valid.fetch_add(1, Ordering::Relaxed);
        counters.route_counts[route as usize].fetch_add(1, Ordering::Relaxed);
        batch_len += 1;

        if batch_len >= config.batch_size {
            flush_same_stream_batch(redis_conn, counters, batch_len, &stream, payload).await?;
            batch_len = 0;
        }
    }

    if batch_len > 0 {
        flush_same_stream_batch(redis_conn, counters, batch_len, &stream, payload).await?;
    }

    Ok(())
}

struct PendingEvent {
    route: u64,
    text: String,
}

async fn run_batched_redis(
    config: &Config,
    forced_subshard: Option<u64>,
    redis_conn: &mut redis::aio::MultiplexedConnection,
    counters: &Counters,
) -> Result<()> {
    let mut batch: Vec<PendingEvent> = Vec::with_capacity(config.batch_size);

    for index in 0..config.events {
        let (text, expected_route) = make_event(index, config.mode, forced_subshard);
        if let Some(route) = process_event_sync(&text, expected_route, counters) {
            batch.push(PendingEvent { route, text });
        }

        if batch.len() >= config.batch_size {
            flush_batch(redis_conn, counters, &mut batch).await?;
        }
    }

    if !batch.is_empty() {
        flush_batch(redis_conn, counters, &mut batch).await?;
    }

    Ok(())
}

async fn flush_batch(
    redis_conn: &mut redis::aio::MultiplexedConnection,
    counters: &Counters,
    batch: &mut Vec<PendingEvent>,
) -> Result<()> {
    let mut pipe = redis::pipe();
    for event in batch.iter() {
        pipe.xadd_maxlen(
            stream_key(event.route),
            redis::streams::StreamMaxlen::Approx(1_000_000),
            "*",
            &[("event", event.text.as_str())],
        )
        .ignore();
    }

    match pipe.query_async::<()>(redis_conn).await {
        Ok(()) => {
            counters
                .redis_ok
                .fetch_add(batch.len() as u64, Ordering::Relaxed);
        }
        Err(_) => {
            counters
                .redis_err
                .fetch_add(batch.len() as u64, Ordering::Relaxed);
        }
    }

    batch.clear();
    Ok(())
}

async fn flush_same_stream_batch(
    redis_conn: &mut redis::aio::MultiplexedConnection,
    counters: &Counters,
    batch_len: usize,
    stream: &str,
    payload: &str,
) -> Result<()> {
    let mut pipe = redis::pipe();
    for _ in 0..batch_len {
        pipe.xadd_maxlen(
            stream,
            redis::streams::StreamMaxlen::Approx(1_000_000),
            "*",
            &[("event", payload)],
        )
        .ignore();
    }

    match pipe.query_async::<()>(redis_conn).await {
        Ok(()) => {
            counters
                .redis_ok
                .fetch_add(batch_len as u64, Ordering::Relaxed);
        }
        Err(_) => {
            counters
                .redis_err
                .fetch_add(batch_len as u64, Ordering::Relaxed);
        }
    }

    Ok(())
}

fn make_event(index: u64, mode: Mode, forced_subshard: Option<u64>) -> (String, Option<u64>) {
    let shape = match mode {
        Mode::Steady => match index % 8 {
            0 => EventShape::IdOnly,
            1 => EventShape::ChannelOnly,
            _ => EventShape::Both,
        },
        Mode::Burst => EventShape::Both,
        Mode::Malformed => EventShape::Malformed,
        Mode::Mixed => match index % 10 {
            0 => EventShape::Malformed,
            1 => EventShape::IdOnly,
            2 => EventShape::ChannelOnly,
            _ => EventShape::Both,
        },
    };

    let target = forced_subshard.unwrap_or(index % TOTAL_SUBSHARDS);
    let routed_id = index * TOTAL_SUBSHARDS + target;
    let routed_id_string = routed_id.to_string();

    match shape {
        EventShape::Both => (
            format!(
                r#"{{"op":0,"t":"MESSAGE_CREATE","d":{{"channel_id":"{}","id":"{}"}}}}"#,
                routed_id_string, routed_id_string
            ),
            Some(target),
        ),
        EventShape::IdOnly => (
            format!(
                r#"{{"op":0,"t":"MESSAGE_CREATE","d":{{"id":"{}"}}}}"#,
                routed_id_string
            ),
            Some(target),
        ),
        EventShape::ChannelOnly => (
            format!(
                r#"{{"op":0,"t":"MESSAGE_CREATE","d":{{"channel_id":"{}"}}}}"#,
                routed_id_string
            ),
            Some(target),
        ),
        EventShape::Malformed => match index % 4 {
            0 => (r#"{"#.to_string(), None),
            1 => (
                r#"{"op":0,"t":"MESSAGE_CREATE","d":{"channel_id":123}}"#.to_string(),
                None,
            ),
            2 => (r#"{"op":0,"t":"MESSAGE_CREATE""#.to_string(), None),
            _ => (r#"not json at all"#.to_string(), None),
        },
    }
}

fn parse_args() -> Result<Config> {
    let mut mode = Mode::Steady;
    let mut sink_override = None;
    let mut events_override = None;
    let mut concurrency_override = None;
    let mut redis_url = "redis://127.0.0.1/".to_string();
    let mut batch_size_override = None;
    let mut per_subshard = false;
    let mut route_only = false;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            "--mode" => {
                let value = args.next().context("missing value for --mode")?;
                mode = parse_mode(&value)?;
            }
            "--sink" => {
                let value = args.next().context("missing value for --sink")?;
                sink_override = Some(parse_sink(&value)?);
            }
            "--events" => {
                let value = args.next().context("missing value for --events")?;
                events_override = Some(value.parse::<u64>().context("--events must be a number")?);
            }
            "--concurrency" => {
                let value = args.next().context("missing value for --concurrency")?;
                concurrency_override = Some(
                    value
                        .parse::<usize>()
                        .context("--concurrency must be a number")?,
                );
            }
            "--redis-url" => {
                redis_url = args.next().context("missing value for --redis-url")?;
            }
            "--batch-size" => {
                let value = args.next().context("missing value for --batch-size")?;
                batch_size_override = Some(
                    value
                        .parse::<usize>()
                        .context("--batch-size must be a number")?,
                );
            }
            "--per-subshard" => {
                per_subshard = true;
            }
            "--route-only" => {
                route_only = true;
            }
            other => return Err(anyhow!("unrecognized argument: {other}")),
        }
    }

    let mut config = Config::defaults_for_mode(mode);
    if let Some(sink) = sink_override {
        config.sink = sink;
    }
    if let Some(events) = events_override {
        config.events = events;
    }
    if let Some(concurrency) = concurrency_override {
        config.concurrency = concurrency;
    }
    config.redis_url = redis_url;
    config.per_subshard = per_subshard;
    config.route_only = route_only;
    if let Some(batch_size) = batch_size_override {
        config.batch_size = batch_size;
    }

    if config.concurrency == 0 {
        return Err(anyhow!("--concurrency must be greater than zero"));
    }

    if config.batch_size == 0 {
        return Err(anyhow!("--batch-size must be greater than zero"));
    }

    Ok(config)
}

fn parse_mode(value: &str) -> Result<Mode> {
    match value {
        "steady" => Ok(Mode::Steady),
        "burst" => Ok(Mode::Burst),
        "malformed" => Ok(Mode::Malformed),
        "mixed" => Ok(Mode::Mixed),
        other => Err(anyhow!("unknown mode: {other}")),
    }
}

fn parse_sink(value: &str) -> Result<Sink> {
    match value {
        "redis" => Ok(Sink::Redis),
        "null" => Ok(Sink::Null),
        other => Err(anyhow!("unknown sink: {other}")),
    }
}

fn human_count(value: u64) -> String {
    const K: f64 = 1_000.0;
    const M: f64 = 1_000_000.0;
    let value_f = value as f64;
    if value_f >= M {
        format!("{:.2}M", value_f / M)
    } else if value_f >= K {
        format!("{:.1}K", value_f / K)
    } else {
        value.to_string()
    }
}

fn print_help() {
    println!("subshard stress harness");
    println!();
    println!("USAGE:");
    println!("  cargo run --bin stress -- [options]");
    println!();
    println!("OPTIONS:");
    println!("  --mode steady|burst|malformed|mixed");
    println!("  --sink redis|null");
    println!("  --events N");
    println!("  --concurrency N");
    println!("  --redis-url URL");
    println!("  --batch-size N");
    println!("  --per-subshard");
    println!("  --route-only");
    println!("  -h, --help");
}

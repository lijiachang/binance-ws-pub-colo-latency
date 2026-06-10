use std::{
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, Context, Result};
use clap::{Parser, ValueEnum};
use futures_util::{SinkExt, StreamExt};
use hdrhistogram::Histogram;
use reqwest::Client;
use serde::Deserialize;
use tokio::{
    select,
    sync::mpsc,
    time::{interval, sleep, Instant, MissedTickBehavior},
};
use tokio_tungstenite::{connect_async_with_config, tungstenite};
use tracing::{error, info, warn};

#[derive(Parser, Debug, Clone)]
#[command(name = "binance_ws_pub_colo_latency")]
struct Opts {
    /// Number of concurrent pub websocket connections
    #[arg(long, default_value_t = 10)]
    pub_connections: usize,

    /// Number of concurrent colo websocket connections
    #[arg(long, default_value_t = 10)]
    colo_connections: usize,

    /// Subscription target: a single symbol (e.g. BTCUSDT) or use --all to subscribe to !bookTicker
    #[arg(long, default_value = "BTCUSDT")]
    symbol: String,

    /// Subscribe to all symbols via !bookTicker (high volume!)
    #[arg(long, default_value_t = false)]
    all: bool,

    /// Binance Futures pub WS endpoint base
    #[arg(long, default_value = "wss://fstream.binance.com")]
    pub_ws_base: String,

    /// Binance Futures colo WS endpoint base
    #[arg(long, default_value = "wss://fstream-mm.binance.com")]
    colo_ws_base: String,

    /// Run duration in seconds (0 = run until Ctrl-C)
    #[arg(long, default_value_t = 120u64)]
    duration_secs: u64,

    /// How often to print summary (seconds)
    #[arg(long, default_value_t = 5u64)]
    print_interval_secs: u64,

    /// Per-second window stats CSV output file (optional)
    #[arg(long)]
    window_csv: Option<String>,

    /// Max message size in bytes
    #[arg(long, default_value_t = 64usize << 20)] // 64 MiB
    max_message_size: usize,

    /// Max frame size in bytes
    #[arg(long, default_value_t = 16usize << 20)] // 16 MiB
    max_frame_size: usize,

    /// Ping interval seconds (0 = disable app-level pings)
    #[arg(long, default_value_t = 15u64)]
    ping_interval_secs: u64,

    /// Display unit for latency in summaries: ms | us | ns
    #[arg(long, value_enum, default_value_t = LatencyUnit::Us)]
    latency_unit: LatencyUnit,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum LatencyUnit {
    Ms,
    Us,
    Ns,
}

impl LatencyUnit {
    fn suffix(self) -> &'static str {
        match self {
            LatencyUnit::Ms => "ms",
            LatencyUnit::Us => "µs",
            LatencyUnit::Ns => "ns",
        }
    }
}

#[derive(Debug)]
struct Sample {
    conn_id: usize,
    conn_type: String,
    recv_instant: Instant,
    event_time_ms: i64,
    symbol: Option<String>,
}

#[derive(Deserialize, Debug)]
struct BookTickerTop {
    #[serde(rename = "E")]
    event_time: Option<i64>,
    #[serde(rename = "T")]
    transact_time: Option<i64>,
    #[serde(rename = "s")]
    symbol: Option<String>,
}

#[derive(Deserialize, Debug)]
struct Envelope {
    stream: Option<String>,
    data: Option<BookTickerTop>,
}

fn lower_symbol(sym: &str) -> String {
    sym.to_ascii_lowercase()
}

fn stream_url(ws_base: &str, symbol: &str, all: bool) -> String {
    if all {
        format!("{}/ws/!bookTicker", ws_base.trim_end_matches('/'))
    } else {
        // single symbol bookTicker
        let s = lower_symbol(symbol);
        format!("{}/ws/{}@bookTicker", ws_base.trim_end_matches('/'), s)
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    // logging
    tracing_subscriber::fmt()
        .with_target(false)
        .with_level(true)
        .compact()
        .init();

    let opts = Opts::parse();
    validate_opts(&opts)?;

    info!("Starting with options: {:?}", opts);

    // anchor mapping: Instant -> epoch ms
    let anchor_instant = Instant::now();
    let anchor_epoch_ns = epoch_ns_now();

    // Create HTTP client for time sync
    let http = Client::builder()
        .user_agent("binance-ws-latency-bench/0.1")
        .timeout(Duration::from_secs(5))
        .build()?;

    info!("Performing initial time synchronization...");
    let calculated_offset = perform_initial_time_sync(&http, anchor_instant, anchor_epoch_ns).await?;

    // shared server time offset (ns). server_epoch ~= local_epoch + offset
    let offset_ns = Arc::new(AtomicI64::new(calculated_offset));

    info!(offset_ns = calculated_offset, "Time synchronization complete. Starting WebSockets...");

    let pub_ws_url = stream_url(&opts.pub_ws_base, &opts.symbol, opts.all);
    let colo_ws_url = stream_url(&opts.colo_ws_base, &opts.symbol, opts.all);
    info!("Will connect to pub stream: {}", pub_ws_url);
    info!("Will connect to colo stream: {}", colo_ws_url);

    let total_connections = opts.pub_connections + opts.colo_connections;

    // channel from WS readers to aggregator
    let (tx, mut rx) = mpsc::channel::<Sample>(200_000);

    // spawn colo websocket readers
    for i in 0..opts.colo_connections {
        let conn_id = opts.pub_connections + i;
        let tx_clone = tx.clone();
        let url = colo_ws_url.clone();
        let offset = offset_ns.clone();
        let opts_ws = opts.clone();
        let conn_type = "colo".to_string();
        tokio::spawn(async move {
            loop {
                if let Err(e) = ws_reader_task(conn_id, &conn_type, &url, opts_ws.clone(), offset.clone(), tx_clone.clone()).await {
                    warn!(conn_id, error = ?e, "ws_reader_task exited with error; will reconnect");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                } else {
                    // normal close: reconnect after short delay
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        });
    }

    // spawn pub websocket readers
    for i in 0..opts.pub_connections {
        let conn_id = i;
        let tx_clone = tx.clone();
        let url = pub_ws_url.clone();
        let offset = offset_ns.clone();
        let opts_ws = opts.clone();
        let conn_type = "pub".to_string();
        tokio::spawn(async move {
            loop {
                if let Err(e) = ws_reader_task(conn_id, &conn_type, &url, opts_ws.clone(), offset.clone(), tx_clone.clone()).await {
                    warn!(conn_id, error = ?e, "ws_reader_task exited with error; will reconnect");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                } else {
                    // normal close: reconnect after short delay
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        });
    }

    drop(tx); // main no longer sends

    // Aggregator state
    let mut conns_total: Vec<ConnAgg> = Vec::with_capacity(total_connections);
    for _ in 0..opts.pub_connections {
        conns_total.push(ConnAgg::new("pub".to_string()));
    }
    for _ in 0..opts.colo_connections {
        conns_total.push(ConnAgg::new("colo".to_string()));
    }

    // per-second windows we record for CSV
    let mut windows: Vec<WindowRow> = Vec::new();

    // timers
    let mut print_int = interval(Duration::from_secs(opts.print_interval_secs));
    print_int.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut window_int = interval(Duration::from_secs(1));
    window_int.set_missed_tick_behavior(MissedTickBehavior::Delay);

    // run duration
    let deadline = if opts.duration_secs > 0 {
        Some(Instant::now() + Duration::from_secs(opts.duration_secs))
    } else {
        None
    };

    info!("Aggregator running...");
    loop {
        select! {
            biased;

            _ = tokio::signal::ctrl_c() => {
                warn!("Ctrl-C received, stopping...");
                break;
            }

            _ = async {
                if let Some(dl) = deadline {
                    tokio::time::sleep_until(dl).await;
                } else {
                    futures_util::future::pending::<()>().await;
                }
            }, if deadline.is_some() => {
                info!("Reached duration deadline, stopping...");
                break;
            }

            _ = print_int.tick() => {
                print_summary(&conns_total, opts.latency_unit);
            }

            _ = window_int.tick() => {
                let now_epoch_ns = instant_to_epoch_ns(Instant::now(), anchor_instant, anchor_epoch_ns) + offset_ns.load(Ordering::Relaxed);
                let now_epoch_ms = now_epoch_ns / 1_000_000; // keep window timestamps in ms
                // finalize one-second window per connection
                for (id, agg) in conns_total.iter_mut().enumerate() {
                    let row = agg.finalize_window_row(id, now_epoch_ms);
                    windows.push(row);
                }
            }

            maybe = rx.recv() => {
                match maybe {
                    Some(sample) => {
                        let conn_id = sample.conn_id;
                        if let Some(agg) = conns_total.get_mut(conn_id) {
                            // Convert recv instant to estimated server epoch ms
                            let local_server_epoch_ns = instant_to_epoch_ns(sample.recv_instant, anchor_instant, anchor_epoch_ns)
                                + offset_ns.load(Ordering::Relaxed);
                            let evt_ns = sample.event_time_ms * 1_000_000; // server event time in ns
                            let mut latency_ns = local_server_epoch_ns - evt_ns;
                            if latency_ns < 0 {
                                // due to clock noise or asymmetry; clamp
                                latency_ns = 0;
                            }
                            // record in microseconds (rounded)
                            let latency_us = ((latency_ns + 500) / 1_000) as u64;
                            agg.record(latency_us);
                        }
                    }
                    None => {
                        // all senders dropped; we still might want to drain timers and exit
                        warn!("All senders dropped; exiting aggregator loop");
                        break;
                    }
                }
            }
        }
    }

    // final one more window flush
    let now_epoch_ns = instant_to_epoch_ns(Instant::now(), anchor_instant, anchor_epoch_ns) + offset_ns.load(Ordering::Relaxed);
    let now_epoch_ms = now_epoch_ns / 1_000_000;
    for (id, agg) in conns_total.iter_mut().enumerate() {
        let row = agg.finalize_window_row(id, now_epoch_ms);
        windows.push(row);
    }

    // final summary
    println!("\n========== FINAL SUMMARY ==========");
    print_summary(&conns_total, opts.latency_unit);

    // write CSV if requested
    if let Some(path) = &opts.window_csv {
        if let Err(e) = write_csv(path, &windows, opts.latency_unit) {
            error!(error=?e, "Failed to write CSV");
        } else {
            info!("Wrote CSV window stats to {}", path);
        }
    }

    Ok(())
}

fn validate_opts(opts: &Opts) -> Result<()> {
    if opts.pub_connections == 0 && opts.colo_connections == 0 {
        return Err(anyhow!("at least one of pub_connections or colo_connections must be >= 1"));
    }
    if opts.max_frame_size == 0 || opts.max_message_size == 0 {
        return Err(anyhow!("max sizes must be > 0"));
    }
    Ok(())
}

// epoch ns at now()
fn epoch_ns_now() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time before epoch");
    (now.as_secs() as i64)
        .saturating_mul(1_000_000_000)
        .saturating_add(now.subsec_nanos() as i64)
}

// map an Instant to epoch ns using anchor
fn instant_to_epoch_ns(now: Instant, anchor_instant: Instant, anchor_epoch_ns: i64) -> i64 {
    let delta = now.saturating_duration_since(anchor_instant);
    let add_ns = delta.as_nanos() as i64; // safe for reasonable runtimes
    anchor_epoch_ns.saturating_add(add_ns)
}

#[derive(Deserialize)]
struct ServerTime {
    serverTime: u64,
}

/// Performs an initial time sync by probing the server multiple times
/// and picking the result with the lowest RTT to minimize network jitter effects.
async fn perform_initial_time_sync(
    http: &Client,
    anchor_instant: Instant,
    anchor_epoch_ns: i64,
) -> Result<i64> {
    let url = "https://fapi.binance.com/fapi/v1/time";
    let probes = 5;
    let mut best_rtt = i64::MAX;
    let mut best_offset = 0;
    let mut success_count = 0;

    for i in 1..=probes {
        let t0 = Instant::now();
        let local0_ns = instant_to_epoch_ns(t0, anchor_instant, anchor_epoch_ns);

        match http.get(url).send().await {
            Ok(resp) => match resp.json::<ServerTime>().await {
                Ok(res) => {
                    let t1 = Instant::now();
                    let local1_ns = instant_to_epoch_ns(t1, anchor_instant, anchor_epoch_ns);
                    let rtt_ns = (local1_ns - local0_ns).max(1);

                    // server_epoch ~= local_epoch + offset
                    // offset = server_epoch - local_epoch
                    // We estimate local_epoch at server event as midpoint: local0 + rtt/2
                    let midpoint_local_ns = local0_ns + (rtt_ns / 2);
                    let server_ns = (res.serverTime as i64).saturating_mul(1_000_000);
                    let offset = server_ns - midpoint_local_ns;

                    info!(
                        probe = i,
                        rtt_us = rtt_ns / 1000,
                        offset_ms = offset / 1_000_000,
                        "Time sync probe"
                    );

                    if rtt_ns < best_rtt {
                        best_rtt = rtt_ns;
                        best_offset = offset;
                    }
                    success_count += 1;
                }
                Err(e) => warn!(error=?e, "Time sync parse failed"),
            },
            Err(e) => warn!(error=?e, "Time sync request failed"),
        }

        // Small sleep between probes to avoid burst packet loss/queuing
        if i < probes {
            sleep(Duration::from_millis(200)).await;
        }
    }

    if success_count == 0 {
        return Err(anyhow!("Failed to synchronize time with Binance after {} attempts", probes));
    }

    info!(
        best_rtt_us = best_rtt / 1000,
        final_offset_ns = best_offset,
        "Selected best time offset"
    );

    Ok(best_offset)
}

async fn ws_reader_task(
    conn_id: usize,
    conn_type: &str,
    url: &str,
    opts: Opts,
    _offset_ms: Arc<AtomicI64>,
    tx: mpsc::Sender<Sample>,
) -> Result<()> {
    let request = url.to_string();
    let ws_config = tungstenite::protocol::WebSocketConfig {
        max_message_size: Some(opts.max_message_size),
        max_frame_size: Some(opts.max_frame_size),
        accept_unmasked_frames: false,
        ..Default::default()
    };

    info!(conn_id, %request, "connecting...");
    let (ws_stream, _resp) = connect_async_with_config(request, Some(ws_config), true)
        .await
        .context("ws connect failed")?;
    info!(conn_id, "connected");

    let (mut ws_sink, mut ws_stream) = ws_stream.split();

    // Optional app-level keepalive using select! with a timer.
    let mut ping_int = if opts.ping_interval_secs > 0 {
        let mut i = interval(Duration::from_secs(opts.ping_interval_secs));
        i.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Some(i)
    } else {
        None
    };

    loop {
        select! {
            // Reader branch
            msg = ws_stream.next() => {
                match msg {
                    Some(Ok(tungstenite::Message::Text(s))) => {
                        if let Some((evt_ms, symbol)) = parse_event_time_symbol(&s) {
                            let sample = Sample {
                                conn_id,
                                conn_type: conn_type.to_string(),
                                recv_instant: Instant::now(),
                                event_time_ms: evt_ms,
                                symbol,
                            };
                            if let Err(_e) = tx.try_send(sample) {
                                // drop on backpressure
                            }
                        }
                    }
                    Some(Ok(tungstenite::Message::Binary(_))) => { /* ignore */ }
                    Some(Ok(tungstenite::Message::Ping(p))) => {
                        let _ = ws_sink.send(tungstenite::Message::Pong(p)).await;
                    }
                    Some(Ok(tungstenite::Message::Pong(_))) => { /* ignore */ }
                    Some(Ok(tungstenite::Message::Close(frame))) => {
                        info!(conn_id, ?frame, "ws closed by server");
                        break;
                    }
                    Some(Ok(tungstenite::Message::Frame(_))) => { /* ignore */ }
                    Some(Err(e)) => {
                        warn!(conn_id, error=?e, "ws read error");
                        break;
                    }
                    None => {
                        warn!(conn_id, "ws stream ended");
                        break;
                    }
                }
            }

            // Periodic ping branch
            _ = async {
                if let Some(ref mut i) = ping_int { i.tick().await; }
                else { futures_util::future::pending::<()>().await; }
            }, if ping_int.is_some() => {
                if let Err(e) = ws_sink.send(tungstenite::Message::Ping(Vec::new())).await {
                    warn!(conn_id, error=?e, "ping send failed");
                    break;
                }
            }
        }
    }

    info!(conn_id, "reader exiting");
    Ok(())
}

fn parse_event_time_symbol(s: &str) -> Option<(i64, Option<String>)> {
    // Try parse as either envelope or bare bookTicker
    // Event time precedence: E (event time), fallback T (transact time)
    if let Ok(env) = serde_json::from_str::<Envelope>(s) {
        if let Some(data) = env.data {
            let evt = data.event_time.or(data.transact_time)?;
            return Some((evt, data.symbol));
        }
    }
    if let Ok(top) = serde_json::from_str::<BookTickerTop>(s) {
        let evt = top.event_time.or(top.transact_time)?;
        return Some((evt, top.symbol));
    }
    None
}

struct ConnAgg {
    conn_type: String,
    // cumulative stats (microseconds)
    total_hist: Histogram<u64>,
    total_count: u64,
    total_drops: u64,
    // per-second window (microseconds)
    window_hist: Histogram<u64>,
    window_count: u64,
}

impl ConnAgg {
    fn new(conn_type: String) -> Self {
        let total_hist =
            Histogram::new_with_bounds(1, 120_000_000, 3).expect("histogram bounds"); // 1us .. 120s
        let window_hist =
            Histogram::new_with_bounds(1, 120_000_000, 3).expect("histogram bounds");
        Self {
            conn_type,
            total_hist,
            total_count: 0,
            total_drops: 0,
            window_hist,
            window_count: 0,
        }
    }

    fn record(&mut self, latency_us: u64) {
        let capped = latency_us.min(120_000_000);
        let _ = self.total_hist.record(capped);
        let _ = self.window_hist.record(capped);
        self.total_count += 1;
        self.window_count += 1;
    }

    fn finalize_window_row(&mut self, conn_id: usize, ts_epoch_ms: i64) -> WindowRow {
        let row = WindowRow {
            ts_epoch_ms,
            conn_id,
            conn_type: self.conn_type.clone(),
            count: self.window_count,
            drops: 0, // not tracked per-window currently
            p50_us: percentile(&self.window_hist, 50.0),
            p90_us: percentile(&self.window_hist, 90.0),
            p99_us: percentile(&self.window_hist, 99.0),
            max_us: self.window_hist.max(),
        };
        self.window_hist.reset();
        self.window_count = 0;
        row
    }
}

fn percentile(h: &Histogram<u64>, p: f64) -> f64 {
    if h.len() == 0 {
        0.0
    } else {
        h.value_at_quantile((p / 100.0).clamp(0.0, 1.0)) as f64
    }
}

fn print_summary(conns: &[ConnAgg], unit: LatencyUnit) {
    println!("----- Summary ({} conns) -----", conns.len());
    for (i, agg) in conns.iter().enumerate() {
        let p50_us = percentile(&agg.total_hist, 50.0);
        let p90_us = percentile(&agg.total_hist, 90.0);
        let p99_us = percentile(&agg.total_hist, 99.0);
        let max_us = agg.total_hist.max();

        let p50 = format_latency_from_us(p50_us, unit);
        let p90 = format_latency_from_us(p90_us, unit);
        let p99 = format_latency_from_us(p99_us, unit);
        let max = format_latency_from_us(max_us as f64, unit);

        let count_fmt = format_int_with_commas(agg.total_count as u128);
        println!(
            "conn {:02} [{}]: count={} p50={} {} p90={} {} p99={} {} max={} {}",
            i,
            agg.conn_type,
            count_fmt,
            p50, unit.suffix(),
            p90, unit.suffix(),
            p99, unit.suffix(),
            max, unit.suffix()
        );
    }
}

fn format_latency_from_us(value_us: f64, unit: LatencyUnit) -> String {
    let scaled: i128 = match unit {
        LatencyUnit::Ms => ((value_us / 1_000.0).round() as i128).max(0),
        LatencyUnit::Us => (value_us.round() as i128).max(0),
        LatencyUnit::Ns => ((value_us * 1_000.0).round() as i128).max(0),
    };
    format_int_with_commas(scaled as u128)
}

fn format_int_with_commas(mut n: u128) -> String {
    // Handles only non-negative integers; suitable for counts/latencies here
    let mut parts: Vec<String> = Vec::new();
    if n == 0 {
        return "0".to_string();
    }
    while n > 0 {
        let chunk = (n % 1000) as u16;
        n /= 1000;
        if n > 0 {
            parts.push(format!("{:03}", chunk));
        } else {
            parts.push(format!("{}", chunk));
        }
    }
    parts.reverse();
    parts.join(",")
}

struct WindowRow {
    ts_epoch_ms: i64,
    conn_id: usize,
    conn_type: String,
    count: u64,
    drops: u64,
    p50_us: f64,
    p90_us: f64,
    p99_us: f64,
    max_us: u64,
}

fn write_csv(path: &str, rows: &[WindowRow], unit: LatencyUnit) -> Result<()> {
    use std::fs::File;
    use std::io::{BufWriter, Write};
    let f = File::create(path)?;
    let mut w = BufWriter::new(f);
    let suf = match unit { LatencyUnit::Ms => "ms", LatencyUnit::Us => "us", LatencyUnit::Ns => "ns" };
    writeln!(
        w,
        "ts_epoch_ms,conn_id,conn_type,count,drops,p50_{s},p90_{s},p99_{s},max_{s}",
        s = suf
    )?;
    for r in rows {
        let p50 = match unit { LatencyUnit::Ms => (r.p50_us / 1_000.0).round(), LatencyUnit::Us => r.p50_us.round(), LatencyUnit::Ns => (r.p50_us * 1_000.0).round() };
        let p90 = match unit { LatencyUnit::Ms => (r.p90_us / 1_000.0).round(), LatencyUnit::Us => r.p90_us.round(), LatencyUnit::Ns => (r.p90_us * 1_000.0).round() };
        let p99 = match unit { LatencyUnit::Ms => (r.p99_us / 1_000.0).round(), LatencyUnit::Us => r.p99_us.round(), LatencyUnit::Ns => (r.p99_us * 1_000.0).round() };
        let max = match unit { LatencyUnit::Ms => ((r.max_us as f64) / 1_000.0).round(), LatencyUnit::Us => r.max_us as f64, LatencyUnit::Ns => (r.max_us as f64) * 1_000.0 } as u128;
        writeln!(
            w,
            "{},{},{},{},{},{},{},{},{}",
            r.ts_epoch_ms,
            r.conn_id,
            r.conn_type,
            r.count,
            r.drops,
            p50 as u128,
            p90 as u128,
            p99 as u128,
            max
        )?;
    }
    w.flush()?;
    Ok(())
}

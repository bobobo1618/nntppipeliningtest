use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs::File,
    io::{BufReader, ErrorKind},
    path::PathBuf,
    str::FromStr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use anyhow::{anyhow, bail, Context, Result};
use bytes::{Buf, BytesMut};
use clap::{Parser, ValueEnum};
use memchr::memmem::Finder;
use quick_xml::events::Event;
use quick_xml::Reader;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::sleep,
};

const CRLF: &[u8] = b"\r\n";
const BODY_END: &[u8] = b"\r\n.\r\n";
const SCRATCH_CAPACITY: usize = 1_000_000;
const DEFAULT_TARGET_THROUGHPUT_MB: f64 = 1000.0;
const RATE_SAMPLE_WINDOW_MS: u64 = 250;

#[derive(Clone, Debug)]
struct ServerConfig {
    host: String,
    port: u16,
    username: String,
    password: String,
    connections: usize,
    initial_connections: Option<usize>,
    initial_inflight: Option<usize>,
}

impl FromStr for ServerConfig {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<String> = s.split(',').map(|part| part.trim().to_string()).collect();
        if !(5..=7).contains(&parts.len()) {
            return Err(
                "server config must have five required values (host, port, username, password, connections) \
                 and optional initial_connections, initial_inflight"
                    .into(),
            );
        }

        let host = parts[0].clone();
        if host.is_empty() {
            return Err("server host must not be empty".into());
        }
        let port = port_number(&parts[1])?;
        let username = parts[2].clone();
        if username.is_empty() {
            return Err("server username must not be empty".into());
        }
        let password = parts[3].clone();
        if password.is_empty() {
            return Err("server password must not be empty".into());
        }
        let connections = positive_int(&parts[4])?;
        let initial_connections = parts
            .get(5)
            .filter(|value| !value.is_empty())
            .map(|value| positive_int(value))
            .transpose()?;
        let initial_inflight = parts
            .get(6)
            .filter(|value| !value.is_empty())
            .map(|value| positive_int(value))
            .transpose()?;

        Ok(ServerConfig {
            host,
            port,
            username,
            password,
            connections,
            initial_connections,
            initial_inflight,
        })
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum ConnectionMode {
    Duplicate,
    Shared,
}

impl std::fmt::Display for ConnectionMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnectionMode::Duplicate => write!(f, "duplicate"),
            ConnectionMode::Shared => write!(f, "shared"),
        }
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "nntppipebench",
    version,
    about = "Benchmark NNTP BODY responses at varying pipeline depths.",
    long_about = None
)]
struct Args {
    #[arg(long)]
    server: Option<String>,
    #[arg(long, value_parser = port_number)]
    port: Option<u16>,
    #[arg(long)]
    username: Option<String>,
    #[arg(long)]
    password: Option<String>,
    #[arg(long, required = true)]
    group: String,
    #[arg(long, value_parser = positive_int, default_value_t = 1)]
    connections: usize,
    #[arg(long, value_enum, default_value_t = ConnectionMode::Duplicate)]
    connection_mode: ConnectionMode,
    #[arg(value_name = "ARTICLE", num_args = 0..)]
    articles: Vec<String>,
    #[arg(long, value_parser = positive_int, default_values_t = [1usize, 2, 4, 8, 16, 32])]
    queue_depths: Vec<usize>,
    #[arg(long, value_parser = positive_int, default_value_t = 5)]
    iterations: usize,
    #[arg(long, value_parser = non_negative_float, default_value_t = 0.5)]
    delay: f64,
    #[arg(
        long = "server-config",
        value_name = "HOST,PORT,USERNAME,PASSWORD,CONNECTIONS[,INIT_CONN[,INIT_INFLIGHT]]"
    )]
    server_config: Vec<ServerConfig>,
    #[arg(long)]
    per_server_stats: bool,
    #[arg(long, value_name = "FILE")]
    nzb_path: Option<PathBuf>,
    #[arg(long, value_parser = positive_int)]
    max_articles: Option<usize>,
    #[arg(long, value_parser = positive_float, default_value_t = DEFAULT_TARGET_THROUGHPUT_MB)]
    target_throughput: f64,
    #[arg(long, value_parser = positive_int, default_value_t = 128)]
    max_queue_depth: usize,
    #[arg(long, value_parser = positive_int, default_value_t = 1)]
    min_inflight: usize,
    #[arg(long, value_parser = positive_int, default_value_t = 64)]
    max_inflight: usize,
    #[arg(long, value_parser = non_negative_float)]
    stats_interval: Option<f64>,
    #[arg(long, value_parser = positive_u64, default_value_t = 500u64)]
    controller_interval_ms: u64,
    #[arg(long, value_parser = positive_int, default_value_t = 300_000)]
    default_article_size: usize,
    #[arg(long, value_parser = positive_int, default_value_t = 1)]
    min_server_connections: usize,
    #[arg(long, value_parser = non_negative_float, default_value_t = 0.15)]
    slow_server_ratio: f64,
    #[arg(long, value_parser = positive_int, default_value_t = 3)]
    slow_server_observations: usize,
    #[arg(long, value_parser = non_negative_float, default_value_t = 5.0)]
    server_cooldown_seconds: f64,
    #[arg(long, value_parser = non_negative_float, default_value_t = 0.25)]
    slow_connection_ratio: f64,
    #[arg(long, value_parser = positive_int, default_value_t = 3)]
    slow_connection_observations: usize,
    #[arg(long, value_parser = non_negative_float, default_value_t = 3.0)]
    connection_cooldown_seconds: f64,
    #[arg(long, value_parser = positive_u64, default_value_t = 2000u64)]
    scale_grace_ms: u64,
    #[arg(long, value_parser = non_negative_float, default_value_t = 0.85)]
    cap_grow_utilization: f64,
    #[arg(long, value_parser = non_negative_float, default_value_t = 0.35)]
    cap_shrink_utilization: f64,
    #[arg(long, value_parser = positive_float, default_value_t = 2.0)]
    cap_latency_ratio: f64,
    #[arg(long, value_parser = positive_u64, default_value_t = 1000u64)]
    cap_adjust_interval_ms: u64,
    #[arg(long, value_parser = positive_int, default_value_t = 1)]
    probe_initial_batch: usize,
    #[arg(long, value_parser = positive_float, default_value_t = 2.0)]
    probe_growth_factor: f64,
    #[arg(long, value_parser = non_negative_float, default_value_t = 0.05)]
    probe_improvement_ratio: f64,
    #[arg(long, value_parser = non_negative_float, default_value_t = 0.05)]
    probe_regression_ratio: f64,
}

#[derive(Clone, Copy, Debug)]
struct FetchMetrics {
    start: Instant,
    first_byte: Instant,
    body_time: Option<Instant>,
    end: Instant,
    total_size: usize,
}

impl FetchMetrics {
    fn duration(&self) -> Duration {
        self.end - self.start
    }

    fn ttfb(&self) -> Duration {
        self.first_byte - self.start
    }

    fn ttb(&self) -> Option<Duration> {
        self.body_time.map(|instant| instant - self.start)
    }
}

fn aggregate_metrics(metrics: &[FetchMetrics]) -> Result<FetchMetrics> {
    if metrics.is_empty() {
        return Err(anyhow!("No metrics to aggregate"));
    }

    let active: Vec<&FetchMetrics> = metrics.iter().filter(|m| m.total_size > 0).collect();
    let candidates: Vec<&FetchMetrics> = if active.is_empty() {
        metrics.iter().collect()
    } else {
        active
    };

    let start = candidates
        .iter()
        .map(|metric| metric.start)
        .min()
        .expect("candidates not empty");
    let first_byte = candidates
        .iter()
        .map(|metric| metric.first_byte)
        .min()
        .expect("candidates not empty");
    let body_time = candidates.iter().filter_map(|metric| metric.body_time).min();
    let end = candidates
        .iter()
        .map(|metric| metric.end)
        .max()
        .expect("candidates not empty");
    let total_size: usize = metrics.iter().map(|metric| metric.total_size).sum();

    Ok(FetchMetrics {
        start,
        first_byte,
        body_time,
        end,
        total_size,
    })
}

fn merge_fetch_metrics(lhs: FetchMetrics, rhs: FetchMetrics) -> FetchMetrics {
    if lhs.total_size == 0 {
        return rhs;
    }
    if rhs.total_size == 0 {
        return lhs;
    }
    let start = lhs.start.min(rhs.start);
    let first_byte = lhs.first_byte.min(rhs.first_byte);
    let body_time = match (lhs.body_time, rhs.body_time) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    let end = lhs.end.max(rhs.end);
    FetchMetrics {
        start,
        first_byte,
        body_time,
        end,
        total_size: lhs.total_size.saturating_add(rhs.total_size),
    }
}

fn accumulate_entry_metrics(
    store: &mut HashMap<usize, FetchMetrics>,
    index: usize,
    metrics: FetchMetrics,
) {
    if metrics.total_size == 0 {
        return;
    }
    store
        .entry(index)
        .and_modify(|existing| *existing = merge_fetch_metrics(*existing, metrics))
        .or_insert(metrics);
}

fn default_rtt() -> Duration {
    Duration::from_millis(50)
}

fn positive_int(value: &str) -> Result<usize, String> {
    let parsed = value
        .parse::<usize>()
        .map_err(|err| format!("failed to parse positive integer: {err}"))?;
    if parsed == 0 {
        return Err("value must be a positive integer".into());
    }
    Ok(parsed)
}

fn positive_u64(value: &str) -> Result<u64, String> {
    let parsed = value
        .parse::<u64>()
        .map_err(|err| format!("failed to parse positive integer: {err}"))?;
    if parsed == 0 {
        return Err("value must be a positive integer".into());
    }
    Ok(parsed)
}

fn positive_float(value: &str) -> Result<f64, String> {
    let parsed = value
        .parse::<f64>()
        .map_err(|err| format!("failed to parse positive float: {err}"))?;
    if parsed <= 0.0 {
        return Err("value must be a positive float".into());
    }
    Ok(parsed)
}

fn non_negative_float(value: &str) -> Result<f64, String> {
    let parsed = value
        .parse::<f64>()
        .map_err(|err| format!("failed to parse float: {err}"))?;
    if parsed < 0.0 {
        return Err("value must be non-negative".into());
    }
    Ok(parsed)
}

fn port_number(value: &str) -> Result<u16, String> {
    let parsed = value
        .parse::<u16>()
        .map_err(|err| format!("failed to parse port number: {err}"))?;
    if parsed == 0 {
        return Err("port must be between 1 and 65535".into());
    }
    Ok(parsed)
}

fn normalize_article_ids(raw: &[String]) -> Result<Vec<String>> {
    if raw.is_empty() {
        bail!("At least one article ID is required.");
    }

    let mut normalized = Vec::with_capacity(raw.len());
    for article_id in raw {
        let trimmed = article_id.trim();
        let mut candidate = trimmed;
        if candidate.starts_with('<') && candidate.ends_with('>') && candidate.len() >= 2 {
            candidate = &candidate[1..candidate.len() - 1];
        }
        let candidate = candidate.trim();
        if candidate.is_empty() {
            bail!("Article IDs must not be empty after stripping brackets.");
        }
        normalized.push(candidate.to_string());
    }
    Ok(normalized)
}

fn search_start(len: usize, pattern_len: usize) -> usize {
    if pattern_len <= 1 {
        len
    } else if len >= pattern_len - 1 {
        len - (pattern_len - 1)
    } else {
        0
    }
}

#[derive(Clone)]
struct SegmentInfo {
    article_id: Vec<u8>,
    size_bytes: u64,
}

impl SegmentInfo {
    fn from_article_id(id: &str, size_bytes: u64) -> Result<Self> {
        let mut normalized = id.trim();
        if normalized.starts_with('<') && normalized.ends_with('>') && normalized.len() > 1 {
            normalized = &normalized[1..normalized.len() - 1];
        }
        if normalized.is_empty() {
            bail!("Article IDs in NZB must not be empty");
        }
        Ok(SegmentInfo {
            article_id: normalized.as_bytes().to_vec(),
            size_bytes,
        })
    }
}

struct NzbSegmentBuilder {
    bytes: Option<u64>,
    article_id: Option<String>,
}

fn load_segments_from_nzb(path: &PathBuf) -> Result<Vec<SegmentInfo>> {
    let file = File::open(path).with_context(|| format!("failed to open NZB file {}", path.display()))?;
    let reader = BufReader::new(file);
    let mut reader = Reader::from_reader(reader);
    reader.trim_text(true);
    let mut buf = Vec::new();
    let mut segments = Vec::new();
    let mut current_segment: Option<NzbSegmentBuilder> = None;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(ref e)) => {
                if e.name().as_ref() == b"segment" {
                    let mut builder = NzbSegmentBuilder {
                        bytes: None,
                        article_id: None,
                    };
                    for attr in e.attributes().flatten() {
                        if attr.key.as_ref() == b"bytes" {
                            let value = attr
                                .unescape_value()
                                .map_err(|e| anyhow!("failed to read bytes attribute: {e}"))?;
                            let parsed = value
                                .parse::<u64>()
                                .with_context(|| format!("invalid bytes attribute value: {value}"))?;
                            builder.bytes = Some(parsed);
                        }
                    }
                    current_segment = Some(builder);
                }
            }
            Ok(Event::Text(text)) => {
                if let Some(segment) = current_segment.as_mut() {
                    if segment.article_id.is_none() {
                        let value = text.unescape().map_err(|e| anyhow!("invalid segment text: {e}"))?;
                        let trimmed = value.trim();
                        if !trimmed.is_empty() {
                            segment.article_id = Some(trimmed.to_string());
                        }
                    }
                }
            }
            Ok(Event::End(ref e)) => {
                if e.name().as_ref() == b"segment" {
                    if let Some(builder) = current_segment.take() {
                        let bytes = builder.bytes.unwrap_or(0);
                        let article = builder.article_id.unwrap_or_default();
                        if article.is_empty() {
                            continue;
                        }
                        segments.push(SegmentInfo::from_article_id(&article, bytes)?);
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => return Err(anyhow!("failed to parse NZB: {err}")),
            _ => {}
        }
        buf.clear();
    }

    if segments.is_empty() {
        bail!("NZB file {} contained no segments.", path.display());
    }
    Ok(segments)
}

#[derive(Clone)]
struct AdaptiveConfig {
    global_queue_depth: usize,
    min_inflight: usize,
    max_inflight: usize,
    controller_interval: Duration,
    target_throughput_mb: f64,
    stats_interval: Option<Duration>,
    max_queue_depth: usize,
    min_server_connections: usize,
    slow_server_ratio: f64,
    slow_server_observations: usize,
    server_cooldown: Duration,
    slow_connection_ratio: f64,
    slow_connection_observations: usize,
    connection_cooldown: Duration,
    scale_grace: Duration,
    cap_grow_utilization: f64,
    cap_shrink_utilization: f64,
    cap_latency_ratio: f64,
    cap_adjust_interval: Duration,
    probe_initial_batch: usize,
    probe_growth_factor: f64,
    probe_improvement_ratio: f64,
    probe_regression_ratio: f64,
}

#[derive(Debug)]
struct ConnectionStats {
    label: String,
    server_index: usize,
    rtt: Duration,
    inflight_cap: usize,
    inflight_now: usize,
    outstanding_bytes: f64,
    ewma_throughput: f64,
    avg_latency: Duration,
    total_completed: usize,
    total_bytes_downloaded: u64,
    active: bool,
}

impl ConnectionStats {
    fn snapshot(&self) -> ConnectionStatsSnapshot {
        ConnectionStatsSnapshot {
            label: self.label.clone(),
            server_index: self.server_index,
            rtt: self.rtt,
            inflight_cap: self.inflight_cap,
            inflight_now: self.inflight_now,
            outstanding_bytes: self.outstanding_bytes,
            ewma_throughput: self.ewma_throughput,
            avg_latency: self.avg_latency,
            total_completed: self.total_completed,
            total_bytes_downloaded: self.total_bytes_downloaded,
        }
    }
}

#[derive(Debug)]
struct ConnectionStatsSnapshot {
    label: String,
    server_index: usize,
    rtt: Duration,
    inflight_cap: usize,
    inflight_now: usize,
    outstanding_bytes: f64,
    ewma_throughput: f64,
    avg_latency: Duration,
    total_completed: usize,
    total_bytes_downloaded: u64,
}

struct ResponseParser {
    header_len: Option<usize>,
    header_search_pos: usize,
    body_search_pos: usize,
    crlf_finder: Finder<'static>,
    body_end_finder: Finder<'static>,
}

impl ResponseParser {
    fn new() -> Self {
        Self {
            header_len: None,
            header_search_pos: 0,
            body_search_pos: 0,
            crlf_finder: Finder::new(CRLF),
            body_end_finder: Finder::new(BODY_END),
        }
    }

    fn next_message(
        &mut self,
        buffer: &mut BytesMut,
        now: Instant,
        body_time: &mut Option<Instant>,
    ) -> Option<usize> {
        loop {
            if self.header_len.is_none() {
                if self.header_search_pos > buffer.len() {
                    self.header_search_pos = buffer.len();
                }
                if let Some(rel) = self.crlf_finder.find(&buffer[self.header_search_pos..]) {
                    let header_end = self.header_search_pos + rel + CRLF.len();
                    self.header_len = Some(header_end);
                    self.body_search_pos = header_end;
                    if body_time.is_none() && buffer.len() > header_end {
                        *body_time = Some(now);
                    }
                    self.header_search_pos = header_end;
                } else {
                    self.header_search_pos = search_start(buffer.len(), CRLF.len());
                    return None;
                }
            }

            if let Some(header_end) = self.header_len {
                if body_time.is_none() && buffer.len() > header_end {
                    *body_time = Some(now);
                }
                if self.body_search_pos < header_end {
                    self.body_search_pos = header_end;
                }
                if self.body_search_pos > buffer.len() {
                    self.body_search_pos = buffer.len();
                }
                if let Some(rel) = self.body_end_finder.find(&buffer[self.body_search_pos..]) {
                    let message_end = self.body_search_pos + rel + BODY_END.len();
                    if body_time.is_none() {
                        *body_time = Some(now);
                    }
                    buffer.advance(message_end);
                    self.header_len = None;
                    self.header_search_pos = 0;
                    self.body_search_pos = 0;
                    return Some(message_end);
                } else {
                    let base = search_start(buffer.len(), BODY_END.len());
                    let floor = header_end.min(buffer.len());
                    self.body_search_pos = base.max(floor);
                    return None;
                }
            }
        }
    }
}

async fn read_line(stream: &mut TcpStream) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        let read = stream
            .read(&mut byte)
            .await
            .context("failed to read from stream while reading line")?;
        if read == 0 {
            return Err(anyhow!("Connection closed while reading line"));
        }
        line.push(byte[0]);
        if line.len() >= 2 && &line[line.len() - 2..] == CRLF {
            break;
        }
    }
    Ok(line)
}

async fn send_command(stream: &mut TcpStream, command: &str) -> Result<()> {
    stream
        .write_all(command.as_bytes())
        .await
        .context("failed to send command bytes")?;
    stream
        .write_all(CRLF)
        .await
        .context("failed to send command terminator")?;
    Ok(())
}

async fn send_body_command(stream: &mut TcpStream, article: &[u8]) -> Result<()> {
    stream
        .write_all(b"BODY <")
        .await
        .context("failed to send BODY command prefix")?;
    stream
        .write_all(article)
        .await
        .context("failed to send article ID in BODY command")?;
    stream
        .write_all(b">\r\n")
        .await
        .context("failed to send BODY command terminator")?;
    Ok(())
}

async fn create_authenticated_connection(
    config: &ServerConfig,
    group: &str,
) -> Result<(TcpStream, Duration)> {
    let mut stream = TcpStream::connect((config.host.as_str(), config.port))
        .await
        .with_context(|| format!("failed to connect to {}:{}", config.host, config.port))?;
    stream
        .set_nodelay(true)
        .with_context(|| format!("failed to set TCP_NODELAY on {}:{}", config.host, config.port))?;

    read_line(&mut stream)
        .await
        .with_context(|| format!("failed to read greeting from {}:{}", config.host, config.port))?;

    let user_cmd = format!("AUTHINFO USER {}", config.username);
    send_command(&mut stream, &user_cmd)
        .await
        .with_context(|| format!("failed to send AUTHINFO USER to {}:{}", config.host, config.port))?;
    read_line(&mut stream)
        .await
        .with_context(|| format!("failed to read AUTHINFO USER response from {}:{}", config.host, config.port))?;

    let pass_cmd = format!("AUTHINFO PASS {}", config.password);
    send_command(&mut stream, &pass_cmd)
        .await
        .with_context(|| format!("failed to send AUTHINFO PASS to {}:{}", config.host, config.port))?;
    read_line(&mut stream)
        .await
        .with_context(|| format!("failed to read AUTHINFO PASS response from {}:{}", config.host, config.port))?;

    let group_cmd = format!("GROUP {}", group);
    send_command(&mut stream, &group_cmd)
        .await
        .with_context(|| format!("failed to send GROUP command to {}:{}", config.host, config.port))?;
    read_line(&mut stream)
        .await
        .with_context(|| format!("failed to read GROUP response from {}:{}", config.host, config.port))?;

    let rtt_start = Instant::now();
    send_command(&mut stream, "DATE")
        .await
        .with_context(|| format!("failed to send DATE command to {}:{}", config.host, config.port))?;
    read_line(&mut stream)
        .await
        .with_context(|| format!("failed to read DATE response from {}:{}", config.host, config.port))?;
    let rtt = rtt_start.elapsed();

    Ok((stream, rtt))
}

struct ConnectionEntry {
    stream: Option<TcpStream>,
    label: String,
    server_index: usize,
    config_index: usize,
    rtt: Option<Duration>,
}

async fn ensure_connection(
    entry: &mut ConnectionEntry,
    config: &ServerConfig,
    group: &str,
) -> Result<()> {
    if entry.stream.is_none() {
        let (stream, rtt) = create_authenticated_connection(config, group).await?;
        entry.stream = Some(stream);
        entry.rtt = Some(rtt);
    }
    Ok(())
}

async fn test_fetch(
    mut stream: TcpStream,
    articles: Arc<[Vec<u8>]>,
    queue_depth: usize,
) -> Result<(TcpStream, FetchMetrics)> {
    if articles.is_empty() {
        bail!("At least one article ID is required for duplicate fetch.");
    }
    if queue_depth == 0 {
        bail!("Queue depth must be greater than zero.");
    }

    let start = Instant::now();
    let mut last_event = start;
    let article_count = articles.len();
    let mut current_index = 0usize;

    let initial_queue = queue_depth.min(article_count);
    for _ in 0..initial_queue {
        send_body_command(&mut stream, &articles[current_index])
            .await
            .context("failed to send initial BODY command")?;
        last_event = Instant::now();
        current_index += 1;
    }

    let mut buffer = BytesMut::with_capacity(SCRATCH_CAPACITY);
    let mut parser = ResponseParser::new();
    let mut scratch = vec![0u8; SCRATCH_CAPACITY];
    let mut first_byte: Option<Instant> = None;
    let mut body_time: Option<Instant> = None;
    let mut num_found = 0usize;
    let mut total_size = 0usize;

    while num_found < article_count {
        let read = stream
            .read(&mut scratch)
            .await
            .context("failed to read from connection during duplicate fetch")?;
        if read == 0 {
            return Err(anyhow!(
                "Server closed the connection unexpectedly during BODY retrieval."
            ));
        }
        let now = Instant::now();
        if first_byte.is_none() {
            first_byte = Some(now);
        }
        buffer.extend_from_slice(&scratch[..read]);
        last_event = now;

        while let Some(message_len) = parser.next_message(&mut buffer, now, &mut body_time) {
            total_size += message_len;
            num_found += 1;

            if num_found >= article_count {
                break;
            }

            if current_index < article_count {
                send_body_command(&mut stream, &articles[current_index])
                    .await
                    .context("failed to send pipelined BODY command")?;
                last_event = Instant::now();
                current_index += 1;
            }
        }
    }

    let first_byte = first_byte.unwrap_or(start);
    let end = last_event;

    Ok((
        stream,
        FetchMetrics {
            start,
            first_byte,
            body_time,
            end,
            total_size,
        },
    ))
}

async fn run_duplicate_iteration(
    entries: &mut [ConnectionEntry],
    server_configs: &[ServerConfig],
    group: &str,
    articles: Arc<[Vec<u8>]>,
    queue_depth: usize,
) -> Result<Vec<(usize, FetchMetrics)>> {
    if entries.is_empty() {
        bail!("No connections available for duplicate iteration.");
    }

    let mut handles: Vec<(usize, JoinHandle<Result<(TcpStream, FetchMetrics)>>)> =
        Vec::with_capacity(entries.len());

    for (index, entry) in entries.iter_mut().enumerate() {
        let config = server_configs
            .get(entry.config_index)
            .ok_or_else(|| anyhow!("server config index {} out of bounds", entry.config_index))?;
        ensure_connection(entry, config, group)
            .await
            .with_context(|| format!("failed to establish connection {}", entry.label))?;
        let stream = entry
            .stream
            .take()
            .ok_or_else(|| anyhow!("connection {} has no available stream", entry.label))?;
        let articles_clone = Arc::clone(&articles);
        let handle = tokio::spawn(async move { test_fetch(stream, articles_clone, queue_depth).await });
        handles.push((index, handle));
    }

    let mut results = Vec::with_capacity(handles.len());
    for (index, handle) in handles {
        let (stream, metrics) = handle
            .await
            .context("failed to join duplicate fetch task")??;
        entries[index].stream = Some(stream);
        results.push((index, metrics));
    }

    Ok(results)
}

#[derive(Debug)]
enum Command {
    Fetch {
        segment_idx: usize,
        issued_at: Instant,
    },
    Close,
}

#[derive(Debug)]
struct Completion {
    connection: usize,
    issued_at: Instant,
    first_byte: Instant,
    end: Instant,
    reported_size: u64,
    actual_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerStatus {
    Active,
    Closing,
    Closed,
}

#[derive(Debug)]
struct WorkerHandle {
    entry_index: usize,
    server_index: usize,
    sender: Option<mpsc::UnboundedSender<Command>>,
    handle: Option<JoinHandle<Result<(TcpStream, FetchMetrics)>>>,
    stats: Arc<Mutex<ConnectionStats>>,
    inflight_cap: usize,
    inflight_now: usize,
    outstanding_bytes: f64,
    ewma_throughput: f64,
    avg_latency: Duration,
    total_completed: usize,
    rtt: Duration,
    total_downloaded_bytes: u64,
    rate_window_bytes: u64,
    rate_window_start: Instant,
    rate_sample_window: Duration,
    status: WorkerStatus,
    slow_samples: usize,
    last_activity: Instant,
    cooldown_until: Option<Instant>,
    pending_close: bool,
    utilization_ewma: f64,
    last_cap_adjust: Instant,
}

struct InflightRequest {
    issued_at: Instant,
    first_byte: Option<Instant>,
    reported_size: u64,
}

async fn connection_worker(
    index: usize,
    server_label: String,
    segments: Arc<[SegmentInfo]>,
    mut stream: TcpStream,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
    completion_tx: mpsc::UnboundedSender<Completion>,
) -> Result<(TcpStream, FetchMetrics)> {
    let mut buffer = BytesMut::with_capacity(SCRATCH_CAPACITY);
    let mut parser = ResponseParser::new();
    let mut inflight = VecDeque::new();
    let mut start: Option<Instant> = None;
    let mut first_byte: Option<Instant> = None;
    let mut body_time: Option<Instant> = None;
    let mut last_event: Option<Instant> = None;
    let mut total_size: usize = 0;
    let mut shutting_down = false;
    let mut scratch = vec![0u8; SCRATCH_CAPACITY];

    loop {
        if shutting_down && inflight.is_empty() {
            break;
        }

        tokio::select! {
            maybe_cmd = cmd_rx.recv(), if !shutting_down => {
                match maybe_cmd {
                    Some(Command::Fetch { segment_idx, issued_at }) => {
                        let now = Instant::now();
                        if start.is_none() {
                            start = Some(now);
                        }
                        let segment = segments
                            .get(segment_idx)
                            .ok_or_else(|| anyhow!("segment index {segment_idx} out of bounds for connection {server_label}"))?;
                        send_body_command(&mut stream, &segment.article_id)
                            .await
                            .with_context(|| format!("failed to send BODY command on connection {}", server_label))?;
                        inflight.push_back(InflightRequest {
                            issued_at,
                            first_byte: None,
                            reported_size: segment.size_bytes,
                        });
                        last_event = Some(now);
                    }
                    Some(Command::Close) => {
                        shutting_down = true;
                    }
                    None => {
                        shutting_down = true;
                    }
                }
            }
            readiness = stream.readable(), if !inflight.is_empty() => {
                readiness.context("connection became unreadable")?;
                loop {
                    match stream.try_read(&mut scratch) {
                        Ok(0) => {
                            return Err(anyhow!("Server closed the connection unexpectedly during shared fetch"));
                        }
                        Ok(n) => {
                            let now = Instant::now();
                            if first_byte.is_none() {
                                first_byte = Some(now);
                            }
                            if let Some(front) = inflight.front_mut() {
                                if front.first_byte.is_none() {
                                    front.first_byte = Some(now);
                                }
                            }

                            buffer.extend_from_slice(&scratch[..n]);
                            last_event = Some(now);

                            while let Some(message_len) = parser.next_message(&mut buffer, now, &mut body_time) {
                                let request = inflight
                                    .pop_front()
                                    .ok_or_else(|| anyhow!("inflight queue underflow on connection {}", server_label))?;
                                let first = request.first_byte.unwrap_or(now);
                                total_size += message_len;
                                let actual_bytes = message_len as u64;

                                completion_tx
                                    .send(Completion {
                                        connection: index,
                                        issued_at: request.issued_at,
                                        first_byte: first,
                                        end: now,
                                        reported_size: request.reported_size,
                                        actual_bytes,
                                    })
                                    .map_err(|_| anyhow!("completion receiver dropped for connection {}", server_label))?;
                            }
                        }
                        Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                        Err(err) => {
                            return Err(err).context("failed to read from connection in shared worker");
                        }
                    }
                }
            }
        }
    }

    let final_now = Instant::now();
    let start = start.unwrap_or(final_now);
    let first_byte = first_byte.unwrap_or(start);
    let end = last_event.unwrap_or(final_now);

    Ok((
        stream,
        FetchMetrics {
            start,
            first_byte,
            body_time,
            end,
            total_size,
        },
    ))
}

fn compute_initial_cap(
    rtt: Duration,
    avg_segment_size: f64,
    target_throughput_mb: f64,
    min_inflight: usize,
    max_inflight: usize,
) -> usize {
    if avg_segment_size <= 0.0 {
        return min_inflight.max(1);
    }
    let desired_bytes = target_throughput_mb * 1_000_000.0 * rtt.as_secs_f64();
    let mut cap = (desired_bytes / avg_segment_size).ceil() as usize;
    if cap == 0 {
        cap = min_inflight.max(1);
    }
    cap.clamp(min_inflight.max(1), max_inflight.max(min_inflight))
}

fn select_connection(workers: &[Option<WorkerHandle>], server_active: &[bool]) -> Option<usize> {
    let mut best_index = None;
    let mut best_score = f64::MIN;
    for (idx, worker_opt) in workers.iter().enumerate() {
        let worker = match worker_opt {
            Some(worker) if worker.status == WorkerStatus::Active => worker,
            _ => continue,
        };
        if !server_active.get(worker.server_index).copied().unwrap_or(false) {
            continue;
        }
        if worker.sender.is_none() {
            continue;
        }
        if worker.inflight_now >= worker.inflight_cap {
            continue;
        }
        let throughput = if worker.ewma_throughput.is_finite() && worker.ewma_throughput > 0.0 {
            worker.ewma_throughput
        } else {
            1.0
        };
        let score = throughput / (1.0 + worker.inflight_now as f64);
        if score > best_score {
            best_score = score;
            best_index = Some(idx);
        }
    }
    best_index
}

fn update_connection_stats(conn: &mut WorkerHandle) {
    if let Ok(mut stats) = conn.stats.lock() {
        stats.inflight_cap = conn.inflight_cap;
        stats.inflight_now = conn.inflight_now;
        stats.outstanding_bytes = conn.outstanding_bytes;
        stats.ewma_throughput = conn.ewma_throughput;
        stats.avg_latency = conn.avg_latency;
        stats.total_completed = conn.total_completed;
        stats.total_bytes_downloaded = conn.total_downloaded_bytes;
        stats.active = conn.status == WorkerStatus::Active;
    }
}

fn update_connection_rate(conn: &mut WorkerHandle, now: Instant, force: bool) {
    let elapsed = match now.checked_duration_since(conn.rate_window_start) {
        Some(duration) => duration,
        None => Duration::from_secs(0),
    };
    if !force && elapsed < conn.rate_sample_window {
        return;
    }
    let bytes_delta = conn
        .total_downloaded_bytes
        .saturating_sub(conn.rate_window_bytes);
    if bytes_delta > 0 && elapsed.as_secs_f64() > 0.0 {
        let sample_rate = (bytes_delta as f64) / elapsed.as_secs_f64();
        conn.ewma_throughput = ewma(conn.ewma_throughput, sample_rate, 0.15);
    }
    conn.rate_window_start = now;
    conn.rate_window_bytes = conn.total_downloaded_bytes;
}

fn ewma(current: f64, sample: f64, alpha: f64) -> f64 {
    if !current.is_finite() {
        return sample;
    }
    if !sample.is_finite() {
        return current;
    }
    (1.0 - alpha) * current + alpha * sample
}

#[derive(Clone, Default)]
struct ServerAggregates {
    total_ewma: f64,
    max_worker_ewma: f64,
    total_outstanding: f64,
    total_inflight: usize,
    total_bytes: u64,
    active_worker_count: usize,
}

fn compute_server_aggregates(
    workers: &[Option<WorkerHandle>],
    server_count: usize,
) -> Vec<ServerAggregates> {
    let mut aggregates = vec![ServerAggregates::default(); server_count];
    for worker_opt in workers {
        if let Some(worker) = worker_opt {
            if worker.status == WorkerStatus::Active {
                let agg = &mut aggregates[worker.server_index];
                agg.active_worker_count += 1;
                agg.total_ewma += worker.ewma_throughput;
                agg.total_outstanding += worker.outstanding_bytes;
                agg.total_inflight += worker.inflight_now;
                agg.total_bytes += worker.total_downloaded_bytes;
                if worker.ewma_throughput > agg.max_worker_ewma {
                    agg.max_worker_ewma = worker.ewma_throughput;
                }
            }
        }
    }
    aggregates
}

fn compute_queue_budget(
    workers: &[Option<WorkerHandle>],
    fallback: usize,
    max_depth: usize,
) -> usize {
    let dynamic: usize = workers
        .iter()
        .filter_map(|opt| opt.as_ref())
        .filter(|worker| worker.status == WorkerStatus::Active)
        .map(|worker| worker.inflight_cap)
        .sum();
    let baseline = fallback.max(1);
    let target = if dynamic > 0 {
        dynamic.max(baseline)
    } else {
        baseline
    };
    target.min(max_depth.max(1))
}

fn connection_numeric_suffix(label: &str) -> usize {
    label
        .rsplit('#')
        .next()
        .and_then(|part| part.parse::<usize>().ok())
        .unwrap_or(0)
}

struct ServerControl {
    min_connections: usize,
    max_entries: usize,
    active: bool,
    cooldown_until: Option<Instant>,
    slow_samples: usize,
    active_workers: HashSet<usize>,
    idle_entries: Vec<usize>,
    probe_batch: usize,
    probe_workers: HashSet<usize>,
    probe_baseline: f64,
    probe_trend: f64,
    probe_started_at: Option<Instant>,
}

fn reset_probe_state(server: &mut ServerControl) {
    server.probe_workers.clear();
    server.probe_started_at = None;
    server.probe_baseline = 0.0;
    server.probe_trend = 0.0;
}

fn remove_probe_worker(server: &mut ServerControl, worker_id: usize) {
    if server.probe_workers.remove(&worker_id) && server.probe_workers.is_empty() {
        server.probe_started_at = None;
        server.probe_baseline = 0.0;
        server.probe_trend = 0.0;
    }
}

enum CapAdjustment {
    None,
    Grew,
    Shrunk,
}

fn consider_adjust_inflight_cap(
    worker: &mut WorkerHandle,
    adaptive: &AdaptiveConfig,
    now: Instant,
    force_growth: bool,
) -> CapAdjustment {
    let allow_adjust = force_growth || now.duration_since(worker.last_cap_adjust) >= adaptive.cap_adjust_interval;
    if !allow_adjust {
        return CapAdjustment::None;
    }
    let rtt_secs = worker.rtt.as_secs_f64().max(0.001);
    let latency_ratio = worker.avg_latency.as_secs_f64() / rtt_secs;
    if worker.inflight_cap < adaptive.max_inflight
        && worker.utilization_ewma >= adaptive.cap_grow_utilization
        && latency_ratio <= adaptive.cap_latency_ratio
    {
        worker.inflight_cap += 1;
        worker.last_cap_adjust = now;
        return CapAdjustment::Grew;
    }
    if worker.inflight_cap > adaptive.min_inflight
        && (worker.utilization_ewma <= adaptive.cap_shrink_utilization
            || latency_ratio > adaptive.cap_latency_ratio)
    {
        let new_cap = worker
            .inflight_cap
            .saturating_sub(1)
            .max(adaptive.min_inflight);
        if new_cap < worker.inflight_cap {
            worker.inflight_cap = new_cap;
            worker.last_cap_adjust = now;
            return CapAdjustment::Shrunk;
        }
    }
    CapAdjustment::None
}

#[derive(Debug)]
struct ClosedWorkerMessage {
    worker_id: usize,
    server_index: usize,
    entry_index: usize,
    rtt: Duration,
    result: Result<(TcpStream, FetchMetrics)>,
}

async fn spawn_worker(
    worker_id: usize,
    entry_index: usize,
    entry: &mut ConnectionEntry,
    server_configs: &[ServerConfig],
    group: &str,
    segments: Arc<[SegmentInfo]>,
    completion_tx: mpsc::UnboundedSender<Completion>,
    average_segment_size: f64,
    adaptive: &AdaptiveConfig,
) -> Result<WorkerHandle> {
    let config = server_configs
        .get(entry.config_index)
        .ok_or_else(|| anyhow!("server config index {} out of bounds", entry.config_index))?;
    ensure_connection(entry, config, group).await?;
    let stream = entry
        .stream
        .take()
        .ok_or_else(|| anyhow!("connection {} has no available stream", entry.label))?;
    let rtt = entry.rtt.unwrap_or(default_rtt());
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let completion_sender = completion_tx.clone();
    let label = entry.label.clone();

    let stats = Arc::new(Mutex::new(ConnectionStats {
        label: label.clone(),
        server_index: entry.server_index,
        rtt,
        inflight_cap: 0,
        inflight_now: 0,
        outstanding_bytes: 0.0,
        ewma_throughput: 0.0,
        avg_latency: rtt,
        total_completed: 0,
        total_bytes_downloaded: 0,
        active: true,
    }));

    let handle = tokio::spawn(connection_worker(
        worker_id,
        label,
        segments,
        stream,
        cmd_rx,
        completion_sender,
    ));

    let mut initial_cap = compute_initial_cap(
        rtt,
        average_segment_size.max(1.0),
        adaptive.target_throughput_mb,
        adaptive.min_inflight,
        adaptive.max_inflight.min(adaptive.max_queue_depth),
    );
    if let Some(target) = config.initial_inflight {
        let min_cap = adaptive.min_inflight.max(1);
        let max_cap = adaptive.max_inflight.min(adaptive.max_queue_depth).max(min_cap);
        initial_cap = target.clamp(min_cap, max_cap);
    }
    if let Ok(mut guard) = stats.lock() {
        guard.inflight_cap = initial_cap;
    }

    let rate_sample_window = Duration::from_millis(RATE_SAMPLE_WINDOW_MS);
    let now = Instant::now();
    let cooldown_until = if adaptive.connection_cooldown.is_zero() {
        None
    } else {
        Some(now + adaptive.connection_cooldown)
    };

    debug_assert!(entry.stream.is_none());

    Ok(WorkerHandle {
        entry_index,
        server_index: entry.server_index,
        sender: Some(cmd_tx),
        handle: Some(handle),
        stats,
        inflight_cap: initial_cap,
        inflight_now: 0,
        outstanding_bytes: 0.0,
        ewma_throughput: 0.0,
        avg_latency: rtt,
        total_completed: 0,
        rtt,
        total_downloaded_bytes: 0,
        rate_window_bytes: 0,
        rate_window_start: now,
        rate_sample_window,
        status: WorkerStatus::Active,
        slow_samples: 0,
        last_activity: now,
        cooldown_until,
        pending_close: false,
        utilization_ewma: 0.0,
        last_cap_adjust: now,
    })
}

async fn spawn_worker_for_server(
    server_idx: usize,
    server_control: &mut ServerControl,
    entries: &mut [ConnectionEntry],
    server_configs: &[ServerConfig],
    group: &str,
    segments: Arc<[SegmentInfo]>,
    completion_tx: mpsc::UnboundedSender<Completion>,
    average_segment_size: f64,
    adaptive: &AdaptiveConfig,
    workers: &mut Vec<Option<WorkerHandle>>,
    stats_refs: &Arc<Mutex<Vec<Arc<Mutex<ConnectionStats>>>>>,
) -> Result<Option<usize>> {
    let entry_index = match server_control.idle_entries.pop() {
        Some(idx) => idx,
        None => return Ok(None),
    };
    debug_assert_eq!(entries[entry_index].server_index, server_idx);
    let worker_id = workers.len();
    let worker = spawn_worker(
        worker_id,
        entry_index,
        &mut entries[entry_index],
        server_configs,
        group,
        Arc::clone(&segments),
        completion_tx,
        average_segment_size,
        adaptive,
    )
    .await?;
    if let Ok(mut list) = stats_refs.lock() {
        list.push(Arc::clone(&worker.stats));
    }
    server_control.active_workers.insert(worker_id);
    workers.push(Some(worker));
    Ok(Some(worker_id))
}

fn start_worker_shutdown(
    worker_id: usize,
    worker: &mut WorkerHandle,
    server_control: &mut ServerControl,
    closed_tx: &mpsc::UnboundedSender<ClosedWorkerMessage>,
) {
    if worker.status == WorkerStatus::Closed {
        return;
    }
    worker.status = WorkerStatus::Closing;
    worker.pending_close = false;
    server_control.active_workers.remove(&worker_id);
    remove_probe_worker(server_control, worker_id);
    if let Some(sender) = worker.sender.take() {
        let _ = sender.send(Command::Close);
    }
    if let Ok(mut stats) = worker.stats.lock() {
        stats.active = false;
    }
    if let Some(handle) = worker.handle.take() {
        let tx = closed_tx.clone();
        let entry_index = worker.entry_index;
        let server_index = worker.server_index;
        let rtt = worker.rtt;
        tokio::spawn(async move {
            let result = match handle.await {
                Ok(inner) => inner,
                Err(err) => Err(anyhow!("worker task join error: {err}")),
            };
            let _ = tx.send(ClosedWorkerMessage {
                worker_id,
                server_index,
                entry_index,
                rtt,
                result,
            });
        });
    }
}

async fn spawn_stats_logger(
    interval: Duration,
    connections: Arc<Mutex<Vec<Arc<Mutex<ConnectionStats>>>>>,
    server_totals: Arc<Vec<AtomicU64>>,
    overall_total: Arc<AtomicU64>,
    server_labels: Vec<String>,
    mut shutdown_rx: oneshot::Receiver<()>,
) {
    let mut ticker = tokio::time::interval(interval);
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let connection_list = match connections.lock() {
                    Ok(guard) => guard.clone(),
                    Err(_) => continue,
                };
                let mut per_server: BTreeMap<usize, Vec<ConnectionStatsSnapshot>> = BTreeMap::new();
                for stats_arc in connection_list {
                    if let Ok(stats_guard) = stats_arc.lock() {
                        if stats_guard.active {
                            per_server.entry(stats_guard.server_index).or_default().push(stats_guard.snapshot());
                        }
                    }
                }
                println!("=== adaptive stats snapshot ===");
                let mut overall_rate = 0.0;
                let mut overall_outstanding = 0.0;
                let mut overall_inflight = 0usize;
                let mut overall_connections = 0usize;
                for server_idx in 0..server_labels.len() {
                    let mut entries = per_server.remove(&server_idx).unwrap_or_default();
                    entries.sort_by(|a, b| a.label.cmp(&b.label));
                    let label = server_labels
                        .get(server_idx)
                        .cloned()
                        .unwrap_or_else(|| format!("server#{server_idx}"));
                    let total_rate: f64 = entries.iter().map(|s| s.ewma_throughput).sum();
                    let total_outstanding: f64 = entries.iter().map(|s| s.outstanding_bytes).sum();
                    let total_inflight: usize = entries.iter().map(|s| s.inflight_now).sum();
                    let total_bytes = server_totals
                        .get(server_idx)
                        .map(|atomic| atomic.load(Ordering::Relaxed))
                        .unwrap_or(0);
                    if entries.is_empty() && total_bytes == 0 {
                        continue;
                    }
                    println!(
                        "[server {label}] rate={:.0}MB/s total={:.1}MB outstanding={:.1}MB inflight={} connections={}",
                        total_rate / 1_000_000.0,
                        total_bytes as f64 / 1_000_000.0,
                        total_outstanding / 1_000_000.0,
                        total_inflight,
                        entries.len(),
                    );
                    overall_rate += total_rate;
                    overall_outstanding += total_outstanding;
                    overall_inflight += total_inflight;
                    overall_connections += entries.len();
                    for entry in entries {
                        println!(
                            "  conn {:<20} srv {:>2} cap {:>2} now {:>2} rate {:>6.0}KB/s latency {:>6.1}ms rtt {:>6.1}ms outstanding {:>6.1}MB total {:>7.1}MB completed {}",
                            entry.label,
                            entry.server_index,
                            entry.inflight_cap,
                            entry.inflight_now,
                            entry.ewma_throughput / 1000.0,
                            entry.avg_latency.as_secs_f64() * 1000.0,
                            entry.rtt.as_secs_f64() * 1000.0,
                            entry.outstanding_bytes / 1_000_000.0,
                            entry.total_bytes_downloaded as f64 / 1_000_000.0,
                            entry.total_completed,
                        );
                    }
                }
                let overall_bytes = overall_total.load(Ordering::Relaxed);
                println!(
                    "[overall] rate={:.0}MB/s total={:.1}MB outstanding={:.1}MB inflight={} connections={}",
                    overall_rate / 1_000_000.0,
                    overall_bytes as f64 / 1_000_000.0,
                    overall_outstanding / 1_000_000.0,
                    overall_inflight,
                    overall_connections
                );
            }
            _ = &mut shutdown_rx => break,
        }
    }
}

async fn test_fetch_shared_pool(
    entries: &mut [ConnectionEntry],
    server_configs: &[ServerConfig],
    group: &str,
    segments: Arc<[SegmentInfo]>,
    adaptive: &AdaptiveConfig,
    server_labels: &[String],
) -> Result<Vec<(usize, FetchMetrics)>> {
    if segments.is_empty() {
        bail!("At least one article segment is required for shared pool fetching.");
    }
    if entries.is_empty() {
        bail!("At least one connection is required for shared pool fetching.");
    }
    if adaptive.global_queue_depth == 0 {
        bail!("Queue depth must be greater than zero.");
    }

    let total_segments = segments.len();
    let mut pending: VecDeque<usize> = (0..total_segments).collect();
    let average_segment_size = segments
        .iter()
        .map(|segment| segment.size_bytes as f64)
        .sum::<f64>()
        / total_segments as f64;

    let (completion_tx, mut completion_rx) = mpsc::unbounded_channel::<Completion>();
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel::<ClosedWorkerMessage>();
    let mut workers: Vec<Option<WorkerHandle>> = Vec::new();
    let stats_refs: Arc<Mutex<Vec<Arc<Mutex<ConnectionStats>>>>> = Arc::new(Mutex::new(Vec::new()));
    let server_totals: Arc<Vec<AtomicU64>> = Arc::new(
        (0..server_configs.len())
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>(),
    );
    let overall_total = Arc::new(AtomicU64::new(0));

    let mut server_entry_indices = vec![Vec::new(); server_configs.len()];
    for (idx, entry) in entries.iter().enumerate() {
        server_entry_indices
            .get_mut(entry.server_index)
            .ok_or_else(|| anyhow!("server index {} out of bounds", entry.server_index))?
            .push(idx);
    }

    let mut server_controls = Vec::with_capacity(server_configs.len());
    let mut server_initial_counts = Vec::with_capacity(server_configs.len());
    let mut server_active_flags = Vec::with_capacity(server_configs.len());
    for (server_idx, mut indices) in server_entry_indices.into_iter().enumerate() {
        indices.reverse();
        let max_connections = indices.len();
        if max_connections == 0 {
            bail!(
                "Server {} has no available connection entries configured.",
                server_labels
                    .get(server_idx)
                    .cloned()
                    .unwrap_or_else(|| format!("server#{server_idx}"))
            );
        }
        let min_connections = adaptive
            .min_server_connections
            .min(max_connections)
            .max(1);
        let config = server_configs
            .get(server_idx)
            .expect("server index should always be valid");
        let initial_connections = config
            .initial_connections
            .map(|value| value.max(min_connections).min(max_connections))
            .unwrap_or(min_connections);
        server_controls.push(ServerControl {
            min_connections,
            max_entries: max_connections,
            active: true,
            cooldown_until: None,
            slow_samples: 0,
            active_workers: HashSet::new(),
            idle_entries: indices,
            probe_batch: adaptive
                .probe_initial_batch
                .min(max_connections)
                .max(1),
            probe_workers: HashSet::new(),
            probe_baseline: 0.0,
            probe_trend: 0.0,
            probe_started_at: None,
        });
        server_active_flags.push(true);
        server_initial_counts.push(initial_connections);
    }

    for server_idx in 0..server_controls.len() {
        let initial = server_initial_counts
            .get(server_idx)
            .copied()
            .unwrap_or(server_controls[server_idx].min_connections)
            .min(server_controls[server_idx].idle_entries.len());
        for _ in 0..initial {
            spawn_worker_for_server(
                server_idx,
                &mut server_controls[server_idx],
                entries,
                server_configs,
                group,
                Arc::clone(&segments),
                completion_tx.clone(),
                average_segment_size,
                adaptive,
                &mut workers,
                &stats_refs,
            )
            .await?;
        }
    }

    if workers.is_empty() {
        bail!("Unable to activate any connections for shared pool fetching.");
    }

    let stats_task = if let Some(interval) = adaptive.stats_interval {
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let labels = server_labels.to_vec();
        let stats_clone = Arc::clone(&stats_refs);
        let totals_clone = Arc::clone(&server_totals);
        let overall_clone = Arc::clone(&overall_total);
        let handle = tokio::spawn(spawn_stats_logger(
            interval,
            stats_clone,
            totals_clone,
            overall_clone,
            labels,
            shutdown_rx,
        ));
        Some((shutdown_tx, handle))
    } else {
        None
    };

    let mut total_outstanding = 0usize;
    let controller_interval = adaptive.controller_interval;
    let mut last_controller_tick = Instant::now();
    let mut completed_segments = 0usize;
    let mut need_additional_capacity = false;
    let mut metrics_by_entry: HashMap<usize, FetchMetrics> = HashMap::new();

    while completed_segments < total_segments {
        loop {
            let queue_target = compute_queue_budget(
                &workers,
                adaptive.global_queue_depth,
                adaptive.max_queue_depth,
            );
            if total_outstanding >= queue_target || pending.is_empty() {
                break;
            }
            if let Some(worker_idx) = select_connection(&workers, &server_active_flags) {
                let segment_idx = pending.pop_front().expect("pending not empty");
                if let Some(worker) = workers.get_mut(worker_idx).and_then(|opt| opt.as_mut()) {
                    if let Some(sender) = worker.sender.as_ref() {
                        let issued_at = Instant::now();
                        sender
                            .send(Command::Fetch { segment_idx, issued_at })
                            .map_err(|_| anyhow!("worker {worker_idx} command channel closed unexpectedly"))?;
                        worker.inflight_now += 1;
                        worker.outstanding_bytes += segments[segment_idx].size_bytes as f64;
                        worker.last_activity = issued_at;
                        total_outstanding += 1;
                        update_connection_stats(worker);
                    }
                }
            } else {
                need_additional_capacity = true;
                break;
            }
        }

        tokio::select! {
            Some(completion) = completion_rx.recv() => {
                let worker_id = completion.connection;
                if let Some(worker) = workers.get_mut(worker_id).and_then(|opt| opt.as_mut()) {
                    worker.inflight_now = worker.inflight_now.saturating_sub(1);
                    worker.outstanding_bytes = (worker.outstanding_bytes - completion.reported_size as f64).max(0.0);
                    worker.total_completed += 1;
                    worker.total_downloaded_bytes = worker.total_downloaded_bytes.saturating_add(completion.actual_bytes);
                    if let Some(total) = server_totals.get(worker.server_index) {
                        total.fetch_add(completion.actual_bytes, Ordering::Relaxed);
                    }
                    overall_total.fetch_add(completion.actual_bytes, Ordering::Relaxed);
                    worker.avg_latency = Duration::from_secs_f64(ewma(
                        worker.avg_latency.as_secs_f64(),
                        completion
                            .first_byte
                            .saturating_duration_since(completion.issued_at)
                            .as_secs_f64(),
                        0.2,
                    ));
                    worker.last_activity = completion.end;
                    total_outstanding = total_outstanding.saturating_sub(1);
                    update_connection_rate(worker, completion.end, false);
                    update_connection_stats(worker);
                    if worker.status == WorkerStatus::Closing && worker.inflight_now == 0 && worker.pending_close {
                        if let Some(server_control) = server_controls.get_mut(worker.server_index) {
                            start_worker_shutdown(worker_id, worker, server_control, &closed_tx);
                        }
                    }
                }
                completed_segments += 1;
            }
            Some(closed) = closed_rx.recv() => {
                let worker_id = closed.worker_id;
                if let Some(worker_opt) = workers.get_mut(worker_id) {
                    if let Some(worker) = worker_opt.as_mut() {
                        worker.status = WorkerStatus::Closed;
                    }
                    *worker_opt = None;
                }
                if let Some(server_control) = server_controls.get_mut(closed.server_index) {
                    server_control.active_workers.remove(&worker_id);
                    server_control.idle_entries.push(closed.entry_index);
                    remove_probe_worker(server_control, worker_id);
                }
                match closed.result {
                    Ok((stream, metrics)) => {
                        accumulate_entry_metrics(&mut metrics_by_entry, closed.entry_index, metrics);
                        if let Some(entry) = entries.get_mut(closed.entry_index) {
                            entry.stream = Some(stream);
                            entry.rtt = Some(closed.rtt);
                        }
                    }
                    Err(err) => {
                        eprintln!("worker {worker_id} encountered an error: {err}");
                        if let Some(entry) = entries.get_mut(closed.entry_index) {
                            entry.stream = None;
                        }
                    }
                }
            }
            else => break,
        }

        let now = Instant::now();
        if now.duration_since(last_controller_tick) >= controller_interval {
            let server_aggregates = compute_server_aggregates(&workers, server_controls.len());
            let mut active_server_count = server_controls.iter().filter(|s| s.active).count();
            let max_server_rate = server_aggregates
                .iter()
                .map(|agg| agg.total_ewma)
                .fold(0.0, f64::max);

            let mut workers_to_close: HashSet<usize> = HashSet::new();
            let mut servers_to_enable = Vec::new();
            let mut cap_growth_happened = false;

            for worker_opt in workers.iter_mut() {
                if let Some(worker) = worker_opt.as_mut() {
                    if worker.status != WorkerStatus::Active {
                        continue;
                    }
                    let cap = worker.inflight_cap.max(1);
                    let utilization = worker.inflight_now as f64 / cap as f64;
                    let alpha = 0.2;
                    if worker.utilization_ewma == 0.0 {
                        worker.utilization_ewma = utilization;
                    } else {
                        worker.utilization_ewma = ewma(worker.utilization_ewma, utilization, alpha);
                    }
                    match consider_adjust_inflight_cap(
                        worker,
                        adaptive,
                        now,
                        need_additional_capacity,
                    ) {
                        CapAdjustment::Grew => {
                            cap_growth_happened = true;
                            update_connection_stats(worker);
                        }
                        CapAdjustment::Shrunk => {
                            update_connection_stats(worker);
                        }
                        CapAdjustment::None => {}
                    }
                }
            }
            if cap_growth_happened {
                need_additional_capacity = false;
            }

            for server_idx in 0..server_controls.len() {
                let server = &mut server_controls[server_idx];
                let aggregates = &server_aggregates[server_idx];

                if server.active {
                    if aggregates.active_worker_count > 0 && max_server_rate > 0.0 {
                        let ratio = (aggregates.total_ewma / max_server_rate).clamp(0.0, 1.0);
                        if ratio < adaptive.slow_server_ratio {
                            server.slow_samples += 1;
                        } else {
                            server.slow_samples = 0;
                        }
                    } else {
                        server.slow_samples = 0;
                    }

                    if server.slow_samples >= adaptive.slow_server_observations
                        && active_server_count > 1
                    {
                        server.active = false;
                        server_active_flags[server_idx] = false;
                        server.slow_samples = 0;
                        server.cooldown_until = Some(now + adaptive.server_cooldown);
                        reset_probe_state(server);
                        let worker_ids: Vec<_> = server.active_workers.iter().copied().collect();
                        for worker_id in worker_ids {
                            workers_to_close.insert(worker_id);
                        }
                        active_server_count = active_server_count.saturating_sub(1);
                    }
                } else if need_additional_capacity
                    && server.cooldown_until.map_or(true, |cooldown| now >= cooldown)
                    && (!server.idle_entries.is_empty() || !server.active_workers.is_empty())
                {
                    server.active = true;
                    server_active_flags[server_idx] = true;
                    server.slow_samples = 0;
                    server.cooldown_until = None;
                    reset_probe_state(server);
                    servers_to_enable.push(server_idx);
                    active_server_count += 1;
                    need_additional_capacity = false;
                }
            }

            for server_idx in 0..server_controls.len() {
                let server = &mut server_controls[server_idx];
                if server.probe_workers.is_empty() {
                    continue;
                }
                let Some(started_at) = server.probe_started_at else {
                    continue;
                };
                if now.duration_since(started_at) < adaptive.scale_grace {
                    continue;
                }
                let baseline = server.probe_baseline;
                let current = server_aggregates[server_idx].total_ewma;
                let improvement = if baseline > 0.0 {
                    (current - baseline) / baseline
                } else if current > 0.0 {
                    1.0
                } else {
                    0.0
                };
                let trend = if server.probe_trend == 0.0 {
                    improvement
                } else {
                    ewma(server.probe_trend, improvement, 0.3)
                };
                server.probe_trend = trend;
                if improvement >= adaptive.probe_improvement_ratio {
                    server.probe_workers.clear();
                    server.probe_started_at = None;
                    server.probe_baseline = current;
                    server.probe_trend = 0.0;
                    let mut new_batch =
                        ((server.probe_batch as f64) * adaptive.probe_growth_factor).ceil() as usize;
                    if new_batch == 0 {
                        new_batch = 1;
                    }
                    let max_possible = server
                        .max_entries
                        .saturating_sub(server.active_workers.len())
                        .max(1);
                    server.probe_batch = new_batch.min(max_possible).max(1);
                } else if trend < -adaptive.probe_regression_ratio && (current <= baseline || trend < 0.0) {
                    for worker_id in server.probe_workers.drain() {
                        workers_to_close.insert(worker_id);
                    }
                    server.probe_started_at = None;
                    server.probe_baseline = 0.0;
                    server.probe_trend = 0.0;
                    server.probe_batch = (server.probe_batch / 2).max(1);
                } else {
                    server.probe_baseline = current;
                    server.probe_started_at = Some(now);
                }
            }

            for (worker_id, worker_opt) in workers.iter_mut().enumerate() {
                if let Some(worker) = worker_opt.as_mut() {
                    if worker.status != WorkerStatus::Active {
                        continue;
                    }
                    if worker.cooldown_until.map_or(false, |deadline| now < deadline) {
                        continue;
                    }
                    let server_idx = worker.server_index;
                    if !server_controls[server_idx].active {
                        continue;
                    }
                    let server_max = server_aggregates[server_idx].max_worker_ewma;
                    let server_active = server_controls[server_idx].active_workers.len();
                    if server_active > server_controls[server_idx].min_connections && server_max > 0.0 {
                        let ratio = (worker.ewma_throughput / server_max).clamp(0.0, 1.0);
                        if ratio < adaptive.slow_connection_ratio {
                            worker.slow_samples += 1;
                        } else {
                            worker.slow_samples = 0;
                        }
                        if worker.slow_samples >= adaptive.slow_connection_observations {
                            workers_to_close.insert(worker_id);
                            worker.slow_samples = 0;
                        }
                    } else {
                        worker.slow_samples = 0;
                    }
                }
            }

            for worker_id in workers_to_close {
                if let Some(worker) = workers.get_mut(worker_id).and_then(|opt| opt.as_mut()) {
                    if worker.status == WorkerStatus::Active {
                        if let Some(server_control) =
                            server_controls.get_mut(worker.server_index)
                        {
                            if worker.inflight_now == 0 {
                                start_worker_shutdown(worker_id, worker, server_control, &closed_tx);
                            } else {
                                worker.pending_close = true;
                                server_control.active_workers.remove(&worker_id);
                                worker.status = WorkerStatus::Closing;
                                if let Ok(mut stats) = worker.stats.lock() {
                                    stats.active = false;
                                }
                                remove_probe_worker(server_control, worker_id);
                            }
                        }
                    }
                }
            }

            for server_idx in servers_to_enable {
                let mut spawned = 0usize;
                let desired = server_controls[server_idx]
                    .min_connections
                    .min(server_controls[server_idx].idle_entries.len());
                while spawned < desired {
                    if spawn_worker_for_server(
                        server_idx,
                        &mut server_controls[server_idx],
                        entries,
                        server_configs,
                        group,
                        Arc::clone(&segments),
                        completion_tx.clone(),
                        average_segment_size,
                        adaptive,
                        &mut workers,
                        &stats_refs,
                    )
                    .await?
                    .is_some()
                    {
                        spawned += 1;
                    } else {
                        break;
                    }
                }
                if spawned == 0 && server_controls[server_idx].active_workers.is_empty() {
                    need_additional_capacity = true;
                }
            }

            if need_additional_capacity {
                let mut best_server: Option<usize> = None;
                let mut best_rate = f64::MIN;
                for (server_idx, server) in server_controls.iter().enumerate() {
                    if !server.active {
                        continue;
                    }
                    if server.idle_entries.is_empty() {
                        continue;
                    }
                    if !server.probe_workers.is_empty() {
                        continue;
                    }
                    let rate = server_aggregates[server_idx].total_ewma;
                    if rate > best_rate {
                        best_rate = rate;
                        best_server = Some(server_idx);
                    }
                }
                if let Some(server_idx) = best_server {
                    let baseline = server_aggregates[server_idx].total_ewma;
                    let batch_target = server_controls[server_idx]
                        .probe_batch
                        .max(1)
                        .min(server_controls[server_idx].idle_entries.len());
                    let mut new_workers = Vec::new();
                    for _ in 0..batch_target {
                        if let Some(worker_id) = spawn_worker_for_server(
                            server_idx,
                            &mut server_controls[server_idx],
                            entries,
                            server_configs,
                            group,
                            Arc::clone(&segments),
                            completion_tx.clone(),
                            average_segment_size,
                            adaptive,
                            &mut workers,
                            &stats_refs,
                        )
                        .await?
                        {
                            new_workers.push(worker_id);
                        } else {
                            break;
                        }
                    }
                    if !new_workers.is_empty() {
                        let server = &mut server_controls[server_idx];
                        reset_probe_state(server);
                        server.probe_baseline = baseline;
                        server.probe_started_at = Some(now);
                        for id in new_workers {
                            server.probe_workers.insert(id);
                        }
                        need_additional_capacity = false;
                    }
                }
            }

            last_controller_tick = now;
        }
    }

    let flush_now = Instant::now();
    for worker_opt in workers.iter_mut().filter_map(|opt| opt.as_mut()) {
        update_connection_rate(worker_opt, flush_now, true);
        update_connection_stats(worker_opt);
    }

    if let Some((shutdown_tx, handle)) = stats_task {
        let _ = shutdown_tx.send(());
        let _ = handle.await;
    }

    for worker_id in 0..workers.len() {
        if let Some(worker) = workers.get_mut(worker_id).and_then(|opt| opt.as_mut()) {
            if worker.status != WorkerStatus::Closed {
                if worker.inflight_now > 0 {
                    worker.pending_close = true;
                }
                if let Some(server_control) = server_controls.get_mut(worker.server_index) {
                    start_worker_shutdown(worker_id, worker, server_control, &closed_tx);
                }
            }
        }
    }

    drop(completion_tx);
    drop(closed_tx);

    while let Some(closed) = closed_rx.recv().await {
        if let Some(worker_opt) = workers.get_mut(closed.worker_id) {
            *worker_opt = None;
        }
        if let Some(server_control) = server_controls.get_mut(closed.server_index) {
            server_control.active_workers.remove(&closed.worker_id);
            server_control.idle_entries.push(closed.entry_index);
            remove_probe_worker(server_control, closed.worker_id);
        }
        match closed.result {
            Ok((stream, metrics)) => {
                accumulate_entry_metrics(&mut metrics_by_entry, closed.entry_index, metrics);
                if let Some(entry) = entries.get_mut(closed.entry_index) {
                    entry.stream = Some(stream);
                    entry.rtt = Some(closed.rtt);
                }
            }
            Err(err) => {
                eprintln!("worker {} encountered an error during shutdown: {err}", closed.worker_id);
                if let Some(entry) = entries.get_mut(closed.entry_index) {
                    entry.stream = None;
                }
            }
        }
    }

    let mut results = Vec::with_capacity(entries.len());
    for (idx, entry) in entries.iter_mut().enumerate() {
        if let Some(worker) = workers.iter_mut().filter_map(|opt| opt.as_mut()).find(|w| w.entry_index == idx) {
            if let Some(handle) = worker.handle.take() {
                if let Ok(Ok((stream, metrics))) = handle.await {
                    entry.stream = Some(stream);
                    entry.rtt = Some(worker.rtt);
                    accumulate_entry_metrics(&mut metrics_by_entry, idx, metrics);
                }
            }
        }
        let metric = metrics_by_entry.remove(&idx).unwrap_or_else(|| {
            let now = Instant::now();
            FetchMetrics {
                start: now,
                first_byte: now,
                body_time: None,
                end: now,
                total_size: 0,
            }
        });
        results.push((idx, metric));
    }

    Ok(results)
}

fn metrics_to_strings(metric: &FetchMetrics) -> (f64, f64, f64, f64) {
    let duration = metric.duration();
    let duration_secs = duration.as_secs_f64();
    let total_mb = metric.total_size as f64 / 1_000_000.0;
    let speed = if duration_secs > 0.0 {
        total_mb / duration_secs
    } else {
        f64::INFINITY
    };
    let duration_ms = duration_secs * 1000.0;
    let ttfb_ms = metric.ttfb().as_secs_f64() * 1000.0;
    let ttb_ms = metric
        .ttb()
        .map(|dur| dur.as_secs_f64() * 1000.0)
        .unwrap_or(f64::NAN);

    (speed, duration_ms, ttfb_ms, ttb_ms)
}

fn articles_to_segments(articles: &[String], default_size: usize) -> Result<Vec<SegmentInfo>> {
    let mut segments = Vec::with_capacity(articles.len());
    for article in articles {
        segments.push(SegmentInfo::from_article_id(article, default_size as u64)?);
    }
    Ok(segments)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    if args.nzb_path.is_none() && args.articles.is_empty() {
        bail!("Provide either --nzb-path or one or more ARTICLE arguments.");
    }

    let segments_vec = if let Some(path) = args.nzb_path.as_ref() {
        let mut segments = load_segments_from_nzb(path)?;
        if let Some(limit) = args.max_articles {
            segments.truncate(limit.min(segments.len()));
        }
        segments
    } else {
        let normalized_articles = normalize_article_ids(&args.articles)?;
        articles_to_segments(&normalized_articles, args.default_article_size)?
    };

    let segments: Arc<[SegmentInfo]> = Arc::from(segments_vec);
    let article_bytes: Arc<[Vec<u8>]> = Arc::from(
        segments
            .iter()
            .map(|segment| segment.article_id.clone())
            .collect::<Vec<_>>(),
    );

    let server_configs: Vec<ServerConfig> = if args.server_config.is_empty() {
        let mut missing = Vec::new();
        if args.server.is_none() {
            missing.push("--server");
        }
        if args.port.is_none() {
            missing.push("--port");
        }
        if args.username.is_none() {
            missing.push("--username");
        }
        if args.password.is_none() {
            missing.push("--password");
        }
        if !missing.is_empty() {
            bail!(
                "Either provide at least one --server-config or specify --server, --port, \
                 --username, and --password. Missing: {}",
                missing.join(", ")
            );
        }
        vec![ServerConfig {
            host: args.server.clone().expect("checked above"),
            port: args.port.expect("checked above"),
            username: args.username.clone().expect("checked above"),
            password: args.password.clone().expect("checked above"),
            connections: args.connections,
            initial_connections: None,
            initial_inflight: None,
        }]
    } else {
        args.server_config.clone()
    };

    let server_labels: Vec<String> = server_configs
        .iter()
        .map(|cfg| format!("{}:{}", cfg.host, cfg.port))
        .collect();

    let mut connection_entries: Vec<ConnectionEntry> = Vec::new();
    for (server_index, config) in server_configs.iter().enumerate() {
        for connection_id in 0..config.connections {
            connection_entries.push(ConnectionEntry {
                stream: None,
                label: format!("{}:{}#{}", config.host, config.port, connection_id + 1),
                server_index,
                config_index: server_index,
                rtt: None,
            });
        }
    }

    if connection_entries.is_empty() {
        bail!("No connections were established.");
    }

    let adaptive_base = AdaptiveConfig {
        global_queue_depth: 0,
        min_inflight: args.min_inflight.max(1),
        max_inflight: args.max_inflight.max(args.min_inflight),
        controller_interval: Duration::from_millis(args.controller_interval_ms),
        target_throughput_mb: args.target_throughput,
        stats_interval: args.stats_interval.map(Duration::from_secs_f64),
        max_queue_depth: args.max_queue_depth,
        min_server_connections: args.min_server_connections,
        slow_server_ratio: args.slow_server_ratio,
        slow_server_observations: args.slow_server_observations,
        server_cooldown: Duration::from_secs_f64(args.server_cooldown_seconds),
        slow_connection_ratio: args.slow_connection_ratio,
        slow_connection_observations: args.slow_connection_observations,
        connection_cooldown: Duration::from_secs_f64(args.connection_cooldown_seconds),
        scale_grace: Duration::from_millis(args.scale_grace_ms),
        cap_grow_utilization: args.cap_grow_utilization,
        cap_shrink_utilization: args.cap_shrink_utilization.min(args.cap_grow_utilization),
        cap_latency_ratio: args.cap_latency_ratio,
        cap_adjust_interval: Duration::from_millis(args.cap_adjust_interval_ms),
        probe_initial_batch: args.probe_initial_batch.max(1),
        probe_growth_factor: args.probe_growth_factor.max(1.0),
        probe_improvement_ratio: args.probe_improvement_ratio,
        probe_regression_ratio: args.probe_regression_ratio,
    };

    for &queue_depth in &args.queue_depths {
        let mut best_metrics: Option<FetchMetrics> = None;
        let mut best_duration: Option<Duration> = None;
        let mut best_per_server_metrics: Option<HashMap<String, FetchMetrics>> = None;
        let mut best_per_server_details: Option<HashMap<String, Vec<(String, FetchMetrics)>>> = None;
        let mut best_active_connections: usize = 0;

        for iteration in 0..args.iterations {
            let iteration_results = match args.connection_mode {
                ConnectionMode::Duplicate => {
                    run_duplicate_iteration(
                        connection_entries.as_mut_slice(),
                        server_configs.as_slice(),
                        &args.group,
                        Arc::clone(&article_bytes),
                        queue_depth,
                    )
                    .await
                    .with_context(|| format!("duplicate iteration failed at queue depth {}", queue_depth))?
                }
                ConnectionMode::Shared => {
                    let mut adaptive = adaptive_base.clone();
                    adaptive.global_queue_depth = queue_depth;
                    test_fetch_shared_pool(
                        connection_entries.as_mut_slice(),
                        server_configs.as_slice(),
                        &args.group,
                        Arc::clone(&segments),
                        &adaptive,
                        &server_labels,
                    )
                    .await
                    .with_context(|| format!("shared iteration failed at queue depth {}", queue_depth))?
                }
            };

            let metrics_only: Vec<FetchMetrics> =
                iteration_results.iter().map(|(_, metric)| *metric).collect();
            let active_connections: usize = iteration_results
                .iter()
                .filter(|(_, metric)| metric.total_size > 0)
                .count();
            if metrics_only.is_empty() {
                bail!("No metrics recorded for iteration at queue depth {queue_depth}.");
            }

            let aggregated = aggregate_metrics(&metrics_only)
                .with_context(|| format!("failed to aggregate metrics at queue depth {}", queue_depth))?;
            let duration = aggregated.duration();

            let mut current_per_server: Option<HashMap<String, FetchMetrics>> = None;
            let mut current_per_server_details: Option<HashMap<String, Vec<(String, FetchMetrics)>>> = None;
            if args.per_server_stats {
                let mut per_server_collector: HashMap<String, Vec<(String, FetchMetrics)>> = HashMap::new();
                for (index, metric) in &iteration_results {
                    if let Some(entry) = connection_entries.get(*index) {
                        let server_label = server_labels
                            .get(entry.server_index)
                            .cloned()
                            .unwrap_or_else(|| format!("server#{}", entry.server_index));
                        per_server_collector
                            .entry(server_label)
                            .or_default()
                            .push((entry.label.clone(), *metric));
                    }
                }

                let mut per_server_metrics = HashMap::new();
                for (label, list) in &per_server_collector {
                    let server_metrics: Vec<FetchMetrics> = list.iter().map(|(_, metric)| *metric).collect();
                    let aggregated =
                        aggregate_metrics(&server_metrics).with_context(|| {
                            format!("failed to aggregate metrics for server {label}")
                        })?;
                    per_server_metrics.insert(label.clone(), aggregated);
                }
                current_per_server = Some(per_server_metrics);
                current_per_server_details = Some(per_server_collector);
            }

            let is_better = match best_duration {
                None => true,
                Some(best) => duration < best,
            };

            if is_better {
                best_duration = Some(duration);
                best_metrics = Some(aggregated);
                best_active_connections = active_connections;
                if args.per_server_stats {
                    best_per_server_metrics = current_per_server;
                    best_per_server_details = current_per_server_details;
                }
            }

            if args.delay > 0.0 && iteration + 1 < args.iterations {
                sleep(Duration::from_secs_f64(args.delay)).await;
            }
        }

        let best_metrics =
            best_metrics.ok_or_else(|| anyhow!("No successful fetch recorded for queue depth {queue_depth}."))?;
        let (speed, duration_ms, ttfb_ms, ttb_ms) = metrics_to_strings(&best_metrics);
        let total_mb = best_metrics.total_size as f64 / 1_000_000.0;

        let total_connections: usize = best_active_connections.max(1);

        let mut label = format!("{:4}", queue_depth);
        if total_connections > 1 {
            label.push_str(&format!(" [{} {}]", total_connections, args.connection_mode));
        }
        println!(
            "{label}: Total {total_mb:.1}MB, Speed {speed:.0}MB/s, duration {duration_ms:.1}ms, ttfb {ttfb_ms:.1}ms, ttb {ttb_ms:.1}ms"
        );

        if args.per_server_stats {
            if let Some(per_server) = best_per_server_metrics.as_ref() {
                let mut server_labels_sorted: Vec<_> = per_server.keys().cloned().collect();
                server_labels_sorted.sort();
                for server_label in server_labels_sorted {
                    if let Some(metric) = per_server.get(&server_label) {
                        let (s_speed, s_duration_ms, s_ttfb_ms, s_ttb_ms) = metrics_to_strings(metric);
                        let total_mb = metric.total_size as f64 / 1_000_000.0;
                        println!(
                            "  {server_label}: Total {total_mb:.1}MB, Speed {s_speed:.0}MB/s, duration {s_duration_ms:.1}ms, ttfb {s_ttfb_ms:.1}ms, ttb {s_ttb_ms:.1}ms"
                        );
                        if let Some(details_map) = best_per_server_details.as_ref() {
                            if let Some(details) = details_map.get(&server_label) {
                                let mut sorted_details: Vec<_> = details.iter().collect();
                                sorted_details.sort_by_key(|(label, _)| connection_numeric_suffix(label));
                                for (conn_label, conn_metric) in sorted_details {
                                    if conn_metric.total_size == 0 {
                                        continue;
                                    }
                                    let (c_speed, c_duration_ms, c_ttfb_ms, c_ttb_ms) =
                                        metrics_to_strings(conn_metric);
                                    let conn_total_mb = conn_metric.total_size as f64 / 1_000_000.0;
                                    println!(
                                        "    {conn_label}: Total {conn_total_mb:.1}MB, Speed {c_speed:.0}MB/s, duration {c_duration_ms:.1}ms, ttfb {c_ttfb_ms:.1}ms, ttb {c_ttb_ms:.1}ms"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;

    #[test]
    fn normalize_article_ids_strips_brackets() -> Result<()> {
        let raw = vec!["<foo@example>".to_string(), " bar@example ".to_string()];
        let normalized = normalize_article_ids(&raw)?;
        assert_eq!(normalized, vec!["foo@example".to_string(), "bar@example".to_string()]);
        Ok(())
    }

    #[test]
    fn nzb_segment_parsing() -> Result<()> {
        let xml = r#"
        <nzb>
            <file>
                <segments>
                    <segment bytes="12345"> <123@example.com> </segment>
                    <segment bytes="67890"><456@example.com></segment>
                </segments>
            </file>
        </nzb>
        "#;
        let mut reader = Reader::from_str(xml);
        reader.trim_text(true);
        let mut buf = Vec::new();
        let mut segments = Vec::new();
        let mut current_segment: Option<NzbSegmentBuilder> = None;
        loop {
            match reader.read_event_into(&mut buf) {
                Ok(Event::Start(ref e)) => {
                    if e.name().as_ref() == b"segment" {
                        let mut builder = NzbSegmentBuilder { bytes: None, article_id: None };
                        for attr in e.attributes().flatten() {
                            if attr.key.as_ref() == b"bytes" {
                                let value = attr.unescape_value().unwrap();
                                builder.bytes = Some(value.parse::<u64>().unwrap());
                            }
                        }
                        current_segment = Some(builder);
                    }
                }
                Ok(Event::Text(t)) => {
                    if let Some(segment) = current_segment.as_mut() {
                        if segment.article_id.is_none() {
                            let value = t.unescape().unwrap();
                            let trimmed = value.trim();
                            if !trimmed.is_empty() {
                                segment.article_id = Some(trimmed.to_string());
                            }
                        }
                    }
                }
                Ok(Event::End(ref e)) => {
                    if e.name().as_ref() == b"segment" {
                        if let Some(builder) = current_segment.take() {
                            let article = builder.article_id.unwrap();
                            let seg = SegmentInfo::from_article_id(&article, builder.bytes.unwrap_or(0))?;
                            segments.push(seg);
                        }
                    }
                }
                Ok(Event::Eof) => break,
                _ => {}
            }
            buf.clear();
        }
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].size_bytes, 12345);
        assert_eq!(segments[1].size_bytes, 67890);
        Ok(())
    }
}

//! The real TCP reverse proxy: the `serve` mode. This module is the bridge
//! between the deterministic core and real sockets.
//!
//! The data path is thin and completely real. A client connection is accepted,
//! its request bytes are framed off the socket, and the deterministic core
//! selects an upstream through the pool strategy, health state, ejection state
//! and circuit state. The proxy then opens a TCP connection to the chosen
//! upstream, writes the client bytes verbatim, reads the upstream response
//! bytes, and relays them verbatim back to the client. Outcomes feed the
//! breaker, outlier ejection and EWMA latency machinery through the same
//! `record_failure` and `record_success_latency` calls the simulation uses.
//!
//! The clock bridge works like this. The core only ever reads time through the
//! injected [`Clock`](crate::clock::Clock) trait. In serve mode the binary
//! injects a `SystemClock`, so breaker cooldowns, ejection windows and health
//! cadence run on the wall clock. In tests the same engine runs on a
//! `ManualClock` that the test advances by hand, which keeps breaker and
//! ejection timing deterministic even though the sockets themselves are real.
//! Real request latency is measured with `std::time::Instant` inside the
//! [`TcpUpstream`] adapter and folded into the EWMA as actual milliseconds.
//!
//! One connection carries one request. The upstream response is buffered in
//! full before a single byte goes back to the client, which is what makes
//! failover possible whenever the upstream fails, no matter how far into the
//! exchange it failed. Nothing is written to the client until a complete
//! upstream response exists or every attempt is spent.
//!
//! Locking: the pool map and the retry budget sit behind mutexes. Selection,
//! `begin` and the outcome recording happen under the lock, the network
//! exchange happens outside it. That keeps `in_flight` true under concurrency,
//! which is what makes the least connections strategy spread and the half open
//! trial cap real.

use std::collections::HashMap;
use std::fmt;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use crate::breaker::BreakerConfig;
use crate::clock::{Clock, SystemClock};
use crate::ewma::EwmaConfig;
use crate::http::{parse_response_status, Request, Response};
use crate::pool::{Backend, HealthConfig, Pool, Strategy};
use crate::retry::{RetryBudget, RetryConfig};
use crate::router::{Route, Router};
use crate::upstream::{RawExchange, Upstream, UpstreamError};

/// Largest response the proxy will read from an upstream before giving up.
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Socket timeouts for the serve mode.
#[derive(Clone, Copy, Debug)]
pub struct TimeoutConfig {
    /// Upstream TCP connect timeout.
    pub connect_ms: u64,
    /// Upstream read and write timeout.
    pub io_ms: u64,
    /// Client per-read and per-write timeout.
    pub client_ms: u64,
    /// Whole-request deadline: the maximum wall time allowed to read a complete
    /// client request (head plus body). A per-read timeout alone does not bound
    /// a slowloris client that dribbles one byte inside every read window; this
    /// does. Measured on the injected clock so it is testable.
    pub request_ms: u64,
}

impl Default for TimeoutConfig {
    fn default() -> Self {
        Self {
            connect_ms: 2_000,
            io_ms: 5_000,
            client_ms: 10_000,
            request_ms: 30_000,
        }
    }
}

/// Request size limits. A request that exceeds them is answered with 400 and
/// the connection is closed, so a client cannot pin proxy memory.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub head_bytes: usize,
    pub body_bytes: usize,
    /// Maximum number of client connections handled concurrently. Beyond this
    /// the proxy applies backpressure instead of spawning an unbounded thread
    /// per connection; excess connections are rejected with 503.
    pub max_connections: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            head_bytes: 64 * 1024,
            body_bytes: 1024 * 1024,
            max_connections: 1024,
        }
    }
}

/// One upstream address in a pool config.
#[derive(Clone, Debug)]
pub struct UpstreamConfig {
    pub name: String,
    pub addr: SocketAddr,
    pub weight: u32,
}

/// One pool in the serve config.
#[derive(Clone, Debug)]
pub struct PoolConfig {
    pub name: String,
    pub strategy: Strategy,
    pub health: HealthConfig,
    pub breaker: BreakerConfig,
    /// When set, the EWMA latency outlier layer is enabled for this pool.
    pub ewma: Option<EwmaConfig>,
    pub upstreams: Vec<UpstreamConfig>,
}

/// The full serve config: pools, routes, retry policy, timeouts, limits.
#[derive(Clone, Debug)]
pub struct ServeConfig {
    pub pools: Vec<PoolConfig>,
    pub routes: Vec<Route>,
    pub retry: RetryConfig,
    pub timeouts: TimeoutConfig,
    pub limits: Limits,
    /// Header carrying the sticky session key, falling back to the Host header.
    pub sticky_header: String,
    /// Run the background active health thread. Serve mode sets true, tests
    /// that drive health checks by hand set false.
    pub health_thread: bool,
}

impl ServeConfig {
    /// Every route must name a configured pool and every pool must have at
    /// least one upstream.
    ///
    /// # Errors
    ///
    /// Returns a message describing the first inconsistency found.
    pub fn validate(&self) -> Result<(), String> {
        let names: Vec<&str> = self.pools.iter().map(|p| p.name.as_str()).collect();
        for pool in &self.pools {
            if pool.name.is_empty() {
                return Err("pool with empty name".to_string());
            }
            if pool.upstreams.is_empty() {
                return Err(format!("pool {} has no upstreams", pool.name));
            }
        }
        for route in &self.routes {
            if !names.contains(&route.service.as_str()) {
                return Err(format!("route {} targets unknown pool {}", route.path_prefix, route.service));
            }
        }
        Ok(())
    }
}

/// A config file parse failure, with the 1 based line number.
#[derive(Clone, Debug)]
pub struct ConfigError {
    pub line: usize,
    pub message: String,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "config line {}: {}", self.line, self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Parse the serve config from text. The format is line based, one command per
/// line, with `#` comments and blank lines ignored. See DESIGN.md for the full
/// grammar and an example.
///
/// # Errors
///
/// Returns a [`ConfigError`] with the offending line number on unknown
/// commands, unknown keys, bad values, duplicate pools, pools without
/// upstreams, and routes that name no configured pool.
pub fn parse_config(text: &str) -> Result<ServeConfig, ConfigError> {
    let mut pools: Vec<PoolConfig> = Vec::new();
    let mut routes: Vec<Route> = Vec::new();
    let mut retry = RetryConfig::default();
    let mut timeouts = TimeoutConfig::default();
    let mut limits = Limits::default();
    let mut sticky_header = "X-Session-Id".to_string();
    let mut current: Option<usize> = None;

    for (no, raw_line) in text.lines().enumerate() {
        let line_no = no + 1;
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let tokens: Vec<&str> = line.split_whitespace().collect();
        let err = |message: &str| ConfigError {
            line: line_no,
            message: message.to_string(),
        };
        match tokens[0] {
            "pool" => {
                if tokens.len() != 2 {
                    return Err(err("usage: pool <name>"));
                }
                if pools.iter().any(|p| p.name == tokens[1]) {
                    return Err(err(format!("duplicate pool {}", tokens[1]).as_str()));
                }
                pools.push(PoolConfig {
                    name: tokens[1].to_string(),
                    strategy: Strategy::RoundRobin,
                    health: HealthConfig::default(),
                    breaker: BreakerConfig::default(),
                    ewma: None,
                    upstreams: Vec::new(),
                });
                current = Some(pools.len() - 1);
            }
            "upstream" => {
                let Some(ci) = current else {
                    return Err(err("upstream outside a pool block"));
                };
                if tokens.len() != 3 && tokens.len() != 5 {
                    return Err(err("usage: upstream <name> <host:port> [weight <n>]"));
                }
                let addr: SocketAddr = tokens[2]
                    .parse()
                    .map_err(|_| err(format!("bad upstream address {}", tokens[2]).as_str()))?;
                let mut weight = 1;
                if tokens.len() == 5 {
                    if tokens[3] != "weight" {
                        return Err(err("usage: upstream <name> <host:port> [weight <n>]"));
                    }
                    weight = tokens[4]
                        .parse()
                        .map_err(|_| err(format!("bad weight {}", tokens[4]).as_str()))?;
                }
                pools[ci].upstreams.push(UpstreamConfig {
                    name: tokens[1].to_string(),
                    addr,
                    weight,
                });
            }
            "strategy" => {
                let Some(ci) = current else {
                    return Err(err("strategy outside a pool block"));
                };
                if tokens.len() != 2 {
                    return Err(err("usage: strategy <round-robin|weighted|least-conn|sticky>"));
                }
                pools[ci].strategy =
                    Strategy::parse(tokens[1]).ok_or_else(|| err(format!("unknown strategy {}", tokens[1]).as_str()))?;
            }
            "breaker" => {
                let Some(ci) = current else {
                    return Err(err("breaker outside a pool block"));
                };
                let kv = parse_pairs(&tokens[1..]).map_err(|k| err(format!("unknown breaker key {k}").as_str()))?;
                let b = &mut pools[ci].breaker;
                for (key, value) in &kv {
                    match key.as_str() {
                        "failures" => b.failure_threshold = u32_of(*value),
                        "success" => b.success_threshold = u32_of(*value),
                        "cooldown-ms" => b.cooldown_ms = *value,
                        "half-open" => b.half_open_max_calls = u32_of(*value),
                        _ => return Err(err(format!("unknown breaker key {key}").as_str())),
                    }
                }
            }
            "health" => {
                let Some(ci) = current else {
                    return Err(err("health outside a pool block"));
                };
                let kv = parse_pairs(&tokens[1..]).map_err(|k| err(format!("unknown health key {k}").as_str()))?;
                let h = &mut pools[ci].health;
                for (key, value) in &kv {
                    match key.as_str() {
                        "probe-interval-ms" => h.probe_interval_ms = *value,
                        "unhealthy" => h.unhealthy_probe_threshold = u32_of(*value),
                        "healthy" => h.healthy_probe_threshold = u32_of(*value),
                        "outlier" => h.outlier_consecutive_failures = u32_of(*value),
                        "ejection-ms" => h.ejection_base_ms = *value,
                        "start-healthy" => h.start_healthy = *value != 0,
                        _ => return Err(err(format!("unknown health key {key}").as_str())),
                    }
                }
            }
            "ewma" => {
                let Some(ci) = current else {
                    return Err(err("ewma outside a pool block"));
                };
                let kv = parse_pairs(&tokens[1..]).map_err(|k| err(format!("unknown ewma key {k}").as_str()))?;
                let mut cfg = EwmaConfig::default();
                for (key, value) in &kv {
                    match key.as_str() {
                        "alpha-milli" => cfg.alpha_milli = *value,
                        "factor-milli" => cfg.factor_milli = *value,
                        "window-ms" => cfg.window_ms = *value,
                        "min-samples" => cfg.min_samples = u32_of(*value),
                        "ejection-ms" => cfg.ejection_ms = *value,
                        "reinstate" => cfg.reinstate_percent = u32_of(*value),
                        "ramp-window-ms" => cfg.ramp_window_ms = *value,
                        _ => return Err(err(format!("unknown ewma key {key}").as_str())),
                    }
                }
                pools[ci].ewma = Some(cfg);
            }
            "retry" => {
                let kv = parse_pairs(&tokens[1..]).map_err(|k| err(format!("unknown retry key {k}").as_str()))?;
                for (key, value) in &kv {
                    match key.as_str() {
                        "max" => retry.max_retries_per_request = u32_of(*value),
                        "deposit-milli" => retry.deposit_milli = i64::try_from(*value).unwrap_or(i64::MAX),
                        "cost-milli" => retry.retry_cost_milli = i64::try_from(*value).unwrap_or(i64::MAX),
                        "max-milli" => retry.max_milli = i64::try_from(*value).unwrap_or(i64::MAX),
                        _ => return Err(err(format!("unknown retry key {key}").as_str())),
                    }
                }
            }
            "timeouts" => {
                let kv = parse_pairs(&tokens[1..]).map_err(|k| err(format!("unknown timeouts key {k}").as_str()))?;
                for (key, value) in &kv {
                    match key.as_str() {
                        "connect-ms" => timeouts.connect_ms = *value,
                        "io-ms" => timeouts.io_ms = *value,
                        "client-ms" => timeouts.client_ms = *value,
                        "request-ms" => timeouts.request_ms = *value,
                        _ => return Err(err(format!("unknown timeouts key {key}").as_str())),
                    }
                }
            }
            "limits" => {
                let kv = parse_pairs(&tokens[1..]).map_err(|k| err(format!("unknown limits key {k}").as_str()))?;
                for (key, value) in &kv {
                    match key.as_str() {
                        "head-bytes" => limits.head_bytes = usize::try_from(*value).unwrap_or(usize::MAX),
                        "body-bytes" => limits.body_bytes = usize::try_from(*value).unwrap_or(usize::MAX),
                        "max-connections" => limits.max_connections = usize::try_from(*value).unwrap_or(usize::MAX),
                        _ => return Err(err(format!("unknown limits key {key}").as_str())),
                    }
                }
            }
            "sticky-header" => {
                if tokens.len() != 2 {
                    return Err(err("usage: sticky-header <name>"));
                }
                sticky_header = tokens[1].to_string();
            }
            "route" => {
                if tokens.len() != 3 && tokens.len() != 5 {
                    return Err(err("usage: route <prefix> <pool> [host <h>]"));
                }
                let mut host: Option<&str> = None;
                if tokens.len() == 5 {
                    if tokens[3] != "host" {
                        return Err(err("usage: route <prefix> <pool> [host <h>]"));
                    }
                    host = Some(tokens[4]);
                }
                routes.push(Route::new(host, tokens[1], tokens[2]));
            }
            other => {
                return Err(err(format!("unknown command {other}").as_str()));
            }
        }
    }

    let config = ServeConfig {
        pools,
        routes,
        retry,
        timeouts,
        limits,
        sticky_header,
        health_thread: true,
    };
    config
        .validate()
        .map_err(|message| ConfigError { line: text.lines().count(), message })?;
    Ok(config)
}

/// `key value` pairs after a command keyword. Values are non negative integers.
fn parse_pairs(tokens: &[&str]) -> Result<Vec<(String, u64)>, String> {
    if !tokens.len().is_multiple_of(2) {
        return Err(tokens[0].to_string());
    }
    let mut out = Vec::with_capacity(tokens.len() / 2);
    for pair in tokens.chunks(2) {
        let value: u64 = pair[1].parse().map_err(|_| pair[0].to_string())?;
        out.push((pair[0].to_string(), value));
    }
    Ok(out)
}

/// Saturating u64 to u32 for config fields that are u32.
fn u32_of(value: u64) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

/// Read the config file at `path` and parse it.
///
/// # Errors
///
/// Returns IO errors from reading the file and [`ConfigError`] from parsing.
pub fn load_config(path: &str) -> Result<ServeConfig, LoadError> {
    let text = std::fs::read_to_string(path).map_err(LoadError::Io)?;
    parse_config(&text).map_err(LoadError::Config)
}

/// Config loading failure: file IO or parse error.
#[derive(Debug)]
pub enum LoadError {
    Io(std::io::Error),
    Config(ConfigError),
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LoadError::Io(e) => write!(f, "{e}"),
            LoadError::Config(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for LoadError {}

/// Map an IO error on an upstream socket to the core error vocabulary.
fn io_to_upstream_error(e: &std::io::Error) -> UpstreamError {
    if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) {
        UpstreamError::Timeout
    } else {
        UpstreamError::Connection
    }
}

/// A real upstream: a TCP address. `exchange` connects, writes the raw request
/// bytes verbatim, reads the response with content length or close framing, and
/// returns the raw bytes plus the parsed status. `send` rides the same path for
/// the structured API and for the active health probe.
pub struct TcpUpstream {
    name: String,
    addr: SocketAddr,
    connect_ms: u64,
    io_ms: u64,
}

impl TcpUpstream {
    pub fn new(name: impl Into<String>, addr: SocketAddr, connect_ms: u64, io_ms: u64) -> Self {
        Self {
            name: name.into(),
            addr,
            connect_ms,
            io_ms,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Upstream for TcpUpstream {
    fn send(&self, req: &Request) -> crate::upstream::UpstreamReply {
        let started = Instant::now();
        let latency = |ms: u64| {
            u64::try_from(started.elapsed().as_millis())
                .unwrap_or(u64::MAX)
                .max(ms)
        };
        match self.exchange(&req.serialize(), req) {
            Ok(rx) => crate::upstream::UpstreamReply {
                outcome: Ok(Response::new(rx.status)),
                latency_ms: latency(rx.latency_ms),
            },
            Err(e) => crate::upstream::UpstreamReply {
                outcome: Err(e),
                latency_ms: latency(0),
            },
        }
    }

    fn exchange(&self, raw: &[u8], _req: &Request) -> Result<RawExchange, UpstreamError> {
        let started = Instant::now();
        let mut stream = TcpStream::connect_timeout(&self.addr, Duration::from_millis(self.connect_ms))
            .map_err(|_| UpstreamError::Connection)?;
        let io = Duration::from_millis(self.io_ms);
        let _ = stream.set_read_timeout(Some(io));
        let _ = stream.set_write_timeout(Some(io));
        let _ = stream.set_nodelay(true);
        stream.write_all(raw).map_err(|e| io_to_upstream_error(&e))?;
        let raw_response = read_framed_response(&mut stream).map_err(|e| io_to_upstream_error(&e))?;
        let latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let status = parse_response_status(&raw_response).ok_or(UpstreamError::Connection)?;
        Ok(RawExchange {
            raw_response,
            status,
            latency_ms,
        })
    }
}

/// Read a full upstream response. Framing is content length when the response
/// head carries one, otherwise read until the upstream closes. Returns what was
/// read even on a short close, the caller decides whether that is usable.
fn read_framed_response(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut buf: Vec<u8> = Vec::with_capacity(1024);
    let mut chunk = [0u8; 8192];
    let mut head_end: Option<usize> = None;
    let mut content_length: Option<usize> = None;
    let mut scanned = 0usize;
    loop {
        if let (Some(he), Some(cl)) = (head_end, content_length) {
            if buf.len() >= he + 4 + cl {
                return Ok(buf);
            }
        }
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            return Ok(buf);
        }
        if buf.len().saturating_add(n) > MAX_RESPONSE_BYTES {
            return Err(std::io::Error::from(ErrorKind::InvalidData));
        }
        buf.extend_from_slice(&chunk[..n]);
        if head_end.is_none() {
            let from = scanned.saturating_sub(3);
            if let Some(pos) = find_subsequence(&buf[from..], b"\r\n\r\n") {
                let he = from + pos;
                head_end = Some(he);
                content_length = scan_response_content_length(&buf[..he]);
            } else {
                scanned = buf.len();
            }
        }
    }
}

/// The response content length, or None when the head has no usable one, which
/// means read to close.
fn scan_response_content_length(head: &[u8]) -> Option<usize> {
    let text = std::str::from_utf8(head).ok()?;
    for line in text.split('\n') {
        let line = line.trim_end_matches('\r').to_ascii_lowercase();
        if let Some(value) = line.strip_prefix("content-length:") {
            return value.trim().parse::<usize>().ok();
        }
    }
    None
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Connection and request counters. `open_client` and `open_upstream` are the
/// live connection gauges the FD safety assertions check.
#[derive(Default)]
pub struct ProxyCounters {
    pub accepted: AtomicU64,
    pub open_client: AtomicU64,
    pub open_upstream: AtomicU64,
    pub upstream_opens: AtomicU64,
    pub requests: AtomicU64,
    pub bad_requests: AtomicU64,
    pub retries: AtomicU64,
    pub errors_5xx: AtomicU64,
    /// Connections rejected because the concurrency cap was already reached.
    pub rejected_overload: AtomicU64,
}

/// A point in time copy of the counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CounterSnapshot {
    pub accepted: u64,
    pub open_client: u64,
    pub open_upstream: u64,
    pub upstream_opens: u64,
    pub requests: u64,
    pub bad_requests: u64,
    pub retries: u64,
    pub errors_5xx: u64,
    pub rejected_overload: u64,
}

impl ProxyCounters {
    pub fn snapshot(&self) -> CounterSnapshot {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        CounterSnapshot {
            accepted: g(&self.accepted),
            open_client: g(&self.open_client),
            open_upstream: g(&self.open_upstream),
            upstream_opens: g(&self.upstream_opens),
            requests: g(&self.requests),
            bad_requests: g(&self.bad_requests),
            retries: g(&self.retries),
            errors_5xx: g(&self.errors_5xx),
            rejected_overload: g(&self.rejected_overload),
        }
    }
}

/// A counting semaphore that bounds how many client connections are handled at
/// once. Backpressure: `try_acquire` hands out at most `cap` permits and returns
/// `None` once they are all out; the permit returns to the pool on drop, however
/// the worker exits. Std-only, no external runtime.
struct ConnLimiter {
    available: Mutex<usize>,
    #[cfg_attr(not(test), allow(dead_code))]
    cap: usize,
}

impl ConnLimiter {
    fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            available: Mutex::new(cap),
            cap: cap.max(1),
        })
    }

    fn try_acquire(self: &Arc<Self>) -> Option<ConnPermit> {
        let mut avail = self.available.lock().unwrap_or_else(PoisonError::into_inner);
        if *avail == 0 {
            return None;
        }
        *avail -= 1;
        Some(ConnPermit {
            limiter: Arc::clone(self),
        })
    }

    #[cfg(test)]
    fn in_use(&self) -> usize {
        let avail = *self.available.lock().unwrap_or_else(PoisonError::into_inner);
        self.cap - avail
    }
}

/// Holds one connection permit, returning it to the [`ConnLimiter`] on drop.
struct ConnPermit {
    limiter: Arc<ConnLimiter>,
}

impl Drop for ConnPermit {
    fn drop(&mut self) {
        let mut avail = self
            .limiter
            .available
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *avail += 1;
    }
}

/// Bumps an atomic on construction and decrements it on drop, however the
/// scope exits. This is the leak detector: the gauges must return to zero.
struct CountGuard<'a> {
    gauge: &'a AtomicU64,
}

impl<'a> CountGuard<'a> {
    fn new(gauge: &'a AtomicU64) -> Self {
        gauge.fetch_add(1, Ordering::Relaxed);
        Self { gauge }
    }
}

impl Drop for CountGuard<'_> {
    fn drop(&mut self) {
        self.gauge.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Why a client request could not be read.
#[derive(Debug)]
enum ClientReadError {
    /// The bytes do not frame as a request, or the client closed early.
    Malformed,
    /// The head or body exceeded the configured limits.
    TooLarge,
    /// The whole-request deadline elapsed before a complete request arrived.
    Timeout,
    /// The client vanished or a socket read errored.
    Io,
}

impl ClientReadError {
    /// Whether the client should still be told a status before the close.
    fn respond(&self) -> bool {
        matches!(self, Self::Malformed | Self::TooLarge | Self::Timeout)
    }

    /// The status line to send when `respond()` is true.
    fn status(&self) -> u16 {
        match self {
            Self::Timeout => 408,
            _ => 400,
        }
    }
}

/// How the body of a client request is delimited. Determined once from the head
/// so the front and back ends can never disagree on where the body ends, which
/// is the whole point of rejecting the ambiguous cases up front.
enum RequestFraming {
    Length(usize),
    Chunked,
}

/// Validate the request head and decide how its body is framed. This is the
/// anti request-smuggling gate: it rejects any head that two HTTP parsers could
/// read differently. Rejected: bare-LF line endings, obsolete line folding, a
/// space before a header colon, both Content-Length and Transfer-Encoding,
/// duplicate or non-numeric Content-Length, and a Transfer-Encoding that is not
/// a single `chunked`.
fn frame_request(head: &[u8]) -> Result<RequestFraming, ClientReadError> {
    // Every LF inside the head must be part of a CRLF. A bare LF is a classic
    // CL.TE / request-smuggling vector because some parsers treat it as a line
    // end and others do not.
    for i in 0..head.len() {
        if head[i] == b'\n' && (i == 0 || head[i - 1] != b'\r') {
            return Err(ClientReadError::Malformed);
        }
    }
    let text = std::str::from_utf8(head).map_err(|_| ClientReadError::Malformed)?;
    let mut lines = text.split("\r\n");
    // The request line must exist; its contents are validated by the real parser.
    if lines.next().is_none() {
        return Err(ClientReadError::Malformed);
    }
    let mut content_length: Option<usize> = None;
    let mut cl_headers = 0usize;
    let mut te_present = false;
    let mut te_chunked = false;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        // Leading whitespace is obsolete line folding (header continuation),
        // which parsers disagree on. Reject it.
        if line.starts_with(' ') || line.starts_with('\t') {
            return Err(ClientReadError::Malformed);
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err(ClientReadError::Malformed);
        };
        // A space before the colon ("Content-Length : 5") is ambiguous; reject.
        if name != name.trim_end() {
            return Err(ClientReadError::Malformed);
        }
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim();
        match name.as_str() {
            "content-length" => {
                cl_headers += 1;
                let n: usize = value.parse().map_err(|_| ClientReadError::Malformed)?;
                content_length = Some(n);
            }
            "transfer-encoding" => {
                te_present = true;
                let v = value.to_ascii_lowercase();
                // Only a single final `chunked` is supported. Anything else
                // (identity, gzip, "chunked, chunked", a list) is rejected so we
                // never forward a body whose length we cannot determine.
                te_chunked = v.trim() == "chunked";
            }
            _ => {}
        }
    }
    // CL + TE together is the canonical smuggling setup. Reject outright.
    if te_present && cl_headers > 0 {
        return Err(ClientReadError::Malformed);
    }
    if te_present {
        if !te_chunked {
            return Err(ClientReadError::Malformed);
        }
        return Ok(RequestFraming::Chunked);
    }
    // Duplicate Content-Length headers are a desync vector even when equal.
    if cl_headers > 1 {
        return Err(ClientReadError::Malformed);
    }
    Ok(RequestFraming::Length(content_length.unwrap_or(0)))
}

/// Find the end of the request head. Returns the head length (bytes before the
/// blank line), the body start offset, and whether the terminator was a proper
/// CRLFCRLF. A bare LFLF terminator is reported with `false` so the caller can
/// reject it rather than forward a head a backend might frame differently.
fn find_header_terminator(buf: &[u8]) -> Option<(usize, usize, bool)> {
    let crlf = find_subsequence(buf, b"\r\n\r\n");
    let lf = find_subsequence(buf, b"\n\n");
    match (crlf, lf) {
        (Some(c), Some(l)) if c <= l => Some((c, c + 4, true)),
        (Some(_), Some(l)) => Some((l, l + 2, false)),
        (Some(c), None) => Some((c, c + 4, true)),
        (None, Some(l)) => Some((l, l + 2, false)),
        (None, None) => None,
    }
}

/// Determine whether a complete chunked body is present starting at `start`.
/// Returns `Ok(Some(end))` with the index one past the terminating chunk when
/// the body is complete, `Ok(None)` when more bytes are needed, and an error on
/// a malformed chunk or when the body would exceed `max_body`.
fn chunked_body_end(buf: &[u8], start: usize, max_body: usize) -> Result<Option<usize>, ClientReadError> {
    let mut pos = start;
    loop {
        let line_end = match find_subsequence(&buf[pos..], b"\r\n") {
            Some(p) => pos + p,
            None => return Ok(None),
        };
        let size_line = &buf[pos..line_end];
        let hex = std::str::from_utf8(size_line)
            .map_err(|_| ClientReadError::Malformed)?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(hex, 16).map_err(|_| ClientReadError::Malformed)?;
        if pos.saturating_sub(start).saturating_add(size) > max_body {
            return Err(ClientReadError::TooLarge);
        }
        if size == 0 {
            // Last chunk. The body ends at the blank line after any trailers.
            return match find_subsequence(&buf[line_end..], b"\r\n\r\n") {
                Some(p) => Ok(Some(line_end + p + 4)),
                None => Ok(None),
            };
        }
        let data_start = line_end + 2;
        let next = data_start + size + 2;
        if buf.len() < next {
            return Ok(None);
        }
        if &buf[data_start + size..data_start + size + 2] != b"\r\n" {
            return Err(ClientReadError::Malformed);
        }
        pos = next;
    }
}

/// Read exactly one framed request off the client socket, no overshoot. The head
/// is read through the blank line, then the body is read per [`frame_request`]:
/// a Content-Length count of bytes, or a chunked body up to and including its
/// terminating chunk. Any bytes past the framed request (a pipelined next
/// request) are truncated away so they are never forwarded upstream, which is
/// what prevents a front/back parse disagreement. `deadline_ms` is an absolute
/// time on `clock`; once it passes the read fails with `Timeout`, bounding
/// slowloris clients that a per-read timeout alone would not. `Ok(None)` means
/// the client closed without sending anything.
fn read_client_request(
    stream: &mut impl Read,
    limits: &Limits,
    clock: &dyn Clock,
    deadline_ms: u64,
) -> Result<Option<Vec<u8>>, ClientReadError> {
    let mut buf: Vec<u8> = Vec::with_capacity(1024);
    let mut chunk = [0u8; 4096];
    let mut framing: Option<(usize, RequestFraming)> = None;
    loop {
        if let Some((body_start, fr)) = &framing {
            match fr {
                RequestFraming::Length(len) => {
                    let end = body_start + len;
                    if buf.len() >= end {
                        buf.truncate(end);
                        return Ok(Some(buf));
                    }
                }
                RequestFraming::Chunked => {
                    if let Some(end) = chunked_body_end(&buf, *body_start, limits.body_bytes)? {
                        buf.truncate(end);
                        return Ok(Some(buf));
                    }
                }
            }
        }
        if clock.now_millis() >= deadline_ms {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(ClientReadError::Timeout)
            };
        }
        let n = match stream.read(&mut chunk) {
            Ok(n) => n,
            // A socket error after some bytes already arrived is a truncated
            // request and earns a 400; an error before any bytes is just a dead
            // connection and stays silent.
            Err(_) => {
                return if buf.is_empty() {
                    Err(ClientReadError::Io)
                } else {
                    Err(ClientReadError::Malformed)
                };
            }
        };
        if n == 0 {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(ClientReadError::Malformed)
            };
        }
        if framing.is_none() && buf.len().saturating_add(n) > limits.head_bytes {
            return Err(ClientReadError::TooLarge);
        }
        buf.extend_from_slice(&chunk[..n]);
        if clock.now_millis() >= deadline_ms {
            return Err(ClientReadError::Timeout);
        }
        if framing.is_none() {
            if let Some((head_len, body_start, was_crlf)) = find_header_terminator(&buf) {
                if !was_crlf {
                    return Err(ClientReadError::Malformed);
                }
                let fr = frame_request(&buf[..head_len])?;
                if let RequestFraming::Length(len) = &fr {
                    if *len > limits.body_bytes {
                        return Err(ClientReadError::TooLarge);
                    }
                }
                framing = Some((body_start, fr));
            }
        }
    }
}

/// A shared engine reference while an attempt is in flight. Dropping it calls
/// `Pool::end` for the attempt, so `in_flight` is true for exactly the duration
/// of the network exchange even if the attempt panics.
struct AttemptGuard<'e> {
    engine: &'e ServeEngine,
    service: &'e str,
    idx: usize,
}

impl Drop for AttemptGuard<'_> {
    fn drop(&mut self) {
        self.engine.with_pool(self.service, |pool| pool.end(self.idx));
    }
}

/// The shared serve engine. Everything mutable sits behind a mutex or an
/// atomic, one worker thread runs per accepted client connection, and the
/// network exchange happens with no lock held.
pub struct ServeEngine {
    clock: Arc<dyn Clock + Send + Sync>,
    router: Router,
    pools: Mutex<HashMap<String, Pool>>,
    budget: Mutex<RetryBudget>,
    sticky_header: String,
    timeouts: TimeoutConfig,
    limits: Limits,
    counters: ProxyCounters,
    /// Bounds concurrent client connections so accept cannot spawn an unbounded
    /// number of worker threads.
    conns: Arc<ConnLimiter>,
    /// Smallest probe interval across pools, the cadence of the health thread.
    probe_interval_ms: u64,
    last_health_run_ms: AtomicU64,
}

impl ServeEngine {
    fn lock_pools(&self) -> MutexGuard<'_, HashMap<String, Pool>> {
        self.pools.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_budget(&self) -> MutexGuard<'_, RetryBudget> {
        self.budget.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Run `f` with mutable access to a pool by name. Tests use this to advance
    /// health checks by hand and to read breaker and ejection state.
    pub fn with_pool<R>(&self, name: &str, f: impl FnOnce(&mut Pool) -> R) -> Option<R> {
        let mut pools = self.lock_pools();
        pools.get_mut(name).map(f)
    }

    pub fn pool_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.lock_pools().keys().cloned().collect();
        names.sort();
        names
    }

    pub fn counters(&self) -> &ProxyCounters {
        &self.counters
    }

    pub fn clock(&self) -> &Arc<dyn Clock + Send + Sync> {
        &self.clock
    }

    fn sticky_key(&self, req: &Request) -> Option<String> {
        req.header(&self.sticky_header)
            .map(std::string::ToString::to_string)
            .or_else(|| req.host().map(std::string::ToString::to_string))
    }

    /// Handle one client connection: read, route, select, exchange, record,
    /// retry, relay. Exactly one of: a verbatim upstream response, a verbatim
    /// last upstream 5xx, a synthesized gateway error, or a silent close.
    /// Tell a client we are over capacity and close. Kept deliberately cheap: a
    /// short write timeout so a non-reading client cannot pin the accept loop's
    /// helper thread, no request read, no upstream work.
    fn reject_overloaded(&self, mut client: TcpStream) {
        let _client_guard = CountGuard::new(&self.counters.open_client);
        let client_io = Duration::from_millis(self.timeouts.client_ms);
        let _ = client.set_write_timeout(Some(client_io));
        let _ = client.write_all(&error_response(503, "over capacity"));
    }

    fn handle_client(&self, mut client: TcpStream) {
        let _client_guard = CountGuard::new(&self.counters.open_client);
        let client_io = Duration::from_millis(self.timeouts.client_ms);
        let _ = client.set_read_timeout(Some(client_io));
        let _ = client.set_write_timeout(Some(client_io));
        let _ = client.set_nodelay(true);

        let deadline = self.clock.now_millis().saturating_add(self.timeouts.request_ms);
        let raw = match read_client_request(&mut client, &self.limits, self.clock.as_ref(), deadline) {
            Ok(Some(raw)) => raw,
            Ok(None) => return,
            Err(e) => {
                self.counters.bad_requests.fetch_add(1, Ordering::Relaxed);
                if e.respond() {
                    let _ = client.write_all(&error_response(e.status(), "malformed request"));
                }
                return;
            }
        };

        let text = String::from_utf8_lossy(&raw).into_owned();
        let req = match Request::parse(&text) {
            Ok(req) => req,
            Err(_) => {
                self.counters.bad_requests.fetch_add(1, Ordering::Relaxed);
                let _ = client.write_all(&error_response(400, "malformed request"));
                return;
            }
        };
        let Some(service) = self.router.route(&req).map(str::to_string) else {
            let _ = client.write_all(&error_response(404, "no route"));
            return;
        };
        // Count only once the request resolves to a service: an unroutable 404
        // was never a served request.
        self.counters.requests.fetch_add(1, Ordering::Relaxed);
        let key = self.sticky_key(&req);
        let max_retries = {
            let mut budget = self.lock_budget();
            budget.on_request();
            budget.max_retries_per_request()
        };

        let mut tried: Vec<usize> = Vec::new();
        let mut attempt_no: u32 = 0;
        let mut last_error: Option<UpstreamError> = None;
        let mut last_raw: Option<Vec<u8>> = None;

        loop {
            // Select and begin under the lock, so in_flight is visible to
            // concurrent selectors during the exchange.
            let now = self.clock.now_millis();
            let selected = {
                let mut pools = self.lock_pools();
                let Some(pool) = pools.get_mut(&service) else {
                    let _ = client.write_all(&error_response(404, "unknown pool"));
                    return;
                };
                pool.poll(now);
                pool.select(now, key.as_deref(), &tried)
            };
            let Some(idx) = selected else {
                let status = if attempt_no == 0 { 503 } else { 502 };
                let detail = match &last_error {
                    Some(e) => format!("no upstream available: {e}"),
                    None => "no healthy upstream".to_string(),
                };
                self.counters.errors_5xx.fetch_add(1, Ordering::Relaxed);
                let _ = client.write_all(&error_response(status, &detail));
                return;
            };

            let upstream = {
                let mut pools = self.lock_pools();
                let Some(pool) = pools.get_mut(&service) else {
                    let _ = client.write_all(&error_response(404, "unknown pool"));
                    return;
                };
                pool.begin(idx);
                pool.upstream_handle(idx)
            };
            let _in_flight = AttemptGuard {
                engine: self,
                service: &service,
                idx,
            };

            // The exchange runs with no lock held.
            let _upstream_guard = CountGuard::new(&self.counters.open_upstream);
            self.counters.upstream_opens.fetch_add(1, Ordering::Relaxed);
            let result = upstream.exchange(&raw, &req);
            drop(_upstream_guard);

            // Record the outcome into breaker, outlier and EWMA machinery.
            let now = self.clock.now_millis();
            let failed = match &result {
                Ok(rx) => rx.status >= 500,
                Err(_) => true,
            };
            self.with_pool(&service, |pool| {
                if failed {
                    pool.record_failure(idx, now);
                } else if let Ok(rx) = &result {
                    pool.record_success_latency(idx, now, rx.latency_ms);
                }
            });

            match result {
                Ok(rx) if rx.status < 500 => {
                    let _ = client.write_all(&rx.raw_response);
                    return;
                }
                Ok(rx) => {
                    last_raw = Some(rx.raw_response);
                    last_error = Some(UpstreamError::ServerError(rx.status));
                }
                Err(e) => {
                    last_error = Some(e);
                }
            }

            tried.push(idx);
            attempt_no += 1;
            let may_retry =
                attempt_no <= max_retries && req.method.is_idempotent() && self.lock_budget().try_retry();
            if !may_retry {
                self.counters.errors_5xx.fetch_add(1, Ordering::Relaxed);
                if let Some(raw_response) = last_raw {
                    // Relay the last real upstream 5xx verbatim.
                    let _ = client.write_all(&raw_response);
                } else {
                    let status = match last_error {
                        Some(UpstreamError::Timeout) => 504,
                        Some(UpstreamError::ServerError(s)) => s.max(502),
                        _ => 502,
                    };
                    let detail = match &last_error {
                        Some(e) => format!("all attempts failed: {e}"),
                        None => "all attempts failed".to_string(),
                    };
                    let _ = client.write_all(&error_response(status, &detail));
                }
                return;
            }
            self.counters.retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Drive one active health round on the clock if the cadence elapsed.
    fn maybe_run_health_checks(&self) {
        let now = self.clock.now_millis();
        let last = self.last_health_run_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < self.probe_interval_ms {
            return;
        }
        self.last_health_run_ms.store(now, Ordering::Relaxed);
        let mut pools = self.lock_pools();
        for pool in pools.values_mut() {
            pool.run_health_checks(now);
        }
    }
}

/// A bound, ready to run reverse proxy.
pub struct ServeProxy {
    engine: Arc<ServeEngine>,
    listener: TcpListener,
    health_thread: bool,
}

impl ServeProxy {
    /// Bind the listener and build the engine from the config. Upstreams are
    /// [`TcpUpstream`] adapters, so the core selection and state machinery
    /// drives real sockets.
    ///
    /// # Errors
    ///
    /// Returns IO errors from binding.
    pub fn bind(
        config: ServeConfig,
        bind_addr: &str,
        clock: Arc<dyn Clock + Send + Sync>,
    ) -> std::io::Result<ServeProxy> {
        let listener = TcpListener::bind(bind_addr)?;
        Ok(Self::with_listener(config, listener, clock))
    }

    /// Build the proxy on an already bound listener. Tests bind on port zero
    /// and read the address back.
    pub fn with_listener(
        config: ServeConfig,
        listener: TcpListener,
        clock: Arc<dyn Clock + Send + Sync>,
    ) -> ServeProxy {
        let mut pools = HashMap::new();
        let mut probe_interval_ms = u64::MAX;
        for pool_cfg in &config.pools {
            let mut pool = Pool::new(pool_cfg.name.clone(), pool_cfg.strategy, pool_cfg.health);
            if let Some(ewma) = pool_cfg.ewma {
                pool.enable_ewma(ewma);
            }
            for up in &pool_cfg.upstreams {
                let adapter = TcpUpstream::new(up.name.clone(), up.addr, config.timeouts.connect_ms, config.timeouts.io_ms);
                pool.add_backend(Backend::new(
                    up.name.clone(),
                    up.weight,
                    adapter,
                    &pool_cfg.health,
                    pool_cfg.breaker,
                ));
            }
            probe_interval_ms = probe_interval_ms.min(pool_cfg.health.probe_interval_ms.max(1));
            pools.insert(pool_cfg.name.clone(), pool);
        }
        let mut router = Router::new();
        for route in &config.routes {
            router.add(route.clone());
        }
        let probe_interval_ms = if config.pools.is_empty() {
            1_000
        } else {
            probe_interval_ms
        };
        let last_health_run_ms = clock.now_millis();
        let engine = Arc::new(ServeEngine {
            clock,
            router,
            pools: Mutex::new(pools),
            budget: Mutex::new(RetryBudget::new(config.retry)),
            sticky_header: config.sticky_header,
            timeouts: config.timeouts,
            conns: ConnLimiter::new(config.limits.max_connections),
            limits: config.limits,
            counters: ProxyCounters::default(),
            probe_interval_ms,
            last_health_run_ms: AtomicU64::new(last_health_run_ms),
        });
        ServeProxy {
            engine,
            listener,
            health_thread: config.health_thread,
        }
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn engine(&self) -> Arc<ServeEngine> {
        Arc::clone(&self.engine)
    }

    /// The accept loop. One worker thread per connection. Blocks forever in
    /// normal operation.
    ///
    /// # Errors
    ///
    /// Returns when the listener itself fails.
    pub fn run(&self) -> std::io::Result<()> {
        if self.health_thread {
            let engine = Arc::clone(&self.engine);
            let wake = engine.probe_interval_ms.clamp(10, 250);
            thread::spawn(move || loop {
                thread::sleep(Duration::from_millis(wake));
                engine.maybe_run_health_checks();
            });
        }
        for stream in self.listener.incoming() {
            match stream {
                Ok(client) => {
                    self.engine.counters.accepted.fetch_add(1, Ordering::Relaxed);
                    match self.engine.conns.try_acquire() {
                        Some(permit) => {
                            let engine = Arc::clone(&self.engine);
                            thread::spawn(move || {
                                let _permit = permit;
                                engine.handle_client(client);
                            });
                        }
                        None => {
                            self.engine
                                .counters
                                .rejected_overload
                                .fetch_add(1, Ordering::Relaxed);
                            let engine = Arc::clone(&self.engine);
                            thread::spawn(move || engine.reject_overloaded(client));
                        }
                    }
                }
                Err(e) => {
                    eprintln!("echofront serve: accept error: {e}");
                    thread::sleep(Duration::from_millis(10));
                }
            }
        }
        Ok(())
    }
}

/// Build the synthesized gateway error response bytes.
fn error_response(status: u16, detail: &str) -> Vec<u8> {
    Response::new(status)
        .with_header("Connection", "close")
        .with_header("Content-Type", "text/plain")
        .with_body(format!("echofront: {} ({detail})\n", Response::new(status).reason))
        .serialize()
}

/// Serve mode entry point for the CLI. Loads the config, binds, and runs until
/// killed. Returns a process exit code.
pub fn serve_main(config_path: &str, bind_addr: &str) -> i32 {
    let config = match load_config(config_path) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("echofront serve: {config_path}: {e}");
            return 2;
        }
    };
    let pool_names: Vec<String> = config.pools.iter().map(|p| p.name.clone()).collect();
    let clock: Arc<dyn Clock + Send + Sync> = Arc::new(SystemClock);
    let proxy = match ServeProxy::bind(config, bind_addr, clock) {
        Ok(proxy) => proxy,
        Err(e) => {
            eprintln!("echofront serve: cannot bind {bind_addr}: {e}");
            return 2;
        }
    };
    let addr = proxy
        .local_addr()
        .map_or_else(|_| bind_addr.to_string(), |a| a.to_string());
    println!("echofront serve: listening on {addr}, pools: {}", pool_names.join(", "));
    let _ = std::io::Write::flush(&mut std::io::stdout());
    if let Err(e) = proxy.run() {
        eprintln!("echofront serve: {e}");
        return 1;
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::ManualClock;
    use std::io::Cursor;

    fn limits() -> Limits {
        Limits {
            head_bytes: 1024,
            body_bytes: 4096,
            max_connections: 1024,
        }
    }

    /// Read a request with no deadline pressure (clock at 0, deadline at the
    /// max), so framing behavior can be tested independently of the timeout.
    fn read_req(stream: &mut impl Read) -> Result<Option<Vec<u8>>, ClientReadError> {
        read_client_request(stream, &limits(), &ManualClock::new(0), u64::MAX)
    }

    #[test]
    fn read_request_frames_head_and_body() {
        let raw = b"POST /s HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhello";
        let mut cursor = Cursor::new(raw.as_slice());
        let out = read_req(&mut cursor).unwrap().unwrap();
        assert_eq!(out, raw.to_vec());
    }

    #[test]
    fn read_request_without_body_completes_at_head() {
        let raw = b"GET / HTTP/1.1\r\nHost: h\r\n\r\n";
        let mut cursor = Cursor::new(raw.as_slice());
        let out = read_req(&mut cursor).unwrap().unwrap();
        assert_eq!(out, raw.to_vec());
    }

    #[test]
    fn read_request_byte_by_byte_still_frames() {
        struct OneByte<'a>(&'a [u8]);
        impl Read for OneByte<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.0.is_empty() || buf.is_empty() {
                    return Ok(0);
                }
                buf[0] = self.0[0];
                self.0 = &self.0[1..];
                Ok(1)
            }
        }
        let raw = b"GET /x HTTP/1.1\r\nHost: h\r\nContent-Length: 3\r\n\r\nabc";
        let mut reader = OneByte(raw);
        let out = read_req(&mut reader).unwrap().unwrap();
        assert_eq!(out, raw.to_vec());
    }

    #[test]
    fn read_request_rejects_malformed_and_oversize() {
        let mut cursor = Cursor::new(b"GET / HTTP/1.1\r\nContent-Length: 10\r\n\r\nshort".as_slice());
        assert!(matches!(
            read_req(&mut cursor),
            Err(ClientReadError::Malformed)
        ));
        let big = vec![b'a'; 2000];
        let mut cursor = Cursor::new(big);
        assert!(matches!(
            read_req(&mut cursor),
            Err(ClientReadError::TooLarge)
        ));
        let mut cursor = Cursor::new(b"GET / HTTP/1.1\r\nContent-Length: bogus\r\n\r\n".as_slice());
        assert!(matches!(
            read_req(&mut cursor),
            Err(ClientReadError::Malformed)
        ));
        let mut cursor = Cursor::new(b"".as_slice());
        assert_eq!(read_req(&mut cursor).unwrap(), None);
    }

    #[test]
    fn read_request_rejects_cl_te_smuggling() {
        // Both Content-Length and Transfer-Encoding: the canonical CL.TE desync.
        let raw =
            b"POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 6\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
        let mut c = Cursor::new(raw.as_slice());
        assert!(matches!(read_req(&mut c), Err(ClientReadError::Malformed)));
    }

    #[test]
    fn read_request_rejects_duplicate_content_length() {
        let raw = b"POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\nhello";
        let mut c = Cursor::new(raw.as_slice());
        assert!(matches!(read_req(&mut c), Err(ClientReadError::Malformed)));
    }

    #[test]
    fn read_request_rejects_bare_lf_in_head() {
        // The request line ends in a bare LF; some parsers accept it, so reject.
        let raw = b"POST / HTTP/1.1\nContent-Length: 0\r\n\r\n";
        let mut c = Cursor::new(raw.as_slice());
        assert!(matches!(read_req(&mut c), Err(ClientReadError::Malformed)));
    }

    #[test]
    fn read_request_rejects_space_before_colon() {
        let raw = b"POST / HTTP/1.1\r\nContent-Length : 0\r\n\r\n";
        let mut c = Cursor::new(raw.as_slice());
        assert!(matches!(read_req(&mut c), Err(ClientReadError::Malformed)));
    }

    #[test]
    fn read_request_rejects_non_chunked_transfer_encoding() {
        let raw = b"POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: gzip\r\n\r\n";
        let mut c = Cursor::new(raw.as_slice());
        assert!(matches!(read_req(&mut c), Err(ClientReadError::Malformed)));
    }

    #[test]
    fn read_request_frames_chunked_body_exactly() {
        let raw =
            b"POST /s HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n";
        let mut cursor = Cursor::new(raw.as_slice());
        let out = read_req(&mut cursor).unwrap().unwrap();
        assert_eq!(out, raw.to_vec());
    }

    #[test]
    fn read_request_truncates_length_overshoot() {
        // A pipelined second request after the body must not be forwarded.
        let raw = b"POST /s HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhelloGET /next HTTP/1.1\r\n\r\n";
        let want = b"POST /s HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhello";
        let mut cursor = Cursor::new(raw.as_slice());
        let out = read_req(&mut cursor).unwrap().unwrap();
        assert_eq!(out, want.to_vec());
    }

    #[test]
    fn read_request_truncates_chunked_overshoot() {
        let raw = b"POST /s HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\nGET /next HTTP/1.1\r\n\r\n";
        let want =
            b"POST /s HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n";
        let mut cursor = Cursor::new(raw.as_slice());
        let out = read_req(&mut cursor).unwrap().unwrap();
        assert_eq!(out, want.to_vec());
    }

    #[test]
    fn read_request_whole_request_deadline_fires() {
        // A client that dribbles bytes, advancing the clock each read, is cut
        // off by the whole-request deadline even though no single read stalls.
        struct SlowDrip<'a> {
            data: &'a [u8],
            clock: &'a ManualClock,
            step: u64,
        }
        impl Read for SlowDrip<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.clock.advance(self.step);
                if self.data.is_empty() || buf.is_empty() {
                    return Ok(0);
                }
                buf[0] = self.data[0];
                self.data = &self.data[1..];
                Ok(1)
            }
        }
        let clock = ManualClock::new(0);
        let raw = b"GET / HTTP/1.1\r\nHost: h\r\n\r\n";
        let mut reader = SlowDrip {
            data: raw,
            clock: &clock,
            step: 10,
        };
        let out = read_client_request(&mut reader, &limits(), &clock, 25);
        assert!(matches!(out, Err(ClientReadError::Timeout)));
    }

    #[test]
    fn conn_limiter_bounds_rejects_and_releases() {
        let lim = ConnLimiter::new(2);
        let p1 = lim.try_acquire().expect("first permit");
        let _p2 = lim.try_acquire().expect("second permit");
        assert_eq!(lim.in_use(), 2);
        // At the cap: the next acquire is rejected (backpressure).
        assert!(lim.try_acquire().is_none());
        drop(p1);
        assert_eq!(lim.in_use(), 1);
        // A freed permit can be re-acquired.
        let _p3 = lim.try_acquire().expect("reacquire after release");
        assert_eq!(lim.in_use(), 2);
    }

    const CONF: &str = "
# example
pool web
  strategy weighted
  upstream a 127.0.0.1:9001 weight 3
  upstream b 127.0.0.1:9002
  breaker failures 4 success 1 cooldown-ms 250 half-open 1
  health probe-interval-ms 200 unhealthy 2 healthy 2 outlier 7 ejection-ms 400
  ewma alpha-milli 250 factor-milli 2000 window-ms 200 min-samples 4 ejection-ms 500 reinstate 25 ramp-window-ms 400
pool api
  strategy sticky
  upstream c 127.0.0.1:9003
retry max 2 deposit-milli 200 cost-milli 1000 max-milli 3000
route / web
route /api api host api.example.com
timeouts connect-ms 500 io-ms 700 client-ms 1500
sticky-header X-Sid
";

    #[test]
    fn parse_config_reads_full_example() {
        let cfg = parse_config(CONF).unwrap();
        assert_eq!(cfg.pools.len(), 2);
        let web = &cfg.pools[0];
        assert_eq!(web.name, "web");
        assert_eq!(web.strategy, Strategy::Weighted);
        assert_eq!(web.upstreams.len(), 2);
        assert_eq!(web.upstreams[0].weight, 3);
        assert_eq!(web.upstreams[1].weight, 1);
        assert_eq!(web.breaker.failure_threshold, 4);
        assert_eq!(web.breaker.cooldown_ms, 250);
        assert_eq!(web.health.outlier_consecutive_failures, 7);
        let ewma = web.ewma.unwrap();
        assert_eq!(ewma.factor_milli, 2000);
        assert_eq!(ewma.min_samples, 4);
        assert_eq!(cfg.pools[1].strategy, Strategy::ConsistentHash);
        assert_eq!(cfg.retry.max_retries_per_request, 2);
        assert_eq!(cfg.retry.max_milli, 3000);
        assert_eq!(cfg.routes.len(), 2);
        assert_eq!(cfg.routes[1].host.as_deref(), Some("api.example.com"));
        assert_eq!(cfg.timeouts.connect_ms, 500);
        assert_eq!(cfg.sticky_header, "X-Sid");
        assert!(cfg.health_thread);
    }

    #[test]
    fn parse_config_rejects_bad_input() {
        let missing_upstream = "pool p\n";
        assert!(parse_config(missing_upstream).is_err());
        let bad_strategy = "pool p\n  strategy nope\n  upstream a 127.0.0.1:1\n";
        let e = parse_config(bad_strategy).unwrap_err();
        assert_eq!(e.line, 2);
        let bad_route = "pool p\n  upstream a 127.0.0.1:1\nroute / nowhere\n";
        assert!(parse_config(bad_route).is_err());
        let bad_addr = "pool p\n  upstream a not-an-addr\n";
        assert!(parse_config(bad_addr).is_err());
        let unknown = "frobnicate 1\n";
        let e = parse_config(unknown).unwrap_err();
        assert_eq!(e.line, 1);
        let duplicate = "pool p\n  upstream a 127.0.0.1:1\npool p\n  upstream b 127.0.0.1:2\n";
        assert!(parse_config(duplicate).is_err());
    }

    /// A minimal test upstream listener. Replies to every request with a fixed
    /// status line and body, and records what it received.
    struct TinyUpstream {
        addr: SocketAddr,
        received: Arc<Mutex<Vec<u8>>>,
    }

    impl TinyUpstream {
        fn spawn(status: u16, body: &str) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let received: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
            let rec = Arc::clone(&received);
            let body = body.to_string();
            thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { continue };
                    let rec = Arc::clone(&rec);
                    let body = body.clone();
                    thread::spawn(move || {
                        let mut buf = [0u8; 4096];
                        let mut got: Vec<u8> = Vec::new();
                        // Read until the head terminator, then content length.
                        loop {
                            let Ok(n) = stream.read(&mut buf) else { return };
                            if n == 0 {
                                break;
                            }
                            got.extend_from_slice(&buf[..n]);
                            if let Some(pos) = find_subsequence(&got, b"\r\n\r\n") {
                                let head = &got[..pos];
                                let cl = scan_response_content_length(head).unwrap_or(0);
                                if got.len() >= pos + 4 + cl {
                                    break;
                                }
                            }
                        }
                        *rec.lock().unwrap() = got;
                        let response = format!(
                            "HTTP/1.1 {status} OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(response.as_bytes());
                    });
                }
            });
            Self { addr, received }
        }
    }

    #[test]
    fn tcp_upstream_round_trips_real_bytes() {
        let up = TinyUpstream::spawn(200, "hi from upstream");
        let adapter = TcpUpstream::new("a", up.addr, 500, 500);
        let req = Request::get("/thing?x=1")
            .with_header("Host", "test")
            .with_header("X-Probe", "yes")
            .with_body(b"payload".to_vec());
        let raw_req = req.serialize();
        let rx = adapter.exchange(&raw_req, &req).unwrap();
        assert_eq!(rx.status, 200);
        assert!(rx.raw_response.starts_with(b"HTTP/1.1 200 OK\r\n"));
        assert!(rx.raw_response.ends_with(b"hi from upstream"));
        let sent = up.received.lock().unwrap().clone();
        assert_eq!(sent, raw_req, "upstream must receive the exact request bytes");
        let reply = adapter.send(&req);
        assert_eq!(reply.outcome.unwrap().status, 200);
        assert!(reply.latency_ms <= 1000);
    }

    #[test]
    fn tcp_upstream_maps_transport_failures() {
        // A port with no listener: connect is refused.
        let dead = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = dead.local_addr().unwrap();
        drop(dead);
        let adapter = TcpUpstream::new("dead", addr, 200, 200);
        let req = Request::get("/");
        let err = adapter.exchange(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n", &req).unwrap_err();
        assert_eq!(err, UpstreamError::Connection);

        // A listener that accepts and never answers: read timeout.
        let silent = TcpListener::bind("127.0.0.1:0").unwrap();
        let silent_addr = silent.local_addr().unwrap();
        thread::spawn(move || {
            let mut held: Vec<TcpStream> = Vec::new();
            for s in silent.incoming().flatten() {
                // Hold every accepted connection open, answering nothing.
                held.push(s);
            }
        });
        let adapter = TcpUpstream::new("silent", silent_addr, 200, 100);
        let err = adapter.exchange(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n", &req).unwrap_err();
        assert_eq!(err, UpstreamError::Timeout);
    }

    #[test]
    fn error_response_carries_status_and_reason() {
        let raw = error_response(503, "no healthy upstream");
        let text = String::from_utf8(raw).unwrap();
        assert!(text.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
        assert!(text.contains("no healthy upstream"));
    }
}

//! The proxy gate: end to end tests over real localhost sockets. Test upstreams
//! are real TCP listeners that can be made to fail, hang, close early, refuse
//! connections, or answer slowly on demand. The proxy under test is the real
//! `serve` engine. The deterministic core drives selection, breakers, ejection
//! and retries, and the clock bridge keeps every timing decision on an injected
//! manual clock that each test advances by hand.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use echofront::breaker::BreakerConfig;
use echofront::clock::{Clock, ManualClock};
use echofront::ewma::EwmaConfig;
use echofront::http::parse_response_status;
use echofront::pool::{HealthConfig, Pool, Strategy};
use echofront::retry::RetryConfig;
use echofront::router::Route;
use echofront::serve::{
    Limits, PoolConfig, ServeConfig, ServeEngine, TimeoutConfig, UpstreamConfig,
};

// Modes for the fake upstream behavior.
const MODE_NORMAL: u8 = 0;
const MODE_500: u8 = 1;
const MODE_CLOSE_EARLY: u8 = 2;
const MODE_HANG: u8 = 3;

/// A real local TCP listener standing in for an upstream service. Behavior is
/// switchable at runtime: normal echo, 503, close mid response, or hang past
/// the proxy IO timeout. The listener can be taken down to produce real
/// connection refusals and brought back on the same address for recovery.
struct FakeUpstream {
    name: String,
    addr: SocketAddr,
    mode: AtomicU8,
    delay_ms: AtomicU64,
    requests: AtomicU64,
    last_request: Mutex<Vec<u8>>,
    listener: Mutex<Option<TcpListener>>,
    running: AtomicBool,
}

impl FakeUpstream {
    fn start(name: &str) -> Arc<FakeUpstream> {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind upstream");
        let addr = listener.local_addr().expect("local addr");
        let up = Arc::new(FakeUpstream {
            name: name.to_string(),
            addr,
            mode: AtomicU8::new(MODE_NORMAL),
            delay_ms: AtomicU64::new(0),
            requests: AtomicU64::new(0),
            last_request: Mutex::new(Vec::new()),
            listener: Mutex::new(Some(listener)),
            running: AtomicBool::new(false),
        });
        up.spawn_accept_loop();
        up
    }

    fn spawn_accept_loop(self: &Arc<Self>) {
        let this = Arc::clone(self);
        self.running.store(true, Ordering::SeqCst);
        thread::spawn(move || {
            let listener = this
                .listener
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|l| l.try_clone().ok());
            if let Some(l) = listener {
                loop {
                    if this.listener.lock().unwrap().is_none() {
                        break;
                    }
                    match l.accept() {
                        Ok((stream, _)) => {
                            if this.listener.lock().unwrap().is_none() {
                                // The takedown probe connection, not a request.
                                drop(stream);
                                break;
                            }
                            this.requests.fetch_add(1, Ordering::Relaxed);
                            let this2 = Arc::clone(&this);
                            thread::spawn(move || this2.handle_connection(stream));
                        }
                        Err(_) => break,
                    }
                }
            }
            this.running.store(false, Ordering::SeqCst);
        });
    }

    /// Stop listening. New connects are refused for real.
    fn down(&self) {
        *self.listener.lock().unwrap() = None;
        // Unblock the pending accept so the thread can exit and close the fd.
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        let deadline = Instant::now() + Duration::from_secs(2);
        while self.running.load(Ordering::SeqCst) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Rebind the same address and accept again.
    fn up(self: &Arc<Self>) {
        let listener = TcpListener::bind(self.addr).expect("rebind upstream");
        *self.listener.lock().unwrap() = Some(listener);
        self.spawn_accept_loop();
    }

    fn requests(&self) -> u64 {
        self.requests.load(Ordering::Relaxed)
    }

    fn last_request(&self) -> Vec<u8> {
        self.last_request.lock().unwrap().clone()
    }

    fn handle_connection(&self, mut stream: TcpStream) {
        let _ = stream.set_read_timeout(Some(Duration::from_millis(2000)));
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 4096];
        let complete = loop {
            match stream.read(&mut chunk) {
                Ok(0) => return,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = find(&buf, b"\r\n\r\n") {
                        let cl = content_length(&buf[..pos]).unwrap_or(0);
                        if buf.len() >= pos + 4 + cl {
                            break pos;
                        }
                    }
                }
                Err(_) => return,
            }
        };
        let _ = complete;
        *self.last_request.lock().unwrap() = buf.clone();
        let delay = self.delay_ms.load(Ordering::Relaxed);
        if delay > 0 {
            thread::sleep(Duration::from_millis(delay));
        }
        match self.mode.load(Ordering::Relaxed) {
            MODE_NORMAL => {
                let n = self.requests.load(Ordering::Relaxed);
                let body = format!("hello from {} #{}", self.name, n);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes());
            }
            MODE_500 => {
                let body = "upstream exploded";
                let response = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes());
            }
            MODE_CLOSE_EARLY => {
                // A truncated status line parses as neither success nor a real
                // response, so the proxy must treat the exchange as failed.
                let _ = stream.write_all(b"HTTP/1.1 20");
            }
            MODE_HANG => {
                // Answer nothing. The proxy IO timeout fires first.
                thread::sleep(Duration::from_millis(1500));
            }
            _ => {}
        }
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn content_length(head: &[u8]) -> Option<usize> {
    let text = std::str::from_utf8(head).ok()?;
    for line in text.split('\n') {
        let line = line.trim_end_matches('\r').to_ascii_lowercase();
        if let Some(value) = line.strip_prefix("content-length:") {
            return value.trim().parse::<usize>().ok();
        }
    }
    Some(0)
}

// --- config and proxy helpers ---

fn timeouts() -> TimeoutConfig {
    TimeoutConfig {
        connect_ms: 500,
        io_ms: 400,
        client_ms: 2000,
        request_ms: 5000,
    }
}

fn limits() -> Limits {
    Limits {
        head_bytes: 64 * 1024,
        body_bytes: 1024 * 1024,
        max_connections: 1024,
    }
}

fn breaker(failures: u32) -> BreakerConfig {
    BreakerConfig {
        failure_threshold: failures,
        success_threshold: 2,
        cooldown_ms: 300,
        half_open_max_calls: 1,
    }
}

fn health() -> HealthConfig {
    HealthConfig {
        probe_interval_ms: 100,
        unhealthy_probe_threshold: 2,
        healthy_probe_threshold: 2,
        outlier_consecutive_failures: 100,
        ejection_base_ms: 60_000,
        start_healthy: true,
    }
}

fn retry_cfg(max: u32, deposit_milli: i64, cost_milli: i64, max_milli: i64) -> RetryConfig {
    RetryConfig {
        max_retries_per_request: max,
        deposit_milli,
        retry_cost_milli: cost_milli,
        max_milli,
    }
}

fn pool_cfg(
    name: &str,
    strategy: Strategy,
    upstreams: &[(&str, &SocketAddr, u32)],
    breaker_cfg: BreakerConfig,
    ewma: Option<EwmaConfig>,
) -> PoolConfig {
    PoolConfig {
        name: name.to_string(),
        strategy,
        health: health(),
        breaker: breaker_cfg,
        ewma,
        upstreams: upstreams
            .iter()
            .map(|(n, addr, w)| UpstreamConfig {
                name: (*n).to_string(),
                addr: **addr,
                weight: *w,
            })
            .collect(),
    }
}

fn serve_config(pools: Vec<PoolConfig>, routes: &[(&str, &str)]) -> ServeConfig {
    ServeConfig {
        pools,
        routes: routes
            .iter()
            .map(|(prefix, service)| Route::new(None, *prefix, *service))
            .collect(),
        retry: retry_cfg(2, 200, 1000, 10_000),
        timeouts: timeouts(),
        limits: limits(),
        sticky_header: "X-Session-Id".to_string(),
        health_thread: false,
    }
}

fn spawn_proxy(config: ServeConfig) -> (SocketAddr, Arc<ManualClock>, Arc<ServeEngine>) {
    let clock = Arc::new(ManualClock::new(0));
    let dyn_clock: Arc<dyn Clock + Send + Sync> = clock.clone();
    let proxy = echofront::serve::ServeProxy::bind(config, "127.0.0.1:0", dyn_clock)
        .expect("bind proxy");
    let addr = proxy.local_addr().expect("proxy addr");
    let engine = proxy.engine();
    thread::spawn(move || {
        let _ = proxy.run();
    });
    (addr, clock, engine)
}

// --- client helpers ---

/// Send raw request bytes on a fresh connection and read the full raw response
/// until the proxy closes.
fn send_raw(proxy: SocketAddr, raw: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(proxy).expect("connect proxy");
    let _ = stream.set_read_timeout(Some(Duration::from_millis(3000)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(3000)));
    stream.write_all(raw).expect("write request");
    let mut buf = Vec::new();
    let _ = stream.read_to_end(&mut buf);
    buf
}

fn get_request(host: &str, path: &str, headers: &[(&str, &str)]) -> Vec<u8> {
    let mut raw = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\n");
    for (name, value) in headers {
        raw.push_str(&format!("{name}: {value}\r\n"));
    }
    raw.push_str("\r\n");
    raw.into_bytes()
}

fn status_of(response: &[u8]) -> u16 {
    parse_response_status(response).unwrap_or_else(|| panic!("no status in {response:?}"))
}

fn body_of(response: &[u8]) -> String {
    let text = String::from_utf8_lossy(response);
    match text.find("\r\n\r\n") {
        Some(pos) => text[pos + 4..].to_string(),
        None => String::new(),
    }
}

/// Wait until the live connection gauges drain to zero. This is the leak check.
fn wait_connections_closed(engine: &ServeEngine) -> bool {
    for _ in 0..300 {
        let snap = engine.counters().snapshot();
        if snap.open_client == 0 && snap.open_upstream == 0 {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    false
}

fn stress_ops() -> usize {
    std::env::var("ECHOFRONT_PROXY_OPS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(2000)
        .clamp(1, 50_000)
}

// --- the gate ---

#[test]
fn gate_p1_requests_reach_the_chosen_upstream_and_bytes_flow_verbatim() {
    let a = FakeUpstream::start("a");
    let b = FakeUpstream::start("b");
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::RoundRobin,
            &[("a", &a.addr, 1), ("b", &b.addr, 1)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    let (proxy, _clock, engine) = spawn_proxy(config);

    let raw_request =
        b"POST /echo HTTP/1.1\r\nHost: test.local\r\nX-Marker: marker-42\r\nContent-Length: 8\r\n\r\nping-123";
    let response = send_raw(proxy, raw_request);

    assert_eq!(status_of(&response), 200);
    // The response bytes are exactly what the upstream wrote, relayed verbatim.
    let expected = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 15\r\n\r\nhello from a #1";
    assert_eq!(response, expected.to_vec());
    // The upstream received the exact bytes the client sent.
    assert_eq!(a.last_request(), raw_request.to_vec());
    // Round robin deterministically picked the first healthy upstream.
    assert_eq!(a.requests(), 1);
    assert_eq!(b.requests(), 0);

    let response = send_raw(proxy, raw_request);
    assert_eq!(status_of(&response), 200);
    assert!(body_of(&response).starts_with("hello from b #1"));
    assert_eq!(a.requests(), 1);
    assert_eq!(b.requests(), 1);

    assert!(wait_connections_closed(&engine), "connections must close");
    let snap = engine.counters().snapshot();
    assert_eq!(snap.requests, 2);
    assert_eq!(snap.bad_requests, 0);
    assert_eq!(snap.errors_5xx, 0);
    assert_eq!(snap.open_client, 0);
    assert_eq!(snap.open_upstream, 0);
}

#[test]
fn gate_p2_spreads_per_strategy_round_robin_weighted_sticky() {
    // Round robin: exact halves.
    let a = FakeUpstream::start("a");
    let b = FakeUpstream::start("b");
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::RoundRobin,
            &[("a", &a.addr, 1), ("b", &b.addr, 1)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    let (proxy, _clock, engine) = spawn_proxy(config);
    let raw = get_request("h", "/", &[]);
    for _ in 0..30 {
        let response = send_raw(proxy, &raw);
        assert_eq!(status_of(&response), 200);
    }
    assert_eq!(a.requests(), 15);
    assert_eq!(b.requests(), 15);
    assert!(wait_connections_closed(&engine));
    drop(engine);

    // Weighted 1:3, exact smooth WRR cycle.
    let c = FakeUpstream::start("c");
    let d = FakeUpstream::start("d");
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::Weighted,
            &[("c", &c.addr, 1), ("d", &d.addr, 3)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    let (proxy, _clock, engine) = spawn_proxy(config);
    for _ in 0..40 {
        let response = send_raw(proxy, &raw);
        assert_eq!(status_of(&response), 200);
    }
    assert_eq!(c.requests(), 10);
    assert_eq!(d.requests(), 30);
    assert!(wait_connections_closed(&engine));
    drop(engine);

    // Sticky: a session stays pinned, distinct sessions spread.
    let e = FakeUpstream::start("e");
    let f = FakeUpstream::start("f");
    let g = FakeUpstream::start("g");
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::ConsistentHash,
            &[("e", &e.addr, 1), ("f", &f.addr, 1), ("g", &g.addr, 1)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    let (proxy, _clock, engine) = spawn_proxy(config);
    let mut landing: Vec<String> = Vec::new();
    for session in ["s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8"] {
        let raw = get_request("h", "/", &[("X-Session-Id", session)]);
        let mut first_upstream = String::new();
        for _ in 0..10 {
            let response = send_raw(proxy, &raw);
            assert_eq!(status_of(&response), 200);
            let body = body_of(&response);
            let node = body
                .strip_prefix("hello from ")
                .and_then(|rest| rest.split(' ').next())
                .unwrap_or("")
                .to_string();
            if first_upstream.is_empty() {
                first_upstream = node.clone();
            }
            assert_eq!(node, first_upstream, "session {session} must stay pinned");
        }
        landing.push(first_upstream);
    }
    let distinct: std::collections::HashSet<&String> = landing.iter().collect();
    assert!(distinct.len() >= 2, "sessions must spread, got {landing:?}");
    assert!(wait_connections_closed(&engine));
}

#[test]
fn gate_p3_least_conn_spreads_under_real_concurrency() {
    let slow = FakeUpstream::start("slow");
    let fast = FakeUpstream::start("fast");
    slow.delay_ms.store(150, Ordering::Relaxed);
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::LeastConnections,
            &[("slow", &slow.addr, 1), ("fast", &fast.addr, 1)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    let (proxy, _clock, engine) = spawn_proxy(config);
    let raw = get_request("h", "/", &[]);

    // Two concurrent in flight requests. While the first holds the slow node,
    // the least connections strategy must send the second to the fast one.
    let raw2 = raw.clone();
    let t1 = thread::spawn(move || send_raw(proxy, &raw2));
    let t2 = thread::spawn(move || send_raw(proxy, &raw));
    let r1 = t1.join().unwrap();
    let r2 = t2.join().unwrap();
    assert_eq!(status_of(&r1), 200);
    assert_eq!(status_of(&r2), 200);
    assert_eq!(slow.requests(), 1, "one request to the slow node");
    assert_eq!(fast.requests(), 1, "the concurrent request avoided the busy node");
    assert!(wait_connections_closed(&engine));
}

#[test]
fn gate_p4_breaker_trips_exactly_per_config_then_half_open_recovers() {
    let a = FakeUpstream::start("a");
    let config = serve_config(
        vec![pool_cfg("web", Strategy::RoundRobin, &[("a", &a.addr, 1)], breaker(2), None)],
        &[("/", "web")],
    );
    // No retries so each request is exactly one attempt.
    let mut config_retry = config.clone();
    config_retry.retry = retry_cfg(0, 0, 1000, 1000);
    let (proxy, clock, engine) = spawn_proxy(config_retry);
    let raw = get_request("h", "/", &[]);

    // Two real connection refusals trip the breaker exactly at the threshold.
    a.down();
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 502, "first refusal is a 502");
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 502, "second refusal is a 502");
    assert_eq!(
        engine.with_pool("web", |p| p.backend(0).breaker_state()),
        Some(echofront::breaker::BreakerState::Open),
        "breaker must be open after exactly 2 failures"
    );

    // While open, with the clock frozen, no attempt reaches the upstream.
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 503, "open breaker is a 503");
    assert_eq!(a.requests(), 0);

    // The upstream comes back. After the cooldown the half open probe passes
    // and two successes close the breaker.
    a.up();
    clock.advance(400);
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 200, "half open probe succeeds");
    let state = engine.with_pool("web", |p| p.backend(0).breaker_state());
    assert_eq!(state, Some(echofront::breaker::BreakerState::HalfOpen));
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 200);
    let state = engine.with_pool("web", |p| p.backend(0).breaker_state());
    assert_eq!(state, Some(echofront::breaker::BreakerState::Closed));
    assert_eq!(a.requests(), 2, "exactly the two recovered requests arrived");

    // A failure during half open re trips the breaker immediately.
    a.down();
    clock.advance(400);
    let _ = send_raw(proxy, &raw); // half open trial fails, breaker re opens
    clock.advance(400);
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 503, "re tripped breaker admits nothing");
    let state = engine.with_pool("web", |p| p.backend(0).breaker_state());
    assert_eq!(state, Some(echofront::breaker::BreakerState::Open));
    assert!(wait_connections_closed(&engine));
}

#[test]
fn gate_p5_retry_fails_over_then_respects_the_budget() {
    let dead = FakeUpstream::start("dead");
    let live = FakeUpstream::start("live");
    dead.down();
    let mut config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::RoundRobin,
            &[("dead", &dead.addr, 1), ("live", &live.addr, 1)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    // One token in the bucket, none deposited: exactly one retry is affordable.
    config.retry = retry_cfg(3, 0, 1000, 1000);
    let (proxy, _clock, engine) = spawn_proxy(config);
    let raw = get_request("h", "/", &[]);

    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 200, "retry must fail over to the live node");
    assert!(body_of(&response).starts_with("hello from live"));
    assert_eq!(live.requests(), 1);
    assert_eq!(engine.counters().snapshot().retries, 1);

    // Budget drained: the next failing request must not retry at all, even
    // though a healthy upstream exists.
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 502, "no retry token, no failover");
    assert_eq!(live.requests(), 1, "the budget must cap the retry");
    assert!(wait_connections_closed(&engine));
}

#[test]
fn gate_p6_hanging_upstream_times_out_and_fails_over() {
    let hang = FakeUpstream::start("hang");
    let live = FakeUpstream::start("live");
    hang.mode.store(MODE_HANG, Ordering::Relaxed);
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::RoundRobin,
            &[("hang", &hang.addr, 1), ("live", &live.addr, 1)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    let (proxy, _clock, engine) = spawn_proxy(config);
    let raw = get_request("h", "/", &[]);
    let started = Instant::now();
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 200);
    assert!(body_of(&response).starts_with("hello from live"));
    assert_eq!(hang.requests(), 1, "the hung attempt reached the bad node");
    assert_eq!(live.requests(), 1);
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(400), "must wait for the IO timeout");
    assert!(elapsed < Duration::from_millis(2000), "must not wait for the hang to end");
    assert!(wait_connections_closed(&engine));
}

#[test]
fn gate_p7_upstream_closing_early_is_a_failure_not_a_success() {
    let flaky = FakeUpstream::start("flaky");
    flaky.mode.store(MODE_CLOSE_EARLY, Ordering::Relaxed);
    let mut config = serve_config(
        vec![pool_cfg("web", Strategy::RoundRobin, &[("flaky", &flaky.addr, 1)], breaker(100), None)],
        &[("/", "web")],
    );
    config.retry = retry_cfg(0, 0, 1000, 1000);
    let (proxy, _clock, engine) = spawn_proxy(config);
    let raw = get_request("h", "/", &[]);
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 502, "truncated response must fail the attempt");
    assert_eq!(flaky.requests(), 1);
    assert!(wait_connections_closed(&engine));
}

#[test]
fn gate_p8_ewma_ejects_the_real_slow_node_and_reinstates_gradually() {
    let fast1 = FakeUpstream::start("fast1");
    let fast2 = FakeUpstream::start("fast2");
    let slow = FakeUpstream::start("slow");
    slow.delay_ms.store(25, Ordering::Relaxed);
    let ewma = EwmaConfig {
        alpha_milli: 250,
        factor_milli: 2000,
        window_ms: 200,
        min_samples: 4,
        ejection_ms: 500,
        reinstate_percent: 25,
        ramp_window_ms: 400,
    };
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::Weighted,
            &[("fast1", &fast1.addr, 1), ("fast2", &fast2.addr, 1), ("slow", &slow.addr, 1)],
            breaker(100),
            Some(ewma),
        )],
        &[("/", "web")],
    );
    let mut config = config.clone();
    config.retry = retry_cfg(0, 0, 1000, 1000);
    let (proxy, clock, engine) = spawn_proxy(config);
    let raw = get_request("h", "/", &[]);

    let mut sent = 0;
    // Warm every node past min samples with real latencies.
    for _ in 0..18 {
        let response = send_raw(proxy, &raw);
        assert_eq!(status_of(&response), 200);
        clock.advance(10);
        sent += 1;
    }
    let (slow_samples, slow_ewma) = engine.with_pool("web", |p| {
        let b = p.backends().iter().find(|b| b.name == "slow").unwrap();
        (b.ewma_samples(), b.ewma_milli())
    })
    .unwrap();
    assert!(slow_samples >= 5, "slow node must have samples, got {slow_samples}");
    assert!(slow_ewma.unwrap_or(0) > 15_000, "real latency must show in the EWMA");

    // Feed the sustained window, then push the clock past it. The slow node is
    // ejected as a latency outlier exactly once.
    for _ in 0..12 {
        let _ = send_raw(proxy, &raw);
        clock.advance(10);
        sent += 1;
    }
    clock.advance(300);
    let _ = send_raw(proxy, &raw);
    sent += 1;
    let (ejected, ejections) = engine.with_pool("web", |p| {
        let b = p.backends().iter().find(|b| b.name == "slow").unwrap();
        (b.is_ejected(clock.now_millis()), b.ewma_ejections())
    })
    .unwrap();
    assert!(ejected, "slow node must be ejected after the sustained window");
    assert_eq!(ejections, 1);

    // While ejected it receives no traffic at all.
    let slow_before = slow.requests();
    for _ in 0..9 {
        let response = send_raw(proxy, &raw);
        assert_eq!(status_of(&response), 200);
        clock.advance(5);
        sent += 1;
    }
    assert_eq!(slow.requests(), slow_before, "ejected node gets no traffic");

    // Cooldown passes: reinstated at partial weight, then the ramp doubles
    // while it stays clean. It is fast again, so it ramps back to full.
    clock.advance(600);
    for _ in 0..40 {
        let response = send_raw(proxy, &raw);
        assert_eq!(status_of(&response), 200);
        clock.advance(4);
        sent += 1;
    }
    let ramp = engine.with_pool("web", |p| {
        let b = p.backends().iter().find(|b| b.name == "slow").unwrap();
        (b.ramp_percent(), b.ewma_ejections(), b.is_ejected(clock.now_millis()))
    })
    .unwrap();
    assert_eq!(ramp.0, 100, "clean node must ramp back to full weight");
    assert_eq!(ramp.1, 1, "no re ejection while it answers fast again");
    assert!(!ramp.2);
    assert!(slow.requests() > slow_before, "reinstated node receives traffic again");
    let _ = sent;
    assert!(wait_connections_closed(&engine));
}

#[test]
fn gate_p9_active_health_checks_flip_and_recover_per_config() {
    let a = FakeUpstream::start("a");
    let b = FakeUpstream::start("b");
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::RoundRobin,
            &[("a", &a.addr, 1), ("b", &b.addr, 1)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    let (proxy, clock, engine) = spawn_proxy(config);
    let raw = get_request("h", "/", &[]);
    let now = clock.now_millis();
    engine.with_pool("web", |p| p.run_health_checks(now)).unwrap();
    assert!(engine.with_pool("web", |p| p.backend(0).is_healthy()).unwrap());

    // Two failed probes at the configured interval mark the node unhealthy.
    a.down();
    engine.with_pool("web", |p| p.run_health_checks(now)).unwrap();
    clock.advance(100);
    let now = clock.now_millis();
    engine.with_pool("web", |p| p.run_health_checks(now)).unwrap();
    assert!(!engine.with_pool("web", |p| p.backend(0).is_healthy()).unwrap());

    // Traffic goes to the healthy node only.
    for _ in 0..6 {
        let response = send_raw(proxy, &raw);
        assert_eq!(status_of(&response), 200);
        assert!(body_of(&response).starts_with("hello from b"));
    }

    // The node comes back: two good probes restore it and traffic returns.
    a.up();
    clock.advance(100);
    let now = clock.now_millis();
    engine.with_pool("web", |p| p.run_health_checks(now)).unwrap();
    clock.advance(100);
    let now = clock.now_millis();
    engine.with_pool("web", |p| p.run_health_checks(now)).unwrap();
    assert!(engine.with_pool("web", |p| p.backend(0).is_healthy()).unwrap());
    let response = send_raw(proxy, &raw);
    assert_eq!(status_of(&response), 200);
    assert!(body_of(&response).starts_with("hello from a") || body_of(&response).starts_with("hello from b"));
    assert!(wait_connections_closed(&engine));
}

#[test]
fn gate_p10_malformed_and_unroutable_clients_close_cleanly() {
    let a = FakeUpstream::start("a");
    let mut config = serve_config(
        vec![pool_cfg("web", Strategy::RoundRobin, &[("a", &a.addr, 1)], breaker(100), None)],
        &[("/svc", "web")],
    );
    config.limits = Limits {
        head_bytes: 1024,
        body_bytes: 4096,
        max_connections: 1024,
    };
    let (proxy, _clock, engine) = spawn_proxy(config);

    // Unroutable path.
    let response = send_raw(proxy, &get_request("h", "/other", &[]));
    assert_eq!(status_of(&response), 404);

    // Garbage that parses as a request line but not HTTP.
    let response = send_raw(proxy, b"GARBAGE\r\n\r\n");
    assert_eq!(status_of(&response), 400);

    // Head that never terminates until the size limit.
    let big = vec![b'x'; 4096];
    let response = send_raw(proxy, &big);
    assert_eq!(status_of(&response), 400);

    // A content length that promises more than arrives.
    let response = send_raw(proxy, b"GET /svc HTTP/1.1\r\nHost: h\r\nContent-Length: 10\r\n\r\nshort");
    assert_eq!(status_of(&response), 400);

    // Connect and close without sending anything: no response, no leak.
    let stream = TcpStream::connect(proxy).unwrap();
    drop(stream);

    assert!(wait_connections_closed(&engine), "every client connection must close");
    let snap = engine.counters().snapshot();
    assert_eq!(snap.bad_requests, 3, "garbage, oversize, short body");
    assert_eq!(snap.requests, 0, "none of these count as served requests");
    assert_eq!(a.requests(), 0, "no malformed request may reach an upstream");
    assert_eq!(snap.open_client, 0);
    assert_eq!(snap.open_upstream, 0);
}

#[test]
fn gate_p11_stress_thousands_of_requests_with_zero_connection_leaks() {
    let a = FakeUpstream::start("a");
    let b = FakeUpstream::start("b");
    let config = serve_config(
        vec![pool_cfg(
            "web",
            Strategy::RoundRobin,
            &[("a", &a.addr, 1), ("b", &b.addr, 1)],
            breaker(100),
            None,
        )],
        &[("/", "web")],
    );
    let (proxy, _clock, engine) = spawn_proxy(config);
    let raw = get_request("h", "/", &[]);
    let n = stress_ops();

    // Sequential stress loop, every request on its own connection.
    let mut from_a = 0usize;
    let mut from_b = 0usize;
    for i in 0..n {
        let response = send_raw(proxy, &raw);
        assert_eq!(status_of(&response), 200, "request {i} must succeed");
        let body = body_of(&response);
        if body.starts_with("hello from a") {
            from_a += 1;
        } else if body.starts_with("hello from b") {
            from_b += 1;
        } else {
            panic!("unexpected body {body:?}");
        }
    }
    assert_eq!(from_a + from_b, n, "every request must be answered by an upstream");

    // Concurrent wave: threads hammering at the same time.
    let mut handles = Vec::new();
    for _ in 0..8 {
        let raw2 = raw.clone();
        handles.push(thread::spawn(move || {
            let mut ok = 0;
            for _ in 0..25 {
                let response = send_raw(proxy, &raw2);
                if status_of(&response) == 200 {
                    ok += 1;
                }
            }
            ok
        }));
    }
    let mut concurrent_ok = 0;
    for h in handles {
        concurrent_ok += h.join().unwrap();
    }
    assert_eq!(concurrent_ok, 200, "the concurrent wave must fully succeed");

    let total = n + 200;
    assert_eq!(a.requests() + b.requests(), total as u64);

    // Zero connection leaks: both live gauges must drain to exactly zero.
    assert!(
        wait_connections_closed(&engine),
        "client and upstream connections must all be closed"
    );
    let snap = engine.counters().snapshot();
    assert_eq!(snap.accepted, total as u64, "every connection accepted exactly once");
    assert_eq!(snap.requests, total as u64);
    assert_eq!(snap.bad_requests, 0);
    assert_eq!(snap.errors_5xx, 0);
    assert_eq!(snap.retries, 0, "a healthy pool needs no retries");
    assert_eq!(snap.open_client, 0);
    assert_eq!(snap.open_upstream, 0);
}

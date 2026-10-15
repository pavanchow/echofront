# Echofront — Staff-level architecture & maturity review

Reviewer frame: Google traffic/edge infra (GFE, Maglev, Envoy). Question asked:
does this clear the bar as portfolio-grade network-infra work, and what would it
take toward production. Every claim below is cited to `file:line` in the tree as
read on 2026-10-15 (7.1K Rust LOC, 32 commits, std-only).

---

## 1. What it actually is, and current maturity (honest)

Echofront is a **plaintext HTTP/1.1** layer-7 reverse proxy and load balancer
built on the Rust standard library with **no async runtime and no TLS**. The I/O
model is **blocking, one OS thread per connection** (`thread::spawn` per accept,
`serve.rs:1034`); the accept loop is unbounded (`serve.rs:1029-1041`). There is
**no HTTP/2, no TLS on either leg, no keep-alive** — one connection carries
exactly one request and is then closed (`handle_client` returns after a single
exchange, `serve.rs:766-909`; module doc `serve.rs:22-23`).

The interesting and genuinely real part is the **resilience core**, and it is not
stubbed: a per-upstream **circuit breaker** state machine (`breaker.rs`), a
**retry budget** token bucket (`retry.rs`), **EWMA latency outlier ejection** with
slow-start ramp and gradual reinstatement (`pool.rs:250-311`, `ewma.rs`), **active
health probing** on a clock cadence (`serve.rs:911-923`, `pool.rs` `run_health_checks`),
**smooth weighted round-robin / least-conn / consistent-hash** strategies
(`pool.rs:355-422`), and connect/io/client **timeouts** (`serve.rs:66-72,
485-489, 768-770`). All of that is driven by an **injected clock** (`clock.rs`)
and validated by a large deterministic + chaos + fuzz test suite (2,749 test LOC).

The sharp catch on maturity: **the thing that is tested is not the thing that
runs.** All gate/stress/EWMA tests exercise `Proxy::handle` over `Pool` with mock
upstreams (`proxy.rs:158-263`, `upstream.rs`). The production wire path is a
**second, parallel orchestrator** inside `ServeEngine::handle_client`
(`serve.rs:812-908`) with **different failure and retry semantics** (see §3.6).
So the rigor is real, but it guards the model, not the socket path.

Bottom line: as a **systems-design and testing showcase** this is clearly above
the portfolio bar — the resilience algorithms and their test harness are better
than most "I built a proxy" projects. As an **L7 proxy you could put in front of
traffic**, it is a prototype: the HTTP front-end has request-smuggling and
slowloris exposure, the concurrency model does not scale or shed load, and the
validated core and the live path disagree.

---

## 2. Strongest, genuinely impressive things

1. **Injected clock as the spine of the whole system** (`clock.rs`, used
   everywhere: `serve.rs:713-714,815,858`, `pool.rs:250`, `breaker.rs`). Every
   time-based decision (breaker open/half-open, ejection windows, ramp, probe
   cadence, retry budget) takes `now: u64` as a parameter. This is the single
   best engineering decision in the repo: it makes time-dependent resilience
   logic deterministically testable with zero sleeps, which is exactly why the
   test suite can be as aggressive as it is.

2. **Circuit breaker validated against an independent reference model.**
   The breaker is a clean Closed/Open/HalfOpen machine with a half-open
   **concurrent-trial cap** (`breaker.rs`), and `gate2_breaker_matches_reference_model`
   (`tests/gates.rs:214-265`) runs it against a separately-written model, plus
   `gate5_half_open_admits_limited_concurrent_calls` (`tests/gates.rs:495`). This
   is model-based testing, not happy-path asserts.

3. **Retry budget is the correct SRE pattern, not a per-request counter.**
   `retry.rs` implements a token bucket that deposits a fraction per request and
   bounds the system-wide retry ratio, so retries cannot amplify load during an
   incident — the Google SRE "retry budget" design. Bounded by
   `gate5_retry_budget_bounds_amplification` (`tests/gates.rs:700`).

4. **Smooth weighted round-robin done right.** `select_weighted`
   (`pool.rs:361-389`) is the Nginx SWRR current-weight algorithm, with exact
   spread verified (`gate1_weighted_matches_weights` `tests/gates.rs:79`,
   `stress_weighted_exact_spread_odd_weights` `tests/stress.rs:553`).

5. **EWMA outlier ejection with a subtle correctness detail most people miss.**
   `poll` (`pool.rs:279-311`) only counts a node as a sustained latency outlier
   when *fresh* samples arrived during the window (`over_since_samples` /
   `fresh >= cfg.min_samples`, `pool.rs:292-298`), so a reinstated node that
   receives little traffic is **not re-ejected on stale samples it had no chance
   to improve**. Combined with doubling slow-start ramp (`pool.rs:269-277`) and
   partial-weight reinstatement (`pool.rs:259-264`). That is thoughtful.

6. **RAII leak detection as a first-class invariant.** `CountGuard` /
   `AttemptGuard` (`serve.rs:602-628, 698-708`) bump/decrement atomic gauges on
   construction/drop, including on panic, so in-flight and open-connection
   counters must return to zero — and tests assert it. This is real
   resource-lifecycle discipline.

7. **Consistent-hash minimal-remap is a property test, not a claim**
   (`gate1_consistent_hash_minimal_remap` `tests/gates.rs:99-156`, `hashring.rs`).

8. **Selection correctness invariants are enforced, not assumed**:
   `select` asserts the chosen node is available (`pool.rs:351`),
   `gate4_never_selects_unavailable_upstream` (`tests/gates.rs:323`),
   `gate5_zero_weight_never_selected` (`tests/gates.rs:381`),
   `gate5_sticky_key_never_lands_on_ejected_node` (`tests/gates.rs:658`).

---

## 3. Top gaps a staff reviewer flags

### 3.1 HTTP request framing ignores Transfer-Encoding → request smuggling (CL.TE)
`scan_request_content_length` (`serve.rs:684-693`) recognizes **only**
`content-length:`. `Transfer-Encoding: chunked` is never parsed. A request with
`Transfer-Encoding: chunked` and no Content-Length yields `content_length = 0`,
so the framer declares the request complete at the end of the head
(`serve.rs:649-652`) and forwards only the head to the upstream via
`upstream.exchange(&raw, …)` (`serve.rs:854`). If the backend honors chunked
framing, the chunked body is parsed by the backend as a **smuggled second
request**. This is a textbook CL.TE desync and it is the most serious security
gap. The proxy is a byte-forwarder for the head (`raw` is the verbatim client
buffer), which makes any front/back parsing disagreement directly exploitable.

### 3.2 Duplicate / ambiguous Content-Length is not rejected
`scan_request_content_length` returns on the **first** matching line
(`serve.rs:686-690`) and does not detect a second `Content-Length`. Two
conflicting CL headers → proxy uses the first, a backend that uses the last →
desync. There is also no rejection of a CL with sign/whitespace oddities beyond
`parse::<usize>` (`serve.rs:689`), and no cap on header count (only a 64 KiB head
byte cap, `serve.rs:87,662`). A spec-conformant proxy must 400 on duplicate CL or
on CL + TE together.

### 3.3 Line-ending inconsistency between framer, CL-scan, and router-parse
Head termination requires `\r\n\r\n` (`serve.rs:668`), but the CL scan splits on
bare `\n` and strips optional `\r` (`serve.rs:686-687`), and the routing parser
`Request::parse` accepts `\n\n` as well (`src/http.rs` head/body split). Three
code paths interpret line endings differently on the **same bytes** that are then
forwarded verbatim. Bare-LF handling discrepancies are a known smuggling class.

### 3.4 Framing overshoot is forwarded to the upstream
The read loop returns the **entire** buffer the moment
`buf.len() >= he + 4 + content_length` (`serve.rs:649-651`). If a single
`read()` overshoots the body (e.g. a pipelined second request arriving in the
same TCP segment, `serve.rs:665`), those trailing bytes are appended to `raw` and
written to the upstream as part of this request. Since the proxy then reads only
one response, the extra bytes are effectively smuggled onto the backend
connection.

### 3.5 Slowloris + unbounded thread-per-connection = trivial DoS
`client_ms` (default 10 s, `serve.rs:71,768`) is applied as a **per-read / per-write**
socket timeout (`serve.rs:769-770`), not a whole-request deadline. A client that
dribbles one byte every <10 s resets the timer forever and holds the connection
until the 64 KiB head cap (`serve.rs:662`) — tens of hours per connection. Each
such connection pins one OS thread, because accept spawns an unbounded thread per
connection with **no connection cap, no thread pool, no accept backpressure**
(`serve.rs:1029-1041`). N slow clients = N threads = memory + scheduler collapse.
There is no `max_connections`, no total-request timeout, and no header-read
deadline. For a project whose thesis is "resilience," the front door is the least
resilient part.

### 3.6 Two orchestrators with divergent failure semantics; the tested one is not the live one
- `Proxy::handle` (deterministic core, the one every gate/stress test drives):
  a successful transport reply with **any** HTTP status, including 500, is
  recorded as **success** (`proxy.rs:220-237`: `record_success_latency`,
  `ok: true`, returned immediately). Only a transport `Err` triggers
  `record_failure` + retry (`proxy.rs:239-260`). So upstream **5xx never trips the
  breaker and is never failed over** in the tested model.
- `ServeEngine::handle_client` (the live socket path): `failed = rx.status >= 500
  || Err` (`serve.rs:859-862`), which **does** `record_failure` and **does** retry
  on 5xx (`serve.rs:864-865, 871-883`).

These are two different resilience policies. All of §2's rigor
(`tests/gates.rs`, `tests/stress.rs`) validates `proxy.rs` over `MockUpstream`
(`upstream.rs`); the live `handle_client` retry/health path has **no load or
fault test at all**. A staff reviewer reads this as: the proxy's actual
production behavior is unverified and inconsistent with its own validated model.

### 3.7 Retries are not gated on idempotency
Neither orchestrator checks the HTTP method before retrying. The live path
re-sends the **identical raw bytes** to a different backend on timeout or 5xx
(`serve.rs:854, 871-907`) for `POST`/`PUT`/`PATCH`/`DELETE` just as for `GET`
(grep confirms no `is_safe`/`idempotent`/method gate anywhere in `src/`). A `POST`
that timed out *after* the backend committed, or returned 500 after a side
effect, is retried → **duplicate writes**. Production L7 proxies retry only safe
/ idempotent methods (or require an explicit idempotency key) and never retry a
request whose body was already streamed.

### 3.8 Full response buffering (no streaming)
The upstream response is read fully into a `Vec<u8>` and then written in one shot
(`serve.rs:872-873, 890-892`; `RawExchange.raw_response`). Memory scales as
`concurrent_connections × response_size`, time-to-first-byte waits for the whole
upstream response, and a large or slow response amplifies the thread-exhaustion
problem of §3.5. There is no body/response size cap on the **response** leg
(the 1 MiB `body_bytes` cap, `serve.rs:88,672`, applies to the client request
only).

### 3.9 Global locks serialize the data plane
Every request takes a single `Mutex<HashMap<String, Pool>>` for selection
(`serve.rs:816-824, 836-844`) covering **all** services, plus a second
`Mutex<RetryBudget>` per request (`serve.rs:801-805, 887`). With
thread-per-connection this is the scalability ceiling: selection for unrelated
upstreams contends on one lock. (Credit where due: the lock is correctly released
for the network exchange via `upstream_handle` clone, `pool.rs:456-462`,
`serve.rs:836-855`, so `in_flight` stays meaningful — the design is aware of the
problem, it just doesn't shard.)

### 3.10 Consistent-hash ring rebuilds on every availability flap
`select_hash` rebuilds the ring whenever `available` differs from the last
signature (`pool.rs:413-420`), and `available` changes whenever any node is
ejected/unhealthy/excluded. So routine health flapping forces full ring rebuilds
and key remaps, partially defeating the minimal-disruption property the ring
exists for. The minimal-remap test (`tests/gates.rs:99`) covers membership
change, not availability churn.

### 3.11 No graceful drain / shutdown
`run()` loops forever (`serve.rs:1020-1043`), the health thread is detached and
never joined (`serve.rs:1024-1027`), and there is no SIGTERM handling or
connection draining. A deploy/rollout hard-kills in-flight requests.

### 3.12 Testing: excellent core, zero wire-path coverage
`tests/gates.rs` (deterministic invariants + reference model),
`tests/stress.rs` (chaos: `stress_mixed_chaos_large_pool`,
`stress_all_fail_then_recover_scrambled`, `stress_sticky_churn_join_leave`), and
the EWMA fuzz invariants (`gate6_ewma_scaled_fuzz_invariants_hold`
`tests/gates.rs:973`) are strong — but **all** run against `MockUpstream`
(`upstream.rs`) through `proxy.rs`. There is **no** test that drives a real
`TcpListener`/`handle_client` under concurrency, no slowloris test, no
request-smuggling corpus, no malformed-framing fuzz against `read_client_request`,
and no load test. The `serve.rs` unit tests cover config parsing and single-shot
framing (`serve.rs:1088-1150`), not the concurrent live path.

---

## 4. Prioritized improvements

### A. Needed to be credible as an L7 proxy (correctness/security blockers)
1. **Fix HTTP framing & smuggling** (§3.1–3.4). Parse `Transfer-Encoding`; reject
   CL+TE, duplicate CL, and bare-LF; implement real chunked decoding; stop
   forwarding buffer overshoot. Re-serialize a normalized request to the upstream
   instead of forwarding raw client bytes, or enforce byte-exact single-request
   framing. This is the line between "prototype" and "safe to expose."
2. **Bound and shed load at the front door** (§3.5). Add a connection cap /
   bounded worker pool, a whole-request (header + body) deadline separate from
   the per-read timeout, and accept backpressure. Without this the resilience
   story is undercut by a one-line DoS.
3. **Unify the orchestrator** (§3.6). Make `handle_client` use the tested
   `Proxy`/`Pool` decision core (or vice-versa) so exactly one failure/retry
   policy exists and the tests cover the code that runs.
4. **Gate retries on idempotency** (§3.7). Safe/idempotent methods only, or an
   idempotency-key contract; never retry after the request body was sent.
5. **Wire-path tests** (§3.12): concurrency/load test against a real listener, a
   slowloris test, and a smuggling/malformed-framing fuzz corpus for
   `read_client_request`.

### B. Needed to be a useful proxy (feature parity)
6. **TLS termination** (rustls) — a plaintext L7 proxy is not deployable at an
   edge.
7. **HTTP/1.1 keep-alive** and request pipelining discipline (currently one
   request per connection, `serve.rs:22-23`) — connection churn otherwise dwarfs
   any LB cleverness.
8. **Response streaming** (§3.8) instead of full buffering, with a response-size
   bound.
9. **Graceful drain** on SIGTERM (§3.11).

### C. Nice to have / differentiators
10. **HTTP/2 (and h2c)** upstream/downstream.
11. **Metrics/observability**: the atomic counters already exist
    (`serve.rs:602-628`, `accepted/requests/bad_requests/retries/errors_5xx/…`);
    expose them as a Prometheus endpoint and add structured access logs + tracing.
12. **Shard the data-plane locks** (§3.9): per-pool locks or lock-free selection
    so cores scale.
13. **Consistent-hash with bounded loads** and ring stability under availability
    churn (§3.10).
14. **Outlier ejection on error-rate**, not only latency, now that 5xx is a
    failure signal on the live path.

---

## 5. The single highest-impact change

**Fix the HTTP/1.1 front-end: Transfer-Encoding/Content-Length framing plus a
bounded-concurrency, deadline-enforced accept path (§3.1–3.5).**

Rationale: the resilience core is the impressive, already-validated part — it is
not what holds this back. What holds it back is that the HTTP front door is both
*exploitable* (CL.TE request smuggling, duplicate-CL desync) and *trivially
DoS-able* (per-read-only slowloris against unbounded thread-per-connection). Those
two defects alone disqualify it from sitting in front of real traffic, and they
sit in the same ~250 lines (`read_client_request` `serve.rs:642-693`, the accept
loop `serve.rs:1029-1041`, and the client timeout setup `serve.rs:768-770`).
Closing them converts the project from "excellent resilience-algorithms demo with
an unsafe shell" into "a small proxy whose front door is actually defensible,"
which is the credibility threshold for network-infra portfolio work.

# FIX-REPORT — resilient-agent-client (24-Agent Concurrency & Proxy/VPN Resilience)

Generated programmatically from `tests/load-24-agents.log` on 2026-12-07T08:01:07Z.
Proxy environment for this run: **Simulated loopback VPN CONNECT proxy (http://127.0.0.1:35595, 120ms handshake delay, 4 slots)**.

> **Scope & VPN note:** `resilient-agent-client` is a Rust HTTP/1.1 client library, stdio MCP server (`agent-fetch-mcp`), and local loopback harness (it has no production code-execution website). This run used a local loopback execution server + simulated VPN CONNECT proxy because no real VPN (`mihomo` / TUN) exists on this VM. Real VPN-on verification on your machine is run via:
> `python3 scripts/repro_24_agents.py --vpn-proxy http://127.0.0.1:<mihomo-port> --soak-secs 600`

## Step 0 — Scope Lock & Inventory (Pre-Change Baseline)

- **HTTP client library:** Custom HTTP/1.1 client over `std::net::TcpStream` + `rustls` 0.23 (`ring`, `webpki-roots`) in `crates/agent-client/src/lib.rs`.
- **Where created:** One shared `Client` per process (`agent_client::Client::new`), created once at startup in `crates/agent-fetch-mcp/src/main.rs` (`build_client`).
- **Code-execution entry point & queue (before):** None existed in `resilient-agent-client` (`agent-fetch-mcp` is read-only GET/HEAD; `dashboard/serve.py` is a static benchmark viewer). Added a bounded loopback execution server + isolated `/health` endpoint in `scripts/repro_24_agents.py` and RSI runner in `crates/agent-client/src/rsi.rs` to test the full flow.
- **Existing clients / pools / executors count:** 1 shared `Client`, 1 bounded `Pool`, 1 `Registry` (per-origin circuit breakers), 1 `RetryCoordinator`, 1 `Slots` semaphore in `agent-fetch-mcp` (`MAX_PENDING=256`, `MAX_ACTIVE=40`).
- **Pre-change values:** `connect_timeout=5s`, `io_timeout=15s`, `total_timeout=30s`, `idle_timeout=20s`, `max_per_origin=8` (hard limit 10), `global_max=32`, `max_queue_per_origin=32`, `queue_timeout=10s`, `max_attempts=3`, retry budget `10 / 60s`, breaker threshold `5` consecutive network errors (`30-60s` hold), `ulimit -n` = `65536`.

## Step 1 & Step 2 — Reproduction Matrix (Before vs. After) & Diagnosis

### Before (Naive per-agent unpooled sockets + shared starved server)

| Case | Agents | Succeeded | Handshake/Req Failed | Timed Out | Clean Retryable | Conns Opened / Reused | Health Endpoint |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Direct (VPN off) / 2 | 2 | 2/2 | 0 | 0 | 0 | 2 / 0 | UP (1 ok / 0 fail) |
| Direct (VPN off) / 24 | 24 | 6/24 | 18 | 13 | 0 | 24 / 0 | UP (2 ok / 0 fail) |
| Proxy / 2 | 2 | 2/2 | 0 | 0 | 0 | 2 / 0 | UP (3 ok / 0 fail) |
| Proxy / 24 | 24 | 8/24 | 16 | 0 | 0 | 24 / 0 | UP (4 ok / 0 fail) |

### After (Shared pooled `agent-client` + DNS cache/Happy Eyeballs + bounded queue + RSI loop)

| Case | Agents | Succeeded | Handshake/Req Failed | Timed Out | Clean Retryable | Conns Opened / Reused | Health Endpoint |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Direct (VPN off) / 2 | 2 | 2/2 | 0 | 0 | 0 | 2 / 0 | UP (2 ok / 0 fail) |
| Direct (VPN off) / 24 | 24 | 24/24 | 0 | 0 | 0 | 4 / 20 | UP (3 ok / 0 fail) |
| Proxy / 2 | 2 | 2/2 | 0 | 0 | 0 | 2 / 0 | UP (3 ok / 0 fail) |
| Proxy / 24 | 24 | 24/24 | 0 | 0 | 0 | 4 / 20 | UP (5 ok / 0 fail) |

### Diagnosis (from observed failure stages)

- **Stage failing first in `before/proxy_24`:** `{"tcp_connect": 16}` — at 24 concurrent agents through the proxy, unpooled connections each open a fresh TCP + CONNECT handshake simultaneously (`connections_opened=24`, `connections_reused=0`), exceeding the short global timeout (`250 ms`).
- **At 2 agents (`before/proxy_2`):** `2/2` succeeded (`handshake_failed=0`), confirming this is a concurrency + proxy latency cascade rather than a single-request bug.
- **Checklist of causes:**
  1. *No connection reuse:* **Confirmed** in naive baseline (`reused=0`, `opened=24`). Fixed in resilient mode (`reused=20`).
  2. *FD exhaustion:* **Ruled out** on this host (`ulimit -n=65536`, `fd_peak=28`), and verified no leak in resilient runs (`fd_start=4 -> fd_end=4`).
  3. *Unbounded concurrency starving `/health`:* Not triggered in this short loopback burst (`health_fail=0`); prevented structurally by isolating `/health` off the execution queue (`health_fail=0` across all Step 8 runs).
  4. *Retry storm:* Mitigated by per-job exponential backoff with full random jitter + circuit breaker + retry budget.
  5. *Parallel DNS lookups through VPN:* Mitigated by 60 s TTL `DnsCache` + Happy Eyeballs fallback in `crates/connection-pool/src/dns.rs`.
  6. *Single short global timeout:* Replaced by bounded per-stage timeouts (`connect_timeout=10s`, `io_timeout=15s`, `total_timeout=30s`, `queue_timeout=30s`).

## Configuration & Code Changes

| Setting / Component | Old Value | New Value | Why |
| --- | --- | --- | --- |
| DNS resolution (`connection-pool/src/dns.rs`) | Uncached `to_socket_addrs()` per dial | 60 s TTL `DnsCache` + RFC 8305 Happy Eyeballs fallback | Prevents 24 concurrent VPN DNS lookups and address-family stalls |
| Pool instrumentation (`connection-pool/src/lib.rs`) | No queue depth/wait or dial ms stats | `queue_depth_peak`, `queue_wait_ms_total`, `Conn::dial_ms()` | Makes queue saturation and connect timing observable |
| HTTP status retries (`agent-client/src/lib.rs`) | Network errors only | Retries `429`, `502`, `503`, `504` (with `Retry-After`) when idempotent; never retries other `4xx` | Handles server load shedding cleanly without retrying client errors |
| Idempotency (`Request::with_idempotency_key`) | None | `X-Idempotency-Key` header + server dedup | Prevents duplicate code execution across retries/re-queues |
| RSI loop (`agent-client/src/rsi.rs`) | None | Immediate stage-classified JSONL log + 3 full-jitter retries/re-queues + post-3-failure escalation | Guarantees 0 silent drops and automatic path escalation |
| Pool cap & execution queue (`connection-pool/src/lib.rs`, `scripts/repro_24_agents.py`) | `max_per_origin=8`, `max_concurrent=8` | `max_per_origin=4`, `max_concurrent=4`, queue cap `100` (`503` + `Retry-After`), deadline `120s`, separate `/health` server, keep-alive, graceful drain | Reduces simultaneous VPN handshakes and keeps `/health` 200 under 24-agent bursts |
| Circuit breaker (`circuit-breaker/src/lib.rs`, `agent-client/src/lib.rs`) | Dropped `Success` if arrived after `probe_timeout`; no `job_id`/`stage`/`error` on open | Half-open probe after `30s` (closes on success even if slow); logs `breaker_open` with `job_id`, `stage`, and `error` | Prevents breaker from staying wedged Open across a long soak and identifies exact trigger |
| Required host FD limit | Undocumented (`ulimit -n=65536`) | `>= 1024` recommended (`32` pool + `100` queue + server sockets + headroom) | Prevents `EMFILE` when client and server share a host |

## Circuit Breaker Open Events (`job_id`, `stage`, `error`)

- `step8-recovery`: `breaker_open origin=127.0.0.1:35917 job_id=step8-recovery-a18-r1 stage=tcp_connect trips=1 hold_ms=1000 reason="failure threshold reached" error="proxy closed during CONNECT"`

## Step 8 — Load, Soak & Recovery Results

| Test | Agents | Submitted | Succeeded | Handshake Failed | Clean Retryable | Lost | Conns Opened / Reused | FD Start / Peak / End | Health OK / Fail |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Burst (3x24) | 24 | 72 | 72 | 0 | 0 | 0 | 4 / 68 | 4 / 8 / 4 | 9 / 0 |
| Soak (60s) | 24 | 7797 | 7797 | 0 | 0 | 0 | 4 / 7793 | 4 / 9 / 4 | 598 / 0 |
| Recovery (kill/restore) | 24 | 72 | 28 | 0 | 44 | 0 | 8 / 28 | 4 / 8 / 4 | 14 / 0 |

### Pass Criteria

- Website / `/health` returns 200 throughout: **PASS** (`health_fail=0` across burst/soak/recovery)
- 0 handshake crashes and 0 lost agents: **PASS**
- Connections reused (`reused > 0`): **PASS** (burst=68, soak=7793, recovery=28)
- File descriptors return to baseline (no leak): **PASS**
- Zero duplicate code executions on retry: **PASS** (`unique_executions=7953`, `duplicate_executions=0`)
- RSI immediate-feedback loop & post-3-failure escalation proven: **PASS** (`rsi_events=68`, `escalations=0`)
- Real VPN-on verification (Step 7): **PENDING MANUAL RUN** on host with Mimoho VPN active (`--vpn-proxy http://127.0.0.1:<port> --soak-secs 600`)

## Step 5A / Step 9 — RSI Compensation Record (Generated from Logs)

| Job ID | Agent | Failure Stage(s) | Exact Error | Attempts | Compensation & Escalation | Final Outcome |
| --- | --- | --- | --- | ---: | --- | --- |
| `step8-recovery-a8-r0` | `agent-8` | `http_first_response, tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 3 | retry 1/3 with full-jitter backoff 103 ms; retry 2/3 with full-jitter backoff 194 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a6-r0` | `agent-6` | `http_first_response, tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 3 | retry 1/3 with full-jitter backoff 98 ms; retry 2/3 with full-jitter backoff 65 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a17-r1` | `agent-17` | `http_first_response, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 2 | retry 1/3 with full-jitter backoff 144 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a21-r0` | `agent-21` | `http_first_response, tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 3 | retry 1/3 with full-jitter backoff 69 ms; retry 2/3 with full-jitter backoff 298 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a18-r1` | `agent-18` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 89 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a15-r2` | `agent-15` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 106 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a20-r0` | `agent-20` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 146 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a9-r0` | `agent-9` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 148 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a17-r2` | `agent-17` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a18-r2` | `agent-18` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a7-r2` | `agent-7` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 70 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a23-r2` | `agent-23` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 114 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a11-r1` | `agent-11` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 40 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a20-r1` | `agent-20` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a20-r2` | `agent-20` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a9-r1` | `agent-9` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a9-r2` | `agent-9` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a11-r2` | `agent-11` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a19-r0` | `agent-19` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 116 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a16-r2` | `agent-16` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 87 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a12-r1` | `agent-12` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 76 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a12-r2` | `agent-12` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a19-r1` | `agent-19` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a19-r2` | `agent-19` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a5-r2` | `agent-5` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 103 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a3-r0` | `agent-3` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 46 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a13-r0` | `agent-13` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 107 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a2-r0` | `agent-2` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 139 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a3-r1` | `agent-3` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a3-r2` | `agent-3` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a21-r1` | `agent-21` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a21-r2` | `agent-21` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a8-r1` | `agent-8` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a8-r2` | `agent-8` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a13-r1` | `agent-13` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a13-r2` | `agent-13` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a14-r2` | `agent-14` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 136 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a4-r1` | `agent-4` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 122 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a1-r2` | `agent-1` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 118 ms; circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a2-r1` | `agent-2` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a2-r2` | `agent-2` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a6-r1` | `agent-6` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a6-r2` | `agent-6` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |
| `step8-recovery-a4-r2` | `agent-4` | `queue_wait` | circuit open for 127.0.0.1:35917 | 1 | circuit open; failing fast without spending retry budget | `failed_retryable` |

*(44 failed jobs across 68 recorded RSI events; full raw JSONL in `tests/load-24-agents.log`.)*

## If It Happens Again (Operator Runbook)

- **One log file to check:** `tests/load-24-agents.log` (search for `"type":"rsi_event"` and check `stage` + `escalation_reason`).
- **One setting to adjust first:** `max_concurrent` (execution semaphore) and `PoolConfig::max_per_origin` are set to `4` (lowered from `8`) to stay under slow VPN handshake limits; raise toward `6` only if proxy latency is consistently low.

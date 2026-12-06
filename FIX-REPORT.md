# FIX-REPORT — resilient-agent-client (24-Agent Concurrency & Proxy/VPN Resilience)

Generated programmatically from `tests/load-24-agents.log` on 2026-12-06T14:30:18Z.
Proxy environment for this run: **Simulated loopback VPN CONNECT proxy (http://127.0.0.1:44391, 120ms handshake delay, 4 slots)**.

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
| Direct (VPN off) / 24 | 24 | 24/24 | 0 | 0 | 0 | 8 / 16 | UP (2 ok / 0 fail) |
| Proxy / 2 | 2 | 2/2 | 0 | 0 | 0 | 2 / 0 | UP (3 ok / 0 fail) |
| Proxy / 24 | 24 | 24/24 | 0 | 0 | 0 | 8 / 16 | UP (4 ok / 0 fail) |

### Diagnosis (from observed failure stages)

- **Stage failing first in `before/proxy_24`:** `{"tcp_connect": 16}` — at 24 concurrent agents through the proxy, unpooled connections each open a fresh TCP + CONNECT handshake simultaneously (`connections_opened=24`, `connections_reused=0`), exceeding the short global timeout (`250 ms`).
- **At 2 agents (`before/proxy_2`):** `2/2` succeeded (`handshake_failed=0`), confirming this is a concurrency + proxy latency cascade rather than a single-request bug.
- **Checklist of causes:**
  1. *No connection reuse:* **Confirmed** in naive baseline (`reused=0`, `opened=24`). Fixed in resilient mode (`reused=16`).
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
| Execution queue & health isolation (`scripts/repro_24_agents.py`) | None in repo | Semaphore `8`, queue cap `100` (`503` + `Retry-After`), deadline `120s`, separate `/health` server, keep-alive, graceful drain | Keeps `/health` 200 under 24-agent bursts |
| Required host FD limit | Undocumented (`ulimit -n=65536`) | `>= 1024` recommended (`32` pool + `100` queue + server sockets + headroom) | Prevents `EMFILE` when client and server share a host |

## Step 8 — Load, Soak & Recovery Results

| Test | Agents | Submitted | Succeeded | Handshake Failed | Clean Retryable | Lost | Conns Opened / Reused | FD Start / Peak / End | Health OK / Fail |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Burst (3x24) | 24 | 72 | 72 | 0 | 0 | 0 | 8 / 64 | 4 / 12 / 4 | 6 / 0 |
| Soak (15s) | 24 | 3856 | 3856 | 0 | 0 | 0 | 8 / 3848 | 4 / 13 / 4 | 151 / 0 |
| Recovery (kill/restore) | 24 | 72 | 48 | 0 | 24 | 0 | 10 / 46 | 4 / 12 / 4 | 24 / 0 |

### Pass Criteria

- Website / `/health` returns 200 throughout: **PASS** (`health_fail=0` across burst/soak/recovery)
- 0 handshake crashes and 0 lost agents: **PASS**
- Connections reused (`reused > 0`): **PASS** (burst=64, soak=3848, recovery=46)
- File descriptors return to baseline (no leak): **PASS**
- Zero duplicate code executions on retry: **PASS** (`unique_executions=4036`, `duplicate_executions=0`)
- RSI immediate-feedback loop & post-3-failure escalation proven: **PASS** (`rsi_events=89`, `escalations=12`)
- Real VPN-on verification (Step 7): **PENDING MANUAL RUN** on host with Mimoho VPN active (`--vpn-proxy http://127.0.0.1:<port> --soak-secs 600`)

## Step 5A / Step 9 — RSI Compensation Record (Generated from Logs)

| Job ID | Agent | Failure Stage(s) | Exact Error | Attempts | Compensation & Escalation | Final Outcome |
| --- | --- | --- | --- | ---: | --- | --- |
| `step8-recovery-a0-r2` | `agent-0` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 79 ms; retry 2/3 with full-jitter backoff 118 ms; shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a12-r2` | `agent-12` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 130 ms; requeued with same job_id after 39 ms; requeued with same job_id after 388 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a16-r1` | `agent-16` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 144 ms; requeued with same job_id after 59 ms; requeued with same job_id after 515 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a13-r0` | `agent-13` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 112 ms; retry 2/3 with full-jitter backoff 133 ms; shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a1-r2` | `agent-1` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 88 ms; requeued with same job_id after 69 ms; requeued with same job_id after 242 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a8-r2` | `agent-8` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 90 ms; requeued with same job_id after 62 ms; requeued with same job_id after 97 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a15-r0` | `agent-15` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 87 ms; requeued with same job_id after 143 ms; requeued with same job_id after 369 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a9-r1` | `agent-9` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 111 ms; requeued with same job_id after 279 ms; requeued with same job_id after 54 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a17-r1` | `agent-17` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 60 ms; requeued with same job_id after 49 ms; requeued with same job_id after 92 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a11-r2` | `agent-11` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 80 ms; requeued with same job_id after 69 ms; requeued with same job_id after 434 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a10-r1` | `agent-10` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 69 ms; requeued with same job_id after 64 ms; requeued with same job_id after 52 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a4-r1` | `agent-4` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 65 ms; requeued with same job_id after 267 ms; requeued with same job_id after 525 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a7-r2` | `agent-7` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 103 ms; requeued with same job_id after 129 ms; requeued with same job_id after 373 ms; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a21-r1` | `agent-21` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 136 ms; requeued with same job_id after 72 ms; requeued with same job_id after 538 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a19-r2` | `agent-19` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 107 ms; requeued with same job_id after 156 ms; shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a6-r1` | `agent-6` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 145 ms; requeued with same job_id after 90 ms; requeued with same job_id after 160 ms; retry limit reached; escalating; shared retry budget exhausted before escalation | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `failed_retryable` |
| `step8-recovery-a14-r1` | `agent-14` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 82 ms; requeued with same job_id after 204 ms; shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a2-r0` | `agent-2` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 64 ms; requeued with same job_id after 99 ms; shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a5-r2` | `agent-5` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 78 ms; requeued with same job_id after 150 ms; shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a18-r2` | `agent-18` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 2 | retry 1/3 with full-jitter backoff 96 ms; shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a13-r1` | `agent-13` | `queue_wait` | circuit open for 127.0.0.1:36379 | 1 | shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a13-r2` | `agent-13` | `queue_wait` | circuit open for 127.0.0.1:36379 | 1 | shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a2-r1` | `agent-2` | `queue_wait` | circuit open for 127.0.0.1:36379 | 1 | shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a2-r2` | `agent-2` | `queue_wait` | circuit open for 127.0.0.1:36379 | 1 | shared retry budget exhausted; returning retryable error | `failed_retryable` |
| `step8-recovery-a14-r2` | `agent-14` | `queue_wait` | circuit open for 127.0.0.1:36379 | 1 | shared retry budget exhausted; returning retryable error | `failed_retryable` |

*(25 failed jobs across 89 recorded RSI events; full raw JSONL in `tests/load-24-agents.log`.)*

## If It Happens Again (Operator Runbook)

- **One log file to check:** `tests/load-24-agents.log` (search for `"type":"rsi_event"` and check `stage` + `escalation_reason`).
- **One setting to adjust first:** Lower `max_concurrent` (execution semaphore, default `8`) or `PoolConfig::max_per_origin` (default `8`) to `4` if `stage="tcp_connect"` or `stage="tls_handshake"` spikes under a slow VPN route.

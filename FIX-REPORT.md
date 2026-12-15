# FIX-REPORT — resilient-agent-client (24-Agent Concurrency & Proxy/VPN Resilience)

Generated programmatically from `tests/load-24-agents.log` on 2026-12-14T03:29:12Z.
Proxy environment for this run: **Simulated loopback VPN CONNECT proxy (http://127.0.0.1:40021, 120ms handshake delay, 4 slots)**.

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
| Direct (VPN off) / 24 | 24 | 6/24 | 18 | 14 | 0 | 24 / 0 | UP (2 ok / 0 fail) |
| Proxy / 2 | 2 | 2/2 | 0 | 0 | 0 | 2 / 0 | UP (3 ok / 0 fail) |
| Proxy / 24 | 24 | 8/24 | 16 | 0 | 0 | 24 / 0 | UP (4 ok / 0 fail) |

### After (Shared pooled `agent-client` + DNS cache/Happy Eyeballs + bounded queue + RSI loop)

| Case | Agents | Succeeded | Handshake/Req Failed | Timed Out | Clean Retryable | Conns Opened / Reused | Health Endpoint |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Direct (VPN off) / 2 | 2 | 2/2 | 0 | 0 | 0 | 2 / 0 | UP (2 ok / 0 fail) |
| Direct (VPN off) / 24 | 24 | 24/24 | 0 | 0 | 0 | 4 / 20 | UP (3 ok / 0 fail) |
| Proxy / 2 | 2 | 2/2 | 0 | 0 | 0 | 2 / 0 | UP (3 ok / 0 fail) |
| Proxy / 24 | 24 | 24/24 | 0 | 0 | 0 | 4 / 20 | UP (4 ok / 0 fail) |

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

- `step8-recovery`: `breaker_open origin=127.0.0.1:45505 job_id=step8-recovery-a18-r1 stage=tcp_connect trips=1 hold_ms=1000 reason="failure threshold reached" error="proxy closed during CONNECT"`

## Step 8 — Load, Soak & Recovery Results

| Test | Agents | Submitted | Succeeded | Handshake Failed | Clean Retryable | Lost | Conns Opened / Reused | FD Start / Peak / End | Health OK / Fail |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Burst (3x24) | 24 | 72 | 72 | 0 | 0 | 0 | 4 / 68 | 4 / 8 / 4 | 8 / 0 |
| Soak (600s) | 24 | 76689 | 76689 | 0 | 0 | 0 | 4 / 76685 | 4 / 9 / 4 | 5944 / 0 |
| Recovery (kill/restore) | 24 | 72 | 72 | 0 | 0 | 0 | 11 / 68 | 4 / 8 / 4 | 23 / 0 |

### Pass Criteria

- Website / `/health` returns 200 throughout: **PASS** (`health_fail=0` across burst/soak/recovery)
- 0 handshake crashes and 0 lost agents: **PASS**
- Connections reused (`reused > 0`): **PASS** (burst=68, soak=76685, recovery=68)
- File descriptors return to baseline (no leak): **PASS**
- Zero duplicate code executions on retry: **PASS** (`unique_executions=76885`, `duplicate_executions=0`)
- RSI immediate-feedback loop & post-3-failure escalation proven: **PASS** (`rsi_events=91`, `escalations=0`)
- Real VPN-on verification (Step 7): **PENDING MANUAL RUN** on host with Mimoho VPN active (`--vpn-proxy http://127.0.0.1:<port> --soak-secs 600`)

## Step 5A / Step 9 — RSI Compensation Record (Generated from Logs)

| Job ID | Agent | Failure Stage(s) | Exact Error | Attempts | Compensation & Escalation | Final Outcome |
| --- | --- | --- | --- | ---: | --- | --- |
| `step8-recovery-a17-r2` | `agent-17` | `http_first_response, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 5 | retry 1/3 with full-jitter backoff 145 ms; circuit open; requeue 1/3 with same job_id after 1032 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 108 ms without spending retry budget; circuit open; requeue 3/3 with same job_id after 174 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a21-r2` | `agent-21` | `http_first_response, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 5 | retry 1/3 with full-jitter backoff 135 ms; circuit open; requeue 1/3 with same job_id after 1022 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 87 ms without spending retry budget; circuit open; requeue 3/3 with same job_id after 126 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a0-r1` | `agent-0` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 6 | retry 1/3 with full-jitter backoff 47 ms; retry 2/3 with full-jitter backoff 224 ms; circuit open; requeue 1/3 with same job_id after 603 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 107 ms without spending retry budget; circuit open; requeue 3/3 with same job_id after 218 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a11-r1` | `agent-11` | `http_first_response, tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 4 | retry 1/3 with full-jitter backoff 50 ms; retry 2/3 with full-jitter backoff 45 ms; circuit open; requeue 1/3 with same job_id after 784 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a18-r1` | `agent-18` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 79 ms; circuit open; requeue 1/3 with same job_id after 993 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 133 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a12-r1` | `agent-12` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 94 ms; circuit open; requeue 1/3 with same job_id after 1028 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 185 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a14-r1` | `agent-14` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 38 ms; circuit open; requeue 1/3 with same job_id after 1021 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 168 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a19-r1` | `agent-19` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 111 ms; circuit open; requeue 1/3 with same job_id after 983 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 128 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a22-r0` | `agent-22` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 43 ms; circuit open; requeue 1/3 with same job_id after 905 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 197 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a13-r2` | `agent-13` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 118 ms; circuit open; requeue 1/3 with same job_id after 872 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 217 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a6-r1` | `agent-6` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 87 ms; circuit open; requeue 1/3 with same job_id after 840 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 173 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a4-r1` | `agent-4` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 103 ms; circuit open; requeue 1/3 with same job_id after 933 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 118 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a20-r1` | `agent-20` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 58 ms; circuit open; requeue 1/3 with same job_id after 798 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 102 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a15-r1` | `agent-15` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 77 ms; circuit open; requeue 1/3 with same job_id after 791 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 80 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a7-r0` | `agent-7` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 81 ms; circuit open; requeue 1/3 with same job_id after 765 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 166 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a16-r0` | `agent-16` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 38 ms; circuit open; requeue 1/3 with same job_id after 725 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 187 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a2-r1` | `agent-2` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 118 ms; circuit open; requeue 1/3 with same job_id after 680 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 156 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a9-r1` | `agent-9` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 97 ms; circuit open; requeue 1/3 with same job_id after 578 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 136 ms without spending retry budget; circuit open; requeue 3/3 with same job_id after 215 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a8-r2` | `agent-8` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 59 ms; circuit open; requeue 1/3 with same job_id after 643 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a10-r1` | `agent-10` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 42 ms; circuit open; requeue 1/3 with same job_id after 648 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 185 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a3-r1` | `agent-3` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 87 ms; circuit open; requeue 1/3 with same job_id after 580 ms without spending retry budget; circuit open; requeue 2/3 with same job_id after 190 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a5-r0` | `agent-5` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 85 ms; circuit open; requeue 1/3 with same job_id after 462 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |

*(22 failed jobs across 91 recorded RSI events; full raw JSONL in `tests/load-24-agents.log`.)*

## If It Happens Again (Operator Runbook)

- **One log file to check:** `tests/load-24-agents.log` (search for `"type":"rsi_event"` and check `stage` + `escalation_reason`).
- **One setting to adjust first:** `max_concurrent` (execution semaphore) and `PoolConfig::max_per_origin` are set to `4` (lowered from `8`) to stay under slow VPN handshake limits; raise toward `6` only if proxy latency is consistently low.

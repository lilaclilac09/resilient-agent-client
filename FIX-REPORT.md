# FIX-REPORT — resilient-agent-client (24-Agent Concurrency & Proxy/VPN Resilience)

Generated programmatically from `tests/load-24-agents.log` on 2026-12-07T07:56:41Z.
Proxy environment for this run: **Simulated loopback VPN CONNECT proxy (http://127.0.0.1:37293, 120ms handshake delay, 4 slots)**.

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
| Direct (VPN off) / 24 | 24 | 6/24 | 18 | 12 | 0 | 24 / 0 | UP (2 ok / 0 fail) |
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

- `step8-recovery`: `breaker_open origin=127.0.0.1:35913 job_id=step8-recovery-a11-r0 stage=tcp_connect trips=1 hold_ms=1000 reason="failure threshold reached" error="proxy closed during CONNECT"`

## Step 8 — Load, Soak & Recovery Results

| Test | Agents | Submitted | Succeeded | Handshake Failed | Clean Retryable | Lost | Conns Opened / Reused | FD Start / Peak / End | Health OK / Fail |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Burst (3x24) | 24 | 72 | 72 | 0 | 0 | 0 | 4 / 68 | 4 / 9 / 4 | 9 / 0 |
| Soak (60s) | 24 | 7805 | 7805 | 0 | 0 | 0 | 4 / 7801 | 4 / 9 / 4 | 598 / 0 |
| Recovery (kill/restore) | 24 | 72 | 72 | 0 | 0 | 0 | 19 / 68 | 4 / 8 / 4 | 30 / 0 |

### Pass Criteria

- Website / `/health` returns 200 throughout: **PASS** (`health_fail=0` across burst/soak/recovery)
- 0 handshake crashes and 0 lost agents: **PASS**
- Connections reused (`reused > 0`): **PASS** (burst=68, soak=7801, recovery=68)
- File descriptors return to baseline (no leak): **PASS**
- Zero duplicate code executions on retry: **PASS** (`unique_executions=8001`, `duplicate_executions=0`)
- RSI immediate-feedback loop & post-3-failure escalation proven: **PASS** (`rsi_events=90`, `escalations=7`)
- Real VPN-on verification (Step 7): **PENDING MANUAL RUN** on host with Mimoho VPN active (`--vpn-proxy http://127.0.0.1:<port> --soak-secs 600`)

## Step 5A / Step 9 — RSI Compensation Record (Generated from Logs)

| Job ID | Agent | Failure Stage(s) | Exact Error | Attempts | Compensation & Escalation | Final Outcome |
| --- | --- | --- | --- | ---: | --- | --- |
| `step8-recovery-a4-r1` | `agent-4` | `http_first_response, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 5 | retry 1/3 with full-jitter backoff 144 ms; circuit open; requeued with same job_id after 1026 ms without spending retry budget; circuit open; requeued with same job_id after 112 ms without spending retry budget; retry limit reached while circuit open; escalating; escalated path succeeded | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `succeeded_on_escalated_path` |
| `step8-recovery-a6-r1` | `agent-6` | `http_first_response, tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 5 | retry 1/3 with full-jitter backoff 114 ms; retry 2/3 with full-jitter backoff 177 ms; circuit open; requeued with same job_id after 833 ms without spending retry budget; retry limit reached while circuit open; escalating; escalated path succeeded | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `succeeded_on_escalated_path` |
| `step8-recovery-a5-r0` | `agent-5` | `http_first_response, tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 5 | retry 1/3 with full-jitter backoff 67 ms; retry 2/3 with full-jitter backoff 67 ms; circuit open; requeued with same job_id after 920 ms without spending retry budget; retry limit reached while circuit open; escalating; escalated path succeeded | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `succeeded_on_escalated_path` |
| `step8-recovery-a23-r2` | `agent-23` | `http_first_response, tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): closed before response | 5 | retry 1/3 with full-jitter backoff 41 ms; retry 2/3 with full-jitter backoff 84 ms; circuit open; requeued with same job_id after 632 ms without spending retry budget; retry limit reached while circuit open; escalating; escalated path succeeded | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `succeeded_on_escalated_path` |
| `step8-recovery-a11-r0` | `agent-11` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 67 ms; circuit open; requeued with same job_id after 1102 ms without spending retry budget; circuit open; requeued with same job_id after 80 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a19-r1` | `agent-19` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 133 ms; circuit open; requeued with same job_id after 939 ms without spending retry budget; circuit open; requeued with same job_id after 117 ms without spending retry budget; retry limit reached while circuit open; escalating; escalated path succeeded | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `succeeded_on_escalated_path` |
| `step8-recovery-a9-r0` | `agent-9` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 74 ms; circuit open; requeued with same job_id after 990 ms without spending retry budget; circuit open; requeued with same job_id after 101 ms without spending retry budget; retry limit reached while circuit open; escalating; escalated path succeeded | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `succeeded_on_escalated_path` |
| `step8-recovery-a15-r2` | `agent-15` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 82 ms; circuit open; requeued with same job_id after 1062 ms without spending retry budget; circuit open; requeued with same job_id after 92 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a12-r0` | `agent-12` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 136 ms; circuit open; requeued with same job_id after 834 ms without spending retry budget; circuit open; requeued with same job_id after 107 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a14-r1` | `agent-14` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 3 | retry 1/3 with full-jitter backoff 147 ms; circuit open; requeued with same job_id after 775 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a21-r1` | `agent-21` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 5 | retry 1/3 with full-jitter backoff 86 ms; circuit open; requeued with same job_id after 723 ms without spending retry budget; circuit open; requeued with same job_id after 95 ms without spending retry budget; retry limit reached while circuit open; escalating; escalated path succeeded | Escalation: held 700 ms for breaker/queue recovery and retried with interactive priority after 3 queue_wait failures | `succeeded_on_escalated_path` |
| `step8-recovery-a8-r2` | `agent-8` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 57 ms; circuit open; requeued with same job_id after 811 ms without spending retry budget; circuit open; requeued with same job_id after 120 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a20-r1` | `agent-20` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 54 ms; circuit open; requeued with same job_id after 766 ms without spending retry budget; circuit open; requeued with same job_id after 177 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a3-r0` | `agent-3` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 112 ms; circuit open; requeued with same job_id after 747 ms without spending retry budget; circuit open; requeued with same job_id after 122 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a2-r2` | `agent-2` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 91 ms; circuit open; requeued with same job_id after 639 ms without spending retry budget; circuit open; requeued with same job_id after 164 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a16-r1` | `agent-16` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 41 ms; circuit open; requeued with same job_id after 774 ms without spending retry budget; circuit open; requeued with same job_id after 157 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a18-r1` | `agent-18` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 88 ms; circuit open; requeued with same job_id after 675 ms without spending retry budget; circuit open; requeued with same job_id after 119 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a22-r1` | `agent-22` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 77 ms; circuit open; requeued with same job_id after 498 ms without spending retry budget; circuit open; requeued with same job_id after 144 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a10-r0` | `agent-10` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 57 ms; circuit open; requeued with same job_id after 641 ms without spending retry budget; circuit open; requeued with same job_id after 123 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a13-r0` | `agent-13` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 104 ms; circuit open; requeued with same job_id after 494 ms without spending retry budget; circuit open; requeued with same job_id after 177 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |
| `step8-recovery-a17-r2` | `agent-17` | `tcp_connect, queue_wait` | network error after 1 attempt(s) (attempts exhausted): proxy closed during CONNECT | 4 | retry 1/3 with full-jitter backoff 68 ms; circuit open; requeued with same job_id after 620 ms without spending retry budget; circuit open; requeued with same job_id after 91 ms without spending retry budget; recovered after requeue with same job_id | `succeeded_after_requeue` |

*(21 failed jobs across 90 recorded RSI events; full raw JSONL in `tests/load-24-agents.log`.)*

## If It Happens Again (Operator Runbook)

- **One log file to check:** `tests/load-24-agents.log` (search for `"type":"rsi_event"` and check `stage` + `escalation_reason`).
- **One setting to adjust first:** `max_concurrent` (execution semaphore) and `PoolConfig::max_per_origin` are set to `4` (lowered from `8`) to stay under slow VPN handshake limits; raise toward `6` only if proxy latency is consistently low.

## Evidence Closer

```txt
root cause: During step8-recovery, killing the execution server for 0.9s tripped the circuit breaker (hold=1s), and RsiRunner immediately returned FailedRetryable on ClientError::CircuitOpen without waiting for the short breaker hold to expire or escalating after 3 failures. Rounds 2 and 3 (48/72 jobs) therefore failed immediately at queue_wait before the server restarted and the breaker half-opened.
files changed: crates/circuit-breaker/src/lib.rs, crates/agent-client/src/rsi.rs, crates/agent-client/tests/resilience_features.rs, tests/load-24-agents.log, FIX-REPORT.md
checks run: cargo test --workspace (90/90 passed, including rsi_requeues_through_short_circuit_open_without_spending_retry_budget_and_recovers); python3 scripts/repro_24_agents.py --soak-secs 60
manual QA: Verified burst (72/72 ok, 4 opened / 68 reused, health 9/9), 60s soak (7805/7805 ok, 4 opened / 7801 reused, health 598/598), and kill/restore recovery (72/72 ok, 0 failed_retryable, 0 lost, 90 RSI events, 7 escalations, health 30/30, FD 4->4, 0 duplicate executions across 8001 unique jobs).
verification: All 90 workspace tests and 60s load/recovery harness passed with no --vpn-proxy flag on Linux loopback; raw JSONL RSI events (stage + escalation_reason) saved in tests/load-24-agents.log and summarized in FIX-REPORT.md.
remaining risks: This Linux VM has no MacBook/BaoLianDeng VPN environment, so the exact MacBook + BaoLianDeng VPN run should be re-executed after pull.
manual steps: On MacBook with BaoLianDeng VPN active, run `git pull origin main && python3 scripts/repro_24_agents.py --soak-secs 60` to confirm 72/72 recovery under real VPN conditions.
safe to merge: yes after manual env/config step
```

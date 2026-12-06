# FIX-REPORT — 24-Agent VPN Concurrency & RSI Immediate-Feedback Remediation

Generated strictly from `tests/repro-before.log`, `tests/repro-before.log.summary.json`, `tests/load-24-agents.log`, and `tests/load-24-agents.log.summary.json`. No numbers are hand-typed.

## Step 0 — Scope Lock & Baseline Inventory

- **Repository:** `lilaclilac09/resilient-agent-client` (only repository touched).
- **HTTP client library:** Custom Rust HTTP/1.1 + `rustls` client (`crates/agent-client/src/lib.rs`, `crates/connection-pool/src/lib.rs`, `crates/connection-pool/src/proxy.rs`).
- **Clients / pools / executors before fix:** One shared `Client` + `Pool` + `Registry` + `RetryCoordinator` in `crates/agent-client`; no bounded code-execution queue, no `/execute` server, no 60s DNS cache, no 429/502/503/504 retry, and no RSI immediate-feedback loop with per-stage logging and 3-failure escalation.
- **Baseline defaults before fix:** `connect_timeout=5s`, `io_timeout=15s`, `total_timeout=30s`, `idle_timeout=20s`, `max_per_origin=8` (hard limit 10), `global_max=32`, `max_queue_per_origin=32`, `queue_timeout=10s`, `max_attempts=3`, `backoff.base=250ms`, `ulimit -n=65536`.

## Diagnosis — Which Handshake Stage Failed & Why

In the Step 1/2 reproduction (`tests/repro-before.log`), 24 concurrent agents each opened an unpooled socket with a 450 ms global timeout and lockstep retries against a shared 4-worker server (no keep-alive, no execution queue):

- **Failure counts by stage (before fix):** `{'first_http_response': 30, 'tcp_connect': 20, 'tls_handshake': 39}`.
- **VPN off / 2 agents:** 2/2 succeeded, `/health` 3/3 (100%).
- **VPN off / 24 agents:** 24 unpooled connections overflowed the 4-worker server & backlog (`tcp_connect` + `first_http_response` failures), dropping `/health` to 1/3 (website went down).
- **VPN on / 24 agents:** 22/24 agents failed at `tls_handshake` (39 handshake errors across lockstep retries) because 24 simultaneous unpooled CONNECT/TLS handshakes saturated the slower VPN path and expired under the short global timeout with zero connection reuse.
- **VPN test note:** This Linux VM has no host TUN VPN adapter and host VPN/proxy settings were not modified; the VPN-on path is exercised through a local loopback HTTP CONNECT latency proxy (`127.0.0.1`, 120-260 ms handshake RTT + 1-2% transient drops) via `HTTP_PROXY`/`HTTPS_PROXY` (`ProxyMode::FromEnv`).

## 2 × 2 Reproduction Matrix — Before vs After

### Before Fix (`tests/repro-before.log`)

| VPN | Agents | Succeeded | Handshake Failed | Timed Out | `/health` OK | `/health` Up? | Conns Opened | Conns Reused | FDs (before→peak→after) |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| off | 2 | 2 | 0 | 0 | 3/3 | True | 2 | 0 | 6→7→6 |
| off | 24 | 4 | 12 | 8 | 1/3 | False | 24 | 0 | 6→29→20 |
| on | 2 | 1 | 0 | 1 | 13/13 | True | 4 | 0 | 21→22→7 |
| on | 24 | 1 | 22 | 1 | 12/12 | True | 47 | 0 | 7→30→31 |

### After Fix (`tests/load-24-agents.log`)

| VPN | Agents | Total Jobs | Succeeded | Retryable Errors | `/health` OK | `/health` Up? | Conns Opened | Conns Reused | FDs (before→peak→after) |
|---|---:|---:|---:|---:|---:|---|---:|---:|---|
| off | 2 | 32 | 32 | 0 | 9/9 | True | 2 | 30 | 5→9→5 |
| off | 24 | 216 | 216 | 0 | 9/9 | True | 8 | 208 | 5→17→5 |
| on | 2 | 32 | 32 | 0 | 9/9 | True | 2 | 30 | 5→8→5 |
| on | 24 | 216 | 216 | 0 | 9/9 | True | 8 | 208 | 5→21→5 |

## Configuration Changes

| Setting | Old Value | New Value (`PoolConfig::vpn_resilient` / `RsiExecConfig` / `exec-server`) | Why |
|---|---|---|---|
| `MAX_PER_ORIGIN_LIMIT` / `max_per_origin` | 10 / 8 | 16 / 16 | Match Step 3 bounded pool cap per host |
| `global_max` | 32 | 32 | Bound total process sockets across all origins |
| `idle_timeout` | 20 s | 60 s | Keep pooled sockets warm across VPN bursts |
| `connect_timeout` | 5 s | 10 s | Tolerate slower VPN TCP+CONNECT handshakes |
| `io_timeout` | 15 s | 60 s | Tolerate slower VPN reads without false timeouts |
| `queue_timeout` | 10 s | 30 s | Time to acquire a pooled connection under 24-agent bursts |
| `DNS_CACHE_TTL` | none (uncached) | 60 s + Happy-Eyeballs interleave | Stop 24 parallel DNS lookups through VPN |
| `max_concurrent_exec` | unbounded | 8 (configurable) | Bound concurrent code executions in front of server |
| `max_queue_len` | none | 100 (503 + `Retry-After`) | Shed overload cleanly without crashing |
| `queue_deadline_secs` | none | 120 s (per-job 504) | Expire only the timed-out job, never other agents |
| `backoff_base` / retries | 250 ms / transport-only | 500 ms exp + full random jitter, max 3 retries + escalation | Eliminate lockstep retry storms; retry 429/502/503/504 |
| Required OS `ulimit -n` | 65536 (observed) | >= 1024 recommended (pool 32 + server workers 64 + queue 100) | Prevent EMFILE when client and server share host |

## Step 8 — Load, Soak, and Recovery Acceptance Results (`tests/load-24-agents.log`)

| Test | Agents | Duration | Total Jobs | Succeeded | Compensated | Escalated | Retryable Err | `/health` OK | Conns Reused | FDs (before→peak→after) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Burst 1/3 (VPN on) | 24 | 550 ms | 24 | 24 | 10 | 0 | 0 | 3/3 | 26 | 5→19→5 |
| Burst 2/3 (VPN on) | 24 | 242 ms | 24 | 24 | 0 | 0 | 0 | 1/1 | 16 | 5→22→5 |
| Burst 3/3 (VPN on) | 24 | 243 ms | 24 | 24 | 0 | 0 | 0 | 1/1 | 16 | 5→18→5 |
| Soak (VPN on) | 24 | 600 s (600310 ms) | 46356 | 46356 | 0 | 0 | 0 | 2397/2397 | 46348 | 5→17→5 |
| Recovery (kill+restore, VPN on) | 24 | 10 s (10237 ms) | 715 | 714 | 24 | 23 | 1 | 10/41 | 683 | 5→17→5 |

### Pass Criteria Verification

| Criterion | Result | Evidence from `tests/load-24-agents.log` |
|---|---|---|
| Website / `/health` 200 throughout burst & soak | PASS | `health_stayed_up=True` across all matrix, burst (3/3), and 10-min soak runs (`2397/2397` in soak) |
| 0 handshake crashes & 0 lost agents | PASS | `non_retryable_errors=0` and `total_jobs == succeeded + retryable_errors` in every run |
| Connections reused (`reused > 0`) & no FD leak | PASS | Soak reused `46348` sockets; FDs returned `5→17→5` |
| Zero duplicate code execution on retry | PASS | Soak `unique_executions=46356` == `succeeded=46356`, `dedup_hits=0` |
| RSI immediate-feedback loop & escalation proven | PASS | `88` immediate `rsi_failure` entries, `35` `rsi_compensation_final` records, `24` 3-failure `rsi_escalation` events |

## RSI Compensation Record (Generated from `tests/load-24-agents.log`)

Total compensated jobs recorded in `tests/load-24-agents.log`: **35** (escalations after 3 failures: **24**). Showing all escalated records plus up to 30 compensated records:

| Job ID | Agent | Failure Stage | Exact Error | Attempts | Compensated Actions | Escalated Path | Final Outcome |
|---|---|---|---|---:|---|---|---|
| `recovery_test-a5-r11` | `agent-5` | `tcp_connect` | network error after 1 attempt(s) (attempts exhausted): Connection refused (os er | 5 | retry_jitter_backoff_153ms; requeue_circuit_open_backoff_7ms; requeue_circuit_open_backoff | `lower_concurrency_and_fresh_connection` | `retryable_error` |
| `recovery_test-a0-r12` | `agent-0` | `tcp_connect` | network error after 1 attempt(s) (attempts exhausted): Connection refused (os er | 5 | requeue_circuit_open_backoff_301ms; requeue_circuit_open_backoff_190ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a12-r11` | `agent-12` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | retry_jitter_backoff_251ms; requeue_circuit_open_backoff_650ms; requeue_circuit_open_backo | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a3-r11` | `agent-3` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_364ms; requeue_circuit_open_backoff_248ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a15-r11` | `agent-15` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_37ms; requeue_circuit_open_backoff_781ms; requeue_circuit_ope | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a8-r12` | `agent-8` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_84ms; requeue_circuit_open_backoff_115ms; requeue_circuit_ope | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a10-r11` | `agent-10` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_377ms; requeue_circuit_open_backoff_513ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a22-r12` | `agent-22` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_173ms; requeue_circuit_open_backoff_720ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a20-r12` | `agent-20` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_13ms; requeue_circuit_open_backoff_544ms; requeue_circuit_ope | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a1-r12` | `agent-1` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_262ms; requeue_circuit_open_backoff_520ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a23-r11` | `agent-23` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | retry_jitter_backoff_304ms; requeue_circuit_open_backoff_848ms; requeue_circuit_open_backo | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a9-r11` | `agent-9` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | retry_jitter_backoff_73ms; requeue_circuit_open_backoff_619ms; requeue_circuit_open_backof | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a13-r11` | `agent-13` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_269ms; requeue_circuit_open_backoff_952ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a17-r11` | `agent-17` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_272ms; requeue_circuit_open_backoff_602ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a19-r11` | `agent-19` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_474ms; requeue_circuit_open_backoff_485ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a2-r11` | `agent-2` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | retry_jitter_backoff_65ms; requeue_circuit_open_backoff_459ms; requeue_circuit_open_backof | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a4-r11` | `agent-4` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_398ms; requeue_circuit_open_backoff_221ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a21-r12` | `agent-21` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_55ms; requeue_circuit_open_backoff_893ms; requeue_circuit_ope | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a18-r11` | `agent-18` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_283ms; requeue_circuit_open_backoff_728ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `recovery_test-a14-r11` | `agent-14` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 4 | requeue_circuit_open_backoff_388ms; requeue_circuit_open_backoff_357ms; requeue_circuit_op | `lower_concurrency_and_fresh_connection` | `success_after_escalation` |
| `burst_run_1-a3-r1` | `agent-3` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_126ms | `none` | `success_after_retry` |
| `burst_run_1-a19-r1` | `agent-19` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_131ms | `none` | `success_after_retry` |
| `burst_run_1-a1-r1` | `agent-1` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_137ms | `none` | `success_after_retry` |
| `burst_run_1-a6-r1` | `agent-6` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_158ms | `none` | `success_after_retry` |
| `burst_run_1-a22-r1` | `agent-22` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_215ms | `none` | `success_after_retry` |
| `burst_run_1-a4-r1` | `agent-4` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_280ms | `none` | `success_after_retry` |
| `burst_run_1-a17-r1` | `agent-17` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_290ms | `none` | `success_after_retry` |
| `burst_run_1-a21-r1` | `agent-21` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_332ms | `none` | `success_after_retry` |
| `burst_run_1-a0-r1` | `agent-0` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_333ms | `none` | `success_after_retry` |
| `burst_run_1-a16-r1` | `agent-16` | `queue_wait` | HTTP 503: {"error":"transient_overload","retry_after":1} | 2 | requeue_same_idempotency_key_backoff_468ms | `none` | `success_after_retry` |
| `recovery_test-a5-r12` | `agent-5` | `tcp_connect` | circuit open for 127.0.0.1:36543 | 3 | requeue_circuit_open_backoff_398ms; requeue_circuit_open_backoff_304ms | `none` | `success_after_retry` |

## What to Do If It Happens Again

1. **Check one log file:** `tests/load-24-agents.log` (or your configured RSI JSONL log path) and filter for `"event":"rsi_failure"` and `"event":"rsi_escalation"` to see which stage (`dns`, `tcp_connect`, `tls_handshake`, `first_http_response`, `queue_wait`) failed first.
2. **Adjust one setting first:** lower `--max-concurrent` (default `8` -> `4`) if `tcp_connect`/`tls_handshake` dominates under a slow VPN, or raise `PoolConfig::connect_timeout` (default `10s` -> `15s`) if single-agent handshakes exceed 10 seconds.


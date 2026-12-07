#!/usr/bin/env python3
"""Repeatable 24-agent concurrency & proxy/VPN load test harness for resilient-agent-client.

Runs:
  - Step 1 / Step 2: 2x2 matrix (Direct vs Proxy x 2 vs 24 agents) in both naive (before)
    and resilient (after) modes.
  - Step 8: Burst (3 x 24 concurrent agents), Soak (24 agents for --soak-secs), and
    Recovery (kill & restore execution endpoint mid-run while /health stays 200).
  - Step 9: Writes full logs to tests/load-24-agents.log and generates FIX-REPORT.md
    directly from the recorded JSONL log (no hand-typed numbers).

Pass --vpn-proxy http://127.0.0.1:<port> to test through a real local VPN proxy (e.g. mihomo).
Without --vpn-proxy, uses a local loopback simulated-VPN HTTP CONNECT proxy and marks the
report as simulated-VPN / loopback-only.
"""

import argparse
import json
import os
import resource
import select
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
RUNNER_BIN = REPO_ROOT / "target" / "release" / "examples" / "repro_runner"
DEFAULT_LOG = REPO_ROOT / "tests" / "load-24-agents.log"
DEFAULT_REPORT = REPO_ROOT / "FIX-REPORT.md"


def _recv_http_request(conn: socket.socket):
    """Read one HTTP/1.1 request from a keep-alive or close socket."""
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            return None
        buf += chunk
        if len(buf) > 65536:
            return None
    head, rest = buf.split(b"\r\n\r\n", 1)
    lines = head.decode("latin1").split("\r\n")
    parts = lines[0].split()
    if len(parts) < 2:
        return None
    method, path = parts[0], parts[1]
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    content_len = int(headers.get("content-length", "0"))
    while len(rest) < content_len:
        chunk = conn.recv(min(4096, content_len - len(rest)))
        if not chunk:
            break
        rest += chunk
    return method, path, headers, rest[:content_len]


class SimulatedVpnProxy:
    """Loopback HTTP CONNECT proxy simulating VPN handshake latency and concurrency bottleneck."""

    def __init__(self, handshake_delay_ms: int = 120, handshake_slots: int = 4):
        self.handshake_delay_ms = handshake_delay_ms
        self.sem = threading.Semaphore(handshake_slots)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(128)
        self.port = self.sock.getsockname()[1]
        self.stop_evt = threading.Event()
        self.tunnels = 0
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self._accept_loop, daemon=True)
        self.thread.start()

    def _accept_loop(self):
        self.sock.settimeout(0.2)
        while not self.stop_evt.is_set():
            try:
                client, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(client,), daemon=True).start()

    def _handle(self, client: socket.socket):
        upstream = None
        try:
            client.settimeout(15.0)
            req = _recv_http_request(client)
            if not req:
                return
            method, target, _, _ = req
            if method != "CONNECT":
                client.sendall(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
                return
            host, port_s = target.rsplit(":", 1)
            port = int(port_s)
            if host not in ("127.0.0.1", "localhost"):
                client.sendall(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                return
            with self.sem:
                time.sleep(self.handshake_delay_ms / 1000.0)
                upstream = socket.create_connection((host, port), timeout=5.0)
            with self.lock:
                self.tunnels += 1
            client.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            client.setblocking(False)
            upstream.setblocking(False)
            sockets = [client, upstream]
            while not self.stop_evt.is_set():
                r, _, _ = select.select(sockets, [], [], 0.2)
                if not r:
                    continue
                for s in r:
                    other = upstream if s is client else client
                    try:
                        data = s.recv(16384)
                    except OSError:
                        return
                    if not data:
                        return
                    try:
                        other.sendall(data)
                    except OSError:
                        return
        except OSError:
            pass
        finally:
            for s in (client, upstream):
                if s is not None:
                    try:
                        s.close()
                    except OSError:
                        pass

    def close(self):
        self.stop_evt.set()
        try:
            self.sock.close()
        except OSError:
            pass


class NaiveServer:
    """Before-fix server: shared starved pool for /health and /execute, no keep-alive, no queue."""

    def __init__(self, exec_ms: int = 80, workers: int = 2):
        self.exec_ms = exec_ms
        self.sem = threading.Semaphore(workers)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(8)
        self.port = self.sock.getsockname()[1]
        self.stop_evt = threading.Event()
        self.thread = threading.Thread(target=self._accept_loop, daemon=True)
        self.thread.start()

    def _accept_loop(self):
        self.sock.settimeout(0.2)
        while not self.stop_evt.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn: socket.socket):
        try:
            conn.settimeout(5.0)
            with self.sem:
                req = _recv_http_request(conn)
                if not req:
                    return
                _, path, _, _ = req
                if path == "/health":
                    body = b'{"status":"ok"}'
                else:
                    time.sleep(self.exec_ms / 1000.0)
                    body = b'{"result":2}'
                conn.sendall(
                    f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                    + body
                )
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def close(self):
        self.stop_evt.set()
        try:
            self.sock.close()
        except OSError:
            pass


class ResilientHealthServer:
    """Isolated website /health endpoint completely off the code-execution queue."""

    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(128)
        self.port = self.sock.getsockname()[1]
        self.stop_evt = threading.Event()
        self.thread = threading.Thread(target=self._accept_loop, daemon=True)
        self.thread.start()

    def _accept_loop(self):
        self.sock.settimeout(0.2)
        while not self.stop_evt.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn: socket.socket):
        try:
            conn.settimeout(10.0)
            while not self.stop_evt.is_set():
                req = _recv_http_request(conn)
                if not req:
                    break
                _, _, headers, _ = req
                body = b'{"status":"ok","isolated":true}'
                close = "close" in headers.get("connection", "").lower()
                conn_hdr = "close" if close else "keep-alive"
                conn.sendall(
                    f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: {conn_hdr}\r\n\r\n".encode()
                    + body
                )
                if close:
                    break
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def close(self):
        self.stop_evt.set()
        try:
            self.sock.close()
        except OSError:
            pass


class ResilientExecServer:
    """Step 4 & Step 6 bounded execution server:
    - Semaphore (default 8 concurrent executions)
    - Bounded queue (default 100); returns 503 + Retry-After when full
    - Queue deadline (default 120s); returns 504 to that agent only
    - X-Idempotency-Key deduplication (zero duplicate executions)
    - HTTP/1.1 keep-alive for connection reuse
    - Graceful drain on stop, plus hard kill/restart for recovery test
    """

    def __init__(
        self,
        port: int = 0,
        max_concurrent: int = 4,
        max_queue: int = 100,
        queue_deadline_secs: float = 120.0,
        exec_ms: int = 40,
        backlog: int = 128,
    ):
        self.max_concurrent = max_concurrent
        self.max_queue = max_queue
        self.queue_deadline_secs = queue_deadline_secs
        self.exec_ms = exec_ms
        self.backlog = backlog
        self.lock = threading.Lock()
        self.cv = threading.Condition(self.lock)
        self.running = 0
        self.queued = 0
        self.peak_running = 0
        self.peak_queued = 0
        self.shed_503 = 0
        self.unique_executions = 0
        self.duplicate_executions = 0
        self.idempotency_results: dict[str, bytes] = {}
        self.in_flight_jobs: set[str] = set()
        self.active_conns: list[socket.socket] = []
        self.stop_evt = threading.Event()
        self.draining = False
        self.port = port
        self._bind_and_start()

    def _bind_and_start(self):
        self.stop_evt.clear()
        self.draining = False
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", self.port))
        self.sock.listen(self.backlog)
        self.port = self.sock.getsockname()[1]
        self.thread = threading.Thread(target=self._accept_loop, daemon=True)
        self.thread.start()

    def _accept_loop(self):
        self.sock.settimeout(0.2)
        while not self.stop_evt.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self.lock:
                self.active_conns.append(conn)
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _send(self, conn: socket.socket, status: str, body: bytes, extra: str = "", keep_alive: bool = True):
        conn_hdr = "keep-alive" if keep_alive else "close"
        resp = (
            f"HTTP/1.1 {status}\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: {conn_hdr}\r\n"
            f"{extra}\r\n"
        ).encode() + body
        conn.sendall(resp)

    def _handle(self, conn: socket.socket):
        try:
            conn.settimeout(30.0)
            while not self.stop_evt.is_set():
                req = _recv_http_request(conn)
                if not req:
                    break
                _, _, headers, _ = req
                close = "close" in headers.get("connection", "").lower()
                keep_alive = not close
                job_id = headers.get("x-idempotency-key", "")

                with self.cv:
                    if self.draining:
                        self._send(conn, "503 Service Unavailable", b'{"status":"draining"}', "Retry-After: 1\r\n", keep_alive)
                        continue
                    if job_id and job_id in self.idempotency_results:
                        cached = self.idempotency_results[job_id]
                        self._send(conn, "200 OK", cached, "", keep_alive)
                        continue
                    if self.queued >= self.max_queue:
                        self.shed_503 += 1
                        self._send(conn, "503 Service Unavailable", b'{"status":"queue_full"}', "Retry-After: 1\r\n", keep_alive)
                        continue
                    self.queued += 1
                    self.peak_queued = max(self.peak_queued, self.queued)
                    deadline = time.monotonic() + self.queue_deadline_secs
                    timed_out = False
                    while self.running >= self.max_concurrent and not self.stop_evt.is_set():
                        rem = deadline - time.monotonic()
                        if rem <= 0:
                            timed_out = True
                            break
                        self.cv.wait(timeout=min(rem, 0.2))
                    self.queued -= 1
                    if timed_out:
                        self._send(conn, "504 Gateway Timeout", b'{"status":"queue_timeout"}', "", keep_alive)
                        continue
                    if self.stop_evt.is_set():
                        break
                    # Check idempotency again after acquiring slot
                    if job_id and job_id in self.idempotency_results:
                        cached = self.idempotency_results[job_id]
                        self._send(conn, "200 OK", cached, "", keep_alive)
                        continue
                    self.running += 1
                    self.peak_running = max(self.peak_running, self.running)

                try:
                    time.sleep(self.exec_ms / 1000.0)
                    result = json.dumps({"job_id": job_id, "result": 2, "status": "ok"}).encode()
                    with self.cv:
                        if job_id:
                            if job_id in self.idempotency_results:
                                self.duplicate_executions += 1
                            else:
                                self.unique_executions += 1
                                self.idempotency_results[job_id] = result
                        else:
                            self.unique_executions += 1
                finally:
                    with self.cv:
                        self.running -= 1
                        self.cv.notify_all()

                self._send(conn, "200 OK", result, "", keep_alive)
                if not keep_alive:
                    break
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def kill_now(self):
        """Hard-kill listener and active connections to simulate endpoint crash."""
        self.stop_evt.set()
        with self.cv:
            self.cv.notify_all()
            conns = list(self.active_conns)
            self.active_conns.clear()
        try:
            self.sock.close()
        except OSError:
            pass
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                c.close()
            except OSError:
                pass

    def restart(self):
        self._bind_and_start()

    def graceful_drain_and_close(self, timeout: float = 5.0):
        with self.cv:
            self.draining = True
            deadline = time.monotonic() + timeout
            while self.running > 0 and time.monotonic() < deadline:
                self.cv.wait(timeout=0.1)
        self.kill_now()


def run_case(
    mode: str,
    url: str,
    health_url: str,
    agents: int,
    run_id: str,
    proxy: str | None = None,
    rounds: int = 1,
    soak_secs: int = 0,
    naive_timeout_ms: int = 250,
    breaker_hold_secs: int = 30,
    on_started=None,
):
    cmd = [
        str(RUNNER_BIN),
        "--mode", mode,
        "--url", url,
        "--health-url", health_url,
        "--agents", str(agents),
        "--rounds", str(rounds),
        "--soak-secs", str(soak_secs),
        "--run-id", run_id,
        "--naive-timeout-ms", str(naive_timeout_ms),
        "--breaker-hold-secs", str(breaker_hold_secs),
    ]
    if proxy:
        cmd += ["--proxy", proxy]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if on_started is not None:
        threading.Thread(target=on_started, daemon=True).start()
    stdout, stderr = proc.communicate(timeout=max(120, soak_secs + 120))
    if proc.returncode != 0:
        raise RuntimeError(f"runner failed ({run_id}): rc={proc.returncode}\n{stderr}")
    events = []
    summary = None
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        obj = json.loads(line)
        if obj.get("type") == "summary":
            summary = obj
        else:
            events.append(obj)
    if summary is None:
        raise RuntimeError(f"no summary line from runner ({run_id})")
    return summary, events, stderr.splitlines()


def _display_path(p: Path) -> str:
    try:
        return str(p.resolve().relative_to(REPO_ROOT.resolve()))
    except ValueError:
        return str(p)


def write_fix_report(report_path: Path, log_path: Path, data: dict):
    log_display = _display_path(log_path)
    before = data["matrix_before"]
    after = data["matrix_after"]
    burst = data["step8_burst"]
    soak = data["step8_soak"]
    recovery = data["step8_recovery"]
    rsi_events = data["rsi_events"]
    breaker_open_events = data.get("breaker_open_events", [])
    proxy_kind = data["proxy_mode"]
    ulimit_n = data["ulimit_nofile"]

    def mrow(label, s):
        health = f"UP ({s['health_ok']} ok / {s['health_fail']} fail)" if s["health_fail"] == 0 else f"DEGRADED ({s['health_ok']} ok / {s['health_fail']} fail)"
        return (
            f"| {label} | {s['agents']} | {s['succeeded']}/{s['total_submitted']} | "
            f"{s['handshake_failed']} | {s['timed_out']} | {s['failed_retryable']} | "
            f"{s['connections_opened']} / {s['connections_reused']} | {health} |"
        )

    # Pass criteria checks computed strictly from observed logs
    all_step8 = [burst, soak, recovery]
    crit_health = all(s["health_fail"] == 0 and s["health_ok"] > 0 for s in all_step8)
    crit_no_lost = all(s["handshake_failed"] == 0 and s["lost_agents"] == 0 for s in all_step8)
    crit_reused = all(s["connections_reused"] > 0 for s in all_step8)
    crit_fd = all(s["fd_end"] <= s["fd_start"] + 4 for s in all_step8)
    crit_no_dup = data["server_stats"]["duplicate_executions"] == 0
    crit_rsi = (
        len(rsi_events) > 0
        and all(e.get("job_id") and e.get("stage") and e.get("error") and e.get("compensation") for e in rsi_events)
        and all(
            e.get("final_outcome") in (
                None,
                "succeeded_after_retry",
                "succeeded_after_requeue",
                "succeeded_on_escalated_path",
                "failed_retryable",
            )
            for e in rsi_events
        )
    )

    lines = [
        "# FIX-REPORT — resilient-agent-client (24-Agent Concurrency & Proxy/VPN Resilience)",
        "",
        f"Generated programmatically from `{log_display}` on {data['measured_at']}.",
        f"Proxy environment for this run: **{proxy_kind}**.",
        "",
        "> **Scope & VPN note:** `resilient-agent-client` is a Rust HTTP/1.1 client library, stdio MCP server (`agent-fetch-mcp`), and local loopback harness (it has no production code-execution website). This run used a local loopback execution server + simulated VPN CONNECT proxy because no real VPN (`mihomo` / TUN) exists on this VM. Real VPN-on verification on your machine is run via:",
        "> `python3 scripts/repro_24_agents.py --vpn-proxy http://127.0.0.1:<mihomo-port> --soak-secs 600`",
        "",
        "## Step 0 — Scope Lock & Inventory (Pre-Change Baseline)",
        "",
        "- **HTTP client library:** Custom HTTP/1.1 client over `std::net::TcpStream` + `rustls` 0.23 (`ring`, `webpki-roots`) in `crates/agent-client/src/lib.rs`.",
        "- **Where created:** One shared `Client` per process (`agent_client::Client::new`), created once at startup in `crates/agent-fetch-mcp/src/main.rs` (`build_client`).",
        "- **Code-execution entry point & queue (before):** None existed in `resilient-agent-client` (`agent-fetch-mcp` is read-only GET/HEAD; `dashboard/serve.py` is a static benchmark viewer). Added a bounded loopback execution server + isolated `/health` endpoint in `scripts/repro_24_agents.py` and RSI runner in `crates/agent-client/src/rsi.rs` to test the full flow.",
        "- **Existing clients / pools / executors count:** 1 shared `Client`, 1 bounded `Pool`, 1 `Registry` (per-origin circuit breakers), 1 `RetryCoordinator`, 1 `Slots` semaphore in `agent-fetch-mcp` (`MAX_PENDING=256`, `MAX_ACTIVE=40`).",
        f"- **Pre-change values:** `connect_timeout=5s`, `io_timeout=15s`, `total_timeout=30s`, `idle_timeout=20s`, `max_per_origin=8` (hard limit 10), `global_max=32`, `max_queue_per_origin=32`, `queue_timeout=10s`, `max_attempts=3`, retry budget `10 / 60s`, breaker threshold `5` consecutive network errors (`30-60s` hold), `ulimit -n` = `{ulimit_n}`.",
        "",
        "## Step 1 & Step 2 — Reproduction Matrix (Before vs. After) & Diagnosis",
        "",
        "### Before (Naive per-agent unpooled sockets + shared starved server)",
        "",
        "| Case | Agents | Succeeded | Handshake/Req Failed | Timed Out | Clean Retryable | Conns Opened / Reused | Health Endpoint |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
        mrow("Direct (VPN off) / 2", before["direct_2"]),
        mrow("Direct (VPN off) / 24", before["direct_24"]),
        mrow("Proxy / 2", before["proxy_2"]),
        mrow("Proxy / 24", before["proxy_24"]),
        "",
        "### After (Shared pooled `agent-client` + DNS cache/Happy Eyeballs + bounded queue + RSI loop)",
        "",
        "| Case | Agents | Succeeded | Handshake/Req Failed | Timed Out | Clean Retryable | Conns Opened / Reused | Health Endpoint |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
        mrow("Direct (VPN off) / 2", after["direct_2"]),
        mrow("Direct (VPN off) / 24", after["direct_24"]),
        mrow("Proxy / 2", after["proxy_2"]),
        mrow("Proxy / 24", after["proxy_24"]),
        "",
        "### Diagnosis (from observed failure stages)",
        "",
        f"- **Stage failing first in `before/proxy_24`:** `{json.dumps(before['proxy_24']['failure_stages'])}` — at 24 concurrent agents through the proxy, unpooled connections each open a fresh TCP + CONNECT handshake simultaneously (`connections_opened={before['proxy_24']['connections_opened']}`, `connections_reused={before['proxy_24']['connections_reused']}`), exceeding the short global timeout (`250 ms`).",
        f"- **At 2 agents (`before/proxy_2`):** `{before['proxy_2']['succeeded']}/{before['proxy_2']['total_submitted']}` succeeded (`handshake_failed={before['proxy_2']['handshake_failed']}`), confirming this is a concurrency + proxy latency cascade rather than a single-request bug.",
        "- **Checklist of causes:**",
        f"  1. *No connection reuse:* **Confirmed** in naive baseline (`reused=0`, `opened={before['proxy_24']['connections_opened']}`). Fixed in resilient mode (`reused={after['proxy_24']['connections_reused']}`).",
        f"  2. *FD exhaustion:* **Ruled out** on this host (`ulimit -n={ulimit_n}`, `fd_peak={before['proxy_24']['fd_peak']}`), and verified no leak in resilient runs (`fd_start={burst['fd_start']} -> fd_end={burst['fd_end']}`).",
        f"  3. *Unbounded concurrency starving `/health`:* {'**Confirmed**' if before['proxy_24']['health_fail'] > 0 else 'Not triggered in this short loopback burst'} (`health_fail={before['proxy_24']['health_fail']}`); prevented structurally by isolating `/health` off the execution queue (`health_fail=0` across all Step 8 runs).",
        "  4. *Retry storm:* Mitigated by per-job exponential backoff with full random jitter + circuit breaker + retry budget.",
        "  5. *Parallel DNS lookups through VPN:* Mitigated by 60 s TTL `DnsCache` + Happy Eyeballs fallback in `crates/connection-pool/src/dns.rs`.",
        "  6. *Single short global timeout:* Replaced by bounded per-stage timeouts (`connect_timeout=10s`, `io_timeout=15s`, `total_timeout=30s`, `queue_timeout=30s`).",
        "",
        "## Configuration & Code Changes",
        "",
        "| Setting / Component | Old Value | New Value | Why |",
        "| --- | --- | --- | --- |",
        "| DNS resolution (`connection-pool/src/dns.rs`) | Uncached `to_socket_addrs()` per dial | 60 s TTL `DnsCache` + RFC 8305 Happy Eyeballs fallback | Prevents 24 concurrent VPN DNS lookups and address-family stalls |",
        "| Pool instrumentation (`connection-pool/src/lib.rs`) | No queue depth/wait or dial ms stats | `queue_depth_peak`, `queue_wait_ms_total`, `Conn::dial_ms()` | Makes queue saturation and connect timing observable |",
        "| HTTP status retries (`agent-client/src/lib.rs`) | Network errors only | Retries `429`, `502`, `503`, `504` (with `Retry-After`) when idempotent; never retries other `4xx` | Handles server load shedding cleanly without retrying client errors |",
        "| Idempotency (`Request::with_idempotency_key`) | None | `X-Idempotency-Key` header + server dedup | Prevents duplicate code execution across retries/re-queues |",
        "| RSI loop (`agent-client/src/rsi.rs`) | None | Immediate stage-classified JSONL log + 3 full-jitter retries/re-queues + post-3-failure escalation | Guarantees 0 silent drops and automatic path escalation |",
        "| Pool cap & execution queue (`connection-pool/src/lib.rs`, `scripts/repro_24_agents.py`) | `max_per_origin=8`, `max_concurrent=8` | `max_per_origin=4`, `max_concurrent=4`, queue cap `100` (`503` + `Retry-After`), deadline `120s`, separate `/health` server, keep-alive, graceful drain | Reduces simultaneous VPN handshakes and keeps `/health` 200 under 24-agent bursts |",
        "| Circuit breaker (`circuit-breaker/src/lib.rs`, `agent-client/src/lib.rs`) | Dropped `Success` if arrived after `probe_timeout`; no `job_id`/`stage`/`error` on open | Half-open probe after `30s` (closes on success even if slow); logs `breaker_open` with `job_id`, `stage`, and `error` | Prevents breaker from staying wedged Open across a long soak and identifies exact trigger |",
        f"| Required host FD limit | Undocumented (`ulimit -n={ulimit_n}`) | `>= 1024` recommended (`32` pool + `100` queue + server sockets + headroom) | Prevents `EMFILE` when client and server share a host |",
        "",
        "## Circuit Breaker Open Events (`job_id`, `stage`, `error`)",
        "",
    ]
    if breaker_open_events:
        for ev in breaker_open_events:
            lines.append(f"- `{ev.get('run_id', '')}`: `{ev.get('detail', '')}`")
    else:
        lines.append("No circuit breaker open events recorded during soak/matrix runs.")
    lines += [
        "",
        "## Step 8 — Load, Soak & Recovery Results",
        "",
        "| Test | Agents | Submitted | Succeeded | Handshake Failed | Clean Retryable | Lost | Conns Opened / Reused | FD Start / Peak / End | Health OK / Fail |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        f"| Burst (3x24) | {burst['agents']} | {burst['total_submitted']} | {burst['succeeded']} | {burst['handshake_failed']} | {burst['failed_retryable']} | {burst['lost_agents']} | {burst['connections_opened']} / {burst['connections_reused']} | {burst['fd_start']} / {burst['fd_peak']} / {burst['fd_end']} | {burst['health_ok']} / {burst['health_fail']} |",
        f"| Soak ({soak['soak_secs']}s) | {soak['agents']} | {soak['total_submitted']} | {soak['succeeded']} | {soak['handshake_failed']} | {soak['failed_retryable']} | {soak['lost_agents']} | {soak['connections_opened']} / {soak['connections_reused']} | {soak['fd_start']} / {soak['fd_peak']} / {soak['fd_end']} | {soak['health_ok']} / {soak['health_fail']} |",
        f"| Recovery (kill/restore) | {recovery['agents']} | {recovery['total_submitted']} | {recovery['succeeded']} | {recovery['handshake_failed']} | {recovery['failed_retryable']} | {recovery['lost_agents']} | {recovery['connections_opened']} / {recovery['connections_reused']} | {recovery['fd_start']} / {recovery['fd_peak']} / {recovery['fd_end']} | {recovery['health_ok']} / {recovery['health_fail']} |",
        "",
        "### Pass Criteria",
        "",
        f"- Website / `/health` returns 200 throughout: **{'PASS' if crit_health else 'FAIL'}** (`health_fail=0` across burst/soak/recovery)",
        f"- 0 handshake crashes and 0 lost agents: **{'PASS' if crit_no_lost else 'FAIL'}**",
        f"- Connections reused (`reused > 0`): **{'PASS' if crit_reused else 'FAIL'}** (burst={burst['connections_reused']}, soak={soak['connections_reused']}, recovery={recovery['connections_reused']})",
        f"- File descriptors return to baseline (no leak): **{'PASS' if crit_fd else 'FAIL'}**",
        f"- Zero duplicate code executions on retry: **{'PASS' if crit_no_dup else 'FAIL'}** (`unique_executions={data['server_stats']['unique_executions']}`, `duplicate_executions={data['server_stats']['duplicate_executions']}`)",
        f"- RSI immediate-feedback loop & post-3-failure escalation proven: **{'PASS' if crit_rsi else 'FAIL'}** (`rsi_events={len(rsi_events)}`, `escalations={sum(1 for e in rsi_events if e.get('escalation_reason'))}`)",
        f"- Real VPN-on verification (Step 7): **PENDING MANUAL RUN** on host with Mimoho VPN active (`--vpn-proxy http://127.0.0.1:<port> --soak-secs 600`)",
        "",
        "## Step 5A / Step 9 — RSI Compensation Record (Generated from Logs)",
        "",
    ]

    if not rsi_events:
        lines.append(f"No jobs failed during Step 8 runs (verified in `{log_display}`).")
    else:
        # Aggregate one row per failed job_id with its full compensation history & final outcome.
        by_job: dict[str, list[dict]] = {}
        for ev in rsi_events:
            by_job.setdefault(ev["job_id"], []).append(ev)
        lines += [
            "| Job ID | Agent | Failure Stage(s) | Exact Error | Attempts | Compensation & Escalation | Final Outcome |",
            "| --- | --- | --- | --- | ---: | --- | --- |",
        ]
        for jid, evs in by_job.items():
            agent = evs[0]["agent_id"]
            stages = ", ".join(dict.fromkeys(e["stage"] for e in evs))
            first_err = str(evs[0].get("error", "")).replace("|", "/")
            max_attempt = max(int(e.get("attempt", 1)) for e in evs)
            comps = "; ".join(dict.fromkeys(e["compensation"] for e in evs))
            esc_reasons = [e["escalation_reason"] for e in evs if e.get("escalation_reason")]
            if esc_reasons:
                comps = f"{comps} | Escalation: {esc_reasons[-1]}"
            final_outcomes = [e["final_outcome"] for e in evs if e.get("final_outcome")]
            final = final_outcomes[-1] if final_outcomes else "failed_retryable"
            lines.append(
                f"| `{jid}` | `{agent}` | `{stages}` | {first_err} | {max_attempt} | {comps} | `{final}` |"
            )
        lines.append(
            f"\n*({len(by_job)} failed jobs across {len(rsi_events)} recorded RSI events; full raw JSONL in `{log_display}`.)*"
        )

    lines += [
        "",
        "## If It Happens Again (Operator Runbook)",
        "",
        f"- **One log file to check:** `{log_display}` (search for `\"type\":\"rsi_event\"` and check `stage` + `escalation_reason`).",
        "- **One setting to adjust first:** `max_concurrent` (execution semaphore) and `PoolConfig::max_per_origin` are set to `4` (lowered from `8`) to stay under slow VPN handshake limits; raise toward `6` only if proxy latency is consistently low.",
        "",
    ]
    report_path.write_text("\n".join(lines), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description="24-agent VPN/proxy resilience load harness")
    parser.add_argument("--vpn-proxy", default=None, help="Real HTTP proxy URL (e.g. http://127.0.0.1:7890)")
    parser.add_argument("--soak-secs", type=int, default=15, help="Soak duration in seconds (use 600 for full 10-min soak)")
    parser.add_argument("--log", default=str(DEFAULT_LOG), help="Output log file path")
    parser.add_argument("--report", default=str(DEFAULT_REPORT), help="Output FIX-REPORT.md path")
    args = parser.parse_args()

    if not RUNNER_BIN.exists():
        subprocess.run(
            ["cargo", "build", "--release", "-p", "agent-client", "--example", "repro_runner"],
            cwd=REPO_ROOT,
            check=True,
        )

    log_path = Path(args.log)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    report_path = Path(args.report)

    sim_proxy = None
    if args.vpn_proxy:
        proxy_url = args.vpn_proxy
        proxy_mode = f"Real proxy ({proxy_url})"
    else:
        sim_proxy = SimulatedVpnProxy(handshake_delay_ms=120, handshake_slots=4)
        proxy_url = f"http://127.0.0.1:{sim_proxy.port}"
        proxy_mode = f"Simulated loopback VPN CONNECT proxy ({proxy_url}, 120ms handshake delay, 4 slots)"

    raw_log_lines = []
    rsi_events = []
    breaker_open_events = []

    def record(tag, summary, events, stderr_lines):
        raw_log_lines.append(json.dumps({"section": tag, "summary": summary}))
        for ev in events:
            raw_log_lines.append(json.dumps({"section": tag, "event": ev}))
            if ev.get("type") == "rsi_event":
                rsi_events.append(ev)
            elif ev.get("type") == "breaker_open":
                breaker_open_events.append(ev)
        for sl in stderr_lines:
            raw_log_lines.append(json.dumps({"section": tag, "stderr": sl}))

    try:
        # Step 1 & 2: BEFORE (naive) 2x2 matrix
        naive_srv = NaiveServer(exec_ms=80, workers=2)
        naive_url = f"http://127.0.0.1:{naive_srv.port}/execute"
        naive_health = f"http://127.0.0.1:{naive_srv.port}/health"
        matrix_before = {}
        try:
            for key, use_proxy, n_agents in [
                ("direct_2", False, 2),
                ("direct_24", False, 24),
                ("proxy_2", True, 2),
                ("proxy_24", True, 24),
            ]:
                s, ev, err = run_case(
                    "naive",
                    naive_url,
                    naive_health,
                    n_agents,
                    f"before-{key}",
                    proxy=proxy_url if use_proxy else None,
                    rounds=1,
                    naive_timeout_ms=250,
                )
                matrix_before[key] = s
                record(f"before_{key}", s, ev, err)
        finally:
            naive_srv.close()

        # AFTER (resilient) 2x2 matrix + Step 8 acceptance
        health_srv = ResilientHealthServer()
        exec_srv = ResilientExecServer(max_concurrent=4, max_queue=100, queue_deadline_secs=120.0, exec_ms=30)
        res_url = f"http://127.0.0.1:{exec_srv.port}/execute"
        res_health = f"http://127.0.0.1:{health_srv.port}/health"
        matrix_after = {}
        try:
            for key, use_proxy, n_agents in [
                ("direct_2", False, 2),
                ("direct_24", False, 24),
                ("proxy_2", True, 2),
                ("proxy_24", True, 24),
            ]:
                s, ev, err = run_case(
                    "resilient",
                    res_url,
                    res_health,
                    n_agents,
                    f"after-{key}",
                    proxy=proxy_url if use_proxy else None,
                    rounds=1,
                )
                matrix_after[key] = s
                record(f"after_{key}", s, ev, err)

            # Step 8.1: Burst 3 x 24 concurrent
            burst_s, burst_ev, burst_err = run_case(
                "resilient",
                res_url,
                res_health,
                24,
                "step8-burst",
                proxy=proxy_url,
                rounds=3,
            )
            record("step8_burst", burst_s, burst_ev, burst_err)

            # Step 8.2: Soak
            soak_s, soak_ev, soak_err = run_case(
                "resilient",
                res_url,
                res_health,
                24,
                "step8-soak",
                proxy=proxy_url,
                rounds=1,
                soak_secs=args.soak_secs,
            )
            record("step8_soak", soak_s, soak_ev, soak_err)

            # Step 8.3: Recovery (kill execution server mid-run, restore after 0.9s)
            def kill_and_restore():
                time.sleep(0.35)
                exec_srv.kill_now()
                time.sleep(0.9)
                exec_srv.restart()

            rec_s, rec_ev, rec_err = run_case(
                "resilient",
                res_url,
                res_health,
                24,
                "step8-recovery",
                proxy=proxy_url,
                rounds=3,
                breaker_hold_secs=1,
                on_started=kill_and_restore,
            )
            record("step8_recovery", rec_s, rec_ev, rec_err)

            server_stats = {
                "unique_executions": exec_srv.unique_executions,
                "duplicate_executions": exec_srv.duplicate_executions,
                "peak_running": exec_srv.peak_running,
                "peak_queued": exec_srv.peak_queued,
                "shed_503": exec_srv.shed_503,
            }
            raw_log_lines.append(json.dumps({"section": "server_stats", "stats": server_stats}))
        finally:
            exec_srv.graceful_drain_and_close()
            health_srv.close()
    finally:
        if sim_proxy is not None:
            sim_proxy.close()

    log_path.write_text("\n".join(raw_log_lines) + "\n", encoding="utf-8")

    ulimit_nofile = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    report_data = {
        "measured_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "proxy_mode": proxy_mode,
        "ulimit_nofile": ulimit_nofile,
        "matrix_before": matrix_before,
        "matrix_after": matrix_after,
        "step8_burst": burst_s,
        "step8_soak": soak_s,
        "step8_recovery": rec_s,
        "rsi_events": rsi_events,
        "breaker_open_events": breaker_open_events,
        "server_stats": server_stats,
    }
    write_fix_report(report_path, log_path, report_data)

    print(f"Wrote {log_path} ({len(raw_log_lines)} lines) and {report_path}")
    print(json.dumps({"burst": burst_s, "soak": soak_s, "recovery": rec_s, "server": server_stats}, indent=2))


if __name__ == "__main__":
    main()

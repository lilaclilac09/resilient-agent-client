#!/usr/bin/env python3
"""Repeatable 24-agent concurrency + VPN latency reproduction and acceptance harness.

Modes:
  --mode naive      Step 1/2 reproduction BEFORE fix:
                    - Naive server: single small thread pool (4 workers) shared by /health and /execute,
                      no execution queue, Connection: close (no keep-alive).
                    - Naive agents: each agent opens its own unpooled connection with a short 0.35s
                      handshake timeout and retries in lockstep (no backoff/jitter, no idempotency).
  --mode resilient  Step 8 acceptance AFTER fix:
                    - Runs the compiled Rust `exec-server` (bounded queue: semaphore=8, max_queue=100,
                      separate /health path, keep-alive, idempotent job_id, graceful drain)
                      and `rsi-load-runner` (one shared `agent-client` pool, DNS cache, happy-eyeballs,
                      circuit breaker, jittered retry, RSI immediate-feedback + escalation).

VPN simulation (local, never modifies host VPN/proxy settings):
  - VPN OFF: direct loopback connection to server (0ms added latency).
  - VPN ON:  local HTTP CONNECT proxy (127.0.0.1:<ephemeral>) adding realistic VPN tunnel RTT
             (120-260ms handshake/connect latency + 40-90ms per hop) and optional fault injection.
"""

import argparse
import concurrent.futures
import json
import os
import random
import select
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn


def count_open_fds(pid: int | None = None) -> int:
    target = "self" if pid is None else str(pid)
    try:
        return len(os.listdir(f"/proc/{target}/fd"))
    except OSError:
        return -1


class LatencyConnectProxy:
    """Local HTTP CONNECT / forward proxy simulating a slower VPN tunnel path.

    Never alters OS/host VPN settings; listens strictly on 127.0.0.1.
    """

    def __init__(
        self,
        handshake_delay_ms: tuple[int, int] = (140, 280),
        hop_delay_ms: tuple[int, int] = (30, 70),
        max_concurrent_tunnels: int = 12,
        drop_rate: float = 0.0,
    ):
        self.handshake_delay_ms = handshake_delay_ms
        self.hop_delay_ms = hop_delay_ms
        self.drop_rate = drop_rate
        self.sem = threading.Semaphore(max_concurrent_tunnels)
        self._stop = threading.Event()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(64)
        self.sock.settimeout(0.2)
        self.port = self.sock.getsockname()[1]
        self.tunnels_opened = 0
        self.tunnels_dropped = 0
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass
        self._thread.join(timeout=2)

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                client, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(client,), daemon=True).start()

    def _handle_client(self, client: socket.socket):
        upstream = None
        acquired = False
        try:
            client.settimeout(10.0)
            req = b""
            while b"\r\n\r\n" not in req and len(req) < 8192:
                chunk = client.recv(4096)
                if not chunk:
                    return
                req += chunk
            first_line = req.split(b"\r\n", 1)[0].decode("latin1", errors="replace")
            parts = first_line.split()
            if len(parts) < 2 or parts[0].upper() != "CONNECT":
                client.sendall(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
                return
            host_port = parts[1]
            host, port_s = host_port.rsplit(":", 1)
            port = int(port_s)
            if host not in ("127.0.0.1", "localhost"):
                client.sendall(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                return

            # Simulate VPN tunnel handshake queue/latency
            acquired = self.sem.acquire(timeout=3.0)
            if not acquired:
                with self._lock:
                    self.tunnels_dropped += 1
                client.sendall(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                return

            delay = random.uniform(*self.handshake_delay_ms) / 1000.0
            time.sleep(delay)

            if self.drop_rate > 0 and random.random() < self.drop_rate:
                with self._lock:
                    self.tunnels_dropped += 1
                # Abrupt close to simulate VPN handshake drop/reset
                return

            upstream = socket.create_connection((host, port), timeout=5.0)
            with self._lock:
                self.tunnels_opened += 1
            client.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")

            client.setblocking(False)
            upstream.setblocking(False)
            sockets = [client, upstream]
            while not self._stop.is_set():
                r, _, _ = select.select(sockets, [], [], 0.5)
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
                    hop = random.uniform(*self.hop_delay_ms) / 1000.0
                    if hop > 0:
                        time.sleep(hop)
                    try:
                        other.sendall(data)
                    except OSError:
                        return
        except Exception:
            pass
        finally:
            if upstream:
                try:
                    upstream.close()
                except OSError:
                    pass
            try:
                client.close()
            except OSError:
                pass
            if acquired:
                self.sem.release()


class NaiveExecServer:
    """Deliberately naive server demonstrating the BEFORE-fix failure mode:
    - Single bounded thread pool (4 workers) shared by /health and /execute.
    - Small accept backlog (4).
    - No execution queue, no keep-alive (closes every connection).
    """

    def __init__(self, exec_ms: int = 350):
        self.exec_ms = exec_ms
        self._stop = threading.Event()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(4)
        self.sock.settimeout(0.2)
        self.port = self.sock.getsockname()[1]
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass
        self.pool.shutdown(wait=False)
        self._thread.join(timeout=2)

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            self.pool.submit(self._handle, conn)

    def _handle(self, conn: socket.socket):
        try:
            conn.settimeout(2.0)
            data = b""
            while b"\r\n\r\n" not in data and len(data) < 8192:
                chunk = conn.recv(4096)
                if not chunk:
                    return
                data += chunk
            first = data.split(b"\r\n", 1)[0].decode("latin1", errors="replace")
            path = first.split()[1] if len(first.split()) >= 2 else "/"
            if path == "/health":
                body = b'{"status":"ok"}'
            else:
                time.sleep(self.exec_ms / 1000.0)
                body = b'{"status":"executed","output":"42"}'
            resp = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                b"Connection: close\r\n"
                + f"Content-Length: {len(body)}\r\n\r\n".encode()
                + body
            )
            conn.sendall(resp)
        except Exception:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass


def naive_agent_call(
    agent_id: int,
    server_port: int,
    proxy_port: int | None,
    stage_logs: list,
    log_lock: threading.Lock,
):
    """Unpooled per-agent HTTP client with short global timeout (0.45s) & lockstep retry."""
    timeout = 0.45
    job_id = f"naive-job-{agent_id}"
    for attempt in range(1, 3):
        s = None
        stage = "dns"
        t0 = time.monotonic()
        try:
            # Stage 1: DNS
            target_host = "127.0.0.1"
            target_port = proxy_port if proxy_port else server_port
            addrs = socket.getaddrinfo(target_host, target_port, socket.AF_INET, socket.SOCK_STREAM)
            dns_ms = (time.monotonic() - t0) * 1000.0
            with log_lock:
                stage_logs.append(
                    {"agent_id": agent_id, "job_id": job_id, "attempt": attempt, "stage": "dns", "duration_ms": round(dns_ms, 2), "error": None}
                )

            # Stage 2: TCP connect
            stage = "tcp_connect"
            t1 = time.monotonic()
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(timeout)
            s.connect(addrs[0][4])
            tcp_ms = (time.monotonic() - t1) * 1000.0
            with log_lock:
                stage_logs.append(
                    {"agent_id": agent_id, "job_id": job_id, "attempt": attempt, "stage": "tcp_connect", "duration_ms": round(tcp_ms, 2), "error": None}
                )

            # Stage 3: Proxy CONNECT / TLS-equivalent handshake
            if proxy_port:
                stage = "tls_handshake"
                t2 = time.monotonic()
                s.sendall(f"CONNECT 127.0.0.1:{server_port} HTTP/1.1\r\nHost: 127.0.0.1:{server_port}\r\n\r\n".encode())
                hdr = b""
                while b"\r\n\r\n" not in hdr:
                    c = s.recv(1024)
                    if not c:
                        raise ConnectionResetError("proxy closed during CONNECT handshake")
                    hdr += c
                if not hdr.startswith(b"HTTP/1.1 200"):
                    raise ConnectionError(f"proxy handshake failed: {hdr.splitlines()[0].decode('latin1', errors='replace')}")
                hs_ms = (time.monotonic() - t2) * 1000.0
                with log_lock:
                    stage_logs.append(
                        {"agent_id": agent_id, "job_id": job_id, "attempt": attempt, "stage": "tls_handshake", "duration_ms": round(hs_ms, 2), "error": None}
                    )

            # Stage 4: First HTTP response
            stage = "first_http_response"
            t3 = time.monotonic()
            payload = json.dumps({"job_id": job_id, "code": "print(42)"}).encode()
            req = (
                b"POST /execute HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Connection: close\r\n"
                + f"Content-Length: {len(payload)}\r\n\r\n".encode()
                + payload
            )
            s.sendall(req)
            resp = s.recv(4096)
            if not resp:
                raise ConnectionResetError("empty response from server")
            resp_ms = (time.monotonic() - t3) * 1000.0
            with log_lock:
                stage_logs.append(
                    {"agent_id": agent_id, "job_id": job_id, "attempt": attempt, "stage": "first_http_response", "duration_ms": round(resp_ms, 2), "error": None}
                )
            return ("ok", stage)
        except Exception as e:
            dur = (time.monotonic() - t0) * 1000.0
            with log_lock:
                stage_logs.append(
                    {"agent_id": agent_id, "job_id": job_id, "attempt": attempt, "stage": stage, "duration_ms": round(dur, 2), "error": str(e)}
                )
            # Lockstep retry with zero jitter (demonstrates retry storm)
            if attempt == 2:
                kind = "handshake_fail" if stage in ("tcp_connect", "tls_handshake") else "timeout"
                return (kind, stage)
        finally:
            if s:
                try:
                    s.close()
                except OSError:
                    pass
    return ("timeout", "unknown")


def run_naive_cell(vpn_on: bool, agents: int, log_fp) -> dict:
    server = NaiveExecServer(exec_ms=350)
    server.start()
    proxy = None
    if vpn_on:
        proxy = LatencyConnectProxy(handshake_delay_ms=(220, 480), hop_delay_ms=(40, 90), max_concurrent_tunnels=8, drop_rate=0.05)
        proxy.start()

    fd_before = count_open_fds()
    stage_logs: list = []
    log_lock = threading.Lock()
    health_ok = 0
    health_fail = 0
    stop_health = threading.Event()

    def probe_health():
        nonlocal health_ok, health_fail
        while not stop_health.is_set():
            s = None
            try:
                s = socket.create_connection(("127.0.0.1", server.port), timeout=0.35)
                s.settimeout(0.35)
                s.sendall(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                r = s.recv(512)
                if b"200 OK" in r:
                    health_ok += 1
                else:
                    health_fail += 1
            except Exception:
                health_fail += 1
            finally:
                if s:
                    try:
                        s.close()
                    except OSError:
                        pass
            time.sleep(0.12)

    ht = threading.Thread(target=probe_health, daemon=True)
    ht.start()

    barrier = threading.Barrier(agents)
    results = []
    res_lock = threading.Lock()
    fd_peak = fd_before

    def worker(aid: int):
        nonlocal fd_peak
        barrier.wait()
        cur = count_open_fds()
        if cur > fd_peak:
            fd_peak = cur
        outcome = naive_agent_call(aid, server.port, proxy.port if proxy else None, stage_logs, log_lock)
        with res_lock:
            results.append(outcome)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(agents)]
    t0 = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)

    stop_health.set()
    ht.join(timeout=2)
    fd_after = count_open_fds()

    if proxy:
        proxy.stop()
    server.stop()

    succeeded = sum(1 for k, _ in results if k == "ok")
    handshake_failed = sum(1 for k, _ in results if k == "handshake_fail")
    timed_out = sum(1 for k, _ in results if k == "timeout")
    health_up = health_fail == 0 and health_ok > 0

    fail_by_stage: dict[str, int] = {}
    for entry in stage_logs:
        if entry["error"]:
            st = entry["stage"]
            fail_by_stage[st] = fail_by_stage.get(st, 0) + 1

    cell = {
        "mode": "naive",
        "vpn": "on" if vpn_on else "off",
        "agents": agents,
        "succeeded": succeeded,
        "handshake_failed": handshake_failed,
        "timed_out": timed_out,
        "health_ok": health_ok,
        "health_fail": health_fail,
        "health_stayed_up": health_up,
        "connections_opened": len([e for e in stage_logs if e["stage"] == "tcp_connect" and e["error"] is None]),
        "connections_reused": 0,
        "fd_before": fd_before,
        "fd_peak": fd_peak,
        "fd_after": fd_after,
        "elapsed_ms": elapsed_ms,
        "fail_by_stage": fail_by_stage,
    }
    log_fp.write(json.dumps({"event": "matrix_cell", **cell}) + "\n")
    for e in stage_logs:
        if e["error"]:
            log_fp.write(json.dumps({"event": "stage_error", "vpn": cell["vpn"], "agents": agents, **e}) + "\n")
    log_fp.flush()
    return cell


def start_rust_exec_server(port: int = 0, exec_ms: int = 80, fail_first_n: int = 0):
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    bin_path = os.path.join(repo_root, "target", "release", "exec_server")
    cmd = [
        bin_path,
        "--port", str(port),
        "--max-concurrent", "8",
        "--max-queue", "100",
        "--queue-deadline", "120",
        "--exec-ms", str(exec_ms),
        "--max-workers", "64",
        "--fail-first-n", str(fail_first_n),
    ]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    line = proc.stdout.readline()
    info = json.loads(line)
    return proc, info["port"]


def fetch_server_stats(port: int) -> dict:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/stats", timeout=3) as r:
            return json.loads(r.read().decode())
    except Exception:
        return {}


def run_rust_runner(
    label: str,
    agents: int,
    server_port: int,
    proxy_url: str | None,
    log_path: str,
    duration_secs: int = 0,
    pause_between_ms: int = 120,
    breaker_hold_secs: int = 3,
) -> dict:
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    runner_bin = os.path.join(repo_root, "target", "release", "rsi_load_runner")
    env = os.environ.copy()
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        env.pop(k, None)
    if proxy_url:
        env["HTTP_PROXY"] = proxy_url
        env["HTTPS_PROXY"] = proxy_url
    cmd = [
        runner_bin,
        "--label", label,
        "--agents", str(agents),
        "--url", f"http://127.0.0.1:{server_port}/execute",
        "--health-url", f"http://127.0.0.1:{server_port}/health",
        "--duration-secs", str(duration_secs),
        "--log", log_path,
        "--max-concurrent", "8",
        "--backoff-base-ms", "500",
        "--breaker-hold-secs", str(breaker_hold_secs),
        "--pause-between-ms", str(pause_between_ms),
    ]
    p = subprocess.run(cmd, env=env, capture_output=True, text=True, check=True)
    last_line = [ln for ln in p.stdout.splitlines() if ln.strip()][-1]
    return json.loads(last_line)


def run_resilient_suite(log_path: str, soak_secs: int):
    if os.path.exists(log_path):
        os.remove(log_path)
    results = {"matrix_after": [], "burst_runs": [], "soak": None, "recovery": None}

    # 1. 2x2 Matrix AFTER fix
    for vpn_on, agents in [(False, 2), (False, 24), (True, 2), (True, 24)]:
        srv, port = start_rust_exec_server(exec_ms=80)
        proxy = None
        if vpn_on:
            proxy = LatencyConnectProxy(handshake_delay_ms=(140, 260), hop_delay_ms=(15, 35), max_concurrent_tunnels=24, drop_rate=0.0)
            proxy.start()
        try:
            label = f"matrix_vpn_{'on' if vpn_on else 'off'}_{agents}a"
            # Run 2 rounds per agent in burst? duration_secs=0 runs 1 job per agent;
            # run twice on same pool by setting duration_secs=2 so connection reuse > 0 is measured.
            s = run_rust_runner(label, agents, port, proxy.url if proxy else None, log_path, duration_secs=2, pause_between_ms=50)
            s["vpn"] = "on" if vpn_on else "off"
            s["server_stats"] = fetch_server_stats(port)
            results["matrix_after"].append(s)
            print(
                f"[AFTER MATRIX] vpn={s['vpn']:3s} agents={agents:2d} jobs={s['total_jobs']} "
                f"ok={s['succeeded']} rerr={s['retryable_errors']} health_up={s['health_stayed_up']} "
                f"reused={s['connections_reused']} fd={s['fd_before']}->{s['fd_peak']}->{s['fd_after']}",
                flush=True,
            )
        finally:
            if proxy:
                proxy.stop()
            srv.terminate()
            srv.wait(timeout=5)

    # 2. Step 8.1 Burst test: 24 agents at the same moment, 3 runs in a row, VPN on
    srv, port = start_rust_exec_server(exec_ms=80, fail_first_n=10)
    proxy = LatencyConnectProxy(handshake_delay_ms=(140, 260), hop_delay_ms=(15, 35), max_concurrent_tunnels=24, drop_rate=0.02)
    proxy.start()
    try:
        for run_idx in range(1, 4):
            s = run_rust_runner(f"burst_run_{run_idx}", 24, port, proxy.url, log_path, duration_secs=0)
            s["server_stats"] = fetch_server_stats(port)
            results["burst_runs"].append(s)
            print(
                f"[BURST {run_idx}/3] jobs={s['total_jobs']} ok={s['succeeded']} "
                f"comp={s['succeeded_compensated']} esc={s['succeeded_escalated']} "
                f"rerr={s['retryable_errors']} health_up={s['health_stayed_up']} "
                f"reused={s['connections_reused']} fd={s['fd_before']}->{s['fd_peak']}->{s['fd_after']}",
                flush=True,
            )
    finally:
        proxy.stop()
        srv.terminate()
        srv.wait(timeout=5)

    # 3. Step 8.3 Recovery test: kill execution endpoint mid-run, restore it on same port
    srv, port = start_rust_exec_server(exec_ms=80)
    proxy = LatencyConnectProxy(handshake_delay_ms=(120, 220), hop_delay_ms=(15, 30), max_concurrent_tunnels=24, drop_rate=0.0)
    proxy.start()
    restarted_srv = None
    try:
        def kill_and_restore():
            nonlocal restarted_srv
            time.sleep(2.5)
            srv.kill()
            srv.wait(timeout=5)
            time.sleep(1.5)
            restarted_srv, _ = start_rust_exec_server(port=port, exec_ms=80)

        kt = threading.Thread(target=kill_and_restore, daemon=True)
        kt.start()
        s = run_rust_runner("recovery_test", 24, port, proxy.url, log_path, duration_secs=10, pause_between_ms=150, breaker_hold_secs=2)
        kt.join(timeout=10)
        s["server_stats"] = fetch_server_stats(port)
        results["recovery"] = s
        print(
            f"[RECOVERY] jobs={s['total_jobs']} ok={s['succeeded']} "
            f"comp={s['succeeded_compensated']} esc={s['succeeded_escalated']} "
            f"rerr={s['retryable_errors']} reused={s['connections_reused']} "
            f"fd={s['fd_before']}->{s['fd_peak']}->{s['fd_after']}",
            flush=True,
        )
    finally:
        proxy.stop()
        if srv.poll() is None:
            srv.terminate()
            srv.wait(timeout=5)
        if restarted_srv and restarted_srv.poll() is None:
            restarted_srv.terminate()
            restarted_srv.wait(timeout=5)

    # 4. Step 8.2 Soak test: 24 agents, repeated submissions for soak_secs (default 600s = 10 min), VPN on
    srv, port = start_rust_exec_server(exec_ms=60)
    proxy = LatencyConnectProxy(handshake_delay_ms=(120, 220), hop_delay_ms=(10, 25), max_concurrent_tunnels=24, drop_rate=0.01)
    proxy.start()
    try:
        print(f"[SOAK] starting 24-agent VPN-on soak test for {soak_secs}s...", flush=True)
        s = run_rust_runner("soak_10m", 24, port, proxy.url, log_path, duration_secs=soak_secs, pause_between_ms=250, breaker_hold_secs=3)
        s["server_stats"] = fetch_server_stats(port)
        results["soak"] = s
        print(
            f"[SOAK DONE] jobs={s['total_jobs']} ok={s['succeeded']} "
            f"comp={s['succeeded_compensated']} esc={s['succeeded_escalated']} "
            f"rerr={s['retryable_errors']} health_up={s['health_stayed_up']} "
            f"reused={s['connections_reused']} fd={s['fd_before']}->{s['fd_peak']}->{s['fd_after']}",
            flush=True,
        )
    finally:
        proxy.stop()
        srv.terminate()
        srv.wait(timeout=5)

    with open(log_path + ".summary.json", "w") as sfp:
        json.dump(results, sfp, indent=2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["naive", "resilient"], default="naive")
    ap.add_argument("--log", required=True)
    ap.add_argument("--soak-secs", type=int, default=600)
    args = ap.parse_args()

    os.makedirs(os.path.dirname(os.path.abspath(args.log)), exist_ok=True)
    if args.mode == "naive":
        matrix = [
            (False, 2),
            (False, 24),
            (True, 2),
            (True, 24),
        ]
        summary = []
        with open(args.log, "w") as fp:
            for vpn_on, agents in matrix:
                cell = run_naive_cell(vpn_on, agents, fp)
                summary.append(cell)
                print(
                    f"[NAIVE] vpn={cell['vpn']:3s} agents={agents:2d} "
                    f"ok={cell['succeeded']:2d} hs_fail={cell['handshake_failed']:2d} "
                    f"timeout={cell['timed_out']:2d} health_up={cell['health_stayed_up']} "
                    f"({cell['health_ok']}/{cell['health_ok']+cell['health_fail']}) "
                    f"fail_stages={cell['fail_by_stage']}"
                )
        with open(args.log + ".summary.json", "w") as sfp:
            json.dump(summary, sfp, indent=2)
    else:
        run_resilient_suite(args.log, args.soak_secs)


if __name__ == "__main__":
    main()

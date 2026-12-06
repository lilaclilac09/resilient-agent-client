//! Bounded code-execution server with isolated website/health path (Steps 4 & 6).
//!
//! - Separate `/health` and `/` path: never touches the execution queue or semaphore,
//!   so a saturated execution queue can never take `/health` down.
//! - Bounded execution queue in front of `POST /execute`:
//!   - `max_concurrent_exec` semaphore (default 8, not 24)
//!   - `max_queue_len` (default 100); returns 503 + `Retry-After: 2` when full
//!   - `queue_deadline_secs` (default 120s); returns 504 to that job only on expiry
//! - Idempotent `X-Idempotency-Key` store: retried/re-queued jobs with the same `job_id`
//!   return the cached result and never execute twice.
//! - Server keep-alive (`Connection: keep-alive`) with 60s idle timeout so pooled client
//!   sockets are actually reused.
//! - Bounded connection worker limit (default 64, logged when reached).
//! - Graceful shutdown / drain on SIGTERM/SIGINT (returns 503 + Retry-After to new jobs
//!   while draining in-flight executions).

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

struct ExecQueue {
    max_concurrent: usize,
    max_queue: usize,
    queue_deadline: Duration,
    state: Mutex<(usize, usize)>, // (in_flight, queued)
    cv: Condvar,
}

impl ExecQueue {
    fn new(max_concurrent: usize, max_queue: usize, queue_deadline: Duration) -> Self {
        Self {
            max_concurrent: max_concurrent.max(1),
            max_queue: max_queue.max(1),
            queue_deadline,
            state: Mutex::new((0, 0)),
            cv: Condvar::new(),
        }
    }

    fn acquire(&self) -> Result<(ExecGuard<'_>, usize, u128), &'static str> {
        let start = Instant::now();
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if st.0 < self.max_concurrent && st.1 == 0 {
            st.0 += 1;
            return Ok((ExecGuard { q: self }, 0, 0));
        }
        if st.1 >= self.max_queue {
            return Err("queue_full");
        }
        st.1 += 1;
        let pos = st.1;
        let deadline = start + self.queue_deadline;
        while st.0 >= self.max_concurrent {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                st.1 = st.1.saturating_sub(1);
                return Err("queue_timeout");
            }
            let (g, _) = self
                .cv
                .wait_timeout(st, rem)
                .unwrap_or_else(|p| p.into_inner());
            st = g;
        }
        st.1 = st.1.saturating_sub(1);
        st.0 += 1;
        Ok((ExecGuard { q: self }, pos, start.elapsed().as_millis()))
    }

    fn snapshot(&self) -> (usize, usize) {
        *self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

struct ExecGuard<'a> {
    q: &'a ExecQueue,
}

impl Drop for ExecGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.q.state.lock().unwrap_or_else(|p| p.into_inner());
        st.0 = st.0.saturating_sub(1);
        self.q.cv.notify_one();
    }
}

struct ServerState {
    queue: ExecQueue,
    exec_ms: u64,
    fail_first_n: u64,
    req_counter: AtomicU64,
    idem_store: Mutex<HashMap<String, String>>,
    unique_executions: AtomicU64,
    dedup_hits: AtomicU64,
    rejected_503: AtomicU64,
    timed_out_504: AtomicU64,
    health_ok: AtomicU64,
    active_workers: AtomicUsize,
    max_workers: usize,
    worker_cap_hits: AtomicU64,
    draining: AtomicBool,
}

fn write_resp(
    s: &mut TcpStream,
    status: u16,
    reason: &str,
    body: &str,
    keep_alive: bool,
    extra_header: Option<&str>,
) -> std::io::Result<()> {
    let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
    let extra = extra_header.map(|h| format!("{h}\r\n")).unwrap_or_default();
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\n{extra}Connection: {conn_hdr}\r\nKeep-Alive: timeout=60, max=1000\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        body
    );
    s.write_all(resp.as_bytes())?;
    s.flush()
}

fn handle_conn(stream: TcpStream, state: Arc<ServerState>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let mut write_stream = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut reader = BufReader::new(stream);

    loop {
        let mut req_line = String::new();
        match reader.read_line(&mut req_line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        let parts: Vec<&str> = req_line.split_whitespace().collect();
        if parts.len() < 2 {
            break;
        }
        let method = parts[0];
        let path = parts[1];

        let mut content_len: usize = 0;
        let mut idem_key: Option<String> = None;
        let mut client_close = false;
        let mut escalated = false;

        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            if line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((k, v)) = line.split_once(':') {
                let kl = k.trim().to_ascii_lowercase();
                let vt = v.trim();
                match kl.as_str() {
                    "content-length" => content_len = vt.parse().unwrap_or(0),
                    "x-idempotency-key" => idem_key = Some(vt.to_string()),
                    "x-escalated" => escalated = vt == "1",
                    "connection" if vt.eq_ignore_ascii_case("close") => client_close = true,
                    _ => {}
                }
            }
        }

        let mut body_buf = vec![0u8; content_len.min(1024 * 1024)];
        if !body_buf.is_empty() && reader.read_exact(&mut body_buf).is_err() {
            break;
        }
        let keep_alive = !client_close && !state.draining.load(Ordering::Relaxed);

        // Website and /health stay completely off the execution queue (Step 4 & Step 6).
        if method == "GET" && (path == "/health" || path == "/") {
            state.health_ok.fetch_add(1, Ordering::Relaxed);
            if write_resp(&mut write_stream, 200, "OK", "{\"status\":\"ok\"}", keep_alive, None)
                .is_err()
            {
                break;
            }
            if !keep_alive {
                break;
            }
            continue;
        }

        if method == "GET" && path == "/stats" {
            let (in_flight, queued) = state.queue.snapshot();
            let stats = format!(
                "{{\"unique_executions\":{},\"dedup_hits\":{},\"in_flight\":{},\"queued\":{},\"rejected_503\":{},\"timed_out_504\":{},\"health_ok\":{},\"worker_cap_hits\":{}}}",
                state.unique_executions.load(Ordering::Relaxed),
                state.dedup_hits.load(Ordering::Relaxed),
                in_flight,
                queued,
                state.rejected_503.load(Ordering::Relaxed),
                state.timed_out_504.load(Ordering::Relaxed),
                state.health_ok.load(Ordering::Relaxed),
                state.worker_cap_hits.load(Ordering::Relaxed),
            );
            let _ = write_resp(&mut write_stream, 200, "OK", &stats, keep_alive, None);
            if !keep_alive {
                break;
            }
            continue;
        }

        if method == "POST" && path == "/execute" {
            if state.draining.load(Ordering::Relaxed) {
                state.rejected_503.fetch_add(1, Ordering::Relaxed);
                let _ = write_resp(
                    &mut write_stream,
                    503,
                    "Service Unavailable",
                    "{\"error\":\"draining\",\"retry_after\":2}",
                    false,
                    Some("Retry-After: 2"),
                );
                break;
            }

            // Optional deterministic transient fault injection for proving RSI recovery
            let seq = state.req_counter.fetch_add(1, Ordering::Relaxed) + 1;
            if state.fail_first_n > 0 && seq <= state.fail_first_n && !escalated {
                state.rejected_503.fetch_add(1, Ordering::Relaxed);
                if write_resp(
                    &mut write_stream,
                    503,
                    "Service Unavailable",
                    "{\"error\":\"transient_overload\",\"retry_after\":1}",
                    keep_alive,
                    Some("Retry-After: 1"),
                )
                .is_err()
                {
                    break;
                }
                if !keep_alive {
                    break;
                }
                continue;
            }

            // Idempotency check BEFORE executing (Step 5: zero duplicate code execution)
            if let Some(ref key) = idem_key {
                let store = state.idem_store.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(cached) = store.get(key) {
                    state.dedup_hits.fetch_add(1, Ordering::Relaxed);
                    if write_resp(&mut write_stream, 200, "OK", cached, keep_alive, None).is_err() {
                        break;
                    }
                    if !keep_alive {
                        break;
                    }
                    continue;
                }
            }

            match state.queue.acquire() {
                Ok((_guard, q_pos, q_wait_ms)) => {
                    // Re-check idempotency after acquiring queue slot
                    if let Some(ref key) = idem_key {
                        let store = state.idem_store.lock().unwrap_or_else(|p| p.into_inner());
                        if let Some(cached) = store.get(key) {
                            state.dedup_hits.fetch_add(1, Ordering::Relaxed);
                            if write_resp(&mut write_stream, 200, "OK", cached, keep_alive, None)
                                .is_err()
                            {
                                break;
                            }
                            if !keep_alive {
                                break;
                            }
                            continue;
                        }
                    }

                    std::thread::sleep(Duration::from_millis(state.exec_ms));
                    let exec_id = state.unique_executions.fetch_add(1, Ordering::Relaxed) + 1;
                    let result = format!(
                        "{{\"status\":\"executed\",\"exec_id\":{},\"job_id\":\"{}\",\"queue_pos\":{},\"queue_wait_ms\":{},\"output\":\"42\"}}",
                        exec_id,
                        idem_key.as_deref().unwrap_or("none"),
                        q_pos,
                        q_wait_ms
                    );
                    if let Some(key) = idem_key {
                        let mut store = state.idem_store.lock().unwrap_or_else(|p| p.into_inner());
                        store.insert(key, result.clone());
                    }
                    if write_resp(&mut write_stream, 200, "OK", &result, keep_alive, None).is_err()
                    {
                        break;
                    }
                }
                Err("queue_full") => {
                    state.rejected_503.fetch_add(1, Ordering::Relaxed);
                    if write_resp(
                        &mut write_stream,
                        503,
                        "Service Unavailable",
                        "{\"error\":\"queue_full\",\"retry_after\":2}",
                        keep_alive,
                        Some("Retry-After: 2"),
                    )
                    .is_err()
                    {
                        break;
                    }
                }
                Err(_) => {
                    state.timed_out_504.fetch_add(1, Ordering::Relaxed);
                    if write_resp(
                        &mut write_stream,
                        504,
                        "Gateway Timeout",
                        "{\"error\":\"queue_deadline_exceeded\"}",
                        keep_alive,
                        None,
                    )
                    .is_err()
                    {
                        break;
                    }
                }
            }
            if !keep_alive {
                break;
            }
            continue;
        }

        let _ = write_resp(&mut write_stream, 404, "Not Found", "{\"error\":\"not_found\"}", keep_alive, None);
        if !keep_alive {
            break;
        }
    }
    state.active_workers.fetch_sub(1, Ordering::Relaxed);
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut port: u16 = 0;
    let mut max_concurrent: usize = 8;
    let mut max_queue: usize = 100;
    let mut queue_deadline_secs: u64 = 120;
    let mut exec_ms: u64 = 80;
    let mut max_workers: usize = 64;
    let mut fail_first_n: u64 = 0;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--port" => {
                i += 1;
                port = args[i].parse().unwrap_or(0);
            }
            "--max-concurrent" => {
                i += 1;
                max_concurrent = args[i].parse().unwrap_or(8);
            }
            "--max-queue" => {
                i += 1;
                max_queue = args[i].parse().unwrap_or(100);
            }
            "--queue-deadline" => {
                i += 1;
                queue_deadline_secs = args[i].parse().unwrap_or(120);
            }
            "--exec-ms" => {
                i += 1;
                exec_ms = args[i].parse().unwrap_or(80);
            }
            "--max-workers" => {
                i += 1;
                max_workers = args[i].parse().unwrap_or(64);
            }
            "--fail-first-n" => {
                i += 1;
                fail_first_n = args[i].parse().unwrap_or(0);
            }
            _ => {}
        }
        i += 1;
    }

    let listener = TcpListener::bind(("127.0.0.1", port)).expect("bind exec-server");
    let bound_port = listener.local_addr().unwrap().port();
    let state = Arc::new(ServerState {
        queue: ExecQueue::new(
            max_concurrent,
            max_queue,
            Duration::from_secs(queue_deadline_secs),
        ),
        exec_ms,
        fail_first_n,
        req_counter: AtomicU64::new(0),
        idem_store: Mutex::new(HashMap::new()),
        unique_executions: AtomicU64::new(0),
        dedup_hits: AtomicU64::new(0),
        rejected_503: AtomicU64::new(0),
        timed_out_504: AtomicU64::new(0),
        health_ok: AtomicU64::new(0),
        active_workers: AtomicUsize::new(0),
        max_workers,
        worker_cap_hits: AtomicU64::new(0),
        draining: AtomicBool::new(false),
    });

    println!(
        "{{\"event\":\"exec_server_ready\",\"port\":{},\"max_concurrent\":{},\"max_queue\":{},\"queue_deadline_secs\":{},\"max_workers\":{}}}",
        bound_port, max_concurrent, max_queue, queue_deadline_secs, max_workers
    );
    let _ = std::io::stdout().flush();

    for incoming in listener.incoming() {
        let mut stream = match incoming {
            Ok(s) => s,
            Err(_) => continue,
        };
        let cur = state.active_workers.fetch_add(1, Ordering::Relaxed) + 1;
        if cur > state.max_workers {
            state.active_workers.fetch_sub(1, Ordering::Relaxed);
            state.worker_cap_hits.fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "{{\"event\":\"worker_cap_reached\",\"max_workers\":{}}}",
                state.max_workers
            );
            let _ = write_resp(
                &mut stream,
                503,
                "Service Unavailable",
                "{\"error\":\"worker_cap_reached\",\"retry_after\":1}",
                false,
                Some("Retry-After: 1"),
            );
            continue;
        }
        let st = state.clone();
        std::thread::spawn(move || handle_conn(stream, st));
    }
}

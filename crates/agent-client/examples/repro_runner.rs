//! Repeatable 24-agent load runner driven by `scripts/repro_24_agents.py`.
//!
//! Supports `--mode naive` (per-agent unpooled sockets, short timeout, no
//! retry/RSI) and `--mode resilient` (one shared pooled `agent_client::Client`
//! + `RsiRunner` with idempotent `job_id`, structured stage logs, retry/requeue,
//! and post-3-failure escalation).

use agent_client::rsi::{JobOutcome, RsiConfig, RsiRunner};
use agent_client::{
    parse_url, BreakerConfig, Client, ClientConfig, HttpConnectProxy, Origin, PoolConfig,
    ProxyMode, RetryConfig, Tls,
};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

const REPLAY_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

fn fd_count() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .or_else(|_| std::fs::read_dir("/dev/fd"))
        .map(|d| d.count())
        .unwrap_or(0)
}

fn parse_arg(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == flag)
        .map(|w| w[1].clone())
}

fn naive_request(
    origin: &Origin,
    path: &str,
    proxy: Option<&Origin>,
    job_id: &str,
    timeout: Duration,
) -> Result<u16, (&'static str, String)> {
    let target_host = proxy.map(|p| p.host.as_str()).unwrap_or(&origin.host);
    let target_port = proxy.map(|p| p.port).unwrap_or(origin.port);

    let addrs: Vec<_> = match std::net::ToSocketAddrs::to_socket_addrs(&(target_host, target_port))
    {
        Ok(it) => it.collect(),
        Err(e) => return Err(("dns", e.to_string())),
    };
    let Some(addr) = addrs.first() else {
        return Err(("dns", "no addresses resolved".into()));
    };

    let mut s = match TcpStream::connect_timeout(addr, timeout) {
        Ok(s) => s,
        Err(e) => return Err(("tcp_connect", e.to_string())),
    };
    let _ = s.set_read_timeout(Some(timeout));
    let _ = s.set_write_timeout(Some(timeout));

    if proxy.is_some() {
        let connect = format!("CONNECT {origin} HTTP/1.1\r\nHost: {origin}\r\n\r\n");
        if let Err(e) = s.write_all(connect.as_bytes()) {
            let _ = s.shutdown(Shutdown::Both);
            return Err(("tcp_connect", e.to_string()));
        }
        let mut head = Vec::new();
        let mut b = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            match s.read(&mut b) {
                Ok(0) => return Err(("tcp_connect", "proxy closed during CONNECT".into())),
                Ok(_) => head.push(b[0]),
                Err(e) => return Err(("tcp_connect", e.to_string())),
            }
            if head.len() > 4096 {
                return Err(("tcp_connect", "proxy reply too large".into()));
            }
        }
        let first = String::from_utf8_lossy(&head);
        if !first.contains(" 200") {
            return Err(("tcp_connect", format!("proxy CONNECT failed: {}", first.lines().next().unwrap_or(""))));
        }
    }

    let body = format!("{{\"job_id\":\"{job_id}\",\"code\":\"1+1\"}}");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {origin}\r\nX-Idempotency-Key: {job_id}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    if let Err(e) = s.write_all(req.as_bytes()).and_then(|_| s.flush()) {
        return Err(("http_first_response", e.to_string()));
    }
    let mut r = BufReader::new(s);
    let mut line = String::new();
    match r.read_line(&mut line) {
        Ok(0) => Err(("http_first_response", "closed before response".into())),
        Ok(_) => {
            let status = line
                .split_whitespace()
                .nth(1)
                .and_then(|c| c.parse::<u16>().ok())
                .unwrap_or(0);
            if (200..300).contains(&status) {
                Ok(status)
            } else {
                Err(("http_first_response", format!("HTTP {status}")))
            }
        }
        Err(e) => Err(("http_first_response", e.to_string())),
    }
}

fn poll_health(health_url: &str, stop: Arc<AtomicBool>, ok: Arc<AtomicU64>, fail: Arc<AtomicU64>) {
    let Ok((_scheme, origin, path)) = parse_url(health_url) else {
        return;
    };
    while !stop.load(Ordering::Relaxed) {
        let mut success = false;
        if let Ok(addrs) = std::net::ToSocketAddrs::to_socket_addrs(&(origin.host.as_str(), origin.port)) {
            if let Some(addr) = addrs.into_iter().next() {
                if let Ok(mut s) = TcpStream::connect_timeout(&addr, Duration::from_millis(500)) {
                    let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
                    let req = format!("GET {path} HTTP/1.1\r\nHost: {origin}\r\nConnection: close\r\n\r\n");
                    if s.write_all(req.as_bytes()).is_ok() {
                        let mut line = String::new();
                        if BufReader::new(s).read_line(&mut line).is_ok() && line.contains(" 200") {
                            success = true;
                        }
                    }
                }
            }
        }
        if success {
            ok.fetch_add(1, Ordering::Relaxed);
        } else {
            fail.fetch_add(1, Ordering::Relaxed);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = parse_arg(&args, "--mode").unwrap_or_else(|| "resilient".into());
    let url = parse_arg(&args, "--url").expect("--url required");
    let health_url = parse_arg(&args, "--health-url").unwrap_or_else(|| url.clone());
    let proxy_arg = parse_arg(&args, "--proxy");
    let agents: usize = parse_arg(&args, "--agents")
        .and_then(|s| s.parse().ok())
        .unwrap_or(24);
    let rounds: usize = parse_arg(&args, "--rounds")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let soak_secs: u64 = parse_arg(&args, "--soak-secs")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let run_id = parse_arg(&args, "--run-id").unwrap_or_else(|| "run".into());
    let naive_timeout_ms: u64 = parse_arg(&args, "--naive-timeout-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(250);
    let breaker_hold_secs: u64 = parse_arg(&args, "--breaker-hold-secs")
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);

    let (scheme, origin, path) = parse_url(&url).expect("valid --url");
    let proxy_origin = match proxy_arg.as_deref() {
        Some(raw) => Some(agent_client::parse_http_proxy_url(raw).unwrap_or_else(|| {
            eprintln!("invalid or unsupported --proxy URL (expected http://host:port without credentials)");
            std::process::exit(2);
        })),
        None => None,
    };

    if mode == "proxy-check" {
        let proxy = proxy_origin.expect("--proxy required for proxy-check");
        let client = Client::new(ClientConfig {
            pool: PoolConfig {
                connect_timeout: REPLAY_CONNECT_TIMEOUT,
                ..PoolConfig::default()
            },
            proxy: ProxyMode::Http(HttpConnectProxy::new(proxy)),
            max_attempts: 1,
            ..ClientConfig::default()
        })
        .expect("build proxy checker");
        match client.get(&url) {
            Ok(r) if r.status == 200 => return,
            Ok(r) => eprintln!("unexpected loopback health response (HTTP {})", r.status),
            Err(e) => eprintln!("{e}"),
        }
        std::process::exit(2);
    }

    let fd_start = fd_count();
    let fd_peak = Arc::new(AtomicU64::new(fd_start as u64));
    let stop_bg = Arc::new(AtomicBool::new(false));
    let health_ok = Arc::new(AtomicU64::new(0));
    let health_fail = Arc::new(AtomicU64::new(0));

    let health_handle = {
        let (hurl, stop, ok, fail) = (
            health_url.clone(),
            stop_bg.clone(),
            health_ok.clone(),
            health_fail.clone(),
        );
        std::thread::spawn(move || poll_health(&hurl, stop, ok, fail))
    };

    let fd_handle = {
        let (stop, peak) = (stop_bg.clone(), fd_peak.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                peak.fetch_max(fd_count() as u64, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(50));
            }
        })
    };

    let submitted = Arc::new(AtomicU64::new(0));
    let succeeded = Arc::new(AtomicU64::new(0));
    let handshake_failed = Arc::new(AtomicU64::new(0));
    let timed_out = Arc::new(AtomicU64::new(0));
    let failed_retryable = Arc::new(AtomicU64::new(0));
    let failed_non_retryable = Arc::new(AtomicU64::new(0));
    let stage_counts = Arc::new(Mutex::new(std::collections::BTreeMap::<String, u64>::new()));

    let start = Instant::now();
    let connections_opened: u64;
    let mut connections_reused = 0u64;
    let mut queue_depth_peak = 0usize;
    let mut queue_wait_ms_total = 0u64;
    let mut rsi_events_count = 0usize;
    let mut escalations_count = 0usize;

    if mode == "naive" {
        let barrier = Arc::new(Barrier::new(agents));
        let mut handles = Vec::with_capacity(agents);
        for i in 0..agents {
            let (b, o, p, po, rid) = (
                barrier.clone(),
                origin.clone(),
                path.clone(),
                proxy_origin.clone(),
                run_id.clone(),
            );
            let (ok_c, hs_c, to_c, sc) = (
                succeeded.clone(),
                handshake_failed.clone(),
                timed_out.clone(),
                stage_counts.clone(),
            );
            handles.push(std::thread::spawn(move || {
                b.wait();
                for r in 0..rounds {
                    let job_id = format!("{rid}-a{i}-r{r}");
                    match naive_request(
                        &o,
                        &p,
                        po.as_ref(),
                        &job_id,
                        Duration::from_millis(naive_timeout_ms),
                    ) {
                        Ok(_) => {
                            ok_c.fetch_add(1, Ordering::Relaxed);
                        }
                        Err((stage, err)) => {
                            *sc.lock().unwrap().entry(stage.to_string()).or_insert(0) += 1;
                            if err.to_ascii_lowercase().contains("timed out")
                                || err.to_ascii_lowercase().contains("wouldblock")
                            {
                                to_c.fetch_add(1, Ordering::Relaxed);
                            }
                            hs_c.fetch_add(1, Ordering::Relaxed);
                            println!(
                                "{{\"type\":\"naive_failure\",\"run_id\":\"{rid}\",\"agent_id\":\"agent-{i}\",\"job_id\":\"{job_id}\",\"stage\":\"{stage}\",\"error\":\"{}\"}}",
                                err.replace('"', "'")
                            );
                        }
                    }
                }
            }));
        }
        for h in handles {
            let _ = h.join();
        }
        connections_opened = (agents * rounds) as u64;
    } else {
        let proxy_mode = match proxy_origin {
            Some(p) => ProxyMode::Http(HttpConnectProxy::new(p)),
            None => ProxyMode::Direct,
        };
        let stdout_lock = Arc::new(Mutex::new(()));
        let log_stdout = stdout_lock.clone();
        let log_run_id = run_id.clone();
        let cfg = ClientConfig {
            pool: PoolConfig {
                max_per_origin: 4,
                global_max: 32,
                connect_timeout: REPLAY_CONNECT_TIMEOUT,
                io_timeout: Duration::from_secs(15),
                total_timeout: Duration::from_secs(30),
                idle_timeout: Duration::from_secs(60),
                max_queue_per_origin: 100,
                queue_timeout: Duration::from_secs(30),
                fd_ceiling: None,
            },
            breaker: BreakerConfig {
                failure_threshold: 5,
                open_hold_min: Duration::from_secs(breaker_hold_secs),
                open_hold_max: Duration::from_secs(breaker_hold_secs),
                max_hold: Duration::from_secs(breaker_hold_secs.max(60)),
                probe_timeout: Duration::from_secs(30),
            },
            retry: RetryConfig {
                backoff: agent_client::BackoffConfig {
                    base: Duration::from_millis(100),
                    cap: Duration::from_secs(2),
                },
                budget: agent_client::BudgetConfig {
                    max_retries: 60,
                    window: Duration::from_secs(60),
                },
            },
            max_attempts: 1, // RSI runner drives retries, re-queues, and post-3-failure escalation
            max_body: 1 << 20,
            proxy: proxy_mode,
            tls: Tls::webpki_roots(),
            logger: Some(Arc::new(move |line: &str| {
                if line.starts_with("breaker_open ") || line.starts_with("breaker ") {
                    let esc = |s: &str| {
                        s.replace('\\', "\\\\")
                            .replace('"', "\\\"")
                            .replace('\n', "\\n")
                            .replace('\r', "\\r")
                    };
                    let kind = if line.starts_with("breaker_open ") {
                        "breaker_open"
                    } else {
                        "breaker_transition"
                    };
                    let _g = log_stdout.lock().unwrap();
                    println!(
                        "{{\"type\":\"{kind}\",\"run_id\":\"{}\",\"detail\":\"{}\"}}",
                        esc(&log_run_id),
                        esc(line)
                    );
                } else if line.contains("error=") {
                    eprintln!("client-log: {line}");
                }
            })),
        };
        let client = Arc::new(Client::new(cfg).expect("build resilient client"));
        let rsi_log_out = stdout_lock.clone();
        let runner = Arc::new(RsiRunner::new(
            client.clone(),
            RsiConfig {
                max_retries: 3,
                backoff_base: Duration::from_millis(150),
                backoff_cap: Duration::from_millis(1500),
                escalation_hold: Duration::from_millis(700),
            },
            Some(Arc::new(move |line: &str| {
                let _g = rsi_log_out.lock().unwrap();
                println!("{line}");
            })),
        ));

        let barrier = Arc::new(Barrier::new(agents));
        let deadline = if soak_secs > 0 {
            Some(Instant::now() + Duration::from_secs(soak_secs))
        } else {
            None
        };

        let mut handles = Vec::with_capacity(agents);
        for i in 0..agents {
            let (b, r, o, p, rid) = (
                barrier.clone(),
                runner.clone(),
                origin.clone(),
                path.clone(),
                run_id.clone(),
            );
            let submitted = submitted.clone();
            let (ok_c, fr_c, fnr_c) = (
                succeeded.clone(),
                failed_retryable.clone(),
                failed_non_retryable.clone(),
            );
            handles.push(std::thread::spawn(move || {
                b.wait();
                let mut iter = 0usize;
                loop {
                    if let Some(dl) = deadline {
                        if Instant::now() >= dl {
                            break;
                        }
                    } else if iter >= rounds {
                        break;
                    }
                    let job_id = format!("{rid}-a{i}-r{iter}");
                    let agent_id = format!("agent-{i}");
                    let body = format!("{{\"job_id\":\"{job_id}\",\"code\":\"1+1\"}}");
                    submitted.fetch_add(1, Ordering::Relaxed);
                    let outcome = r.submit_job(
                        scheme,
                        &o,
                        &p,
                        body.as_bytes(),
                        &job_id,
                        &agent_id,
                    );
                    match outcome {
                        JobOutcome::Succeeded { .. }
                        | JobOutcome::SucceededAfterRetry { .. }
                        | JobOutcome::SucceededAfterRequeue { .. }
                        | JobOutcome::SucceededOnEscalatedPath { .. } => {
                            ok_c.fetch_add(1, Ordering::Relaxed);
                        }
                        JobOutcome::FailedRetryable { .. } => {
                            fr_c.fetch_add(1, Ordering::Relaxed);
                        }
                        JobOutcome::FailedNonRetryable { .. } => {
                            fnr_c.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    iter += 1;
                    if deadline.is_some() {
                        std::thread::sleep(Duration::from_millis(50));
                    }
                }
            }));
        }
        for h in handles {
            let _ = h.join();
        }
        client.pool().close_idle();
        std::thread::sleep(Duration::from_millis(100));
        let stats = client.pool().stats();
        connections_opened = stats.opened;
        connections_reused = stats.reused;
        queue_depth_peak = stats.queue_depth_peak;
        queue_wait_ms_total = stats.queue_wait_ms_total;
        let events = runner.events();
        rsi_events_count = events.len();
        escalations_count = events
            .iter()
            .filter(|e| e.escalation_reason.is_some())
            .count();
        for ev in &events {
            *stage_counts
                .lock()
                .unwrap()
                .entry(ev.stage.as_str().to_string())
                .or_insert(0) += 1;
        }
    }

    stop_bg.store(true, Ordering::Relaxed);
    let _ = health_handle.join();
    let _ = fd_handle.join();
    let fd_end = fd_count();
    let elapsed_ms = start.elapsed().as_millis();

    let completed = succeeded.load(Ordering::Relaxed)
        + handshake_failed.load(Ordering::Relaxed)
        + failed_retryable.load(Ordering::Relaxed)
        + failed_non_retryable.load(Ordering::Relaxed);
    let total_submitted = if soak_secs == 0 || mode == "naive" {
        (agents * rounds) as u64
    } else {
        submitted.load(Ordering::Relaxed)
    };
    let lost_agents = total_submitted.saturating_sub(completed);
    let stages_json: Vec<String> = stage_counts
        .lock()
        .unwrap()
        .iter()
        .map(|(k, v)| format!("\"{k}\":{v}"))
        .collect();

    println!(
        "{{\"type\":\"summary\",\"run_id\":\"{run_id}\",\"mode\":\"{mode}\",\"agents\":{agents},\"rounds\":{rounds},\"soak_secs\":{soak_secs},\"elapsed_ms\":{elapsed_ms},\"total_submitted\":{total_submitted},\"succeeded\":{},\"handshake_failed\":{},\"timed_out\":{},\"failed_retryable\":{},\"failed_non_retryable\":{},\"lost_agents\":{lost_agents},\"health_ok\":{},\"health_fail\":{},\"connections_opened\":{connections_opened},\"connections_reused\":{connections_reused},\"queue_depth_peak\":{queue_depth_peak},\"queue_wait_ms_total\":{queue_wait_ms_total},\"fd_start\":{fd_start},\"fd_peak\":{},\"fd_end\":{fd_end},\"rsi_events\":{rsi_events_count},\"escalations\":{escalations_count},\"failure_stages\":{{{}}}}}",
        succeeded.load(Ordering::Relaxed),
        handshake_failed.load(Ordering::Relaxed),
        timed_out.load(Ordering::Relaxed),
        failed_retryable.load(Ordering::Relaxed),
        failed_non_retryable.load(Ordering::Relaxed),
        health_ok.load(Ordering::Relaxed),
        health_fail.load(Ordering::Relaxed),
        fd_peak.load(Ordering::Relaxed),
        stages_json.join(","),
    );
}

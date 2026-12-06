//! 24-agent RSI load/soak/recovery runner using ONE shared `RsiExecClient`.
//!
//! Respects `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` via `ProxyMode::FromEnv` (or `--proxy`),
//! so the exact same client runs with VPN off or VPN on.

use agent_client::rsi_exec::{JobOutcome, RsiExecClient, RsiExecConfig};
use agent_client::{BreakerConfig, Client, ClientConfig, PoolConfig, ProxyMode};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

fn open_fds() -> usize {
    fs::read_dir("/proc/self/fd").map(|d| d.count()).unwrap_or(0)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut agents: usize = 24;
    let mut url = String::new();
    let mut health_url = String::new();
    let mut duration_secs: u64 = 0;
    let mut log_path = String::from("/tmp/rsi-run.jsonl");
    let mut label = String::from("burst");
    let mut max_concurrent: usize = 8;
    let mut backoff_base_ms: u64 = 500;
    let mut breaker_hold_secs: u64 = 30;
    let mut pause_between_ms: u64 = 120;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--agents" => {
                i += 1;
                agents = args[i].parse().unwrap_or(24);
            }
            "--url" => {
                i += 1;
                url = args[i].clone();
            }
            "--health-url" => {
                i += 1;
                health_url = args[i].clone();
            }
            "--duration-secs" => {
                i += 1;
                duration_secs = args[i].parse().unwrap_or(0);
            }
            "--log" => {
                i += 1;
                log_path = args[i].clone();
            }
            "--label" => {
                i += 1;
                label = args[i].clone();
            }
            "--max-concurrent" => {
                i += 1;
                max_concurrent = args[i].parse().unwrap_or(8);
            }
            "--backoff-base-ms" => {
                i += 1;
                backoff_base_ms = args[i].parse().unwrap_or(500);
            }
            "--breaker-hold-secs" => {
                i += 1;
                breaker_hold_secs = args[i].parse().unwrap_or(30);
            }
            "--pause-between-ms" => {
                i += 1;
                pause_between_ms = args[i].parse().unwrap_or(120);
            }
            _ => {}
        }
        i += 1;
    }
    assert!(!url.is_empty(), "--url is required");

    let log_file = Arc::new(Mutex::new(
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .expect("open log file"),
    ));
    let log_file_c = log_file.clone();
    let logger: agent_client::rsi_exec::JsonLogger = Arc::new(move |line: &str| {
        if let Ok(mut f) = log_file_c.lock() {
            let _ = writeln!(f, "{line}");
        }
    });

    let fd_before = open_fds();

    let mut breaker = BreakerConfig::default();
    breaker.failure_threshold = 5;
    breaker.open_hold_min = Duration::from_secs(breaker_hold_secs);
    breaker.open_hold_max = Duration::from_secs(breaker_hold_secs);

    let client_cfg = ClientConfig {
        pool: PoolConfig::vpn_resilient(),
        breaker,
        proxy: ProxyMode::FromEnv,
        ..Default::default()
    };
    let exec_cfg = RsiExecConfig {
        max_concurrent_exec: max_concurrent,
        escalation_concurrency: 2,
        max_retries: 3,
        backoff_base: Duration::from_millis(backoff_base_ms),
        backoff_cap: Duration::from_secs(4),
        job_deadline: Duration::from_secs(120),
    };

    let rsi = Arc::new(RsiExecClient::new(client_cfg, exec_cfg, Some(logger)).expect("build rsi client"));

    // Separate health probe client (never shares the execution queue/pool)
    let stop_health = Arc::new(AtomicBool::new(false));
    let health_ok = Arc::new(AtomicU64::new(0));
    let health_fail = Arc::new(AtomicU64::new(0));
    let health_handle = if !health_url.is_empty() {
        let stop_c = stop_health.clone();
        let ok_c = health_ok.clone();
        let fail_c = health_fail.clone();
        let h_url = health_url.clone();
        Some(std::thread::spawn(move || {
            let hc = Client::new(ClientConfig {
                pool: PoolConfig::default(),
                proxy: ProxyMode::Direct,
                max_attempts: 1,
                ..Default::default()
            })
            .expect("health client");
            while !stop_c.load(Ordering::Relaxed) {
                match hc.get(&h_url) {
                    Ok(r) if r.status == 200 => {
                        ok_c.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        fail_c.fetch_add(1, Ordering::Relaxed);
                    }
                }
                std::thread::sleep(Duration::from_millis(250));
            }
        }))
    } else {
        None
    };

    let barrier = Arc::new(Barrier::new(agents));
    let fd_peak = Arc::new(AtomicUsize::new(fd_before));
    let succeeded = Arc::new(AtomicU64::new(0));
    let succeeded_compensated = Arc::new(AtomicU64::new(0));
    let succeeded_escalated = Arc::new(AtomicU64::new(0));
    let retryable_err = Arc::new(AtomicU64::new(0));
    let non_retryable_err = Arc::new(AtomicU64::new(0));

    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(agents);
    for aid in 0..agents {
        let b = barrier.clone();
        let rsi_c = rsi.clone();
        let url_c = url.clone();
        let label_c = label.clone();
        let fd_p = fd_peak.clone();
        let ok_c = succeeded.clone();
        let comp_c = succeeded_compensated.clone();
        let esc_c = succeeded_escalated.clone();
        let rerr_c = retryable_err.clone();
        let nrerr_c = non_retryable_err.clone();

        handles.push(std::thread::spawn(move || {
            b.wait();
            let mut round = 0u64;
            loop {
                round += 1;
                let cur_fd = open_fds();
                fd_p.fetch_max(cur_fd, Ordering::Relaxed);
                let job_id = format!("{label_c}-a{aid}-r{round}");
                let agent_name = format!("agent-{aid}");
                let payload = format!("{{\"job_id\":\"{job_id}\",\"code\":\"print(42)\"}}");
                match rsi_c.submit_job(&agent_name, &job_id, &payload, &url_c) {
                    JobOutcome::Success {
                        compensated,
                        escalated_to,
                        ..
                    } => {
                        ok_c.fetch_add(1, Ordering::Relaxed);
                        if compensated {
                            comp_c.fetch_add(1, Ordering::Relaxed);
                        }
                        if escalated_to.is_some() {
                            esc_c.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    JobOutcome::RetryableError { .. } => {
                        rerr_c.fetch_add(1, Ordering::Relaxed);
                    }
                    JobOutcome::NonRetryableError { .. } => {
                        nrerr_c.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if duration_secs == 0 || t0.elapsed() >= Duration::from_secs(duration_secs) {
                    break;
                }
                if pause_between_ms > 0 {
                    std::thread::sleep(Duration::from_millis(pause_between_ms));
                }
            }
        }));
    }

    for h in handles {
        let _ = h.join();
    }
    let elapsed_ms = t0.elapsed().as_millis();
    stop_health.store(true, Ordering::Relaxed);
    if let Some(h) = health_handle {
        let _ = h.join();
    }

    // Reap idle pool sockets before final FD check so FD baseline comparison is accurate
    let pool_stats = rsi.shared_client().pool().stats();
    drop(rsi);
    std::thread::sleep(Duration::from_millis(100));
    let fd_after = open_fds();

    let h_ok = health_ok.load(Ordering::Relaxed);
    let h_fail = health_fail.load(Ordering::Relaxed);
    let total_done = succeeded.load(Ordering::Relaxed)
        + retryable_err.load(Ordering::Relaxed)
        + non_retryable_err.load(Ordering::Relaxed);

    let summary = format!(
        "{{\"event\":\"run_summary\",\"label\":\"{}\",\"agents\":{},\"duration_secs\":{},\"elapsed_ms\":{},\"total_jobs\":{},\"succeeded\":{},\"succeeded_compensated\":{},\"succeeded_escalated\":{},\"retryable_errors\":{},\"non_retryable_errors\":{},\"health_ok\":{},\"health_fail\":{},\"health_stayed_up\":{},\"connections_opened\":{},\"connections_reused\":{},\"fd_before\":{},\"fd_peak\":{},\"fd_after\":{}}}",
        label,
        agents,
        duration_secs,
        elapsed_ms,
        total_done,
        succeeded.load(Ordering::Relaxed),
        succeeded_compensated.load(Ordering::Relaxed),
        succeeded_escalated.load(Ordering::Relaxed),
        retryable_err.load(Ordering::Relaxed),
        non_retryable_err.load(Ordering::Relaxed),
        h_ok,
        h_fail,
        h_fail == 0 && h_ok > 0,
        pool_stats.opened,
        pool_stats.reused,
        fd_before,
        fd_peak.load(Ordering::Relaxed),
        fd_after
    );
    if let Ok(mut f) = log_file.lock() {
        let _ = writeln!(f, "{summary}");
    }
    println!("{summary}");
}

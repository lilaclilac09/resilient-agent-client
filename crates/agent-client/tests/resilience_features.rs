use agent_client::rsi::{JobOutcome, RsiConfig, RsiRunner};
use agent_client::{test_config, Client, Origin, ProxyMode, Request, Scheme};
use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn read_http_request(stream: &mut std::net::TcpStream) -> Option<(String, Option<String>)> {
    let mut r = BufReader::new(stream.try_clone().ok()?);
    let mut first = String::new();
    if r.read_line(&mut first).ok()? == 0 {
        return None;
    }
    let mut content_len = 0usize;
    let mut idem = None;
    loop {
        let mut h = String::new();
        if r.read_line(&mut h).ok()? == 0 || h == "\r\n" || h == "\n" {
            break;
        }
        let low = h.to_ascii_lowercase();
        if let Some(v) = low.strip_prefix("content-length:") {
            content_len = v.trim().parse().unwrap_or(0);
        } else if let Some(v) = low.strip_prefix("x-idempotency-key:") {
            idem = Some(v.trim().to_string());
        }
    }
    if content_len > 0 {
        let mut buf = vec![0u8; content_len];
        let _ = r.read_exact(&mut buf);
    }
    Some((first, idem))
}

#[test]
fn retries_429_and_503_with_idempotency_key_and_never_retries_400() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let hits = Arc::new(AtomicU32::new(0));
    let seen_keys = Arc::new(Mutex::new(Vec::<String>::new()));
    let hits_srv = hits.clone();
    let keys_srv = seen_keys.clone();

    std::thread::spawn(move || {
        for mut s in listener.incoming().flatten() {
            while let Some((first, idem)) = read_http_request(&mut s) {
                let n = hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
                if let Some(k) = idem {
                    keys_srv.lock().unwrap().push(k);
                }
                let resp = if first.contains("/bad") {
                    "HTTP/1.1 400 Bad Request\r\nContent-Length: 3\r\nConnection: keep-alive\r\n\r\nbad"
                } else if n == 1 {
                    "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\nbusy"
                } else if n == 2 {
                    "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 0\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\nwait"
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok"
                };
                if s.write_all(resp.as_bytes()).is_err() {
                    break;
                }
            }
        }
    });

    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let logs2 = logs.clone();
    let mut cfg = test_config(ProxyMode::Direct);
    cfg.logger = Some(Arc::new(move |line| {
        logs2.lock().unwrap().push(line.to_string());
    }));
    let client = Client::new(cfg).unwrap();
    let origin = Origin::new("127.0.0.1", port);

    // 429 -> 503 -> 200 with stable idempotency key
    let req = Request::post("/execute", b"print(1)".to_vec()).with_idempotency_key("job-123");
    let resp = client.send(&origin, &req).unwrap();
    assert_eq!(resp.status, 200);
    assert_eq!(resp.attempts, 3);
    assert_eq!(resp.body, b"ok");
    let keys = seen_keys.lock().unwrap().clone();
    assert_eq!(keys, vec!["job-123", "job-123", "job-123"]);

    // 400 must never be retried
    let before_bad = hits.load(Ordering::SeqCst);
    let bad_resp = client
        .send(&origin, &Request::post("/bad", b"x".to_vec()).with_idempotency_key("job-bad"))
        .unwrap();
    assert_eq!(bad_resp.status, 400);
    assert_eq!(bad_resp.attempts, 1);
    assert_eq!(hits.load(Ordering::SeqCst), before_bad + 1);

    // Per-stage handshake logs were emitted
    let all_logs = logs.lock().unwrap();
    assert!(all_logs.iter().any(|l| l.contains("stage=tcp_connect")));
    assert!(all_logs.iter().any(|l| l.contains("stage=http_first_response")));
}

#[test]
fn rsi_loop_logs_compensates_and_escalates_after_three_failures_without_duplicate_exec() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let attempts_seen = Arc::new(AtomicU32::new(0));
    let executed_jobs = Arc::new(Mutex::new(HashSet::<String>::new()));
    let exec_count = Arc::new(AtomicU32::new(0));
    let a_srv = attempts_seen.clone();
    let jobs_srv = executed_jobs.clone();
    let ec_srv = exec_count.clone();

    std::thread::spawn(move || {
        for mut s in listener.incoming().flatten() {
            while let Some((_first, idem)) = read_http_request(&mut s) {
                let n = a_srv.fetch_add(1, Ordering::SeqCst) + 1;
                // Fail first 4 attempts with 503 so RSI exhausts 3 retries and escalates on attempt 5.
                if n <= 4 {
                    let _ = s.write_all(
                        b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 0\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\nbusy",
                    );
                } else {
                    let key = idem.unwrap_or_default();
                    let mut set = jobs_srv.lock().unwrap();
                    if set.insert(key) {
                        ec_srv.fetch_add(1, Ordering::SeqCst);
                    }
                    let _ = s.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\ndone",
                    );
                }
            }
        }
    });

    // Set client max_attempts=1 so the RSI loop drives each retry and escalation explicitly.
    let mut cfg = test_config(ProxyMode::Direct);
    cfg.max_attempts = 1;
    let client = Arc::new(Client::new(cfg).unwrap());
    let runner = RsiRunner::new(
        client,
        RsiConfig {
            max_retries: 3,
            backoff_base: Duration::from_millis(10),
            backoff_cap: Duration::from_millis(40),
            escalation_hold: Duration::from_millis(20),
        },
        None,
    );

    let origin = Origin::new("127.0.0.1", port);
    let outcome = runner.submit_job(
        Scheme::Http,
        &origin,
        "/execute",
        b"1+1",
        "job-escalate-1",
        "agent-7",
    );

    assert!(
        matches!(outcome, JobOutcome::SucceededOnEscalatedPath { .. }),
        "expected escalated success, got {outcome:?}"
    );
    assert_eq!(exec_count.load(Ordering::SeqCst), 1, "must execute only once");
    let events = runner.events();
    assert!(events.len() >= 4, "expected immediate log for each failure + escalation");
    assert!(events.iter().all(|e| e.job_id == "job-escalate-1" && e.agent_id == "agent-7"));
    assert!(events.iter().any(|e| e.escalation_reason.is_some()));
    for ev in &events {
        let line = ev.to_json_line();
        for key in [
            "\"stage\":",
            "\"escalation_reason\":",
            "\"rsi_phase\":",
            "\"signal\":",
            "\"reward\":",
            "\"change\":",
            "\"re_measure\":",
        ] {
            assert!(line.contains(key), "missing {key} in {line}");
        }
    }
    assert!(events.iter().any(|e| e.to_json_line().contains("\"rsi_phase\":\"re_measure\"")));
}

#[test]
fn breaker_logs_job_id_stage_and_error_on_open_and_closes_on_half_open_probe() {
    // Allocate a port that is immediately closed so 5 attempts trip the breaker.
    let dead = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = dead.local_addr().unwrap().port();
    drop(dead);

    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let logs_ref = logs.clone();
    let mut cfg = test_config(ProxyMode::Direct);
    cfg.max_attempts = 1;
    cfg.breaker.failure_threshold = 5;
    cfg.breaker.open_hold_min = Duration::from_millis(80);
    cfg.breaker.open_hold_max = Duration::from_millis(80);
    cfg.breaker.probe_timeout = Duration::from_secs(5);
    cfg.logger = Some(Arc::new(move |line: &str| {
        logs_ref.lock().unwrap().push(line.to_string());
    }));
    let client = Client::new(cfg).unwrap();
    let origin = Origin::new("127.0.0.1", port);

    for i in 0..5 {
        let req = Request::post("/execute", b"1+1".to_vec())
            .with_idempotency_key(format!("job-trip-{i}"));
        let err = client.request(Scheme::Http, &origin, &req).unwrap_err();
        assert!(matches!(err, agent_client::ClientError::Network { .. }));
    }

    // 6th call while Open must be rejected locally.
    let open_err = client
        .request(
            Scheme::Http,
            &origin,
            &Request::post("/execute", b"1+1".to_vec()).with_idempotency_key("job-while-open"),
        )
        .unwrap_err();
    assert!(matches!(open_err, agent_client::ClientError::CircuitOpen { .. }));

    // Verify breaker_open log contains job_id, stage, and error.
    let joined = logs.lock().unwrap().join("\n");
    assert!(
        joined.contains("breaker_open ")
            && joined.contains("job_id=job-trip-4")
            && joined.contains("stage=tcp_connect")
            && joined.contains("error="),
        "expected breaker_open log with job_id, stage, and error; got:\n{joined}"
    );

    // Bring a server up on the same port and wait for the open hold to expire.
    let live = TcpListener::bind(("127.0.0.1", port)).unwrap();
    std::thread::spawn(move || {
        for mut s in live.incoming().flatten() {
            if read_http_request(&mut s).is_some() {
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
            }
        }
    });
    std::thread::sleep(Duration::from_millis(120));

    // Half-open probe must succeed and close the breaker for subsequent calls.
    let probe_resp = client
        .request(
            Scheme::Http,
            &origin,
            &Request::post("/execute", b"1+1".to_vec()).with_idempotency_key("job-probe"),
        )
        .unwrap();
    assert_eq!(probe_resp.status, 200);
    assert_eq!(client.breakers().state(&origin.key()), circuit_breaker::State::Closed);
}

#[test]
fn rsi_requeues_through_short_circuit_open_without_spending_retry_budget_and_recovers() {
    let dead = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = dead.local_addr().unwrap().port();
    drop(dead);

    let mut cfg = test_config(ProxyMode::Direct);
    cfg.max_attempts = 1;
    cfg.breaker.failure_threshold = 5;
    cfg.breaker.open_hold_min = Duration::from_millis(120);
    cfg.breaker.open_hold_max = Duration::from_millis(120);
    cfg.breaker.probe_timeout = Duration::from_secs(5);
    // Tiny retry budget: if CircuitOpen spent budget, concurrent waiters would exhaust it.
    cfg.retry.budget.max_retries = 1;
    let client = Arc::new(Client::new(cfg).unwrap());
    let origin = Origin::new("127.0.0.1", port);

    // Trip the breaker with 5 direct failures.
    for i in 0..5 {
        let req = Request::post("/execute", b"1+1".to_vec())
            .with_idempotency_key(format!("trip-{i}"));
        let _ = client.request(Scheme::Http, &origin, &req);
    }
    assert_eq!(client.breakers().state(&origin.key()), circuit_breaker::State::Open);

    // Bring the server back before the 120 ms hold expires.
    let live = TcpListener::bind(("127.0.0.1", port)).unwrap();
    std::thread::spawn(move || {
        for mut s in live.incoming().flatten() {
            while read_http_request(&mut s).is_some() {
                let _ = s.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
                );
            }
        }
    });

    let runner = Arc::new(RsiRunner::new(
        client.clone(),
        RsiConfig {
            max_retries: 3,
            backoff_base: Duration::from_millis(50),
            backoff_cap: Duration::from_millis(500),
            escalation_hold: Duration::from_millis(100),
        },
        None,
    ));

    // Launch 8 concurrent agents while the breaker is Open; all must requeue and recover.
    let handles: Vec<_> = (0..8)
        .map(|i| {
            let r = runner.clone();
            let o = origin.clone();
            std::thread::spawn(move || {
                r.submit_job(
                    Scheme::Http,
                    &o,
                    "/execute",
                    b"1+1",
                    &format!("recover-job-{i}"),
                    &format!("agent-{i}"),
                )
            })
        })
        .collect();

    for h in handles {
        let outcome = h.join().unwrap();
        assert!(
            outcome.is_success(),
            "expected recovery after CircuitOpen requeue, got {outcome:?}"
        );
    }
    assert_eq!(client.breakers().state(&origin.key()), circuit_breaker::State::Closed);
}

/// Replay helper: 24 agents x 3 rounds = 72 jobs against a loopback server
/// killed at 0.35s and restarted at 1.25s, with a 1s breaker hold.
/// Returns (succeeded, failed_retryable, duplicate_executions, requeue_logs).
fn replay_24_agent_kill_restart(backoff_cap: Duration) -> (usize, usize, usize, Vec<String>) {
    use std::collections::HashSet;
    use std::net::TcpStream;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let kill_flag = Arc::new(AtomicBool::new(false));
    let stop_all = Arc::new(AtomicBool::new(false));
    let seen_ids = Arc::new(Mutex::new(HashSet::<String>::new()));
    let duplicates = Arc::new(AtomicUsize::new(0));

    let spawn_server = |port: u16,
                        kill_flag: Arc<AtomicBool>,
                        stop_all: Arc<AtomicBool>,
                        seen_ids: Arc<Mutex<HashSet<String>>>,
                        duplicates: Arc<AtomicUsize>| {
        let listener = TcpListener::bind(("127.0.0.1", port)).unwrap();
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let mut active: Vec<TcpStream> = Vec::new();
            while !kill_flag.load(Ordering::SeqCst) && !stop_all.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                        if let Ok(clone) = stream.try_clone() {
                            active.push(clone);
                        }
                        let kf = kill_flag.clone();
                        let sa = stop_all.clone();
                        let seen = seen_ids.clone();
                        let dups = duplicates.clone();
                        std::thread::spawn(move || {
                            let mut s = stream;
                            while !kf.load(Ordering::SeqCst) && !sa.load(Ordering::SeqCst) {
                                let Some((_first_line, idem_key)) = read_http_request(&mut s)
                                else {
                                    break;
                                };
                                // Simulate ~30ms execution so round 1 finishes near 0.35s.
                                std::thread::sleep(Duration::from_millis(30));
                                if kf.load(Ordering::SeqCst) {
                                    let _ = s.shutdown(std::net::Shutdown::Both);
                                    break;
                                }
                                if let Some(key) = idem_key {
                                    let mut guard = seen.lock().unwrap();
                                    if !guard.insert(key) {
                                        dups.fetch_add(1, Ordering::SeqCst);
                                    }
                                }
                                if s.write_all(
                                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
                                )
                                .is_err()
                                {
                                    break;
                                }
                            }
                        });
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            for s in active {
                let _ = s.shutdown(std::net::Shutdown::Both);
            }
            drop(listener);
        });
    };

    // Start initial server instance.
    spawn_server(
        port,
        kill_flag.clone(),
        stop_all.clone(),
        seen_ids.clone(),
        duplicates.clone(),
    );

    // Kill at 0.35s, restart on the same port at 1.25s (0.9s outage).
    let kf_ctrl = kill_flag.clone();
    let sa_ctrl = stop_all.clone();
    let seen_ctrl = seen_ids.clone();
    let dups_ctrl = duplicates.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(350));
        kf_ctrl.store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(900));
        let new_kill = Arc::new(AtomicBool::new(false));
        spawn_server(port, new_kill, sa_ctrl, seen_ctrl, dups_ctrl);
    });

    let mut cfg = test_config(ProxyMode::Direct);
    cfg.max_attempts = 1;
    cfg.pool.max_per_origin = 4;
    cfg.pool.max_queue_per_origin = 64;
    cfg.breaker.failure_threshold = 5;
    cfg.breaker.open_hold_min = Duration::from_secs(1);
    cfg.breaker.open_hold_max = Duration::from_secs(1);
    cfg.breaker.max_hold = Duration::from_secs(2);
    cfg.breaker.probe_timeout = Duration::from_secs(5);
    let client = Arc::new(Client::new(cfg).unwrap());
    let origin = Origin::new("127.0.0.1", port);

    let requeue_logs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let rl_cb = requeue_logs.clone();
    let runner = Arc::new(RsiRunner::new(
        client,
        RsiConfig {
            max_retries: 3,
            backoff_base: Duration::from_millis(80),
            backoff_cap,
            escalation_hold: Duration::from_millis(700),
        },
        Some(Arc::new(move |line: &str| {
            if line.contains("requeue") {
                rl_cb.lock().unwrap().push(line.to_string());
            }
        })),
    ));

    let handles: Vec<_> = (0..24)
        .map(|a| {
            let r = runner.clone();
            let o = origin.clone();
            std::thread::spawn(move || {
                let mut ok = 0usize;
                let mut retryable = 0usize;
                for round in 0..3 {
                    let job_id = format!("replay-a{a}-r{round}");
                    let outcome = r.submit_job(
                        Scheme::Http,
                        &o,
                        "/execute",
                        b"1+1",
                        &job_id,
                        &format!("agent-{a}"),
                    );
                    if outcome.is_success() {
                        ok += 1;
                    } else if matches!(outcome, JobOutcome::FailedRetryable { .. }) {
                        retryable += 1;
                    }
                }
                (ok, retryable)
            })
        })
        .collect();

    let mut total_ok = 0usize;
    let mut total_retryable = 0usize;
    for h in handles {
        let (ok, r) = h.join().unwrap();
        total_ok += ok;
        total_retryable += r;
    }
    stop_all.store(true, Ordering::SeqCst);

    let dups = duplicates.load(Ordering::SeqCst);
    let logs = requeue_logs.lock().unwrap().clone();
    (total_ok, total_retryable, dups, logs)
}

#[test]
fn regression_24_agents_kill_035s_restart_125s_recovers_72_of_72_and_old_failfast_fails() {
    // Old behavior (immediate FailedRetryable on CircuitOpen, simulated via backoff_cap=0):
    // must FAIL to recover all 72 jobs, reproducing the MacBook failure pattern.
    let (old_ok, old_retryable, _, _) = replay_24_agent_kill_restart(Duration::ZERO);
    assert!(
        old_ok < 72 && old_retryable > 0,
        "expected old immediate-fail-fast behavior to drop recovery jobs, got ok={old_ok}, retryable={old_retryable}"
    );

    // Fixed behavior (requeue same job_id after remaining_hold + jitter when <= backoff_cap):
    // must recover 72/72 with 0 failed_retryable, 0 duplicate executions, and logged requeues.
    let (ok, retryable, dups, logs) = replay_24_agent_kill_restart(Duration::from_millis(1500));
    assert_eq!(ok, 72, "expected 72/72 recovery, got {ok}/72 (retryable={retryable})");
    assert_eq!(retryable, 0, "expected 0 failed_retryable, got {retryable}");
    assert_eq!(dups, 0, "expected 0 duplicate executions, got {dups}");
    assert!(
        !logs.is_empty(),
        "expected logged CircuitOpen requeue events during recovery"
    );
}

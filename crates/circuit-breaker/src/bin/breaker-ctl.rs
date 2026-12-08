//! `breaker-ctl`: CLI for inspecting per-origin circuit breaker state,
//! running manual recovery actions (`force-probe`, `reset`) logged with
//! who/when/why, and running live trip->probe->recovery & stuck-breaker demos.

use circuit_breaker::{
    BreakerEvent, BreakerWatchdog, Config, Outcome, Registry, State, WatchdogConfig,
};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn usage() {
    eprintln!(
        "Usage:
  breaker-ctl status [--state-file <path>]
  breaker-ctl force-probe --origin <host:port> --who <operator> --why <reason> [--state-file <path>] [--probe-tcp]
  breaker-ctl reset --origin <host:port> --who <operator> --why <reason> [--state-file <path>]
  breaker-ctl demo"
    );
}

fn flag_val(args: &[String], name: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == name)
        .map(|w| w[1].clone())
}

fn print_status(reg: &Registry) {
    let snaps = reg.statuses();
    println!(
        "{:<24} {:<10} {:<8} {:<14} {:<16} {:<14} {}",
        "ORIGIN",
        "STATE",
        "FAILS",
        "REM_HOLD_MS",
        "FAILED_PROBES",
        "LAST_TRIP_MS",
        "LAST_TRIP_REASON"
    );
    if snaps.is_empty() {
        println!("(no origins recorded)");
        return;
    }
    for s in snaps {
        let trip_ts = s
            .last_trip_unix_ms
            .map(|t| t.to_string())
            .unwrap_or_else(|| "-".into());
        let reason = s.last_trip_reason.unwrap_or_else(|| "-".into());
        println!(
            "{:<24} {:<10} {:<8} {:<14} {:<16} {:<14} {}",
            s.origin,
            s.state.as_str(),
            s.consecutive_failures,
            s.remaining_hold_ms,
            s.consecutive_failed_probes,
            trip_ts,
            reason
        );
    }
}

fn tcp_probe(origin: &str) -> Result<(), String> {
    use std::net::ToSocketAddrs;
    let addrs: Vec<_> = origin
        .to_socket_addrs()
        .map_err(|e| format!("failed to resolve {origin}: {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("no addresses resolved for {origin}"));
    }
    let mut last_err = String::new();
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, Duration::from_millis(500)) {
            Ok(_) => return Ok(()),
            Err(e) => last_err = format!("tcp connect to {addr} failed: {e}"),
        }
    }
    Err(last_err)
}

fn run_demo() {
    let logger = Arc::new(|ev: &BreakerEvent| {
        println!("{}", ev.format_log_line());
    });

    println!("=== Proof 1: kill-server / restart replay (trip -> probe -> recovery) ===");
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind demo server");
    let port = listener.local_addr().unwrap().port();
    let origin = format!("127.0.0.1:{port}");
    // Kill the server immediately so 5 network errors trip the breaker.
    drop(listener);

    let cfg = Config {
        failure_threshold: 5,
        open_hold_min: Duration::from_millis(120),
        open_hold_max: Duration::from_millis(120),
        max_hold: Duration::from_millis(240),
        probe_timeout: Duration::from_secs(5),
    };
    let reg = Arc::new(Registry::new(cfg).with_event_logger(logger.clone()));

    for _ in 0..5 {
        if reg.allow_request(&origin) {
            let _ = tcp_probe(&origin);
            reg.record(&origin, Outcome::NetworkError);
        }
    }
    print_status(&reg);

    // Start watchdog: first probe runs while server is still down (fails),
    // then restart server so the next half-open probe succeeds and closes.
    let stop = Arc::new(AtomicBool::new(false));
    let watchdog = BreakerWatchdog::new(
        reg.clone(),
        WatchdogConfig {
            poll_interval: Duration::from_millis(30),
            max_failed_probes: 3,
        },
        Arc::new(tcp_probe),
    );
    let handle = watchdog.spawn(stop.clone());

    std::thread::sleep(Duration::from_millis(180));
    let restarted = TcpListener::bind(("127.0.0.1", port)).expect("restart demo server");
    std::thread::sleep(Duration::from_millis(350));
    stop.store(true, Ordering::SeqCst);
    let _ = handle.join();
    print_status(&reg);
    assert_eq!(reg.state(&origin), State::Closed);
    drop(restarted);

    println!();
    println!("=== Proof 2: manual forced probe recovering a stuck-Open breaker ===");
    let stuck_cfg = Config {
        failure_threshold: 5,
        open_hold_min: Duration::from_secs(60),
        open_hold_max: Duration::from_secs(60),
        max_hold: Duration::from_secs(300),
        probe_timeout: Duration::from_secs(5),
    };
    let stuck_reg = Arc::new(Registry::new(stuck_cfg).with_event_logger(logger));
    let l2 = TcpListener::bind("127.0.0.1:0").expect("bind stuck demo port");
    let port2 = l2.local_addr().unwrap().port();
    let origin2 = format!("127.0.0.1:{port2}");
    drop(l2);

    for _ in 0..5 {
        if stuck_reg.allow_request(&origin2) {
            stuck_reg.record(&origin2, Outcome::NetworkError);
        }
    }
    print_status(&stuck_reg);
    assert_eq!(stuck_reg.state(&origin2), State::Open);

    // Server comes back while breaker still has ~60s hold remaining.
    let live2 = TcpListener::bind(("127.0.0.1", port2)).expect("restart stuck demo server");
    stuck_reg.force_half_open(&origin2, "operator-cli", "server restored; verifying path");
    assert!(stuck_reg.allow_request(&origin2));
    tcp_probe(&origin2).expect("manual probe should connect to restored server");
    stuck_reg.record(&origin2, Outcome::Success);
    stuck_reg.emit_event(BreakerEvent {
        kind: "breaker_recovered",
        timestamp_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0),
        origin: origin2.clone(),
        state: State::Closed,
        reason: "manual forced probe succeeded; breaker closed".to_string(),
        who: Some("operator-cli".to_string()),
        why: Some("server restored; verifying path".to_string()),
    });
    print_status(&stuck_reg);
    assert_eq!(stuck_reg.state(&origin2), State::Closed);
    drop(live2);
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let Some(cmd) = args.get(1).map(String::as_str) else {
        usage();
        std::process::exit(2);
    };

    if cmd == "demo" {
        run_demo();
        return;
    }

    let state_path = flag_val(&args, "--state-file")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("breaker-state.tsv"));
    let cfg = Config::default();
    let reg = if state_path.exists() {
        Registry::load_state_file(&state_path, cfg).unwrap_or_else(|e| {
            eprintln!("failed to load {}: {e}", state_path.display());
            std::process::exit(1);
        })
    } else {
        Registry::new(cfg)
    };

    match cmd {
        "status" => {
            print_status(&reg);
        }
        "force-probe" => {
            let origin = flag_val(&args, "--origin").unwrap_or_else(|| {
                usage();
                std::process::exit(2);
            });
            let who = flag_val(&args, "--who").unwrap_or_else(|| {
                eprintln!("--who is required for manual actions");
                std::process::exit(2);
            });
            let why = flag_val(&args, "--why").unwrap_or_else(|| {
                eprintln!("--why is required for manual actions");
                std::process::exit(2);
            });
            let ev = reg.force_half_open(&origin, &who, &why);
            println!("{}", ev.format_log_line());
            if args.iter().any(|a| a == "--probe-tcp") && reg.allow_request(&origin) {
                match tcp_probe(&origin) {
                    Ok(()) => {
                        reg.record(&origin, Outcome::Success);
                        let rec = BreakerEvent {
                            kind: "breaker_recovered",
                            timestamp_ms: ev.timestamp_ms,
                            origin: origin.clone(),
                            state: State::Closed,
                            reason: "manual tcp probe succeeded; breaker closed".into(),
                            who: Some(who),
                            why: Some(why),
                        };
                        println!("{}", rec.format_log_line());
                    }
                    Err(err) => {
                        reg.record(&origin, Outcome::NetworkError);
                        let fail = BreakerEvent {
                            kind: "breaker_probe_failed",
                            timestamp_ms: ev.timestamp_ms,
                            origin: origin.clone(),
                            state: State::Open,
                            reason: format!("manual tcp probe failed: {err}"),
                            who: Some(who),
                            why: Some(why),
                        };
                        println!("{}", fail.format_log_line());
                    }
                }
            }
            if let Err(e) = reg.save_state_file(&state_path) {
                eprintln!("warning: could not save {}: {e}", state_path.display());
            }
            print_status(&reg);
        }
        "reset" => {
            let origin = flag_val(&args, "--origin").unwrap_or_else(|| {
                usage();
                std::process::exit(2);
            });
            let who = flag_val(&args, "--who").unwrap_or_else(|| {
                eprintln!("--who is required for manual actions");
                std::process::exit(2);
            });
            let why = flag_val(&args, "--why").unwrap_or_else(|| {
                eprintln!("--why is required for manual actions");
                std::process::exit(2);
            });
            let ev = reg.manual_reset(&origin, &who, &why);
            println!("{}", ev.format_log_line());
            if let Err(e) = reg.save_state_file(&state_path) {
                eprintln!("warning: could not save {}: {e}", state_path.display());
            }
            print_status(&reg);
        }
        _ => {
            usage();
            std::process::exit(2);
        }
    }
}

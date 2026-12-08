//! Per-origin circuit breaker: Closed / Open / Half-Open.
//!
//! Trips to Open after 5 consecutive underlying network errors
//! (RST, `ECONNREFUSED`, timeout); HTTP 4xx does not count. While Open,
//! background work is rejected locally with zero socket cost; after a
//! jittered 30–60 s hold (doubled on each failed Half-Open probe, capped
//! at 5 minutes) a single probe is allowed. See `docs/SPEC.md` §4.3.
//!
//! No external dependencies: jitter uses a small xorshift PRNG seeded
//! from the system clock, so the crate builds offline.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn now_unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

/// Configuration for [`CircuitBreaker`]. Defaults follow SPEC §4.3.
#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// Consecutive counted failures that trip Closed -> Open.
    pub failure_threshold: u32,
    /// Lower bound of the jittered Open hold.
    pub open_hold_min: Duration,
    /// Upper bound of the jittered Open hold.
    pub open_hold_max: Duration,
    /// Absolute cap on the Open hold after repeated failed probes.
    pub max_hold: Duration,
    /// A Half-Open probe that has not reported within this time counts
    /// as a failed probe, so a lost probe cannot wedge the breaker.
    pub probe_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            open_hold_min: Duration::from_secs(30),
            open_hold_max: Duration::from_secs(60),
            max_hold: Duration::from_secs(300),
            probe_timeout: Duration::from_secs(30),
        }
    }
}

impl Config {
    /// Short holds for tests and the trip harness. Same threshold and
    /// doubling rules as the spec defaults; only the clock is faster.
    pub fn test_config() -> Self {
        Self {
            failure_threshold: 5,
            open_hold_min: Duration::from_millis(2000),
            open_hold_max: Duration::from_millis(4000),
            max_hold: Duration::from_secs(30),
            probe_timeout: Duration::from_secs(5),
        }
    }
}

/// What a request produced, as the breaker sees it.
///
/// Callers classify: any response from the server (any HTTP status,
/// including 4xx) is [`Outcome::Success`] — the network path works.
/// Only transport-level failures count toward the trip threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The server responded (any HTTP status). Resets the consecutive
    /// failure count; in Half-Open it closes the breaker.
    Success,
    /// Underlying network error: TCP RST, `ECONNREFUSED`, or timeout.
    /// Counts toward the trip threshold.
    NetworkError,
    /// A failure that is neither a network error nor a server response
    /// (e.g. a local validation error). Never counts toward the trip
    /// threshold and never resets the failure count — except in
    /// Half-Open, where any outcome other than a network error proves
    /// the path works and closes the breaker.
    NonNetworkError,
}

/// Breaker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Closed,
    Open,
    HalfOpen,
}

/// One recorded state transition, with the reason it happened.
#[derive(Debug, Clone)]
pub struct Transition {
    pub from: State,
    pub to: State,
    pub at: Instant,
    pub reason: &'static str,
}

/// Per-origin circuit breaker (SPEC §4.3).
pub struct CircuitBreaker {
    config: Config,
    state: State,
    consecutive_failures: u32,
    consecutive_failed_probes: u32,
    opened_at: Option<Instant>,
    last_trip_reason: Option<String>,
    last_trip_unix_ms: Option<u128>,
    hold: Duration,
    probe_in_flight: bool,
    probe_started: Option<Instant>,
    timed_out_probe: bool,
    trips: u64,
    rejected: u64,
    half_open_entries: u64,
    events: Vec<Transition>,
    rng_state: u64,
}

/// Point-in-time per-origin breaker status for CLI / operator inspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BreakerSnapshot {
    pub origin: String,
    pub state: State,
    pub consecutive_failures: u32,
    pub remaining_hold_ms: u64,
    pub current_hold_ms: u64,
    pub last_trip_reason: Option<String>,
    pub last_trip_unix_ms: Option<u128>,
    pub consecutive_failed_probes: u32,
    pub trips: u64,
}

/// Structured audit/observability event emitted for every trip, probe,
/// recovery, escalation, and manual operator action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BreakerEvent {
    pub kind: &'static str,
    pub timestamp_ms: u128,
    pub origin: String,
    pub state: State,
    pub reason: String,
    pub who: Option<String>,
    pub why: Option<String>,
}

impl BreakerEvent {
    pub fn format_log_line(&self) -> String {
        let mut line = format!(
            "{} ts_ms={} origin={} state={} reason=\"{}\"",
            self.kind,
            self.timestamp_ms,
            self.origin,
            self.state.as_str(),
            self.reason.replace('"', "'")
        );
        if let Some(who) = &self.who {
            line.push_str(&format!(" who=\"{}\"", who.replace('"', "'")));
        }
        if let Some(why) = &self.why {
            line.push_str(&format!(" why=\"{}\"", why.replace('"', "'")));
        }
        line
    }
}

/// Callback invoked for every structured [`BreakerEvent`].
pub type EventLogger = Arc<dyn Fn(&BreakerEvent) + Send + Sync>;

impl CircuitBreaker {
    pub fn new(config: Config) -> Self {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e3779b97f4a7c15)
            ^ (std::process::id() as u64).wrapping_mul(0x2545f4914f6cdd1d);
        let mut cb = Self {
            config,
            state: State::Closed,
            consecutive_failures: 0,
            consecutive_failed_probes: 0,
            opened_at: None,
            last_trip_reason: None,
            last_trip_unix_ms: None,
            hold: Duration::from_secs(0),
            probe_in_flight: false,
            probe_started: None,
            timed_out_probe: false,
            trips: 0,
            rejected: 0,
            half_open_entries: 0,
            events: Vec::new(),
            rng_state: seed | 1,
        };
        cb.hold = cb.jittered_hold(config.open_hold_min, config.open_hold_max);
        cb
    }

    /// Current state. Applies lazy expiry: an Open breaker whose hold
    /// has expired is reported (and recorded) as Half-Open.
    pub fn state(&mut self) -> State {
        self.refresh();
        self.state
    }

    /// Whether a request may proceed. Closed: yes. Open: no (the call
    /// is rejected locally — no socket is opened). Half-Open: exactly
    /// one probe is allowed; further calls are rejected until the probe
    /// reports via [`CircuitBreaker::record`].
    pub fn allow_request(&mut self) -> bool {
        self.refresh();
        match self.state {
            State::Closed => true,
            State::Open => {
                self.rejected += 1;
                false
            }
            State::HalfOpen => {
                if self.probe_in_flight {
                    self.rejected += 1;
                    false
                } else {
                    self.probe_in_flight = true;
                    self.probe_started = Some(Instant::now());
                    true
                }
            }
        }
    }

    /// Report the outcome of an allowed request.
    pub fn record(&mut self, outcome: Outcome) {
        self.refresh();
        match (self.state, outcome) {
            (State::HalfOpen, Outcome::NetworkError) => {
                self.probe_in_flight = false;
                self.consecutive_failed_probes += 1;
                self.hold = std::cmp::min(self.hold * 2, self.config.max_hold);
                self.transition(State::Open, "half-open probe failed; hold doubled");
                self.trips += 1;
            }
            (State::HalfOpen, _) => {
                // Any non-network outcome proves the path works.
                self.probe_in_flight = false;
                self.consecutive_failures = 0;
                self.consecutive_failed_probes = 0;
                self.hold =
                    self.jittered_hold(self.config.open_hold_min, self.config.open_hold_max);
                self.transition(State::Closed, "half-open probe succeeded");
            }
            (State::Closed, Outcome::Success) => {
                self.consecutive_failures = 0;
            }
            (State::Closed, Outcome::NetworkError) => {
                self.consecutive_failures += 1;
                if self.consecutive_failures >= self.config.failure_threshold {
                    self.hold =
                        self.jittered_hold(self.config.open_hold_min, self.config.open_hold_max);
                    self.transition(State::Open, "failure threshold reached");
                    self.trips += 1;
                }
            }
            (State::Closed, Outcome::NonNetworkError) => {
                // Neutral: does not count, does not reset.
            }
            (State::Open, Outcome::Success) if self.timed_out_probe => {
                // A slow half-open probe whose probe_timeout elapsed before
                // the response arrived succeeded: the path is healthy.
                self.probe_in_flight = false;
                self.probe_started = None;
                self.timed_out_probe = false;
                self.consecutive_failures = 0;
                self.hold =
                    self.jittered_hold(self.config.open_hold_min, self.config.open_hold_max);
                self.transition(State::Closed, "late half-open probe succeeded; closing breaker");
            }
            (State::Open, _) => {
                // Pre-trip responses and non-successes while Open do not cancel cooldown.
            }
        }
    }

    /// Give back an allowed request that never reached the network (for
    /// example the connection pool refused it). In Half-Open this frees
    /// the probe slot without a verdict; otherwise it is a no-op.
    pub fn abandon(&mut self) {
        if self.state == State::HalfOpen {
            self.probe_in_flight = false;
            self.probe_started = None;
        }
    }

    /// Half-Open with its single probe slot still free.
    pub fn probe_slot_free(&mut self) -> bool {
        self.refresh();
        self.state == State::HalfOpen && !self.probe_in_flight
    }

    /// How many times this breaker has entered Half-Open: identifies the
    /// current cooldown, so a caller can allow one probe per cooldown.
    pub fn cooldown_epoch(&self) -> u64 {
        self.half_open_entries
    }

    /// Consecutive counted failures since the last success (Closed only).
    pub fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

    /// Number of transitions into Open (trips + failed Half-Open probes).
    pub fn trips(&self) -> u64 {
        self.trips
    }

    /// Number of requests rejected locally while Open / probe in flight.
    pub fn rejected(&self) -> u64 {
        self.rejected
    }

    /// The hold currently in effect (jittered on trip, doubled on each
    /// failed probe, capped at `config.max_hold`).
    pub fn current_hold(&self) -> Duration {
        self.hold
    }

    /// Remaining time until the Open hold expires (`Some(Duration::ZERO)`
    /// when Half-Open with a probe in flight, `None` when Closed).
    pub fn remaining_hold(&mut self) -> Option<Duration> {
        self.refresh();
        match self.state {
            State::Closed => None,
            State::HalfOpen => Some(Duration::ZERO),
            State::Open => {
                let rem = self
                    .opened_at
                    .map(|at| self.hold.saturating_sub(at.elapsed()))
                    .unwrap_or(self.hold);
                Some(rem)
            }
        }
    }

    /// Force an Open breaker immediately into Half-Open so a manual probe
    /// can run without waiting for the remaining cooldown.
    pub fn force_half_open(&mut self) {
        self.refresh();
        self.opened_at = None;
        self.probe_in_flight = false;
        self.probe_started = None;
        self.timed_out_probe = false;
        self.transition(State::HalfOpen, "manual force half-open probe");
    }

    /// Manually reset a stuck breaker directly to Closed.
    pub fn manual_reset(&mut self) {
        self.refresh();
        self.opened_at = None;
        self.probe_in_flight = false;
        self.probe_started = None;
        self.timed_out_probe = false;
        self.consecutive_failures = 0;
        self.consecutive_failed_probes = 0;
        self.hold = self.jittered_hold(self.config.open_hold_min, self.config.open_hold_max);
        self.transition(State::Closed, "manual breaker reset");
    }

    /// Snapshot of current breaker state for CLI / observability output.
    pub fn snapshot(&mut self, origin: &str) -> BreakerSnapshot {
        let rem_ms = self
            .remaining_hold()
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        BreakerSnapshot {
            origin: origin.to_string(),
            state: self.state,
            consecutive_failures: self.consecutive_failures,
            remaining_hold_ms: rem_ms,
            current_hold_ms: self.hold.as_millis() as u64,
            last_trip_reason: self.last_trip_reason.clone(),
            last_trip_unix_ms: self.last_trip_unix_ms,
            consecutive_failed_probes: self.consecutive_failed_probes,
            trips: self.trips,
        }
    }

    /// Recorded state transitions, in order.
    pub fn events(&self) -> &[Transition] {
        &self.events
    }

    fn refresh(&mut self) {
        if self.state == State::HalfOpen && self.probe_in_flight {
            if let Some(started) = self.probe_started {
                if started.elapsed() >= self.config.probe_timeout {
                    self.probe_in_flight = false;
                    self.probe_started = None;
                    self.timed_out_probe = true;
                    self.hold = std::cmp::min(self.hold * 2, self.config.max_hold);
                    self.transition(State::Open, "half-open probe timed out; hold doubled");
                    self.trips += 1;
                }
            }
        }
        if self.state == State::Open {
            if let Some(opened) = self.opened_at {
                if opened.elapsed() >= self.hold {
                    self.probe_in_flight = false;
                    self.transition(State::HalfOpen, "open hold expired");
                }
            }
        }
    }

    fn transition(&mut self, to: State, reason: &'static str) {
        let from = self.state;
        if to == State::Open {
            self.opened_at = Some(Instant::now());
            self.last_trip_reason = Some(reason.to_string());
            self.last_trip_unix_ms = Some(now_unix_ms());
        }
        if to == State::HalfOpen {
            self.half_open_entries += 1;
            self.timed_out_probe = false;
        }
        if to == State::Closed {
            self.timed_out_probe = false;
            self.consecutive_failed_probes = 0;
        }
        self.state = to;
        self.events.push(Transition {
            from,
            to,
            at: Instant::now(),
            reason,
        });
    }

    fn jittered_hold(&mut self, min: Duration, max: Duration) -> Duration {
        let span_nanos = max.saturating_sub(min).as_nanos() as u64;
        if span_nanos == 0 {
            return min;
        }
        min + Duration::from_nanos(self.next_u64() % (span_nanos + 1))
    }

    fn next_u64(&mut self) -> u64 {
        // xorshift64star; no external RNG dependency.
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        x.wrapping_mul(0x2545f4914f6cdd1d)
    }
}

impl State {
    /// Numeric gauge value for metrics: Closed 0, Half-Open 1, Open 2.
    pub fn as_metric(self) -> u8 {
        match self {
            State::Closed => 0,
            State::HalfOpen => 1,
            State::Open => 2,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            State::Closed => "Closed",
            State::HalfOpen => "HalfOpen",
            State::Open => "Open",
        }
    }
}

/// Called on every breaker transition with the origin it belongs to.
pub type TransitionObserver = Arc<dyn Fn(&str, &Transition) + Send + Sync>;

/// Thread-safe set of per-origin breakers shared by a client, its
/// connection pool callers and the background queue (SPEC §4.3, §4.4).
pub struct Registry {
    config: Config,
    breakers: Mutex<HashMap<String, CircuitBreaker>>,
    observer: Option<TransitionObserver>,
    event_logger: Option<EventLogger>,
    event_log: Mutex<Vec<BreakerEvent>>,
}

impl Registry {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            breakers: Mutex::new(HashMap::new()),
            observer: None,
            event_logger: None,
            event_log: Mutex::new(Vec::new()),
        }
    }

    /// Log / metric hook fired on every transition (SPEC §4.3, §5).
    pub fn with_observer(mut self, observer: TransitionObserver) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Structured event logger called on every trip, probe, recovery,
    /// escalation, and manual operator action.
    pub fn with_event_logger(mut self, logger: EventLogger) -> Self {
        self.event_logger = Some(logger);
        self
    }

    /// Emit and record a structured [`BreakerEvent`].
    pub fn emit_event(&self, ev: BreakerEvent) {
        if let Some(logger) = &self.event_logger {
            logger(&ev);
        }
        self.event_log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(ev);
    }

    /// All recorded structured events in chronological order.
    pub fn event_log(&self) -> Vec<BreakerEvent> {
        self.event_log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn with<T>(&self, origin: &str, f: impl FnOnce(&mut CircuitBreaker) -> T) -> T {
        let mut emitted = Vec::new();
        let out = {
            let mut map = self.breakers.lock().unwrap_or_else(|e| e.into_inner());
            let b = map
                .entry(origin.to_string())
                .or_insert_with(|| CircuitBreaker::new(self.config));
            let before = b.events.len();
            let out = f(b);
            for t in &b.events[before..] {
                if let Some(obs) = &self.observer {
                    obs(origin, t);
                }
                if t.to == State::Open {
                    emitted.push(BreakerEvent {
                        kind: "breaker_trip",
                        timestamp_ms: now_unix_ms(),
                        origin: origin.to_string(),
                        state: State::Open,
                        reason: t.reason.to_string(),
                        who: None,
                        why: None,
                    });
                }
            }
            out
        };
        for ev in emitted {
            self.emit_event(ev);
        }
        out
    }

    pub fn allow_request(&self, origin: &str) -> bool {
        self.with(origin, |b| b.allow_request())
    }

    pub fn record(&self, origin: &str, outcome: Outcome) {
        self.with(origin, |b| b.record(outcome))
    }

    /// Record `outcome` and, if this call caused the breaker to open (or
    /// re-open from Half-Open), return `(trips, current_hold, reason)`.
    pub fn record_and_check_opened(
        &self,
        origin: &str,
        outcome: Outcome,
    ) -> Option<(u64, Duration, &'static str)> {
        self.with(origin, |b| {
            let trips_before = b.trips();
            b.record(outcome);
            if b.trips() > trips_before && b.state == State::Open {
                let reason = b
                    .events
                    .last()
                    .map(|t| t.reason)
                    .unwrap_or("failure threshold reached");
                Some((b.trips(), b.current_hold(), reason))
            } else {
                None
            }
        })
    }

    pub fn abandon(&self, origin: &str) {
        self.with(origin, |b| b.abandon())
    }

    pub fn state(&self, origin: &str) -> State {
        self.with(origin, |b| b.state())
    }

    /// Remaining Open hold duration for `origin` (`Some(Duration::ZERO)` if
    /// Half-Open with a probe in flight, `None` if Closed).
    pub fn remaining_hold(&self, origin: &str) -> Option<Duration> {
        self.with(origin, |b| b.remaining_hold())
    }

    /// Detailed status snapshot of a single origin's breaker state.
    pub fn status(&self, origin: &str) -> BreakerSnapshot {
        self.with(origin, |b| b.snapshot(origin))
    }

    /// Detailed status snapshots for all known origins, sorted by origin name.
    pub fn statuses(&self) -> Vec<BreakerSnapshot> {
        let mut map = self.breakers.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<BreakerSnapshot> = map
            .iter_mut()
            .map(|(origin, b)| b.snapshot(origin))
            .collect();
        out.sort_by(|a, b| a.origin.cmp(&b.origin));
        out
    }

    /// Manually force an origin's breaker into Half-Open so a probe runs
    /// immediately. Logs `who`, `when`, and `why`.
    pub fn force_half_open(&self, origin: &str, who: &str, why: &str) -> BreakerEvent {
        self.with(origin, |b| b.force_half_open());
        let ev = BreakerEvent {
            kind: "breaker_manual_force_probe",
            timestamp_ms: now_unix_ms(),
            origin: origin.to_string(),
            state: State::HalfOpen,
            reason: "manual force half-open probe".to_string(),
            who: Some(who.to_string()),
            why: Some(why.to_string()),
        };
        self.emit_event(ev.clone());
        ev
    }

    /// Manually reset a stuck breaker directly to Closed. Logs `who`, `when`, and `why`.
    pub fn manual_reset(&self, origin: &str, who: &str, why: &str) -> BreakerEvent {
        self.with(origin, |b| b.manual_reset());
        let ev = BreakerEvent {
            kind: "breaker_manual_reset",
            timestamp_ms: now_unix_ms(),
            origin: origin.to_string(),
            state: State::Closed,
            reason: "manual breaker reset".to_string(),
            who: Some(who.to_string()),
            why: Some(why.to_string()),
        };
        self.emit_event(ev.clone());
        ev
    }

    /// Persist per-origin breaker snapshots atomically (write temp + rename)
    /// to a tab-separated state file for external CLI inspection (`breaker-ctl`).
    pub fn save_state_file(&self, path: &std::path::Path) -> std::io::Result<()> {
        let snaps = self.statuses();
        let saved_at = now_unix_ms();
        let mut buf = String::from(
            "# origin\tstate\tconsecutive_failures\tremaining_hold_ms\tlast_trip_unix_ms\tconsecutive_failed_probes\ttrips\tlast_trip_reason\tsaved_at_unix_ms\tcurrent_hold_ms\n",
        );
        for s in snaps {
            let reason = s
                .last_trip_reason
                .unwrap_or_else(|| "-".into())
                .replace(['\t', '\n', '\r'], " ");
            let trip_ts = s
                .last_trip_unix_ms
                .map(|t| t.to_string())
                .unwrap_or_else(|| "-".into());
            buf.push_str(&format!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                s.origin,
                s.state.as_str(),
                s.consecutive_failures,
                s.remaining_hold_ms,
                trip_ts,
                s.consecutive_failed_probes,
                s.trips,
                reason,
                saved_at,
                s.current_hold_ms
            ));
        }
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        {
            use std::io::Write;
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
                let mode = std::fs::metadata(path)
                    .map(|m| m.permissions().mode() & 0o777)
                    .unwrap_or(0o600);
                opts.mode(mode);
            }
            let mut f = opts.open(&tmp)?;
            f.write_all(buf.as_bytes())?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, path)
    }

    /// Load breaker snapshots from a state file written by [`Self::save_state_file`],
    /// accounting for wall-clock time elapsed since the file was saved and
    /// preserving the backed-off hold duration across Half-Open saves.
    pub fn load_state_file(path: &std::path::Path, config: Config) -> std::io::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let now = now_unix_ms();
        let reg = Self::new(config);
        let mut map = reg.breakers.lock().unwrap_or_else(|e| e.into_inner());
        for line in text.lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = line.split('\t').collect();
            if parts.len() < 8 {
                continue;
            }
            let mut b = CircuitBreaker::new(config);
            b.state = match parts[1] {
                "Open" => State::Open,
                "HalfOpen" => State::HalfOpen,
                _ => State::Closed,
            };
            b.consecutive_failures = parts[2].parse().unwrap_or(0);
            let rem_ms: u64 = parts[3].parse().unwrap_or(0);
            let saved_at: u128 = parts
                .get(8)
                .and_then(|s| s.parse().ok())
                .unwrap_or(now);
            let saved_hold_ms: Option<u64> = parts.get(9).and_then(|s| s.parse().ok());
            if let Some(h) = saved_hold_ms {
                if h > 0 {
                    b.hold = Duration::from_millis(h);
                }
            }
            if b.state == State::Open {
                let elapsed_ms = now.saturating_sub(saved_at).min(u64::MAX as u128) as u64;
                if elapsed_ms >= rem_ms {
                    b.state = State::HalfOpen;
                    b.opened_at = None;
                } else {
                    let left_ms = rem_ms - elapsed_ms;
                    let total_hold_ms = saved_hold_ms.unwrap_or(rem_ms).max(left_ms);
                    b.hold = Duration::from_millis(total_hold_ms);
                    let already_elapsed = Duration::from_millis(total_hold_ms - left_ms);
                    b.opened_at = Instant::now().checked_sub(already_elapsed).or_else(|| {
                        b.hold = Duration::from_millis(left_ms);
                        Some(Instant::now())
                    });
                }
            }
            b.last_trip_unix_ms = if parts[4] == "-" {
                None
            } else {
                parts[4].parse().ok()
            };
            b.consecutive_failed_probes = parts[5].parse().unwrap_or(0);
            b.trips = parts[6].parse().unwrap_or(0);
            b.last_trip_reason = if parts[7] == "-" {
                None
            } else {
                Some(parts[7].to_string())
            };
            map.insert(parts[0].to_string(), b);
        }
        drop(map);
        Ok(reg)
    }

    /// True when every known breaker is Closed. Background work stays
    /// paused while any breaker is Open or Half-Open: it resumes only
    /// after a Half-Open probe succeeds.
    pub fn all_closed(&self) -> bool {
        let mut map = self.breakers.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = true;
        for (origin, b) in map.iter_mut() {
            let before = b.events.len();
            if b.state() != State::Closed {
                all = false;
            }
            if let Some(obs) = &self.observer {
                for t in &b.events[before..] {
                    obs(origin, t);
                }
            }
        }
        all
    }

    /// Origins whose breaker is Half-Open with the probe slot free, with
    /// their cooldown epoch ([`CircuitBreaker::cooldown_epoch`]).
    pub fn probe_candidates(&self) -> Vec<(String, u64)> {
        let mut map = self.breakers.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for (origin, b) in map.iter_mut() {
            let before = b.events.len();
            if b.probe_slot_free() {
                out.push((origin.clone(), b.cooldown_epoch()));
            }
            if let Some(obs) = &self.observer {
                for t in &b.events[before..] {
                    obs(origin, t);
                }
            }
        }
        out
    }

    /// `(origin, state, trips, rejected)` for every known origin.
    pub fn snapshot(&self) -> Vec<(String, State, u64, u64)> {
        let mut map = self.breakers.lock().unwrap_or_else(|e| e.into_inner());
        let mut v: Vec<_> = map
            .iter_mut()
            .map(|(o, b)| (o.clone(), b.state(), b.trips(), b.rejected()))
            .collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }
}

/// Configuration for [`BreakerWatchdog`].
#[derive(Debug, Clone, Copy)]
pub struct WatchdogConfig {
    /// How often the watchdog checks Open breakers for half-open expiry.
    pub poll_interval: Duration,
    /// Number of consecutive failed half-open probes before emitting
    /// `breaker_escalated`.
    pub max_failed_probes: u32,
}

impl Default for WatchdogConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(250),
            max_failed_probes: 3,
        }
    }
}

/// Probe function invoked by [`BreakerWatchdog`] for an origin at its
/// half-open point. Returns `Ok(())` when the origin is healthy again.
pub type ProbeFn = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

/// Background watchdog that ensures no Open breaker sits ignored in silence:
/// at every half-open point it probes automatically, closes and logs
/// `breaker_recovered` on success, logs `breaker_probe_failed` on failure,
/// and logs `breaker_escalated` after `max_failed_probes` consecutive failures.
pub struct BreakerWatchdog {
    registry: Arc<Registry>,
    config: WatchdogConfig,
    probe: ProbeFn,
}

impl BreakerWatchdog {
    pub fn new(registry: Arc<Registry>, config: WatchdogConfig, probe: ProbeFn) -> Self {
        Self {
            registry,
            config,
            probe,
        }
    }

    /// Run one watchdog pass across all known origins. Returns how many
    /// half-open probes were executed.
    pub fn tick(&self) -> usize {
        let snaps = self.registry.statuses();
        let mut probed = 0usize;
        for snap in snaps {
            if snap.state != State::HalfOpen {
                continue;
            }
            if !self.registry.allow_request(&snap.origin) {
                continue;
            }
            probed += 1;
            self.registry.emit_event(BreakerEvent {
                kind: "breaker_probe",
                timestamp_ms: now_unix_ms(),
                origin: snap.origin.clone(),
                state: State::HalfOpen,
                reason: "watchdog half-open probe started".to_string(),
                who: None,
                why: None,
            });
            match (self.probe)(&snap.origin) {
                Ok(()) => {
                    self.registry.record(&snap.origin, Outcome::Success);
                    self.registry.emit_event(BreakerEvent {
                        kind: "breaker_recovered",
                        timestamp_ms: now_unix_ms(),
                        origin: snap.origin.clone(),
                        state: State::Closed,
                        reason: "watchdog half-open probe succeeded; breaker closed".to_string(),
                        who: None,
                        why: None,
                    });
                }
                Err(err) => {
                    self.registry.record(&snap.origin, Outcome::NetworkError);
                    let after = self.registry.status(&snap.origin);
                    self.registry.emit_event(BreakerEvent {
                        kind: "breaker_probe_failed",
                        timestamp_ms: now_unix_ms(),
                        origin: snap.origin.clone(),
                        state: after.state,
                        reason: format!(
                            "watchdog probe {}/{} failed: {}",
                            after.consecutive_failed_probes,
                            self.config.max_failed_probes,
                            err
                        ),
                        who: None,
                        why: None,
                    });
                    if after.consecutive_failed_probes >= self.config.max_failed_probes {
                        self.registry.emit_event(BreakerEvent {
                            kind: "breaker_escalated",
                            timestamp_ms: now_unix_ms(),
                            origin: snap.origin.clone(),
                            state: after.state,
                            reason: format!(
                                "{} consecutive watchdog probes failed (last error: {}); manual intervention required",
                                after.consecutive_failed_probes, err
                            ),
                            who: None,
                            why: None,
                        });
                    }
                }
            }
        }
        probed
    }

    /// Spawn the watchdog loop on a background thread until `stop` is set.
    pub fn spawn(self, stop: Arc<AtomicBool>) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                self.tick();
                std::thread::sleep(self.config.poll_interval);
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::sleep;

    fn test_breaker() -> CircuitBreaker {
        CircuitBreaker::new(Config {
            failure_threshold: 5,
            open_hold_min: Duration::from_millis(50),
            open_hold_max: Duration::from_millis(100),
            max_hold: Duration::from_secs(5),
            probe_timeout: Duration::from_millis(200),
        })
    }

    fn trip(b: &mut CircuitBreaker) {
        for _ in 0..5 {
            b.record(Outcome::NetworkError);
        }
        assert_eq!(b.state(), State::Open);
    }

    #[test]
    fn trips_after_five_consecutive_network_errors() {
        let mut b = test_breaker();
        for i in 1..5 {
            b.record(Outcome::NetworkError);
            assert_eq!(b.state(), State::Closed, "tripped early at {i}");
            assert_eq!(b.consecutive_failures(), i);
        }
        b.record(Outcome::NetworkError);
        assert_eq!(b.state(), State::Open);
        assert_eq!(b.trips(), 1);
        assert!(!b.allow_request());
    }

    #[test]
    fn http_4xx_does_not_trip() {
        let mut b = test_breaker();
        for _ in 0..20 {
            b.record(Outcome::NonNetworkError);
        }
        assert_eq!(b.state(), State::Closed);
        assert_eq!(b.consecutive_failures(), 0);
        assert_eq!(b.trips(), 0);
    }

    #[test]
    fn success_resets_failure_count() {
        let mut b = test_breaker();
        for _ in 0..4 {
            b.record(Outcome::NetworkError);
        }
        b.record(Outcome::Success);
        assert_eq!(b.consecutive_failures(), 0);
        for _ in 0..4 {
            b.record(Outcome::NetworkError);
        }
        assert_eq!(b.state(), State::Closed);
    }

    #[test]
    fn open_rejects_and_counts() {
        let mut b = test_breaker();
        trip(&mut b);
        for _ in 0..3 {
            assert!(!b.allow_request());
        }
        assert_eq!(b.rejected(), 3);
        assert_eq!(b.state(), State::Open);
    }

    #[test]
    fn half_open_probe_success_closes() {
        let mut b = test_breaker();
        trip(&mut b);
        sleep(Duration::from_millis(150)); // past the 50–100 ms hold
        assert!(b.allow_request(), "probe should be allowed after hold");
        assert!(!b.allow_request(), "only one probe in flight");
        assert_eq!(b.state(), State::HalfOpen);
        b.record(Outcome::Success);
        assert_eq!(b.state(), State::Closed);
        assert_eq!(b.consecutive_failures(), 0);
        assert!(b.allow_request());
    }

    #[test]
    fn half_open_probe_failure_reopens_with_doubled_hold() {
        let mut b = test_breaker();
        trip(&mut b);
        let first_hold = b.current_hold();
        sleep(first_hold + Duration::from_millis(20));
        assert!(b.allow_request(), "probe should be allowed after hold");
        b.record(Outcome::NetworkError);
        assert_eq!(b.state(), State::Open);
        assert_eq!(b.trips(), 2);
        let doubled = std::cmp::min(first_hold * 2, Duration::from_secs(5));
        assert_eq!(b.current_hold(), doubled);
    }

    #[test]
    fn jittered_hold_stays_within_bounds() {
        for _ in 0..20 {
            let mut b = test_breaker();
            trip(&mut b);
            let hold = b.current_hold();
            assert!(hold >= Duration::from_millis(50), "hold {hold:?} below min");
            assert!(
                hold <= Duration::from_millis(100),
                "hold {hold:?} above max"
            );
        }
    }

    #[test]
    fn transitions_are_recorded() {
        let mut b = test_breaker();
        trip(&mut b);
        assert_eq!(b.events().len(), 1);
        assert_eq!(b.events()[0].from, State::Closed);
        assert_eq!(b.events()[0].to, State::Open);
    }

    #[test]
    fn lost_probe_times_out_and_reopens() {
        let mut b = test_breaker();
        trip(&mut b);
        let first_hold = b.current_hold();
        sleep(first_hold + Duration::from_millis(20));
        assert!(b.allow_request(), "probe should be allowed after hold");
        // The probe never reports; after probe_timeout it counts as failed.
        sleep(Duration::from_millis(250));
        assert_eq!(b.state(), State::Open);
        assert_eq!(b.trips(), 2);
        assert_eq!(
            b.current_hold(),
            std::cmp::min(first_hold * 2, Duration::from_secs(5))
        );
    }

    #[test]
    fn pre_trip_success_does_not_cancel_open_cooldown() {
        let mut b = test_breaker();
        trip(&mut b);
        assert_eq!(b.state(), State::Open);
        // A pre-trip request finishing with Success must not cancel the Open cooldown.
        b.record(Outcome::Success);
        assert_eq!(b.state(), State::Open);
        assert!(!b.allow_request());
    }

    #[test]
    fn slow_probe_success_after_probe_timeout_closes_breaker() {
        let mut b = test_breaker();
        trip(&mut b);
        sleep(b.current_hold() + Duration::from_millis(20));
        assert!(b.allow_request(), "half-open probe allowed");
        // Probe exceeds probe_timeout so refresh() re-opens the breaker.
        sleep(Duration::from_millis(250));
        assert_eq!(b.state(), State::Open);
        // When the slow probe finally succeeds, the breaker closes instead of staying stuck Open.
        b.record(Outcome::Success);
        assert_eq!(b.state(), State::Closed);
        assert!(b.allow_request());
    }

    #[test]
    fn abandoned_probe_frees_the_slot() {
        let mut b = test_breaker();
        trip(&mut b);
        sleep(Duration::from_millis(150));
        assert!(b.allow_request());
        b.abandon();
        assert_eq!(b.state(), State::HalfOpen);
        assert!(b.allow_request(), "slot should be free after abandon");
    }

    #[test]
    fn registry_tracks_origins_independently_and_reports_transitions() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let s2 = seen.clone();
        let reg = Registry::new(Config {
            failure_threshold: 5,
            open_hold_min: Duration::from_millis(50),
            open_hold_max: Duration::from_millis(100),
            max_hold: Duration::from_secs(5),
            probe_timeout: Duration::from_millis(200),
        })
        .with_observer(Arc::new(move |o, t| {
            s2.lock().unwrap().push((o.to_string(), t.from, t.to))
        }));
        for _ in 0..5 {
            reg.record("a", Outcome::NetworkError);
        }
        reg.record("b", Outcome::Success);
        assert_eq!(reg.state("a"), State::Open);
        assert_eq!(reg.state("b"), State::Closed);
        assert!(!reg.all_closed());
        assert!(!reg.allow_request("a"));
        assert!(reg.allow_request("b"));
        sleep(Duration::from_millis(150));
        assert!(!reg.all_closed(), "Half-Open still pauses background work");
        assert!(reg.allow_request("a"));
        reg.record("a", Outcome::Success);
        assert!(reg.all_closed());
        let seen = seen.lock().unwrap();
        assert_eq!(
            *seen,
            vec![
                ("a".to_string(), State::Closed, State::Open),
                ("a".to_string(), State::Open, State::HalfOpen),
                ("a".to_string(), State::HalfOpen, State::Closed),
            ]
        );
    }

    #[test]
    fn snapshot_reports_state_failures_hold_and_last_trip_metadata() {
        let reg = Registry::new(Config {
            failure_threshold: 5,
            open_hold_min: Duration::from_secs(30),
            open_hold_max: Duration::from_secs(30),
            max_hold: Duration::from_secs(60),
            probe_timeout: Duration::from_secs(5),
        });
        for _ in 0..5 {
            reg.record("api.example:443", Outcome::NetworkError);
        }
        let snap = reg.status("api.example:443");
        assert_eq!(snap.state, State::Open);
        assert_eq!(snap.consecutive_failures, 5);
        assert!(snap.remaining_hold_ms > 0);
        assert!(snap.last_trip_reason.is_some());
        assert!(snap.last_trip_unix_ms.is_some());
    }

    #[test]
    fn manual_force_probe_and_reset_log_who_when_and_why() {
        let reg = Registry::new(Config {
            failure_threshold: 5,
            open_hold_min: Duration::from_secs(60),
            open_hold_max: Duration::from_secs(60),
            max_hold: Duration::from_secs(300),
            probe_timeout: Duration::from_secs(5),
        });
        for _ in 0..5 {
            reg.record("stuck.local:443", Outcome::NetworkError);
        }
        assert_eq!(reg.state("stuck.local:443"), State::Open);

        let ev = reg.force_half_open("stuck.local:443", "aileen", "proxy restarted");
        assert_eq!(ev.kind, "breaker_manual_force_probe");
        assert_eq!(ev.who.as_deref(), Some("aileen"));
        assert_eq!(ev.why.as_deref(), Some("proxy restarted"));
        assert!(ev.timestamp_ms > 0);
        assert_eq!(reg.state("stuck.local:443"), State::HalfOpen);
        assert!(reg.allow_request("stuck.local:443"));
        reg.record("stuck.local:443", Outcome::Success);
        assert_eq!(reg.state("stuck.local:443"), State::Closed);

        for _ in 0..5 {
            reg.record("stuck.local:443", Outcome::NetworkError);
        }
        let reset_ev = reg.manual_reset("stuck.local:443", "aileen", "emergency reset");
        assert_eq!(reset_ev.kind, "breaker_manual_reset");
        assert_eq!(reset_ev.who.as_deref(), Some("aileen"));
        assert_eq!(reset_ev.why.as_deref(), Some("emergency reset"));
        assert_eq!(reg.state("stuck.local:443"), State::Closed);
    }

    #[test]
    fn watchdog_auto_probes_recovers_and_escalates_after_n_failed_probes() {
        let cfg = Config {
            failure_threshold: 5,
            open_hold_min: Duration::from_millis(40),
            open_hold_max: Duration::from_millis(40),
            max_hold: Duration::from_millis(80),
            probe_timeout: Duration::from_secs(5),
        };
        let reg = Arc::new(Registry::new(cfg));
        for _ in 0..5 {
            reg.record("svc.local:8080", Outcome::NetworkError);
        }
        assert_eq!(reg.state("svc.local:8080"), State::Open);

        let healthy = Arc::new(AtomicBool::new(false));
        let h_probe = healthy.clone();
        let wd = BreakerWatchdog::new(
            reg.clone(),
            WatchdogConfig {
                poll_interval: Duration::from_millis(10),
                max_failed_probes: 2,
            },
            Arc::new(move |_| {
                if h_probe.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err("connection refused".into())
                }
            }),
        );

        // Fail 2 consecutive half-open probes -> must emit breaker_escalated.
        sleep(Duration::from_millis(50));
        assert_eq!(wd.tick(), 1);
        sleep(Duration::from_millis(90));
        assert_eq!(wd.tick(), 1);
        assert!(
            reg.event_log().iter().any(|e| e.kind == "breaker_escalated"),
            "expected breaker_escalated after 2 consecutive failed probes"
        );

        // Restore service -> next half-open probe closes breaker and emits breaker_recovered.
        healthy.store(true, Ordering::SeqCst);
        sleep(Duration::from_millis(90));
        assert_eq!(wd.tick(), 1);
        assert_eq!(reg.state("svc.local:8080"), State::Closed);
        let kinds: Vec<&str> = reg.event_log().iter().map(|e| e.kind).collect();
        assert!(kinds.contains(&"breaker_trip"));
        assert!(kinds.contains(&"breaker_probe"));
        assert!(kinds.contains(&"breaker_probe_failed"));
        assert!(kinds.contains(&"breaker_escalated"));
        assert!(kinds.contains(&"breaker_recovered"));
    }
}

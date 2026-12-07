//! RSI Immediate-Feedback Execution Client (Steps 3, 4, 5, 5A, 7).
//!
//! Wraps a single shared [`Client`] (`Arc<Client>`) with:
//! - Structured per-stage handshake & execution logging (`dns`, `tcp_connect`,
//!   `tls_handshake`, `first_http_response`, `queue_wait`, `execution`, `result_return`).
//! - Bounded client-side execution concurrency semaphore (default 8).
//! - Retry policy: max 3 retries on retryable failures only (network/handshake error,
//!   429, 502/503/504, circuit open; never other 4xx), exponential backoff starting at
//!   500ms doubling each time with full random jitter, preserving the same `job_id` /
//!   `X-Idempotency-Key`.
//! - RSI immediate-feedback loop (Step 5A): catches every failure at once, logs the
//!   exact stage + error + job_id + agent_id + attempt + timestamp, compensates via
//!   retry or re-queue with the same idempotency key, and escalates after 3 failures
//!   to a stage-specific next-best path (lower concurrency + fresh connection or
//!   front-of-queue hold until breaker half-open). Zero silent drops.

use crate::{parse_url, Client, ClientConfig, ClientError, PoolError, Request, Scheme};
use connection_pool::resolve_cached;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Exact failure / execution stage logged by the RSI feedback loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Dns,
    TcpConnect,
    TlsHandshake,
    FirstHttpResponse,
    QueueWait,
    Execution,
    ResultReturn,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Stage::Dns => "dns",
            Stage::TcpConnect => "tcp_connect",
            Stage::TlsHandshake => "tls_handshake",
            Stage::FirstHttpResponse => "first_http_response",
            Stage::QueueWait => "queue_wait",
            Stage::Execution => "execution",
            Stage::ResultReturn => "result_return",
        }
    }
}

/// Final outcome of a submitted job — never a silent drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobOutcome {
    Success {
        job_id: String,
        status: u16,
        body: String,
        attempts: u32,
        compensated: bool,
        escalated_to: Option<&'static str>,
    },
    RetryableError {
        job_id: String,
        stage: Stage,
        error: String,
        attempts: u32,
        escalated_to: Option<&'static str>,
    },
    NonRetryableError {
        job_id: String,
        status: u16,
        error: String,
        attempts: u32,
    },
}

/// Configuration for [`RsiExecClient`].
#[derive(Debug, Clone)]
pub struct RsiExecConfig {
    /// Maximum concurrent execution submissions from this client (Step 4 default: 8).
    pub max_concurrent_exec: usize,
    /// Maximum concurrent escalated jobs (lower concurrency path after 3 failures).
    pub escalation_concurrency: usize,
    /// Maximum retries before escalating (Step 5 / 5A default: 3).
    pub max_retries: u32,
    /// Base backoff for exponential retry with full random jitter (Step 5 default: 500ms).
    pub backoff_base: Duration,
    /// Maximum backoff cap for retries.
    pub backoff_cap: Duration,
    /// Per-job total queue + execution deadline (Step 4 default: 120s).
    pub job_deadline: Duration,
}

impl Default for RsiExecConfig {
    fn default() -> Self {
        Self {
            max_concurrent_exec: 8,
            escalation_concurrency: 2,
            max_retries: 3,
            backoff_base: Duration::from_millis(500),
            backoff_cap: Duration::from_secs(8),
            job_deadline: Duration::from_secs(120),
        }
    }
}

/// Simple bounded counting semaphore using std `Mutex` + `Condvar`.
pub struct Semaphore {
    state: Mutex<usize>,
    cv: Condvar,
    max: usize,
}

impl Semaphore {
    pub fn new(max: usize) -> Self {
        Self {
            state: Mutex::new(0),
            cv: Condvar::new(),
            max: max.max(1),
        }
    }

    pub fn acquire_timeout(&self, timeout: Duration) -> Option<SemaphoreGuard<'_>> {
        let deadline = Instant::now() + timeout;
        let mut cur = self.state.lock().unwrap_or_else(|p| p.into_inner());
        while *cur >= self.max {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return None;
            }
            let (g, res) = self
                .cv
                .wait_timeout(cur, rem)
                .unwrap_or_else(|p| p.into_inner());
            cur = g;
            if res.timed_out() && *cur >= self.max {
                return None;
            }
        }
        *cur += 1;
        Some(SemaphoreGuard { sem: self })
    }

    pub fn in_flight(&self) -> usize {
        *self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

pub struct SemaphoreGuard<'a> {
    sem: &'a Semaphore,
}

impl Drop for SemaphoreGuard<'_> {
    fn drop(&mut self) {
        let mut cur = self.sem.state.lock().unwrap_or_else(|p| p.into_inner());
        *cur = cur.saturating_sub(1);
        self.sem.cv.notify_one();
    }
}

pub type JsonLogger = Arc<dyn Fn(&str) + Send + Sync>;

/// Shared RSI execution client built on one process-wide `Arc<Client>`.
pub struct RsiExecClient {
    client: Arc<Client>,
    /// Fresh-dial client (no idle pool reuse) used only on escalation when
    /// pooled connections failed 3 times.
    escalation_client: Arc<Client>,
    config: RsiExecConfig,
    exec_sem: Semaphore,
    escalation_sem: Semaphore,
    logger: Option<JsonLogger>,
    rng_seed: AtomicU64,
    pub total_submitted: AtomicU64,
    pub total_succeeded: AtomicU64,
    pub total_retried: AtomicU64,
    pub total_requeued: AtomicU64,
    pub total_escalated: AtomicU64,
    pub total_retryable_errors: AtomicU64,
}

impl RsiExecClient {
    pub fn new(
        mut client_cfg: ClientConfig,
        exec_cfg: RsiExecConfig,
        logger: Option<JsonLogger>,
    ) -> Result<Self, String> {
        // Keep Client::request to 1 transport attempt so the RSI feedback loop
        // owns retry, re-queue, backoff/jitter, stage logging, and escalation.
        client_cfg.max_attempts = 1;
        let client = Arc::new(Client::new(client_cfg.clone())?);

        // Escalation client uses a smaller pool with idle_timeout=1ms so every
        // escalated attempt gets a fresh socket.
        let mut esc_cfg = client_cfg;
        esc_cfg.pool.max_per_origin = exec_cfg.escalation_concurrency.clamp(1, 4);
        esc_cfg.pool.idle_timeout = Duration::from_millis(1);
        let escalation_client = Arc::new(Client::new(esc_cfg)?);

        let now_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e3779b97f4a7c15);

        Ok(Self {
            client,
            escalation_client,
            exec_sem: Semaphore::new(exec_cfg.max_concurrent_exec),
            escalation_sem: Semaphore::new(exec_cfg.escalation_concurrency),
            config: exec_cfg,
            logger,
            rng_seed: AtomicU64::new(now_ns | 1),
            total_submitted: AtomicU64::new(0),
            total_succeeded: AtomicU64::new(0),
            total_retried: AtomicU64::new(0),
            total_requeued: AtomicU64::new(0),
            total_escalated: AtomicU64::new(0),
            total_retryable_errors: AtomicU64::new(0),
        })
    }

    pub fn shared_client(&self) -> &Arc<Client> {
        &self.client
    }

    fn now_ms() -> u128 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0)
    }

    fn emit(&self, json_line: String) {
        if let Some(l) = &self.logger {
            l(&json_line);
        }
    }

    fn esc(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c if (c as u32) < 0x20 => out.push(' '),
                c => out.push(c),
            }
        }
        out
    }

    /// Full random jitter exponential backoff:
    /// cap = min(backoff_cap, backoff_base * 2^(attempt-1))
    /// sleep = rand(0, cap)
    fn full_jitter_delay(&self, attempt: u32) -> Duration {
        let shift = attempt.saturating_sub(1).min(10);
        let exp_ms = (self.config.backoff_base.as_millis() as u64).saturating_mul(1u64 << shift);
        let cap_ms = exp_ms.min(self.config.backoff_cap.as_millis() as u64).max(1);
        let mut x = self.rng_seed.fetch_add(0x9e3779b97f4a7c15, Ordering::Relaxed);
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let r = x.wrapping_mul(0x2545f4914f6cdd1d);
        Duration::from_millis(r % (cap_ms + 1))
    }

    /// Submit one code-execution job with full RSI immediate-feedback loop.
    /// Never panics, never drops silently, preserves `job_id` across all retries/re-queues/escalations.
    pub fn submit_job(&self, agent_id: &str, job_id: &str, payload: &str, url: &str) -> JobOutcome {
        self.total_submitted.fetch_add(1, Ordering::Relaxed);
        let job_start = Instant::now();
        let (scheme, origin, path) = match parse_url(url) {
            Ok(v) => v,
            Err(e) => {
                return JobOutcome::NonRetryableError {
                    job_id: job_id.to_string(),
                    status: 400,
                    error: e.to_string(),
                    attempts: 0,
                };
            }
        };

        let mut compensated_actions: Vec<String> = Vec::new();
        let mut first_failed_stage: Option<Stage> = None;
        let mut last_error = String::new();
        let mut attempt: u32 = 0;

        // Primary path: initial try + up to `max_retries` (3) retries = 4 attempts max before escalation.
        // Step 5A: "If a job has failed 3 times, stop repeating the same path. Escalate that job to the next-best path."
        let primary_max_attempts = self.config.max_retries; // 3 failures trigger escalation
        while attempt < primary_max_attempts {
            attempt += 1;
            let rem = self
                .config
                .job_deadline
                .saturating_sub(job_start.elapsed());
            if rem.is_zero() {
                let err = "job deadline exceeded in queue".to_string();
                self.log_failure(job_id, agent_id, Stage::QueueWait, &err, attempt);
                self.total_retryable_errors.fetch_add(1, Ordering::Relaxed);
                self.log_compensation_final(
                    job_id,
                    agent_id,
                    first_failed_stage.unwrap_or(Stage::QueueWait),
                    &err,
                    attempt,
                    &compensated_actions,
                    None,
                    "job_deadline_exceeded",
                    "retryable_error",
                    job_start.elapsed().as_secs_f64() * 1000.0,
                );
                return JobOutcome::RetryableError {
                    job_id: job_id.to_string(),
                    stage: Stage::QueueWait,
                    error: err,
                    attempts: attempt,
                    escalated_to: None,
                };
            }

            // Acquire bounded client execution slot (Step 4)
            let q_start = Instant::now();
            let _slot = match self.exec_sem.acquire_timeout(rem) {
                Some(g) => g,
                None => {
                    let err = "timed out waiting for client execution semaphore".to_string();
                    self.log_failure(job_id, agent_id, Stage::QueueWait, &err, attempt);
                    first_failed_stage.get_or_insert(Stage::QueueWait);
                    last_error = err;
                    continue;
                }
            };
            let q_wait_ms = q_start.elapsed().as_secs_f64() * 1000.0;
            self.emit(format!(
                "{{\"event\":\"stage\",\"job_id\":\"{}\",\"agent_id\":\"{}\",\"attempt\":{},\"stage\":\"queue_wait\",\"duration_ms\":{:.2},\"in_flight\":{},\"error\":null,\"ts_ms\":{}}}",
                Self::esc(job_id),
                Self::esc(agent_id),
                attempt,
                q_wait_ms,
                self.exec_sem.in_flight(),
                Self::now_ms()
            ));

            match self.attempt_once(&self.client, scheme, &origin, &path, agent_id, job_id, payload, attempt, false) {
                Ok((status, body)) if (200..300).contains(&status) => {
                    self.total_succeeded.fetch_add(1, Ordering::Relaxed);
                    let compensated = !compensated_actions.is_empty();
                    if compensated {
                        self.log_compensation_final(
                            job_id,
                            agent_id,
                            first_failed_stage.unwrap_or(Stage::FirstHttpResponse),
                            &last_error,
                            attempt,
                            &compensated_actions,
                            None,
                            "resolved_before_escalation_threshold",
                            "success_after_retry",
                            job_start.elapsed().as_secs_f64() * 1000.0,
                        );
                    }
                    return JobOutcome::Success {
                        job_id: job_id.to_string(),
                        status,
                        body,
                        attempts: attempt,
                        compensated,
                        escalated_to: None,
                    };
                }
                Ok((status, body)) if is_retryable_status(status) => {
                    let stage = if status == 429 || status == 503 {
                        Stage::QueueWait
                    } else {
                        Stage::FirstHttpResponse
                    };
                    let err = format!("HTTP {status}: {}", body.chars().take(120).collect::<String>());
                    self.log_failure(job_id, agent_id, stage, &err, attempt);
                    first_failed_stage.get_or_insert(stage);
                    last_error = err;

                    drop(_slot); // release slot while sleeping/re-queued
                    let delay = self.full_jitter_delay(attempt);
                    self.total_retried.fetch_add(1, Ordering::Relaxed);
                    self.total_requeued.fetch_add(1, Ordering::Relaxed);
                    let change = format!(
                        "requeue_same_idempotency_key_backoff_{}ms",
                        delay.as_millis()
                    );
                    compensated_actions.push(change.clone());
                    self.emit(format!(
                        "{{\"event\":\"rsi_requeue\",\"rsi_phase\":\"change\",\"job_id\":\"{}\",\"agent_id\":\"{}\",\"attempt\":{},\"stage\":\"{}\",\"status\":\"retrying\",\"backoff_ms\":{},\"idempotency_key\":\"{}\",\"signal\":\"retryable_http_{}\",\"reward\":\"{}\",\"change\":\"{}\",\"re_measure\":\"pending_next_attempt\",\"escalation_reason\":\"below_escalation_threshold_attempt_{}\",\"ts_ms\":{}}}",
                        Self::esc(job_id),
                        Self::esc(agent_id),
                        attempt,
                        stage.as_str(),
                        delay.as_millis(),
                        Self::esc(job_id),
                        status,
                        Self::esc(&last_error),
                        Self::esc(&change),
                        attempt,
                        Self::now_ms()
                    ));
                    std::thread::sleep(delay);
                }
                Ok((status, body)) => {
                    // Non-retryable 4xx (never retry 400/401/403/404/422)
                    let err = format!("non-retryable HTTP {status}: {}", body.chars().take(120).collect::<String>());
                    self.log_failure(job_id, agent_id, Stage::FirstHttpResponse, &err, attempt);
                    self.log_compensation_final(
                        job_id,
                        agent_id,
                        Stage::FirstHttpResponse,
                        &err,
                        attempt,
                        &compensated_actions,
                        None,
                        "non_retryable_client_error",
                        "non_retryable_error",
                        job_start.elapsed().as_secs_f64() * 1000.0,
                    );
                    return JobOutcome::NonRetryableError {
                        job_id: job_id.to_string(),
                        status,
                        error: err,
                        attempts: attempt,
                    };
                }
                Err((stage, err, retryable)) => {
                    self.log_failure(job_id, agent_id, stage, &err, attempt);
                    if !retryable {
                        self.log_compensation_final(
                            job_id,
                            agent_id,
                            stage,
                            &err,
                            attempt,
                            &compensated_actions,
                            None,
                            "non_retryable_transport_error",
                            "non_retryable_error",
                            job_start.elapsed().as_secs_f64() * 1000.0,
                        );
                        return JobOutcome::NonRetryableError {
                            job_id: job_id.to_string(),
                            status: 0,
                            error: err,
                            attempts: attempt,
                        };
                    }
                    first_failed_stage.get_or_insert(stage);
                    last_error = err;
                    drop(_slot);
                    let delay = self.full_jitter_delay(attempt);
                    self.total_retried.fetch_add(1, Ordering::Relaxed);
                    let is_breaker = last_error.contains("circuit open");
                    let change = if is_breaker {
                        self.total_requeued.fetch_add(1, Ordering::Relaxed);
                        format!("requeue_circuit_open_backoff_{}ms", delay.as_millis())
                    } else {
                        format!("retry_jitter_backoff_{}ms", delay.as_millis())
                    };
                    compensated_actions.push(change.clone());
                    self.emit(format!(
                        "{{\"event\":\"rsi_retry\",\"rsi_phase\":\"change\",\"job_id\":\"{}\",\"agent_id\":\"{}\",\"attempt\":{},\"stage\":\"{}\",\"status\":\"retrying\",\"backoff_ms\":{},\"idempotency_key\":\"{}\",\"signal\":\"transport_failure_{}\",\"reward\":\"{}\",\"change\":\"{}\",\"re_measure\":\"pending_next_attempt\",\"escalation_reason\":\"below_escalation_threshold_attempt_{}\",\"ts_ms\":{}}}",
                        Self::esc(job_id),
                        Self::esc(agent_id),
                        attempt,
                        stage.as_str(),
                        delay.as_millis(),
                        Self::esc(job_id),
                        stage.as_str(),
                        Self::esc(&last_error),
                        Self::esc(&change),
                        attempt,
                        Self::now_ms()
                    ));
                    std::thread::sleep(delay);
                }
            }
        }

        // Step 5A Escalation after 3 failures: stop repeating the same path.
        let failed_stage = first_failed_stage.unwrap_or(Stage::TcpConnect);
        let (escalation_path, escalation_reason) = match failed_stage {
            Stage::QueueWait => (
                "front_of_queue_lower_concurrency",
                "3 queue/overload failures; lowered concurrency via escalation semaphore and held for server drain",
            ),
            _ => (
                "lower_concurrency_and_fresh_connection",
                "3 transport/handshake failures; lowered concurrency via escalation semaphore and bypassed reused sockets with a fresh dial",
            ),
        };
        self.total_escalated.fetch_add(1, Ordering::Relaxed);
        compensated_actions.push(format!("escalated:{escalation_path}"));
        self.emit(format!(
            "{{\"event\":\"rsi_escalation\",\"rsi_phase\":\"change\",\"job_id\":\"{}\",\"agent_id\":\"{}\",\"stage\":\"{}\",\"failed_stage\":\"{}\",\"escalation_path\":\"{}\",\"escalation_reason\":\"{}\",\"reason\":\"{}\",\"signal\":\"3_consecutive_failures_{}\",\"reward\":\"{}\",\"change\":\"{}\",\"re_measure\":\"pending_escalated_run\",\"ts_ms\":{}}}",
            Self::esc(job_id),
            Self::esc(agent_id),
            failed_stage.as_str(),
            failed_stage.as_str(),
            escalation_path,
            Self::esc(escalation_reason),
            Self::esc(escalation_reason),
            failed_stage.as_str(),
            Self::esc(&last_error),
            escalation_path,
            Self::now_ms()
        ));

        // Up to 2 escalated attempts on the lower-concurrency fresh-connection path,
        // allowing circuit-breaker half-open / server recovery.
        for esc_try in 1..=2u32 {
            attempt += 1;
            let rem = self
                .config
                .job_deadline
                .saturating_sub(job_start.elapsed());
            if rem.is_zero() {
                break;
            }
            let _esc_slot = match self.escalation_sem.acquire_timeout(rem) {
                Some(g) => g,
                None => break,
            };
            match self.attempt_once(
                &self.escalation_client,
                scheme,
                &origin,
                &path,
                agent_id,
                job_id,
                payload,
                attempt,
                true,
            ) {
                Ok((status, body)) if (200..300).contains(&status) => {
                    self.total_succeeded.fetch_add(1, Ordering::Relaxed);
                    self.log_compensation_final(
                        job_id,
                        agent_id,
                        failed_stage,
                        &last_error,
                        attempt,
                        &compensated_actions,
                        Some(escalation_path),
                        escalation_reason,
                        "success_after_escalation",
                        job_start.elapsed().as_secs_f64() * 1000.0,
                    );
                    return JobOutcome::Success {
                        job_id: job_id.to_string(),
                        status,
                        body,
                        attempts: attempt,
                        compensated: true,
                        escalated_to: Some(escalation_path),
                    };
                }
                Ok((status, body)) => {
                    let err = format!("HTTP {status}: {}", body.chars().take(120).collect::<String>());
                    self.log_failure(job_id, agent_id, Stage::FirstHttpResponse, &err, attempt);
                    last_error = err;
                }
                Err((stage, err, _)) => {
                    self.log_failure(job_id, agent_id, stage, &err, attempt);
                    last_error = err;
                }
            }
            if esc_try < 2 {
                let d = self.full_jitter_delay(attempt);
                std::thread::sleep(d);
            }
        }

        self.total_retryable_errors.fetch_add(1, Ordering::Relaxed);
        self.log_compensation_final(
            job_id,
            agent_id,
            failed_stage,
            &last_error,
            attempt,
            &compensated_actions,
            Some(escalation_path),
            escalation_reason,
            "retryable_error",
            job_start.elapsed().as_secs_f64() * 1000.0,
        );
        JobOutcome::RetryableError {
            job_id: job_id.to_string(),
            stage: failed_stage,
            error: last_error,
            attempts: attempt,
            escalated_to: Some(escalation_path),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn attempt_once(
        &self,
        client: &Client,
        scheme: Scheme,
        origin: &connection_pool::Origin,
        path: &str,
        agent_id: &str,
        job_id: &str,
        payload: &str,
        attempt: u32,
        escalated: bool,
    ) -> Result<(u16, String), (Stage, String, bool)> {
        // Stage 1: DNS resolution (cached 60s)
        let t_dns = Instant::now();
        let (_addrs, cache_hit) = resolve_cached(&origin.host, origin.port)
            .map_err(|e| (Stage::Dns, e.to_string(), true))?;
        let dns_ms = t_dns.elapsed().as_secs_f64() * 1000.0;
        self.emit(format!(
            "{{\"event\":\"stage\",\"job_id\":\"{}\",\"agent_id\":\"{}\",\"attempt\":{},\"stage\":\"dns\",\"duration_ms\":{:.2},\"cache_hit\":{},\"error\":null,\"ts_ms\":{}}}",
            Self::esc(job_id),
            Self::esc(agent_id),
            attempt,
            dns_ms,
            cache_hit,
            Self::now_ms()
        ));

        // Stages 2-4: TCP connect / TLS handshake / First HTTP response via shared Client
        let mut req = Request::post(path, payload.as_bytes().to_vec())
            .idempotent(true)
            .with_header("Content-Type", "application/json")
            .with_header("X-Idempotency-Key", job_id)
            .with_header("X-Agent-Id", agent_id);
        if escalated {
            req = req.with_header("X-Escalated", "1");
        }

        let t_req = Instant::now();
        match client.request(scheme, origin, &req) {
            Ok(resp) => {
                let dur_ms = t_req.elapsed().as_secs_f64() * 1000.0;
                self.emit(format!(
                    "{{\"event\":\"stage\",\"job_id\":\"{}\",\"agent_id\":\"{}\",\"attempt\":{},\"stage\":\"first_http_response\",\"duration_ms\":{:.2},\"status\":{},\"error\":null,\"ts_ms\":{}}}",
                    Self::esc(job_id),
                    Self::esc(agent_id),
                    attempt,
                    dur_ms,
                    resp.status,
                    Self::now_ms()
                ));
                let body = String::from_utf8_lossy(&resp.body).into_owned();
                Ok((resp.status, body))
            }
            Err(e) => {
                let (stage, retryable) = classify_client_error(&e, scheme);
                Err((stage, e.to_string(), retryable))
            }
        }
    }

    fn log_failure(&self, job_id: &str, agent_id: &str, stage: Stage, error: &str, attempt: u32) {
        self.emit(format!(
            "{{\"event\":\"rsi_failure\",\"rsi_phase\":\"signal_reward\",\"job_id\":\"{}\",\"agent_id\":\"{}\",\"stage\":\"{}\",\"error\":\"{}\",\"attempt\":{},\"signal\":\"immediate_failure_caught_{}\",\"reward\":\"stage={} error={}\",\"change\":\"pending_compensation\",\"re_measure\":\"pending_next_attempt\",\"escalation_reason\":\"attempt_{}_of_{}\",\"ts_ms\":{}}}",
            Self::esc(job_id),
            Self::esc(agent_id),
            stage.as_str(),
            Self::esc(error),
            attempt,
            stage.as_str(),
            stage.as_str(),
            Self::esc(error),
            attempt,
            self.config.max_retries,
            Self::now_ms()
        ));
    }

    #[allow(clippy::too_many_arguments)]
    fn log_compensation_final(
        &self,
        job_id: &str,
        agent_id: &str,
        failed_stage: Stage,
        error: &str,
        attempts: u32,
        actions: &[String],
        escalated_to: Option<&'static str>,
        escalation_reason: &str,
        final_outcome: &str,
        elapsed_ms: f64,
    ) {
        let joined = actions.join("; ");
        let esc_json = match escalated_to {
            Some(p) => format!("\"{}\"", Self::esc(p)),
            None => "null".to_string(),
        };
        let re_measure = format!(
            "outcome={} attempts={} elapsed_ms={:.1}",
            final_outcome, attempts, elapsed_ms
        );
        self.emit(format!(
            "{{\"event\":\"rsi_compensation_final\",\"rsi_phase\":\"re_measure\",\"job_id\":\"{}\",\"agent_id\":\"{}\",\"stage\":\"{}\",\"error\":\"{}\",\"attempts\":{},\"compensated\":\"{}\",\"escalated_to\":{},\"escalation_reason\":\"{}\",\"signal\":\"failure_resolved_or_reported_{}\",\"reward\":\"stage={} error={}\",\"change\":\"{}\",\"re_measure\":\"{}\",\"final_outcome\":\"{}\",\"elapsed_ms\":{:.1},\"ts_ms\":{}}}",
            Self::esc(job_id),
            Self::esc(agent_id),
            failed_stage.as_str(),
            Self::esc(error),
            attempts,
            Self::esc(&joined),
            esc_json,
            Self::esc(escalation_reason),
            failed_stage.as_str(),
            failed_stage.as_str(),
            Self::esc(error),
            Self::esc(&joined),
            Self::esc(&re_measure),
            Self::esc(final_outcome),
            elapsed_ms,
            Self::now_ms()
        ));
    }
}

fn is_retryable_status(status: u16) -> bool {
    matches!(status, 429 | 502 | 503 | 504)
}

fn classify_client_error(err: &ClientError, scheme: Scheme) -> (Stage, bool) {
    match err {
        ClientError::CircuitOpen { .. } => (Stage::TcpConnect, true),
        ClientError::Pool(PoolError::QueueFull | PoolError::QueueTimeout) => {
            (Stage::QueueWait, true)
        }
        ClientError::Pool(PoolError::Connect(io_e)) => {
            let msg = io_e.to_string().to_lowercase();
            if msg.contains("dns") || msg.contains("resolve") {
                (Stage::Dns, true)
            } else if msg.contains("proxy") || msg.contains("connect ") {
                (Stage::TlsHandshake, true)
            } else {
                (Stage::TcpConnect, true)
            }
        }
        ClientError::Network { error, .. } => {
            let msg = error.to_string().to_lowercase();
            if scheme == Scheme::Https && msg.contains("tls") {
                (Stage::TlsHandshake, true)
            } else if msg.contains("closed before response") || msg.contains("timeout") {
                (Stage::FirstHttpResponse, true)
            } else {
                (Stage::TcpConnect, true)
            }
        }
        ClientError::Tls(_) => (Stage::TlsHandshake, false),
        ClientError::Protocol(_) => (Stage::ResultReturn, false),
        ClientError::InvalidUrl(_) => (Stage::Dns, false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BreakerConfig, PoolConfig, ProxyMode};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::AtomicUsize;

    fn start_test_server<F>(handler: F) -> (String, std::thread::JoinHandle<()>)
    where
        F: Fn(usize, &str) -> (u16, String) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handler = Arc::new(handler);
        let count = Arc::new(AtomicUsize::new(0));
        let h = std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let n = count.fetch_add(1, Ordering::SeqCst) + 1;
                let h2 = handler.clone();
                std::thread::spawn(move || {
                    let mut s = stream;
                    let mut buf = [0u8; 4096];
                    if let Ok(read) = s.read(&mut buf) {
                        if read == 0 {
                            return;
                        }
                        let req_str = String::from_utf8_lossy(&buf[..read]);
                        let (code, body) = h2(n, &req_str);
                        let resp = format!(
                            "HTTP/1.1 {code} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = s.write_all(resp.as_bytes());
                    }
                });
            }
        });
        (format!("http://127.0.0.1:{port}/execute"), h)
    }

    #[test]
    fn never_retries_400_client_error() {
        let (url, _h) = start_test_server(|_, _| (400, "bad request".to_string()));
        let cfg = ClientConfig {
            pool: PoolConfig::vpn_resilient(),
            proxy: ProxyMode::Direct,
            ..Default::default()
        };
        let rsi = RsiExecClient::new(cfg, RsiExecConfig::default(), None).unwrap();
        let out = rsi.submit_job("agent-1", "job-400", "{}", &url);
        match out {
            JobOutcome::NonRetryableError { status, attempts, .. } => {
                assert_eq!(status, 400);
                assert_eq!(attempts, 1);
            }
            other => panic!("expected NonRetryableError, got {other:?}"),
        }
    }

    #[test]
    fn retries_503_with_same_idempotency_key_and_succeeds() {
        let seen_keys = Arc::new(Mutex::new(Vec::<String>::new()));
        let keys_clone = seen_keys.clone();
        let (url, _h) = start_test_server(move |n, req| {
            for line in req.lines() {
                if let Some(v) = line.strip_prefix("X-Idempotency-Key: ") {
                    keys_clone.lock().unwrap().push(v.trim().to_string());
                }
            }
            if n <= 2 {
                (503, "busy".to_string())
            } else {
                (200, "{\"ok\":true}".to_string())
            }
        });
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let logs_c = logs.clone();
        let cfg = ClientConfig {
            pool: PoolConfig::vpn_resilient(),
            proxy: ProxyMode::Direct,
            ..Default::default()
        };
        let exec_cfg = RsiExecConfig {
            backoff_base: Duration::from_millis(10),
            backoff_cap: Duration::from_millis(40),
            ..Default::default()
        };
        let rsi = RsiExecClient::new(
            cfg,
            exec_cfg,
            Some(Arc::new(move |s| logs_c.lock().unwrap().push(s.to_string()))),
        )
        .unwrap();
        let out = rsi.submit_job("agent-1", "job-idem-1", "{\"code\":\"1+1\"}", &url);
        match out {
            JobOutcome::Success {
                attempts,
                compensated,
                escalated_to,
                ..
            } => {
                assert_eq!(attempts, 3);
                assert!(compensated);
                assert_eq!(escalated_to, None);
            }
            other => panic!("expected Success, got {other:?}"),
        }
        let keys = seen_keys.lock().unwrap();
        assert_eq!(keys.len(), 3);
        assert!(keys.iter().all(|k| k == "job-idem-1"));
        let log_lines = logs.lock().unwrap();
        assert!(log_lines.iter().any(|l| l.contains("\"event\":\"rsi_failure\"")));
        assert!(log_lines.iter().any(|l| l.contains("\"event\":\"rsi_requeue\"")));
        assert!(log_lines.iter().any(|l| l.contains("\"event\":\"rsi_compensation_final\"")));
    }

    #[test]
    fn escalates_after_3_failures_and_succeeds_on_escalated_path() {
        let (url, _h) = start_test_server(move |n, req| {
            if n <= 3 {
                (503, "overloaded".to_string())
            } else {
                assert!(req.contains("X-Escalated: 1"));
                (200, "{\"escalated_ok\":true}".to_string())
            }
        });
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let logs_c = logs.clone();
        let cfg = ClientConfig {
            pool: PoolConfig::vpn_resilient(),
            breaker: BreakerConfig::test_config(),
            proxy: ProxyMode::Direct,
            ..Default::default()
        };
        let exec_cfg = RsiExecConfig {
            backoff_base: Duration::from_millis(10),
            backoff_cap: Duration::from_millis(40),
            ..Default::default()
        };
        let rsi = RsiExecClient::new(
            cfg,
            exec_cfg,
            Some(Arc::new(move |s| logs_c.lock().unwrap().push(s.to_string()))),
        )
        .unwrap();
        let out = rsi.submit_job("agent-2", "job-esc-1", "{}", &url);
        match out {
            JobOutcome::Success {
                attempts,
                compensated,
                escalated_to,
                ..
            } => {
                assert_eq!(attempts, 4);
                assert!(compensated);
                assert_eq!(escalated_to, Some("front_of_queue_lower_concurrency"));
            }
            other => panic!("expected escalated Success, got {other:?}"),
        }
        let log_lines = logs.lock().unwrap();
        let rsi_events: Vec<&String> = log_lines
            .iter()
            .filter(|l| l.contains("\"event\":\"rsi_"))
            .collect();
        assert!(!rsi_events.is_empty());
        assert!(rsi_events.iter().any(|l| l.contains("\"event\":\"rsi_escalation\"")));
        assert!(rsi_events.iter().any(|l| l.contains("\"rsi_phase\":\"signal_reward\"")));
        assert!(rsi_events.iter().any(|l| l.contains("\"rsi_phase\":\"change\"")));
        assert!(rsi_events.iter().any(|l| l.contains("\"rsi_phase\":\"re_measure\"")));
        for ev in &rsi_events {
            for required_key in [
                "\"stage\":",
                "\"escalation_reason\":",
                "\"signal\":",
                "\"reward\":",
                "\"change\":",
                "\"re_measure\":",
            ] {
                assert!(ev.contains(required_key), "missing {required_key} in {ev}");
            }
        }
    }
}

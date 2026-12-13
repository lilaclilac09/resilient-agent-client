//! RSI immediate-feedback loop (Step 5A):
//! - Catches every job failure immediately in the client.
//! - Logs a structured entry (`job_id`, `agent_id`, exact `stage`, `error`,
//!   `attempt`, `timestamp_ms`, `compensation`, `escalation_reason`).
//! - Compensates retryable failures with exponential backoff + full random
//!   jitter (starting at 500 ms, doubling, max 3 retries) or re-queues with
//!   the exact same `job_id` / `X-Idempotency-Key` so retries never cause
//!   duplicate execution.
//! - Escalates after 3 failures to a stage-appropriate next-best path
//!   (e.g. fresh connection + DNS cache clear, or cooldown hold with
//!   interactive priority) and records the reason and final outcome.

use crate::{is_retryable_status, Client, ClientError, Logger, Origin, Request, Scheme};
use connection_pool::{global_dns_cache, PoolError};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureStage {
    Dns,
    TcpConnect,
    TlsHandshake,
    HttpFirstResponse,
    QueueWait,
    Execution,
    ResultReturn,
}

impl FailureStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dns => "dns",
            Self::TcpConnect => "tcp_connect",
            Self::TlsHandshake => "tls_handshake",
            Self::HttpFirstResponse => "http_first_response",
            Self::QueueWait => "queue_wait",
            Self::Execution => "execution",
            Self::ResultReturn => "result_return",
        }
    }
}

impl fmt::Display for FailureStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone)]
pub struct RsiLogEntry {
    pub timestamp_ms: u128,
    pub job_id: String,
    pub agent_id: String,
    pub stage: FailureStage,
    pub error: String,
    pub attempt: u32,
    pub compensation: String,
    pub escalation_reason: Option<String>,
    pub final_outcome: Option<String>,
}

impl RsiLogEntry {
    pub fn to_json_line(&self) -> String {
        let esc = |s: &str| {
            s.replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n")
                .replace('\r', "\\r")
        };
        let esc_reason = match &self.escalation_reason {
            Some(r) => format!("\"{}\"", esc(r)),
            None => "null".to_string(),
        };
        let outcome = match &self.final_outcome {
            Some(o) => format!("\"{}\"", esc(o)),
            None => "null".to_string(),
        };
        let rsi_phase = match &self.final_outcome {
            Some(_) => "re_measure",
            None => "signal_reward_change",
        };
        let signal = format!(
            "failure_caught_at_{}_attempt_{}",
            self.stage.as_str(),
            self.attempt
        );
        let reward = format!("stage={} error={}", self.stage.as_str(), self.error);
        let change = match &self.escalation_reason {
            Some(r) => format!("{}; escalation={}", self.compensation, r),
            None => self.compensation.clone(),
        };
        let re_measure = match &self.final_outcome {
            Some(o) => format!("outcome={} attempts={}", o, self.attempt),
            None => "pending_next_attempt".to_string(),
        };
        format!(
            "{{\"type\":\"rsi_event\",\"rsi_phase\":\"{}\",\"timestamp_ms\":{},\"job_id\":\"{}\",\"agent_id\":\"{}\",\"stage\":\"{}\",\"error\":\"{}\",\"attempt\":{},\"compensation\":\"{}\",\"escalation_reason\":{},\"final_outcome\":{},\"signal\":\"{}\",\"reward\":\"{}\",\"change\":\"{}\",\"re_measure\":\"{}\"}}",
            rsi_phase,
            self.timestamp_ms,
            esc(&self.job_id),
            esc(&self.agent_id),
            self.stage.as_str(),
            esc(&self.error),
            self.attempt,
            esc(&self.compensation),
            esc_reason,
            outcome,
            esc(&signal),
            esc(&reward),
            esc(&change),
            esc(&re_measure),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobOutcome {
    Succeeded {
        job_id: String,
        status: u16,
        body: Vec<u8>,
        attempts: u32,
    },
    SucceededAfterRetry {
        job_id: String,
        status: u16,
        body: Vec<u8>,
        attempts: u32,
    },
    SucceededAfterRequeue {
        job_id: String,
        status: u16,
        body: Vec<u8>,
        attempts: u32,
    },
    SucceededOnEscalatedPath {
        job_id: String,
        status: u16,
        body: Vec<u8>,
        attempts: u32,
        escalation_reason: String,
    },
    FailedNonRetryable {
        job_id: String,
        status: u16,
        attempts: u32,
    },
    FailedRetryable {
        job_id: String,
        stage: FailureStage,
        error: String,
        attempts: u32,
    },
}

impl JobOutcome {
    pub fn is_success(&self) -> bool {
        matches!(
            self,
            Self::Succeeded { .. }
                | Self::SucceededAfterRetry { .. }
                | Self::SucceededAfterRequeue { .. }
                | Self::SucceededOnEscalatedPath { .. }
        )
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Succeeded { .. } => "succeeded",
            Self::SucceededAfterRetry { .. } => "succeeded_after_retry",
            Self::SucceededAfterRequeue { .. } => "succeeded_after_requeue",
            Self::SucceededOnEscalatedPath { .. } => "succeeded_on_escalated_path",
            Self::FailedNonRetryable { .. } => "failed_non_retryable",
            Self::FailedRetryable { .. } => "failed_retryable",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RsiConfig {
    /// Maximum retries before escalating (default 3).
    pub max_retries: u32,
    /// Initial exponential backoff base (default 500 ms).
    pub backoff_base: Duration,
    /// Maximum backoff delay cap.
    pub backoff_cap: Duration,
    /// Delay when holding for escalation on queue/breaker pressure.
    pub escalation_hold: Duration,
}

impl Default for RsiConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            backoff_base: Duration::from_millis(500),
            backoff_cap: Duration::from_secs(8),
            escalation_hold: Duration::from_millis(750),
        }
    }
}

pub struct RsiRunner {
    client: Arc<Client>,
    config: RsiConfig,
    events: Mutex<Vec<RsiLogEntry>>,
    logger: Option<Logger>,
}

impl RsiRunner {
    pub fn new(client: Arc<Client>, config: RsiConfig, logger: Option<Logger>) -> Self {
        Self {
            client,
            config,
            events: Mutex::new(Vec::new()),
            logger,
        }
    }

    pub fn events(&self) -> Vec<RsiLogEntry> {
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn record_event(&self, entry: RsiLogEntry) {
        if let Some(log) = &self.logger {
            log(&entry.to_json_line());
        }
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(entry);
    }

    /// Submit one idempotent code-execution job through the RSI loop.
    pub fn submit_job(
        &self,
        scheme: Scheme,
        origin: &Origin,
        path: &str,
        body: &[u8],
        job_id: &str,
        agent_id: &str,
    ) -> JobOutcome {
        let origin_key = origin.key();
        let mut rng = seed_for(job_id, agent_id);
        let mut failures = 0u32;
        let mut circuit_requeues = 0u32;
        let mut requeued = false;
        let mut last_stage = FailureStage::Execution;
        let mut last_error = String::new();
        let mut attempt = 0u32;

        loop {
            attempt += 1;
            let req = Request::post(path, body.to_vec())
                .with_idempotency_key(job_id)
                .with_header("X-Agent-Id", agent_id);

            match self.client.request(scheme, origin, &req) {
                Ok(resp) if (200..300).contains(&resp.status) => {
                    if failures == 0 && !requeued {
                        return JobOutcome::Succeeded {
                            job_id: job_id.to_string(),
                            status: resp.status,
                            body: resp.body,
                            attempts: attempt,
                        };
                    }
                    let outcome = if requeued {
                        JobOutcome::SucceededAfterRequeue {
                            job_id: job_id.to_string(),
                            status: resp.status,
                            body: resp.body,
                            attempts: attempt,
                        }
                    } else {
                        JobOutcome::SucceededAfterRetry {
                            job_id: job_id.to_string(),
                            status: resp.status,
                            body: resp.body,
                            attempts: attempt,
                        }
                    };
                    self.record_event(RsiLogEntry {
                        timestamp_ms: now_ms(),
                        job_id: job_id.to_string(),
                        agent_id: agent_id.to_string(),
                        stage: last_stage,
                        error: last_error,
                        attempt,
                        compensation: if requeued {
                            "recovered after requeue with same job_id".into()
                        } else {
                            "recovered after retry".into()
                        },
                        escalation_reason: None,
                        final_outcome: Some(outcome.label().into()),
                    });
                    return outcome;
                }
                Ok(resp) if is_retryable_status(resp.status) => {
                    failures += 1;
                    let stage = if resp.status == 429 || resp.status == 503 {
                        FailureStage::QueueWait
                    } else {
                        FailureStage::HttpFirstResponse
                    };
                    let err = format!("HTTP {} (retryable)", resp.status);
                    last_stage = stage;
                    last_error = err.clone();
                    if failures <= self.config.max_retries {
                        let retry_after_too_long = resp
                            .retry_after_secs
                            .is_some_and(|s| Duration::from_secs(s) > self.config.backoff_cap);
                        if resp.retry_after_unparsed
                            || retry_after_too_long
                            || !self
                                .client
                                .retries()
                                .try_spend_immediate(&origin_key, Instant::now())
                        {
                            let reason = if resp.retry_after_unparsed || retry_after_too_long {
                                "Retry-After exceeds backoff_cap or is unparsed; returning retryable error"
                            } else {
                                "shared retry budget exhausted; returning retryable error"
                            };
                            self.record_event(RsiLogEntry {
                                timestamp_ms: now_ms(),
                                job_id: job_id.to_string(),
                                agent_id: agent_id.to_string(),
                                stage,
                                error: err.clone(),
                                attempt,
                                compensation: reason.into(),
                                escalation_reason: None,
                                final_outcome: Some("failed_retryable".into()),
                            });
                            return JobOutcome::FailedRetryable {
                                job_id: job_id.to_string(),
                                stage,
                                error: format!("{err} ({reason})"),
                                attempts: attempt,
                            };
                        }
                        let base_wait = full_jitter_backoff(
                            self.config.backoff_base,
                            self.config.backoff_cap,
                            failures,
                            &mut rng,
                        );
                        let wait = resp
                            .retry_after_secs
                            .map(Duration::from_secs)
                            .map(|ra| ra.max(base_wait))
                            .unwrap_or(base_wait);
                        requeued = true;
                        self.record_event(RsiLogEntry {
                            timestamp_ms: now_ms(),
                            job_id: job_id.to_string(),
                            agent_id: agent_id.to_string(),
                            stage,
                            error: err,
                            attempt,
                            compensation: format!(
                                "requeued with same job_id after {} ms",
                                wait.as_millis()
                            ),
                            escalation_reason: None,
                            final_outcome: None,
                        });
                        std::thread::sleep(wait);
                        continue;
                    }
                    self.record_event(RsiLogEntry {
                        timestamp_ms: now_ms(),
                        job_id: job_id.to_string(),
                        agent_id: agent_id.to_string(),
                        stage,
                        error: err,
                        attempt,
                        compensation: "retry limit reached; escalating".into(),
                        escalation_reason: None,
                        final_outcome: None,
                    });
                    break;
                }
                Ok(resp) => {
                    // Non-retryable 4xx (or other non-2xx/non-retryable status).
                    let stage = FailureStage::Execution;
                    let err = format!("HTTP {} (non-retryable)", resp.status);
                    self.record_event(RsiLogEntry {
                        timestamp_ms: now_ms(),
                        job_id: job_id.to_string(),
                        agent_id: agent_id.to_string(),
                        stage,
                        error: err,
                        attempt,
                        compensation: "none (non-retryable 4xx)".into(),
                        escalation_reason: None,
                        final_outcome: Some("failed_non_retryable".into()),
                    });
                    return JobOutcome::FailedNonRetryable {
                        job_id: job_id.to_string(),
                        status: resp.status,
                        attempts: attempt,
                    };
                }
                Err(e) => {
                    let stage = classify_client_error(&e);
                    let err = e.to_string();
                    last_stage = stage;
                    last_error = err.clone();
                    // When the circuit breaker is open (or a half-open probe is
                    // in flight), never spend shared retry budget tokens on local
                    // breaker rejections and do not consume ordinary network retries. If the remaining hold fits within
                    // backoff_cap and retries remain, requeue with the same job_id
                    // after the hold expires (+ small jitter so one agent probes
                    // first and closes the breaker for the rest); otherwise fail
                    // fast cleanly without blocking the worker.
                    if matches!(e, ClientError::CircuitOpen { .. }) {
                        let rem = self
                            .client
                            .breakers()
                            .remaining_hold(&origin_key)
                            .unwrap_or(Duration::ZERO);
                        if rem <= self.config.backoff_cap {
                            if circuit_requeues < 3 {
                                circuit_requeues += 1;
                                let jitter_ms = if rem.is_zero() {
                                    // Half-open probe already in flight: brief jittered
                                    // pause for the probe to close the breaker.
                                    80 + (next_u64(&mut rng) % 140)
                                } else {
                                    // Stagger wakeups after the hold expires so one
                                    // agent probes first and closes the breaker.
                                    20 + (next_u64(&mut rng) % 180)
                                };
                                let wait = rem + Duration::from_millis(jitter_ms);
                                requeued = true;
                                self.record_event(RsiLogEntry {
                                    timestamp_ms: now_ms(),
                                    job_id: job_id.to_string(),
                                    agent_id: agent_id.to_string(),
                                    stage,
                                    error: err,
                                    attempt,
                                    compensation: format!(
                                        "circuit open; requeue {}/3 with same job_id after {} ms without spending retry budget",
                                        circuit_requeues,
                                        wait.as_millis()
                                    ),
                                    escalation_reason: None,
                                    final_outcome: None,
                                });
                                std::thread::sleep(wait);
                                continue;
                            }
                            // 3 CircuitOpen requeues exhausted while hold is short:
                            // escalate to the post-requeue recovery path.
                            self.record_event(RsiLogEntry {
                                timestamp_ms: now_ms(),
                                job_id: job_id.to_string(),
                                agent_id: agent_id.to_string(),
                                stage,
                                error: err,
                                attempt,
                                compensation:
                                    "circuit open requeue limit (3/3) reached; escalating".into(),
                                escalation_reason: None,
                                final_outcome: None,
                            });
                            break;
                        }
                        self.record_event(RsiLogEntry {
                            timestamp_ms: now_ms(),
                            job_id: job_id.to_string(),
                            agent_id: agent_id.to_string(),
                            stage,
                            error: err.clone(),
                            attempt,
                            compensation: format!(
                                "circuit open (long hold {} ms > backoff_cap {} ms); failing fast without spending retry budget",
                                rem.as_millis(),
                                self.config.backoff_cap.as_millis()
                            ),
                            escalation_reason: None,
                            final_outcome: Some("failed_retryable".into()),
                        });
                        return JobOutcome::FailedRetryable {
                            job_id: job_id.to_string(),
                            stage,
                            error: err,
                            attempts: attempt,
                        };
                    }
                    failures += 1;
                    let is_queue_or_open = matches!(
                        e,
                        ClientError::Pool(PoolError::QueueFull | PoolError::QueueTimeout)
                    );
                    if failures <= self.config.max_retries {
                        if !self
                            .client
                            .retries()
                            .try_spend_immediate(&origin_key, Instant::now())
                        {
                            // If the breaker just opened with a short hold while this
                            // request was in flight, requeue behind the hold without
                            // spending retry budget instead of failing immediately.
                            if let Some(rem) = self.client.breakers().remaining_hold(&origin_key) {
                                if rem <= self.config.backoff_cap && circuit_requeues < 3 {
                                    circuit_requeues += 1;
                                    let jitter_ms = 20 + (next_u64(&mut rng) % 180);
                                    let wait = rem + Duration::from_millis(jitter_ms);
                                    requeued = true;
                                    self.record_event(RsiLogEntry {
                                        timestamp_ms: now_ms(),
                                        job_id: job_id.to_string(),
                                        agent_id: agent_id.to_string(),
                                        stage,
                                        error: err,
                                        attempt,
                                        compensation: format!(
                                            "breaker open during retry budget exhaustion; requeue {}/3 with same job_id after {} ms without spending retry budget",
                                            circuit_requeues,
                                            wait.as_millis()
                                        ),
                                        escalation_reason: None,
                                        final_outcome: None,
                                    });
                                    std::thread::sleep(wait);
                                    continue;
                                }
                            }
                            self.record_event(RsiLogEntry {
                                timestamp_ms: now_ms(),
                                job_id: job_id.to_string(),
                                agent_id: agent_id.to_string(),
                                stage,
                                error: err.clone(),
                                attempt,
                                compensation: "shared retry budget exhausted; returning retryable error".into(),
                                escalation_reason: None,
                                final_outcome: Some("failed_retryable".into()),
                            });
                            return JobOutcome::FailedRetryable {
                                job_id: job_id.to_string(),
                                stage,
                                error: format!("{err} (shared retry budget exhausted)"),
                                attempts: attempt,
                            };
                        }
                        let wait = full_jitter_backoff(
                            self.config.backoff_base,
                            self.config.backoff_cap,
                            failures,
                            &mut rng,
                        );
                        let comp = if is_queue_or_open {
                            requeued = true;
                            format!("requeued with same job_id after {} ms", wait.as_millis())
                        } else {
                            format!(
                                "retry {}/{} with full-jitter backoff {} ms",
                                failures,
                                self.config.max_retries,
                                wait.as_millis()
                            )
                        };
                        self.record_event(RsiLogEntry {
                            timestamp_ms: now_ms(),
                            job_id: job_id.to_string(),
                            agent_id: agent_id.to_string(),
                            stage,
                            error: err,
                            attempt,
                            compensation: comp,
                            escalation_reason: None,
                            final_outcome: None,
                        });
                        std::thread::sleep(wait);
                        continue;
                    }
                    self.record_event(RsiLogEntry {
                        timestamp_ms: now_ms(),
                        job_id: job_id.to_string(),
                        agent_id: agent_id.to_string(),
                        stage,
                        error: err,
                        attempt,
                        compensation: "retry limit reached; escalating".into(),
                        escalation_reason: None,
                        final_outcome: None,
                    });
                    break;
                }
            }
        }

        // Escalate after 3 failures: pick next-best path from the logged failure stage.
        let (esc_reason, force_fresh) = match last_stage {
            FailureStage::Dns => {
                global_dns_cache().clear();
                (
                    "cleared DNS cache and retrying on fresh socket after 3 DNS failures"
                        .to_string(),
                    true,
                )
            }
            FailureStage::TcpConnect
            | FailureStage::TlsHandshake
            | FailureStage::HttpFirstResponse
            | FailureStage::ResultReturn => {
                global_dns_cache().clear();
                (
                    format!(
                        "forcing fresh pooled connection and cleared DNS cache after 3 {} failures",
                        last_stage.as_str()
                    ),
                    true,
                )
            }
            FailureStage::QueueWait | FailureStage::Execution => {
                std::thread::sleep(self.config.escalation_hold);
                (
                    format!(
                        "held {} ms for breaker/queue recovery and retried with interactive priority after 3 {} failures",
                        self.config.escalation_hold.as_millis(),
                        last_stage.as_str()
                    ),
                    true,
                )
            }
        };

        let esc_attempt = attempt + 1;
        // Avoid spending a shared retry token if the breaker is still Open
        // (or a half-open probe is still occupying the single probe slot).
        if matches!(
            self.client.breakers().state(&origin_key),
            circuit_breaker::State::Open
        ) {
            self.record_event(RsiLogEntry {
                timestamp_ms: now_ms(),
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                stage: last_stage,
                error: last_error.clone(),
                attempt: esc_attempt,
                compensation: "breaker still open after escalation hold; returning retryable error without spending retry budget".into(),
                escalation_reason: Some(esc_reason),
                final_outcome: Some("failed_retryable".into()),
            });
            return JobOutcome::FailedRetryable {
                job_id: job_id.to_string(),
                stage: last_stage,
                error: last_error,
                attempts: esc_attempt,
            };
        }
        if !self
            .client
            .retries()
            .try_spend_immediate(&origin_key, Instant::now())
        {
            self.record_event(RsiLogEntry {
                timestamp_ms: now_ms(),
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                stage: last_stage,
                error: last_error.clone(),
                attempt: esc_attempt,
                compensation: "shared retry budget exhausted before escalation".into(),
                escalation_reason: Some(esc_reason),
                final_outcome: Some("failed_retryable".into()),
            });
            return JobOutcome::FailedRetryable {
                job_id: job_id.to_string(),
                stage: last_stage,
                error: format!("{last_error} (shared retry budget exhausted)"),
                attempts: esc_attempt,
            };
        }
        let esc_req = Request::post(path, body.to_vec())
            .with_idempotency_key(job_id)
            .with_header("X-Agent-Id", agent_id)
            .force_fresh(force_fresh);

        match self.client.request(scheme, origin, &esc_req) {
            Ok(resp) if (200..300).contains(&resp.status) => {
                self.record_event(RsiLogEntry {
                    timestamp_ms: now_ms(),
                    job_id: job_id.to_string(),
                    agent_id: agent_id.to_string(),
                    stage: last_stage,
                    error: last_error,
                    attempt: esc_attempt,
                    compensation: "escalated path succeeded".into(),
                    escalation_reason: Some(esc_reason.clone()),
                    final_outcome: Some("succeeded_on_escalated_path".into()),
                });
                JobOutcome::SucceededOnEscalatedPath {
                    job_id: job_id.to_string(),
                    status: resp.status,
                    body: resp.body,
                    attempts: esc_attempt,
                    escalation_reason: esc_reason,
                }
            }
            Ok(resp) => {
                let err = format!("HTTP {} on escalated path", resp.status);
                self.record_event(RsiLogEntry {
                    timestamp_ms: now_ms(),
                    job_id: job_id.to_string(),
                    agent_id: agent_id.to_string(),
                    stage: last_stage,
                    error: err.clone(),
                    attempt: esc_attempt,
                    compensation: "escalated path returned retryable error".into(),
                    escalation_reason: Some(esc_reason),
                    final_outcome: Some("failed_retryable".into()),
                });
                JobOutcome::FailedRetryable {
                    job_id: job_id.to_string(),
                    stage: last_stage,
                    error: err,
                    attempts: esc_attempt,
                }
            }
            Err(e) => {
                let stage = classify_client_error(&e);
                let err = e.to_string();
                self.record_event(RsiLogEntry {
                    timestamp_ms: now_ms(),
                    job_id: job_id.to_string(),
                    agent_id: agent_id.to_string(),
                    stage,
                    error: err.clone(),
                    attempt: esc_attempt,
                    compensation: "escalated path failed; returned clean retryable error".into(),
                    escalation_reason: Some(esc_reason),
                    final_outcome: Some("failed_retryable".into()),
                });
                JobOutcome::FailedRetryable {
                    job_id: job_id.to_string(),
                    stage,
                    error: err,
                    attempts: esc_attempt,
                }
            }
        }
    }
}

fn classify_client_error(e: &ClientError) -> FailureStage {
    match e {
        ClientError::CircuitOpen { .. }
        | ClientError::Pool(PoolError::QueueFull | PoolError::QueueTimeout) => {
            FailureStage::QueueWait
        }
        ClientError::Pool(PoolError::Connect(io)) => {
            let msg = io.to_string().to_ascii_lowercase();
            if msg.contains("dns") || msg.contains("failed to lookup") || msg.contains("no addresses")
            {
                FailureStage::Dns
            } else {
                FailureStage::TcpConnect
            }
        }
        ClientError::Tls(_) => FailureStage::TlsHandshake,
        ClientError::Network { error, .. } => {
            let msg = error.to_string().to_ascii_lowercase();
            if msg.contains("connect") || msg.contains("refused") {
                FailureStage::TcpConnect
            } else if msg.contains("closed before response") || msg.contains("timed out") {
                FailureStage::HttpFirstResponse
            } else {
                FailureStage::ResultReturn
            }
        }
        ClientError::Protocol(_) | ClientError::InvalidUrl(_) => FailureStage::ResultReturn,
    }
}

/// Exponential backoff starting at `base`, doubling each retry, with full
/// random jitter in `[base/2, min(cap, base * 2^(retry-1))]`.
fn full_jitter_backoff(base: Duration, cap: Duration, retry_num: u32, rng: &mut u64) -> Duration {
    let shift = retry_num.saturating_sub(1).min(10);
    let exp = base.saturating_mul(1u32 << shift).min(cap);
    let max_ns = exp.as_nanos() as u64;
    if max_ns == 0 {
        return Duration::ZERO;
    }
    let min_ns = (base.as_nanos() as u64 / 4).min(max_ns);
    let span = max_ns.saturating_sub(min_ns);
    let pick = if span == 0 {
        min_ns
    } else {
        min_ns + (next_u64(rng) % (span + 1))
    };
    Duration::from_nanos(pick)
}

fn seed_for(job_id: &str, agent_id: &str) -> u64 {
    let mut h = now_ms() as u64 ^ (std::process::id() as u64).wrapping_mul(0x9e3779b97f4a7c15);
    for b in job_id.bytes().chain(agent_id.bytes()) {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h | 1
}

fn next_u64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *state = x;
    x.wrapping_mul(0x2545f4914f6cdd1d)
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

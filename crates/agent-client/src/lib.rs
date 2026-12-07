//! Resilient HTTP/1.1 client composing the four modules (SPEC §4):
//! every request passes the origin's circuit breaker (rejected with zero
//! socket cost while Open), takes a socket from the bounded pool
//! (directly or tunnelled through a local HTTP proxy such as mihomo),
//! and on a network failure asks the shared retry coordinator whether
//! and when to retry. One `Client` is meant to be shared by every agent
//! in a process, so the caps bound the whole session, not each agent.

pub mod rsi;

pub use circuit_breaker::{Config as BreakerConfig, Outcome, Registry, State};
pub use connection_pool::proxy::{parse_http_proxy_url, HttpConnectProxy, NoProxy};
pub use connection_pool::{
    Connector, DirectConnector, Origin, Pool, PoolConfig, PoolError, Priority,
};
pub use retry_budget::{
    BackoffConfig, BudgetConfig, Decision, FailFast, RetryConfig, RetryCoordinator, RetryStats,
};
pub use telemetry_isolation as isolation;

use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Certificate verification for `https` requests (rustls). The default
/// trusts the Mozilla root set (`webpki-roots`); add a private CA with
/// [`Tls::with_extra_ca_pem`]. Verification is never disabled.
#[derive(Clone)]
pub struct Tls(Arc<rustls::ClientConfig>);

impl Tls {
    pub fn webpki_roots() -> Self {
        Self::from_roots(webpki_store())
    }

    /// Mozilla roots plus every certificate in `pem`.
    pub fn with_extra_ca_pem(pem: &[u8]) -> Result<Self, String> {
        let mut roots = webpki_store();
        add_pem(&mut roots, pem)?;
        Ok(Self::from_roots(roots))
    }

    /// Only the certificates in `pem` (e.g. a sandbox CA in tests).
    pub fn only_ca_pem(pem: &[u8]) -> Result<Self, String> {
        let mut roots = rustls::RootCertStore::empty();
        add_pem(&mut roots, pem)?;
        Ok(Self::from_roots(roots))
    }

    pub fn from_rustls(config: Arc<rustls::ClientConfig>) -> Self {
        Self(config)
    }

    fn from_roots(roots: rustls::RootCertStore) -> Self {
        let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
        Self(Arc::new(cfg))
    }
}

fn webpki_store() -> rustls::RootCertStore {
    rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    }
}

fn add_pem(roots: &mut rustls::RootCertStore, pem: &[u8]) -> Result<(), String> {
    use rustls::pki_types::{pem::PemObject, CertificateDer};
    let mut n = 0;
    for cert in CertificateDer::pem_slice_iter(pem) {
        let cert = cert.map_err(|e| format!("bad CA PEM: {e}"))?;
        roots
            .add(cert)
            .map_err(|e| format!("bad CA certificate: {e}"))?;
        n += 1;
    }
    if n == 0 {
        return Err("no certificate in CA PEM".into());
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    Http,
    Https,
}

/// `http(s)://host[:port][/path]` → (scheme, origin, path).
pub fn parse_url(url: &str) -> Result<(Scheme, Origin, String), ClientError> {
    let bad = || ClientError::InvalidUrl(url.to_string());
    let (scheme, rest, default_port) = if let Some(r) = url.strip_prefix("https://") {
        (Scheme::Https, r, 443)
    } else if let Some(r) = url.strip_prefix("http://") {
        (Scheme::Http, r, 80)
    } else {
        return Err(bad());
    };
    let rest = rest.split('#').next().unwrap_or_default();
    let (authority, path) = match rest.find(['/', '?']) {
        Some(i) if rest[i..].starts_with('/') => (&rest[..i], rest[i..].to_string()),
        Some(i) => (&rest[..i], format!("/{}", &rest[i..])),
        None => (rest, "/".to_string()),
    };
    if authority.is_empty() || authority.contains('@') {
        return Err(bad());
    }
    let origin = match authority.rsplit_once(':') {
        Some((h, p)) if !h.is_empty() && !h.contains(':') => {
            Origin::new(h, p.parse().map_err(|_| bad())?)
        }
        Some(_) => return Err(bad()),
        None => Origin::new(authority, default_port),
    };
    Ok((scheme, origin, path))
}

/// How connections are dialled.
#[derive(Debug, Clone)]
pub enum ProxyMode {
    Direct,
    /// `HTTPS_PROXY` / `HTTP_PROXY` / `ALL_PROXY` + `NO_PROXY`; direct when unset.
    FromEnv,
    Http(HttpConnectProxy),
}

pub type Logger = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Clone)]
pub struct ClientConfig {
    pub pool: PoolConfig,
    pub breaker: BreakerConfig,
    pub retry: RetryConfig,
    /// Attempts per request including the first.
    pub max_attempts: u32,
    /// Largest response body accepted.
    pub max_body: usize,
    pub proxy: ProxyMode,
    /// Trust roots for `https` requests.
    pub tls: Tls,
    /// Receives retry, budget and breaker log lines (SPEC §5).
    pub logger: Option<Logger>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            pool: PoolConfig::default(),
            breaker: BreakerConfig::default(),
            retry: RetryConfig::default(),
            max_attempts: 3,
            max_body: 16 << 20,
            proxy: ProxyMode::FromEnv,
            tls: Tls::webpki_roots(),
            logger: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub body: Vec<u8>,
    pub headers: Vec<(String, String)>,
    pub priority: Priority,
    /// Defaults to RFC 9110 §9.2.2 by method.
    pub idempotent: Option<bool>,
    /// When true, discard any idle reused socket and dial a fresh one
    /// (used by RSI escalation after repeated failures on a reused path).
    pub force_fresh: bool,
}

impl Request {
    pub fn get(path: &str) -> Self {
        Self {
            method: "GET".into(),
            path: path.into(),
            body: Vec::new(),
            headers: Vec::new(),
            priority: Priority::Interactive,
            idempotent: None,
            force_fresh: false,
        }
    }
    pub fn post(path: &str, body: impl Into<Vec<u8>>) -> Self {
        Self {
            method: "POST".into(),
            body: body.into(),
            ..Self::get(path)
        }
    }
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
    /// Attach a stable `X-Idempotency-Key` header and mark the request
    /// idempotent so retries cannot execute the same job twice.
    pub fn with_idempotency_key(mut self, job_id: impl Into<String>) -> Self {
        self.headers.push(("X-Idempotency-Key".into(), job_id.into()));
        self.idempotent = Some(true);
        self
    }
    pub fn idempotency_key(&self) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("x-idempotency-key"))
            .map(|(_, v)| v.as_str())
    }
    pub fn force_fresh(mut self, yes: bool) -> Self {
        self.force_fresh = yes;
        self
    }
    pub fn background(mut self) -> Self {
        self.priority = Priority::Background;
        self
    }
    pub fn idempotent(mut self, yes: bool) -> Self {
        self.idempotent = Some(yes);
        self
    }
    fn is_idempotent(&self) -> bool {
        self.idempotent.unwrap_or(matches!(
            self.method.as_str(),
            "GET" | "HEAD" | "OPTIONS" | "TRACE" | "PUT" | "DELETE"
        ))
    }
}

#[derive(Debug, Clone)]
pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
    pub attempts: u32,
    pub retry_after_secs: Option<u64>,
    /// True when a `Retry-After` header was present but not a delta-seconds
    /// integer (e.g. an HTTP-date), so callers will not retry early.
    pub retry_after_unparsed: bool,
}

/// HTTP status codes eligible for retry (Step 5: 429 and 502/503/504 only;
/// never retry other 4xx client errors).
pub fn is_retryable_status(status: u16) -> bool {
    matches!(status, 429 | 502 | 503 | 504)
}

#[derive(Debug)]
pub enum ClientError {
    /// Rejected locally by the breaker; no socket was opened.
    CircuitOpen {
        origin: String,
    },
    /// Network failure with no retry allowed (budget spent, non-idempotent
    /// or attempts used up).
    Network {
        error: io::Error,
        reason: &'static str,
        attempts: u32,
    },
    Pool(PoolError),
    /// A malformed or oversized response.
    Protocol(io::Error),
    /// TLS failure, e.g. an untrusted certificate or a name mismatch.
    /// Not retried and not counted as a network failure.
    Tls(io::Error),
    InvalidUrl(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientError::CircuitOpen { origin } => write!(f, "circuit open for {origin}"),
            ClientError::Network {
                error,
                reason,
                attempts,
            } => {
                write!(
                    f,
                    "network error after {attempts} attempt(s) ({reason}): {error}"
                )
            }
            ClientError::Pool(e) => write!(f, "{e}"),
            ClientError::Protocol(e) => write!(f, "protocol error: {e}"),
            ClientError::Tls(e) => write!(f, "TLS error: {e}"),
            ClientError::InvalidUrl(u) => write!(f, "unsupported URL: {u}"),
        }
    }
}

impl std::error::Error for ClientError {}

/// Transport failures that count toward the breaker (SPEC §4.3).
pub fn is_network_error(e: &io::Error) -> bool {
    use io::ErrorKind::*;
    matches!(
        e.kind(),
        ConnectionRefused
            | ConnectionReset
            | ConnectionAborted
            | TimedOut
            | WouldBlock
            | BrokenPipe
            | UnexpectedEof
            | NotConnected
    )
}

pub struct Client {
    config: ClientConfig,
    pool: Pool,
    breakers: Arc<Registry>,
    retries: Arc<RetryCoordinator>,
}

impl Client {
    pub fn new(config: ClientConfig) -> Result<Self, String> {
        let connector: Arc<dyn Connector> = match &config.proxy {
            ProxyMode::Direct => Arc::new(DirectConnector),
            ProxyMode::FromEnv => match HttpConnectProxy::from_env() {
                Some(p) => Arc::new(p),
                None if HttpConnectProxy::env_configured(|k| std::env::var(k).ok()) => {
                    return Err("proxy variable set but unsupported (need http:// without credentials); refusing to bypass it".into());
                }
                None => Arc::new(DirectConnector),
            },
            ProxyMode::Http(p) => Arc::new(p.clone()),
        };
        let pool = Pool::new(config.pool, connector)?;
        let mut reg = Registry::new(config.breaker);
        if let Some(log) = config.logger.clone() {
            reg = reg.with_observer(Arc::new(move |origin, t| {
                log(&format!(
                    "breaker origin={origin} {:?}->{:?} state_metric={} reason=\"{}\"",
                    t.from,
                    t.to,
                    t.to.as_metric(),
                    t.reason
                ))
            }));
        }
        Ok(Self {
            retries: Arc::new(RetryCoordinator::new(config.retry)),
            breakers: Arc::new(reg),
            pool,
            config,
        })
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }
    pub fn breakers(&self) -> &Arc<Registry> {
        &self.breakers
    }
    pub fn retries(&self) -> &Arc<RetryCoordinator> {
        &self.retries
    }

    fn log(&self, msg: impl FnOnce() -> String) {
        if let Some(l) = &self.config.logger {
            l(&msg());
        }
    }

    /// Plain-HTTP request to `origin`.
    pub fn send(&self, origin: &Origin, req: &Request) -> Result<Response, ClientError> {
        self.request(Scheme::Http, origin, req)
    }

    /// HTTPS request to `origin`, verified against [`ClientConfig::tls`]
    /// for the name `origin.host`. TLS sessions stay with their pooled
    /// socket, so keep-alive reuse skips the handshake.
    pub fn send_https(&self, origin: &Origin, req: &Request) -> Result<Response, ClientError> {
        self.request(Scheme::Https, origin, req)
    }

    /// GET an `http://` or `https://` URL.
    pub fn get(&self, url: &str) -> Result<Response, ClientError> {
        self.send_url(url, Request::get("/"))
    }

    /// Send `req` to `url`; the URL's path replaces `req.path`.
    pub fn send_url(&self, url: &str, mut req: Request) -> Result<Response, ClientError> {
        let (scheme, origin, path) = parse_url(url)?;
        req.path = path;
        self.request(scheme, &origin, &req)
    }

    pub fn request(
        &self,
        scheme: Scheme,
        origin: &Origin,
        req: &Request,
    ) -> Result<Response, ClientError> {
        let unsafe_token = |s: &str| s.is_empty() || s.bytes().any(|b| b <= b' ' || b == 0x7f);
        let unsafe_header = |s: &str| s.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0);
        if unsafe_token(&req.method) || unsafe_token(&req.path) || unsafe_token(&origin.host) {
            return Err(ClientError::InvalidUrl(format!(
                "control characters or spaces in method, path or host: {:?} {:?} {:?}",
                req.method, req.path, origin.host
            )));
        }
        for (k, v) in &req.headers {
            if unsafe_token(k) || unsafe_header(v) {
                return Err(ClientError::InvalidUrl(format!(
                    "unsafe header: {k:?}"
                )));
            }
        }
        let key = origin.key();
        let idempotent = req.is_idempotent();
        let mut attempts = 0u32;
        let mut stale_retries = 0usize;
        let mut mismatched = 0usize;
        loop {
            if !self.breakers.allow_request(&key) {
                return Err(ClientError::CircuitOpen { origin: key });
            }
            let mut conn = match self.pool.checkout(origin, req.priority) {
                Ok(c) => c,
                Err(PoolError::Connect(e)) if !is_network_error(&e) => {
                    self.log(|| {
                        format!(
                            "stage=tcp_connect origin={key} attempt={} error=\"{e}\"",
                            attempts + 1
                        )
                    });
                    self.breakers.abandon(&key);
                    return Err(ClientError::Pool(PoolError::Connect(e)));
                }
                Err(PoolError::Connect(e)) => {
                    attempts += 1;
                    self.log(|| {
                        format!(
                            "stage=tcp_connect origin={key} attempt={attempts} error=\"{e}\""
                        )
                    });
                    match self.on_network_error(
                        &key,
                        e,
                        idempotent,
                        attempts,
                        req.idempotency_key(),
                        "tcp_connect",
                    ) {
                        Ok(()) => continue,
                        Err(err) => return Err(err),
                    }
                }
                Err(e) => {
                    self.log(|| {
                        format!(
                            "stage=queue_wait origin={key} attempt={} error=\"{e}\"",
                            attempts + 1
                        )
                    });
                    self.breakers.abandon(&key);
                    return Err(ClientError::Pool(e));
                }
            };
            let reused = conn.reused();
            if req.force_fresh && reused && mismatched < self.pool.config().max_per_origin {
                conn.discard();
                self.breakers.abandon(&key);
                mismatched += 1;
                continue;
            }
            if !reused {
                let dial_ms = conn.dial_ms();
                let queue_wait_ms = conn.queue_wait().as_millis();
                self.log(|| {
                    format!(
                        "stage=tcp_connect origin={key} attempt={} duration_ms={dial_ms} queue_wait_ms={queue_wait_ms} reused=false",
                        attempts + 1
                    )
                });
            }
            let session = conn
                .take_session()
                .and_then(|s| s.downcast::<rustls::ClientConnection>().ok());
            let mut tls = match (scheme, session) {
                (Scheme::Https, Some(s)) => Some(*s),
                (Scheme::Http, None) => None,
                (_, _) if reused && mismatched < self.pool.config().max_per_origin => {
                    // Idle socket pooled for the other scheme: never mix.
                    conn.discard();
                    self.breakers.abandon(&key);
                    mismatched += 1;
                    continue;
                }
                (Scheme::Https, None) => {
                    let name = rustls::pki_types::ServerName::try_from(origin.host.clone())
                        .map_err(|_| ClientError::InvalidUrl(origin.host.clone()));
                    match name.and_then(|n| {
                        rustls::ClientConnection::new(self.config.tls.0.clone(), n)
                            .map_err(|e| ClientError::Tls(io::Error::other(e)))
                    }) {
                        Ok(c) => Some(c),
                        Err(e) => {
                            conn.discard();
                            self.breakers.abandon(&key);
                            return Err(e);
                        }
                    }
                }
                (Scheme::Http, Some(_)) => {
                    conn.discard();
                    self.breakers.abandon(&key);
                    return Err(ClientError::Protocol(io::Error::other(
                        "origin pooled as https; use send_https",
                    )));
                }
            };
            attempts += 1;
            let t_exchange = Instant::now();
            match exchange(
                &mut conn,
                tls.as_mut(),
                origin,
                req,
                self.config.max_body,
                self.config.pool.io_timeout,
                self.config.logger.as_deref(),
                &key,
                attempts,
            ) {
                Ok((resp, keep_alive)) => {
                    let status = resp.status;
                    let http_ms = t_exchange.elapsed().as_millis();
                    self.log(|| {
                        format!(
                            "stage=http_first_response origin={key} attempt={attempts} status={status} duration_ms={http_ms} reused={reused}"
                        )
                    });
                    self.breakers.record(&key, Outcome::Success);
                    if keep_alive {
                        if let Some(t) = tls {
                            conn.set_session(Box::new(t));
                        }
                        conn.release();
                    } else {
                        conn.discard();
                    }
                    if is_retryable_status(status)
                        && idempotent
                        && attempts < self.config.max_attempts
                    {
                        // Never retry before a server's Retry-After deadline:
                        // if it is an unparsed HTTP-date or exceeds total_timeout,
                        // return the response immediately instead of truncating.
                        if resp.retry_after_unparsed
                            || resp
                                .retry_after_secs
                                .is_some_and(|s| Duration::from_secs(s) > self.config.pool.total_timeout)
                        {
                            return Ok(Response { attempts, ..resp });
                        }
                        match self.retries.on_failure(&key, true, Instant::now()) {
                            Decision::Retry { after, coalesced } => {
                                let wait = resp
                                    .retry_after_secs
                                    .map(Duration::from_secs)
                                    .map(|ra| ra.max(after))
                                    .unwrap_or(after);
                                self.log(|| {
                                    format!(
                                        "retry origin={key} status={status} after_ms={} coalesced={coalesced}",
                                        wait.as_millis()
                                    )
                                });
                                std::thread::sleep(wait);
                                continue;
                            }
                            Decision::FailFast(_) => {
                                return Ok(Response { attempts, ..resp });
                            }
                        }
                    }
                    self.retries.on_success(&key);
                    return Ok(Response { attempts, ..resp });
                }
                Err(Fail::Stale(error)) if reused => {
                    // A pooled keep-alive socket the peer already closed
                    // says nothing about the origin's health: never count
                    // it toward the breaker. Replay at once on another
                    // socket if idempotent and a retry token is left.
                    conn.discard();
                    self.breakers.abandon(&key);
                    if !idempotent {
                        return Err(ClientError::Network {
                            error,
                            reason: "non-idempotent",
                            attempts,
                        });
                    }
                    if stale_retries >= self.pool.config().max_per_origin
                        || !self.retries.try_spend_immediate(&key, Instant::now())
                    {
                        return Err(ClientError::Network {
                            error,
                            reason: "retry budget exhausted",
                            attempts,
                        });
                    }
                    stale_retries += 1;
                    attempts -= 1;
                    continue;
                }
                Err(Fail::Stale(e)) | Err(Fail::Network(e)) => {
                    conn.discard();
                    let stage = if scheme == Scheme::Https && !reused {
                        "tls_handshake"
                    } else {
                        "http_first_response"
                    };
                    match self.on_network_error(
                        &key,
                        e,
                        idempotent,
                        attempts,
                        req.idempotency_key(),
                        stage,
                    ) {
                        Ok(()) => continue,
                        Err(err) => return Err(err),
                    }
                }
                Err(Fail::Protocol(e)) => {
                    conn.discard();
                    self.breakers.record(&key, Outcome::NonNetworkError);
                    return Err(ClientError::Protocol(e));
                }
                Err(Fail::Tls(e)) => {
                    conn.discard();
                    self.breakers.record(&key, Outcome::NonNetworkError);
                    return Err(ClientError::Tls(e));
                }
            }
        }
    }

    /// Record a network failure; Ok(()) after sleeping means retry.
    fn on_network_error(
        &self,
        key: &str,
        error: io::Error,
        idempotent: bool,
        attempts: u32,
        job_id: Option<&str>,
        stage: &str,
    ) -> Result<(), ClientError> {
        if let Some((trips, hold, reason)) =
            self.breakers.record_and_check_opened(key, Outcome::NetworkError)
        {
            let jid = job_id.unwrap_or("unknown");
            self.log(|| {
                format!(
                    "breaker_open origin={key} job_id={jid} stage={stage} trips={trips} hold_ms={} reason=\"{reason}\" error=\"{error}\"",
                    hold.as_millis()
                )
            });
        }
        if attempts >= self.config.max_attempts {
            return Err(ClientError::Network {
                error,
                reason: "attempts exhausted",
                attempts,
            });
        }
        match self.retries.on_failure(key, idempotent, Instant::now()) {
            Decision::Retry { after, coalesced } => {
                self.log(|| {
                    format!(
                        "retry origin={key} after_ms={} coalesced={coalesced} error=\"{error}\"",
                        after.as_millis()
                    )
                });
                std::thread::sleep(after);
                Ok(())
            }
            Decision::FailFast(FailFast::NonIdempotent) => Err(ClientError::Network {
                error,
                reason: "non-idempotent",
                attempts,
            }),
            Decision::FailFast(FailFast::BudgetExhausted { refill_in }) => {
                self.log(|| {
                    format!(
                        "retry-budget-exhausted origin={key} refill_in_ms={}",
                        refill_in.as_millis()
                    )
                });
                Err(ClientError::Network {
                    error,
                    reason: "retry budget exhausted",
                    attempts,
                })
            }
        }
    }
}

enum Fail {
    /// Failed before any response byte arrived (may be a stale socket).
    Stale(io::Error),
    Network(io::Error),
    Protocol(io::Error),
    Tls(io::Error),
}

fn classify(e: io::Error, got_bytes: bool) -> Fail {
    if e.get_ref().is_some_and(|i| i.is::<rustls::Error>()) {
        Fail::Tls(e)
    } else if !is_network_error(&e) {
        Fail::Protocol(e)
    } else if got_bytes
        || matches!(
            e.kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        )
    {
        // A timeout means the peer is hung, not that it closed an idle
        // keep-alive socket: it always counts as a network failure.
        Fail::Network(e)
    } else {
        Fail::Stale(e)
    }
}

/// Reads that never outlive the request's total deadline, even when
/// bytes keep trickling in within each I/O timeout.
struct Deadlined<'a> {
    s: &'a mut std::net::TcpStream,
    deadline: Instant,
    io: Duration,
}

impl Read for Deadlined<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "total request timeout",
            ));
        }
        self.s.set_read_timeout(Some(left.min(self.io)))?;
        self.s.read(buf)
    }
}

impl Write for Deadlined<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "total request timeout",
            ));
        }
        self.s.set_write_timeout(Some(left.min(self.io)))?;
        self.s.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.s.flush()
    }
}

const MAX_HEAD_LINE: u64 = 8 * 1024;
const MAX_HEADERS: usize = 100;

/// `read_line` capped at [`MAX_HEAD_LINE`] bytes.
fn read_head_line(r: &mut impl BufRead, line: &mut String) -> io::Result<usize> {
    let n = r.by_ref().take(MAX_HEAD_LINE).read_line(line)?;
    if n as u64 == MAX_HEAD_LINE && !line.ends_with('\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "response header line too long",
        ));
    }
    Ok(n)
}

fn exchange(
    conn: &mut connection_pool::Conn,
    tls: Option<&mut rustls::ClientConnection>,
    origin: &Origin,
    req: &Request,
    max_body: usize,
    io_timeout: Duration,
    logger: Option<&(dyn Fn(&str) + Send + Sync)>,
    key: &str,
    attempt: u32,
) -> Result<(Response, bool), Fail> {
    conn.arm_deadline().map_err(|e| classify(e, true))?;
    let deadline = Instant::now() + conn.remaining();
    let mut d = Deadlined {
        s: conn.stream(),
        deadline,
        io: io_timeout,
    };
    match tls {
        Some(t) => {
            if t.is_handshaking() {
                let t_tls = Instant::now();
                while t.is_handshaking() {
                    if let Err(e) = t.complete_io(&mut d) {
                        if let Some(log) = logger {
                            log(&format!(
                                "stage=tls_handshake origin={key} attempt={attempt} duration_ms={} error=\"{e}\"",
                                t_tls.elapsed().as_millis()
                            ));
                        }
                        return Err(classify(e, true));
                    }
                }
                if let Some(log) = logger {
                    log(&format!(
                        "stage=tls_handshake origin={key} attempt={attempt} duration_ms={}",
                        t_tls.elapsed().as_millis()
                    ));
                }
            }
            http_exchange(&mut rustls::Stream::new(t, &mut d), origin, req, max_body)
        }
        None => http_exchange(&mut d, origin, req, max_body),
    }
}

fn invalid_body(message: &'static str) -> Fail {
    Fail::Protocol(io::Error::new(io::ErrorKind::InvalidData, message))
}

fn read_chunk_line(r: &mut impl BufRead) -> Result<String, Fail> {
    let mut line = String::new();
    read_head_line(r, &mut line).map_err(|e| classify(e, true))?;
    if !line.ends_with('\n') {
        return Err(classify(
            io::Error::new(io::ErrorKind::UnexpectedEof, "closed in chunk metadata"),
            true,
        ));
    }
    Ok(line)
}

fn read_chunked(r: &mut impl BufRead, max_body: usize) -> Result<Vec<u8>, Fail> {
    let mut body = Vec::new();
    loop {
        let line = read_chunk_line(r)?;
        let line = line
            .strip_suffix("\r\n")
            .ok_or_else(|| invalid_body("invalid chunk size line"))?;
        let size = line
            .split(';')
            .next()
            .unwrap_or("")
            .trim_end_matches([' ', '\t']);
        if size.is_empty() || !size.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid_body("invalid chunk size"));
        }
        let size =
            usize::from_str_radix(size, 16).map_err(|_| invalid_body("invalid chunk size"))?;
        if size == 0 {
            for _ in 0..=MAX_HEADERS {
                let trailer = read_chunk_line(r)?;
                if trailer == "\r\n" {
                    return Ok(body);
                }
                if !trailer.ends_with("\r\n") || !trailer.contains(':') {
                    return Err(invalid_body("invalid chunk trailer"));
                }
            }
            return Err(invalid_body("too many trailers"));
        }
        if size > max_body - body.len() {
            return Err(invalid_body("response body too large"));
        }
        let start = body.len();
        body.resize(start + size, 0);
        r.read_exact(&mut body[start..])
            .map_err(|e| classify(e, true))?;
        let mut end = [0; 2];
        r.read_exact(&mut end).map_err(|e| classify(e, true))?;
        if end != *b"\r\n" {
            return Err(invalid_body("invalid chunk terminator"));
        }
    }
}

fn http_exchange<S: Read + Write>(
    s: &mut S,
    origin: &Origin,
    req: &Request,
    max_body: usize,
) -> Result<(Response, bool), Fail> {
    let mut head = format!(
        "{} {} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n",
        req.method,
        req.path,
        origin,
        req.body.len()
    );
    for (k, v) in &req.headers {
        head.push_str(k);
        head.push_str(": ");
        head.push_str(v);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    s.write_all(head.as_bytes())
        .and_then(|_| s.write_all(&req.body))
        .and_then(|_| s.flush())
        .map_err(|e| classify(e, false))?;
    let mut r = BufReader::new(s);
    // RFC 9110 §15.2: skip interim 1xx responses (e.g. 103 Early Hints)
    // and read the final one.
    let mut interim = 0;
    let status = loop {
        let mut line = String::new();
        match read_head_line(&mut r, &mut line) {
            Ok(0) if interim == 0 => {
                return Err(Fail::Stale(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "closed before response",
                )))
            }
            Ok(0) => {
                return Err(Fail::Network(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "closed after interim response",
                )))
            }
            Ok(_) => {}
            Err(e) => return Err(classify(e, interim > 0)),
        }
        let status: u16 = line
            .split_whitespace()
            .nth(1)
            .and_then(|c| c.parse().ok())
            .ok_or_else(|| {
                Fail::Protocol(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "bad status line",
                ))
            })?;
        if !(100..200).contains(&status) {
            break status;
        }
        if status == 101 || interim >= 8 {
            return Err(Fail::Protocol(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported interim response",
            )));
        }
        interim += 1;
        for i in 0..=MAX_HEADERS {
            let mut h = String::new();
            if read_head_line(&mut r, &mut h).map_err(|e| classify(e, true))? == 0 {
                return Err(Fail::Network(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "closed in interim headers",
                )));
            }
            if h == "\r\n" || h == "\n" {
                break;
            }
            if i == MAX_HEADERS {
                return Err(Fail::Protocol(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "too many headers",
                )));
            }
        }
    };
    // RFC 9110 §6.3: no body for HEAD, 204, 304.
    let no_body = req.method == "HEAD" || status == 204 || status == 304;
    let mut len: Option<usize> = None;
    let mut chunked = false;
    let mut keep_alive = true;
    let mut retry_after_secs: Option<u64> = None;
    let mut retry_after_unparsed = false;
    for _ in 0..MAX_HEADERS {
        let mut h = String::new();
        if read_head_line(&mut r, &mut h).map_err(|e| classify(e, true))? == 0 {
            return Err(Fail::Network(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "closed in headers",
            )));
        }
        if h == "\r\n" || h == "\n" {
            if no_body {
                return Ok((
                    Response {
                        status,
                        body: Vec::new(),
                        attempts: 0,
                        retry_after_secs,
                        retry_after_unparsed,
                    },
                    keep_alive,
                ));
            }
            let body = if chunked {
                read_chunked(&mut r, max_body)?
            } else if let Some(len) = len {
                if len > max_body {
                    return Err(invalid_body("response body too large"));
                }
                let mut body = vec![0u8; len];
                r.read_exact(&mut body).map_err(|e| classify(e, true))?;
                body
            } else {
                keep_alive = false;
                let mut body = Vec::new();
                r.by_ref()
                    .take((max_body as u64).saturating_add(1))
                    .read_to_end(&mut body)
                    .map_err(|e| classify(e, true))?;
                if body.len() > max_body {
                    return Err(invalid_body("response body too large"));
                }
                body
            };
            return Ok((
                Response {
                    status,
                    body,
                    attempts: 0,
                    retry_after_secs,
                    retry_after_unparsed,
                },
                keep_alive,
            ));
        }
        let lower = h.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            let value = v
                .trim()
                .parse()
                .map_err(|_| invalid_body("invalid Content-Length"))?;
            if len.is_some_and(|n| n != value) {
                return Err(invalid_body("conflicting Content-Length"));
            }
            len = Some(value);
        } else if let Some(v) = lower.strip_prefix("transfer-encoding:") {
            if chunked || v.trim() != "chunked" {
                return Err(invalid_body("unsupported Transfer-Encoding"));
            }
            chunked = true;
        } else if let Some(v) = lower.strip_prefix("retry-after:") {
            if let Ok(secs) = v.trim().parse::<u64>() {
                retry_after_secs = Some(secs);
            } else if !v.trim().is_empty() {
                retry_after_unparsed = true;
            }
        } else if lower.starts_with("connection:") && lower.contains("close") {
            keep_alive = false;
        }
    }
    Err(Fail::Protocol(io::Error::new(
        io::ErrorKind::InvalidData,
        "too many headers",
    )))
}

/// Short timings for tests and harnesses: same rules, faster clock.
pub fn test_config(proxy: ProxyMode) -> ClientConfig {
    ClientConfig {
        pool: PoolConfig {
            connect_timeout: Duration::from_millis(500),
            io_timeout: Duration::from_secs(2),
            total_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(2),
            queue_timeout: Duration::from_secs(3),
            ..PoolConfig::default()
        },
        breaker: BreakerConfig {
            open_hold_min: Duration::from_millis(500),
            open_hold_max: Duration::from_millis(1000),
            max_hold: Duration::from_secs(4),
            probe_timeout: Duration::from_secs(3),
            ..BreakerConfig::default()
        },
        retry: RetryConfig {
            backoff: retry_budget::BackoffConfig {
                base: Duration::from_millis(50),
                cap: Duration::from_millis(400),
            },
            budget: retry_budget::BudgetConfig {
                max_retries: 10,
                window: Duration::from_secs(5),
            },
        },
        max_attempts: 3,
        max_body: 1 << 20,
        proxy,
        tls: Tls::webpki_roots(),
        logger: None,
    }
}

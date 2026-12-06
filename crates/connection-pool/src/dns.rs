//! TTL DNS cache (default 60 s) with single-flight miss coalescing and
//! Happy Eyeballs (RFC 8305-style) interleaved address-family fallback
//! for [`crate::connect_any`].
//!
//! Under a VPN with many concurrent agents, caching + coalescing DNS
//! resolutions prevents 24 agents from issuing 24 simultaneous lookups
//! for the same host (and shares failures with waiters instead of
//! serializing retries), while interleaving IPv6/IPv4 attempts with a
//! bounded probe slice preserves most of the connect timeout for the
//! fallback family and keeps strictly one socket open per pool slot.

use std::collections::HashMap;
use std::io;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Default TTL for cached DNS entries (60 seconds).
pub const DEFAULT_DNS_TTL: Duration = Duration::from_secs(60);

/// Floor for each per-address connect slice during interleaved fallback.
pub const HAPPY_EYEBALLS_MIN_SLICE: Duration = Duration::from_millis(250);

/// Cap for non-final candidate connect slices so a blackholed primary
/// address leaves the bulk of the connect timeout for fallback addresses.
pub const HAPPY_EYEBALLS_MAX_PROBE_SLICE: Duration = Duration::from_secs(1);

/// Timing breakdown recorded during a single dial.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DialTiming {
    pub dns_ms: u64,
    pub dns_cache_hit: bool,
    pub tcp_connect_ms: u64,
}

struct CacheEntry {
    addrs: Vec<SocketAddr>,
    expires_at: Instant,
}

type FlightOutcome = Result<Vec<SocketAddr>, (io::ErrorKind, String)>;

struct InFlight {
    outcome: Mutex<Option<FlightOutcome>>,
    cv: Condvar,
}

impl InFlight {
    fn new() -> Self {
        Self {
            outcome: Mutex::new(None),
            cv: Condvar::new(),
        }
    }

    fn finish(&self, res: FlightOutcome) {
        let mut g = self.outcome.lock().unwrap_or_else(|e| e.into_inner());
        *g = Some(res);
        self.cv.notify_all();
    }

    fn wait(&self) -> FlightOutcome {
        let mut g = self.outcome.lock().unwrap_or_else(|e| e.into_inner());
        while g.is_none() {
            g = self.cv.wait(g).unwrap_or_else(|e| e.into_inner());
        }
        g.clone().unwrap()
    }
}

struct CacheState {
    entries: HashMap<(String, u16), CacheEntry>,
    in_flight: HashMap<(String, u16), Arc<InFlight>>,
}

/// Thread-safe TTL cache for resolved socket addresses with single-flight
/// coalescing on concurrent misses (sharing both successes and failures).
pub struct DnsCache {
    ttl: Duration,
    state: Mutex<CacheState>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl DnsCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            state: Mutex::new(CacheState {
                entries: HashMap::new(),
                in_flight: HashMap::new(),
            }),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Resolve `host:port`, returning `(addrs, cache_hit)`.
    /// Numeric IP literals are parsed directly without hitting DNS.
    /// Concurrent misses for the same key share the leader's result
    /// (both success and failure) without issuing duplicate lookups.
    pub fn resolve(&self, host: &str, port: u16) -> io::Result<(Vec<SocketAddr>, bool)> {
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            return Ok((vec![SocketAddr::new(ip, port)], true));
        }
        let key = (host.to_ascii_lowercase(), port);
        let waiter: Option<Arc<InFlight>>;
        let leader: Option<Arc<InFlight>>;
        {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            if let Some(entry) = g.entries.get(&key) {
                if now < entry.expires_at && !entry.addrs.is_empty() {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok((entry.addrs.clone(), true));
                }
            }
            if let Some(existing) = g.in_flight.get(&key) {
                waiter = Some(existing.clone());
                leader = None;
            } else {
                let flight = Arc::new(InFlight::new());
                g.in_flight.insert(key.clone(), flight.clone());
                waiter = None;
                leader = Some(flight);
            }
        }

        if let Some(flight) = waiter {
            return match flight.wait() {
                Ok(addrs) => {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    Ok((addrs, true))
                }
                Err((kind, msg)) => Err(io::Error::new(kind, msg)),
            };
        }

        let flight = leader.unwrap();
        // Guard ensures `in_flight` is removed and waiters are woken even on panic.
        struct FlightGuard<'a> {
            cache: &'a DnsCache,
            key: (String, u16),
            flight: Arc<InFlight>,
            finished: bool,
        }
        impl Drop for FlightGuard<'_> {
            fn drop(&mut self) {
                if !self.finished {
                    self.flight.finish(Err((
                        io::ErrorKind::Other,
                        "dns lookup aborted".to_string(),
                    )));
                }
                let mut g = self.cache.state.lock().unwrap_or_else(|e| e.into_inner());
                g.in_flight.remove(&self.key);
            }
        }
        let mut guard = FlightGuard {
            cache: self,
            key: key.clone(),
            flight: flight.clone(),
            finished: false,
        };

        self.misses.fetch_add(1, Ordering::Relaxed);
        let lookup_res: io::Result<Vec<SocketAddr>> = (host, port)
            .to_socket_addrs()
            .and_then(|iter| {
                let addrs: Vec<SocketAddr> = iter.collect();
                if addrs.is_empty() {
                    Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "no addresses resolved",
                    ))
                } else {
                    Ok(addrs)
                }
            });

        match lookup_res {
            Ok(addrs) => {
                if !self.ttl.is_zero() {
                    let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    g.entries.insert(
                        key,
                        CacheEntry {
                            addrs: addrs.clone(),
                            expires_at: Instant::now() + self.ttl,
                        },
                    );
                }
                flight.finish(Ok(addrs.clone()));
                guard.finished = true;
                Ok((addrs, false))
            }
            Err(e) => {
                let kind = e.kind();
                let msg = e.to_string();
                flight.finish(Err((kind, msg)));
                guard.finished = true;
                Err(e)
            }
        }
    }

    pub fn stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }

    pub fn clear(&self) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .clear();
    }
}

/// Process-wide DNS cache shared by all pooled connections (60 s TTL).
pub fn global_dns_cache() -> &'static DnsCache {
    static CACHE: OnceLock<DnsCache> = OnceLock::new();
    CACHE.get_or_init(|| DnsCache::new(DEFAULT_DNS_TTL))
}

/// Interleave IPv6 and IPv4 addresses (RFC 8305 §4) preserving relative
/// order within each family and starting with the family of `addrs[0]`.
pub fn interleave_addresses(addrs: &[SocketAddr]) -> Vec<SocketAddr> {
    if addrs.len() <= 1 {
        return addrs.to_vec();
    }
    let mut v6 = Vec::new();
    let mut v4 = Vec::new();
    for &a in addrs {
        if a.is_ipv6() {
            v6.push(a);
        } else {
            v4.push(a);
        }
    }
    let first_v6 = addrs[0].is_ipv6();
    let mut out = Vec::with_capacity(addrs.len());
    let (mut i6, mut i4) = (0, 0);
    let mut take_v6 = first_v6;
    while i6 < v6.len() || i4 < v4.len() {
        if take_v6 && i6 < v6.len() {
            out.push(v6[i6]);
            i6 += 1;
        } else if !take_v6 && i4 < v4.len() {
            out.push(v4[i4]);
            i4 += 1;
        } else if i6 < v6.len() {
            out.push(v6[i6]);
            i6 += 1;
        } else if i4 < v4.len() {
            out.push(v4[i4]);
            i4 += 1;
        }
        take_v6 = !take_v6;
    }
    out
}

/// Connect across all interleaved IPv6/IPv4 addresses within `timeout`,
/// using strictly one socket at a time so pool socket caps are never
/// exceeded. Non-final candidates are capped at [`HAPPY_EYEBALLS_MAX_PROBE_SLICE`]
/// so a blackholed primary address leaves the bulk of `timeout` for fallback
/// candidates.
pub fn connect_happy_eyeballs(addrs: &[SocketAddr], timeout: Duration) -> io::Result<TcpStream> {
    if addrs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "no addresses resolved",
        ));
    }
    let ordered = interleave_addresses(addrs);
    let deadline = Instant::now() + timeout;
    let total = ordered.len();
    let mut last_err = io::Error::new(io::ErrorKind::TimedOut, "connect timed out");

    for (idx, addr) in ordered.into_iter().enumerate() {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let rem = deadline.saturating_duration_since(now);
        let left = (total - idx) as u32;
        let slice = if left <= 1 {
            rem
        } else {
            (rem / left)
                .clamp(HAPPY_EYEBALLS_MIN_SLICE, HAPPY_EYEBALLS_MAX_PROBE_SLICE)
                .min(rem)
        };
        match TcpStream::connect_timeout(&addr, slice) {
            Ok(stream) => return Ok(stream),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

/// Resolve through `cache` and dial with Happy Eyeballs, returning timing.
pub fn connect_cached_timed(
    cache: &DnsCache,
    host: &str,
    port: u16,
    timeout: Duration,
) -> io::Result<(TcpStream, DialTiming)> {
    let t_dns = Instant::now();
    let (addrs, cache_hit) = cache.resolve(host, port)?;
    let dns_ms = t_dns.elapsed().as_millis() as u64;
    let t_tcp = Instant::now();
    let stream = connect_happy_eyeballs(&addrs, timeout)?;
    let tcp_connect_ms = t_tcp.elapsed().as_millis() as u64;
    Ok((
        stream,
        DialTiming {
            dns_ms,
            dns_cache_hit: cache_hit,
            tcp_connect_ms,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr, TcpListener};
    use std::sync::{Arc, Barrier};

    #[test]
    fn interleave_alternates_v6_and_v4() {
        let a = vec![
            SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 80),
            SocketAddr::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1).into(), 80),
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 80),
            SocketAddr::new(Ipv4Addr::new(127, 0, 0, 2).into(), 80),
        ];
        let out = interleave_addresses(&a);
        assert_eq!(out.len(), 4);
        assert!(out[0].is_ipv6());
        assert!(out[1].is_ipv4());
        assert!(out[2].is_ipv6());
        assert!(out[3].is_ipv4());
    }

    #[test]
    fn dns_cache_hits_within_ttl_and_expires() {
        let cache = DnsCache::new(Duration::from_millis(80));
        let (a1, hit1) = cache.resolve("localhost", 80).unwrap();
        assert!(!hit1);
        assert!(!a1.is_empty());
        let (a2, hit2) = cache.resolve("localhost", 80).unwrap();
        assert!(hit2);
        assert_eq!(a1, a2);
        assert_eq!(cache.stats(), (1, 1));
        std::thread::sleep(Duration::from_millis(100));
        let (_, hit3) = cache.resolve("localhost", 80).unwrap();
        assert!(!hit3);
        assert_eq!(cache.stats(), (1, 2));
    }

    #[test]
    fn concurrent_dns_misses_coalesce_to_one_lookup() {
        let cache = Arc::new(DnsCache::new(Duration::from_secs(60)));
        let barrier = Arc::new(Barrier::new(12));
        let handles: Vec<_> = (0..12)
            .map(|_| {
                let (c, b) = (cache.clone(), barrier.clone());
                std::thread::spawn(move || {
                    b.wait();
                    c.resolve("localhost", 80).unwrap();
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let (hits, misses) = cache.stats();
        assert_eq!(misses, 1, "expected single-flight lookup, got {misses} misses");
        assert_eq!(hits, 11);
    }

    #[test]
    fn happy_eyeballs_falls_back_past_more_than_six_dead_addresses() {
        let mut addrs = Vec::new();
        for _ in 0..7 {
            let closed = TcpListener::bind("127.0.0.1:0").unwrap();
            let dead_port = closed.local_addr().unwrap().port();
            drop(closed);
            addrs.push(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), dead_port));
        }

        let live = TcpListener::bind("127.0.0.1:0").unwrap();
        let live_addr = live.local_addr().unwrap();
        let _accept = std::thread::spawn(move || {
            let _ = live.accept();
        });
        addrs.push(live_addr);

        let stream = connect_happy_eyeballs(&addrs, Duration::from_secs(2)).unwrap();
        assert_eq!(stream.peer_addr().unwrap(), live_addr);
    }
}

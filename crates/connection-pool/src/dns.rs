//! TTL DNS cache (default 60 s) and Happy Eyeballs (RFC 8305-style)
//! address-family fallback for [`crate::connect_any`].
//!
//! Under a VPN with many concurrent agents, caching successful DNS
//! resolutions prevents 24 agents from issuing 24 simultaneous lookups
//! for the same host, and interleaving IPv6/IPv4 attempts avoids burning
//! the full connect timeout on a slow or unreachable address family.

use std::collections::HashMap;
use std::io;
use std::net::{Shutdown, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Default TTL for cached DNS entries (60 seconds).
pub const DEFAULT_DNS_TTL: Duration = Duration::from_secs(60);

/// Stagger delay before starting the next address-family attempt.
pub const HAPPY_EYEBALLS_DELAY: Duration = Duration::from_millis(250);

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

/// Thread-safe TTL cache for resolved socket addresses.
pub struct DnsCache {
    ttl: Duration,
    entries: Mutex<HashMap<(String, u16), CacheEntry>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl DnsCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Mutex::new(HashMap::new()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Resolve `host:port`, returning `(addrs, cache_hit)`.
    /// Numeric IP literals are parsed directly without hitting DNS.
    pub fn resolve(&self, host: &str, port: u16) -> io::Result<(Vec<SocketAddr>, bool)> {
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            return Ok((vec![SocketAddr::new(ip, port)], true));
        }
        let key = (host.to_ascii_lowercase(), port);
        let now = Instant::now();
        {
            let map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = map.get(&key) {
                if now < entry.expires_at && !entry.addrs.is_empty() {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok((entry.addrs.clone(), true));
                }
            }
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let addrs: Vec<SocketAddr> = (host, port).to_socket_addrs()?.collect();
        if addrs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "no addresses resolved",
            ));
        }
        if !self.ttl.is_zero() {
            let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(
                key,
                CacheEntry {
                    addrs: addrs.clone(),
                    expires_at: Instant::now() + self.ttl,
                },
            );
        }
        Ok((addrs, false))
    }

    pub fn stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }

    pub fn clear(&self) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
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

/// Connect using Happy Eyeballs staggered fallback across interleaved
/// address families. Winning socket is returned; any slower connections
/// that complete later are shut down immediately so no FDs leak.
pub fn connect_happy_eyeballs(addrs: &[SocketAddr], timeout: Duration) -> io::Result<TcpStream> {
    if addrs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "no addresses resolved",
        ));
    }
    let ordered = interleave_addresses(addrs);
    if ordered.len() == 1 {
        return TcpStream::connect_timeout(&ordered[0], timeout);
    }

    let candidates: Vec<SocketAddr> = ordered.into_iter().take(6).collect();
    let deadline = Instant::now() + timeout;

    struct Race {
        winner: Option<TcpStream>,
        last_err: Option<io::Error>,
        finished: usize,
    }

    let state = Arc::new((
        Mutex::new(Race {
            winner: None,
            last_err: None,
            finished: 0,
        }),
        Condvar::new(),
    ));
    let done = Arc::new(AtomicBool::new(false));
    let mut launched = 0usize;

    for (idx, addr) in candidates.iter().copied().enumerate() {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let rem = deadline.saturating_duration_since(now);
        launched += 1;
        let st = state.clone();
        let d = done.clone();
        std::thread::spawn(move || {
            let res = TcpStream::connect_timeout(&addr, rem);
            let (lock, cv) = &*st;
            let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
            g.finished += 1;
            match res {
                Ok(stream) => {
                    if !d.swap(true, Ordering::SeqCst) && g.winner.is_none() {
                        g.winner = Some(stream);
                    } else {
                        let _ = stream.shutdown(Shutdown::Both);
                        drop(stream);
                    }
                }
                Err(e) => {
                    g.last_err = Some(e);
                }
            }
            cv.notify_all();
        });

        let has_more = idx + 1 < candidates.len();
        let wait_until = if has_more {
            (Instant::now() + HAPPY_EYEBALLS_DELAY).min(deadline)
        } else {
            deadline
        };

        let (lock, cv) = &*state;
        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(stream) = g.winner.take() {
                return Ok(stream);
            }
            // If all launched attempts have already failed, start the next
            // candidate immediately instead of sleeping the stagger delay.
            if has_more && g.finished >= launched {
                break;
            }
            let now = Instant::now();
            if now >= wait_until || (!has_more && g.finished >= launched) {
                break;
            }
            let (ng, _) = cv
                .wait_timeout(g, wait_until.saturating_duration_since(now))
                .unwrap_or_else(|e| e.into_inner());
            g = ng;
        }
    }

    // Wait for any remaining in-flight attempts up to the overall deadline.
    let (lock, cv) = &*state;
    let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        if let Some(stream) = g.winner.take() {
            return Ok(stream);
        }
        let now = Instant::now();
        if g.finished >= launched || now >= deadline {
            done.store(true, Ordering::SeqCst);
            return Err(g
                .last_err
                .take()
                .unwrap_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "connect timed out")));
        }
        let (ng, _) = cv
            .wait_timeout(g, deadline.saturating_duration_since(now))
            .unwrap_or_else(|e| e.into_inner());
        g = ng;
    }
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
    fn happy_eyeballs_falls_back_to_working_address() {
        // Bind one real IPv4 listener and one closed port to force fallback.
        let closed = TcpListener::bind("127.0.0.1:0").unwrap();
        let dead_port = closed.local_addr().unwrap().port();
        drop(closed);

        let live = TcpListener::bind("127.0.0.1:0").unwrap();
        let live_addr = live.local_addr().unwrap();
        let _accept = std::thread::spawn(move || {
            let _ = live.accept();
        });

        let addrs = vec![
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), dead_port),
            live_addr,
        ];
        let stream = connect_happy_eyeballs(&addrs, Duration::from_secs(2)).unwrap();
        assert_eq!(stream.peer_addr().unwrap(), live_addr);
    }
}

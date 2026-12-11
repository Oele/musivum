// Ported from LiveKit's protocol, webhook/dial_guard.go at v1.56.1-0.20261208141146-21c02abf2b6c.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. `ErrBlockedAddress` is `Error::BlockedAddress`, with
// the address that the original wraps it with (`errors.Is` is a match on the variant), and
// the errors of `NewDialControl` are `Error::InvalidCidr`. A dial control is a `DialControl`,
// which `retryablehttp.rs` calls for each address it connects to, as Go's dialer calls
// `Control`; it gets no `syscall.RawConn`. Go's `net.IP` and `netip` are `std::net`'s
// addresses, with a prefix written out here (`Prefix`); an IPv4-mapped IPv6 address counts
// as the IPv4 address, as `net.IP`'s methods and `IPNet.Contains` take it. An address is
// parsed as `netip.ParseAddrPort` parses it, a zone after `%` included, and the error texts
// of `netip` are written after Go's, not taken from it.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, LazyLock};

use super::Error;

/// A function that is asked about every address a client connects to, `func(network,
/// address string, c syscall.RawConn) error` upstream. It refuses one with an error.
#[derive(Clone)]
pub struct DialControl(Arc<DialControlFn>);

type DialControlFn = dyn Fn(&str, &str) -> Result<(), Error> + Send + Sync;

impl DialControl {
    pub fn new(f: impl Fn(&str, &str) -> Result<(), Error> + Send + Sync + 'static) -> Self {
        DialControl(Arc::new(f))
    }

    pub fn call(&self, network: &str, address: &str) -> Result<(), Error> {
        (self.0)(network, address)
    }
}

// Two are the same if they are the same function, as Go compares nothing else of a func.
impl PartialEq for DialControl {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for DialControl {}

impl fmt::Debug for DialControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DialControl")
    }
}

// Marks a destination that the SSRF guard rejects. It threads through the transport's url.Error.
// Callers can then classify it as permanent.
// (`ErrBlockedAddress`: `Error::BlockedAddress`.)

static BLOCKED_NETS: LazyLock<Vec<Prefix>> = LazyLock::new(|| {
    let cidrs = [
        "100.64.0.0/10",   // RFC 6598 CGNAT (carrier-grade NAT)
        "0.0.0.0/8",       // "this network" (RFC 1122)
        "240.0.0.0/4",     // reserved for future use (RFC 1112)
        "198.18.0.0/15",   // benchmarking (RFC 2544)
        "192.0.0.0/24",    // IETF protocol assignments (RFC 6890)
        "192.88.99.0/24",  // 6to4 relay anycast (RFC 3068, deprecated)
        "192.0.2.0/24",    // TEST-NET-1 documentation (RFC 5737)
        "198.51.100.0/24", // TEST-NET-2 documentation (RFC 5737)
        "203.0.113.0/24",  // TEST-NET-3 documentation (RFC 5737)
        "64:ff9b::/96",    // NAT64 well-known prefix (RFC 6052)
        "64:ff9b:1::/48",  // NAT64 local-use prefix (RFC 8215)
        "::/96",           // IPv4-compatible IPv6 (RFC 4291, deprecated; embeds a v4 address)
        "2002::/16",       // 6to4 (RFC 3056; embeds a v4 address)
        "2001::/23", // IETF protocol assignments (RFC 2928), includes Teredo 2001::/32 (RFC 4380; embeds a v4 address)
        "fec0::/10", // IPv6 site-local (deprecated, RFC 3879)
        "100::/64",  // discard-only (RFC 6666)
        "2001:db8::/32", // IPv6 documentation (RFC 3849)
        "3fff::/20", // IPv6 documentation (RFC 9637)
        "5f00::/16", // SRv6 SIDs (RFC 9602)
    ];
    cidrs
        .iter()
        .map(|c| parse_prefix(c).expect("the blocked ranges are prefixes"))
        .collect()
});

// CheckWebhookHost rejects a URL host that is localhost or a blocked IP
// literal, so the mistake surfaces when the webhook is saved. Hostnames are
// only resolved, and checked, when a delivery dials them.
pub fn check_webhook_host(host: &str) -> Result<(), Error> {
    let lower = host.to_lowercase();
    let host = lower.strip_suffix('.').unwrap_or(&lower);
    if host == "localhost" || host.ends_with(".localhost") {
        return Err(Error::BlockedAddress(None));
    }
    if let Some(ip) = parse_ip(host)
        && is_blocked_ip(ip)
    {
        return Err(Error::BlockedAddress(None));
    }
    Ok(())
}

pub fn block_internal(_network: &str, address: &str) -> Result<(), Error> {
    check_dial_address(address, true, &[], &[])
}

// Refuses addresses in blocked, and private ones when blockPrivate is set,
// unless they are also in allowed.
pub fn new_dial_control(
    block_private: bool,
    blocked: &[String],
    allowed: &[String],
) -> Result<DialControl, Error> {
    let blocked_prefixes = parse_cidrs("blocked_cidrs", blocked)?;
    let allowed_prefixes = parse_cidrs("allowed_cidrs", allowed)?;
    Ok(DialControl::new(move |_network, address| {
        check_dial_address(address, block_private, &blocked_prefixes, &allowed_prefixes)
    }))
}

fn check_dial_address(
    address: &str,
    block_private: bool,
    blocked: &[Prefix],
    allowed: &[Prefix],
) -> Result<(), Error> {
    let (ap, zone) = parse_addr_port(address)?;
    let addr = unmap(ap);
    if prefixes_contain(allowed, Some(addr)) {
        return Ok(());
    }
    // an allowed entry is an exception, so only refusal widens to the embedded IPv4 address
    if !zone.is_empty()
        || (block_private && is_blocked_ip(addr))
        || prefixes_contain(blocked, Some(addr))
        || prefixes_contain(blocked, embedded_ipv4(addr))
    {
        let shown = if zone.is_empty() {
            ap.to_string()
        } else {
            format!("{ap}%{zone}")
        };
        return Err(Error::BlockedAddress(Some(shown)));
    }
    Ok(())
}

fn parse_cidrs(key: &'static str, cidrs: &[String]) -> Result<Vec<Prefix>, Error> {
    let mut prefixes = Vec::with_capacity(cidrs.len());
    for c in cidrs {
        let mut p = parse_prefix(c).map_err(|err| Error::InvalidCidr(key, c.clone(), err))?;
        // a dialed address is unmapped before matching, so a mapped prefix must be too
        if let IpAddr::V6(v6) = p.addr
            && let Some(v4) = v6.to_ipv4_mapped()
        {
            if p.bits < 96 {
                return Err(Error::InvalidCidr(
                    key,
                    c.clone(),
                    "an IPv4-mapped prefix needs at least 96 bits".to_string(),
                ));
            }
            p = Prefix {
                addr: IpAddr::V4(v4),
                bits: p.bits - 96,
            };
        }
        prefixes.push(p);
    }
    Ok(prefixes)
}

fn prefixes_contain(prefixes: &[Prefix], addr: Option<IpAddr>) -> bool {
    match addr {
        Some(addr) => prefixes.iter().any(|p| p.contains(addr)),
        None => false,
    }
}

const NAT64_PREFIX: Prefix = Prefix {
    addr: IpAddr::V6(Ipv6Addr::new(0x64, 0xff9b, 0, 0, 0, 0, 0, 0)),
    bits: 96,
};
const V4_COMPAT_PREFIX: Prefix = Prefix {
    addr: IpAddr::V6(Ipv6Addr::UNSPECIFIED),
    bits: 96,
};
const SIX_TO_FOUR: Prefix = Prefix {
    addr: IpAddr::V6(Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0)),
    bits: 16,
};

// Returns the IPv4 address a NAT64, v4-compatible or 6to4 address carries, or
// the zero Addr, which no prefix contains.
fn embedded_ipv4(addr: IpAddr) -> Option<IpAddr> {
    let IpAddr::V6(v6) = addr else {
        return None;
    };
    let b = v6.octets();
    if NAT64_PREFIX.contains(addr) || V4_COMPAT_PREFIX.contains(addr) {
        Some(IpAddr::V4(Ipv4Addr::new(b[12], b[13], b[14], b[15])))
    } else if SIX_TO_FOUR.contains(addr) {
        Some(IpAddr::V4(Ipv4Addr::new(b[2], b[3], b[4], b[5])))
    } else {
        None
    }
}

// Reports whether IP falls in a range the service must never dial:
// loopback, RFC1918 private and IPv6 ULA (fc00::/7), link-local unicast
// (including the 169.254.169.254 cloud-metadata IP and fe80::/10), link-local
// multicast, the unspecified address, any multicast, and the blockedNets ranges.
pub(super) fn is_blocked_ip(ip: IpAddr) -> bool {
    let ip = unmap(ip);
    let listed = match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || (o[0] == 224 && o[1] == 0 && o[2] == 0)
                || v4.is_unspecified()
                || v4.is_multicast()
        }
        IpAddr::V6(v6) => {
            let s = v6.segments();
            v6.is_loopback()
                || (s[0] & 0xfe00) == 0xfc00
                || (s[0] & 0xffc0) == 0xfe80
                || (s[0] & 0xff0f) == 0xff02
                || v6.is_unspecified()
                || v6.is_multicast()
        }
    };
    listed || BLOCKED_NETS.iter().any(|n| n.contains(ip))
}

// An IPv4-mapped IPv6 address as the IPv4 address (`netip.Addr.Unmap`, and what `net.IP`'s
// methods do with one).
fn unmap(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => ip,
        },
        IpAddr::V4(_) => ip,
    }
}

// Go's `net.ParseIP`: an IPv4 or IPv6 address without a zone.
fn parse_ip(s: &str) -> Option<IpAddr> {
    s.parse().ok()
}

/// `netip.Prefix`: an address and how many of its leading bits count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Prefix {
    addr: IpAddr,
    bits: u8,
}

impl Prefix {
    // Contains of the original: an address of the other family is not in it.
    fn contains(&self, ip: IpAddr) -> bool {
        match (self.addr, ip) {
            (IpAddr::V4(p), IpAddr::V4(a)) => {
                let mask = u32::MAX.checked_shl(32 - self.bits as u32).unwrap_or(0);
                (u32::from(p) & mask) == (u32::from(a) & mask)
            }
            (IpAddr::V6(p), IpAddr::V6(a)) => {
                let mask = u128::MAX.checked_shl(128 - self.bits as u32).unwrap_or(0);
                (u128::from(p) & mask) == (u128::from(a) & mask)
            }
            _ => false,
        }
    }
}

// `netip.ParsePrefix`.
fn parse_prefix(s: &str) -> Result<Prefix, String> {
    let fail = |why: &str| format!("netip.ParsePrefix({s:?}): {why}");
    let Some((addr, bits)) = s.rsplit_once('/') else {
        return Err(fail("no '/'"));
    };
    if addr.contains('%') {
        return Err(fail("IPv6 zones cannot be present in a prefix"));
    }
    let addr: IpAddr = addr
        .parse()
        .map_err(|_| fail(&format!("ParseAddr({addr:?}): unable to parse IP")))?;
    if bits.is_empty()
        || !bits.bytes().all(|b| b.is_ascii_digit())
        || (bits.len() > 1 && bits.starts_with('0'))
    {
        return Err(fail(&format!("bad bits after slash: {bits:?}")));
    }
    let max = if addr.is_ipv4() { 32 } else { 128 };
    match bits.parse::<u8>() {
        Ok(bits) if bits <= max => Ok(Prefix { addr, bits }),
        _ => Err(fail("prefix length out of range")),
    }
}

// `netip.ParseAddrPort`: the address and its zone, which is empty where there is none.
fn parse_addr_port(s: &str) -> Result<(IpAddr, &str), Error> {
    let fail = |why: &str| Error::Http(format!("invalid ip:port {s:?}: {why}"));
    let (host, port, v6) = if let Some(rest) = s.strip_prefix('[') {
        let Some((host, port)) = rest.split_once("]:") else {
            return Err(fail("not an ip:port"));
        };
        (host, port, true)
    } else {
        let Some((host, port)) = s.rsplit_once(':') else {
            return Err(fail("not an ip:port"));
        };
        (host, port, false)
    };
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) || port.parse::<u16>().is_err()
    {
        return Err(fail(&format!("invalid port {port:?}")));
    }
    let (ip, zone) = match host.split_once('%') {
        Some((ip, zone)) if !zone.is_empty() => (ip, zone),
        Some(_) => return Err(fail("zone must be a non-empty string")),
        None => (host, ""),
    };
    let addr: IpAddr = ip
        .parse()
        .map_err(|_| fail(&format!("ParseAddr({ip:?}): unable to parse IP")))?;
    if v6 != addr.is_ipv6() {
        return Err(fail(if v6 {
            "square brackets can only be used with IPv6 addresses"
        } else {
            "IPv6 addresses must be surrounded by square brackets"
        }));
    }
    Ok((addr, zone))
}

#[cfg(test)]
#[path = "dial_guard_test.rs"]
mod dial_guard_test;

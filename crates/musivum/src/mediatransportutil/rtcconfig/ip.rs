// Ported from LiveKit's mediatransportutil, pkg/rtcconfig/ip.go at
// v0.0.0-20261116220501-6af81419a977.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the functions block, as in the original, on sockets
// of the standard library, and the goroutines are threads; `context.Context` is `Context`
// here, which has what the package uses of one (a deadline and a cancellation), and a wait
// for a context, a channel or a timer looks at them every 10 ms; a local address is an
// `Option<SocketAddr>`, so the original's "not UDP address" cannot arise; an
// `ExternalIPOption` is an `Arc` of a closure, and the options are a slice; the interfaces
// of the system (Go's `net.Interfaces` and `Addrs`) come from `interfaces`, on `getifaddrs`
// of the crate `nix`, and `get_local_ip_addresses` hands them to `local_ip_addresses_from`,
// which has the original's loop, so that it can be given a made-up list; pion's STUN
// messages are those of `rtc`'s STUN crate. In `find_external_ip` the closures `addErr`,
// `query` and `probe` are methods of `FindState`, which holds what they capture; the read is
// ended by a flag it looks at between waits where the original closes the socket or sets a
// read deadline, and the socket is in an `RwLock` so that the return can close it (Go's
// `defer conn.Close()`) while threads still hold the state; the socket of `ListenUDP("udp", nil)` is the system's for `[::]`, which
// takes IPv4 as well unless the system is set to `bindv6only` (Go clears that option
// itself); a STUN server is resolved by the standard library (`to_socket_addrs`, which
// takes the port as a number only and cannot be cancelled: a lookup that ends after its
// context is that context's error); `errors.Join` of one error is that error, of more
// `Error::Joined`; errors of the system have Rust's texts.

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use parking_lot::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;

use crate::go::sync::WaitGroup;
use crate::go::time::Duration;
use crate::protocol::logger;
use crate::webrtc::stun;
use crate::webrtc::stun::message::{BINDING_REQUEST, Getter, Message, TransactionId};
use crate::webrtc::stun::xoraddr::XorMappedAddress;
use crate::{infow, warnw};

use super::config::parse_ip;
use super::{DEFAULT_STUN_SERVERS, Error, InterfaceFilter, IpFilter, RtcConfig};

const STUN_PING_TIMEOUT: Duration = Duration::from_secs(5);
const VALIDATION_TIMEOUT: Duration = Duration::from_secs(5);
const EXTERNAL_IP_RETRIES: i64 = 3;
const EXTERNAL_IP_RETRY_INTERVAL: Duration = Duration::from_millis(500);

/// How often a wait looks at its context.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

// externalIPOptions tunes how long one external IP lookup waits. A zero field
// keeps its package default (stunPingTimeout, validationTimeout).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExternalIpOptions {
    stun_ping_timeout: Duration,
    validation_timeout: Duration,
}

// ExternalIPOption overrides a default used by GetExternalIP and GetExternalIPv4.
pub type ExternalIpOption = Arc<dyn Fn(&mut ExternalIpOptions) + Send + Sync>;

// WithStunPingTimeout sets how long one STUN binding request waits for a reply.
// A value of zero or less keeps the default.
pub fn with_stun_ping_timeout(d: Duration) -> ExternalIpOption {
    Arc::new(move |o: &mut ExternalIpOptions| {
        if d > Duration::ZERO {
            o.stun_ping_timeout = d;
        }
    })
}

// WithValidationTimeout sets how long external-IP validation waits for the probe
// packet to return. It has no effect when validation is skipped. A value of zero
// or less keeps the default.
pub fn with_validation_timeout(d: Duration) -> ExternalIpOption {
    Arc::new(move |o: &mut ExternalIpOptions| {
        if d > Duration::ZERO {
            o.validation_timeout = d;
        }
    })
}

pub(super) fn resolve_external_ip_options(opts: &[ExternalIpOption]) -> ExternalIpOptions {
    let mut o = ExternalIpOptions {
        stun_ping_timeout: STUN_PING_TIMEOUT,
        validation_timeout: VALIDATION_TIMEOUT,
    };
    for opt in opts {
        opt(&mut o);
    }
    o
}

impl ExternalIpOptions {
    // lookupTimeout is how long one external IP lookup can take. A late STUN answer
    // still gets a full validation window.
    pub(super) fn lookup_timeout(&self, validate: bool) -> Duration {
        if validate {
            return self.stun_ping_timeout + self.validation_timeout;
        }
        self.stun_ping_timeout
    }
}

/// Go's `context.Context`, as far as this package uses one.
#[derive(Clone, Debug, Default)]
pub struct Context {
    deadline: Option<Instant>,
    cancel: CancellationToken,
}

impl Context {
    /// `context.Background()`.
    pub fn background() -> Context {
        Context::default()
    }

    /// `context.WithTimeout(ctx, d)`.
    pub fn with_timeout(&self, d: Duration) -> Context {
        let deadline = Instant::now() + d.to_std();
        Context {
            deadline: Some(
                self.deadline
                    .map_or(deadline, |parent| parent.min(deadline)),
            ),
            cancel: self.cancel.clone(),
        }
    }

    /// `context.WithCancel(ctx)`: the context, and what cancels it.
    pub fn with_cancel(&self) -> (Context, CancellationToken) {
        let cancel = self.cancel.child_token();
        (
            Context {
                deadline: self.deadline,
                cancel: cancel.clone(),
            },
            cancel,
        )
    }

    /// `ctx.Err()`.
    pub fn err(&self) -> Option<Error> {
        if self.cancel.is_cancelled() {
            Some(Error::Canceled)
        } else if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            Some(Error::DeadlineExceeded)
        } else {
            None
        }
    }

    /// Go's `select` on `<-ctx.Done()`, `<-done` and `<-time.After(d)`: true when the
    /// context or `done` ended first.
    fn wait(&self, done: Option<&CancellationToken>, d: Duration) -> bool {
        let until = Instant::now() + d.to_std();
        loop {
            if self.err().is_some() || done.is_some_and(CancellationToken::is_cancelled) {
                return true;
            }
            let now = Instant::now();
            if now >= until {
                return false;
            }
            std::thread::sleep((until - now).min(POLL_INTERVAL.to_std()));
        }
    }

    /// `<-ctx.Done()`.
    fn done(&self) {
        while self.err().is_none() {
            std::thread::sleep(POLL_INTERVAL.to_std());
        }
    }
}

/// The networks the original listens on for a STUN request: Go's "udp" and "udp4".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Network {
    Udp,
    Udp4,
}

/// The networks a STUN server is resolved on: Go's "ip", "ip4" and "ip6".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IpNetwork {
    Ip,
    Ip4,
    Ip6,
}

/// Go's `net.Interface` with its `Addrs()`, as far as this package looks at one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Interface {
    pub(super) name: String,
    /// `net.FlagUp`.
    pub(super) up: bool,
    /// `net.FlagLoopback`.
    pub(super) loopback: bool,
    pub(super) addrs: Vec<IpAddr>,
}

/// Go's `net.Interfaces()`: the interfaces of the system in its order, each with its
/// addresses.
#[cfg(unix)]
pub(super) fn interfaces() -> io::Result<Vec<Interface>> {
    use nix::net::if_::InterfaceFlags;

    let mut ifaces: Vec<Interface> = Vec::new();
    for ifa in nix::ifaddrs::getifaddrs()? {
        // An address with a label of its own ("eth0:1") is its interface's.
        let name = ifa.interface_name.split(':').next().unwrap_or_default();
        let at = match ifaces.iter().position(|iface| iface.name == name) {
            Some(at) => at,
            None => {
                ifaces.push(Interface {
                    name: name.to_string(),
                    up: ifa.flags.contains(InterfaceFlags::IFF_UP),
                    loopback: ifa.flags.contains(InterfaceFlags::IFF_LOOPBACK),
                    addrs: Vec::new(),
                });
                ifaces.len() - 1
            }
        };
        let Some(address) = ifa.address else {
            continue;
        };
        if let Some(sin) = address.as_sockaddr_in() {
            ifaces[at].addrs.push(IpAddr::V4(sin.ip()));
        } else if let Some(sin6) = address.as_sockaddr_in6() {
            ifaces[at].addrs.push(IpAddr::V6(sin6.ip()));
        }
    }
    Ok(ifaces)
}

#[cfg(not(unix))]
pub(super) fn interfaces() -> io::Result<Vec<Interface>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "the interfaces of this system cannot be listed",
    ))
}

/// Go's `ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast()`.
pub(super) fn is_link_local(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_link_local() || ip.octets()[..3] == [224, 0, 0],
        IpAddr::V6(ip) => {
            let first = ip.segments()[0];
            first & 0xffc0 == 0xfe80 || first & 0xff0f == 0xff02
        }
    }
}

impl RtcConfig {
    pub(super) fn determine_ip(&self) -> Result<String, Error> {
        if self.use_external_ip {
            let mut stun_servers = self.stun_servers.clone();
            if stun_servers.is_empty() {
                stun_servers = DEFAULT_STUN_SERVERS.map(str::to_string).to_vec();
            }
            // When an IPv4 is required, dial STUN over udp4 so a not-yet-attached IPv4
            // surfaces as an error (and is retried) instead of the request silently
            // resolving the node's IPv6.
            let get_ip = if self.require_ipv4 {
                get_external_ipv4
            } else {
                get_external_ip
            };
            // Retry: a fresh node may not yet have network egress to the STUN servers
            // for the first lookups. The try count, the wait between tries, and the
            // per-lookup timeouts are configurable so a deployment can widen the
            // boot-time budget without a code change; zero keeps the defaults.
            let mut tries = self.external_ip_retries;
            if tries <= 0 {
                tries = EXTERNAL_IP_RETRIES;
            }
            let mut interval = self.external_ip_retry_interval;
            if interval <= Duration::ZERO {
                interval = EXTERNAL_IP_RETRY_INTERVAL;
            }
            let opts = [
                with_stun_ping_timeout(self.external_ip_stun_timeout),
                with_validation_timeout(self.external_ip_validation_timeout),
            ];
            // Go's nil before the first try; there is always one.
            let mut err = Error::StunServersRequired;
            for _ in 0..tries {
                match get_ip(&Context::background(), &stun_servers, None, &opts) {
                    Ok(ip) => return Ok(ip),
                    Err(e) => {
                        err = e;
                        std::thread::sleep(interval.to_std());
                    }
                }
            }
            warnw!(logger::get_logger(), "could not resolve external IP", err);
            return Err(Error::CouldNotResolveExternalIp(Box::new(err)));
        }

        // use local ip instead
        let addresses = get_local_ip_addresses(false, true, None, None);
        // prefer IPv4 address if available
        for addr in addresses.iter().flatten() {
            if parse_ip(addr).is_some_and(|ip| ip.is_ipv4()) {
                return Ok(addr.clone());
            }
        }
        if self.require_ipv4 {
            return Err(Error::NoIpv4AddressAvailable);
        }
        addresses?.into_iter().next().ok_or(Error::NoLocalIpAddress)
    }
}

pub fn get_local_ip_addresses(
    include_loopback: bool,
    include_v6: bool,
    if_filter: Option<&InterfaceFilter>,
    ip_filter: Option<&IpFilter>,
) -> Result<Vec<String>, Error> {
    let ifaces = interfaces()?;
    local_ip_addresses_from(&ifaces, include_loopback, include_v6, if_filter, ip_filter)
}

pub(super) fn local_ip_addresses_from(
    ifaces: &[Interface],
    include_loopback: bool,
    include_v6: bool,
    if_filter: Option<&InterfaceFilter>,
    ip_filter: Option<&IpFilter>,
) -> Result<Vec<String>, Error> {
    let mut loop_backs = Vec::new();
    let mut addresses = Vec::new();
    for iface in ifaces {
        if if_filter.is_some_and(|if_filter| !if_filter(&iface.name)) {
            continue;
        }

        for ip in iface.addrs.iter().copied() {
            if !include_v6 && !ip.is_ipv4() {
                continue;
            }
            if is_link_local(ip) {
                continue;
            }
            if ip_filter.is_some_and(|ip_filter| !ip_filter(ip)) {
                continue;
            }
            if ip.is_loopback() {
                loop_backs.push(ip.to_string());
            } else {
                addresses.push(ip.to_string());
            }
        }
    }

    if include_loopback {
        addresses.extend(loop_backs.iter().cloned());
    }

    if !addresses.is_empty() {
        return Ok(addresses);
    }
    if !loop_backs.is_empty() {
        return Ok(loop_backs);
    }
    Err(Error::NoLocalIpAddress)
}

struct StunRequest {
    server: String,
    done: CancellationToken,
}

/// What the closures of `find_external_ip` capture, and their bodies.
struct FindState {
    // `None` once `find_external_ip` has returned (`defer conn.Close()`)
    conn: RwLock<Option<UdpSocket>>,
    port: u16,
    local_addr: Option<SocketAddr>,
    o: ExternalIpOptions,
    ctx1: Context,
    stun_ctx: Context,
    mu: Mutex<FindStateInner>,
    wg: WaitGroup,
    /// Set once every lookup and request has ended: the read deadline of the original.
    ended: AtomicBool,
}

/// What `mu` guards.
#[derive(Default)]
struct FindStateInner {
    errs: Vec<Error>,
    pending: HashMap<TransactionId, StunRequest>,
}

impl FindState {
    fn add_err(&self, err: Error) {
        self.mu.lock().errs.push(err);
    }

    // query sends a request and sends it again with a doubling interval, like RFC 5389,
    // until it is answered or the context ends
    fn query(&self, server: &str, addr: SocketAddr) {
        let _done = self.wg.defer_done();
        let mut msg = Message::new();
        if let Err(err) = msg.build(&[Box::new(TransactionId::new()), Box::new(BINDING_REQUEST)]) {
            self.add_err(stun_error(err));
            return;
        }
        let done = CancellationToken::new();
        self.mu.lock().pending.insert(
            msg.transaction_id,
            StunRequest {
                server: server.to_string(),
                done: done.clone(),
            },
        );
        // runs before wg.Done, so a pending entry means this query still holds a count
        let _delete = DeletePending(self, msg.transaction_id);

        let mut rto = Duration::from_millis(500);
        loop {
            let written = match self.conn.read().as_ref() {
                Some(conn) => write_to_udp(conn, &msg.raw, addr),
                None => Err(io::ErrorKind::NotConnected.into()),
            };
            if let Err(err) = written {
                self.add_err(Error::Wrapped(server.to_string(), Box::new(err.into())));
                return;
            }
            if self.stun_ctx.wait(Some(&done), rto) {
                return;
            }
            rto = rto * 2;
        }
    }

    // probe sends the validation packet to ip and waits for the read below to see it
    // come back, which ends the call
    fn probe(&self, ip: &str) {
        let _done = self.wg.defer_done();
        let pctx = self.ctx1.with_timeout(self.o.validation_timeout);

        let err = match send_probe(ip, self.port) {
            Ok(()) => {
                pctx.done();
                if !matches!(pctx.err(), Some(Error::DeadlineExceeded)) {
                    // validated or cancelled
                    return;
                }
                Error::DeadlineExceeded
            }
            Err(err) => err,
        };
        warnw!(logger::get_logger(), "could not validate external IP", err, "ip" => ip, "from" => self.local_addr);
        self.add_err(Error::Wrapped(ip.to_string(), Box::new(err)));
    }
}

/// `defer conn.Close()`.
struct CloseConn<'a>(&'a FindState);

impl Drop for CloseConn<'_> {
    fn drop(&mut self) {
        self.0.conn.write().take();
    }
}

/// `defer func() { mu.Lock(); delete(pending, msg.TransactionID); mu.Unlock() }()`.
struct DeletePending<'a>(&'a FindState, TransactionId);

impl Drop for DeletePending<'_> {
    fn drop(&mut self) {
        self.0.mu.lock().pending.remove(&self.1);
    }
}

fn stun_error(err: stun::Error) -> Error {
    Error::Stun(err.to_string())
}

/// Go's `net.ListenUDP(network, laddr)`: bound to the local address, or without one to any
/// address of the network's family.
fn listen_udp(network: Network, laddr: Option<SocketAddr>) -> io::Result<UdpSocket> {
    match (laddr, network) {
        (Some(laddr), _) => UdpSocket::bind(laddr),
        (None, Network::Udp4) => UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)),
        // Go's "udp" without an address: both families where the system has IPv6.
        (None, Network::Udp) => UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0))
            .or_else(|_| UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))),
    }
}

/// Go's `conn.WriteToUDP`, which gives an IPv4 address to a socket of both families in its
/// IPv6 form.
fn write_to_udp(conn: &UdpSocket, b: &[u8], addr: SocketAddr) -> io::Result<usize> {
    let addr = match (conn.local_addr()?, addr) {
        (SocketAddr::V6(_), SocketAddr::V4(v4)) => {
            SocketAddr::new(v4.ip().to_ipv6_mapped().into(), v4.port())
        }
        _ => addr,
    };
    conn.send_to(b, addr)
}

/// Go's `errors.Join`, of at least one error.
fn join(mut errs: Vec<Error>) -> Error {
    if errs.len() == 1 {
        return errs.remove(0);
    }
    Error::Joined(errs)
}

// findExternalIP sends a binding request to every STUN server from one socket bound
// to localAddr, so the configured port is the one that is tested. Each server is
// resolved and queried on its own, so a slow lookup or a down server does not hold
// up the others. It returns the first mapped address. Without a local address both
// families are queried and an IPv4 answer is preferred.
//
// With validate and a local address, each distinct mapped address is probed by
// sending a packet to it that must come back to the socket, and the first address
// whose probe returns wins. Servers can map the socket to different addresses, for
// example on a multi-homed node, and only some of them may reach back.
fn find_external_ip(
    ctx: &Context,
    stun_servers: &[String],
    local_addr: Option<SocketAddr>,
    validate: bool,
    network: Network,
    opts: &[ExternalIpOption],
) -> Result<String, Error> {
    let o = resolve_external_ip_options(opts);
    let laddr = local_addr;
    let validate = validate && laddr.is_some();

    let (ctx1, cancel1) = ctx.with_timeout(o.lookup_timeout(validate)).with_cancel();
    let _cancel1 = cancel1.drop_guard();
    let stun_ctx = ctx1.with_timeout(o.stun_ping_timeout);
    // "udp", "udp4", "udp6" -> "ip", "ip4", "ip6", narrowed to the local address family
    let mut ip_network = match network {
        Network::Udp => IpNetwork::Ip,
        Network::Udp4 => IpNetwork::Ip4,
    };
    if ip_network == IpNetwork::Ip
        && let Some(laddr) = laddr
    {
        if laddr.ip().to_canonical().is_ipv4() {
            ip_network = IpNetwork::Ip4;
        } else {
            ip_network = IpNetwork::Ip6;
        }
    }

    let conn = listen_udp(network, laddr)?;
    conn.set_read_timeout(Some(POLL_INTERVAL.to_std()))?;
    let port = conn.local_addr()?.port();
    // unblocks the read on timeout or cancellation: the read below looks at ctx1 between
    // its waits

    let state = Arc::new(FindState {
        conn: RwLock::new(Some(conn)),
        port,
        local_addr,
        o,
        ctx1: ctx1.clone(),
        stun_ctx,
        mu: Mutex::new(FindStateInner::default()),
        wg: WaitGroup::new(),
        ended: AtomicBool::new(false),
    });
    let _close = CloseConn(&state);

    for ss in stun_servers {
        state.wg.add(1);
        let state = state.clone();
        let ss = ss.clone();
        std::thread::spawn(move || {
            let _done = state.wg.defer_done();
            let addrs = match resolve_stun_server(&state.stun_ctx, &ss, ip_network) {
                Ok(addrs) => addrs,
                Err(err) => {
                    state.add_err(err);
                    return;
                }
            };
            for addr in addrs {
                state.wg.add(1);
                let state = state.clone();
                let ss = ss.clone();
                std::thread::spawn(move || state.query(&ss, addr));
            }
        });
    }
    // wakes the read below once every lookup and request has ended
    {
        let state = state.clone();
        std::thread::spawn(move || {
            state.wg.wait();
            state.ended.store(true, Ordering::SeqCst);
        });
    }

    let prefer_ipv4 = ip_network == IpNetwork::Ip;
    let mut fallback_ip = String::new();
    let mut probed: HashSet<String> = HashSet::new();
    let mut buf = [0u8; 1500];
    loop {
        // What the original's read fails with: the socket closed when ctx1 ended, the read
        // deadline, or an error of the socket.
        let read = if ctx1.err().is_some() || state.ended.load(Ordering::SeqCst) {
            Err(None)
        } else {
            let received = match state.conn.read().as_ref() {
                Some(conn) => conn.recv_from(&mut buf),
                None => Err(io::ErrorKind::NotConnected.into()),
            };
            match received {
                Ok((n, _)) => Ok(n),
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(err) => Err(Some(err)),
            }
        };
        let n = match read {
            Ok(n) => n,
            Err(err) => {
                if !fallback_ip.is_empty() {
                    return Ok(fallback_ip);
                }
                let mut inner = state.mu.lock();
                if let Some(ctx_err) = ctx1.err() {
                    inner.errs.push(ctx_err);
                } else if let Some(err) = err {
                    inner.errs.push(err.into());
                } else if inner.errs.is_empty() {
                    inner.errs.push(Error::NoStunServerAnswered);
                }
                return Err(join(std::mem::take(&mut inner.errs)));
            }
        };

        if let Some(ip) = parse_probe(&buf[..n]) {
            if probed.contains(&ip) {
                return Ok(ip);
            }
            continue;
        }

        let mut msg = Message::new();
        if msg.unmarshal_binary(&buf[..n]).is_err() {
            continue;
        }
        let mut xor_addr = XorMappedAddress::default();
        let err = xor_addr.get_from(&msg).err();
        let ip_addr = xor_addr.ip.to_canonical().to_string();

        let (r, start_probe) = {
            let mut inner = state.mu.lock();
            let r = inner.pending.remove(&msg.transaction_id);
            // A query deletes its entry under mu before it calls wg.Done. So while the entry is
            // found here, that query has not called wg.Done, the count is above zero and Wait
            // has not returned. The probe is counted before mu is released.
            let start_probe =
                r.is_some() && err.is_none() && validate && !probed.contains(&ip_addr);
            if start_probe {
                probed.insert(ip_addr.clone());
                state.wg.add(1);
            }
            (r, start_probe)
        };
        let Some(r) = r else {
            continue;
        };
        r.done.cancel();
        if start_probe {
            let state = state.clone();
            let ip_addr = ip_addr.clone();
            std::thread::spawn(move || state.probe(&ip_addr));
        }
        if let Some(err) = err {
            state.add_err(Error::Wrapped(r.server, Box::new(stun_error(err))));
            continue;
        }
        infow!(
            logger::get_logger(),
            "found external IP via STUN",
            "localAddr" => local_addr,
            "stunServer" => r.server,
            "externalIP" => ip_addr,
        );
        if validate {
            continue;
        }
        if prefer_ipv4 && !xor_addr.ip.to_canonical().is_ipv4() {
            if fallback_ip.is_empty() {
                fallback_ip = ip_addr;
            }
            continue;
        }
        return Ok(ip_addr);
    }
}

// resolveSTUNServer returns the first address of each family that the server has.
fn resolve_stun_server(
    ctx: &Context,
    server: &str,
    ip_network: IpNetwork,
) -> Result<Vec<SocketAddr>, Error> {
    let resolved = server.to_socket_addrs();
    if let Some(err) = ctx.err() {
        return Err(err);
    }
    let ips: Vec<SocketAddr> = resolved?
        .map(|ip| SocketAddr::new(ip.ip().to_canonical(), ip.port()))
        .filter(|ip| match ip_network {
            IpNetwork::Ip => true,
            IpNetwork::Ip4 => ip.is_ipv4(),
            IpNetwork::Ip6 => ip.is_ipv6(),
        })
        .collect();
    if ips.is_empty() {
        return Err(Error::NoSuitableAddress);
    }
    let mut addrs = Vec::new();
    for is4 in [true, false] {
        if let Some(ip) = ips.iter().find(|ip| ip.is_ipv4() == is4) {
            addrs.push(*ip);
        }
    }
    Ok(addrs)
}

// GetExternalIP return external IP for localAddr from stun server. If localAddr is nil, a local address is chosen automatically,
// else the address will be used to validate the external IP is accessible from the outside.
pub fn get_external_ip(
    ctx: &Context,
    stun_servers: &[String],
    local_addr: Option<SocketAddr>,
    opts: &[ExternalIpOption],
) -> Result<String, Error> {
    get_external_ip_on(ctx, stun_servers, local_addr, true, Network::Udp, opts)
}

// GetExternalIPv4 is like GetExternalIP but forces the STUN request over IPv4, so
// it returns an IPv4 reflexive address (or an error if no IPv4 route exists).
pub fn get_external_ipv4(
    ctx: &Context,
    stun_servers: &[String],
    local_addr: Option<SocketAddr>,
    opts: &[ExternalIpOption],
) -> Result<String, Error> {
    get_external_ip_on(ctx, stun_servers, local_addr, true, Network::Udp4, opts)
}

// getExternalIP of the original, which Go tells from GetExternalIP by its first letter.
pub(super) fn get_external_ip_on(
    ctx: &Context,
    stun_servers: &[String],
    local_addr: Option<SocketAddr>,
    validate: bool,
    network: Network,
    opts: &[ExternalIpOption],
) -> Result<String, Error> {
    if stun_servers.is_empty() {
        return Err(Error::StunServersRequired);
    }

    find_external_ip(ctx, stun_servers, local_addr, validate, network, opts)
}

// probeMagic starts the validation packet, which then names the external IP it was sent to.
const PROBE_MAGIC: &str = "9#B8D2Nvg2xg5P$ZRwJ+f)*^Nne6*W3WamGY";

// sendProbe sends the validation packet to the external IP from a separate socket, so it
// reaches the bound socket only if the external IP routes back to it.
fn send_probe(node_ip: &str, port: u16) -> Result<(), Error> {
    let to = parse_ip(node_ip).ok_or_else(|| Error::InvalidIp(node_ip.to_string()))?;
    let local: IpAddr = if to.is_ipv4() {
        Ipv4Addr::UNSPECIFIED.into()
    } else {
        Ipv6Addr::UNSPECIFIED.into()
    };
    let cli = UdpSocket::bind(SocketAddr::new(local, 0))?;
    cli.connect(SocketAddr::new(to, port))?;

    cli.send(format!("{PROBE_MAGIC}{node_ip}").as_bytes())?;
    Ok(())
}

// parseProbe returns the external IP named in a validation packet. The packet carries
// the IP because the source address it arrives from does not tell which probe it is.
fn parse_probe(b: &[u8]) -> Option<String> {
    let ip = b.strip_prefix(PROBE_MAGIC.as_bytes())?;
    Some(String::from_utf8_lossy(ip).into_owned())
}

#[cfg(test)]
#[path = "ip_test.rs"]
pub(super) mod ip_test;

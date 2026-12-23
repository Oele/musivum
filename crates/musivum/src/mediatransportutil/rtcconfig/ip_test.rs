// Ported from LiveKit's mediatransportutil, pkg/rtcconfig/ip_test.go at
// v0.0.0-20261116220501-6af81419a977.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; `startSTUNServer` is in webrtc_config_test.rs, as in
// the original, and stops its server when what it returns is dropped (`t.Cleanup`); the test
// that the original skips without an IPv6 loopback address returns early; the error of a
// port that is in use has Rust's text ("Address already in use"), which is compared without
// regard to case; the two tests that have a mapped address validated that does not route back
// use 127.0.0.2, on which nothing listens, where the original uses 203.0.113.1 (TEST-NET-3),
// so that no probe is sent off the machine. The tests after `free_udp_addr` are new for
// Musivum and say so: the filters are tried on made-up lists of interfaces (the addresses
// are those set aside for documentation), and the STUN exchange against a server of the
// test's own on the loopback interface. Nothing here sends a datagram off the machine: where
// an address is validated, it is a loopback address.

use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Instant;

use super::super::webrtc_config::webrtc_config_test::start_stun_server;
use super::super::{InterfacesConfig, IpsConfig, interface_filter_from_conf, ip_filter_from_conf};
use super::*;
use crate::webrtc::stun::message::{BINDING_ERROR, BINDING_SUCCESS, Message, TransactionId};
use crate::webrtc::stun::xoraddr::XorMappedAddress;

fn ip(s: &str) -> IpAddr {
    s.parse().unwrap()
}

#[test]
fn test_get_external_ip_down_server() {
    let silent = UdpSocket::bind("127.0.0.1:0").unwrap();

    let server = start_stun_server("127.0.0.1:0", ip("203.0.113.1"), Duration::ZERO, None);
    let servers = [silent.local_addr().unwrap().to_string(), server.addr()];
    let start = Instant::now();
    let ip = get_external_ipv4(&Context::background(), &servers, None, &[]).unwrap();
    assert_eq!("203.0.113.1", ip);
    assert!(start.elapsed() < STUN_PING_TIMEOUT.to_std());
}

#[test]
fn test_get_external_ip_prefers_ipv4() {
    if UdpSocket::bind("[::1]:0").is_err() {
        // needs IPv6 loopback
        return;
    }

    let v6 = start_stun_server("[::1]:0", ip("2001:db8::1"), Duration::ZERO, None);
    let v4 = start_stun_server(
        "127.0.0.1:0",
        ip("203.0.113.1"),
        Duration::from_millis(300),
        None,
    );
    let servers = [v6.addr(), v4.addr()];
    let ip = get_external_ip(&Context::background(), &servers, None, &[]).unwrap();
    assert_eq!("203.0.113.1", ip);
}

#[test]
fn test_get_external_ip_configured_port() {
    // the server maps to loopback so that validation can reach the configured port
    let (sources_tx, sources) = mpsc::channel();
    let s1 = start_stun_server(
        "127.0.0.1:0",
        ip("127.0.0.1"),
        Duration::ZERO,
        Some(sources_tx.clone()),
    );
    let s2 = start_stun_server(
        "127.0.0.1:0",
        ip("127.0.0.1"),
        Duration::ZERO,
        Some(sources_tx),
    );
    let servers = [s1.addr(), s2.addr()];
    let local_addr = free_udp_addr();

    let ip = get_external_ip(&Context::background(), &servers, Some(local_addr), &[]).unwrap();
    assert_eq!("127.0.0.1", ip);
    assert_eq!(local_addr.port(), sources.recv().unwrap().port());
}

#[test]
fn test_get_external_ip_validates_each_candidate() {
    // the servers map the socket to different addresses, like a multi-homed node, and
    // only the slower answer routes back to the socket
    let s1 = start_stun_server("127.0.0.1:0", ip("127.0.0.2"), Duration::ZERO, None);
    let s2 = start_stun_server(
        "127.0.0.1:0",
        ip("127.0.0.1"),
        Duration::from_millis(300),
        None,
    );
    let servers = [s1.addr(), s2.addr()];
    let start = Instant::now();
    let ip = get_external_ip(&Context::background(), &servers, Some(free_udp_addr()), &[]).unwrap();
    assert_eq!("127.0.0.1", ip);
    assert!(start.elapsed() < VALIDATION_TIMEOUT.to_std());
}

#[test]
fn test_get_external_ip_no_candidate_validates() {
    // 203.0.113.1 is TEST-NET-3, so the probe never comes back (here: nothing listens on
    // 127.0.0.2)
    let server = start_stun_server("127.0.0.1:0", ip("127.0.0.2"), Duration::ZERO, None);
    let servers = [server.addr()];
    let start = Instant::now();
    let err =
        get_external_ip(&Context::background(), &servers, Some(free_udp_addr()), &[]).unwrap_err();
    assert!(err.to_string().contains("127.0.0.2"), "{err}");
    // a failed probe must end the call at its own timeout, not at the socket's
    assert!(start.elapsed() < (VALIDATION_TIMEOUT + Duration::from_secs(1)).to_std());
}

#[test]
fn test_get_external_ip_port_in_use() {
    let local_addr = free_udp_addr();
    let _holder = UdpSocket::bind(local_addr).unwrap();

    let server = start_stun_server("127.0.0.1:0", ip("127.0.0.1"), Duration::ZERO, None);
    let servers = [server.addr()];
    let err = get_external_ip(&Context::background(), &servers, Some(local_addr), &[]).unwrap_err();
    // getNAT1to1IPsForConf moves to the next port on this error
    assert!(
        err.to_string()
            .to_lowercase()
            .contains("address already in use"),
        "{err}"
    );
}

#[test]
fn test_external_ip_options_defaults() {
    let o = resolve_external_ip_options(&[]);
    assert_eq!(STUN_PING_TIMEOUT, o.stun_ping_timeout);
    assert_eq!(VALIDATION_TIMEOUT, o.validation_timeout);
    assert_eq!(STUN_PING_TIMEOUT, o.lookup_timeout(false));
    assert_eq!(
        STUN_PING_TIMEOUT + VALIDATION_TIMEOUT,
        o.lookup_timeout(true)
    );

    // zero or negative keeps the default
    let o = resolve_external_ip_options(&[
        with_stun_ping_timeout(Duration::ZERO),
        with_validation_timeout(Duration::from_nanos(-1)),
    ]);
    assert_eq!(STUN_PING_TIMEOUT, o.stun_ping_timeout);
    assert_eq!(VALIDATION_TIMEOUT, o.validation_timeout);

    // a positive value overrides
    let o = resolve_external_ip_options(&[
        with_stun_ping_timeout(Duration::from_secs(1)),
        with_validation_timeout(Duration::from_secs(2)),
    ]);
    assert_eq!(Duration::from_secs(1), o.stun_ping_timeout);
    assert_eq!(Duration::from_secs(2), o.validation_timeout);
}

#[test]
fn test_get_external_ip_stun_ping_timeout_option() {
    // a server that never answers: the lookup must give up at the custom timeout,
    // well before the 5s default
    let silent = UdpSocket::bind("127.0.0.1:0").unwrap();

    let start = Instant::now();
    let res = get_external_ipv4(
        &Context::background(),
        &[silent.local_addr().unwrap().to_string()],
        None,
        &[with_stun_ping_timeout(Duration::from_millis(500))],
    );
    assert!(res.is_err());
    let elapsed = start.elapsed();
    assert!(
        elapsed >= std::time::Duration::from_millis(500),
        "{elapsed:?}"
    );
    assert!(elapsed < STUN_PING_TIMEOUT.to_std(), "{elapsed:?}");
}

#[test]
fn test_determine_ip_retries_and_timeout() {
    // mirrors the cold-boot case: STUN is configured but unreachable. determineIP
    // must honor the configured try count and per-lookup timeout instead of the
    // 3-try / 5s defaults.
    let silent = UdpSocket::bind("127.0.0.1:0").unwrap();

    let conf = RtcConfig {
        use_external_ip: true,
        stun_servers: vec![silent.local_addr().unwrap().to_string()],
        external_ip_retries: 2,
        external_ip_retry_interval: Duration::from_millis(100),
        external_ip_stun_timeout: Duration::from_millis(300),
        ..Default::default()
    };
    let start = Instant::now();
    let err = conf.determine_ip().unwrap_err();
    let elapsed = start.elapsed();
    assert!(
        err.to_string().contains("could not resolve external IP"),
        "{err}"
    );
    // 2 tries of ~300ms plus one retry interval; far below 3 default tries of 5s
    assert!(
        elapsed >= std::time::Duration::from_millis(300),
        "{elapsed:?}"
    );
    assert!(elapsed < std::time::Duration::from_secs(3), "{elapsed:?}");
}

fn free_udp_addr() -> SocketAddr {
    let conn = UdpSocket::bind("127.0.0.1:0").unwrap();
    conn.local_addr().unwrap()
}

// ---------------------------------------------------------------------------
// New for Musivum from here on.

/// A STUN server of the test's own: on the loopback interface, on a port of the system's
/// choosing. It answers as the test says.
pub(crate) struct StunResponder {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    requests: Arc<AtomicUsize>,
    thread: Option<JoinHandle<()>>,
}

impl StunResponder {
    /// `answer` is given the number of the request (from 0), the request and where it came
    /// from, and gives the datagrams to send back.
    pub(crate) fn start(
        answer: impl Fn(usize, &Message, SocketAddr) -> Vec<Vec<u8>> + Send + 'static,
    ) -> StunResponder {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_millis(20)))
            .unwrap();
        let addr = socket.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(AtomicUsize::new(0));
        let thread = std::thread::spawn({
            let stop = stop.clone();
            let requests = requests.clone();
            move || {
                let mut buf = [0u8; 2048];
                while !stop.load(Ordering::SeqCst) {
                    let Ok((n, from)) = socket.recv_from(&mut buf) else {
                        continue;
                    };
                    let mut req = Message::new();
                    if req.unmarshal_binary(&buf[..n]).is_err() || req.typ != BINDING_REQUEST {
                        continue;
                    }
                    let nth = requests.fetch_add(1, Ordering::SeqCst);
                    for datagram in answer(nth, &req, from) {
                        socket.send_to(&datagram, from).unwrap();
                    }
                }
            }
        });
        StunResponder {
            addr,
            stop,
            requests,
            thread: Some(thread),
        }
    }

    /// A server that tells everybody the address it sees them at.
    pub(crate) fn reflecting() -> StunResponder {
        StunResponder::start(|_, req, from| vec![binding_success(req.transaction_id, from)])
    }

    /// What goes into `stun_servers`.
    pub(crate) fn server(&self) -> String {
        self.addr.to_string()
    }

    pub(crate) fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

impl Drop for StunResponder {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A binding success response that gives `mapped` as the address of the sender.
pub(crate) fn binding_success(transaction_id: TransactionId, mapped: SocketAddr) -> Vec<u8> {
    let mut res = Message::new();
    res.build(&[
        Box::new(transaction_id),
        Box::new(BINDING_SUCCESS),
        Box::new(XorMappedAddress {
            ip: mapped.ip(),
            port: mapped.port(),
        }),
    ])
    .unwrap();
    res.raw
}

/// A port on the loopback interface that was free a moment ago.
pub(crate) fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn iface(name: &str, up: bool, loopback: bool, addrs: &[&str]) -> Interface {
    Interface {
        name: name.to_string(),
        up,
        loopback,
        addrs: addrs.iter().map(|a| a.parse().unwrap()).collect(),
    }
}

/// A machine with two network cards and a bridge that is down.
fn made_up_interfaces() -> Vec<Interface> {
    vec![
        iface("lo", true, true, &["127.0.0.1", "::1"]),
        iface(
            "eth0",
            true,
            false,
            &["192.0.2.10", "2001:db8::10", "fe80::1"],
        ),
        iface(
            "eth1",
            true,
            false,
            &["169.254.7.7", "198.51.100.7", "224.0.0.5", "ff02::1"],
        ),
        iface("docker0", false, false, &["203.0.113.1"]),
    ]
}

#[test]
fn test_local_ip_addresses_from() {
    // New for Musivum.
    let ifaces = made_up_interfaces();
    let local = |include_loopback, include_v6, if_filter: Option<&InterfaceFilter>, ip_filter| {
        local_ip_addresses_from(&ifaces, include_loopback, include_v6, if_filter, ip_filter)
            .map_err(|err| err.to_string())
    };
    let ok = |addrs: &[&str]| Ok(addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>());

    // Link-local addresses are left out, whether an interface is up is not asked.
    assert_eq!(
        ok(&["192.0.2.10", "2001:db8::10", "198.51.100.7", "203.0.113.1"]),
        local(false, true, None, None)
    );
    // Loopback addresses come last.
    assert_eq!(
        ok(&[
            "192.0.2.10",
            "2001:db8::10",
            "198.51.100.7",
            "203.0.113.1",
            "127.0.0.1",
            "::1"
        ]),
        local(true, true, None, None)
    );
    assert_eq!(
        ok(&["192.0.2.10", "198.51.100.7", "203.0.113.1"]),
        local(false, false, None, None)
    );
    assert_eq!(
        ok(&["192.0.2.10", "198.51.100.7", "203.0.113.1", "127.0.0.1"]),
        local(true, false, None, None)
    );

    // The filter on interfaces.
    let excludes = interface_filter_from_conf(&InterfacesConfig {
        excludes: vec!["docker0".to_string(), "eth1".to_string()],
        ..Default::default()
    });
    assert_eq!(
        ok(&["192.0.2.10", "2001:db8::10"]),
        local(false, true, Some(&excludes), None)
    );
    let includes = interface_filter_from_conf(&InterfacesConfig {
        includes: vec!["eth1".to_string()],
        ..Default::default()
    });
    assert_eq!(
        ok(&["198.51.100.7"]),
        local(false, true, Some(&includes), None)
    );

    // The filter on addresses.
    let ips = ip_filter_from_conf(&IpsConfig {
        includes: vec!["198.51.100.0/24".to_string(), "2001:db8::/32".to_string()],
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        ok(&["2001:db8::10", "198.51.100.7"]),
        local(false, true, None, Some(&ips))
    );
    assert_eq!(ok(&["198.51.100.7"]), local(true, false, None, Some(&ips)));

    // With nothing else, the loopback addresses are given though they were not asked for.
    let lo = interface_filter_from_conf(&InterfacesConfig {
        includes: vec!["lo".to_string()],
        ..Default::default()
    });
    assert_eq!(
        ok(&["127.0.0.1", "::1"]),
        local(false, true, Some(&lo), None)
    );
    assert_eq!(ok(&["127.0.0.1"]), local(false, false, Some(&lo), None));

    // And with nothing at all, an error.
    let none = interface_filter_from_conf(&InterfacesConfig {
        includes: vec!["wlan0".to_string()],
        ..Default::default()
    });
    assert_eq!(
        Err("could not find local IP address".to_string()),
        local(true, true, Some(&none), None)
    );
}

#[cfg(unix)]
#[test]
fn test_interfaces() {
    // New for Musivum: the list of the system has its loopback interface in it. (That the
    // list is Go's, in its order, was seen once by running both on one machine.)
    let ifaces = interfaces().unwrap();
    let lo = ifaces
        .iter()
        .find(|iface| iface.loopback)
        .expect("a loopback interface");
    assert!(lo.up);
    assert!(lo.addrs.contains(&"127.0.0.1".parse().unwrap()));
    // An interface is listed once, whatever the number of its addresses.
    for iface in &ifaces {
        assert_eq!(
            1,
            ifaces.iter().filter(|i| i.name == iface.name).count(),
            "{}",
            iface.name
        );
    }
    // The loopback address is among the local addresses when it is asked for, and last.
    let addresses = get_local_ip_addresses(true, false, None, None).unwrap();
    assert!(
        addresses.last().unwrap().starts_with("127."),
        "{addresses:?}"
    );
}

#[test]
fn test_get_external_ip() {
    // New for Musivum.
    let responder = StunResponder::reflecting();
    let servers = [responder.server()];

    // No local address: the system chooses one, and nothing is validated.
    assert_eq!(
        "127.0.0.1",
        get_external_ip(&Context::background(), &servers, None, &[]).unwrap()
    );
    assert_eq!(
        "127.0.0.1",
        get_external_ipv4(&Context::background(), &servers, None, &[]).unwrap()
    );
    assert_eq!(2, responder.requests());

    // A local address: the request comes from there, and then the address the server gave
    // is tried from the outside, which here is the loopback interface.
    let local: SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let recording = StunResponder::start({
        let seen = seen.clone();
        move |_, req, from| {
            seen.lock().push(from);
            vec![binding_success(req.transaction_id, from)]
        }
    });
    assert_eq!(
        "127.0.0.1",
        get_external_ip(
            &Context::background(),
            &[recording.server()],
            Some(local),
            &[]
        )
        .unwrap()
    );
    assert_eq!(vec![local], *seen.lock());

    // The address is the one the server names, whatever it is. (Not validated: that would
    // send to it.) Without a local address an IPv4 answer would be preferred; there is none.
    let elsewhere = StunResponder::start(|_, req, _| {
        vec![binding_success(
            req.transaction_id,
            "[2001:db8::7]:1234".parse().unwrap(),
        )]
    });
    assert_eq!(
        "2001:db8::7",
        get_external_ip(&Context::background(), &[elsewhere.server()], None, &[]).unwrap()
    );

    assert_eq!(
        "STUN servers are required but not defined",
        get_external_ip(&Context::background(), &[], None, &[])
            .unwrap_err()
            .to_string()
    );
    // IPv4 is asked for and the server has no such address: nothing is sent.
    assert_eq!(
        "no suitable address found",
        get_external_ipv4(&Context::background(), &["[::1]:9".to_string()], None, &[])
            .unwrap_err()
            .to_string()
    );
}

#[test]
fn test_get_external_ip_answers() {
    // New for Musivum: what the exchange makes of answers that are late, not for it, or
    // without an address.

    // The first request is lost: it is sent again after 500 ms. With it comes an answer to
    // another transaction, which is passed over.
    let lossy = StunResponder::start(|nth, req, from| {
        if nth == 0 {
            return vec![];
        }
        vec![
            binding_success(TransactionId::new(), "192.0.2.1:1".parse().unwrap()),
            b"not STUN".to_vec(),
            binding_success(req.transaction_id, from),
        ]
    });
    let start = Instant::now();
    assert_eq!(
        "127.0.0.1",
        get_external_ip(&Context::background(), &[lossy.server()], None, &[]).unwrap()
    );
    assert_eq!(2, lossy.requests());
    assert!(
        start.elapsed() >= std::time::Duration::from_millis(500),
        "{:?}",
        start.elapsed()
    );

    // An answer without the address is an error of that server, and the answer of another
    // server is taken.
    let refusing = StunResponder::start(|_, req, _| {
        let mut res = Message::new();
        res.build(&[Box::new(req.transaction_id), Box::new(BINDING_ERROR)])
            .unwrap();
        vec![res.raw]
    });
    let err = get_external_ip(&Context::background(), &[refusing.server()], None, &[]);
    assert!(
        matches!(&err, Err(Error::Wrapped(server, err))
            if *server == refusing.server() && matches!(**err, Error::Stun(_))),
        "{err:?}"
    );
    // The first address ends the lookup, and the servers are asked at the same time, each from
    // a thread of its own: the server with the address waits until the other has been asked.
    let refused = refusing.requests.clone();
    let responder = StunResponder::start(move |_, req, from| {
        let until = Instant::now() + std::time::Duration::from_secs(3);
        while refused.load(Ordering::SeqCst) < 2 && Instant::now() < until {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        vec![binding_success(req.transaction_id, from)]
    });
    assert_eq!(
        "127.0.0.1",
        get_external_ip(
            &Context::background(),
            &[refusing.server(), responder.server()],
            None,
            &[]
        )
        .unwrap()
    );
    // (More than that only if an answer took longer than the 500 ms to the next request.)
    assert!(refusing.requests() >= 2);
    assert!(responder.requests() >= 1);
}

#[test]
fn test_get_external_ip_context() {
    // New for Musivum: a server that does not answer is waited for until the deadline, or
    // until the context is cancelled.
    let silent = StunResponder::start(|_, _, _| vec![]);
    let servers = [silent.server()];

    let start = Instant::now();
    let ctx = Context::background().with_timeout(Duration::from_millis(400));
    assert!(matches!(
        get_external_ip(&ctx, &servers, None, &[]),
        Err(Error::DeadlineExceeded)
    ));
    assert!(
        start.elapsed() >= std::time::Duration::from_millis(400)
            && start.elapsed() < std::time::Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
    // Once at the start: the next would be after 500 ms.
    assert_eq!(1, silent.requests());

    let (ctx, cancel) = Context::background().with_cancel();
    let canceller = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        cancel.cancel();
    });
    let start = Instant::now();
    assert!(matches!(
        get_external_ip(&ctx, &servers, None, &[]),
        Err(Error::Canceled)
    ));
    assert!(
        start.elapsed() < std::time::Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
    canceller.join().unwrap();

    // An address that cannot be reached from the outside (the server names another
    // loopback address than the one that listens) is not validated: the deadline passes,
    // and the probe may have said so too.
    let wrong = StunResponder::start(|_, req, from| {
        vec![binding_success(
            req.transaction_id,
            SocketAddr::new("127.0.0.2".parse().unwrap(), from.port()),
        )]
    });
    let local: SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
    let ctx = Context::background().with_timeout(Duration::from_millis(400));
    let err = get_external_ip(&ctx, &[wrong.server()], Some(local), &[]).unwrap_err();
    assert!(
        err.to_string().ends_with("context deadline exceeded"),
        "{err}"
    );
    // Without validation the same answer is taken.
    assert_eq!(
        "127.0.0.2",
        get_external_ip_on(
            &Context::background(),
            &[wrong.server()],
            Some(local),
            false,
            Network::Udp,
            &[]
        )
        .unwrap()
    );
}

#[test]
fn test_determine_ip() {
    // New for Musivum: the node's address through STUN, as `validate` finds it.
    let responder = StunResponder::reflecting();
    let mut conf = RtcConfig {
        use_external_ip: true,
        stun_servers: vec![responder.server()],
        udp_port: super::super::PortRange {
            start: free_port() as i64,
            end: 0,
        },
        ..Default::default()
    };
    conf.validate(true).unwrap();
    assert_eq!("127.0.0.1", conf.node_ip.v4);
    assert_eq!("", conf.node_ip.v6);
    assert!(conf.node_ip_auto_generated);
    assert_eq!(1, responder.requests());

    // It is tried three times, with half a second in between.
    let mut conf = RtcConfig {
        use_external_ip: true,
        require_ipv4: true,
        stun_servers: vec!["[::1]:9".to_string()],
        ..Default::default()
    };
    let start = Instant::now();
    assert_eq!(
        "could not resolve external IP: no suitable address found",
        conf.validate(true).unwrap_err().to_string()
    );
    assert!(
        start.elapsed() >= std::time::Duration::from_millis(1500),
        "{:?}",
        start.elapsed()
    );
    assert!(conf.node_ip.is_empty());
    assert!(!conf.node_ip_auto_generated);
}

#[test]
fn test_is_link_local() {
    // New for Musivum.
    for (ip, expected) in [
        ("169.254.0.1", true),
        ("169.253.0.1", false),
        ("224.0.0.251", true),
        ("224.0.1.1", false),
        ("fe80::1", true),
        ("febf::1", true),
        ("fec0::1", false),
        ("ff02::fb", true),
        ("ff12::fb", true),
        ("ff05::2", false),
        ("2001:db8::1", false),
        ("127.0.0.1", false),
    ] {
        assert_eq!(
            expected,
            is_link_local(ip.parse::<IpAddr>().unwrap()),
            "{ip}"
        );
    }
}

// Ported from LiveKit's protocol, webhook/dial_guard_test.go at
// v1.56.1-0.20261208141146-21c02abf2b6c.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. `require.ErrorIs(err, ErrBlockedAddress)` is a match on
// `Error::BlockedAddress`; a map of cases is a list.

use std::net::IpAddr;

use super::*;

#[test]
fn test_is_blocked_ip() {
    let cases = [
        // internal / reserved ranges the SSRF guard must reject
        ("127.0.0.1", true),        // IPv4 loopback
        ("10.0.0.1", true),         // RFC1918
        ("172.16.0.1", true),       // RFC1918
        ("192.168.1.1", true),      // RFC1918
        ("169.254.169.254", true),  // link-local including cloud metadata
        ("100.64.0.1", true),       // RFC6598 CGNAT
        ("::1", true),              // IPv6 loopback
        ("fc00::1", true),          // IPv6 ULA
        ("fe80::1", true),          // IPv6 link-local
        ("64:ff9b::1.2.3.4", true), // well-known NAT64
        ("64:ff9b:1::1", true),     // local-use NAT64
        ("0.1.2.3", true),          // 0.0.0.0/8 "this network"
        ("240.0.0.1", true),        // 240.0.0.0/4 reserved
        ("198.19.0.1", true),       // 198.18.0.0/15 benchmarking
        ("192.0.0.1", true),        // 192.0.0.0/24 IETF protocol assignments
        ("192.88.99.1", true),      // 192.88.99.0/24 6to4 relay anycast
        ("::c0a8:101", true),       // ::/96 v4-compatible (embeds 192.168.1.1)
        ("2002:c0a8:101::1", true), // 6to4 (embeds 192.168.1.1)
        ("2001::1", true),          // 2001::/32 Teredo (embeds IPv4)
        ("2001:1ff::1", true),      // 2001::/23 IETF protocol assignments, outside Teredo
        ("fec0::1", true),          // fec0::/10 deprecated IPv6 site-local
        ("192.0.2.1", true),        // 192.0.2.0/24 TEST-NET-1
        ("198.51.100.1", true),     // 198.51.100.0/24 TEST-NET-2
        ("203.0.113.1", true),      // 203.0.113.0/24 TEST-NET-3
        ("100::1", true),           // 100::/64 discard-only
        ("2001:db8::1", true),      // 2001:db8::/32 documentation
        ("3fff::1", true),          // 3fff::/20 documentation
        ("5f00::1", true),          // 5f00::/16 SRv6 SIDs
        ("2001:200::1", false),     // just past 2001::/23 (WIDE, public)
        // public addresses that must remain reachable
        ("8.8.8.8", false),
        ("1.1.1.1", false),
        ("2606:4700:4700::1111", false),
    ];
    for (ip, blocked) in cases {
        let parsed: IpAddr = ip.parse().unwrap_or_else(|_| panic!("parse {ip}"));
        assert_eq!(blocked, is_blocked_ip(parsed), "isBlockedIP({ip})");
    }
}

#[test]
fn test_check_webhook_host() {
    for host in ["example.com", "93.184.215.14", "2606:4700::1111"] {
        assert_eq!(Ok(()), check_webhook_host(host), "{host}");
    }
    for host in [
        "localhost",
        "LOCALHOST.",
        "api.localhost",
        "127.0.0.1",
        "10.0.0.1",
        "169.254.169.254",
        "::1",
        "::ffff:10.0.0.1",
        "0.0.0.0",
    ] {
        assert!(
            matches!(check_webhook_host(host), Err(Error::BlockedAddress(_))),
            "{host}"
        );
    }
}

#[test]
fn test_new_dial_control() {
    struct Case {
        block_private: bool,
        blocked: &'static [&'static str],
        allowed: &'static [&'static str],
        want: &'static [(&'static str, bool)],
    }
    let cases = [
        Case {
            block_private: true,
            blocked: &["8.8.8.0/24"],
            allowed: &["10.1.0.0/16"],
            want: &[
                ("8.8.8.8:443", true),
                ("[::ffff:8.8.8.8]:443", true),
                ("1.1.1.1:443", false),
                ("10.1.2.3:443", false),
                ("[::ffff:10.1.2.3]:80", false),
                ("10.2.0.1:443", true),
                ("[64:ff9b::a01:203]:80", true),
                ("[::10.1.2.3]:80", true),
                ("[2002:a01:203::]:80", true),
                ("[64:ff9b::a02:1]:80", true),
                ("[fe80::1%eth0]:443", true),
                ("[2607:f8b0::1%eth0]:443", true),
            ],
        },
        Case {
            block_private: false,
            blocked: &["10.0.0.0/8"],
            allowed: &[],
            want: &[
                ("10.0.0.1:80", true),
                ("[64:ff9b::a00:1]:80", true),
                ("[::10.0.0.1]:80", true),
                ("[2002:a00:1::]:80", true),
                ("[64:ff9b::808:808]:80", false),
                ("8.8.8.8:80", false),
                ("[fe80::1%eth0]:443", true),
                ("[2607:f8b0::1%eth0]:443", true),
                ("[::ffff:8.8.8.8%eth0]:443", true),
            ],
        },
        Case {
            block_private: true,
            blocked: &[],
            allowed: &["0.0.0.0/0"],
            want: &[
                ("10.0.0.1:80", false),
                ("[::1]:80", true),
                ("[::]:80", true),
            ],
        },
        Case {
            block_private: true,
            blocked: &[],
            allowed: &["fe80::/10"],
            want: &[
                ("[fe80::1%eth0]:80", false),
                ("[2607:f8b0::1%eth0]:80", true),
            ],
        },
        Case {
            block_private: false,
            blocked: &["::ffff:8.8.8.0/120"],
            allowed: &[],
            want: &[
                ("8.8.8.8:443", true),
                ("[::ffff:8.8.8.8]:443", true),
                ("8.8.9.1:443", false),
            ],
        },
        Case {
            block_private: true,
            blocked: &[],
            allowed: &["::ffff:10.1.0.0/112"],
            want: &[
                ("10.1.2.3:443", false),
                ("[::ffff:10.1.2.3]:443", false),
                ("10.2.0.1:443", true),
            ],
        },
    ];
    let strings = |s: &[&str]| s.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    for c in cases {
        let control =
            new_dial_control(c.block_private, &strings(c.blocked), &strings(c.allowed)).unwrap();
        for &(address, blocked) in c.want {
            check_dial(&|n, a| control.call(n, a), address, blocked);
        }
    }

    for (key, entries) in [
        ("blocked_cidrs", [vec!["10.0.0.0/33"], vec![]]),
        ("allowed_cidrs", [vec![], vec!["not-a-cidr"]]),
    ] {
        let err = new_dial_control(false, &strings(&entries[0]), &strings(&entries[1]))
            .unwrap_err()
            .to_string();
        assert!(err.contains(key), "{err}");
    }
    let err = new_dial_control(false, &strings(&["::ffff:0:0/80"]), &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("blocked_cidrs"), "{err}");
}

#[test]
fn test_block_internal() {
    check_dial(&block_internal, "[fe80::1%eth0]:443", true);
    check_dial(&block_internal, "[2607:f8b0::1%eth0]:443", true);
    check_dial(&block_internal, "127.0.0.1:80", true);
    check_dial(&block_internal, "8.8.8.8:443", false);
}

fn check_dial(control: &dyn Fn(&str, &str) -> Result<(), Error>, address: &str, blocked: bool) {
    let res = control("tcp", address);
    if blocked {
        assert!(
            matches!(res, Err(Error::BlockedAddress(_))),
            "{address}: {res:?}"
        );
    } else {
        assert_eq!(Ok(()), res, "{address}");
    }
}

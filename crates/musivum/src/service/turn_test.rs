// Ported from LiveKit, pkg/service/turn_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. A connection the listener closed reads as the end of
// the stream (`Ok(0)`), which is Go's `io.EOF` error. TestNewTurnServer_InvalidPeerCIDRFailsStartup
// has no bind addresses, as there: nothing is bound. TestNewTurnServerPermissionBudget has its
// server on port 39563, its client on 39564 and its relays on 39545..=39559 (in place of an
// ephemeral port and 41000..=41200), taking turns on that range
// (`testutils::lock_fixed_turn_ports`). New: three tests of the certificate read again when
// its files change (`ReloadingCert`), at the end. `allocateTURNRelay` and
// `TestNewTurnServer_RelayAddressFamily` are not ported: the test needs a server on the
// wildcard address of IPv4 that an IPv6 client reaches, which Go's dual-stack listener is
// and the listener here (bound to the address as given, IPv4 only) is not, and it would
// listen on every interface of the machine.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::mediatransportutil::rtcconfig::NodeIp;
use crate::protocol::auth::SimpleKeyProvider;
use crate::service::turnpermission::new_turn_permission_budget;
use crate::service::turnquota::turnquota_test::udp_addr;
use crate::webrtc::stun::message::{
    METHOD_CHANNEL_BIND, METHOD_CREATE_PERMISSION, METHOD_REFRESH, METHOD_SEND, Method,
};
use crate::webrtc::turn::testclient::TestClient;

pub(crate) const TURN_TEST_API_KEY: &str = "APITestKey";
const TURN_TEST_API_SECRET: &str = "TestSecret";

pub(crate) fn new_test_turn_auth_handler() -> Arc<TurnAuthHandler> {
    new_turn_auth_handler(Arc::new(SimpleKeyProvider::new(
        TURN_TEST_API_KEY,
        TURN_TEST_API_SECRET,
    )))
}

fn must_auth_creds(
    h: &TurnAuthHandler,
    p_id: &livekit::ParticipantId,
    ttl_seconds: i64,
) -> (String, Vec<u8>) {
    let (username, expiry) = h.create_username(TURN_TEST_API_KEY, p_id, ttl_seconds);
    let password = h.create_password(TURN_TEST_API_KEY, p_id, expiry).unwrap();
    let key = turn::generate_auth_key(&username, LIVEKIT_REALM, &password);
    (username, key)
}

fn request(username: &str, method: Method) -> RequestAttributes {
    RequestAttributes {
        username: username.to_string(),
        realm: LIVEKIT_REALM.to_string(),
        src_addr: Addr::Udp("127.0.0.1:1234".parse().unwrap()),
        tls: None,
        method,
    }
}

const ALL_METHODS: [Method; 5] = [
    METHOD_ALLOCATE,
    METHOD_REFRESH,
    METHOD_CREATE_PERMISSION,
    METHOD_CHANNEL_BIND,
    METHOD_SEND,
];

#[test]
fn test_turn_auth_handler_handle_auth_valid_credentials() {
    let h = new_test_turn_auth_handler();
    let p_id = livekit::ParticipantId::new("PA_valid");
    let (username, expected_key) = must_auth_creds(&h, &p_id, 300);

    for method in ALL_METHODS {
        let (user_id, key, ok) = h.handle_auth(&request(&username, method));
        assert!(ok, "{method}");
        assert_eq!(p_id.as_str(), user_id, "{method}");
        assert_eq!(expected_key, key, "{method}");
    }
}

#[test]
fn test_turn_auth_handler_handle_auth_expired_allocate_rejected() {
    let h = new_test_turn_auth_handler();
    let p_id = "PA_expired_alloc";

    let expiry = (time::now() + -Duration::from_secs(60)).unix_secs();
    let username =
        base62::encode_to_string(format!("{TURN_TEST_API_KEY}|{p_id}|{expiry}").as_bytes());
    let (_, _, ok) = h.handle_auth(&request(&username, METHOD_ALLOCATE));
    assert!(
        !ok,
        "Allocate request with expired credentials must be rejected"
    );
}

#[test]
fn test_turn_auth_handler_handle_auth_expired_non_allocate_allowed() {
    let h = new_test_turn_auth_handler();
    let p_id = livekit::ParticipantId::new("PA_expired_refresh");

    let expiry = (time::now() + -Duration::from_secs(60)).unix_secs();
    let username = base62::encode_to_string(
        format!("{TURN_TEST_API_KEY}|{}|{expiry}", p_id.as_str()).as_bytes(),
    );

    // CreatePassword still enforces ErrExpired on its own, but the server hands
    // the same key it generated at allocation time — reproduce that by directly
    // hashing without going through CreatePassword's expiry guard.
    let password = h
        .compute_password(TURN_TEST_API_KEY, &p_id, expiry)
        .unwrap();
    let expected_key = turn::generate_auth_key(&username, LIVEKIT_REALM, &password);

    for method in [
        METHOD_REFRESH,
        METHOD_CREATE_PERMISSION,
        METHOD_CHANNEL_BIND,
        METHOD_SEND,
    ] {
        let (user_id, key, ok) = h.handle_auth(&request(&username, method));
        assert!(
            ok,
            "{method}: Non-allocate request with expired credentials must succeed"
        );
        assert_eq!(p_id.as_str(), user_id, "{method}");
        assert_eq!(expected_key, key, "{method}");
    }
}

#[test]
fn test_turn_auth_handler_handle_auth_wrong_username_rejected() {
    let h = new_test_turn_auth_handler();
    let (_, _, ok) = h.handle_auth(&request("not-base62!!!", METHOD_REFRESH));
    assert!(!ok);
}

#[test]
fn test_turn_auth_handler_handle_auth_two_part_username_rejected() {
    let h = new_test_turn_auth_handler();
    let p_id = "PA_two_part";

    let username = base62::encode_to_string(format!("{TURN_TEST_API_KEY}|{p_id}").as_bytes());

    for method in ALL_METHODS {
        let (_, _, ok) = h.handle_auth(&request(&username, method));
        assert!(!ok, "{method}: Two-part username must be rejected");
    }
}

#[test]
fn test_turn_auth_handler_handle_auth_zero_expiry_rejected() {
    let h = new_test_turn_auth_handler();
    let p_id = "PA_zero_expiry";

    let username = base62::encode_to_string(format!("{TURN_TEST_API_KEY}|{p_id}|{}", 0).as_bytes());

    for method in ALL_METHODS {
        let (_, _, ok) = h.handle_auth(&request(&username, method));
        assert!(!ok, "{method}: Username with expiry=0 must be rejected");
    }
}

#[test]
fn test_turn_auth_handler_parse_username_two_part_rejected() {
    let h = new_test_turn_auth_handler();
    let p_id = "PA_parse_two_part";

    let username = base62::encode_to_string(format!("{TURN_TEST_API_KEY}|{p_id}").as_bytes());

    assert!(h.parse_username(&username).is_err());
}

#[test]
fn test_turn_auth_handler_parse_username_zero_expiry_rejected() {
    let h = new_test_turn_auth_handler();
    let p_id = "PA_parse_zero_expiry";

    let username = base62::encode_to_string(format!("{TURN_TEST_API_KEY}|{p_id}|{}", 0).as_bytes());

    assert_eq!(Err(Error::Expired), h.parse_username(&username));
}

#[test]
fn test_turn_auth_handler_create_password_zero_expiry_rejected() {
    let h = new_test_turn_auth_handler();
    let p_id = livekit::ParticipantId::new("PA_password_zero_expiry");

    assert_eq!(
        Err(Error::Expired),
        h.create_password(TURN_TEST_API_KEY, &p_id, 0)
    );
}

#[test]
fn test_parse_peer_cidrs() {
    // valid entries are compiled
    {
        let nets = parse_peer_cidrs(
            "turn.deny_peer_cidrs",
            &["203.0.113.0/24".to_string(), "10.0.0.0/8".to_string()],
        )
        .unwrap();
        assert_eq!(2, nets.len());
        assert!(nets[0].contains("203.0.113.5".parse().unwrap()));
        assert!(!nets[0].contains("203.0.114.5".parse().unwrap()));
    }

    // empty list is fine
    {
        let nets = parse_peer_cidrs("turn.deny_peer_cidrs", &[]).unwrap();
        assert!(nets.is_empty());
    }

    // invalid entry is rejected with field context
    {
        let err =
            parse_peer_cidrs("turn.deny_peer_cidrs", &["203.0.113.0/33".to_string()]).unwrap_err();
        assert!(err.to_string().contains("turn.deny_peer_cidrs"));
        assert!(err.to_string().contains("203.0.113.0/33"));
    }
}

#[test]
fn test_new_turn_server_invalid_peer_cidr_fails_startup() {
    type Mut = fn(&mut Config);
    for (name, mut_id, field) in [
        (
            "invalid deny cidr",
            (|c: &mut Config| c.turn.deny_peer_cidrs = vec!["203.0.113.0/33".to_string()]) as Mut,
            "turn.deny_peer_cidrs",
        ),
        (
            "invalid allow cidr",
            (|c: &mut Config| c.turn.allow_restricted_peer_cidrs = vec!["not-a-cidr".to_string()])
                as Mut,
            "turn.allow_restricted_peer_cidrs",
        ),
    ] {
        let mut conf = Config::default();
        conf.turn.enabled = true;
        conf.turn.udp_port = 3478;
        mut_id(&mut conf);

        let err = new_turn_server(&conf, None, false).err();
        assert!(err.is_some(), "{name}");
        assert!(err.unwrap().to_string().contains(field), "{name}");
    }
}

#[test]
fn test_turn_auth_handler_create_username_ttl_clamped() {
    let h = new_test_turn_auth_handler();
    let p_id = livekit::ParticipantId::new("PA_ttl_clamp");

    // An overflowing TTL must not wrap into a past expiry; it clamps to the max.
    let (_, overflow_expiry) = h.create_username(TURN_TEST_API_KEY, &p_id, (1 << 62) + 1);
    assert!(overflow_expiry > time::now().unix_secs());
    assert!(overflow_expiry <= time::now().unix_secs() + config::TURN_MAX_TTL_SECONDS + 1);

    // A non-positive TTL falls back to the default rather than producing a past/wrapped expiry.
    let (_, negative_expiry) = h.create_username(TURN_TEST_API_KEY, &p_id, -1 << 40);
    crate::testutils::assert_in_delta(
        (time::now().unix_secs() + config::DEFAULT_TURN_TTL_SECONDS) as f64,
        negative_expiry as f64,
        2.0,
    );
}

fn proxy_protocol_turn_config(trusted_cidrs: &[&str]) -> TurnConfig {
    TurnConfig {
        external_tls: true,
        proxy_protocol: true,
        proxy_protocol_trusted_cidrs: trusted_cidrs.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_turn_tcp_listener_proxy_protocol() {
    let listener: Arc<dyn Listener> = Arc::from(
        new_turn_tcp_listener(&proxy_protocol_turn_config(&["127.0.0.0/8"]), "127.0.0.1:0")
            .unwrap(),
    );

    let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
    {
        let listener = listener.clone();
        tokio::spawn(async move {
            let Ok(mut conn) = listener.accept().await else {
                let _ = accepted_tx.send(None);
                return;
            };
            // the PROXY header is consumed lazily, on the first read
            let mut buf = [0u8; 1];
            let _ = conn.read(&mut buf).await;
            let _ = accepted_tx.send(Some(conn.remote_addr()));
        });
    }

    let mut conn = tokio::net::TcpStream::connect(listener.addr().socket_addr())
        .await
        .unwrap();
    conn.write_all(b"PROXY TCP4 203.0.113.9 127.0.0.1 40123 443\r\nx")
        .await
        .unwrap();

    let addr = tokio::time::timeout(std::time::Duration::from_secs(5), accepted_rx)
        .await
        .expect("timed out waiting for the accepted connection")
        .unwrap();
    assert!(addr.is_some());
    assert_eq!("203.0.113.9:40123", addr.unwrap().to_string());
    let _ = listener.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_turn_tcp_listener_proxy_protocol_rejects_bare_connection() {
    let listener: Arc<dyn Listener> = Arc::from(
        new_turn_tcp_listener(&proxy_protocol_turn_config(&["127.0.0.0/8"]), "127.0.0.1:0")
            .unwrap(),
    );

    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    {
        let listener = listener.clone();
        tokio::spawn(async move {
            let mut conn = match listener.accept().await {
                Ok(conn) => conn,
                Err(err) => {
                    let _ = result_tx.send(Err(err));
                    return;
                }
            };
            let mut buf = [0u8; 1];
            let _ = result_tx.send(conn.read(&mut buf).await);
        });
    }

    let mut conn = tokio::net::TcpStream::connect(listener.addr().socket_addr())
        .await
        .unwrap();
    conn.write_all(b"not a proxy header\r\n").await.unwrap();

    let r = tokio::time::timeout(std::time::Duration::from_secs(5), result_rx)
        .await
        .expect("timed out waiting for the rejected connection")
        .unwrap();
    assert!(r.is_err());
    let _ = listener.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_turn_tcp_listener_without_proxy_protocol() {
    let listener: Arc<dyn Listener> = Arc::from(
        new_turn_tcp_listener(
            &TurnConfig {
                external_tls: true,
                ..Default::default()
            },
            "127.0.0.1:0",
        )
        .unwrap(),
    );

    let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
    {
        let listener = listener.clone();
        tokio::spawn(async move {
            let Ok(conn) = listener.accept().await else {
                let _ = accepted_tx.send(None);
                return;
            };
            let _ = accepted_tx.send(Some(conn.remote_addr()));
            drop(conn);
        });
    }

    let conn = tokio::net::TcpStream::connect(listener.addr().socket_addr())
        .await
        .unwrap();

    let addr = tokio::time::timeout(std::time::Duration::from_secs(5), accepted_rx)
        .await
        .expect("timed out waiting for the accepted connection")
        .unwrap();
    assert!(addr.is_some());
    assert_eq!(
        conn.local_addr().unwrap().to_string(),
        addr.unwrap().to_string()
    );
    let _ = listener.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_turn_tcp_listener_proxy_protocol_closes_untrusted_proxy() {
    let listener: Arc<dyn Listener> = Arc::from(
        new_turn_tcp_listener(
            &proxy_protocol_turn_config(&["203.0.113.0/24"]),
            "127.0.0.1:0",
        )
        .unwrap(),
    );

    let (accepted_tx, mut accepted_rx) = tokio::sync::mpsc::unbounded_channel();
    {
        let listener = listener.clone();
        tokio::spawn(async move {
            if let Ok(conn) = listener.accept().await {
                drop(conn);
                let _ = accepted_tx.send(());
            }
        });
    }

    let mut conn = tokio::net::TcpStream::connect(listener.addr().socket_addr())
        .await
        .unwrap();
    let _ = conn
        .write_all(b"PROXY TCP4 203.0.113.9 127.0.0.1 40123 443\r\nx")
        .await;

    let r = tokio::time::timeout(std::time::Duration::from_secs(5), conn.read(&mut [0u8; 1]))
        .await
        .expect("the listener should have closed the connection");
    assert!(
        !matches!(r, Ok(n) if n > 0),
        "the listener should have closed the connection"
    );

    let accepted =
        tokio::time::timeout(std::time::Duration::from_millis(200), accepted_rx.recv()).await;
    assert!(
        accepted.is_err(),
        "connection from an untrusted proxy must not be accepted"
    );
    let _ = listener.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_turn_tcp_listener_proxy_protocol_requires_trusted_cidrs() {
    assert!(new_turn_tcp_listener(&proxy_protocol_turn_config(&[]), "127.0.0.1:0").is_err());

    assert!(
        new_turn_tcp_listener(&proxy_protocol_turn_config(&["not-a-cidr"]), "127.0.0.1:0").is_err()
    );
}

// Not here: TestNewTurnServer_RelayAddressFamily (see the header).

#[test]
fn test_has_ipv6_bind_address() {
    assert!(!has_ipv6_bind_address(&[]));
    assert!(!has_ipv6_bind_address(&["0.0.0.0".to_string()]));
    assert!(!has_ipv6_bind_address(&[
        "0.0.0.0".to_string(),
        "10.0.0.1".to_string()
    ]));
    assert!(has_ipv6_bind_address(&["::".to_string()]));
    assert!(has_ipv6_bind_address(&[
        "0.0.0.0".to_string(),
        "2001:db8::1".to_string()
    ]));
}

#[test]
fn test_turn_permission_budget_lifecycle() {
    let q = new_turn_permission_budget(2);
    let src = udp_addr(5000).unwrap();
    let dst_a = udp_addr(3478);
    let dst_b = udp_addr(5349);
    let peer_a = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1));
    let peer_b = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 2));
    let peer_c = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 3));
    // Unknown sources cannot populate bookkeeping before authentication.
    assert!(!q.allow(src, peer_a));
    assert!(q.mu.lock().is_empty());
    q.on_created(Some(src), dst_a);
    assert!(q.allow(src, peer_a));
    assert!(q.allow(
        src,
        IpAddr::V6(Ipv4Addr::new(203, 0, 113, 1).to_ipv6_mapped())
    ));
    assert!(q.allow(src, peer_b));
    assert!(!q.allow(src, peer_c));
    q.on_created(Some(src), dst_b);
    q.on_deleted(Some(src), dst_a);
    assert!(
        !q.allow(src, peer_c),
        "source collisions conservatively share budget"
    );
    q.on_deleted(Some(src), dst_b);
    assert!(q.mu.lock().is_empty());
    assert!(!q.allow(src, peer_a));
    q.on_created(Some(src), dst_a);
    assert!(q.allow(src, peer_c), "new allocation regains full budget");
    q.on_deleted(Some(src), dst_a);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_turn_server_permission_budget() {
    let _ports = crate::testutils::lock_fixed_turn_ports().await;
    let port_number = 39563;
    let mut conf = Config::default();
    conf.rtc.rtc_config.node_ip = NodeIp {
        v4: "127.0.0.1".to_string(),
        ..Default::default()
    };
    conf.turn.enabled = true;
    conf.turn.udp_port = port_number;
    conf.turn.bind_addresses = vec!["127.0.0.1".to_string()];
    conf.turn.relay_port_range_start = 39545;
    conf.turn.relay_port_range_end = 39559;
    conf.turn.allow_restricted_peer_cidrs = vec!["127.0.0.0/8".to_string()];
    conf.turn.per_user_relay_allocation_limit = 1;
    conf.turn.per_allocation_permission_limit = 1;
    let h = new_test_turn_auth_handler();
    let server = new_turn_server(&conf, Some(get_turn_auth_handler_func(&h)), true)
        .unwrap()
        .unwrap();
    let p_id = livekit::ParticipantId::new("principal");
    let (username, expiry) = h.create_username(TURN_TEST_API_KEY, &p_id, 300);
    let password = h.create_password(TURN_TEST_API_KEY, &p_id, expiry).unwrap();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port_number as u16);
    let mut client = TestClient::udp_on(
        "127.0.0.1:39564".parse().unwrap(),
        addr,
        &username,
        &password,
    )
    .await;
    client.allocate().await.unwrap();
    client
        .create_permission(&["127.0.0.1:5000".parse().unwrap()])
        .await
        .unwrap();
    assert!(
        client
            .create_permission(&["127.0.0.1:6000".parse().unwrap()])
            .await
            .is_ok(),
        "same peer IP may refresh across ports"
    );
    assert!(
        client
            .create_permission(&["127.0.0.2:5000".parse().unwrap()])
            .await
            .is_err(),
        "new peer IP exceeds configured budget"
    );

    let _ = server.close();
}

#[test]
fn test_turn_permission_budget_replacement_before_delete() {
    let q = new_turn_permission_budget(1);
    let (src, dst) = (udp_addr(5000), udp_addr(3478));
    q.on_created(src, dst);
    // Pion can publish the replacement before reporting old allocation deletion.
    q.on_created(src, dst);
    q.on_deleted(src, dst);
    assert!(q.allow(src.unwrap(), IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1))));
    q.on_deleted(src, dst);
    assert!(q.mu.lock().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_turn_quota_principal_stable_and_scoped() {
    let principal_of = |api_key: &str, room: &str, identity: &str| {
        turn_quota_principal(
            api_key,
            &livekit::RoomName::new(room),
            &livekit::ParticipantIdentity::new(identity),
        )
    };
    let principal = principal_of(TURN_TEST_API_KEY, "room", "alice");
    assert_eq!(principal, principal_of(TURN_TEST_API_KEY, "room", "alice"));
    assert_ne!(principal, principal_of("other-key", "room", "alice"));
    assert_ne!(
        principal,
        principal_of(TURN_TEST_API_KEY, "other-room", "alice")
    );
    assert_ne!(principal, principal_of(TURN_TEST_API_KEY, "room", "bob"));
    assert_ne!(
        principal_of(TURN_TEST_API_KEY, "a", "bc"),
        principal_of(TURN_TEST_API_KEY, "ab", "c")
    );
    let h = new_test_turn_auth_handler();
    let (username, _) = must_auth_creds(&h, &principal, 300);
    let (user_id, _, ok) = h.handle_auth(&request(&username, METHOD_ALLOCATE));
    assert!(ok);
    assert_eq!(principal.as_str(), user_id);
    let q = new_turn_allocation_quota(1);
    assert!(q.allow(&user_id, LIVEKIT_REALM, udp_addr(5000)));
    // A fresh credential after rejoin resolves to the same quota principal.
    let (second_username, _) =
        must_auth_creds(&h, &principal_of(TURN_TEST_API_KEY, "room", "alice"), 300);
    let (second_id, _, ok) = h.handle_auth(&request(&second_username, METHOD_ALLOCATE));
    assert!(ok);
    assert!(!q.allow(&second_id, LIVEKIT_REALM, udp_addr(5001)));
}

// New: the TURN/TLS certificate is read again when its files change (`ReloadingCert`).

// A directory of its own for a test's certificate files, removed when it goes.
struct TestDir(std::path::PathBuf);

impl TestDir {
    fn new(name: &str) -> TestDir {
        let dir = std::env::temp_dir().join(format!("musivum-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TestDir(dir)
    }

    fn path(&self, file: &str) -> String {
        self.0.join(file).to_str().unwrap().to_string()
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// A self-signed certificate: its DER, and the PEM of it and of its key.
fn self_signed_cert() -> (Vec<u8>, String, String) {
    let ck = rcgen::generate_simple_self_signed(vec!["turn.example".to_string()]).unwrap();
    (
        ck.cert.der().to_vec(),
        ck.cert.pem(),
        ck.signing_key.serialize_pem(),
    )
}

// Writes a file as certbot renews one: a new file put in the old one's place.
fn replace_file(path: &str, contents: &str) {
    let tmp = format!("{path}.new");
    std::fs::write(&tmp, contents).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

fn served(r: &ReloadingCert) -> Vec<u8> {
    r.current().end_entity_cert().unwrap().to_vec()
}

#[test]
fn test_reloading_cert_follows_its_files() {
    let dir = TestDir::new("turn-tls-reload");
    let (cert_file, key_file) = (dir.path("cert.pem"), dir.path("key.pem"));
    let provider = Arc::new(rustls::crypto::ring::default_provider());

    let (a_der, a_cert, a_key) = self_signed_cert();
    replace_file(&cert_file, &a_cert);
    replace_file(&key_file, &a_key);
    let r = ReloadingCert::new(&cert_file, &key_file, provider).unwrap();
    assert_eq!(served(&r), a_der);
    assert_eq!(served(&r), a_der);

    // renewed: both files new
    let (b_der, b_cert, b_key) = self_signed_cert();
    replace_file(&cert_file, &b_cert);
    replace_file(&key_file, &b_key);
    assert_eq!(served(&r), b_der);

    // halfway through a renewal: the certificate new, its key not yet; the previous stays
    let (c_der, c_cert, c_key) = self_signed_cert();
    replace_file(&cert_file, &c_cert);
    assert_eq!(served(&r), b_der);
    assert_eq!(served(&r), b_der);
    // and the key follows
    replace_file(&key_file, &c_key);
    assert_eq!(served(&r), c_der);

    // a file that cannot be read or is no certificate: the previous stays
    std::fs::remove_file(&cert_file).unwrap();
    assert_eq!(served(&r), c_der);
    replace_file(&cert_file, "not a certificate");
    assert_eq!(served(&r), c_der);
}

#[test]
fn test_reloading_cert_new_fails_on_a_mismatched_key() {
    let dir = TestDir::new("turn-tls-mismatch");
    let (cert_file, key_file) = (dir.path("cert.pem"), dir.path("key.pem"));
    let (_, a_cert, _) = self_signed_cert();
    let (_, _, b_key) = self_signed_cert();
    replace_file(&cert_file, &a_cert);
    replace_file(&key_file, &b_key);
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    assert!(ReloadingCert::new(&cert_file, &key_file, provider).is_err());
    assert!(
        new_turn_tcp_listener(
            &TurnConfig {
                cert_file,
                key_file,
                ..Default::default()
            },
            "127.0.0.1:0",
        )
        .is_err()
    );
}

// A client's verifier that takes any certificate and keeps the one it was shown.
#[derive(Debug)]
struct RecordingVerifier {
    provider: Arc<rustls::crypto::CryptoProvider>,
    seen: parking_lot::Mutex<Vec<Vec<u8>>>,
}

impl rustls::client::danger::ServerCertVerifier for RecordingVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        self.seen.lock().push(end_entity.to_vec());
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_turn_tcp_listener_serves_renewed_certificate() {
    let dir = TestDir::new("turn-tls-listener");
    let (cert_file, key_file) = (dir.path("cert.pem"), dir.path("key.pem"));
    let (a_der, a_cert, a_key) = self_signed_cert();
    replace_file(&cert_file, &a_cert);
    replace_file(&key_file, &a_key);

    let listener: Arc<dyn Listener> = Arc::from(
        new_turn_tcp_listener(
            &TurnConfig {
                cert_file: cert_file.clone(),
                key_file: key_file.clone(),
                ..Default::default()
            },
            "127.0.0.1:0",
        )
        .unwrap(),
    );
    {
        let listener = listener.clone();
        tokio::spawn(async move {
            // the handshake runs as the connection is first read
            while let Ok(mut conn) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 16];
                    let _ = conn.read(&mut buf).await;
                });
            }
        });
    }

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = Arc::new(RecordingVerifier {
        provider: provider.clone(),
        seen: parking_lot::Mutex::new(Vec::new()),
    });
    let client_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(verifier.clone())
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
    let addr = listener.addr().socket_addr();
    let handshake = || async {
        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let name = rustls::pki_types::ServerName::try_from("turn.example").unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            connector.connect(name, tcp),
        )
        .await
        .expect("timed out waiting for the handshake")
        .unwrap();
    };

    handshake().await;
    let (b_der, b_cert, b_key) = self_signed_cert();
    replace_file(&cert_file, &b_cert);
    replace_file(&key_file, &b_key);
    handshake().await;

    assert_eq!(*verifier.seen.lock(), vec![a_der, b_der]);
    let _ = listener.close();
}

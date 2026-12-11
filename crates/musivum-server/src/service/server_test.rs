// New for musivum: upstream has no test of server.go. The server on the loopback interface,
// on a port of the system's choosing, with a WebRTC node of its own there too. Ported from
// LiveKit at v1.14.0 (Copyright 2026 LiveKit, Inc., Apache License 2.0): the "api" case of
// `TestAuthChainsTokenRevocation` of pkg/service/tokenrevocation_test.go, at the end (see
// there).

use std::net::SocketAddr;
use std::time::{Duration as StdDuration, Instant};

use axum::routing::get;
use musivum::protocol::livekit;
use musivum::webrtc::peerconnection::NodeConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::*;

const CONF: &str = "port: 0\nbind_addresses: [127.0.0.1]\nrtc:\n  node_ip: 127.0.0.1\n  tcp_port: 0\nkeys:\n  key1: a-secret-of-at-least-thirty-two-characters\n";

// What `initialize_server` makes, with a node of the WebRTC connections on the loopback
// interface, and with the routes of `new_mux` and `extra` besides.
fn new_server(extra: axum::Router<ServerState>) -> Arc<LivekitServer> {
    let conf = Config::new(CONF, true).unwrap();
    let current_node: Arc<dyn LocalNode> = routing::LocalNodeImpl::new(Some(&conf)).unwrap();
    let webrtc_config = Arc::new(rtc::WebRtcConfig::new(&conf).unwrap());
    let rtc_node = Node::new(NodeConfig::default()).unwrap();
    let state = new_server_state(conf, current_node, webrtc_config, rtc_node).unwrap();
    let mux = extra
        .with_state(state.clone())
        .merge(new_mux(state.clone()));
    LivekitServer::new(state, mux).unwrap()
}

// Starts the server and waits until it runs: its address, and its `start`.
async fn start(s: &Arc<LivekitServer>) -> (SocketAddr, tokio::task::JoinHandle<Result<(), Error>>) {
    let started = {
        let s = s.clone();
        tokio::spawn(async move { s.start().await })
    };
    let deadline = Instant::now() + StdDuration::from_secs(5);
    while !s.is_running() {
        assert!(Instant::now() < deadline, "the server does not start");
        tokio::time::sleep(StdDuration::from_millis(10)).await;
    }
    (s.local_addrs()[0], started)
}

// A request of HTTP/1.1 on a connection of its own: the status and the body.
async fn get_path(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut conn = TcpStream::connect(addr).await.unwrap();
    request(&mut conn, path).await
}

async fn request(conn: &mut TcpStream, path: &str) -> (u16, String) {
    conn.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .await
    .unwrap();
    let mut response = String::new();
    conn.read_to_string(&mut response).await.unwrap();
    let status = response[9..12].parse().unwrap();
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_health_check_answers_on_the_root() {
    let s = new_server(axum::Router::new());
    let (addr, started) = start(&s).await;

    assert_eq!((200, "OK".to_string()), get_path(addr, "/").await);
    // the path is normalised before routing
    assert_eq!((200, "OK".to_string()), get_path(addr, "//").await);
    assert_eq!(
        (404, "404 page not found\n".to_string()),
        get_path(addr, "/nothing").await
    );
    // a token that is not one is refused before any route
    assert_eq!(401, get_path(addr, "/?access_token=nothing").await.0);

    // statistics older than four seconds: not ready
    s.current_node.set_stats(&livekit::NodeStats {
        updated_at: 1_700_000_000,
        ..Default::default()
    });
    assert_eq!(
        (
            406,
            "Not Ready\nNode Updated At 2023-11-14 22:13:20 +0000 UTC".to_string()
        ),
        get_path(addr, "/").await
    );
    // the router's worker brings them up to date
    let deadline = Instant::now() + StdDuration::from_secs(5);
    while get_path(addr, "/").await.0 != 200 {
        assert!(
            Instant::now() < deadline,
            "the node's statistics are not updated"
        );
        tokio::time::sleep(StdDuration::from_millis(100)).await;
    }

    s.stop(false).await;
    started.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_signalling_endpoint_is_routed() {
    let s = new_server(axum::Router::new());
    let (addr, started) = start(&s).await;
    let token = musivum::protocol::auth::AccessToken::new(
        "key1",
        "a-secret-of-at-least-thirty-two-characters",
    )
    .set_identity("alice")
    .set_video_grant(musivum::protocol::auth::VideoGrant {
        room_join: true,
        room: "a-room".to_string(),
        ..Default::default()
    })
    .to_jwt()
    .unwrap();

    // validate: with grants, success, and the header the API key middleware adds for it;
    // `/rtc/v1` wants a join request besides
    for (path, status, body) in [
        ("/rtc/validate", 200, "success"),
        ("/rtc/v1/validate", 400, "join_request is required"),
    ] {
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(
            format!(
                "GET {path}?access_token={token} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut response = String::new();
        conn.read_to_string(&mut response).await.unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status}")),
            "{path}: {response}"
        );
        assert!(
            response
                .to_ascii_lowercase()
                .contains("access-control-allow-origin: *"),
            "{path}: {response}"
        );
        assert!(
            response.ends_with(&format!("\r\n\r\n{body}")),
            "{path}: {response}"
        );
    }
    // without grants: refused
    assert_eq!(401, get_path(addr, "/rtc/validate").await.0);
    // `/rtc` and `/rtc/v1` take WebSocket requests only
    let path = format!("/rtc?access_token={token}");
    assert_eq!(404, get_path(addr, &path).await.0);
    let path = format!("/rtc/v1?access_token={token}");
    assert_eq!(404, get_path(addr, &path).await.0);

    s.stop(false).await;
    started.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_drains_the_requests_in_progress() {
    let slow = axum::Router::new().route(
        "/slow",
        get(|| async {
            tokio::time::sleep(StdDuration::from_millis(500)).await;
            "done"
        }),
    );
    let s = new_server(slow);
    let (addr, started) = start(&s).await;

    let mut conn = TcpStream::connect(addr).await.unwrap();
    let in_progress = tokio::spawn(async move { request(&mut conn, "/slow").await });
    tokio::time::sleep(StdDuration::from_millis(100)).await;

    let t = Instant::now();
    let stopped = {
        let s = s.clone();
        tokio::spawn(async move { s.stop(false).await })
    };
    // the node is draining, and the server takes no new connection
    tokio::time::sleep(StdDuration::from_millis(100)).await;
    assert_eq!(livekit::NodeState::ShuttingDown, s.node().state());
    assert!(TcpStream::connect(addr).await.is_err());

    // the request in progress is answered, and then the server ends
    assert_eq!((200, "done".to_string()), in_progress.await.unwrap());
    stopped.await.unwrap();
    started.await.unwrap().unwrap();
    assert!(t.elapsed() < StdDuration::from_secs(5), "{:?}", t.elapsed());
    assert!(!s.is_running());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_waits_five_seconds_at_most() {
    let slow = axum::Router::new().route(
        "/slow",
        get(|| async {
            tokio::time::sleep(StdDuration::from_secs(60)).await;
            "done"
        }),
    );
    let s = new_server(slow);
    let (addr, started) = start(&s).await;

    let mut conn = TcpStream::connect(addr).await.unwrap();
    conn.write_all(b"GET /slow HTTP/1.1\r\nHost: test\r\n\r\n")
        .await
        .unwrap();
    tokio::time::sleep(StdDuration::from_millis(100)).await;

    let t = Instant::now();
    s.stop(false).await;
    started.await.unwrap().unwrap();
    let elapsed = t.elapsed();
    assert!(
        elapsed >= StdDuration::from_millis(4900) && elapsed < StdDuration::from_secs(8),
        "{elapsed:?}"
    );
}

// A POST of JSON with a bearer token on a connection of its own: the status and the body.
async fn post_json(addr: SocketAddr, path: &str, token: &str, body: &str) -> (u16, String) {
    let mut conn = TcpStream::connect(addr).await.unwrap();
    conn.write_all(
        format!(
            "POST {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut response = String::new();
    conn.read_to_string(&mut response).await.unwrap();
    let status = response[9..12].parse().unwrap();
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_room_api_is_routed_to_the_room_manager() {
    let s = new_server(axum::Router::new());
    let (addr, started) = start(&s).await;
    let token = musivum::protocol::auth::AccessToken::new(
        "key1",
        "a-secret-of-at-least-thirty-two-characters",
    )
    .set_video_grant(musivum::protocol::auth::VideoGrant {
        room_create: true,
        room_list: true,
        room_admin: true,
        room: "a-room".to_string(),
        ..Default::default()
    })
    .to_jwt()
    .unwrap();
    let call = |method: &str| format!("/twirp/livekit.RoomService/{method}");

    // the room is created through the router and the room manager
    let (status, body) = post_json(addr, &call("CreateRoom"), &token, r#"{"name":"a-room"}"#).await;
    assert_eq!(200, status, "{body}");
    let room: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!("a-room", room["name"]);
    assert!(room["sid"].as_str().unwrap().starts_with("RM_"), "{body}");

    let (status, body) = post_json(addr, &call("ListRooms"), &token, "{}").await;
    assert_eq!(200, status, "{body}");
    assert!(body.contains(r#""name":"a-room""#), "{body}");

    // the room's server on the bus is the room manager: it answers for the room
    let (status, body) = post_json(
        addr,
        &call("ListParticipants"),
        &token,
        r#"{"room":"a-room"}"#,
    )
    .await;
    assert_eq!(200, status, "{body}");
    let (status, body) = post_json(
        addr,
        &call("GetParticipant"),
        &token,
        r#"{"room":"a-room","identity":"nobody"}"#,
    )
    .await;
    assert_eq!(404, status, "{body}");
    assert!(body.contains(r#""code":"not_found""#), "{body}");

    let (status, body) = post_json(addr, &call("DeleteRoom"), &token, r#"{"room":"a-room"}"#).await;
    assert_eq!(200, status, "{body}");
    let (status, body) = post_json(addr, &call("ListRooms"), &token, "{}").await;
    assert_eq!(200, status, "{body}");
    assert!(!body.contains("a-room"), "{body}");

    // without a token: Twirp's unauthenticated error
    let (status, body) = post_json(addr, &call("ListRooms"), "not-a-token", "{}").await;
    assert_eq!(401, status, "{body}");

    s.stop(false).await;
    started.await.unwrap().unwrap();
}

// New for musivum: the server as `main` makes it, its state made on a thread that is on no
// runtime, sends the webhook of a room made through the room API (found by asaroton's lab:
// the webhook senders ran on a runtime without the network, and none ever left).
#[test]
fn webhooks_leave_when_the_server_is_made_before_its_runtime() {
    use std::io::{Read, Write};

    let hooks = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    hooks.set_nonblocking(true).unwrap();
    let conf = Config::new(
        &format!(
            "{CONF}webhook:\n  api_key: key1\n  urls:\n    - http://{}/hook\n",
            hooks.local_addr().unwrap()
        ),
        true,
    )
    .unwrap();
    // here, on no runtime, as main.rs makes it
    assert!(tokio::runtime::Handle::try_current().is_err());
    let current_node: Arc<dyn LocalNode> = routing::LocalNodeImpl::new(Some(&conf)).unwrap();
    let webrtc_config = Arc::new(rtc::WebRtcConfig::new(&conf).unwrap());
    let rtc_node = Node::new(NodeConfig::default()).unwrap();
    let state = new_server_state(conf, current_node, webrtc_config, rtc_node).unwrap();
    let s = LivekitServer::new(state.clone(), new_mux(state)).unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (addr, started) = start(&s).await;
        let token = musivum::protocol::auth::AccessToken::new(
            "key1",
            "a-secret-of-at-least-thirty-two-characters",
        )
        .set_video_grant(musivum::protocol::auth::VideoGrant {
            room_create: true,
            ..Default::default()
        })
        .to_jwt()
        .unwrap();
        let (status, body) = post_json(
            addr,
            "/twirp/livekit.RoomService/CreateRoom",
            &token,
            r#"{"name":"a-room"}"#,
        )
        .await;
        assert_eq!(200, status, "{body}");

        // the webhook: a plain HTTP server, off the runtime
        let event = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + StdDuration::from_secs(10);
            let mut conn = loop {
                match hooks.accept() {
                    Ok((conn, _)) => break conn,
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "no webhook within 10 s");
                        std::thread::sleep(StdDuration::from_millis(20));
                    }
                    Err(err) => panic!("{err}"),
                }
            };
            conn.set_nonblocking(false).unwrap();
            conn.set_read_timeout(Some(StdDuration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            // the head and the body (the server writes both before it waits for an answer)
            loop {
                let n = conn.read(&mut buf).unwrap();
                assert!(n > 0, "the connection closed before the request");
                request.extend_from_slice(&buf[..n]);
                if let Some(at) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..at]).to_ascii_lowercase();
                    let length: usize = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .map(|v| v.trim().parse().unwrap())
                        .unwrap_or(0);
                    if request.len() >= at + 4 + length {
                        break;
                    }
                }
            }
            conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
            String::from_utf8_lossy(&request).into_owned()
        })
        .await
        .unwrap();
        assert!(event.starts_with("POST /hook HTTP/1.1\r\n"), "{event}");
        assert!(event.contains(r#""event":"room_started""#), "{event}");
        assert!(event.contains(r#""name":"a-room""#), "{event}");

        s.stop(true).await;
        started.await.unwrap().unwrap();
    });
}

// The decode guard among the API's middleware (upstream's since 042900449,
// livekit/livekit#5335): a Twirp body over its budget is answered with a malformed error
// before Twirp's handler, another reaches it as it was sent, and a body over the body limit
// reaches it as a read error.
#[tokio::test]
async fn the_api_decode_guard_runs_before_twirp() {
    use tower::ServiceExt as _;

    let mut conf = Config::new(CONF, true).unwrap();
    conf.limit.max_api_request_body_size = 1 << 20;
    let read = Arc::new(Mutex::new(None::<Result<usize, String>>));
    let handler = {
        let read = read.clone();
        axum::routing::post(move |r: Request| async move {
            let res = axum::body::to_bytes(r.into_body(), usize::MAX).await;
            *read.lock() = Some(res.map(|b| b.len()).map_err(|err| err.to_string()));
            StatusCode::OK
        })
    };
    let router = axum::Router::new().route("/twirp/livekit.RoomService/CreateRoom", handler);
    let handler = new_http_handler(&conf, None, None, router);
    let post = |body: String| {
        Request::post("/twirp/livekit.RoomService/CreateRoom")
            .header("Content-Type", "application/json")
            .extension(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 1234))))
            .body(axum::body::Body::from(body))
            .unwrap()
    };

    // more empty dispatches than a field per 8 bytes of the body limit
    let amplifying = String::from(r#"{"agents":["#) + &"{},".repeat(200_000) + "{}]}";
    let res = handler.clone().oneshot(post(amplifying)).await.unwrap();
    assert_eq!(StatusCode::BAD_REQUEST, res.status());
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains(r#""code":"malformed""#));
    assert_eq!(None, *read.lock());

    let body = r#"{"name":"room"}"#.to_string();
    let res = handler.clone().oneshot(post(body.clone())).await.unwrap();
    assert_eq!(StatusCode::OK, res.status());
    assert_eq!(Some(Ok(body.len())), *read.lock());

    // sent without a length, so that the limiter bounds the read
    let res = handler.oneshot(post("x".repeat(2 << 20))).await.unwrap();
    assert_eq!(StatusCode::OK, res.status());
    assert!(matches!(*read.lock(), Some(Err(_))));
}

// Ported from LiveKit, the "api" case of TestAuthChainsTokenRevocation of
// pkg/service/tokenrevocation_test.go at v1.14.0: the API key middleware of
// `new_http_handler` refuses a token of a participant revoked in the store it is given. The
// fake key provider is a `SimpleKeyProvider` of the test's key; the "agent endpoint" and
// "webtransport" cases are left out with agents and WebTransport.
#[tokio::test]
async fn test_auth_chains_token_revocation() {
    use musivum::protocol::auth::{AccessToken, SimpleKeyProvider, VideoGrant};
    use tower::ServiceExt as _;

    const REVOCATION_TEST_API_KEY: &str = "APIabcdefg";
    const REVOCATION_TEST_SECRET: &str = "somesecretencodedinbase62extendto32bytes";
    const REVOCATION_TEST_ROOM: &str = "revocation_room";

    let conf = Config::new(CONF, true).unwrap();
    let provider: Arc<dyn KeyProvider> = Arc::new(SimpleKeyProvider::new(
        REVOCATION_TEST_API_KEY,
        REVOCATION_TEST_SECRET,
    ));
    let ok = axum::Router::new().route("/rtc/validate", any(|| async { StatusCode::OK }));
    let token = AccessToken::new(REVOCATION_TEST_API_KEY, REVOCATION_TEST_SECRET)
        .set_identity("alice")
        .set_video_grant(VideoGrant {
            room: REVOCATION_TEST_ROOM.to_string(),
            room_join: true,
            ..Default::default()
        })
        .to_jwt()
        .unwrap();

    // "api"
    let store = LocalStore::new();
    let handler = new_http_handler(&conf, Some(provider), Some(store.clone()), ok);
    let serve = || {
        let mut r = Request::get("/rtc/validate")
            .extension(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 1234))))
            .body(axum::body::Body::empty())
            .unwrap();
        let (mut parts, body) = r.into_parts();
        mservice::set_authorization_token(&mut parts, &token);
        r = Request::from_parts(parts, body);
        let handler = handler.clone();
        async move { handler.oneshot(r).await.unwrap().status() }
    };

    assert_eq!(StatusCode::OK, serve().await);
    store
        .revoke_room_participant(
            &REVOCATION_TEST_ROOM.into(),
            &"alice".into(),
            time::now().add(2 * time::MINUTE),
            time::HOUR,
        )
        .unwrap();
    assert_eq!(StatusCode::UNAUTHORIZED, serve().await);
}

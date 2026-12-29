//! New for Musivum: `musivum_server::embed` as asaroton uses it. Musivum is started in this
//! process without an HTTP listener of its own, on loopback ports 39601 to 39607 (39620 to
//! 39639 for TURN relays, which no test allocates); its routes are nested under asaroton's
//! prefix in an application of the test's own, served with `ConnectInfo<SocketAddr>`, which
//! also receives the webhooks; a client of the test's own (a WebSocket for the signalling, a
//! peer connection of Musivum's for the media) joins through that prefix. The build has
//! rustls with ring and with aws-lc-rs and no default provider for the process, as
//! asaroton's build has before it installs one: whatever of Musivum made a TLS configuration
//! from the default would panic.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use futures_util::{SinkExt, StreamExt};
use musivum::config::Config;
use musivum::protocol::auth::{AccessToken, VideoGrant};
use musivum::protocol::livekit::{self, signal_request, signal_response};
use musivum::protocol::signalling::from_proto_trickle;
use musivum::webrtc::peerconnection::{
    Configuration, Node, NodeConfig, PeerConnection, PeerConnectionState, SdpType,
    SessionDescription,
};
use musivum_protocol::Message as _;
use musivum_server::embed::{EmbedOptions, Embedded, twirp_code};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_util::sync::CancellationToken;

const PREFIX: &str = "/_matrix/client/unstable/io.element.msc4195/rtc/livekit/signal";
const API_KEY: &str = "key1";
const API_SECRET: &str = "a-secret-of-at-least-thirty-two-characters";
const TURN_DOMAIN: &str = "turn.test";

// The ports, on 127.0.0.1.
const RTC_UDP_PORT: u16 = 39601;
const RTC_TCP_PORT: u16 = 39602;
const TURN_UDP_PORT: u16 = 39603;
const TURN_TLS_PORT: u16 = 39604;
const PROMETHEUS_PORT: u16 = 39606;
// `port`: the HTTP listener of Musivum's own, which an embedded Musivum does not open
const HTTP_PORT: u16 = 39607;

const WAIT: Duration = Duration::from_secs(15);

// The tests take the same ports: one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type WebSocket = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>;
type Hooks = mpsc::UnboundedReceiver<(String, serde_json::Value)>;

// The certificate and key of the TURN server's TLS listener, in files.
fn turn_certificate() -> (PathBuf, PathBuf) {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("embed-turn");
    std::fs::create_dir_all(&dir).unwrap();
    let cert = rcgen::generate_simple_self_signed(vec![TURN_DOMAIN.to_string()]).unwrap();
    let (cert_file, key_file) = (dir.join("cert.pem"), dir.join("key.pem"));
    std::fs::write(&cert_file, cert.cert.pem()).unwrap();
    std::fs::write(&key_file, cert.signing_key.serialize_pem()).unwrap();
    (cert_file, key_file)
}

// The YAML asaroton writes for LiveKit, on the test's ports, with the webhooks going to the
// test's application and `webhook` taking what `webhook_more` adds.
fn config(app: SocketAddr, cert_file: &Path, key_file: &Path, webhook_more: &str) -> Config {
    let yaml = format!(
        "port: {HTTP_PORT}
bind_addresses: [127.0.0.1]
prometheus:
  port: {PROMETHEUS_PORT}
rtc:
  udp_port: {RTC_UDP_PORT}
  tcp_port: {RTC_TCP_PORT}
  use_external_ip: false
  node_ip: 127.0.0.1
  enable_loopback_candidate: true
  ips:
    includes: [127.0.0.1/32]
turn:
  enabled: true
  domain: {TURN_DOMAIN}
  udp_port: {TURN_UDP_PORT}
  tls_port: {TURN_TLS_PORT}
  cert_file: {}
  key_file: {}
  relay_range_start: 39620
  relay_range_end: 39639
  bind_addresses: [127.0.0.1]
keys:
  {API_KEY}: {API_SECRET}
webhook:
  api_key: {API_KEY}
  urls: [http://{app}/hook]
{webhook_more}",
        cert_file.display(),
        key_file.display(),
    );
    Config::new(&yaml, true).unwrap()
}

// asaroton's application: Musivum's routes under its prefix, a fallback of its own, and the
// receiver of the webhooks, served with the clients' addresses. Stopped by the token.
fn serve(
    listener: tokio::net::TcpListener,
    embedded: &Embedded,
) -> (Hooks, CancellationToken, tokio::task::JoinHandle<()>) {
    let (hooks_tx, hooks) = mpsc::unbounded_channel();
    let app = axum::Router::new()
        .route("/hook", post(receive_hook))
        .with_state(hooks_tx)
        .nest(PREFIX, embedded.router())
        .fallback(|| async { (StatusCode::NOT_FOUND, "the application's own") });
    let stop = CancellationToken::new();
    let served = tokio::spawn({
        let stop = stop.clone();
        async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
            .unwrap();
        }
    });
    (hooks, stop, served)
}

async fn receive_hook(
    State(hooks): State<mpsc::UnboundedSender<(String, serde_json::Value)>>,
    headers: HeaderMap,
    body: String,
) -> StatusCode {
    let auth = headers
        .get("authorization")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    let _ = hooks.send((auth, serde_json::from_str(&body).unwrap()));
    StatusCode::OK
}

// A GET of HTTP/1.1 on a connection of its own: the response's head (in lower case) and body.
async fn get(addr: SocketAddr, path: &str) -> (u16, String, String) {
    let mut conn = TcpStream::connect(addr).await.unwrap();
    conn.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .await
    .unwrap();
    let mut response = String::new();
    conn.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    (
        head[9..12].parse().unwrap(),
        head.to_ascii_lowercase(),
        body.to_string(),
    )
}

fn join_token(identity: &str, room: &str) -> String {
    AccessToken::new(API_KEY, API_SECRET)
        .set_identity(identity)
        .set_video_grant(VideoGrant {
            room_join: true,
            room: room.to_string(),
            // the publisher's connection is then the primary one, which the client offers
            can_subscribe: Some(false),
            can_publish: Some(true),
            can_publish_data: Some(true),
            ..Default::default()
        })
        .to_jwt()
        .unwrap()
}

// Waits for the event `name`, keeping every event seen on the way in `seen`.
async fn expect(
    events: &mut broadcast::Receiver<livekit::WebhookEvent>,
    seen: &mut Vec<String>,
    name: &str,
) -> livekit::WebhookEvent {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let event = tokio::time::timeout_at(deadline, events.recv())
            .await
            .unwrap_or_else(|_| panic!("no {name} within {WAIT:?}, only {seen:?}"))
            .unwrap();
        seen.push(event.event.clone());
        if event.event == name {
            return event;
        }
    }
}

// Waits until the receiver is told that no event will come, keeping those that still do.
async fn expect_closed(
    events: &mut broadcast::Receiver<livekit::WebhookEvent>,
    seen: &mut Vec<String>,
) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        match tokio::time::timeout_at(deadline, events.recv()).await {
            Err(_) => panic!("the events do not end within {WAIT:?}, {seen:?}"),
            Ok(Ok(event)) => seen.push(event.event),
            Ok(Err(broadcast::error::RecvError::Closed)) => return,
            Ok(Err(err)) => panic!("{err}"),
        }
    }
}

// Every event until the receiver is told that no event will come.
async fn collect_until_closed(
    events: &mut broadcast::Receiver<livekit::WebhookEvent>,
) -> Vec<livekit::WebhookEvent> {
    let deadline = tokio::time::Instant::now() + WAIT;
    let mut seen = Vec::new();
    loop {
        match tokio::time::timeout_at(deadline, events.recv()).await {
            Err(_) => panic!("the events do not end within {WAIT:?}, {seen:?}"),
            Ok(Ok(event)) => seen.push(event),
            Ok(Err(broadcast::error::RecvError::Closed)) => return seen,
            Ok(Err(err)) => panic!("{err}"),
        }
    }
}

// Whether a TCP or a UDP socket can be bound to the port on 127.0.0.1 now (it is closed
// again at once).
fn tcp_free(port: u16) -> bool {
    std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
}

fn udp_free(port: u16) -> bool {
    std::net::UdpSocket::bind(("127.0.0.1", port)).is_ok()
}

fn assert_ports_free() {
    for (port, free) in [
        (RTC_UDP_PORT, udp_free(RTC_UDP_PORT)),
        (RTC_TCP_PORT, tcp_free(RTC_TCP_PORT)),
        (TURN_UDP_PORT, udp_free(TURN_UDP_PORT)),
        (TURN_TLS_PORT, tcp_free(TURN_TLS_PORT)),
        (PROMETHEUS_PORT, tcp_free(PROMETHEUS_PORT)),
        (HTTP_PORT, tcp_free(HTTP_PORT)),
    ] {
        assert!(free, "port {port} is still in use");
    }
}

// A participant of the test's own: the signalling over a WebSocket through the prefix.
struct Client {
    ws: WebSocket,
    join: livekit::JoinResponse,
}

impl Client {
    // `/rtc` with the join in the query, as LiveKit's clients open it: the join response.
    async fn join(app: SocketAddr, token: &str) -> Client {
        let url = format!(
            "ws://{app}{PREFIX}/rtc?access_token={token}&protocol=16&sdk=js&version=2.15.0&auto_subscribe=0"
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let res = tokio::time::timeout(WAIT, recv(&mut ws))
            .await
            .expect("no join response")
            .expect("the signalling ended before the join response");
        let Some(signal_response::Message::Join(join)) = res.message else {
            panic!("not a join response: {res:?}");
        };
        Client { ws, join }
    }

    // `/rtc` with `reconnect=1`, as LiveKit's clients resume the session `sid`: the first
    // response.
    async fn resume(app: SocketAddr, token: &str, sid: &str) -> livekit::SignalResponse {
        let url = format!(
            "ws://{app}{PREFIX}/rtc?access_token={token}&protocol=16&sdk=js&version=2.15.0&auto_subscribe=0&reconnect=1&sid={sid}&reconnect_reason=1"
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        tokio::time::timeout(WAIT, recv(&mut ws))
            .await
            .expect("no answer to the resume")
            .expect("the signalling ended without an answer to the resume")
    }

    // The leave requests the server sends until the signalling ends.
    async fn leaves(&mut self) -> Vec<livekit::LeaveRequest> {
        let mut leaves = Vec::new();
        while let Some(res) = tokio::time::timeout(WAIT, recv(&mut self.ws))
            .await
            .expect("the signalling does not end")
        {
            if let Some(signal_response::Message::Leave(leave)) = res.message {
                leaves.push(leave);
            }
        }
        leaves
    }

    // The URLs of TURN over TLS among the ICE servers of the join response.
    fn turns_urls(&self) -> Vec<String> {
        self.join
            .ice_servers
            .iter()
            .flat_map(|s| s.urls.iter())
            .filter(|url| url.starts_with("turns:"))
            .cloned()
            .collect()
    }

    // The publisher's peer connection, the primary one of a participant that may not
    // subscribe: offered with a data channel as LiveKit's clients offer it, answered by the
    // server, and connected to the candidates it trickles.
    async fn connect(&mut self) -> PeerConnection {
        let node = Node::new(NodeConfig::default()).unwrap();
        let pc = PeerConnection::new(&node, Configuration::default()).unwrap();
        pc.create_data_channel("_reliable", None).unwrap();
        let offer = pc.create_offer(None).unwrap();
        pc.set_local_description(offer).unwrap();
        let offer = pc.local_description().unwrap();
        send(
            &mut self.ws,
            signal_request::Message::Offer(livekit::SessionDescription {
                r#type: "offer".to_string(),
                sdp: offer.sdp,
                id: 1,
                ..Default::default()
            }),
        )
        .await;

        let deadline = Instant::now() + WAIT;
        let mut answered = false;
        let mut candidates = Vec::new();
        while pc.connection_state() != PeerConnectionState::Connected {
            assert!(
                Instant::now() < deadline,
                "the peer connection does not connect"
            );
            let Ok(res) = tokio::time::timeout(Duration::from_millis(20), recv(&mut self.ws)).await
            else {
                continue;
            };
            match res.expect("the signalling ended").message {
                Some(signal_response::Message::Answer(answer)) => {
                    pc.set_remote_description(SessionDescription {
                        r#type: SdpType::Answer,
                        sdp: answer.sdp,
                    })
                    .unwrap();
                    answered = true;
                }
                Some(signal_response::Message::Trickle(trickle)) => {
                    candidates.push(from_proto_trickle(&trickle).unwrap());
                }
                _ => {}
            }
            if answered {
                for candidate in candidates.drain(..) {
                    pc.add_ice_candidate(candidate).unwrap();
                }
            }
        }
        pc
    }
}

async fn recv(ws: &mut WebSocket) -> Option<livekit::SignalResponse> {
    loop {
        match ws.next().await? {
            Ok(WsMessage::Binary(data)) => {
                return Some(livekit::SignalResponse::decode(data.as_ref()).unwrap());
            }
            Ok(WsMessage::Close(_)) | Err(_) => return None,
            Ok(_) => {}
        }
    }
}

async fn send(ws: &mut WebSocket, message: signal_request::Message) {
    let req = livekit::SignalRequest {
        message: Some(message),
    };
    ws.send(WsMessage::Binary(req.encode_to_vec().into()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn musivum_runs_inside_another_server() {
    let _serial = SERIAL.lock().await;
    // The build is asaroton's: two providers and none for the process, so that a TLS
    // configuration made from the process's default panics.
    assert!(rustls::crypto::CryptoProvider::get_default().is_none());
    assert!(std::panic::catch_unwind(rustls::ClientConfig::builder).is_err());
    let (cert_file, key_file) = turn_certificate();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let app = listener.local_addr().unwrap();

    // A port that is taken: no start, and nothing left open of what was opened before.
    let taken = std::net::UdpSocket::bind(("127.0.0.1", TURN_UDP_PORT)).unwrap();
    let res = Embedded::start(
        config(app, &cert_file, &key_file, ""),
        EmbedOptions::default(),
    )
    .await;
    assert!(res.is_err(), "started with the TURN port taken");
    drop(taken);
    assert_ports_free();

    // First as LiveKit tells clients of TURN over TLS, and without metrics.
    let embedded = Embedded::start(
        config(app, &cert_file, &key_file, ""),
        EmbedOptions::default(),
    )
    .await
    .unwrap();
    let mut events = embedded.events();
    let mut seen = Vec::new();
    let (mut hooks, stop, served) = serve(listener, &embedded);

    // no HTTP listener of Musivum's own, and no metrics without asking
    assert!(tcp_free(HTTP_PORT), "musivum's HTTP port is bound");
    assert!(tcp_free(PROMETHEUS_PORT), "the Prometheus port is bound");
    // the media sockets and TURN are
    assert!(!udp_free(RTC_UDP_PORT) && !tcp_free(RTC_TCP_PORT));
    assert!(!udp_free(TURN_UDP_PORT) && !tcp_free(TURN_TLS_PORT));

    // the token check through the prefix: Musivum sees its own path (the CORS header is
    // added for `/rtc/validate` only)
    let token = join_token("alice", "a-room");
    let (status, head, body) =
        get(app, &format!("{PREFIX}/rtc/validate?access_token={token}")).await;
    assert_eq!((200, "success"), (status, body.as_str()), "{head}");
    assert!(head.contains("access-control-allow-origin: *"), "{head}");
    assert_eq!(401, get(app, &format!("{PREFIX}/rtc/validate")).await.0);
    // the rest is the application's
    let (status, _, body) = get(app, "/elsewhere").await;
    assert_eq!((404, "the application's own"), (status, body.as_str()));

    // the room, made directly with its timeouts
    let room = embedded
        .create_room(livekit::CreateRoomRequest {
            name: "a-room".to_string(),
            empty_timeout: 10,
            departure_timeout: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        ("a-room", 10, 1),
        (
            room.name.as_str(),
            room.empty_timeout,
            room.departure_timeout
        )
    );
    let event = expect(&mut events, &mut seen, "room_started").await;
    assert_eq!("a-room", event.room.unwrap().name);
    assert!(
        event.id.starts_with("EV_") && event.created_at > 0,
        "{}",
        event.id
    );
    // and over HTTP, signed
    let (auth, hook) = tokio::time::timeout(WAIT, hooks.recv())
        .await
        .expect("no webhook")
        .unwrap();
    assert_eq!(
        ("room_started", "a-room"),
        (
            hook["event"].as_str().unwrap(),
            hook["room"]["name"].as_str().unwrap()
        )
    );
    assert!(!auth.is_empty());

    // a participant joins through the prefix; TURN over TLS is named on 443
    let mut alice = Client::join(app, &token).await;
    assert_eq!("alice", alice.join.participant.as_ref().unwrap().identity);
    assert_eq!(
        vec![format!("turns:{TURN_DOMAIN}:443?transport=tcp")],
        alice.turns_urls()
    );
    let pc = alice.connect().await;
    let event = expect(&mut events, &mut seen, "participant_joined").await;
    assert_eq!("alice", event.participant.unwrap().identity);

    // the participants, and a removal, directly
    let participants = embedded
        .list_participants(livekit::ListParticipantsRequest {
            room: "a-room".to_string(),
        })
        .await
        .unwrap()
        .participants;
    assert_eq!(
        vec!["alice"],
        participants
            .iter()
            .map(|p| p.identity.as_str())
            .collect::<Vec<_>>()
    );
    let alice_in_room = livekit::RoomParticipantIdentity {
        room: "a-room".to_string(),
        identity: "alice".to_string(),
        ..Default::default()
    };
    embedded
        .remove_participant(alice_in_room.clone())
        .await
        .unwrap();
    let event = expect(&mut events, &mut seen, "participant_left").await;
    assert_eq!("alice", event.participant.unwrap().identity);
    let err = embedded
        .remove_participant(alice_in_room)
        .await
        .unwrap_err();
    assert_eq!("not_found", twirp_code(&err), "{err}");
    // the room closes a second after the last participant left
    expect(&mut events, &mut seen, "room_finished").await;
    let _ = pc.close();
    drop(alice);

    // nobody to wait for: at once, and every port is free after
    let t = Instant::now();
    embedded.shutdown(Duration::from_secs(5)).await;
    assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
    assert_ports_free();
    // the routes answer no more and hold nothing of Musivum: the events end while the
    // application goes on
    let (status, _, _) = get(app, &format!("{PREFIX}/rtc/validate?access_token={token}")).await;
    assert_eq!(503, status);
    expect_closed(&mut events, &mut seen).await;
    stop.cancel();
    served.await.unwrap();

    // Then on the same ports with TURN over TLS named on its own port, a filter of the
    // events, and metrics; shut down with a participant still there.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let app = listener.local_addr().unwrap();
    let embedded = Embedded::start(
        config(
            app,
            &cert_file,
            &key_file,
            "  filter_params:\n    exclude_events: [room_started]\n",
        ),
        EmbedOptions {
            advertised_turn_tls_port: Some(TURN_TLS_PORT),
            metrics: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut events = embedded.events();
    let mut seen = Vec::new();
    let (_hooks, stop, served) = serve(listener, &embedded);
    assert!(
        !tcp_free(PROMETHEUS_PORT),
        "no Prometheus listener with metrics"
    );
    assert!(tcp_free(HTTP_PORT), "musivum's HTTP port is bound");

    let bob = Client::join(app, &join_token("bob", "b-room")).await;
    assert_eq!(
        vec![format!("turns:{TURN_DOMAIN}:{TURN_TLS_PORT}?transport=tcp")],
        bob.turns_urls()
    );

    let timeout = Duration::from_millis(1500);
    let t = Instant::now();
    embedded.shutdown(timeout).await;
    let elapsed = t.elapsed();
    assert!(
        elapsed >= timeout && elapsed < timeout + Duration::from_secs(3),
        "{elapsed:?}"
    );
    assert_ports_free();
    // bob was closed, and his room with him
    expect(&mut events, &mut seen, "room_finished").await;
    stop.cancel();
    drop(bob);
    served.await.unwrap();
    expect_closed(&mut events, &mut seen).await;
    // the filter of the webhooks holds for the events in process
    assert!(!seen.iter().any(|e| e == "room_started"), "{seen:?}");
}

// New for Musivum: the shutdown for a restart of the embedding server sends the participants
// back (a leave with the action RECONNECT, as LiveKit's `IssueFullReconnect` does) where the
// plain shutdown sends them away (DISCONNECT), and its events say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn musivum_restarts_inside_another_server() {
    let _serial = SERIAL.lock().await;
    let (cert_file, key_file) = turn_certificate();
    let token = join_token("alice", "r-room");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let app = listener.local_addr().unwrap();
    let mut conf = config(app, &cert_file, &key_file, "");
    // with TURN over UDP the clients are told of no other STUN server
    conf.turn.udp_port = 0;
    let embedded = Embedded::start(
        conf,
        EmbedOptions {
            own_stun_server: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut events = embedded.events();
    let mut seen = Vec::new();
    let (_hooks, stop, served) = serve(listener, &embedded);

    let mut alice = Client::join(app, &token).await;
    let sid = alice.join.participant.as_ref().unwrap().sid.clone();
    // the node itself in the place of LiveKit's default STUN servers, and it answers
    let urls: Vec<&str> = alice
        .join
        .ice_servers
        .iter()
        .flat_map(|s| s.urls.iter())
        .map(String::as_str)
        .collect();
    let stun_url = format!("stun:127.0.0.1:{RTC_UDP_PORT}");
    assert_eq!(2, urls.len(), "{urls:?}");
    assert!(urls[0].starts_with("turns:"), "{urls:?}");
    assert_eq!(stun_url, urls[1]);
    let asker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let request = [
        0x00, 0x01, 0x00, 0x00, 0x21, 0x12, 0xA4, 0x42, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,
    ];
    asker
        .send_to(&request, ("127.0.0.1", RTC_UDP_PORT))
        .await
        .unwrap();
    let mut answer = [0u8; 100];
    let (n, _) = tokio::time::timeout(Duration::from_secs(5), asker.recv_from(&mut answer))
        .await
        .expect("the node answers")
        .unwrap();
    assert_eq!(32, n);
    assert_eq!([0x01, 0x01], answer[..2]);
    assert_eq!(request[4..], answer[4..20]);
    let pc = alice.connect().await;
    expect(&mut events, &mut seen, "participant_joined").await;

    // sent back at once: the call does not wait out its timeout
    let timeout = Duration::from_secs(5);
    let t = Instant::now();
    embedded.shutdown_for_restart(timeout).await;
    assert!(t.elapsed() < timeout, "{:?}", t.elapsed());
    assert_ports_free();
    // and not taken in again
    let (status, _, _) = get(app, &format!("{PREFIX}/rtc/validate?access_token={token}")).await;
    assert_eq!(503, status);

    // one leave: reconnect, for a migration, with the regions LiveKit gives without a region
    // configuration (none)
    let leaves = alice.leaves().await;
    assert_eq!(
        vec![(
            livekit::leave_request::Action::Reconnect,
            livekit::DisconnectReason::Migration,
            None,
        )],
        leaves
            .iter()
            .map(|l| (l.action(), l.reason(), l.regions.clone()))
            .collect::<Vec<_>>()
    );
    let _ = pc.close();

    // the events say that the participant is expected back and that the room was restarted
    let rest = collect_until_closed(&mut events).await;
    let left: Vec<_> = rest
        .iter()
        .filter(|e| e.event.starts_with("participant_"))
        .map(|e| {
            let p = e.participant.as_ref().unwrap();
            (e.event.as_str(), p.identity.as_str(), p.disconnect_reason())
        })
        .collect();
    assert_eq!(
        vec![(
            "participant_left",
            "alice",
            livekit::DisconnectReason::Migration
        )],
        left
    );
    let finished: Vec<_> = rest
        .iter()
        .filter(|e| e.event == "room_finished")
        .map(|e| (e.room.as_ref().unwrap().name.as_str(), e.room_end_reason()))
        .collect();
    assert_eq!(
        vec![("r-room", livekit::RoomEndReason::RoomEndSuperseded)],
        finished
    );
    stop.cancel();
    served.await.unwrap();

    // The server started again, on the same ports.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let app = listener.local_addr().unwrap();
    let embedded = Embedded::start(
        config(app, &cert_file, &key_file, ""),
        EmbedOptions::default(),
    )
    .await
    .unwrap();
    let mut events = embedded.events();
    let mut seen = Vec::new();
    let (_hooks, stop, served) = serve(listener, &embedded);

    // a resume of the old session is answered as LiveKit answers the resume of a participant
    // the node does not know: reconnect, for a state mismatch
    let res = Client::resume(app, &token, &sid).await;
    let Some(signal_response::Message::Leave(leave)) = res.message else {
        panic!("not a leave: {res:?}");
    };
    assert_eq!(
        (
            livekit::leave_request::Action::Reconnect,
            livekit::DisconnectReason::StateMismatch
        ),
        (leave.action(), leave.reason())
    );
    // the full reconnect that the leave asks for: a new session
    let mut alice = Client::join(app, &token).await;
    assert_ne!(sid, alice.join.participant.as_ref().unwrap().sid);
    let pc = alice.connect().await;
    expect(&mut events, &mut seen, "participant_joined").await;

    // The plain shutdown sends the participant away, as before.
    embedded.shutdown(Duration::from_millis(500)).await;
    assert_ports_free();
    let leaves = alice.leaves().await;
    assert_eq!(
        vec![(
            livekit::leave_request::Action::Disconnect,
            livekit::DisconnectReason::ServerShutdown,
        )],
        leaves
            .iter()
            .map(|l| (l.action(), l.reason()))
            .collect::<Vec<_>>()
    );
    let _ = pc.close();
    let rest = collect_until_closed(&mut events).await;
    let left: Vec<_> = rest
        .iter()
        .filter(|e| e.event.starts_with("participant_"))
        .map(|e| e.participant.as_ref().unwrap().disconnect_reason())
        .collect();
    assert_eq!(vec![livekit::DisconnectReason::ServerShutdown], left);
    assert!(
        rest.iter().any(|e| e.event == "room_finished"
            && e.room_end_reason() == livekit::RoomEndReason::RoomEndServerShutdown),
        "{rest:?}"
    );
    stop.cancel();
    served.await.unwrap();
}

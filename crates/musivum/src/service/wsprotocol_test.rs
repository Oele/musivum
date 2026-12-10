// Ported from LiveKit, pkg/service/wsprotocol_test.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The fake WebSocket client of the original, whose
// `NextReader` returns a message, is an in-memory socket (`pair` below) that the test writes
// the message into. The second test is upstream's after v1.13.11; its fake (`WriteSocket`)
// does what the test sets with a write, and the write deadline it asserts is the time the
// write takes before it fails. The tests after it are new; the JSON in them is what the
// original writes for the same messages.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335).

use std::io;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::{Mutex, mpsc};

use super::*;
use crate::protocol::livekit;
use crate::protocol::livekit::{signal_request, signal_response};
use crate::service::CLOSE_PROTOCOL_ERROR;

// What the server side did, as the client sees it.
#[derive(Debug, PartialEq)]
enum ToClient {
    Frame(WsFrame),
    Closed,
}

struct MemSocket {
    // None: the connection ends without a close frame
    from_client: Mutex<mpsc::UnboundedReceiver<Option<WsFrame>>>,
    to_client: mpsc::UnboundedSender<ToClient>,
}

impl SignalWebSocket for MemSocket {
    fn next_frame(&self) -> WsFuture<'_, io::Result<Option<WsFrame>>> {
        Box::pin(async move {
            let mut rx = self.from_client.lock().await;
            Ok(rx.recv().await.flatten())
        })
    }

    fn send_frame(&self, frame: WsFrame) -> WsFuture<'_, io::Result<()>> {
        Box::pin(async move {
            self.to_client
                .send(ToClient::Frame(frame))
                .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))
        })
    }

    fn close(&self) -> WsFuture<'_, io::Result<()>> {
        Box::pin(async move {
            let _ = self.to_client.send(ToClient::Closed);
            Ok(())
        })
    }
}

struct Client {
    tx: mpsc::UnboundedSender<Option<WsFrame>>,
    rx: mpsc::UnboundedReceiver<ToClient>,
}

impl Client {
    fn send(&self, frame: WsFrame) {
        self.tx.send(Some(frame)).unwrap();
    }

    async fn recv(&mut self) -> ToClient {
        self.rx.recv().await.unwrap()
    }
}

fn pair() -> (Arc<dyn SignalWebSocket>, Client) {
    let (tx, from_client) = mpsc::unbounded_channel();
    let (to_client, rx) = mpsc::unbounded_channel();
    let socket = MemSocket {
        from_client: Mutex::new(from_client),
        to_client,
    };
    (Arc::new(socket), Client { tx, rx })
}

// TestWSSignalConnectionMessageSizeLimit exercises the decompressed-size bound in
// WSSignalConnection. NextReader returns the (already decompressed) message
// stream, so a reader larger than the limit stands in for a small compressed
// frame that expands past the limit once inflated.
#[tokio::test(flavor = "multi_thread")]
async fn test_ws_signal_connection_message_size_limit() {
    const LIMIT: usize = 1024;

    {
        // rejects message larger than limit
        let (fake, client) = pair();
        client.send(WsFrame::Binary(Bytes::from(vec![0u8; LIMIT + 1])));

        let c = WsSignalConnection::new(fake, LIMIT as i64);
        let err = c.read_request().await.unwrap_err();
        assert!(err.to_string().contains("exceeds size limit"));
    }

    {
        // accepts message within limit
        let payload = livekit::SignalRequest::default().encode_to_vec();
        assert!(payload.len() <= LIMIT);

        let (fake, client) = pair();
        client.send(WsFrame::Binary(Bytes::from(payload)));

        let c = WsSignalConnection::new(fake, LIMIT as i64);
        let res = c.read_request().await;
        assert!(res.is_ok());
    }

    {
        // limit of zero reads unbounded payload
        // a payload well beyond any typical limit is read in full when disabled
        let payload = livekit::SignalRequest::default().encode_to_vec();

        let (fake, client) = pair();
        client.send(WsFrame::Binary(Bytes::from(payload)));

        let c = WsSignalConnection::new(fake, 0);
        let res = c.read_request().await;
        assert!(res.is_ok());
    }
}

// What a write to a `WriteSocket` does.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Write {
    Pass,
    Fail,
    // the write never ends
    Hang,
}

// A socket whose writes do what the test sets, a message's and a ping's apart, and which counts
// the pings and the closes.
struct WriteSocket {
    message: std::sync::Mutex<Write>,
    ping: std::sync::Mutex<Write>,
    pings: std::sync::atomic::AtomicUsize,
    closes: std::sync::atomic::AtomicUsize,
}

impl WriteSocket {
    fn new(message: Write, ping: Write) -> Arc<WriteSocket> {
        Arc::new(WriteSocket {
            message: std::sync::Mutex::new(message),
            ping: std::sync::Mutex::new(ping),
            pings: Default::default(),
            closes: Default::default(),
        })
    }

    fn pings(&self) -> usize {
        self.pings.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn closes(&self) -> usize {
        self.closes.load(std::sync::atomic::Ordering::SeqCst)
    }
}

// io.ErrClosedPipe
fn err_closed_pipe() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "io: read/write on closed pipe")
}

impl SignalWebSocket for WriteSocket {
    fn next_frame(&self) -> WsFuture<'_, io::Result<Option<WsFrame>>> {
        Box::pin(std::future::pending())
    }

    fn send_frame(&self, frame: WsFrame) -> WsFuture<'_, io::Result<()>> {
        let write = if matches!(frame, WsFrame::Ping(_)) {
            self.pings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            *self.ping.lock().unwrap()
        } else {
            *self.message.lock().unwrap()
        };
        Box::pin(async move {
            match write {
                Write::Pass => Ok(()),
                Write::Fail => Err(err_closed_pipe()),
                Write::Hang => std::future::pending().await,
            }
        })
    }

    fn close(&self) -> WsFuture<'_, io::Result<()>> {
        self.closes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(start_paused = true)]
async fn test_signal_writes_bounded_and_close_failure() {
    let socket = WriteSocket::new(Write::Fail, Write::Pass);
    let conn = WsSignalConnection::new(socket.clone(), 1024);
    let err = conn
        .write_response(&livekit::SignalResponse::default())
        .await
        .unwrap_err();
    assert_eq!(Error::from(err_closed_pipe()), err);
    assert!(socket.closes() >= 1);
    let _ = conn.close().await;

    // the write deadline: a write that does not end fails after ten seconds, and closes too
    let socket = WriteSocket::new(Write::Hang, Write::Pass);
    let conn = WsSignalConnection::new(socket.clone(), 1024);
    let start = tokio::time::Instant::now();
    let err = conn
        .write_response(&livekit::SignalResponse::default())
        .await
        .unwrap_err();
    assert_eq!(std::time::Duration::from_secs(10), start.elapsed());
    assert_eq!(
        Error::Io {
            kind: io::ErrorKind::TimedOut,
            message: "i/o timeout".to_string()
        },
        err
    );
    assert!(socket.closes() >= 1);
}

// What the original writes for these two messages (protojson; its spacing varies).
const PING_REQ_JSON: &str = r#"{"pingReq":{"timestamp":"1700000000123", "rtt":"25"}}"#;
const TRICKLE_JSON: &str = r#"{"trickle":{"candidateInit":"{\"candidate\":\"candidate:1 1 udp 2130706431 192.0.2.1 50000 typ host\",\"sdpMid\":\"0\"}", "target":"SUBSCRIBER", "final":true}}"#;

fn ping_req() -> livekit::SignalRequest {
    livekit::SignalRequest {
        message: Some(signal_request::Message::PingReq(livekit::Ping {
            timestamp: 1700000000123,
            rtt: 25,
        })),
    }
}

fn trickle() -> livekit::SignalResponse {
    livekit::SignalResponse {
        message: Some(signal_response::Message::Trickle(livekit::TrickleRequest {
            candidate_init: r#"{"candidate":"candidate:1 1 udp 2130706431 192.0.2.1 50000 typ host","sdpMid":"0"}"#.into(),
            target: livekit::SignalTarget::Subscriber as i32,
            r#final: true,
        })),
    }
}

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).unwrap()
}

// New for musivum: a request in each form, and the response in the form the client used last.
#[tokio::test(flavor = "multi_thread")]
async fn test_ws_signal_connection_json_and_protobuf() {
    let (socket, mut client) = pair();
    let c = WsSignalConnection::new(socket, 1024);

    // binary: protobuf, and protobuf back
    let payload = ping_req().encode_to_vec();
    client.send(WsFrame::Binary(Bytes::from(payload.clone())));
    let (req, size) = c.read_request().await.unwrap();
    assert_eq!(ping_req(), req);
    assert_eq!(payload.len(), size);

    let size = c.write_response(&trickle()).await.unwrap();
    let ToClient::Frame(WsFrame::Binary(data)) = client.recv().await else {
        panic!("not a binary frame");
    };
    assert_eq!(data.len(), size);
    assert_eq!(trickle(), livekit::SignalResponse::decode(data).unwrap());

    // text: the original's JSON, and JSON back as the original writes it
    client.send(WsFrame::Text(PING_REQ_JSON.to_string()));
    let (req, size) = c.read_request().await.unwrap();
    assert_eq!(ping_req(), req);
    assert_eq!(PING_REQ_JSON.len(), size);
    assert_eq!(
        json(PING_REQ_JSON),
        serde_json::to_value(ping_req()).unwrap()
    );

    let size = c.write_response(&trickle()).await.unwrap();
    let ToClient::Frame(WsFrame::Text(text)) = client.recv().await else {
        panic!("not a text frame");
    };
    assert_eq!(text.len(), size);
    assert_eq!(json(TRICKLE_JSON), json(&text));

    // binary again: the client supports protobuf
    client.send(WsFrame::Binary(Bytes::from(payload)));
    c.read_request().await.unwrap();
    c.write_response(&trickle()).await.unwrap();
    assert!(matches!(
        client.recv().await,
        ToClient::Frame(WsFrame::Binary(_))
    ));

    // the original refuses a field it does not know, and takes the name in the .proto file
    client.send(WsFrame::Text(
        r#"{"pingReq":{"timestamp":"5"},"unknownField":1}"#.to_string(),
    ));
    assert!(matches!(c.read_request().await, Err(Error::ProtoJson(_))));
    client.send(WsFrame::Text(
        r#"{"ping_req":{"timestamp":"5"}}"#.to_string(),
    ));
    let (req, _) = c.read_request().await.unwrap();
    assert_eq!(
        Some(signal_request::Message::PingReq(livekit::Ping {
            timestamp: 5,
            rtt: 0
        })),
        req.message
    );

    // a frame that is no message
    client.send(WsFrame::Binary(Bytes::from_static(&[0xff, 0xff, 0xff])));
    assert!(matches!(c.read_request().await, Err(Error::ProtoDecode(_))));
}

// New for musivum: a request over its decode budget (a field per 8 bytes of the size limit)
// is refused in both forms before it is decoded (upstream's after v1.13.11, 042900449,
// livekit/livekit#5335).
#[tokio::test(flavor = "multi_thread")]
async fn test_ws_signal_connection_decode_budget() {
    let (socket, client) = pair();
    let c = WsSignalConnection::new(socket, 1024);
    let subscription = |tracks: usize| livekit::SignalRequest {
        message: Some(signal_request::Message::Subscription(
            livekit::UpdateSubscription {
                track_sids: vec![String::new(); tracks],
                ..Default::default()
            },
        )),
    };
    let complexity = "message exceeds structural complexity limit".to_string();

    client.send(WsFrame::Binary(Bytes::from(
        subscription(200).encode_to_vec(),
    )));
    assert_eq!(
        Err(Error::ProtoDecode(complexity.clone())),
        c.read_request().await.map(|_| ())
    );
    client.send(WsFrame::Binary(Bytes::from(
        subscription(100).encode_to_vec(),
    )));
    assert_eq!(subscription(100), c.read_request().await.unwrap().0);

    let json = |tracks: usize| {
        let elements = vec!["\"\""; tracks].join(",");
        String::from(r#"{"subscription":{"trackSids":["#) + &elements + "]}}"
    };
    client.send(WsFrame::Text(json(200)));
    assert_eq!(
        Err(Error::ProtoJson(complexity)),
        c.read_request().await.map(|_| ())
    );
    client.send(WsFrame::Text(json(100)));
    assert_eq!(subscription(100), c.read_request().await.unwrap().0);
}

// New for musivum: the limit, control frames and the ends of a connection.
#[tokio::test(flavor = "multi_thread")]
async fn test_ws_signal_connection_frames() {
    let (socket, mut client) = pair();
    // a limit whose decode budget takes the request below (three fields)
    let c = WsSignalConnection::new(socket, 24);

    // over the limit, in text too; at the limit is taken
    client.send(WsFrame::Text("x".repeat(25)));
    let err = c.read_request().await.unwrap_err();
    assert_eq!(Error::SignalMessageExceedsSizeLimit(24), err);
    assert_eq!(
        "signal message exceeds size limit of 24 bytes",
        err.to_string()
    );
    assert!(!is_web_socket_close_error(&err));
    let payload = ping_req().encode_to_vec();
    assert!(payload.len() <= 24);
    client.send(WsFrame::Binary(Bytes::from(payload)));
    assert!(c.read_request().await.is_ok());

    // a ping is answered with a pong of the same data, a pong is passed over, and the
    // request after them is read
    client.send(WsFrame::Ping(Bytes::from_static(b"hi")));
    client.send(WsFrame::Pong(Bytes::from_static(b"ho")));
    client.send(WsFrame::Binary(Bytes::from(ping_req().encode_to_vec())));
    let (req, _) = c.read_request().await.unwrap();
    assert_eq!(ping_req(), req);
    assert_eq!(
        ToClient::Frame(WsFrame::Pong(Bytes::from_static(b"hi"))),
        client.recv().await
    );

    // a close is answered with the same code and ends the reading, normally
    client.send(WsFrame::Close(Some(CloseFrame {
        code: CLOSE_NORMAL_CLOSURE,
        reason: "bye".into(),
    })));
    let err = c.read_request().await.unwrap_err();
    assert_eq!("websocket: close 1000 (normal): bye", err.to_string());
    assert!(is_web_socket_close_error(&err));
    assert_eq!(
        ToClient::Frame(WsFrame::Close(Some(CloseFrame {
            code: CLOSE_NORMAL_CLOSURE,
            reason: String::new(),
        }))),
        client.recv().await
    );

    // closing with a reason
    c.close_with_reason("done").await.unwrap();
    assert_eq!(
        ToClient::Frame(WsFrame::Close(Some(CloseFrame {
            code: CLOSE_NORMAL_CLOSURE,
            reason: "done".into(),
        }))),
        client.recv().await
    );
    assert_eq!(ToClient::Closed, client.recv().await);

    // other ends of a connection
    let (socket, client) = pair();
    let c = WsSignalConnection::new(socket, 0);
    client.send(WsFrame::Close(None));
    let err = c.read_request().await.unwrap_err();
    assert_eq!("websocket: close 1005 (no status)", err.to_string());
    assert!(is_web_socket_close_error(&err));
    client.tx.send(None).unwrap();
    let err = c.read_request().await.unwrap_err();
    assert_eq!(
        "websocket: close 1006 (abnormal closure): unexpected EOF",
        err.to_string()
    );
    assert!(is_web_socket_close_error(&err));
    c.close().await.unwrap();

    let err = Error::WebSocketClose {
        code: CLOSE_PROTOCOL_ERROR,
        text: String::new(),
    };
    assert!(!is_web_socket_close_error(&err));
    let err = Error::from(io::Error::other(
        "read tcp: use of closed network connection",
    ));
    assert!(is_web_socket_close_error(&err));
    let err = Error::from(io::Error::from(io::ErrorKind::ConnectionReset));
    assert!(is_web_socket_close_error(&err));
    let err = Error::from(io::Error::from(io::ErrorKind::BrokenPipe));
    assert!(!is_web_socket_close_error(&err));
}

// New for musivum: the ping worker pings every ten seconds until the connection is closed.
#[tokio::test(start_paused = true)]
async fn test_ws_signal_connection_ping_worker() {
    let (socket, mut client) = pair();
    let c = WsSignalConnection::new(socket, 0);
    let start = tokio::time::Instant::now();

    assert_eq!(
        ToClient::Frame(WsFrame::Ping(Bytes::new())),
        client.recv().await
    );
    assert_eq!(std::time::Duration::from_secs(10), start.elapsed());
    assert_eq!(
        ToClient::Frame(WsFrame::Ping(Bytes::new())),
        client.recv().await
    );
    assert_eq!(std::time::Duration::from_secs(20), start.elapsed());

    c.close().await.unwrap();
    assert_eq!(ToClient::Closed, client.recv().await);
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    assert!(client.rx.try_recv().is_err());
}

// New for musivum: a ping that times out leaves the connection open and the worker pinging; a
// ping that fails closes the connection and ends the worker (upstream's after v1.13.11,
// 042900449, livekit/livekit#5335).
#[tokio::test(start_paused = true)]
async fn test_ws_signal_connection_ping_failures() {
    let socket = WriteSocket::new(Write::Pass, Write::Hang);
    let _c = WsSignalConnection::new(socket.clone(), 0);

    // the pings at 10 s and 20 s time out
    tokio::time::sleep(std::time::Duration::from_secs(25)).await;
    assert_eq!((2, 0), (socket.pings(), socket.closes()));

    // the one at 30 s goes out, the one at 40 s fails
    *socket.ping.lock().unwrap() = Write::Pass;
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    assert_eq!((3, 0), (socket.pings(), socket.closes()));
    *socket.ping.lock().unwrap() = Write::Fail;
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    assert_eq!((4, 1), (socket.pings(), socket.closes()));
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    assert_eq!((4, 1), (socket.pings(), socket.closes()));
}

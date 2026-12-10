// Ported from LiveKit, pkg/service/apibudget_test.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. `serveGuarded` gives the guard's response, or the body
// the next handler gets. The binary body of empty dispatches is written on the wire's terms
// (a tag and a length of zero each). The JSON is pbjson's (serde_json). A body that fails to be
// read is the server's (see the header of apibudget.rs): that part of
// `TestAPIDecodeGuardForwardsUncheckedRequests` is not here.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

use http::Request;
use musivum_protocol::Message as _;

use super::*;

const TEST_API_BODY_LIMIT: i64 = 10 << 20;

// serveGuarded runs the decode guard and reports the body that reached the
// next handler, or None when the guard rejected the request.
fn serve_guarded(
    path: &str,
    content_type: &str,
    body: &[u8],
) -> (Option<Response<Vec<u8>>>, Option<Vec<u8>>) {
    let req = Request::post(path)
        .header("Content-Type", content_type)
        .body(())
        .unwrap()
        .into_parts()
        .0;
    let guard = new_api_decode_guard(TEST_API_BODY_LIMIT);
    match guard.serve_http(&req, body) {
        Some(res) => (Some(res), None),
        None => (None, Some(body.to_vec())),
    }
}

#[test]
fn test_api_decode_guard_rejects_amplifying_bodies() {
    let js = String::from(r#"{"agents":["#) + &"{},".repeat(2000000) + "{}]}";
    let (res, forwarded) = serve_guarded(
        "/twirp/livekit.RoomService/CreateRoom",
        "application/json",
        js.as_bytes(),
    );
    assert_eq!(None, forwarded);
    let res = res.unwrap();
    assert_eq!(http::StatusCode::BAD_REQUEST, res.status());
    assert!(String::from_utf8_lossy(res.body()).contains(r#""code":"malformed""#));

    // more empty messages than the field budget of the API body limit
    let agents = livekit::message_descriptor("livekit.CreateRoomRequest")
        .get_field_by_name("agents")
        .unwrap()
        .number();
    let bin = [(agents << 3 | 2) as u8, 0].repeat(1500000);
    let (res, forwarded) = serve_guarded(
        "/twirp/livekit.RoomService/CreateRoom",
        "application/protobuf",
        &bin,
    );
    assert_eq!(None, forwarded);
    assert_eq!(http::StatusCode::BAD_REQUEST, res.unwrap().status());
}

#[test]
fn test_api_decode_guard_forwards_large_realistic_bodies() {
    let sids: Vec<String> = (0..100000).map(|i| format!("TR_{i:012}")).collect();
    let msg = livekit::UpdateSubscriptionsRequest {
        room: "room".into(),
        identity: "user".into(),
        track_sids: sids,
        subscribe: true,
        ..Default::default()
    };
    let js = serde_json::to_vec(&msg).unwrap();
    let (_, forwarded) = serve_guarded(
        "/twirp/livekit.RoomService/UpdateSubscriptions",
        "application/json; charset=utf-8",
        &js,
    );
    assert_eq!(Some(js), forwarded);

    let data = livekit::SendDataRequest {
        room: "room".into(),
        data: vec![0; TEST_API_BODY_LIMIT as usize - 4096],
        kind: livekit::data_packet::Kind::Reliable as i32,
        ..Default::default()
    };
    let bin = data.encode_to_vec();
    let (_, forwarded) = serve_guarded(
        "/twirp/livekit.RoomService/SendData",
        "application/protobuf",
        &bin,
    );
    assert_eq!(Some(bin), forwarded);
}

// Requests the guard does not check reach Twirp as they were sent, so that
// Twirp answers them as before.
#[test]
fn test_api_decode_guard_forwards_unchecked_requests() {
    let body = String::from(r#"{"agents":["#) + &"{},".repeat(2000000) + "{}]}";
    for (name, path, content_type) in [
        (
            "unknown method",
            "/twirp/livekit.RoomService/NoSuchMethod",
            "application/json",
        ),
        (
            "unknown service",
            "/twirp/livekit.NoSuchService/CreateRoom",
            "application/json",
        ),
        ("not twirp", "/rtc/validate", "application/json"),
        (
            "unknown content type",
            "/twirp/livekit.RoomService/CreateRoom",
            "text/plain",
        ),
    ] {
        let (_, forwarded) = serve_guarded(path, content_type, body.as_bytes());
        assert_eq!(Some(body.as_bytes().to_vec()), forwarded, "{name}");
        let req = Request::post(path)
            .header("Content-Type", content_type)
            .body(())
            .unwrap()
            .into_parts()
            .0;
        assert!(
            !new_api_decode_guard(TEST_API_BODY_LIMIT).checks(&req),
            "{name}"
        );
    }
}

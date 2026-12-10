// Ported from LiveKit, pkg/utils/protobudget_test.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The JSON is pbjson's (serde_json), whose form is
// protojson's default one; the other forms protojson writes (`UseProtoNames`,
// `UseEnumNumbers`, `EmitUnpopulated`) are written out for two of the messages. prost keeps no
// unknown fields and musivum's JSON decoder refuses them: `TestDecodeBudgetKeepsUnknownFields`
// checks that the budget lets them pass, and that the binary message decodes.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

use super::*;
use crate::protocol::livekit::{self, signal_request};

const TEST_SIGNAL_SIZE_LIMIT: i64 = 2 << 20;

fn signal_request_desc() -> MessageDescriptor {
    livekit::message_descriptor("livekit.SignalRequest")
}

#[test]
fn test_decode_budget_scales_with_size_limit() {
    assert_eq!(
        decodebudget::Proto {
            max_fields: 262144,
            max_depth: 32,
            max_decoded_bytes: 32 << 20
        },
        decode_budget(TEST_SIGNAL_SIZE_LIMIT)
    );
    assert_eq!(
        decode_budget(TEST_SIGNAL_SIZE_LIMIT),
        decode_budget(0),
        "a path without a size limit uses the default signal budget"
    );
    assert_eq!(
        10 * decode_budget(1 << 20).max_fields,
        decode_budget(10 << 20).max_fields
    );
}

// The largest realistic messages pass the budget with half of it to spare, as
// binary and as JSON, and decode unchanged.
#[test]
fn test_decode_budget_accepts_large_realistic_messages() {
    let sdp = "a=candidate:1 1 udp 2122260223 192.0.2.1 61764 typ host generation 0\r\n"
        .repeat((TEST_SIGNAL_SIZE_LIMIT as usize - 4096) / 72);
    let sids: Vec<String> = (0..100000).map(|i| format!("TR_{i:012}")).collect();
    let tracks: Vec<livekit::ParticipantTracks> = (0..2000)
        .map(|i| livekit::ParticipantTracks {
            participant_sid: format!("PA_{i:012}"),
            track_sids: sids[i * 6..i * 6 + 6].to_vec(),
        })
        .collect();
    for (name, msg) in [
        (
            "offer with a 2 MiB SDP",
            signal_request::Message::Offer(livekit::SessionDescription {
                r#type: "offer".into(),
                sdp,
                ..Default::default()
            }),
        ),
        (
            "subscription to 100k tracks",
            signal_request::Message::Subscription(livekit::UpdateSubscription {
                track_sids: sids.clone(),
                subscribe: true,
                ..Default::default()
            }),
        ),
        (
            "sync state for 12k tracks",
            signal_request::Message::SyncState(livekit::SyncState {
                subscription: Some(livekit::UpdateSubscription {
                    track_sids: sids[..12000].to_vec(),
                    subscribe: true,
                    participant_tracks: tracks,
                }),
                track_sids_disabled: sids[..2000].to_vec(),
                ..Default::default()
            }),
        ),
    ] {
        let msg = livekit::SignalRequest { message: Some(msg) };
        let data = msg.encode_to_vec();
        assert!((data.len() as i64) < TEST_SIGNAL_SIZE_LIMIT, "{name}");
        let decoded: livekit::SignalRequest =
            unmarshal_proto_bounded(&data, &signal_request_desc(), TEST_SIGNAL_SIZE_LIMIT).unwrap();
        assert_eq!(msg, decoded, "{name}");

        let js = serde_json::to_vec(&msg).unwrap();
        assert_eq!(
            Ok(()),
            validate_proto_json_bounded(&js, &signal_request_desc(), TEST_SIGNAL_SIZE_LIMIT),
            "{name}"
        );

        // half the budget still accepts it
        let mut half = decode_budget(TEST_SIGNAL_SIZE_LIMIT);
        half.max_fields /= 2;
        half.max_decoded_bytes /= 2;
        assert_eq!(
            Ok(()),
            half.validate(&data, &signal_request_desc()),
            "{name}"
        );
        assert_eq!(
            Ok(()),
            half.validate_proto_json(&js, &signal_request_desc()),
            "{name}"
        );
    }
}

// Empty repeated messages cost 2 bytes each on the wire, but decode to a
// struct each. The message is rejected before any of it is decoded.
#[test]
fn test_decode_budget_rejects_empty_message_amplification() {
    let publish_tracks =
        vec![livekit::TrackPublishedResponse::default(); TEST_SIGNAL_SIZE_LIMIT as usize / 2 - 8];
    let data = livekit::SignalRequest {
        message: Some(signal_request::Message::SyncState(livekit::SyncState {
            publish_tracks,
            ..Default::default()
        })),
    }
    .encode_to_vec();
    assert!(data.len() as i64 <= TEST_SIGNAL_SIZE_LIMIT);
    let res: Result<livekit::SignalRequest, _> =
        unmarshal_proto_bounded(&data, &signal_request_desc(), TEST_SIGNAL_SIZE_LIMIT);
    assert!(matches!(
        res,
        Err(UnmarshalBoundedError::Budget(ERR_MESSAGE_COMPLEXITY))
    ));
}

// Newer clients send fields this server does not know. The budget lets them pass.
#[test]
fn test_decode_budget_keeps_unknown_fields() {
    let mut data = livekit::SignalRequest {
        message: Some(signal_request::Message::Leave(
            livekit::LeaveRequest::default(),
        )),
    }
    .encode_to_vec();
    data.extend([0x82, 0xf1, 0x04]); // the tag of field 10000, bytes
    data.push(19);
    data.extend(b"from a newer client");
    let decoded: livekit::SignalRequest =
        unmarshal_proto_bounded(&data, &signal_request_desc(), TEST_SIGNAL_SIZE_LIMIT).unwrap();
    assert!(matches!(
        decoded.message,
        Some(signal_request::Message::Leave(_))
    ));

    let js =
        br#"{"leave":{"canReconnect":true,"futureField":{"nested":[1,2,3]}},"futureMessage":"x"}"#;
    assert_eq!(
        Ok(()),
        validate_proto_json_bounded(js, &signal_request_desc(), TEST_SIGNAL_SIZE_LIMIT)
    );
}

// API callers and JSON signal clients can send protojson in any form that
// protojson accepts. The budget check accepts each of them.
#[test]
fn test_decode_budget_accepts_proto_json_variants() {
    let create_room = livekit::CreateRoomRequest {
        name: "room".into(),
        empty_timeout: 300,
        max_participants: 50,
        metadata: r#"{"k":"v"}"#.into(),
        egress: Some(livekit::RoomEgress {
            room: Some(livekit::RoomCompositeEgressRequest {
                room_name: "room".into(),
                layout: "grid".into(),
                file_outputs: vec![livekit::EncodedFileOutput {
                    filepath: "out.mp4".into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }),
        agents: vec![livekit::RoomAgentDispatch {
            agent_name: "agent".into(),
            metadata: "m".into(),
            ..Default::default()
        }],
        sync_streams: true,
        ..Default::default()
    };
    let update_participant = livekit::UpdateParticipantRequest {
        room: "room".into(),
        identity: "user".into(),
        attributes: [("a", "1"), ("b", "2")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        permission: Some(livekit::ParticipantPermission {
            can_publish: true,
            can_publish_sources: vec![
                livekit::TrackSource::Camera as i32,
                livekit::TrackSource::Microphone as i32,
            ],
            ..Default::default()
        }),
        ..Default::default()
    };
    let send_data = livekit::SendDataRequest {
        room: "room".into(),
        data: b"payload".to_vec(),
        kind: livekit::data_packet::Kind::Lossy as i32,
        destination_identities: vec!["a".into(), "b".into()],
        ..Default::default()
    };
    let add_track = livekit::SignalRequest {
        message: Some(signal_request::Message::AddTrack(
            livekit::AddTrackRequest {
                cid: "c".into(),
                r#type: livekit::TrackType::Video as i32,
                width: 1280,
                height: 720,
                source: livekit::TrackSource::Camera as i32,
                audio_features: vec![livekit::AudioTrackFeature::TfStereo as i32],
                ..Default::default()
            },
        )),
    };
    let ping = livekit::SignalRequest {
        message: Some(signal_request::Message::Ping(1700000000000)),
    };
    let check = |name: &str, js: &[u8]| {
        let desc = livekit::message_descriptor(name);
        assert_eq!(
            Ok(()),
            validate_proto_json_bounded(js, &desc, TEST_SIGNAL_SIZE_LIMIT),
            "{name}: {}",
            String::from_utf8_lossy(js)
        );
    };
    check(
        "livekit.CreateRoomRequest",
        &serde_json::to_vec(&create_room).unwrap(),
    );
    check(
        "livekit.UpdateParticipantRequest",
        &serde_json::to_vec(&update_participant).unwrap(),
    );
    check(
        "livekit.SendDataRequest",
        &serde_json::to_vec(&send_data).unwrap(),
    );
    check(
        "livekit.SignalRequest",
        &serde_json::to_vec(&add_track).unwrap(),
    );
    check("livekit.SignalRequest", &serde_json::to_vec(&ping).unwrap());
    // the forms protojson writes with its options
    for js in [
        r#"{"room":"room","identity":"user","attributes":{"a":"1","b":"2"},"permission":{"can_publish":true,"can_publish_sources":[1,2]}}"#,
        r#"{"room":"room","identity":"user","metadata":"","permission":{"canSubscribe":false,"canPublish":true,"canPublishData":false,"canPublishSources":["CAMERA","MICROPHONE"],"hidden":false,"recorder":false,"canUpdateMetadata":false,"agent":false,"canSubscribeMetrics":false,"canManageAgentSession":false},"name":"","attributes":{"a":"1","b":"2"}}"#,
    ] {
        check("livekit.UpdateParticipantRequest", js.as_bytes());
    }
    for js in [
        r#"{"add_track":{"cid":"c","type":1,"width":1280,"height":720,"source":1,"audio_features":[10]}}"#,
        r#"{"ping":"1700000000000"}"#,
    ] {
        check("livekit.SignalRequest", js.as_bytes());
    }
    for js in [
        "{}",
        r#"{"name":null,"agents":null,"egress":null}"#,
        r#"{"emptyTimeout":"300","maxParticipants":50}"#,
    ] {
        check("livekit.CreateRoomRequest", js.as_bytes());
    }
}

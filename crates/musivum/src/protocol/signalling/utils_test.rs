// Ported from LiveKit's protocol, signalling/utils_test.go at
// v1.56.1-0.20261208141146-21c02abf2b6c.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Where the original hands `FromProtoSessionDescription`
// a nil description, this hands it the zero description (`unwrap_or_default`), as a caller
// here does (see `utils.rs`); a nil map is an empty one.

use musivum_protocol::Message as _;

use super::*;

#[test]
fn test_session_description_round_trip() {
    // empty
    {
        let pb = to_proto_session_description(SessionDescription::default(), 0, HashMap::new());
        assert!(pb.is_none(), "empty");

        let (sd, id, mid_to_track_id) = from_proto_session_description(&pb.unwrap_or_default());
        assert_eq!(SessionDescription::default(), sd, "empty");
        assert_eq!(0, id, "empty");
        assert!(mid_to_track_id.is_empty(), "empty");
    }

    // offer
    {
        let r#in = SessionDescription {
            r#type: SdpType::Offer,
            sdp: "v=0\r\n".into(),
        };
        let mids = HashMap::from([("0".to_string(), "TR_1".to_string())]);

        let (sd, id, mid_to_track_id) = from_proto_session_description(
            &to_proto_session_description(r#in.clone(), 7, mids.clone()).unwrap(),
        );
        assert_eq!(r#in, sd, "offer");
        assert_eq!(7u32, id, "offer");
        assert_eq!(mids, mid_to_track_id, "offer");
    }
}

#[test]
fn test_from_proto_session_description_empty_sync_state() {
    // field 12 (sync_state) with length 0: a SyncState with no answer and no offer
    let req = livekit::SignalRequest::decode(&[0x62u8, 0x00][..]).unwrap();
    let Some(livekit::signal_request::Message::SyncState(state)) = req.message else {
        panic!("the request is a sync state");
    };

    for pb in [state.answer, state.offer] {
        assert!(pb.is_none());
        let (sd, id, mid_to_track_id) = from_proto_session_description(&pb.unwrap_or_default());
        assert_eq!(SessionDescription::default(), sd);
        assert_eq!(0, id);
        assert!(mid_to_track_id.is_empty());
    }
}

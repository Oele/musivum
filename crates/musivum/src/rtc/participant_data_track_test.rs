// Ported from LiveKit, pkg/rtc/participant_data_track_test.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the subtests are blocks that carry their names in the
// messages of their assertions. Upstream added this file after v1.13.11, with the fix it
// tests. `p.params.EnableDataTracks = true`, set after the participant is made upstream, is
// an option of `new_participant_for_test_with_opts` (participant_internal_test.rs), which
// makes the participant of `newParticipantForTest` here.
// Has upstream's fixes after v1.13.11: 84aae1d10 (livekit/livekit#5163).

use super::*;
use crate::rtc::participant::participant_internal_test::{
    ParticipantOpts, fake_sink, new_participant_for_test_with_opts, signal_response,
};
use crate::rtc::participant_data_blob_handler::participant_data_blob_handler_test::last_request_response;

// newParticipantForTest("test") with p.params.EnableDataTracks = true
fn new_data_track_participant_for_test() -> Arc<ParticipantImpl> {
    new_participant_for_test_with_opts(
        "test",
        Some(ParticipantOpts {
            enable_data_tracks: true,
            ..Default::default()
        }),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unpublish_data_track_rejects_invalid_handle() {
    for (name, handle) in [
        ("handle wraps to published track", 65537),
        ("zero handle", 0),
        ("first out-of-range handle", 65536),
        ("maximum uint32 handle", !0u32),
    ] {
        let p = new_data_track_participant_for_test();
        let sink = fake_sink(&p);

        p.handle_publish_data_track_request(&livekit::PublishDataTrackRequest {
            pub_handle: 1,
            name: "test-track".to_string(),
            ..Default::default()
        });
        assert!(
            p.up_data_track_manager
                .get_published_data_track(1)
                .is_some(),
            "{name}"
        );
        assert_eq!(1, sink.write_message_call_count(), "{name}");

        p.handle_unpublish_data_track_request(&livekit::UnpublishDataTrackRequest {
            pub_handle: handle,
        });

        assert_eq!(2, sink.write_message_call_count(), "{name}");
        let response = match signal_response(sink.write_message_args_for_call(1)).message {
            Some(livekit::signal_response::Message::RequestResponse(rr)) => Some(rr),
            _ => None,
        };
        assert!(
            response.is_some(),
            "{name}: expected INVALID_HANDLE request response for handle {handle}"
        );
        if let Some(response) = response {
            assert_eq!(
                livekit::request_response::Reason::InvalidHandle,
                response.reason(),
                "{name}"
            );
        }
        assert!(
            p.up_data_track_manager
                .get_published_data_track(1)
                .is_some(),
            "{name}: published track must remain after handle {handle}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_publish_data_track_rejects_invalid_handle() {
    for handle in [0, 65536, 65537, !0u32] {
        let p = new_data_track_participant_for_test();
        let sink = fake_sink(&p);

        p.handle_publish_data_track_request(&livekit::PublishDataTrackRequest {
            pub_handle: handle,
            name: "test-track".to_string(),
            ..Default::default()
        });

        assert_eq!(1, sink.write_message_call_count(), "{handle}");
        let response = last_request_response(&sink, 0);
        assert_eq!(
            livekit::request_response::Reason::InvalidHandle,
            response.reason(),
            "{handle}"
        );
        assert!(
            p.up_data_track_manager
                .get_published_data_tracks()
                .is_empty(),
            "{handle}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_valid_handles() {
    for handle in [1, 32768, 65535u32] {
        let p = new_data_track_participant_for_test();
        let sink = fake_sink(&p);

        p.handle_publish_data_track_request(&livekit::PublishDataTrackRequest {
            pub_handle: handle,
            name: "test-track".to_string(),
            ..Default::default()
        });

        assert!(
            p.up_data_track_manager
                .get_published_data_track(handle as u16)
                .is_some(),
            "{handle}"
        );
        assert_eq!(1, sink.write_message_call_count(), "{handle}");
        assert!(
            matches!(
                signal_response(sink.write_message_args_for_call(0)).message,
                Some(livekit::signal_response::Message::PublishDataTrackResponse(
                    _
                ))
            ),
            "{handle}"
        );

        p.handle_unpublish_data_track_request(&livekit::UnpublishDataTrackRequest {
            pub_handle: handle,
        });

        assert!(
            p.up_data_track_manager
                .get_published_data_tracks()
                .is_empty(),
            "{handle}"
        );
        assert_eq!(2, sink.write_message_call_count(), "{handle}");
        assert!(
            matches!(
                signal_response(sink.write_message_args_for_call(1)).message,
                Some(livekit::signal_response::Message::UnpublishDataTrackResponse(_))
            ),
            "{handle}"
        );
    }
}

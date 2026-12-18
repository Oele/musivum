// Ported from LiveKit, pkg/rtc/participant_data_track_test.go at v1.14.1.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the subtests are blocks that carry their names in the
// messages of their assertions. `p.params.EnableDataTracks = true`, set after the
// participant is made upstream, is an option of `new_participant_for_test_with_opts`
// (participant_internal_test.rs), which makes the participant of `newParticipantForTest`
// here. The room of a test is that of room_test.rs. `TestDataTrackDemandResentOnResume`
// calls `NotifySubscriptionNode` on the interface the data track manager gives, where the
// original asserts the type behind it first. The last test is new; like upstream's, it
// counts the responses without the demand updates, which are written asynchronously.

use super::*;
use crate::routing::FakeMessageSink;
use crate::rtc::participant::participant_internal_test::{
    ParticipantOpts, fake_sink, new_participant_for_test_with_opts, signal_response,
};
use crate::rtc::participant_data_blob_handler::participant_data_blob_handler_test::last_request_response;
use crate::rtc::room::room_test::{TestRoomOpts, ice_servers_for_room, new_room_with_participants};
use crate::rtc::{ParticipantOptions, Room};
use crate::testutils::eventually_async;

// newParticipantForTest(identity) with p.params.EnableDataTracks = true
fn new_data_track_participant_for_test(identity: &str) -> Arc<ParticipantImpl> {
    new_participant_for_test_with_opts(
        identity,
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
        let p = new_data_track_participant_for_test("test");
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
        assert_eq!(1, signal_responses_except_demand(&sink).len(), "{name}");

        p.handle_unpublish_data_track_request(&livekit::UnpublishDataTrackRequest {
            pub_handle: handle,
        });

        let responses = signal_responses_except_demand(&sink);
        assert_eq!(2, responses.len(), "{name}");
        let response = match responses[1].message.clone() {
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
        let p = new_data_track_participant_for_test("test");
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
        let p = new_data_track_participant_for_test("test");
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
        let responses = signal_responses_except_demand(&sink);
        assert_eq!(1, responses.len(), "{handle}");
        assert!(
            matches!(
                responses[0].message,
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
        let responses = signal_responses_except_demand(&sink);
        assert_eq!(2, responses.len(), "{handle}");
        assert!(
            matches!(
                responses[1].message,
                Some(livekit::signal_response::Message::UnpublishDataTrackResponse(_))
            ),
            "{handle}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_removed_from_room_when_publisher_closes() {
    type Close = fn(&Room, &Arc<ParticipantImpl>);
    let tests: [(&str, Close); 2] = [
        ("room removes participant", |rm, p| {
            rm.remove_participant(
                &p.identity(),
                &p.id(),
                types::ParticipantCloseReason::ServiceRequestRemoveParticipant,
            );
        }),
        // as on a peer connection disconnect timeout or a full reconnect, the room removes
        // the participant after it is closed
        ("participant closes itself", |_rm, p| {
            let _ = p.close(
                true,
                types::ParticipantCloseReason::PeerConnectionDisconnected,
                false,
            );
        }),
    ];
    for (name, close) in tests {
        let rm = new_room_with_participants(TestRoomOpts {
            num: 0,
            ..Default::default()
        });
        let p = new_data_track_participant_for_test("pub");
        p.set_listener(Some(rm.local_participant_listener()));
        assert_eq!(
            Ok(()),
            rm.join(
                p.clone(),
                None,
                Some(ParticipantOptions::default()),
                &ice_servers_for_room()
            ),
            "{name}"
        );

        p.handle_publish_data_track_request(&livekit::PublishDataTrackRequest {
            pub_handle: 1,
            name: "test-track".to_string(),
            ..Default::default()
        });
        let dt = p.up_data_track_manager.get_published_data_track(1);
        assert!(dt.is_some(), "{name}");
        let dt = dt.unwrap();
        assert!(
            rm.track_manager.get_data_track_info(&dt.id()).is_some(),
            "{name}"
        );

        // subscribers learn of the removal through this notifier
        let removed = Arc::new(crate::go::atomic::Bool::default());
        rm.track_manager
            .get_or_create_track_remove_notifier(&dt.id())
            .add_observer("sub", {
                let removed = removed.clone();
                move || removed.store(true)
            });

        close(&rm, &p);

        eventually_async(
            || rm.get_participant(&"pub".into()).is_none(),
            std::time::Duration::from_secs(2),
            std::time::Duration::from_millis(10),
        )
        .await;
        assert!(
            rm.track_manager.get_data_track_info(&dt.id()).is_none(),
            "{name}: data track left in the room"
        );
        eventually_async(
            || removed.load(),
            std::time::Duration::from_secs(2),
            std::time::Duration::from_millis(10),
        )
        .await; // subscribers not notified of the removal
    }
}

// signalResponsesExceptDemand returns the signal responses written to sink, without the
// data track demand updates, which are written asynchronously.
fn signal_responses_except_demand(sink: &FakeMessageSink) -> Vec<livekit::SignalResponse> {
    let mut responses = Vec::new();
    for i in 0..sink.write_message_call_count() {
        let res = signal_response(sink.write_message_args_for_call(i));
        if !matches!(
            res.message,
            Some(livekit::signal_response::Message::DataTrackDemandUpdate(_))
        ) {
            responses.push(res);
        }
    }
    responses
}

fn data_track_demand_updates(sink: &FakeMessageSink) -> Vec<livekit::DataTrackDemandUpdate> {
    let mut updates = Vec::new();
    for i in 0..sink.write_message_call_count() {
        if let Some(livekit::signal_response::Message::DataTrackDemandUpdate(update)) =
            signal_response(sink.write_message_args_for_call(i)).message
        {
            updates.push(update);
        }
    }
    updates
}

// A demand update written while a resumed signal connection waits for its handshake is
// dropped, so the connection repeats the demand once it opens.
#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_demand_resent_on_resume() {
    let p = new_data_track_participant_for_test("test");
    let sink = fake_sink(&p);

    p.handle_publish_data_track_request(&livekit::PublishDataTrackRequest {
        pub_handle: 1,
        name: "test-track".to_string(),
        ..Default::default()
    });
    eventually_async(
        || data_track_demand_updates(&sink).len() == 1,
        std::time::Duration::from_secs(1),
        std::time::Duration::from_millis(10),
    )
    .await;
    assert!(!data_track_demand_updates(&sink)[0].has_subscribers);

    let resumed = Arc::new(FakeMessageSink::default());
    p.swap_response_sink(Some(resumed.clone()), types::SignallingCloseReason::Resume);
    assert!(p.signaller.handshake_pending());

    // `.(*DataTrack)`: see the header
    let dt = p.up_data_track_manager.get_published_data_track(1).unwrap();
    dt.notify_subscription_node(&"nodeB".into(), true);
    // dropped: the resumed connection has not opened
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(data_track_demand_updates(&resumed).is_empty());

    p.signaller.open_handshake();
    eventually_async(
        || {
            let updates = data_track_demand_updates(&resumed);
            updates.len() == 1 && updates[0].pub_handle == 1 && updates[0].has_subscribers
        },
        std::time::Duration::from_secs(1),
        std::time::Duration::from_millis(10),
    )
    .await;
}

// New for musivum: upstream bounds a data track's description since 042900449
// (livekit/livekit#5335) without a test of it.
#[tokio::test(flavor = "multi_thread")]
async fn test_publish_data_track_description_limits() {
    let schema = |name: String| livekit::DataTrackSchemaId {
        name,
        ..Default::default()
    };
    let custom_encoding = |custom: String| livekit::DataTrackFrameEncoding {
        value: Some(livekit::data_track_frame_encoding::Value::Custom(custom)),
    };
    for (name, req, accepted) in [
        (
            "schema name at the bound",
            livekit::PublishDataTrackRequest {
                schema: Some(schema("s".repeat(limits::MAX_IDENTIFIER_LENGTH))),
                ..Default::default()
            },
            true,
        ),
        (
            "schema name over the bound",
            livekit::PublishDataTrackRequest {
                schema: Some(schema("s".repeat(limits::MAX_IDENTIFIER_LENGTH + 1))),
                ..Default::default()
            },
            false,
        ),
        (
            "description over the bound",
            livekit::PublishDataTrackRequest {
                frame_encoding: Some(custom_encoding(
                    "e".repeat(limits::MAX_DATA_TRACK_DESCRIPTION_SIZE),
                )),
                ..Default::default()
            },
            false,
        ),
    ] {
        let p = new_data_track_participant_for_test("test");
        let sink = fake_sink(&p);

        p.handle_publish_data_track_request(&livekit::PublishDataTrackRequest {
            pub_handle: 1,
            name: "test-track".to_string(),
            ..req
        });

        assert_eq!(1, signal_responses_except_demand(&sink).len(), "{name}");
        assert_eq!(
            accepted,
            p.up_data_track_manager
                .get_published_data_track(1)
                .is_some(),
            "{name}"
        );
        if !accepted {
            let response = last_request_response(&sink, 0);
            assert_eq!(
                livekit::request_response::Reason::InvalidRequest,
                response.reason(),
                "{name}"
            );
            assert_eq!(
                "data track description exceeds limits", response.message,
                "{name}"
            );
        }
    }
}

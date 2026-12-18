// Ported from LiveKit, pkg/rtc/mediatrack_test.go at v1.14.1.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the subtests of `TestGetQualityForDimension` and
// `TestMediaTrackSubscriptionsResumeSeedsDownTrack` are blocks that carry their names in the
// assertion messages. The tests after the seven of the original here are new for Musivum,
// and say so.
// - `revokeTestParticipant` and `revokeTestSubscribedTrack`, which embed the interfaces, are
//   the fakes given the answers the originals define. `BenchmarkMediaTrackReceiver...` is
//   left out, as a benchmark.
// - `TestUpdateVideoSize` sets up the receiver and updates the sizes on the track's
//   `media_track_receiver()`, which `MediaTrack` embeds upstream; the lock is tried with
//   `try_write` from a thread of its own, as the original tries it from a goroutine.
// - `TestClearAllReceiversClosesPrimaryREDSubscribers` makes the receiver
//   with `MediaTrackReceiver::new` and gives it the RED receiver with `setup_receiver`; the
//   down track gets the buffer factory and the pacer that Rust's parameters require.
//   `TestConcurrentMediaSubscriberDoesNotCreateDuplicateDownTrack` takes the subscriber of
//   the helpers of wrappedreceiver_test.rs, which has what a down track is made with; its
//   channels are a flag with a condition variable, and the second call of the transport's
//   stub fails the test, as closing the closed channel panics in the original. The four
//   tests of a failed bind (`TestFailedMediaBind*`, with `unboundAudioTrack`) test a fix of
//   participant.go and are in participant_internal_test.rs (see at their place).
// - `TestMediaTrackSubscriptionsResumeSeedsDownTrack`: the two peer connections are Musivum's
//   own, each on a node on the loopback interface (a free port of 39100..=39499), where the
//   original's are pion's on its virtual network; `SignalPair` is `signal_resume_pair`. The
//   sender's buffer factory is the `BufferFactorySink` the transport gives a connection, and
//   the client's `OnTrack` with its `ReadRTP` loop is a packet sink that records the sequence
//   numbers. A source keeps its mock media track (`ResumeSource`), which the subscriptions
//   hold weakly here; the fake receiver is its own RED and primary receiver through a weak
//   reference. The reporter is left out, as everywhere. `require.Same` of the two forwarder
//   states is an equality of the values, which are not pointers here.

use std::any::Any;
use std::time::Duration as StdDuration;

use parking_lot::Mutex as PlMutex;

use super::*;
use crate::mediatransportutil::codec;
use crate::protocol::logger;
use crate::rtc::DummyReceiver;
use crate::rtc::types::MediaTrack as _;
use crate::rtc::types::Participant as _;
use crate::rtc::{
    ALLOWED_SUBSCRIBERS_MAP_THRESHOLD, MediaTrackSubscriptions, MediaTrackSubscriptionsParams,
    SimulcastReceiver, WrappedReceiver, WrappedReceiverParams, build_allowed_subscriber_set,
};
use crate::sfu::buffer::BufferPacketType;
use crate::testutils::eventually_async;
use crate::webrtc::peerconnection::{
    Configuration, MediaEngine, Node, NodeConfig, PeerConnection, PeerConnectionState,
    RtpTransceiverDirection, RtpTransceiverInit, UdpPorts, register_codec,
};

#[test]
fn test_track_info() {
    // ensures that persisted trackinfo is being returned
    let ti = livekit::TrackInfo {
        sid: "testsid".to_string(),
        name: "testtrack".to_string(),
        source: livekit::TrackSource::ScreenShare as i32,
        r#type: livekit::TrackType::Video as i32,
        simulcast: false,
        width: 100,
        height: 80,
        muted: true,
        ..Default::default()
    };

    let mt = MediaTrack::new(MediaTrackParams::default(), &ti);
    let out_info = mt.to_proto();
    assert_eq!(ti.muted, out_info.muted);
    assert_eq!(ti.name, out_info.name);
    assert_eq!(ti.name, mt.name());
    assert_eq!(livekit::TrackId::from(ti.sid.as_str()), mt.id());
    assert_eq!(ti.r#type, out_info.r#type);
    assert_eq!(ti.r#type(), mt.kind());
    assert_eq!(ti.source, out_info.source);
    assert_eq!(ti.width, out_info.width);
    assert_eq!(ti.height, out_info.height);
    assert_eq!(ti.simulcast, out_info.simulcast);
}

fn video_layer(quality: livekit::VideoQuality, width: u32, height: u32) -> livekit::VideoLayer {
    livekit::VideoLayer {
        quality: quality as i32,
        width,
        height,
        ..Default::default()
    }
}

#[test]
fn test_get_quality_for_dimension() {
    use livekit::VideoQuality::{High, Low, Medium};
    use mime::MimeType::{H264, Vp8};

    {
        let name = "landscape source";
        let mt = MediaTrack::new(
            MediaTrackParams {
                logger: logger::get_logger(),
                ..Default::default()
            },
            &livekit::TrackInfo {
                r#type: livekit::TrackType::Video as i32,
                width: 1080,
                height: 720,
                ..Default::default()
            },
        );

        assert_eq!(Low, mt.get_quality_for_dimension(Vp8, 120, 120), "{name}");
        assert_eq!(Low, mt.get_quality_for_dimension(Vp8, 300, 200), "{name}");
        assert_eq!(
            Medium,
            mt.get_quality_for_dimension(Vp8, 200, 250),
            "{name}"
        );
        assert_eq!(High, mt.get_quality_for_dimension(Vp8, 700, 480), "{name}");
        assert_eq!(High, mt.get_quality_for_dimension(Vp8, 500, 1000), "{name}");
    }

    {
        let name = "portrait source";
        let mt = MediaTrack::new(
            MediaTrackParams {
                logger: logger::get_logger(),
                ..Default::default()
            },
            &livekit::TrackInfo {
                r#type: livekit::TrackType::Video as i32,
                width: 540,
                height: 960,
                ..Default::default()
            },
        );

        assert_eq!(Low, mt.get_quality_for_dimension(Vp8, 200, 400), "{name}");
        assert_eq!(
            Medium,
            mt.get_quality_for_dimension(Vp8, 400, 400),
            "{name}"
        );
        assert_eq!(
            Medium,
            mt.get_quality_for_dimension(Vp8, 400, 700),
            "{name}"
        );
        assert_eq!(High, mt.get_quality_for_dimension(Vp8, 600, 900), "{name}");
    }

    {
        let name = "layers provided";
        let mt = MediaTrack::new(
            MediaTrackParams {
                logger: logger::get_logger(),
                ..Default::default()
            },
            &livekit::TrackInfo {
                r#type: livekit::TrackType::Video as i32,
                width: 1080,
                height: 720,
                codecs: vec![livekit::SimulcastCodecInfo {
                    mime_type: H264.to_string(),
                    layers: vec![
                        video_layer(Low, 480, 270),
                        video_layer(Medium, 960, 540),
                        video_layer(High, 1080, 720),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            },
        );

        assert_eq!(Low, mt.get_quality_for_dimension(H264, 120, 120), "{name}");
        assert_eq!(Low, mt.get_quality_for_dimension(H264, 300, 300), "{name}");
        assert_eq!(
            Medium,
            mt.get_quality_for_dimension(H264, 800, 500),
            "{name}"
        );
        assert_eq!(
            High,
            mt.get_quality_for_dimension(H264, 1000, 700),
            "{name}"
        );
    }

    {
        let name = "highest layer with smallest dimensions";
        let mut mt = MediaTrack::new(
            MediaTrackParams {
                logger: logger::get_logger(),
                ..Default::default()
            },
            &livekit::TrackInfo {
                r#type: livekit::TrackType::Video as i32,
                width: 1080,
                height: 720,
                codecs: vec![livekit::SimulcastCodecInfo {
                    mime_type: H264.to_string(),
                    layers: vec![
                        video_layer(Low, 480, 270),
                        video_layer(Medium, 1080, 720),
                        video_layer(High, 1080, 720),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            },
        );

        assert_eq!(Low, mt.get_quality_for_dimension(H264, 120, 120), "{name}");
        assert_eq!(Low, mt.get_quality_for_dimension(H264, 300, 300), "{name}");
        assert_eq!(High, mt.get_quality_for_dimension(H264, 800, 500), "{name}");
        assert_eq!(
            High,
            mt.get_quality_for_dimension(H264, 1000, 700),
            "{name}"
        );
        assert_eq!(
            High,
            mt.get_quality_for_dimension(H264, 1200, 800),
            "{name}"
        );

        mt = MediaTrack::new(
            MediaTrackParams {
                logger: logger::get_logger(),
                ..Default::default()
            },
            &livekit::TrackInfo {
                r#type: livekit::TrackType::Video as i32,
                width: 1080,
                height: 720,
                codecs: vec![livekit::SimulcastCodecInfo {
                    mime_type: H264.to_string(),
                    layers: vec![
                        video_layer(Low, 480, 270),
                        video_layer(Medium, 480, 270),
                        video_layer(High, 1080, 720),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            },
        );

        assert_eq!(
            Medium,
            mt.get_quality_for_dimension(H264, 120, 120),
            "{name}"
        );
        assert_eq!(
            Medium,
            mt.get_quality_for_dimension(H264, 300, 300),
            "{name}"
        );
        assert_eq!(High, mt.get_quality_for_dimension(H264, 800, 500), "{name}");
        assert_eq!(
            High,
            mt.get_quality_for_dimension(H264, 1000, 700),
            "{name}"
        );
        assert_eq!(
            High,
            mt.get_quality_for_dimension(H264, 1200, 800),
            "{name}"
        );
    }
}

// `revokeTestParticipant` and `revokeTestSubscribedTrack` embed the interface and define only
// what the tests call: here they are the fakes, given those answers.
fn revoke_test_participant(
    id: &str,
    identity: &str,
    is_recorder: bool,
) -> Arc<types::FakeLocalParticipant> {
    let p = Arc::new(types::FakeLocalParticipant::default());
    p.id_returns(id.into());
    p.identity_returns(identity.into());
    p.is_recorder_returns(is_recorder);
    p
}

fn revoke_test_subscribed_track(
    subscriber: Arc<types::FakeLocalParticipant>,
) -> Arc<types::FakeSubscribedTrack> {
    let s = Arc::new(types::FakeSubscribedTrack::default());
    s.subscriber_id_returns(types::Participant::id(&*subscriber));
    s.subscriber_identity_returns(types::Participant::identity(&*subscriber));
    s.subscriber_returns(subscriber);
    s.down_track_returns(None);
    s
}

fn insert_subscribed_track(
    mtr: &MediaTrackReceiver,
    id: &str,
    st: Arc<types::FakeSubscribedTrack>,
) {
    mtr.media_track_subscriptions()
        .subscribed_tracks_mu
        .write()
        .subscribed_tracks
        .insert(id.into(), st);
}

// The receiver is not given the media track the original makes for it
// (`MediaTrack: NewMediaTrack(...)`): nothing these tests call reaches it.
fn new_test_media_track_receiver_with_subscribers(
    n: usize,
    include_recorder: bool,
) -> Arc<MediaTrackReceiver> {
    let mtr = MediaTrackReceiver::new(
        MediaTrackReceiverParams {
            logger: logger::get_logger(),
            ..Default::default()
        },
        &livekit::TrackInfo {
            sid: "TR_test".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        },
    );
    for i in 0..n {
        let id = format!("PA_{i:04}");
        let identity = format!("sub_{i:04}");
        insert_subscribed_track(
            &mtr,
            &id,
            revoke_test_subscribed_track(revoke_test_participant(&id, &identity, false)),
        );
    }
    if include_recorder {
        insert_subscribed_track(
            &mtr,
            "PA_rec",
            revoke_test_subscribed_track(revoke_test_participant("PA_rec", "rec", true)),
        );
    }
    mtr
}

fn new_test_allowed_subscriber_identities(n: usize) -> Vec<livekit::ParticipantIdentity> {
    let mut allowed = Vec::with_capacity(n);
    for i in 0..n {
        allowed.push(livekit::ParticipantIdentity::from(format!("sub_{i:04}")));
    }
    allowed
}

fn identities(ids: &[&str]) -> Vec<livekit::ParticipantIdentity> {
    ids.iter().map(|&id| id.into()).collect()
}

// `require.ElementsMatch`
fn assert_elements_match(
    expected: &[livekit::ParticipantIdentity],
    actual: &[livekit::ParticipantIdentity],
    name: &str,
) {
    let mut expected = expected.to_vec();
    let mut actual = actual.to_vec();
    expected.sort();
    actual.sort();
    assert_eq!(expected, actual, "{name}");
}

#[test]
fn test_media_track_receiver_revoke_disallowed_subscribers() {
    {
        let name = "empty subscribers";
        let mtr = new_test_media_track_receiver_with_subscribers(0, false);
        let revoked = mtr.revoke_disallowed_subscribers(&identities(&["sub_0000"]));
        assert!(revoked.is_empty(), "{name}");
    }

    {
        let name = "single subscriber with large allowlist";
        let allowed = new_test_allowed_subscriber_identities(15);
        let mtr = new_test_media_track_receiver_with_subscribers(1, false);
        assert!(
            mtr.revoke_disallowed_subscribers(&allowed).is_empty(),
            "{name}"
        );

        let disallowed_mtr = new_test_media_track_receiver_with_subscribers(0, false);
        insert_subscribed_track(
            &disallowed_mtr,
            "PA_9999",
            revoke_test_subscribed_track(revoke_test_participant("PA_9999", "sub_9999", false)),
        );
        assert_eq!(
            identities(&["sub_9999"]),
            disallowed_mtr.revoke_disallowed_subscribers(&allowed),
            "{name}"
        );
    }

    {
        let name = "small allowlist and exempt recorder";
        let mtr = new_test_media_track_receiver_with_subscribers(2, true);
        let revoked = mtr.revoke_disallowed_subscribers(&identities(&["sub_0000"]));
        assert_eq!(identities(&["sub_0001"]), revoked, "{name}");
    }

    {
        let name = "non-nil empty allowlist revokes all non-exempt";
        let mtr = new_test_media_track_receiver_with_subscribers(3, true);
        let revoked = mtr.revoke_disallowed_subscribers(&[]);
        assert_elements_match(
            &identities(&["sub_0000", "sub_0001", "sub_0002"]),
            &revoked,
            name,
        );
    }

    {
        let name = "threshold boundary and duplicate allowlist entries";
        let above = new_test_allowed_subscriber_identities(ALLOWED_SUBSCRIBERS_MAP_THRESHOLD + 1);
        assert!(build_allowed_subscriber_set(0, &above).is_none(), "{name}");
        assert!(build_allowed_subscriber_set(1, &above).is_none(), "{name}");
        assert!(
            build_allowed_subscriber_set(
                2,
                &new_test_allowed_subscriber_identities(ALLOWED_SUBSCRIBERS_MAP_THRESHOLD)
            )
            .is_none(),
            "{name}"
        );
        assert!(build_allowed_subscriber_set(2, &above).is_some(), "{name}");

        let mtr = new_test_media_track_receiver_with_subscribers(10, true);
        let mut at_threshold =
            new_test_allowed_subscriber_identities(ALLOWED_SUBSCRIBERS_MAP_THRESHOLD - 1);
        at_threshold.push("sub_0000".into());
        assert_eq!(
            ALLOWED_SUBSCRIBERS_MAP_THRESHOLD,
            at_threshold.len(),
            "{name}"
        );
        assert_elements_match(
            &identities(&["sub_0007", "sub_0008", "sub_0009"]),
            &mtr.revoke_disallowed_subscribers(&at_threshold),
            name,
        );

        let above_threshold =
            new_test_allowed_subscriber_identities(ALLOWED_SUBSCRIBERS_MAP_THRESHOLD + 1);
        assert_eq!(
            identities(&["sub_0009"]),
            mtr.revoke_disallowed_subscribers(&above_threshold),
            "{name}"
        );
    }

    {
        let name = "large allowlist above map threshold and all allowed";
        let mtr = new_test_media_track_receiver_with_subscribers(20, true);
        let revoked =
            mtr.revoke_disallowed_subscribers(&new_test_allowed_subscriber_identities(15));
        let expected = identities(&["sub_0015", "sub_0016", "sub_0017", "sub_0018", "sub_0019"]);
        assert_elements_match(&expected, &revoked, name);

        let no_op_mtr = new_test_media_track_receiver_with_subscribers(15, true);
        assert!(
            no_op_mtr
                .revoke_disallowed_subscribers(&new_test_allowed_subscriber_identities(15))
                .is_empty(),
            "{name}"
        );
    }
}

// Not here: `BenchmarkMediaTrackReceiverRevokeDisallowedSubscribers`, a benchmark.

#[test]
fn test_update_video_size() {
    let new_track = || {
        MediaTrack::new(
            MediaTrackParams {
                logger: logger::get_logger(),
                participant_id: Some(Arc::new(|| "PA_test".into())),
                telemetry_listener: Some(Arc::new(|| {
                    Arc::new(types::NullParticipantTelemetryListener {})
                })),
                ..Default::default()
            },
            &livekit::TrackInfo {
                r#type: livekit::TrackType::Video as i32,
                source: livekit::TrackSource::ScreenShare as i32,
                width: 1920,
                height: 1080,
                layers: vec![
                    video_layer(livekit::VideoQuality::Low, 960, 540),
                    video_layer(livekit::VideoQuality::High, 1920, 1080),
                ],
                codecs: vec![livekit::SimulcastCodecInfo {
                    mime_type: mime::MimeType::Vp8.to_string(),
                    layers: vec![
                        video_layer(livekit::VideoQuality::Low, 960, 540),
                        video_layer(livekit::VideoQuality::High, 1920, 1080),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
    };

    let setup_receiver = |mt: &MediaTrack, sizes: Vec<codec::VideoSize>| {
        let receiver = Arc::new(sfu::FakeTrackReceiver::default());
        receiver.mime_returns(mime::MimeType::Vp8);
        receiver.video_sizes_returns(sizes);
        mt.media_track_receiver()
            .setup_receiver(receiver.clone(), 0, "");
        receiver
    };
    let size = |width: u32, height: u32| codec::VideoSize { width, height };

    {
        let name = "measured sizes replace the announced ones";
        let mt = new_track();
        assert_eq!(
            livekit::VideoQuality::Low,
            mt.get_quality_for_dimension(mime::MimeType::Vp8, 889, 500),
            "{name}"
        );

        setup_receiver(&mt, vec![size(834, 407), size(1668, 814)]);

        mt.media_track_receiver()
            .update_video_size(mime::MimeType::Vp8);

        let info = mt.to_proto();
        assert_eq!(1668, info.width, "{name}");
        assert_eq!(814, info.height, "{name}");
        assert_eq!(834, info.codecs[0].layers[0].width, "{name}");
        assert_eq!(407, info.codecs[0].layers[0].height, "{name}");
        assert_eq!(834, info.layers[0].width, "{name}");
        assert_eq!(407, info.layers[0].height, "{name}");
        assert_eq!(1668, info.layers[1].width, "{name}");
        assert_eq!(814, info.layers[1].height, "{name}");
        assert_eq!(
            livekit::VideoQuality::Medium,
            mt.get_quality_for_dimension(mime::MimeType::Vp8, 889, 500),
            "{name}"
        );
    }

    {
        let name = "fewer measured sizes than announced layers change nothing";
        let mt = new_track();

        setup_receiver(&mt, vec![size(834, 407)]);

        mt.media_track_receiver()
            .update_video_size(mime::MimeType::Vp8);

        let info = mt.to_proto();
        assert_eq!(1920, info.width, "{name}");
        assert_eq!(1080, info.height, "{name}");
        assert_eq!(960, info.codecs[0].layers[0].width, "{name}");
        assert_eq!(540, info.codecs[0].layers[0].height, "{name}");
    }

    {
        let name = "the receiver sizes are read while holding the track lock";
        let mt = new_track();
        let receiver = setup_receiver(&mt, vec![size(834, 407), size(1668, 814)]);
        let lock_held = Arc::new(atomic::Bool::new(false));
        {
            // the stub holds the receiver weakly: the fake keeps its stubs
            let mtr = Arc::downgrade(mt.media_track_receiver());
            let lock_held = lock_held.clone();
            receiver.video_sizes_calls(move || {
                let mtr = mtr.upgrade().expect("the track is there");
                // from another thread, as the original does for its lock detector
                let acquired = std::thread::scope(|s| {
                    s.spawn(|| mtr.lock.try_write().is_some()).join().unwrap()
                });
                lock_held.store(!acquired);
                vec![
                    codec::VideoSize {
                        width: 834,
                        height: 407,
                    },
                    codec::VideoSize {
                        width: 1668,
                        height: 814,
                    },
                ]
            });
        }

        mt.media_track_receiver()
            .update_video_size(mime::MimeType::Vp8);

        assert!(lock_held.load(), "{name}");
    }

    {
        let name = "an unknown codec changes nothing";
        let mt = new_track();
        setup_receiver(&mt, vec![size(834, 407), size(1668, 814)]);

        mt.media_track_receiver()
            .update_video_size(mime::MimeType::Vp9);

        assert_eq!(960, mt.to_proto().codecs[0].layers[0].width, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_clear_all_receivers_closes_primary_red_subscribers() {
    let receiver = crate::rtc::wrappedreceiver::wrappedreceiver_test::receiver(
        &crate::protocol::codecs::OPUS_CODEC_PARAMETERS,
    );
    receiver.track_id_returns("track".into());
    let listener: Arc<dyn sfu::DownTrackListener> = Arc::new(sfu::FakeDownTrackListener::default());
    let down = sfu::DownTrack::new(sfu::DownTrackParams {
        codecs: vec![crate::protocol::codecs::OPUS_CODEC_PARAMETERS.clone()],
        bindable_codecs: Vec::new(),
        is_encrypted: false,
        source: Default::default(),
        receiver: receiver.clone(),
        buffer_factory: buffer::FactoryOfBufferFactory::new(500, 500).create_buffer_factory(),
        sub_id: Default::default(),
        stream_id: String::new(),
        max_track: 0,
        playout_delay_limit: None,
        pacer: sfu::pacer::PassThrough::new(logger::get_logger(), None),
        logger: logger::get_logger(),
        trailer: Default::default(),
        rtcp_writer: None,
        disable_sender_report_pass_through: false,
        supports_codec_change: false,
        strip_packet_trailer: false,
        disable_blank_video_frames: false,
        enable_start_at_desired_quality: false,
        rtx_budget: Default::default(),
        enable_flex_fec: false,
        on_fec_sent: None,
        listener: Arc::downgrade(&listener),
    })
    .unwrap();
    // `defer down.CloseWithFlush(false, true)`
    struct CloseDown(Arc<sfu::DownTrack>);
    impl Drop for CloseDown {
        fn drop(&mut self) {
            self.0.close_with_flush(false, true);
        }
    }
    let _close_down = CloseDown(down.clone());
    assert_eq!(mime::MimeType::Opus, down.mime());
    let red = crate::rtc::wrappedreceiver::wrappedreceiver_test::receiver(&red());
    red.mime_returns(mime::MimeType::Red);
    let st = Arc::new(types::FakeSubscribedTrack::default());
    st.down_track_returns(Some(down.clone()));
    let media = MediaTrackReceiver::new(
        MediaTrackReceiverParams {
            logger: logger::get_logger(),
            ..Default::default()
        },
        &livekit::TrackInfo::default(),
    );
    media.setup_receiver(red, 0, "");
    media
        .media_track_subscriptions()
        .subscribed_tracks_mu
        .write()
        .subscribed_tracks
        .insert("subscriber".into(), st);
    media.clear_all_receivers(true);
    assert!(
        down.is_closed(),
        "Opus primary downtrack was skipped when clearing RED receiver"
    );
    assert_eq!(1, receiver.delete_down_track_call_count());
}

// Not here: `unboundAudioTrack`, `newUnboundAudioTrack`, `TestFailedMediaBindDoesNotAnnounceTrack`,
// `TestFailedMediaBindUnpublishesBeforeQueuedReplacement`, `addRecvonlyAudioTransceiver`,
// `previousSubscriberSdp`, `TestFailedMediaBindSendsNoUnmatchedUnpublish` and
// `TestFailedMigratedMediaBindClearsPendingTrack` of 042900449: they test what participant.go
// does with a new track that cannot bind (upstream's #46), and are in
// participant_internal_test.rs, as they call the participant's own functions.

#[tokio::test(flavor = "multi_thread")]
async fn test_concurrent_media_subscriber_does_not_create_duplicate_down_track() {
    use crate::rtc::wrappedreceiver::wrappedreceiver_test::{
        new_participant, new_transceiver, wrapped,
    };

    // a `chan struct{}` that is only ever closed
    #[derive(Default)]
    struct Step {
        closed: PlMutex<bool>,
        cond: parking_lot::Condvar,
    }
    impl Step {
        fn close(&self) {
            *self.closed.lock() = true;
            self.cond.notify_all();
        }
        fn is_closed(&self) -> bool {
            *self.closed.lock()
        }
        fn wait(&self) {
            let mut closed = self.closed.lock();
            while !*closed {
                self.cond.wait(&mut closed);
            }
        }
    }

    let publisher_track = crate::rtc::testutils::new_mock_track(livekit::TrackType::Audio, "mic");
    let media_track: Arc<dyn types::MediaTrack> = publisher_track.clone();
    let subscriptions = MediaTrackSubscriptions::new(MediaTrackSubscriptionsParams {
        media_track: Some(Arc::downgrade(&media_track)),
        logger: logger::get_logger(),
        ..Default::default()
    });
    let subscriber = new_participant("sub", false);
    let wrapper = wrapped(
        &[],
        publisher_track.id().as_str(),
        "stream",
        vec![crate::protocol::codecs::OPUS_CODEC_PARAMETERS.clone()],
        true,
        false,
    );
    let (entered, release) = (Arc::new(Step::default()), Arc::new(Step::default()));
    subscriber.add_transceiver_from_track_local_calls({
        let (entered, release) = (entered.clone(), release.clone());
        move |_, _| {
            // `close(entered)` of a channel that is closed panics
            assert!(!entered.is_closed(), "close of closed channel");
            entered.close();
            release.wait();
            let transceiver = new_transceiver();
            Ok((transceiver.sender().unwrap(), transceiver))
        }
    });
    let done = std::thread::spawn({
        let (subscriptions, subscriber, wrapper) =
            (subscriptions.clone(), subscriber.clone(), wrapper.clone());
        move || subscriptions.add_subscriber(subscriber, wrapper).ok()
    });
    entered.wait();
    let err = subscriptions.add_subscriber(subscriber.clone(), wrapper.clone());
    assert_eq!(Some(Error::AlreadySubscribed), err.err());
    release.close();
    let st = done.join().unwrap();
    let st = st.expect("the first subscriber is added");
    assert_eq!(1, subscriber.add_transceiver_from_track_local_call_count());
    st.down_track().unwrap().close_with_flush(false, true);
    assert!(subscriptions.get_all_subscribers().is_empty());
}

#[derive(Clone)]
struct ResumeCachedDownTrack {
    tr: Arc<dyn webrtc::RtpTransceiver>,
    state: sfu::DownTrackState,
}

// What `mu` guards in the original: the cache and the received sequence numbers.
#[derive(Default)]
struct ResumeSubscriberShared {
    cache: HashMap<livekit::TrackId, ResumeCachedDownTrack>,
    sns: Vec<u16>,
}

// resumeSubscriber is a subscriber with real pion peer connections and the participant's down track cache.
struct ResumeSubscriber {
    sub: Arc<types::FakeLocalParticipant>,
    sender: PeerConnection,
    client: PeerConnection,

    mu: Arc<PlMutex<ResumeSubscriberShared>>,
}

// `t.Cleanup(func() { _ = pc.Close() })` of `vnettest.NewPeerConnection`
impl Drop for ResumeSubscriber {
    fn drop(&mut self) {
        let _ = self.sender.close();
        let _ = self.client.close();
    }
}

// The client's `OnTrack` and its `ReadRTP` loop: the sequence number of every RTP packet
// that arrives, after SRTP.
struct ResumeSnRecorder(Arc<PlMutex<ResumeSubscriberShared>>);

impl webrtc::PacketSink for ResumeSnRecorder {
    fn on_rtp(&self, _ssrc: webrtc::Ssrc, packet: bytes::Bytes, _arrival: time::Time) {
        if packet.len() >= 4 {
            self.0
                .lock()
                .sns
                .push(u16::from_be_bytes([packet[2], packet[3]]));
        }
    }

    fn on_rtcp(&self, _packets: &[Box<dyn webrtc::rtcp::Packet>], _arrival: time::Time) {}
}

// `vnettest.NewPeerConnection` with the default `MediaEngineConfig` (Opus only), on a node of
// its own on the loopback interface (the virtual network's host), on a free port of
// 39100..=39499.
fn new_resume_peer_connection(packet_sink: Arc<dyn webrtc::PacketSink>) -> PeerConnection {
    let mut me = MediaEngine::default();
    register_codec(
        &mut me,
        &webrtc::RtpCodecParameters {
            rtp_codec_capability: webrtc::RtpCodecCapability {
                mime_type: webrtc::MIME_TYPE_OPUS.to_string(),
                clock_rate: 48000,
                channels: 2,
                ..Default::default()
            },
            payload_type: 111,
        },
        webrtc::RtpCodecType::Audio,
    )
    .unwrap();
    let node = Node::new(NodeConfig {
        udp_ports: UdpPorts::Range {
            start: 39100,
            end: 39499,
            count: 1,
        },
        ..Default::default()
    })
    .unwrap();
    PeerConnection::new(
        &node,
        Configuration {
            media_engine: me,
            packet_sink: Some(packet_sink),
            ..Default::default()
        },
    )
    .unwrap()
}

fn new_resume_subscriber() -> ResumeSubscriber {
    let factory = buffer::FactoryOfBufferFactory::new(500, 500).create_buffer_factory();
    let mu = Arc::new(PlMutex::new(ResumeSubscriberShared::default()));
    let r = ResumeSubscriber {
        sub: crate::rtc::testutils::new_mock_participant(
            "sub".into(),
            types::ProtocolVersion(types::CURRENT_PROTOCOL),
            false,
            false,
            Arc::new(types::NullLocalParticipantListener::default()),
        ),
        // `BufferFactory: factory.GetOrNew`: the sink that hands what arrives to the factory's
        // buffers, with no interceptor, as the original's empty registry
        sender: new_resume_peer_connection(sfu::interceptor::BufferFactorySink::new(
            sfu::interceptor::BufferFactorySinkParams {
                buffer_factory: factory.clone(),
                on_stream_found: None,
                sim_tracks: HashMap::new(),
                rtt_from_xr: None,
                logger: logger::get_logger(),
            },
        )),
        client: new_resume_peer_connection(Arc::new(ResumeSnRecorder(mu.clone()))),
        mu,
    };

    let sub = &r.sub;
    sub.get_logger_returns(logger::get_logger());
    sub.get_telemetry_listener_returns(
        Arc::new(types::FakeParticipantTelemetryListener::default()),
    );
    // `GetReporterReturns(roomobs.NewNoopParticipantSessionReporter())`: the reporter is not
    // ported
    sub.get_buffer_factory_returns(factory);
    sub.get_pacer_returns(sfu::pacer::PassThrough::new(logger::get_logger(), None));
    sub.supports_transceiver_reuse_returns(true);
    {
        let sender = r.sender.clone();
        sub.add_track_local_calls(move |tl, _| {
            let tr = sender.add_transceiver_from_track(
                tl,
                Some(RtpTransceiverInit {
                    direction: RtpTransceiverDirection::Sendonly,
                }),
            )?;
            let rtp_sender: Arc<dyn webrtc::RtpSender> = tr
                .sender()
                .expect("a transceiver made from a track has a sender");
            Ok((rtp_sender, tr))
        });
    }
    {
        let mu = r.mu.clone();
        sub.cache_down_track_calls(move |id, tr, state| {
            mu.lock()
                .cache
                .insert(id.clone(), ResumeCachedDownTrack { tr, state });
        });
    }
    {
        let mu = r.mu.clone();
        sub.get_cached_down_track_calls(move |id| match mu.lock().cache.get(id) {
            Some(c) => (Some(c.tr.clone()), c.state.clone()),
            None => (None, sfu::DownTrackState::default()),
        });
    }
    {
        let mu = r.mu.clone();
        sub.uncache_down_track_calls(move |tr| {
            mu.lock().cache.retain(|_, c| !Arc::ptr_eq(&c.tr, &tr));
        });
    }
    r
}

impl ResumeSubscriber {
    fn cached(&self, id: &livekit::TrackId) -> Option<ResumeCachedDownTrack> {
        self.mu.lock().cache.get(id).cloned()
    }

    fn received(&self) -> Vec<u16> {
        self.mu.lock().sns.clone()
    }
}

fn new_resume_opus_receiver(track_id: &livekit::TrackId) -> Arc<sfu::FakeTrackReceiver> {
    let rcv = Arc::new(sfu::FakeTrackReceiver::default());
    rcv.track_id_returns(track_id.clone());
    rcv.stream_id_returns("stream".to_string());
    rcv.codec_returns(crate::protocol::codecs::OPUS_CODEC_PARAMETERS.clone());
    rcv.mime_returns(mime::MimeType::Opus);
    rcv.video_layer_mode_returns(livekit::video_layer::Mode::Unused);
    rcv.track_info_returns(Arc::new(livekit::TrackInfo::default()));
    rcv.codec_state_returns(sfu::ReceiverCodecState::Normal);
    // the receiver itself, held weakly so that it does not hold itself
    {
        let weak = Arc::downgrade(&rcv);
        rcv.get_primary_receiver_for_red_returns_with(move || -> Arc<dyn sfu::TrackReceiver> {
            weak.upgrade().expect("the receiver")
        });
    }
    {
        let weak = Arc::downgrade(&rcv);
        rcv.get_red_receiver_returns_with(move || -> Arc<dyn sfu::TrackReceiver> {
            weak.upgrade().expect("the receiver")
        });
    }
    rcv.read_rtp_returns_with(|| Err(sfu::Error::Eof));
    rcv.add_on_ready_calls(|f| f());
    rcv
}

fn new_resume_wrapped_receiver(
    track_id: &livekit::TrackId,
    r: Arc<dyn sfu::TrackReceiver>,
) -> Arc<WrappedReceiver> {
    WrappedReceiver::new(WrappedReceiverParams {
        receivers: vec![SimulcastReceiver::new(r, 0)],
        track_id: track_id.clone(),
        stream_id: "stream".to_string(),
        upstream_codecs: vec![crate::protocol::codecs::OPUS_CODEC_PARAMETERS.clone()],
        logger: logger::get_logger(),
        disable_red: true,
        is_encrypted: false,
    })
}

// One publication of the track, as `newResumeSource` gives it. The subscriptions hold their
// media track weakly here, so the source keeps it.
struct ResumeSource {
    subscriptions: Arc<MediaTrackSubscriptions>,
    _media_track: Arc<dyn types::MediaTrack>,
}

impl std::ops::Deref for ResumeSource {
    type Target = MediaTrackSubscriptions;
    fn deref(&self) -> &MediaTrackSubscriptions {
        &self.subscriptions
    }
}

// newSource is one publication of the track: same track ID, its own MediaTrack, like a relay track
// replaced by a migrated local one.
fn new_resume_source(track_id: &livekit::TrackId) -> ResumeSource {
    let mt = crate::rtc::testutils::new_mock_track(livekit::TrackType::Audio, "mic");
    mt.id_returns(track_id.clone());
    let media_track: Arc<dyn types::MediaTrack> = mt;
    ResumeSource {
        subscriptions: MediaTrackSubscriptions::new(MediaTrackSubscriptionsParams {
            media_track: Some(Arc::downgrade(&media_track)),
            receiver_config: ReceiverConfig {
                packet_buffer_size_audio: 500,
                ..Default::default()
            },
            logger: logger::get_logger(),
            ..Default::default()
        }),
        _media_track: media_track,
    }
}

#[track_caller]
fn write_resume_opus(dt: &sfu::DownTrack, ssrc: u32, sn: u16, ts: u32, n: usize) {
    for i in 0..n {
        let ep = sfu::testutils::get_test_ext_packet(&sfu::testutils::TestExtPacketParams {
            sequence_number: sn.wrapping_add(i as u16),
            timestamp: ts.wrapping_add((i * 960) as u32),
            ssrc,
            payload_type: 111,
            payload_size: 40,
            ..Default::default()
        })
        .unwrap();
        dt.write_rtp(&ep, 0);
    }
}

// `require.Eventually` with a message: whether the condition came to hold in time.
async fn resume_eventually(
    mut condition: impl FnMut() -> bool,
    wait_for: StdDuration,
    tick: StdDuration,
) -> bool {
    let deadline = std::time::Instant::now() + wait_for;
    loop {
        if condition() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(tick).await;
    }
}

// `vnettest.SignalPair`: an offer and its answer, and both connected. The candidates are in
// the descriptions when they are set, where the original waits for the gathering.
async fn signal_resume_pair(offerer: &PeerConnection, answerer: &PeerConnection) {
    let offer = offerer.create_offer(None).unwrap();
    offerer.set_local_description(offer).unwrap();
    answerer
        .set_remote_description(offerer.local_description().unwrap())
        .unwrap();
    let answer = answerer.create_answer().unwrap();
    answerer.set_local_description(answer).unwrap();
    offerer
        .set_remote_description(answerer.local_description().unwrap())
        .unwrap();

    let connected = resume_eventually(
        || {
            offerer.connection_state() == PeerConnectionState::Connected
                && answerer.connection_state() == PeerConnectionState::Connected
        },
        StdDuration::from_secs(30),
        StdDuration::from_millis(10),
    )
    .await;
    assert!(
        connected,
        "timed out waiting for peer connections to connect"
    );
}

// waitWritable connects after bind, SetConnected takes the bind lock so the down track is writable when it returns.
async fn wait_resume_writable(
    name: &str,
    st: &Arc<dyn types::SubscribedTrack>,
) -> Arc<sfu::DownTrack> {
    let bound = resume_eventually(
        || st.is_bound(),
        StdDuration::from_secs(10),
        StdDuration::from_millis(10),
    )
    .await;
    assert!(bound, "{name}: down track did not bind");
    let dt = st.down_track().unwrap();
    dt.set_connected();
    dt
}

fn resume_forwarder_started(dt: &sfu::DownTrack) -> bool {
    dt.get_state()
        .forwarder_state
        .as_ref()
        .is_some_and(|forwarder_state| forwarder_state.started)
}

// startForwarding subscribes on the first source and forwards from a raw start far from the resumed one.
async fn start_resume_forwarding(
    name: &str,
    r: &ResumeSubscriber,
    track_id: &livekit::TrackId,
) -> (ResumeSource, Arc<sfu::DownTrack>) {
    let src = new_resume_source(track_id);
    let st = src
        .add_subscriber(
            r.sub.clone(),
            new_resume_wrapped_receiver(track_id, new_resume_opus_receiver(track_id)),
        )
        .unwrap_or_else(|err| panic!("{name}: {err}"));
    signal_resume_pair(&r.sender, &r.client).await;
    let dt = wait_resume_writable(name, &st).await;
    write_resume_opus(&dt, 0x1111, 40000, 1000, 20);
    assert!(
        resume_eventually(
            || r.received().len() >= 20,
            StdDuration::from_secs(10),
            StdDuration::from_millis(10),
        )
        .await,
        "{name}"
    );
    assert!(resume_forwarder_started(&dt), "{name}");
    (src, dt)
}

#[track_caller]
fn require_resume_seeded_consistently(name: &str, state: &sfu::DownTrackState) {
    if let Some(rtp_stats) = &state.rtp_stats
        && rtp_stats.ext_highest_sequence_number() != 0
    {
        assert!(
            state
                .forwarder_state
                .as_ref()
                .is_some_and(|forwarder_state| forwarder_state.started),
            "{name}: cached stats without a started forwarder state"
        );
    }
}

// A subscription that resumes on a cached transceiver, from a new source of the same track ID, continues the sequence numbers.
#[tokio::test(flavor = "multi_thread")]
async fn test_media_track_subscriptions_resume_seeds_down_track() {
    // Plain resume: the old down track closes with resume, a new source subscribes on the cached transceiver.
    {
        let name = "plain";
        let r = new_resume_subscriber();
        let track_id = livekit::TrackId::from("TR_resume");
        let (src_a, _) = start_resume_forwarding(name, &r, &track_id).await;

        assert_eq!(Ok(()), src_a.remove_subscriber(&r.sub.id(), true), "{name}");
        let c = r.cached(&track_id).unwrap_or_else(|| panic!("{name}"));
        require_resume_seeded_consistently(name, &c.state);

        let src_b = new_resume_source(&track_id);
        let st = src_b
            .add_subscriber(
                r.sub.clone(),
                new_resume_wrapped_receiver(&track_id, new_resume_opus_receiver(&track_id)),
            )
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        let dt = wait_resume_writable(name, &st).await;
        assert!(
            resume_forwarder_started(&dt),
            "{name}: resumed forwarder not seeded"
        );
        write_resume_opus(&dt, 0x2222, 12855, 5000, 20);
        assert!(
            resume_eventually(
                || r.received().len() >= 40,
                StdDuration::from_secs(10),
                StdDuration::from_millis(10),
            )
            .await,
            "{name}"
        );
        let sns = r.received();
        assert_eq!(
            sns[19].wrapping_add(1),
            sns[20],
            "{name}: sequence numbers restarted on resume"
        );
    }

    // Migration in: the new source has no receiver yet, so its bind waits for the upgrade.
    {
        let name = "pending receiver";
        let r = new_resume_subscriber();
        let track_id = livekit::TrackId::from("TR_resume");
        let (src_a, _) = start_resume_forwarding(name, &r, &track_id).await;
        assert_eq!(Ok(()), src_a.remove_subscriber(&r.sub.id(), true), "{name}");

        let dummy = DummyReceiver::new(
            Arc::new(livekit::TrackInfo {
                sid: track_id.as_str().to_string(),
                ..Default::default()
            }),
            "stream",
            crate::protocol::codecs::OPUS_CODEC_PARAMETERS.clone(),
            &[],
        );
        let src_b = new_resume_source(&track_id);
        let st = src_b
            .add_subscriber(
                r.sub.clone(),
                new_resume_wrapped_receiver(&track_id, dummy.clone()),
            )
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        tokio::time::sleep(StdDuration::from_millis(100)).await;
        assert!(!st.is_bound(), "{name}");

        dummy.upgrade(new_resume_opus_receiver(&track_id));
        let dt = wait_resume_writable(name, &st).await;
        assert!(
            resume_forwarder_started(&dt),
            "{name}: resumed forwarder not seeded"
        );
    }

    // The pending down track closes with resume before its receiver is ready, then a third source subscribes.
    {
        let name = "pending receiver closed before bind";
        let r = new_resume_subscriber();
        let track_id = livekit::TrackId::from("TR_resume");
        let (src_a, _) = start_resume_forwarding(name, &r, &track_id).await;
        assert_eq!(Ok(()), src_a.remove_subscriber(&r.sub.id(), true), "{name}");
        let handed = r.cached(&track_id).unwrap_or_else(|| panic!("{name}"));

        let dummy = DummyReceiver::new(
            Arc::new(livekit::TrackInfo {
                sid: track_id.as_str().to_string(),
                ..Default::default()
            }),
            "stream",
            crate::protocol::codecs::OPUS_CODEC_PARAMETERS.clone(),
            &[],
        );
        let src_b = new_resume_source(&track_id);
        src_b
            .add_subscriber(r.sub.clone(), new_resume_wrapped_receiver(&track_id, dummy))
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        assert_eq!(Ok(()), src_b.remove_subscriber(&r.sub.id(), true), "{name}");

        let c = r.cached(&track_id).unwrap_or_else(|| panic!("{name}"));
        require_resume_seeded_consistently(name, &c.state);
        // the whole handed state passes through, codec munger state included
        // (`require.Same` of the pointers: the state is a value here, compared as one)
        assert_eq!(
            handed.state.forwarder_state, c.state.forwarder_state,
            "{name}"
        );

        let src_c = new_resume_source(&track_id);
        let st = src_c
            .add_subscriber(
                r.sub.clone(),
                new_resume_wrapped_receiver(&track_id, new_resume_opus_receiver(&track_id)),
            )
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        let dt = wait_resume_writable(name, &st).await;
        write_resume_opus(&dt, 0x3333, 12855, 5000, 20);
        // a restart below the last sent sequence number is dropped by the subscriber's SRTP replay window
        assert!(
            resume_eventually(
                || r.received().len() >= 40,
                StdDuration::from_secs(5),
                StdDuration::from_millis(10),
            )
            .await,
            "{name}: resumed packets not received"
        );
        let sns = r.received();
        assert_eq!(
            sns[19].wrapping_add(1),
            sns[20],
            "{name}: sequence numbers restarted on resume"
        );
    }
}

// -------------------------------------------------------------------
// New for Musivum: `add_receiver` with real buffers from a buffer factory, behind a fake
// `webrtc::RtpReceiver` and `sfu::TrackRemote`, and what follows from it (dynacast, muting,
// closing). The original has no test of these.
//
// The same steps were run against the Go original: a test laid over `pkg/rtc`, with pion's
// `RTPReceiver` made from an API whose media engine has the codecs the fake receiver here
// gives, a `sfu.TrackRemote` of its own and LiveKit's buffer factory, which printed a line
// after each step (`state` and the `on_subscribed_max_quality_change` of `params` below
// print the same fields the same way). Where a test says "the original printed", the
// expected text is that line. One thing the original was given that is not ported: a no-op
// reporter (`roomobs.NewNoopTrackReporter()`), without which it does not add a receiver.

struct TestRtpReceiver {
    parameters: webrtc::RtpParameters,
}

impl webrtc::RtpReceiver for TestRtpReceiver {
    fn get_parameters(&self) -> webrtc::RtpParameters {
        self.parameters.clone()
    }
}

struct TestTrackRemote {
    id: String,
    rid: String,
    ssrc: u32,
    kind: webrtc::RtpCodecType,
    codec: webrtc::RtpCodecParameters,
}

impl sfu::TrackRemote for TestTrackRemote {
    fn id(&self) -> String {
        self.id.clone()
    }
    fn rid(&self) -> String {
        self.rid.clone()
    }
    fn msid(&self) -> String {
        format!("stream {}", self.id)
    }
    fn ssrc(&self) -> webrtc::Ssrc {
        self.ssrc
    }
    fn rtx_ssrc(&self) -> webrtc::Ssrc {
        0
    }
    fn stream_id(&self) -> String {
        "stream".to_string()
    }
    fn kind(&self) -> webrtc::RtpCodecType {
        self.kind
    }
    fn codec(&self) -> webrtc::RtpCodecParameters {
        self.codec.clone()
    }
    fn rtc_track(&self) -> Arc<dyn webrtc::TrackRemote> {
        unreachable!("not called by add_receiver")
    }
}

fn codec(mime_type: &str, pt: u8, clock: u32, ch: u16) -> webrtc::RtpCodecParameters {
    webrtc::RtpCodecParameters {
        rtp_codec_capability: webrtc::RtpCodecCapability {
            mime_type: mime_type.to_string(),
            clock_rate: clock,
            channels: ch,
            ..Default::default()
        },
        payload_type: pt,
    }
}

fn vp8() -> webrtc::RtpCodecParameters {
    codec("video/VP8", 96, 90000, 0)
}

fn h264() -> webrtc::RtpCodecParameters {
    codec("video/H264", 102, 90000, 0)
}

fn red() -> webrtc::RtpCodecParameters {
    codec("audio/red", 63, 48000, 2)
}

fn opus() -> webrtc::RtpCodecParameters {
    codec("audio/opus", 111, 48000, 2)
}

// What pion's receiver gives for its kind, from a media engine with these four codecs.
fn rtp_receiver(kind: webrtc::RtpCodecType) -> Arc<dyn webrtc::RtpReceiver> {
    let codecs = if kind == webrtc::RtpCodecType::Video {
        vec![vp8(), h264()]
    } else {
        vec![red(), opus()]
    };
    Arc::new(TestRtpReceiver {
        parameters: webrtc::RtpParameters {
            header_extensions: Vec::new(),
            codecs,
        },
    })
}

fn track_remote(
    id: &str,
    rid: &str,
    ssrc: u32,
    codec: webrtc::RtpCodecParameters,
) -> Arc<dyn sfu::TrackRemote> {
    let kind = if codec.mime_type.starts_with("video") {
        webrtc::RtpCodecType::Video
    } else {
        webrtc::RtpCodecType::Audio
    };
    Arc::new(TestTrackRemote {
        id: id.to_string(),
        rid: rid.to_string(),
        ssrc,
        kind,
        codec,
    })
}

// The buffers and RTCP readers of the SSRCs, as the connection's sink makes them before it
// announces a stream.
fn factory(ssrcs: &[u32]) -> Arc<buffer::Factory> {
    let f = buffer::FactoryOfBufferFactory::new(500, 200).create_buffer_factory();
    for &ssrc in ssrcs {
        f.get_or_new(BufferPacketType::Rtp, ssrc);
        f.get_or_new(BufferPacketType::Rtcp, ssrc);
    }
    f
}

fn layers() -> Vec<livekit::VideoLayer> {
    let layer =
        |quality: livekit::VideoQuality, width, height, bitrate, spatial_layer, rid: &str| {
            livekit::VideoLayer {
                quality: quality as i32,
                width,
                height,
                bitrate,
                spatial_layer,
                rid: rid.to_string(),
                ..Default::default()
            }
        };
    vec![
        layer(livekit::VideoQuality::Low, 320, 180, 150000, 0, "q"),
        layer(livekit::VideoQuality::Medium, 640, 360, 500000, 1, "h"),
        layer(livekit::VideoQuality::High, 1280, 720, 1500000, 2, "f"),
    ]
}

fn simulcast_info() -> livekit::TrackInfo {
    livekit::TrackInfo {
        sid: "TR_video".to_string(),
        name: "camera".to_string(),
        r#type: livekit::TrackType::Video as i32,
        source: livekit::TrackSource::Camera as i32,
        width: 1280,
        height: 720,
        codecs: vec![livekit::SimulcastCodecInfo {
            mime_type: "video/VP8".to_string(),
            cid: "cid-vp8".to_string(),
            layers: layers(),
            ..Default::default()
        }],
        layers: layers(),
        ..Default::default()
    }
}

type Lines = Arc<PlMutex<Vec<String>>>;

fn params(
    f: &Arc<buffer::Factory>,
    tl: &Arc<types::FakeParticipantTelemetryListener>,
    lines: &Lines,
) -> MediaTrackParams {
    let tl = tl.clone();
    let lines = lines.clone();
    MediaTrackParams {
        participant_id: Some(Arc::new(|| "PA_pub".into())),
        participant_identity: "pub".into(),
        participant_version: 1,
        buffer_factory: Some(f.clone()),
        receiver_config: ReceiverConfig {
            packet_buffer_size_video: 500,
            packet_buffer_size_audio: 200,
        },
        audio_config: sfu::DEFAULT_AUDIO_CONFIG,
        video_config: config::VideoConfig {
            stream_tracker_manager: sfu::DEFAULT_STREAM_TRACKER_MANAGER_CONFIG.clone(),
            ..Default::default()
        },
        telemetry_listener: Some(Arc::new(move || tl.clone())),
        logger: logger::get_logger(),
        should_regress_codec: Some(Arc::new(|| false)),
        on_subscribed_max_quality_change: Some(Arc::new(
            move |track_id: &livekit::TrackId,
                  ti: &livekit::TrackInfo,
                  subscribed_qualities: &[livekit::SubscribedCodec],
                  max_subscribed_qualities: &[types::SubscribedCodecQuality]| {
                let mut sq: Vec<String> = subscribed_qualities
                    .iter()
                    .map(|c| {
                        let qs: Vec<String> = c
                            .qualities
                            .iter()
                            .map(|q| format!("{}={}", q.quality().as_str_name(), q.enabled))
                            .collect();
                        format!("{}[{}]", c.codec, qs.join(","))
                    })
                    .collect();
                sq.sort();
                let mut mq: Vec<String> = max_subscribed_qualities
                    .iter()
                    .map(|q| format!("{}={}", q.codec_mime, q.quality.as_str_name()))
                    .collect();
                mq.sort();
                lines.lock().push(format!(
                    "track={} muted={} subscribed={} max={}",
                    track_id.as_str(),
                    ti.muted,
                    sq.join(";"),
                    mq.join(";")
                ));
                Ok(())
            },
        )),
        ..Default::default()
    }
}

fn web_rtc_receiver(r: &Arc<dyn sfu::TrackReceiver>) -> Option<Arc<sfu::WebRtcReceiver>> {
    let r: Arc<dyn Any + Send + Sync> = r.clone();
    r.downcast::<sfu::WebRtcReceiver>().ok()
}

fn primary(mt: &MediaTrack) -> Arc<sfu::WebRtcReceiver> {
    web_rtc_receiver(&mt.media_track_receiver().primary_receiver().unwrap()).unwrap()
}

fn state(mt: &MediaTrack) -> String {
    let ti = mt.to_proto();
    let mut rs = Vec::new();
    for r in mt.receivers() {
        let any: Arc<dyn Any + Send + Sync> = r.clone();
        if let Some(w) = web_rtc_receiver(&r) {
            rs.push(format!(
                "{}=web(up={},state={},closed={})",
                r.mime(),
                w.num_up_tracks(),
                w.codec_state() as i32,
                w.is_closed()
            ));
        } else if let Ok(d) = any.downcast::<DummyReceiver>() {
            rs.push(format!("{}=dummy({})", r.mime(), d.receiver().is_some()));
        } else {
            rs.push(format!("{}=other", r.mime()));
        }
    }
    let layers = |ls: &[livekit::VideoLayer]| {
        ls.iter()
            .map(|l| format!("{}:{}/{}", l.rid, l.ssrc, l.repair_ssrc))
            .collect::<Vec<_>>()
            .join(",")
    };
    let cs: Vec<String> = ti
        .codecs
        .iter()
        .map(|c| format!("{}|mid={}|{}", c.mime_type, c.mid, layers(&c.layers)))
        .collect();
    format!(
        "receivers={} mime={} mid={} simulcast={} muted={} open={} pending={} codecs={} layers={}",
        rs.join(","),
        ti.mime_type,
        ti.mid,
        ti.simulcast,
        ti.muted,
        mt.is_open(),
        mt.has_pending_codec(),
        cs.join(" "),
        layers(&ti.layers)
    )
}

fn buffers(mt: &MediaTrack) -> String {
    let layers: Vec<String> = primary(mt)
        .receiver_base()
        .get_all_buffers()
        .iter()
        .enumerate()
        .filter(|(_, b)| b.is_some())
        .map(|(i, _)| i.to_string())
        .collect();
    format!("buffers={}", layers.join(","))
}

// A camera track in VP8 with three simulcast layers, "q", "h" and "f" on 1001 to 1003, and
// what the description says of the streams of two mids.
fn simulcast_track(f: &Arc<buffer::Factory>) -> Arc<MediaTrack> {
    let tl = Arc::new(types::FakeParticipantTelemetryListener::default());
    let mut p = params(f, &tl, &Lines::default());
    let sim_track = |mid: &str, stream_id: &str, repair_ssrc: u32, is_repair_stream: bool| {
        interceptor::SimulcastTrackInfo {
            mid: mid.to_string(),
            stream_id: stream_id.to_string(),
            repair_ssrc,
            is_repair_stream,
        }
    };
    p.sim_tracks = HashMap::from([
        (1001, sim_track("0", "q", 1101, false)),
        (1101, sim_track("0", "q", 0, true)),
        (1002, sim_track("5", "h", 1102, false)),
    ]);
    MediaTrack::new(p, &simulcast_info())
}

// Expected values: the original printed them (lines 0 to 4 of its simulcast test). That the
// buffers are the factory's is not in what it printed.
#[tokio::test(flavor = "multi_thread")]
async fn add_receiver_makes_one_receiver_with_a_buffer_per_simulcast_layer() {
    let f = factory(&[1001, 1002, 1003]);
    let mt = simulcast_track(&f);
    let recv = rtp_receiver(webrtc::RtpCodecType::Video);
    let track = |rid: &str, ssrc: u32| track_remote("cid-vp8", rid, ssrc, vp8());

    assert_eq!(
        "receivers= mime= mid= simulcast=false muted=false open=true pending=true codecs=video/VP8|mid=|q:0/0,h:0/0,f:0/0 layers=q:0/0,h:0/0,f:0/0",
        state(&mt)
    );
    let (new_codec, added) = mt.add_receiver(recv.clone(), track("q", 1001), "0");
    assert_eq!(
        "new=true added=true receivers=video/VP8=dummy(true) mime=video/VP8 mid=0 simulcast=false muted=false open=true pending=false codecs=video/VP8|mid=0|q:1001/1101,h:0/0,f:0/0 layers=q:1001/1101,h:0/0,f:0/0 buffers=0",
        format!(
            "new={new_codec} added={added} {} {}",
            state(&mt),
            buffers(&mt)
        )
    );
    let (new_codec, added) = mt.add_receiver(recv.clone(), track("h", 1002), "0");
    assert_eq!(
        "new=false added=true receivers=video/VP8=dummy(true) mime=video/VP8 mid=0 simulcast=true muted=false open=true pending=false codecs=video/VP8|mid=0|q:1001/1101,h:1002/0,f:0/0 layers=q:1001/1101,h:1002/0,f:0/0 buffers=0,1",
        format!(
            "new={new_codec} added={added} {} {}",
            state(&mt),
            buffers(&mt)
        )
    );
    let (new_codec, added) = mt.add_receiver(recv.clone(), track("f", 1003), "0");
    assert_eq!(
        "new=false added=true receivers=video/VP8=dummy(true) mime=video/VP8 mid=0 simulcast=true muted=false open=true pending=false codecs=video/VP8|mid=0|q:1001/1101,h:1002/0,f:1003/0 layers=q:1001/1101,h:1002/0,f:1003/0 buffers=0,1,2",
        format!(
            "new={new_codec} added={added} {} {}",
            state(&mt),
            buffers(&mt)
        )
    );
    let (score, quality) = mt.get_connection_score_and_quality();
    let (sig, sdp) = mt.get_cids_for_mime_type(mime::MimeType::Vp8);
    assert_eq!(
        "score=4.5 quality=EXCELLENT signal=true sdp=true cids=cid-vp8/",
        format!(
            "score={score} quality={} signal={} sdp={} cids={sig}/{sdp}",
            quality.as_str_name(),
            mt.has_signal_cid("cid-vp8"),
            mt.has_sdp_cid("cid-vp8")
        )
    );

    // the layers' buffers are the factory's
    let all = primary(&mt).receiver_base().get_all_buffers();
    for (layer, ssrc) in [(0, 1001), (1, 1002), (2, 1003)] {
        let b: Arc<dyn buffer::BufferProvider> = f.get_buffer(ssrc).unwrap();
        assert!(
            Arc::ptr_eq(all[layer].as_ref().unwrap(), &b),
            "layer {layer}"
        );
    }

    mt.close(false);
}

// The connection layer announces a stream again after every renegotiation. Expected values:
// unchanged from line 3 of the original's simulcast test. The original itself differs here
// on purpose (see the header of mediatrack.rs): it printed "5: new=false added=false ..."
// and, half a second later, "6: receivers= ... open=false pending=true ...", the track
// closed.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_announced_again_is_left_as_it_is() {
    let f = factory(&[1001, 1002, 1003]);
    let mt = simulcast_track(&f);
    let recv = rtp_receiver(webrtc::RtpCodecType::Video);
    let track = |rid: &str, ssrc: u32| track_remote("cid-vp8", rid, ssrc, vp8());
    for (rid, ssrc) in [("q", 1001), ("h", 1002), ("f", 1003)] {
        assert_eq!(
            (rid == "q", true),
            mt.add_receiver(recv.clone(), track(rid, ssrc), "0")
        );
    }
    let after_three = "receivers=video/VP8=dummy(true) mime=video/VP8 mid=0 simulcast=true muted=false open=true pending=false codecs=video/VP8|mid=0|q:1001/1101,h:1002/0,f:1003/0 layers=q:1001/1101,h:1002/0,f:1003/0 buffers=0,1,2";
    assert_eq!(after_three, format!("{} {}", state(&mt), buffers(&mt)));

    for _ in 0..2 {
        for (rid, ssrc) in [("q", 1001), ("f", 1003)] {
            assert_eq!(
                (false, true),
                mt.add_receiver(recv.clone(), track(rid, ssrc), "0")
            );
        }
    }
    assert_eq!(after_three, format!("{} {}", state(&mt), buffers(&mt)));
    tokio::time::sleep(StdDuration::from_millis(500)).await;
    assert_eq!(after_three, format!("{} {}", state(&mt), buffers(&mt)));
    // the buffer still takes packets: it was not closed
    assert!(
        f.get_buffer(1001)
            .unwrap()
            .write(bytes::Bytes::from_static(&[
                0x80, 96, 0, 1, 0, 0, 0, 1, 0, 0, 3, 0xe9
            ]))
            .is_ok()
    );

    mt.close(false);
}

// A track that comes in VP8 and has H264 as the codec to regress to. Expected values: the
// original printed them (its backup codec test). The codec states behind the receivers are
// not in what it printed.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_codec_arriving_later_is_set_up_as_the_backup_receiver() {
    let f = factory(&[3001, 3002]);
    let tl = Arc::new(types::FakeParticipantTelemetryListener::default());
    let lines = Lines::default();
    let single = || {
        vec![livekit::VideoLayer {
            quality: livekit::VideoQuality::High as i32,
            width: 1280,
            height: 720,
            bitrate: 1500000,
            ..Default::default()
        }]
    };
    let codec_info = |mime_type: &str, cid: &str| livekit::SimulcastCodecInfo {
        mime_type: mime_type.to_string(),
        cid: cid.to_string(),
        layers: single(),
        ..Default::default()
    };
    let ti = livekit::TrackInfo {
        sid: "TR_backup".to_string(),
        r#type: livekit::TrackType::Video as i32,
        source: livekit::TrackSource::Camera as i32,
        width: 1280,
        height: 720,
        backup_codec_policy: livekit::BackupCodecPolicy::Regression as i32,
        codecs: vec![
            codec_info("video/VP8", "cid-vp8"),
            codec_info("video/H264", "cid-h264"),
        ],
        layers: single(),
        ..Default::default()
    };
    let mt = MediaTrack::new(params(&f, &tl, &lines), &ti);
    let recv = rtp_receiver(webrtc::RtpCodecType::Video);

    let (new_codec, added) =
        mt.add_receiver(recv.clone(), track_remote("cid-vp8", "", 3001, vp8()), "0");
    assert_eq!(
        "new=true added=true receivers=video/VP8=dummy(true),video/H264=dummy(false) mime=video/VP8 mid=0 simulcast=false muted=false open=true pending=false codecs=video/VP8|mid=0|:3001/0 video/H264|mid=|:0/0 layers=:3001/0",
        format!("new={new_codec} added={added} {}", state(&mt))
    );
    let (new_codec, added) = mt.add_receiver(
        recv.clone(),
        track_remote("cid-h264", "", 3002, h264()),
        "1",
    );
    assert_eq!(
        "new=true added=true receivers=video/VP8=dummy(true),video/H264=dummy(true) mime=video/VP8 mid=0 simulcast=false muted=false open=true pending=false codecs=video/VP8|mid=0|:3001/0 video/H264|mid=1|:3002/0 layers=:3001/0 active=video/VP8",
        format!(
            "new={new_codec} added={added} {} active={}",
            state(&mt),
            mt.media_track_receiver().active_receiver().unwrap().mime()
        )
    );
    let codec_state =
        |m: mime::MimeType| mt.media_track_receiver().receiver(m).unwrap().codec_state();
    assert_eq!(
        sfu::ReceiverCodecState::Suspended,
        codec_state(mime::MimeType::Vp8)
    );
    assert_eq!(
        sfu::ReceiverCodecState::Normal,
        codec_state(mime::MimeType::H264)
    );

    // the regression reached dynacast, which told the listener
    eventually_async(
        || !lines.lock().is_empty(),
        StdDuration::from_secs(5),
        StdDuration::from_millis(10),
    )
    .await;
    assert_eq!(
        "track=TR_backup muted=false subscribed=video/H264[LOW=true,MEDIUM=true,HIGH=true];video/VP8[LOW=false,MEDIUM=false,HIGH=false] max=video/H264=HIGH;video/VP8=OFF",
        lines.lock().join(" | ")
    );

    mt.close(false);
}

fn type_name(r: &Arc<dyn sfu::TrackReceiver>) -> &'static str {
    let any: Arc<dyn Any + Send + Sync> = r.clone();
    if any.is::<sfu::RedPrimaryReceiver>() {
        "*sfu.RedPrimaryReceiver"
    } else if any.is::<sfu::RedReceiver>() {
        "*sfu.RedReceiver"
    } else {
        "other"
    }
}

// An audio track published as RED, and one published as Opus. Expected values: the original
// printed them (its RED test).
#[tokio::test(flavor = "multi_thread")]
async fn red_and_opus_tracks_get_their_red_receivers() {
    let f = factory(&[4001, 4002]);
    let tl = Arc::new(types::FakeParticipantTelemetryListener::default());
    let recv = rtp_receiver(webrtc::RtpCodecType::Audio);
    let audio_info = |sid: &str, mime_type: &str, cid: &str| livekit::TrackInfo {
        sid: sid.to_string(),
        r#type: livekit::TrackType::Audio as i32,
        source: livekit::TrackSource::Microphone as i32,
        codecs: vec![livekit::SimulcastCodecInfo {
            mime_type: mime_type.to_string(),
            cid: cid.to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };

    let red_track = MediaTrack::new(
        params(&f, &tl, &Lines::default()),
        &audio_info("TR_red", "audio/red", "cid-red"),
    );
    let (new_codec, added) =
        red_track.add_receiver(recv.clone(), track_remote("cid-red", "", 4001, red()), "0");
    let p: Arc<dyn sfu::TrackReceiver> = primary(&red_track);
    assert_eq!(
        "new=true added=true receivers=audio/red=dummy(true) mime=audio/red mid=0 simulcast=false muted=false open=true pending=false codecs=audio/red|mid=0| layers= primaryForRed=*sfu.RedPrimaryReceiver same=true red=false",
        format!(
            "new={new_codec} added={added} {} primaryForRed={} same={} red={}",
            state(&red_track),
            type_name(&p.get_primary_receiver_for_red()),
            Arc::ptr_eq(
                &p.get_primary_receiver_for_red(),
                &p.get_primary_receiver_for_red()
            ),
            Arc::ptr_eq(&p.get_red_receiver(), &p),
        )
    );

    let opus_track = MediaTrack::new(
        params(&f, &tl, &Lines::default()),
        &audio_info("TR_opus", "audio/opus", "cid-opus"),
    );
    let (new_codec, added) = opus_track.add_receiver(
        recv.clone(),
        track_remote("cid-opus", "", 4002, opus()),
        "1",
    );
    let p: Arc<dyn sfu::TrackReceiver> = primary(&opus_track);
    assert_eq!(
        "new=true added=true receivers=audio/opus=dummy(true) mime=audio/opus mid=1 simulcast=false muted=false open=true pending=false codecs=audio/opus|mid=1| layers= red=*sfu.RedReceiver same=true primaryForRed=false",
        format!(
            "new={new_codec} added={added} {} red={} same={} primaryForRed={}",
            state(&opus_track),
            type_name(&p.get_red_receiver()),
            Arc::ptr_eq(&p.get_red_receiver(), &p.get_red_receiver()),
            Arc::ptr_eq(&p.get_primary_receiver_for_red(), &p),
        )
    );

    red_track.close(false);
    opus_track.close(false);
}

// The simulcast track with its three layers added, the lines its dynacast listener gets,
// and its receiver.
fn simulcast_track_with_layers() -> (
    Arc<buffer::Factory>,
    Arc<MediaTrack>,
    Lines,
    Arc<sfu::WebRtcReceiver>,
) {
    let f = factory(&[1001, 1002, 1003]);
    let tl = Arc::new(types::FakeParticipantTelemetryListener::default());
    let lines = Lines::default();
    let mt = MediaTrack::new(params(&f, &tl, &lines), &simulcast_info());
    let recv = rtp_receiver(webrtc::RtpCodecType::Video);
    for (i, rid) in ["q", "h", "f"].into_iter().enumerate() {
        mt.add_receiver(
            recv.clone(),
            track_remote("cid-vp8", rid, 1001 + i as u32, vp8()),
            "0",
        );
    }
    let wr = primary(&mt);
    (f, mt, lines, wr)
}

// Expected values: the original printed them (lines 1 and 2 of its mute and dynacast test).
#[tokio::test(flavor = "multi_thread")]
async fn muting_and_unmuting_reach_the_receiver_and_the_track_info() {
    let (_f, mt, _lines, wr) = simulcast_track_with_layers();
    let muted = || {
        format!(
            "muted={} info={} receiver={}",
            mt.is_muted(),
            mt.to_proto().muted,
            wr.track_info().muted
        )
    };

    mt.set_muted(true);
    assert_eq!("muted=true info=true receiver=true", muted());
    mt.set_muted(false);
    assert_eq!("muted=false info=false receiver=false", muted());

    mt.close(false);
}

// Expected values: the original printed them (lines 3 and 4 of its mute and dynacast test,
// whose steps this repeats). The receiver's expected layer is read by setting the next one,
// which gives the one before.
#[tokio::test(flavor = "multi_thread")]
async fn dynacast_tells_the_listener_the_maximum_subscribed_quality() {
    let (_f, mt, lines, wr) = simulcast_track_with_layers();
    mt.set_muted(true);
    mt.set_muted(false);

    mt.notify_subscriber_node_max_quality(
        &"ND_1".into(),
        &[types::SubscribedCodecQuality {
            codec_mime: mime::MimeType::Vp8,
            quality: livekit::VideoQuality::Medium,
        }],
    );
    eventually_async(
        || !lines.lock().is_empty(),
        StdDuration::from_secs(5),
        StdDuration::from_millis(10),
    )
    .await;
    tokio::time::sleep(StdDuration::from_millis(100)).await;
    assert_eq!(
        "track=TR_video muted=false subscribed=video/VP8[LOW=true,MEDIUM=true,HIGH=false] max=video/VP8=MEDIUM expected=1",
        format!(
            "{} expected={}",
            lines.lock().join(" | "),
            wr.stream_tracker_manager()
                .set_max_expected_spatial_layer(1)
        )
    );

    // muted: the publisher is not told, the receiver is
    mt.set_muted(true);
    mt.notify_subscriber_node_max_quality(
        &"ND_1".into(),
        &[types::SubscribedCodecQuality {
            codec_mime: mime::MimeType::Vp8,
            quality: livekit::VideoQuality::High,
        }],
    );
    tokio::time::sleep(StdDuration::from_millis(300)).await;
    assert_eq!(
        "calls=1 expected=2",
        format!(
            "calls={} expected={}",
            lines.lock().len(),
            wr.stream_tracker_manager()
                .set_max_expected_spatial_layer(2)
        )
    );

    mt.close(false);
}

fn camera_info(sid: &str) -> livekit::TrackInfo {
    livekit::TrackInfo {
        sid: sid.to_string(),
        r#type: livekit::TrackType::Video as i32,
        source: livekit::TrackSource::Camera as i32,
        width: 1280,
        height: 720,
        codecs: vec![livekit::SimulcastCodecInfo {
            mime_type: "video/VP8".to_string(),
            cid: format!("cid-{sid}"),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn on_close_lines(mt: &MediaTrack) -> Lines {
    let lines = Lines::default();
    let l = lines.clone();
    mt.add_on_close(Some(Box::new(move |is_expected_to_resume: bool| {
        l.lock().push(format!("closed({is_expected_to_resume})"));
    })));
    lines
}

// The buffer of a track's only stream is closed (as the connection's sink does when the
// stream ends): its receiver closes, and with it the track. Expected values: the original
// printed them (lines 1 and 2 of its close test; a buffer that never had a packet has no
// final statistics to report).
#[tokio::test(flavor = "multi_thread")]
async fn closing_the_buffer_closes_the_receiver_and_the_track() {
    let f = factory(&[5001]);
    let tl = Arc::new(types::FakeParticipantTelemetryListener::default());
    let recv = rtp_receiver(webrtc::RtpCodecType::Video);
    let mt = MediaTrack::new(params(&f, &tl, &Lines::default()), &camera_info("TR_a"));
    let closed = on_close_lines(&mt);
    mt.add_receiver(recv, track_remote("cid-TR_a", "", 5001, vp8()), "0");
    let wr = primary(&mt);
    assert_eq!(
        "receivers=video/VP8=dummy(true) mime=video/VP8 mid=0 simulcast=false muted=false open=true pending=false codecs=video/VP8|mid=0| layers=",
        state(&mt)
    );

    f.get_buffer(5001).unwrap().close().unwrap();
    eventually_async(
        || !closed.lock().is_empty(),
        StdDuration::from_secs(5),
        StdDuration::from_millis(10),
    )
    .await;
    assert_eq!(
        "receivers= mime=video/VP8 mid=0 simulcast=false muted=false open=false pending=true codecs=video/VP8|mid=0| layers= receiverClosed=true onClose=closed(false) finalStats=0",
        format!(
            "{} receiverClosed={} onClose={} finalStats={}",
            state(&mt),
            wr.is_closed(),
            closed.lock().join(","),
            tl.on_track_publish_rtp_stats_call_count()
        )
    );
}

// Closing the track closes it and lets go of its receivers, which stay open, as upstream:
// they close when their buffers do. Expected values: the original printed them (line 3 of
// its close test).
#[tokio::test(flavor = "multi_thread")]
async fn closing_the_track_closes_it_and_lets_go_of_its_receivers() {
    let f = factory(&[5002]);
    let tl = Arc::new(types::FakeParticipantTelemetryListener::default());
    let recv = rtp_receiver(webrtc::RtpCodecType::Video);
    let mt = MediaTrack::new(params(&f, &tl, &Lines::default()), &camera_info("TR_b"));
    let closed = on_close_lines(&mt);
    mt.add_receiver(recv, track_remote("cid-TR_b", "", 5002, vp8()), "1");
    let wr = primary(&mt);

    mt.close(true);
    assert_eq!(
        "receivers= mime=video/VP8 mid=1 simulcast=false muted=false open=false pending=true codecs=video/VP8|mid=1| layers= receiverClosed=false onClose=closed(true)",
        format!(
            "{} receiverClosed={} onClose={}",
            state(&mt),
            wr.is_closed(),
            closed.lock().join(",")
        )
    );
}

// New for Musivum: a receiver writes a packet to its down tracks on several threads only from
// 300 of them, with batch IO or without (see the header of mediatrack.rs).
#[test]
fn a_receiver_fans_out_on_several_threads_only_from_300_down_tracks() {
    let ti = livekit::TrackInfo {
        sid: "TR_fanout".to_string(),
        r#type: livekit::TrackType::Video as i32,
        ..Default::default()
    };
    for media_batch_io_enabled in [false, true] {
        let mt = MediaTrack::new(
            MediaTrackParams {
                media_batch_io_enabled,
                ..Default::default()
            },
            &ti,
        );
        assert_eq!(
            300,
            mt.get_receiver_lb_threshold(),
            "batch IO {media_batch_io_enabled}"
        );
    }
}

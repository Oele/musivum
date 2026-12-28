// Ported from LiveKit, pkg/rtc/participant_internal_test.go at v1.14.1.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Every participant is made by
// `new_participant_for_test_with_opts`, as upstream, on a node of its own (on the loopback
// interface); a test that makes one runs on the runtime, as a participant's transports do. A
// plain pion peer connection of a test is a connection of Musivum's layer, on a node of its own.
// What else differs:
// - A test that the original runs on a zero `ParticipantImpl{}` (`TestIsReady`,
//   `TestPublishCodecFallbackSkipsRTX`) runs on what Rust can make: `TestIsReady` on a test
//   participant whose state it sets, `TestPublishCodecFallbackSkipsRTX` on
//   `setup_enabled_codecs`, which gives the two lists it sets upstream.
// - `p.UpTrackManager.publishedTracks["cid"] = track` (a write into the manager's map
//   "without lock - for testing purpose only") is `add_published_track`, which is the same for
//   a fake track (the key is the track's ID there, which nothing here reads), and the length
//   of that map is the number of `get_published_tracks`.
// - The twirp code of `ErrMoveOldClientVersion` (`FailedPrecondition`): psrpc is not ported,
//   and the error has no code here; the assertion is a comment at its place.
// - `p.params.Sink = msg` (TestDisconnectTiming) changes nothing upstream, the participant
//   having handed its sink to the signaller when it was made: the parameters are not changed
//   after that here, and the line is a comment.
// - `p.params.LoggerResolver` and `p.params.ReporterResolver` (TestLeaveJoinSession) are not
//   there: a comment at their place.
// - pion's default codecs (`webrtc.NewPeerConnection(webrtc.Configuration{})`): the client's
//   media engine registers, in pion's order, those of pion's default codecs that the port's
//   `create_media_engine` registers (`pion_default_codecs`); `transceiver.Sender().GetParameters()`
//   is the receiver's parameters, which are the transceiver's codecs as pion's sender's are
//   (see the header of transport_impl.rs). A simulcast sender of pion (`sender.AddEncoding`)
//   is a sender of one stream whose offer is written as pion writes a simulcast one (its
//   SSRCs left out, its rids and `a=simulcast` added), as the connection layer's own test of
//   simulcast does it: the layer has no simulcast sender.
// - What a stub of a fake sees is recorded and asserted on the test's thread, where the
//   original calls `require` inside the stub (on the transport's thread).
// - An unknown field set on a message (`ProtoReflect().SetUnknown`): prost's messages keep
//   none, so a field the message has, of the same size, stands for it.
// - The tests of a failed media bind, which upstream added to mediatrack_test.go with
//   042900449, are here: they call the participant's own functions, which a test of
//   mediatrack.rs cannot reach. `addRecvonlyAudioTransceiver` adds the transceiver to the
//   publisher's peer connection and sets its mid "0"; the layer gives a transceiver its mid in
//   a negotiation, so a client offers the publisher an audio section, which gives the
//   publisher a receiving transceiver with mid "0" (the migration is set complete first, so
//   that the offer is not held).
// - TestCloseCallbackRegistrationDuringClose runs on a test participant, not a zero one, and
//   waits until the registering goroutine is in `AddOnClose` by looking at the stacks of all
//   goroutines (`runtime.Stack`), which Rust cannot: the thread is given 100 ms to get to the
//   lock. The test cannot fail with the fix; without it, it fails unless the thread takes
//   longer than that.
// - The psrpc code of the limit errors of `UpdateMetadata` (`psrpc.InvalidArgument`,
//   TestUpdateMetadataLimitErrors) is the code the signalling error maps to
//   (`signalling::Error::psrpc_code`), as psrpc is not ported.
// - `require.Same` on the disconnect timer compares the timer's number (see the header of
//   participant.rs); `disconnectExpiry(p)` is a function that is given the participant.
// - The metrics are shared by every test of the crate, which run at the same time:
//   TestCloseRecordsUnfinishedPublishesAndSessionStart and
//   TestReleasePendingTrackOnUnknownCodec assert what is added with "at least". `promSum` is a
//   function per metric and labels that they read.
// - TestICEConfigChangedReportsOnlyLearned changes the participant's params halfway, which
//   cannot be done here: the second half has a participant of its own (said at the test).

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration as StdDuration;

use super::*;
use crate::protocol::codecs::{OPUS_CODEC_PARAMETERS, RED_CODEC_PARAMETERS};
use crate::protocol::logger;
use crate::protocol::sdp as lksdp;
use crate::routing::{self, FakeMessageSink};
use crate::rtc::types::{
    FakeLocalMediaTrack, FakeLocalParticipant, FakeLocalParticipantHelper,
    FakeLocalParticipantListener, FakeMediaTrack, FakeParticipantTelemetryListener, FakeRoom,
    FakeSubscribedTrack,
};
use crate::rtc::{
    DirectionConfig, broadcast_data_message_for_room_from, create_media_engine,
    logger_with_participant,
};
use crate::testutils::{eventually_async, fakes, with_timeout_async};
use crate::webrtc::peerconnection::{
    Configuration, MediaEngine, NodeConfig, PeerConnection, RtpTransceiverDirection,
    RtpTransceiverInit, SdpType,
};
use crate::webrtc::{RtpCodecCapability, RtpCodecParameters, RtpCodecType, TrackLocalContext};

const FIVE_SECONDS: StdDuration = StdDuration::from_secs(5);
const TEN_MS: StdDuration = StdDuration::from_millis(10);

#[tokio::test(flavor = "multi_thread")]
async fn test_is_ready() {
    let tests = [
        (livekit::participant_info::State::Joining, false),
        (livekit::participant_info::State::Joined, true),
        (livekit::participant_info::State::Active, true),
        (livekit::participant_info::State::Disconnected, false),
    ];

    for (state, ready) in tests {
        // `p := &ParticipantImpl{}`: a test participant, whose state is set (see the header)
        let p = new_participant_for_test("test");
        p.state.store(state as i32);
        assert_eq!(ready, p.is_ready(), "{}", state.as_str_name());
    }
}

// Disabling a codec can leave the publish list with only RTX and FEC. The
// fallback must still pick a real codec, or the track registers as RTX and
// subscribers see a blank tile.
#[test]
fn test_publish_codec_fallback_skips_rtx() {
    let h264 = livekit::Codec {
        mime: mime::MimeType::H264.as_str().to_string(),
        ..Default::default()
    };
    let rtx = livekit::Codec {
        mime: mime::MimeType::Rtx.as_str().to_string(),
        ..Default::default()
    };

    // `newParticipant().setupEnabledCodecs(...)`: the lists it sets (see the header)
    let setup_enabled_codecs =
        |publish: &[livekit::Codec], disabled: Option<&livekit::DisabledCodecs>| {
            ParticipantImpl::setup_enabled_codecs(&logger::get_logger(), publish, &[], disabled).0
        };

    {
        // h264 enabled, rtx is last and not chosen
        let enabled_publish_codecs = setup_enabled_codecs(&[h264.clone(), rtx.clone()], None);

        assert_eq!(
            mime::MimeType::H264.as_str(),
            select_alternative_video_codec(&enabled_publish_codecs)
        );
    }

    {
        // h264 disabled leaves rtx only, fallback avoids rtx
        let disabled = livekit::DisabledCodecs {
            publish: vec![livekit::Codec {
                mime: mime::MimeType::H264.as_str().to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let enabled_publish_codecs = setup_enabled_codecs(&[h264, rtx], Some(&disabled));

        assert_eq!(1, enabled_publish_codecs.len());
        assert!(mime::is_mime_type_string_rtx(
            &enabled_publish_codecs[0].mime
        ));

        let alt = select_alternative_video_codec(&enabled_publish_codecs);
        assert!(
            !mime::is_mime_type_string_rtx(&alt),
            "fallback must not be rtx, got {alt:?}"
        );
        assert_eq!(mime::MimeType::Vp8.as_str(), alt);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_supports_transceiver_reuse() {
    // Browser / Os values are what the server's user agent parser sets for desktop Safari
    let safari = livekit::ClientInfo {
        browser: "Safari".to_string(),
        os: "Mac OS X".to_string(),
        ..Default::default()
    };
    let track: Arc<dyn types::MediaTrack> = Arc::new(FakeMediaTrack::default());

    // a one shot client, i. e. WHIP, cannot negotiate again, so the transceivers of its offer are
    // the only place for a subscribed track, also on a client that does not re-use otherwise
    {
        // one shot signalling re-uses on Safari
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                client_info: Some(safari.clone()),
                one_shot: true,
                ..Default::default()
            }),
        );
        assert!(
            p.supports_transceiver_reuse(track.clone()),
            "one shot signalling re-uses on Safari"
        );
    }

    {
        // regular signalling does not re-use on Safari
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                client_info: Some(safari.clone()),
                ..Default::default()
            }),
        );
        assert!(
            !p.supports_transceiver_reuse(track.clone()),
            "regular signalling does not re-use on Safari"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_supports_moving() {
    {
        // current protocol version
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                protocol_version: types::ProtocolVersion(types::CURRENT_PROTOCOL),
                client_info: Some(livekit::ClientInfo::default()),
                ..Default::default()
            }),
        );
        assert_eq!(Ok(()), p.supports_moving());
    }

    // a move rejected because of what the participant is cannot be retried into working, but it is
    // still a caller error, so it has to surface as a 4xx rather than a 500
    {
        // client version that cannot be moved
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                protocol_version: types::ProtocolVersion(6),
                ..Default::default()
            }),
        );

        let err = p.supports_moving();
        assert_eq!(Err(Error::MoveOldClientVersion), err);

        // `require.ErrorAs(t, err, &twirpErr)` and
        // `require.Equal(t, twirp.FailedPrecondition, twirpErr.Code())`: the error has no code
        // of psrpc here (see the header)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_track_publishing() {
    {
        // should send the correct events
        let p = new_participant_for_test("test");
        let track = Arc::new(FakeMediaTrack::default());
        track.id_returns("id".into());
        let published = Arc::new(AtomicBool::new(false));
        let updated = Arc::new(AtomicBool::new(false));
        let listener = fake_listener(&p);
        {
            let updated = updated.clone();
            listener.on_track_updated_calls(move |_p, _track| {
                updated.store(true, Ordering::SeqCst);
            });
        }
        {
            let published = published.clone();
            listener.on_track_published_calls(move |_p, _track| {
                published.store(true, Ordering::SeqCst);
            });
        }
        p.up_track_manager.add_published_track(track.clone());
        p.handle_track_published(track, false, false);
        assert!(
            published.load(Ordering::SeqCst),
            "should send the correct events"
        );
        assert!(
            !updated.load(Ordering::SeqCst),
            "should send the correct events"
        );
        assert_eq!(
            1,
            p.up_track_manager.get_published_tracks().len(),
            "should send the correct events"
        );
    }

    {
        // sends back trackPublished event
        let p = new_participant_for_test("test");
        let sink = fake_sink(&p);
        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            name: "webcam".to_string(),
            r#type: livekit::TrackType::Video as i32,
            width: 1024,
            height: 768,
            ..Default::default()
        });
        assert_eq!(1, sink.write_message_call_count());
        let res = signal_response(sink.write_message_args_for_call(0));
        let Some(livekit::signal_response::Message::TrackPublished(published)) = res.message else {
            panic!("not a TrackPublished: {res:?}");
        };
        assert_eq!("cid", published.cid);
        let track = published.track.unwrap();
        assert_eq!("webcam", track.name);
        assert_eq!(livekit::TrackType::Video as i32, track.r#type);
        assert_eq!(1024, track.width);
        assert_eq!(768, track.height);
    }

    {
        // bounds track source
        let max_track_source =
            sutils::enum_bound(&livekit::enum_value_names("livekit.TrackSource"));
        for (source, want) in [
            (
                livekit::TrackSource::Camera as i32,
                livekit::TrackSource::Camera as i32,
            ),
            (max_track_source - 1, max_track_source - 1), // newer source, passes through
            (max_track_source, livekit::TrackSource::Unknown as i32),
            (-1, livekit::TrackSource::Unknown as i32),
            (1 << 30, livekit::TrackSource::Unknown as i32),
        ] {
            let p = new_participant_for_test("test");
            let sink = fake_sink(&p);
            p.add_track(&livekit::AddTrackRequest {
                cid: "cid".to_string(),
                name: "webcam".to_string(),
                r#type: livekit::TrackType::Video as i32,
                source,
                ..Default::default()
            });
            assert_eq!(1, sink.write_message_call_count());
            let res = signal_response(sink.write_message_args_for_call(0));
            let Some(livekit::signal_response::Message::TrackPublished(published)) = res.message
            else {
                panic!("not a TrackPublished: {res:?}");
            };
            assert_eq!(want, published.track.unwrap().source, "source {source}");
        }
    }

    {
        // should not allow adding of duplicate tracks
        let p = new_participant_for_test("test");
        let sink = fake_sink(&p);
        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            name: "webcam".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            name: "duplicate".to_string(),
            r#type: livekit::TrackType::Audio as i32,
            ..Default::default()
        });

        // error response on duplicate adds a message
        assert_eq!(
            2,
            sink.write_message_call_count(),
            "should not allow adding of duplicate tracks"
        );
    }

    {
        // should queue adding of duplicate tracks if already published by client id in signalling
        let name = "should queue adding of duplicate tracks if already published by client id in signalling";
        let p = new_participant_for_test("test");
        let sink = fake_sink(&p);

        let track = Arc::new(FakeLocalMediaTrack::default());
        track.has_signal_cid_calls(|s| s == "cid");
        track.to_proto_returns(livekit::TrackInfo::default());
        track.is_open_returns(true);
        // directly add to publishedTracks without lock - for testing purpose only
        p.up_track_manager.add_published_track(track);

        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            name: "webcam".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        // `queued` `RequestResponse` should add a message
        assert_eq!(1, sink.write_message_call_count(), "{name}");
        assert_eq!(1, pending_track_infos(&p, "cid").len(), "{name}");

        // add again - it should be added to the queue
        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            name: "webcam".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        // `queued` `RequestResponse`s should have been sent for duplicate additions
        assert_eq!(2, sink.write_message_call_count(), "{name}");
        let track_infos = pending_track_infos(&p, "cid");
        assert_eq!(2, track_infos.len(), "{name}");

        // check SID is the same
        assert_eq!(track_infos[0].sid, track_infos[1].sid, "{name}");
    }

    {
        // should queue adding of duplicate tracks if already published by client id in sdp
        let name =
            "should queue adding of duplicate tracks if already published by client id in sdp";
        let p = new_participant_for_test("test");
        let sink = fake_sink(&p);

        let track = Arc::new(FakeLocalMediaTrack::default());
        track.to_proto_returns(livekit::TrackInfo::default());
        track.is_open_returns(true);
        track.has_sdp_cid_calls(|s| s == "cid");
        // directly add to publishedTracks without lock - for testing purpose only
        p.up_track_manager.add_published_track(track);

        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            name: "webcam".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        // `queued` `RequestResponse` should add a message
        assert_eq!(1, sink.write_message_call_count(), "{name}");
        assert_eq!(1, pending_track_infos(&p, "cid").len(), "{name}");

        // add again - it should be added to the queue
        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            name: "webcam".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        // `queued` `RequestResponse`s should have been sent for duplicate additions
        assert_eq!(2, sink.write_message_call_count(), "{name}");
        let track_infos = pending_track_infos(&p, "cid");
        assert_eq!(2, track_infos.len(), "{name}");

        // check SID is the same
        assert_eq!(track_infos[0].sid, track_infos[1].sid, "{name}");
    }

    // `p.pendingTracks[cid].queued`
    let is_queued =
        |p: &ParticipantImpl, cid: &str| p.pending_tracks_lock.read().pending_tracks[cid].queued;

    {
        let name = "should not queue a republish behind a track that is still closing";
        let (p, _) = new_participant_with_pending_track(livekit::TrackType::Video);
        let sink = fake_sink(&p);
        let closing = publish_pending_track(&p, livekit::TrackType::Video);
        assert!(closing.has_sdp_cid(PENDING_TRACK_CID), "{name}");
        // the receiver closed, the track leaves publishedTracks once its subscribers flush
        closing.media_track_receiver().set_closing(false);
        assert!(
            p.get_published_track_by_signal_cid(PENDING_TRACK_CID)
                .is_none(),
            "{name}"
        );
        assert!(
            p.get_published_track_by_sdp_cid(PENDING_TRACK_CID)
                .is_none(),
            "{name}"
        );

        let written = sink.write_message_call_count();
        p.add_track(&livekit::AddTrackRequest {
            cid: PENDING_TRACK_CID.to_string(),
            name: "track".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        assert_eq!(written + 1, sink.write_message_call_count(), "{name}");
        let res = signal_response(sink.write_message_args_for_call(written));
        assert!(
            matches!(
                res.message,
                Some(livekit::signal_response::Message::TrackPublished(_))
            ),
            "{name}: not a TrackPublished: {res:?}"
        );
        assert!(!is_queued(&p, PENDING_TRACK_CID), "{name}");

        // the closing track finishing its close does not answer the republish again
        closing.close(false);
        assert_eq!(written + 1, sink.write_message_call_count(), "{name}");
        assert!(has_pending_track(&p, PENDING_TRACK_CID), "{name}");

        // media with the same sdp cid lands on the republished track, not the closed one
        let republished = publish_pending_track(&p, livekit::TrackType::Video);
        assert_ne!(closing.id(), republished.id(), "{name}");
        assert_eq!(1, p.up_track_manager.get_published_tracks().len(), "{name}");
    }

    {
        let name = "a queued replacement waits for the open track that holds its cid, not an earlier closing one";
        let (p, _) = new_participant_with_pending_track(livekit::TrackType::Video);
        let sink = fake_sink(&p);
        let first = publish_pending_track(&p, livekit::TrackType::Video);
        first.media_track_receiver().set_closing(false);

        p.add_track(&livekit::AddTrackRequest {
            cid: PENDING_TRACK_CID.to_string(),
            name: "track".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        let second = publish_pending_track(&p, livekit::TrackType::Video);

        // a third publish of the cid queues behind the open second track
        p.add_track(&livekit::AddTrackRequest {
            cid: PENDING_TRACK_CID.to_string(),
            name: "track".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        assert!(is_queued(&p, PENDING_TRACK_CID), "{name}");
        let written = sink.write_message_call_count();

        first.close(false);
        assert_eq!(written, sink.write_message_call_count(), "{name}");
        assert!(is_queued(&p, PENDING_TRACK_CID), "{name}");

        second.close(false);
        assert_eq!(written + 1, sink.write_message_call_count(), "{name}");
        let res = signal_response(sink.write_message_args_for_call(written));
        assert!(
            matches!(
                res.message,
                Some(livekit::signal_response::Message::TrackPublished(_))
            ),
            "{name}: not a TrackPublished: {res:?}"
        );
        assert!(!is_queued(&p, PENDING_TRACK_CID), "{name}");
    }

    {
        let name =
            "a queued replacement matched only by SDP cid is released when that track closes";
        let p = new_participant_for_test("test");
        let sink = fake_sink(&p);
        p.add_track(&livekit::AddTrackRequest {
            cid: "y".to_string(),
            name: "track".to_string(),
            r#type: livekit::TrackType::Video as i32,
            simulcast_codecs: vec![livekit::SimulcastCodec {
                codec: "vp8".to_string(),
                cid: "y".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        });
        let alias = {
            let mut pt = p.pending_tracks_lock.write();
            let (signal_cid, ti, _, _, _) =
                pt.get_pending_track("y", livekit::TrackType::Video, true);
            p.add_media_track(&mut pt, &signal_cid, &ti.unwrap())
        };
        alias
            .media_track_receiver()
            .update_codec_sdp_cid(mime::MimeType::Vp8, "x");
        assert!(alias.has_sdp_cid("x"), "{name}");
        assert!(!alias.has_signal_cid("x"), "{name}");

        // a publish of x queues behind the track whose SDP cid is x
        p.add_track(&livekit::AddTrackRequest {
            cid: "x".to_string(),
            name: "track".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        assert!(is_queued(&p, "x"), "{name}");
        let written = sink.write_message_call_count();

        alias.close(false);
        assert_eq!(written + 1, sink.write_message_call_count(), "{name}");
        assert!(!is_queued(&p, "x"), "{name}");
    }

    {
        // should release timed out pending tracks when at the pending track limit
        let name = "should release timed out pending tracks when at the pending track limit";
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                protocol_version: types::ProtocolVersion(7),
                ..Default::default()
            }),
        );
        let sink = fake_sink(&p);
        let supervisor = p.supervisor.clone().unwrap();

        // one slot holds two queued entries that share a track id, both before any media
        let queued = p.add_pending_track(&add_track_request("cidq", "q0"));
        assert!(queued.is_some(), "{name}");
        let queued = queued.unwrap();
        p.add_pending_track(&add_track_request("cidq", "q1")); // queued, returns nil
        assert_eq!(2, pending_track_infos(&p, "cidq").len(), "{name}");

        let mut sids = Vec::new();
        for i in 0..C_MAX_PENDING_TRACKS - 1 {
            let ti =
                p.add_pending_track(&add_track_request(&format!("cid{i}"), &format!("track{i}")));
            assert!(ti.is_some(), "{name}");
            sids.push(livekit::TrackId::from(ti.unwrap().sid.as_str()));
        }
        assert_eq!(C_MAX_PENDING_TRACKS, num_pending_tracks(&p), "{name}");

        // nothing timed out, so a new publish is rejected
        assert!(
            p.add_pending_track(&add_track_request("fresh", "fresh"))
                .is_none(),
            "{name}"
        );

        // one lone track times out, a new publish takes its slot
        supervisor.set_publication_timed_out_for_test(&sids[0]);
        let num_messages = sink.write_message_call_count();
        assert!(
            p.add_pending_track(&add_track_request("fresh", "fresh"))
                .is_some(),
            "{name}"
        );
        assert!(!has_pending_track(&p, "cid0"), "{name}");
        assert!(has_pending_track(&p, "fresh"), "{name}");
        assert_eq!(C_MAX_PENDING_TRACKS, num_pending_tracks(&p), "{name}");
        assert!(supervisor.timed_out_publications().is_empty(), "{name}");

        assert_eq!(num_messages + 1, sink.write_message_call_count(), "{name}");
        let res = signal_response(sink.write_message_args_for_call(num_messages));
        let Some(livekit::signal_response::Message::TrackUnpublished(unpublished)) = res.message
        else {
            panic!("{name}: not a TrackUnpublished: {res:?}");
        };
        assert_eq!(sids[0].as_str(), unpublished.track_sid, "{name}");

        // the queued track id times out, both entries are released together
        supervisor.set_publication_timed_out_for_test(&livekit::TrackId::from(queued.sid.as_str()));
        assert!(
            p.add_pending_track(&add_track_request("fresh2", "fresh2"))
                .is_some(),
            "{name}"
        );
        assert!(!has_pending_track(&p, "cidq"), "{name}");
        assert!(has_pending_track(&p, "fresh2"), "{name}");
        assert_eq!(C_MAX_PENDING_TRACKS, num_pending_tracks(&p), "{name}");
    }

    {
        // should not match late media of a released pending track to another pending track
        let name =
            "should not match late media of a released pending track to another pending track";
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                protocol_version: types::ProtocolVersion(7),
                ..Default::default()
            }),
        );

        let released = p.add_pending_track(&add_track_request("cidA", "a"));
        assert!(released.is_some(), "{name}");
        let released = released.unwrap();
        // SDP client id that an offer would set, as Firefox does
        p.pending_tracks_lock
            .write()
            .pending_tracks
            .get_mut("cidA")
            .unwrap()
            .track_infos[0]
            .codecs[0]
            .sdp_cid = "sdpA".to_string();

        {
            let mut pt = p.pending_tracks_lock.write();
            p.release_pending_track_locked(
                &mut pt,
                &livekit::TrackId::from(released.sid.as_str()),
                &[],
            );
        }

        let other = p.add_pending_track(&add_track_request("cidB", "b"));
        assert!(other.is_some(), "{name}");
        let other = other.unwrap();

        // media for the released track, by signal or SDP client id, does not fall back to the other track by type
        for cid in ["cidA", "sdpA"] {
            let (_, ti, _, _, _) = p.pending_tracks_lock.read().get_pending_track(
                cid,
                livekit::TrackType::Video,
                true,
            );
            assert!(ti.is_none(), "{name}: {cid}");
        }
        // an unknown client id still falls back by type, as before
        let (_, ti, _, _, _) = p.pending_tracks_lock.read().get_pending_track(
            "unknown",
            livekit::TrackType::Video,
            true,
        );
        assert!(ti.is_some(), "{name}");
        assert_eq!(other.sid, ti.unwrap().sid, "{name}");

        // reusing the released client id publishes on it again
        let reused = p.add_pending_track(&add_track_request("cidA", "a2"));
        assert!(reused.is_some(), "{name}");
        let (_, ti, _, _, _) =
            p.pending_tracks_lock
                .read()
                .get_pending_track("cidA", livekit::TrackType::Video, true);
        assert!(ti.is_some(), "{name}");
        assert_eq!(reused.unwrap().sid, ti.unwrap().sid, "{name}");
        // the old SDP id is cleared too, a reused transceiver keeps it
        let pt = p.pending_tracks_lock.write();
        assert!(!pt.is_released_track_cid_locked("sdpA"), "{name}");
    }

    {
        // should clear a released track when a new request reuses one of its codec client ids
        let name =
            "should clear a released track when a new request reuses one of its codec client ids";
        let p = new_participant_for_test("test");

        let mut pt = p.pending_tracks_lock.write();
        pt.add_released_track_cids_locked(vec![
            "cidA".to_string(),
            "codecA".to_string(),
            "sdpA".to_string(),
        ]);
        pt.add_released_track_cids_locked(vec!["cidB".to_string()]);
        pt.clear_released_track_cids_locked(&livekit::AddTrackRequest {
            cid: "cidC".to_string(),
            simulcast_codecs: vec![livekit::SimulcastCodec {
                codec: "vp8".to_string(),
                cid: "codecA".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        });
        for cid in ["cidA", "codecA", "sdpA"] {
            assert!(!pt.is_released_track_cid_locked(cid), "{name}: {cid}");
        }
        assert!(pt.is_released_track_cid_locked("cidB"), "{name}");
    }

    {
        // should bound released track client ids
        let name = "should bound released track client ids";
        let p = new_participant_for_test("test");

        let mut pt = p.pending_tracks_lock.write();
        for i in 0..=C_MAX_RELEASED_TRACKS {
            pt.add_released_track_cids_locked(vec![format!("cid{i}"), format!("sdp{i}")]);
        }
        assert_eq!(
            C_MAX_RELEASED_TRACKS,
            pt.released_track_cids.len(),
            "{name}"
        );
        // the oldest track ages out with all of its ids
        assert!(!pt.is_released_track_cid_locked("cid0"), "{name}");
        assert!(!pt.is_released_track_cid_locked("sdp0"), "{name}");
        assert!(
            pt.is_released_track_cid_locked(&format!("sdp{C_MAX_RELEASED_TRACKS}")),
            "{name}"
        );
    }

    {
        // should not allow adding disallowed sources
        let name = "should not allow adding disallowed sources";
        let p = new_participant_for_test("test");
        p.set_permission(Some(&livekit::ParticipantPermission {
            can_publish: true,
            can_publish_sources: vec![livekit::TrackSource::Camera as i32],
            ..Default::default()
        }));
        let sink = fake_sink(&p);
        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            name: "webcam".to_string(),
            source: livekit::TrackSource::Camera as i32,
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        });
        assert_eq!(1, sink.write_message_call_count(), "{name}");

        p.add_track(&livekit::AddTrackRequest {
            cid: "cid2".to_string(),
            name: "rejected source".to_string(),
            r#type: livekit::TrackType::Audio as i32,
            source: livekit::TrackSource::Microphone as i32,
            ..Default::default()
        });
        // an error response for disallowed source should send a `RequestResponse`.
        assert_eq!(2, sink.write_message_call_count(), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_set_permission_data_track_subscriptions() {
    let p = new_participant_for_test_with_opts(
        "sub",
        Some(ParticipantOpts {
            permissions: Some(livekit::ParticipantPermission {
                can_subscribe: true,
                ..Default::default()
            }),
            ..Default::default()
        }),
    );

    let pub_id = livekit::ParticipantId::from("PA_pub");
    let dt = DataTrack::new(
        DataTrackParams {
            logger: logger::get_logger(),
            participant_id: {
                let pub_id = pub_id.clone();
                Box::new(move || pub_id.clone())
            },
            participant_identity: "pub".into(),
            bytes_track_stats: None,
            on_demand_changed: None,
            demand_notify_queue: None,
            dynacast_pause_delay: Duration::ZERO,
        },
        &livekit::DataTrackInfo {
            pub_handle: 1,
            sid: "DTR_test".to_string(),
            name: "test".to_string(),
            ..Default::default()
        },
    );

    let helper =
        fakes::downcast::<FakeLocalParticipantHelper>(p.params.participant_helper.clone().unwrap());
    helper.resolve_data_track_returns(types::DataResolverResult {
        data_track: Some(dt.clone()),
        has_permission: true,
        publisher_id: pub_id.clone(),
        publisher_identity: "pub".into(),
        ..Default::default()
    });

    p.subscription_manager.subscribe_to_data_track(&dt.id());
    // the data track adds the subscriber before the subscription manager records it, and a
    // revoke only removes recorded subscriptions, so wait for both
    // "data track subscription should be established"
    eventually_async(
        || {
            dt.is_subscriber(&p.id())
                && p.subscription_manager.get_subscribed_data_tracks().len() == 1
        },
        FIVE_SECONDS,
        TEN_MS,
    )
    .await;

    // revoking canSubscribe should drop data track subscriptions, like media track subscriptions
    assert!(p.set_permission(Some(&livekit::ParticipantPermission {
        can_subscribe: false,
        ..Default::default()
    })));
    assert!(!dt.is_subscriber(&p.id()));
    assert!(
        p.subscription_manager
            .get_subscribed_data_tracks()
            .is_empty()
    );

    // granting canSubscribe again should restore the subscription
    assert!(p.set_permission(Some(&livekit::ParticipantPermission {
        can_subscribe: true,
        ..Default::default()
    })));
    // "data track subscription should be restored"
    eventually_async(|| dt.is_subscriber(&p.id()), FIVE_SECONDS, TEN_MS).await;

    // the deferred closes
    dt.close();
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_out_of_order_updates() {
    let p = new_participant_for_test("test");
    p.update_state(livekit::participant_info::State::Joined);
    p.set_metadata("initial metadata");
    let sink = fakes::downcast::<FakeMessageSink>(p.get_response_sink().unwrap());
    let pi1 = p.to_proto();
    p.set_metadata("second update");
    let pi2 = p.to_proto();

    assert!(pi2.version > pi1.version);

    // send the second update first
    assert_eq!(Ok(()), p.send_participant_update(&[pi2]));
    assert_eq!(Ok(()), p.send_participant_update(&[pi1]));

    // only sent once, and it's the earlier message
    assert_eq!(1, sink.write_message_call_count());
    let sent = signal_response(sink.write_message_args_for_call(0));
    let Some(livekit::signal_response::Message::Update(update)) = sent.message else {
        panic!("not an update: {sent:?}");
    };
    assert_eq!("second update", update.participants[0].metadata);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_server_attributes_not_sent() {
    let p = new_participant_for_test("test");
    p.update_state(livekit::participant_info::State::Joined);
    let sink = fakes::downcast::<FakeMessageSink>(p.get_response_sink().unwrap());

    let attrs: HashMap<String, String> = [
        ("lk.rtc.joinRequestTime".to_string(), "1".to_string()),
        ("app".to_string(), "a".to_string()),
    ]
    .into();
    let other = livekit::ParticipantInfo {
        sid: "PA_other".to_string(),
        identity: "other".to_string(),
        version: 1,
        attributes: attrs.clone(),
        ..Default::default()
    };
    let this = livekit::ParticipantInfo {
        sid: p.id().as_str().to_string(),
        identity: "test".to_string(),
        version: 1,
        attributes: attrs,
        ..Default::default()
    };
    assert_eq!(Ok(()), p.send_participant_update(&[other.clone(), this]));

    let sent = signal_response(sink.write_message_args_for_call(0));
    let Some(livekit::signal_response::Message::Update(update)) = sent.message else {
        panic!("not an update: {sent:?}");
    };
    let sent = update.participants;
    let want: HashMap<String, String> = [("app".to_string(), "a".to_string())].into();
    assert_eq!(want, sent[0].attributes);
    assert_eq!(want, sent[1].attributes);
    // the shared input is not changed
    assert_eq!(2, other.attributes.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recently_disconnected_keeps_update_order() {
    let p = new_participant_for_test("test");

    // fill the update cache (128 entries), the last update is a disconnect
    const CACHE_SIZE: usize = 128;
    for i in 0..CACHE_SIZE {
        let mut state = livekit::participant_info::State::Active;
        if i == CACHE_SIZE - 1 {
            state = livekit::participant_info::State::Disconnected;
        }
        assert_eq!(
            Ok(()),
            p.send_participant_update(&[livekit::ParticipantInfo {
                sid: format!("PA_{i}"),
                identity: format!("p{i}"),
                version: 1,
                state: state as i32,
                ..Default::default()
            }])
        );
    }

    let disconnected = p.get_recently_disconnected_participants(0);
    assert_eq!(1, disconnected.len());
    assert_eq!("PA_127", disconnected[0].sid);

    // an update for a new participant evicts the least recently updated entry,
    // not the disconnect that was just reported
    assert_eq!(
        Ok(()),
        p.send_participant_update(&[livekit::ParticipantInfo {
            sid: "PA_new".to_string(),
            identity: "new".to_string(),
            version: 1,
            state: livekit::participant_info::State::Active as i32,
            ..Default::default()
        }])
    );

    let disconnected = p.get_recently_disconnected_participants(0);
    assert_eq!(1, disconnected.len());
    assert_eq!("PA_127", disconnected[0].sid);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recently_disconnected_since_last_pong() {
    let p = new_participant_for_test("test");

    assert_eq!(
        Ok(()),
        p.send_participant_update(&[livekit::ParticipantInfo {
            sid: "PA_before".to_string(),
            identity: "before".to_string(),
            version: 1,
            state: livekit::participant_info::State::Disconnected as i32,
            ..Default::default()
        }])
    );

    // the disconnect is 10 seconds old when requests buffered by the offline client
    // arrive and move last signal receive time to just before the resume
    let info = {
        let mut updates = p.update_lock.lock();
        let key = livekit::ParticipantId::from("PA_before");
        let mut info = updates.update_cache.peek(&key).cloned().unwrap();
        info.updated_at = info.updated_at.add(Duration::from_secs(-10));
        updates.update_cache.add(key, info.clone());
        info
    };
    p.update_last_seen_signal();

    assert!(p.get_recently_disconnected_participants(0).is_empty());

    // the client processed its last pong 500 ms after the disconnect, which is within the look back
    let disconnected = p.get_recently_disconnected_participants(
        info.updated_at.add(Duration::from_millis(500)).unix_milli(),
    );
    assert_eq!(1, disconnected.len());
    assert_eq!("PA_before", disconnected[0].sid);

    // a last pong time later than last signal receive time does not shorten the look back
    assert_eq!(
        Ok(()),
        p.send_participant_update(&[livekit::ParticipantInfo {
            sid: "PA_now".to_string(),
            identity: "now".to_string(),
            version: 1,
            state: livekit::participant_info::State::Disconnected as i32,
            ..Default::default()
        }])
    );
    let disconnected = p.get_recently_disconnected_participants(
        time::now().add(Duration::from_secs(60)).unix_milli(),
    );
    assert_eq!(1, disconnected.len());
    assert_eq!("PA_now", disconnected[0].sid);
}

// after disconnection, things should continue to function and not panic
#[tokio::test(flavor = "multi_thread")]
async fn test_disconnect_timing() {
    {
        // Negotiate doesn't panic after channel closed
        let p = new_participant_for_test("test");
        let msg = routing::MessageChannel::new(
            livekit::ConnectionId::from("test"),
            routing::DEFAULT_MESSAGE_CHANNEL_SIZE,
        );
        // `p.params.Sink = msg`: no counterpart (see the header)
        let reader = {
            let read_chan = msg.read_chan();
            std::thread::spawn(move || {
                while let Some(msg) = read_chan.blocking_recv() {
                    println!("received message from chan {msg:?}");
                }
            })
        };
        let track = Arc::new(FakeMediaTrack::default());
        p.up_track_manager.add_published_track(track.clone());
        p.handle_track_published(track, false, false);

        // close channel and then try to Negotiate
        msg.close();
        let _ = reader.join();
    }
}

// a second Close returns while the first runs the close callbacks; CloseDone waits for them
#[tokio::test(flavor = "multi_thread")]
async fn test_close_done() {
    let p = new_participant_for_test("test");
    let (in_callback_tx, in_callback) = std::sync::mpsc::channel::<()>();
    let (release_tx, release) = std::sync::mpsc::channel::<()>();
    let release = Mutex::new(release);
    p.add_on_close(
        "test",
        Some(Box::new(move |_| {
            let _ = in_callback_tx.send(());
            let _ = release.lock().recv();
        })),
    );
    let first_close = {
        let p = p.clone();
        std::thread::spawn(move || {
            let _ = p.close(
                false,
                types::ParticipantCloseReason::ClientRequestLeave,
                false,
            );
        })
    };
    in_callback.recv().unwrap();

    assert_eq!(
        Ok(()),
        p.close(false, types::ParticipantCloseReason::RoomClosed, false)
    );
    assert!(
        !p.close_done().is_cancelled(),
        "close done before its callbacks finished"
    );

    drop(release_tx);
    tokio::time::timeout(StdDuration::from_secs(1), p.close_done().cancelled())
        .await
        .expect("close not done after its callbacks finished");
    first_close.join().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_check_metadata_limits_lk_attributes() {
    let p = new_participant_for_test_with_opts(
        "test",
        Some(ParticipantOpts {
            limit_config: config::LimitConfig {
                max_attributes_size: 5,
                max_lk_attributes_size: 10,
                ..Default::default()
            },
            ..Default::default()
        }),
    );

    assert_eq!(
        Ok(()),
        p.check_metadata_limits("", "", &attributes(&[("k", "vvvv"), ("lk.k", "vvvvvv")]))
    );

    let err = p
        .check_metadata_limits("", "", &attributes(&[("lk.k", "vvvvvvv")]))
        .unwrap_err();
    assert_eq!(signalling::Error::LkAttributesExceedsLimits, err);
    assert!(err.is(&signalling::Error::AttributesExceedsLimits));
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_metadata_checks_merged_attributes() {
    let p = new_participant_for_test_with_opts(
        "test",
        Some(ParticipantOpts {
            limit_config: config::LimitConfig {
                max_attributes_size: 5,
                max_lk_attributes_size: 10,
                ..Default::default()
            },
            ..Default::default()
        }),
    );
    let update = |pairs: &[(&str, &str)]| livekit::UpdateParticipantMetadata {
        attributes: attributes(pairs),
        ..Default::default()
    };

    // each update fits the lk. limit alone, but the stored total would not
    assert_eq!(
        Ok(()),
        p.update_metadata(&update(&[("lk.a", "vvvv")]), true)
    );
    let err = p.update_metadata(&update(&[("lk.b", "vvvv")]), true);
    assert!(
        matches!(&err, Err(Error::Signalling(e)) if e.is(&signalling::Error::AttributesExceedsLimits)),
        "{err:?}"
    );
    assert_eq!(attributes(&[("lk.a", "vvvv")]), p.claim_grants().attributes);

    // replacing a key counts its new value only, and an empty value deletes the key
    assert_eq!(
        Ok(()),
        p.update_metadata(&update(&[("lk.a", "vvvvvv")]), true)
    );
    assert_eq!(
        Ok(()),
        p.update_metadata(&update(&[("lk.a", ""), ("lk.b", "vvvvvv")]), true)
    );
    assert_eq!(
        attributes(&[("lk.b", "vvvvvv")]),
        p.claim_grants().attributes
    );

    // customer attributes accumulate against their own limit the same way
    assert_eq!(Ok(()), p.update_metadata(&update(&[("a", "vv")]), true));
    let err = p.update_metadata(&update(&[("b", "vv")]), true);
    assert_eq!(
        Err(Error::from(signalling::Error::AttributesExceedsLimits)),
        err
    );
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_correct_joined_at() {
    let p = new_participant_for_test("test");
    let info = p.to_proto();
    assert_ne!(0, info.joined_at);
    assert!(time::now().unix_secs() - info.joined_at <= 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mute_setting() {
    {
        // can set mute when track is pending
        let p = new_participant_for_test("test");
        let ti = livekit::TrackInfo {
            sid: "testTrack".to_string(),
            ..Default::default()
        };
        p.pending_tracks_lock.write().pending_tracks.insert(
            "cid".to_string(),
            PendingTrackInfo {
                track_infos: vec![ti.clone()],
                ..Default::default()
            },
        );

        p.set_track_muted(
            &livekit::MuteTrackRequest {
                sid: ti.sid.clone(),
                muted: true,
            },
            false,
        );
        assert!(
            pending_track_infos(&p, "cid")[0].muted,
            "can set mute when track is pending"
        );
    }

    {
        // can publish a muted track
        let p = new_participant_for_test("test");
        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            r#type: livekit::TrackType::Audio as i32,
            muted: true,
            ..Default::default()
        });

        let (_, ti, _, _, _) =
            p.pending_tracks_lock
                .read()
                .get_pending_track("cid", livekit::TrackType::Audio, false);
        assert!(ti.is_some(), "can publish a muted track");
        assert!(ti.unwrap().muted, "can publish a muted track");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscriber_as_primary() {
    {
        // protocol 4 uses subs as primary
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                permissions: Some(livekit::ParticipantPermission {
                    can_subscribe: true,
                    can_publish: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        assert!(p.subscriber_as_primary(), "protocol 4 uses subs as primary");
    }

    {
        // protocol 2 uses pub as primary
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                protocol_version: types::ProtocolVersion(2),
                permissions: Some(livekit::ParticipantPermission {
                    can_subscribe: true,
                    can_publish: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        assert!(!p.subscriber_as_primary(), "protocol 2 uses pub as primary");
    }

    {
        // publisher only uses pub as primary
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                permissions: Some(livekit::ParticipantPermission {
                    can_subscribe: false,
                    can_publish: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        assert!(
            !p.subscriber_as_primary(),
            "publisher only uses pub as primary"
        );

        // ensure that it doesn't change after perms
        p.set_permission(Some(&livekit::ParticipantPermission {
            can_subscribe: true,
            can_publish: true,
            ..Default::default()
        }));
        assert!(
            !p.subscriber_as_primary(),
            "publisher only uses pub as primary"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_disable_codecs() {
    let participant = new_participant_for_test_with_opts(
        "123",
        Some(ParticipantOpts {
            publisher: false,
            client_conf: Some(livekit::ClientConfiguration {
                disabled_codecs: Some(livekit::DisabledCodecs {
                    codecs: vec![livekit::Codec {
                        mime: "video/h264".to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    );

    participant.set_migrate_state(types::MigrateState::Complete);

    let pc = new_pion_default_peer_connection();
    let transceiver = pc
        .add_transceiver_from_kind(
            RtpCodecType::Video,
            Some(RtpTransceiverInit {
                direction: RtpTransceiverDirection::Sendrecv,
            }),
        )
        .unwrap();
    let sdp = pc.create_offer(None).unwrap();
    let _ = pc.set_local_description(sdp.clone());
    let codecs = transceiver.receiver().unwrap().get_parameters().codecs;
    let mut found264 = false;
    for c in &codecs {
        if mime::is_mime_type_string_h264(&c.mime_type) {
            found264 = true;
        }
    }
    assert!(found264);
    let offer_id = 42u32;

    // negotiated codec should not contain h264
    let sink = Arc::new(FakeMessageSink::default());
    participant.swap_response_sink(Some(sink.clone()), types::SignallingCloseReason::Unknown);
    let answer: Arc<Mutex<Option<SessionDescription>>> = Arc::new(Mutex::new(None));
    let answer_received = Arc::new(AtomicBool::new(false));
    let answer_id_received = Arc::new(AtomicU32::new(0));
    {
        let answer = answer.clone();
        let answer_received = answer_received.clone();
        let answer_id_received = answer_id_received.clone();
        sink.write_message_calls(move |msg| {
            if let Some(livekit::signal_response::Message::Answer(sd)) = response_message(&msg) {
                let (sd, answer_id, _) = protosignalling::from_proto_session_description(sd);
                *answer.lock() = Some(sd);
                answer_received.store(true, Ordering::SeqCst);
                answer_id_received.store(answer_id, Ordering::SeqCst);
            }
            Ok(())
        });
    }
    let _ = participant.handle_offer(&livekit::SessionDescription {
        r#type: "offer".to_string(),
        sdp: sdp.sdp.clone(),
        id: offer_id,
        ..Default::default()
    });

    with_timeout_async(
        || {
            if answer_received.load(Ordering::SeqCst)
                && answer_id_received.load(Ordering::SeqCst) == offer_id
            {
                String::new()
            } else {
                "answer not received OR answer id mismatch".to_string()
            }
        },
        None,
    )
    .await;
    let answer = answer.lock().clone().unwrap();
    pc.set_remote_description(answer.clone())
        .unwrap_or_else(|err| panic!("{err}: {}\n{}", answer.sdp, sdp.sdp));

    let codecs = transceiver.receiver().unwrap().get_parameters().codecs;
    let mut found264 = false;
    for c in &codecs {
        if mime::is_mime_type_string_h264(&c.mime_type) {
            found264 = true;
        }
    }
    assert!(!found264);

    let _ = pc.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_disable_publish_codec() {
    let participant = new_participant_for_test_with_opts(
        "123",
        Some(ParticipantOpts {
            publisher: true,
            client_conf: Some(livekit::ClientConfiguration {
                disabled_codecs: Some(livekit::DisabledCodecs {
                    publish: vec![livekit::Codec {
                        mime: "video/h264".to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    );

    for codec in &participant.enabled_publish_codecs {
        assert!(!mime::is_mime_type_string_h264(&codec.mime));
    }

    let sink = Arc::new(FakeMessageSink::default());
    participant.swap_response_sink(Some(sink.clone()), types::SignallingCloseReason::Unknown);
    // what the stub sees of a published track: the MIME type of its first codec
    let publish_received: Arc<Mutex<Option<Vec<String>>>> = Arc::new(Mutex::new(None));
    let record_published = |publish_received: &Arc<Mutex<Option<Vec<String>>>>| {
        let publish_received = publish_received.clone();
        move |msg: Message| {
            if let Some(livekit::signal_response::Message::TrackPublished(published)) =
                response_message(&msg)
            {
                let codecs = published
                    .track
                    .as_ref()
                    .map(|t| t.codecs.iter().map(|c| c.mime_type.clone()).collect())
                    .unwrap_or_default();
                *publish_received.lock() = Some(codecs);
            }
            Ok(())
        }
    };
    sink.write_message_calls(record_published(&publish_received));

    // simulcast codec response should pick an alternative
    participant.add_track(&livekit::AddTrackRequest {
        cid: "cid1".to_string(),
        r#type: livekit::TrackType::Video as i32,
        simulcast_codecs: vec![livekit::SimulcastCodec {
            codec: "h264".to_string(),
            cid: "cid1".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    });

    eventually_async(|| publish_received.lock().is_some(), FIVE_SECONDS, TEN_MS).await;
    let codecs = publish_received.lock().take().unwrap();
    assert!(!codecs.is_empty());
    assert!(mime::is_mime_type_string_vp8(&codecs[0]));

    // publishing a supported codec should not change
    sink.write_message_calls(record_published(&publish_received));
    participant.add_track(&livekit::AddTrackRequest {
        cid: "cid2".to_string(),
        r#type: livekit::TrackType::Video as i32,
        simulcast_codecs: vec![livekit::SimulcastCodec {
            codec: "vp8".to_string(),
            cid: "cid2".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    });
    eventually_async(|| publish_received.lock().is_some(), FIVE_SECONDS, TEN_MS).await;
    let codecs = publish_received.lock().take().unwrap();
    assert!(!codecs.is_empty());
    assert!(mime::is_mime_type_string_vp8(&codecs[0]));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_add_track_ignores_server_owned_layer_fields() {
    let participant = new_participant_for_test_with_opts(
        "123",
        Some(ParticipantOpts {
            publisher: true,
            ..Default::default()
        }),
    );
    participant.swap_response_sink(
        Some(Arc::new(FakeMessageSink::default())),
        types::SignallingCloseReason::Unknown,
    );

    // client sets every server-owned layer field, on the primary and the backup codec
    let forged = || {
        vec![livekit::VideoLayer {
            quality: livekit::VideoQuality::High as i32,
            width: 1280,
            height: 720,
            spatial_layer: -2,
            rid: "x".to_string(),
            ssrc: 1234,
            repair_ssrc: 5678,
            ..Default::default()
        }]
    };
    let ti = participant.add_pending_track(&livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Video as i32,
        layers: forged(),
        simulcast_codecs: vec![
            livekit::SimulcastCodec {
                cid: "cid".to_string(),
                codec: "vp8".to_string(),
                ..Default::default()
            },
            livekit::SimulcastCodec {
                cid: "cid-backup".to_string(),
                codec: "h264".to_string(),
                layers: forged(),
                ..Default::default()
            },
        ],
        ..Default::default()
    });
    let ti = ti.expect("track info");
    assert!(!ti.codecs.is_empty());

    let require_cleared = |layer: &livekit::VideoLayer| {
        assert_eq!(livekit::VideoQuality::High as i32, layer.quality);
        assert_eq!(1280, layer.width);
        assert_eq!(0, layer.spatial_layer);
        assert!(layer.rid.is_empty());
        assert_eq!(0, layer.ssrc);
        assert_eq!(0, layer.repair_ssrc);
    };
    for layer in &ti.layers {
        require_cleared(layer);
    }
    for codec in &ti.codecs {
        assert!(!codec.layers.is_empty());
        for layer in &codec.layers {
            require_cleared(layer);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_add_track_video_layer_mode() {
    let participant = new_participant_for_test_with_opts(
        "123",
        Some(ParticipantOpts {
            publisher: true,
            ..Default::default()
        }),
    );
    participant.swap_response_sink(
        Some(Arc::new(FakeMessageSink::default())),
        types::SignallingCloseReason::Unknown,
    );

    let ti = participant.add_pending_track(&livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Video as i32,
        simulcast_codecs: vec![
            // client set mode differs from server determined mode, client mode is kept
            livekit::SimulcastCodec {
                cid: "cid".to_string(),
                codec: "vp8".to_string(),
                video_layer_mode: livekit::video_layer::Mode::MultipleSpatialLayersPerStream as i32,
                ..Default::default()
            },
            // client did not set mode, server determined mode is used
            livekit::SimulcastCodec {
                cid: "cid-backup".to_string(),
                codec: "h264".to_string(),
                ..Default::default()
            },
        ],
        ..Default::default()
    });
    let ti = ti.expect("track info");
    assert_eq!(2, ti.codecs.len());
    assert!(mime::is_mime_type_string_vp8(&ti.codecs[0].mime_type));
    assert_eq!(
        livekit::video_layer::Mode::MultipleSpatialLayersPerStream as i32,
        ti.codecs[0].video_layer_mode
    );
    assert!(mime::is_mime_type_string_h264(&ti.codecs[1].mime_type));
    assert_eq!(
        livekit::video_layer::Mode::OneSpatialLayerPerStream as i32,
        ti.codecs[1].video_layer_mode
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_add_track_rejects_invalid_quality() {
    let assert_rejected = |name: &str, req: &livekit::AddTrackRequest| {
        let p = new_participant_for_test("test");
        let sink = fake_sink(&p);
        p.add_track(req);

        assert_eq!(1, sink.write_message_call_count(), "{name}");
        let res = signal_response(sink.write_message_args_for_call(0));
        let Some(livekit::signal_response::Message::RequestResponse(request_response)) =
            res.message
        else {
            panic!("{name}: not a RequestResponse: {res:?}");
        };
        assert_eq!(
            livekit::request_response::Reason::InvalidRequest as i32,
            request_response.reason,
            "{name}"
        );
        assert_eq!(0, num_pending_tracks(&p), "{name}");
    };

    // a client can forge an out-of-range quality
    assert_rejected(
        "negative quality on request layers",
        &livekit::AddTrackRequest {
            cid: "cid".to_string(),
            r#type: livekit::TrackType::Video as i32,
            layers: vec![livekit::VideoLayer {
                quality: -1,
                ..Default::default()
            }],
            ..Default::default()
        },
    );

    assert_rejected(
        "negative quality on simulcast codec layers",
        &livekit::AddTrackRequest {
            cid: "cid".to_string(),
            r#type: livekit::TrackType::Video as i32,
            simulcast_codecs: vec![livekit::SimulcastCodec {
                cid: "cid".to_string(),
                codec: "vp8".to_string(),
                layers: vec![livekit::VideoLayer {
                    quality: -1,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        },
    );

    // a client can forge a video layer mode outside the enum range
    assert_rejected(
        "out-of-range video layer mode",
        &livekit::AddTrackRequest {
            cid: "cid".to_string(),
            r#type: livekit::TrackType::Video as i32,
            simulcast_codecs: vec![livekit::SimulcastCodec {
                cid: "cid".to_string(),
                codec: "vp8".to_string(),
                video_layer_mode: 99,
                ..Default::default()
            }],
            ..Default::default()
        },
    );

    // a repeated quality maps a fourth layer to OFF in GetQualityForDimension
    let layer = |quality: livekit::VideoQuality, width: u32, height: u32| livekit::VideoLayer {
        quality: quality as i32,
        width,
        height,
        ..Default::default()
    };
    let repeated_quality_layers = vec![
        layer(livekit::VideoQuality::Low, 320, 180),
        layer(livekit::VideoQuality::Low, 640, 360),
        layer(livekit::VideoQuality::Medium, 1280, 720),
        layer(livekit::VideoQuality::High, 1920, 1080),
    ];
    assert_rejected(
        "repeated quality on request layers",
        &livekit::AddTrackRequest {
            cid: "cid".to_string(),
            r#type: livekit::TrackType::Video as i32,
            layers: repeated_quality_layers.clone(),
            ..Default::default()
        },
    );

    assert_rejected(
        "repeated quality on simulcast codec layers",
        &livekit::AddTrackRequest {
            cid: "cid".to_string(),
            r#type: livekit::TrackType::Video as i32,
            simulcast_codecs: vec![livekit::SimulcastCodec {
                cid: "cid".to_string(),
                codec: "vp8".to_string(),
                layers: repeated_quality_layers.clone(),
                ..Default::default()
            }],
            ..Default::default()
        },
    );

    // qualities are unique per layer list, the same qualities on the request and a codec are expected
    {
        let name = "same qualities on request and simulcast codec layers";
        let p = new_participant_for_test("test");
        let sink = fake_sink(&p);
        let layers = vec![
            layer(livekit::VideoQuality::Low, 320, 180),
            layer(livekit::VideoQuality::Medium, 640, 360),
            layer(livekit::VideoQuality::High, 1280, 720),
        ];
        p.add_track(&livekit::AddTrackRequest {
            cid: "cid".to_string(),
            r#type: livekit::TrackType::Video as i32,
            layers: layers.clone(),
            simulcast_codecs: vec![livekit::SimulcastCodec {
                cid: "cid".to_string(),
                codec: "vp8".to_string(),
                layers,
                ..Default::default()
            }],
            ..Default::default()
        });

        for i in 0..sink.write_message_call_count() {
            let res = signal_response(sink.write_message_args_for_call(i));
            assert!(
                matches!(
                    res.message,
                    Some(livekit::signal_response::Message::TrackPublished(_))
                ),
                "{name}: not a TrackPublished: {res:?}"
            );
        }
        assert_eq!(1, num_pending_tracks(&p), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_prefer_media_codec_for_publisher() {
    struct TestCase {
        name: &'static str,
        media_kind: &'static str,
        track_base_cid: &'static str,
        preferred_codec: &'static str,
        add_track: livekit::AddTrackRequest,
        mime_type_string_checker: fn(&str) -> bool,
        mime_type_codec_string_checker: fn(&str) -> bool,
        transceiver_mime_type: mime::MimeType,
    }
    let test_cases = [
        TestCase {
            name: "video",
            media_kind: "video",
            track_base_cid: "preferH264Video",
            preferred_codec: "h264",
            add_track: livekit::AddTrackRequest {
                r#type: livekit::TrackType::Video as i32,
                name: "video".to_string(),
                width: 1280,
                height: 720,
                source: livekit::TrackSource::Camera as i32,
                ..Default::default()
            },
            mime_type_string_checker: mime::is_mime_type_string_h264,
            mime_type_codec_string_checker: mime::is_mime_type_codec_string_h264,
            transceiver_mime_type: mime::MimeType::Vp8,
        },
        TestCase {
            name: "audio",
            media_kind: "audio",
            track_base_cid: "preferPCMAAudio",
            preferred_codec: "pcma",
            add_track: livekit::AddTrackRequest {
                r#type: livekit::TrackType::Audio as i32,
                name: "audio".to_string(),
                source: livekit::TrackSource::Microphone as i32,
                ..Default::default()
            },
            mime_type_string_checker: mime::is_mime_type_string_pcma,
            mime_type_codec_string_checker: mime::is_mime_type_codec_string_pcma,
            transceiver_mime_type: mime::MimeType::Opus,
        },
    ];
    for tc in test_cases {
        let participant = new_participant_for_test_with_opts(
            "123",
            Some(ParticipantOpts {
                publisher: true,
                ..Default::default()
            }),
        );
        participant.set_migrate_state(types::MigrateState::Complete);

        let pc = Arc::new(new_pion_default_peer_connection());

        for i in 0..2 {
            // publish preferred track without client using setCodecPreferences()
            let track_cid = format!("{}-{}", tc.track_base_cid, i);
            let mut req = tc.add_track.clone();
            req.simulcast_codecs = vec![livekit::SimulcastCodec {
                codec: tc.preferred_codec.to_string(),
                cid: track_cid.clone(),
                ..Default::default()
            }];
            participant.add_track(&req);

            let track = StaticTrack::new(
                RtpCodecCapability {
                    mime_type: tc.transceiver_mime_type.as_str().to_string(),
                    ..Default::default()
                },
                &track_cid,
                &track_cid,
                "",
            );
            let transceiver = pc
                .add_transceiver_from_track(
                    track,
                    Some(RtpTransceiverInit {
                        direction: RtpTransceiverDirection::Sendrecv,
                    }),
                )
                .unwrap();
            let mut codecs = transceiver.receiver().unwrap().get_parameters().codecs;

            if i > 0 {
                // the negotiated codecs order could be updated by first negotiation,
                // reorder to make tested preferred codec not preferred
                while (tc.mime_type_string_checker)(&codecs[0].mime_type) {
                    codecs.rotate_left(1);
                }
            }
            // preferred codec should not be preferred in `offer`
            assert!(
                !(tc.mime_type_string_checker)(&codecs[0].mime_type),
                "{}: codecs {codecs:?}",
                tc.name
            );

            let sdp = pc.create_offer(None).unwrap();
            pc.set_local_description(sdp.clone()).unwrap();
            let offer_id = 23u32;

            let sink = Arc::new(FakeMessageSink::default());
            participant
                .swap_response_sink(Some(sink.clone()), types::SignallingCloseReason::Unknown);
            let answer: Arc<Mutex<Option<SessionDescription>>> = Arc::new(Mutex::new(None));
            let answer_received = Arc::new(AtomicBool::new(false));
            let answer_id_received = Arc::new(AtomicU32::new(0));
            {
                let answer = answer.clone();
                let answer_received = answer_received.clone();
                let answer_id_received = answer_id_received.clone();
                let pc = pc.clone();
                sink.write_message_calls(move |msg| {
                    if let Some(livekit::signal_response::Message::Answer(sd)) =
                        response_message(&msg)
                    {
                        let (sd, answer_id, _) =
                            protosignalling::from_proto_session_description(sd);
                        let _ = pc.set_remote_description(sd.clone());
                        *answer.lock() = Some(sd);
                        answer_received.store(true, Ordering::SeqCst);
                        answer_id_received.store(answer_id, Ordering::SeqCst);
                    }
                    Ok(())
                });
            }
            let _ = participant.handle_offer(&livekit::SessionDescription {
                r#type: "offer".to_string(),
                sdp: sdp.sdp.clone(),
                id: offer_id,
                ..Default::default()
            });

            eventually_async(
                || {
                    answer_received.load(Ordering::SeqCst)
                        && answer_id_received.load(Ordering::SeqCst) == offer_id
                },
                FIVE_SECONDS,
                TEN_MS,
            )
            .await;

            let mut have_preferred = false;
            let answer = answer.lock().clone().unwrap();
            let parsed = answer.unmarshal().unwrap();
            let mut media_section_index = 0;
            for m in &parsed.media_descriptions {
                if m.media_name.media == tc.media_kind {
                    if media_section_index == i {
                        let codecs = lksdp::codecs_from_media_description(m).unwrap();
                        if (tc.mime_type_codec_string_checker)(&codecs[0].name) {
                            have_preferred = true;
                            break;
                        }
                    }
                    media_section_index += 1;
                }
            }

            assert!(
                have_preferred,
                "{}: {} should be preferred for {} section {}, answer sdp: \n{}",
                tc.name, tc.preferred_codec, tc.media_kind, i, answer.sdp
            );
        }
        let _ = pc.close();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_one_shot_simulcast_offer_applies_rids() {
    let participant = new_participant_for_test_with_opts(
        "whip",
        Some(ParticipantOpts {
            publisher: true,
            one_shot: true,
            ..Default::default()
        }),
    );
    participant.set_migrate_state(types::MigrateState::Complete);

    let pc = new_pion_default_peer_connection();

    let codec = RtpCodecCapability {
        mime_type: mime::MimeType::Vp8.as_str().to_string(),
        ..Default::default()
    };
    // `medium` (rid "h") with `low` (rid "q") added as an encoding of its sender: a sender of
    // one stream, whose offer is written as pion writes a simulcast one (see the header)
    let medium = StaticTrack::new(codec, "video", "stream", "h");
    pc.add_track(medium).unwrap();

    let offer = pc.create_offer(None).unwrap();
    pc.set_local_description(offer.clone()).unwrap();
    let offer = as_simulcast_offer(&offer, &["h", "q"]);
    assert!(offer.sdp.contains("a=simulcast:send h;q"), "{}", offer.sdp);

    assert_eq!(
        Ok(()),
        participant.handle_offer(&livekit::SessionDescription {
            r#type: "offer".to_string(),
            sdp: offer.sdp.clone(),
            ..Default::default()
        })
    );

    let pti = participant
        .pending_tracks_lock
        .read()
        .pending_tracks
        .get("video")
        .cloned();
    assert!(pti.is_some());
    let pti = pti.unwrap();

    let layers = &pti.track_infos[0].codecs[0].layers;
    assert_eq!(2, layers.len());
    assert_eq!(livekit::VideoQuality::Low as i32, layers[0].quality);
    assert_eq!("q", layers[0].rid);
    assert_eq!(0, layers[0].spatial_layer);
    assert_eq!(livekit::VideoQuality::Medium as i32, layers[1].quality);
    assert_eq!("h", layers[1].rid);
    assert_eq!(1, layers[1].spatial_layer);

    let _ = pc.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_one_shot_single_layer_offer_unchanged() {
    let participant = new_participant_for_test_with_opts(
        "whip",
        Some(ParticipantOpts {
            publisher: true,
            one_shot: true,
            ..Default::default()
        }),
    );
    participant.set_migrate_state(types::MigrateState::Complete);

    let pc = new_pion_default_peer_connection();

    let track = StaticTrack::new(
        RtpCodecCapability {
            mime_type: mime::MimeType::Vp8.as_str().to_string(),
            ..Default::default()
        },
        "video",
        "stream",
        "",
    );
    pc.add_transceiver_from_track(
        track,
        Some(RtpTransceiverInit {
            direction: RtpTransceiverDirection::Sendonly,
        }),
    )
    .unwrap();

    let offer = pc.create_offer(None).unwrap();
    pc.set_local_description(offer.clone()).unwrap();
    assert!(!offer.sdp.contains("a=simulcast"));
    assert!(!offer.sdp.contains("a=rid"));

    assert_eq!(
        Ok(()),
        participant.handle_offer(&livekit::SessionDescription {
            r#type: "offer".to_string(),
            sdp: offer.sdp.clone(),
            ..Default::default()
        })
    );

    let pti = participant
        .pending_tracks_lock
        .read()
        .pending_tracks
        .get("video")
        .cloned();
    assert!(pti.is_some());
    let pti = pti.unwrap();

    let layers = &pti.track_infos[0].codecs[0].layers;
    assert_eq!(1, layers.len());
    assert_eq!("", layers[0].rid);
    assert_eq!(0, layers[0].spatial_layer);

    let _ = pc.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_prefer_audio_codec_for_red() {
    let participant = new_participant_for_test_with_opts(
        "123",
        Some(ParticipantOpts {
            publisher: true,
            ..Default::default()
        }),
    );
    participant.set_migrate_state(types::MigrateState::Complete);

    let mut me = MediaEngine::default();
    let nack = webrtc::RtcpFeedback {
        r#type: webrtc::TYPE_RTCP_FB_NACK.to_string(),
        parameter: String::new(),
    };
    let mut opus_codec_parameters: RtpCodecParameters = OPUS_CODEC_PARAMETERS.clone();
    opus_codec_parameters.rtp_codec_capability.rtcp_feedback = vec![nack.clone()];
    webrtc::peerconnection::register_codec(&mut me, &opus_codec_parameters, RtpCodecType::Audio)
        .unwrap();
    let mut red_codec_parameters: RtpCodecParameters = RED_CODEC_PARAMETERS.clone();
    red_codec_parameters.rtp_codec_capability.rtcp_feedback = vec![nack];
    webrtc::peerconnection::register_codec(&mut me, &red_codec_parameters, RtpCodecType::Audio)
        .unwrap();

    let pc = Arc::new(new_peer_connection_with(me));

    for (idx, disable_red) in [false, true, false, true].into_iter().enumerate() {
        let name = format!("disableRed={disable_red}");
        let track_cid = format!("audiotrack{idx}");
        let mut req = livekit::AddTrackRequest {
            r#type: livekit::TrackType::Audio as i32,
            cid: track_cid.clone(),
            ..Default::default()
        };
        if idx < 2 {
            req.disable_red = disable_red;
        } else {
            let codec = if disable_red { "opus" } else { "red" };
            req.simulcast_codecs = vec![livekit::SimulcastCodec {
                codec: codec.to_string(),
                cid: track_cid.clone(),
                ..Default::default()
            }];
        }
        participant.add_track(&req);

        let track = StaticTrack::new(
            RtpCodecCapability {
                mime_type: "audio/opus".to_string(),
                ..Default::default()
            },
            &track_cid,
            &track_cid,
            "",
        );

        let transceiver = pc
            .add_transceiver_from_track(
                track,
                Some(RtpTransceiverInit {
                    direction: RtpTransceiverDirection::Sendrecv,
                }),
            )
            .unwrap();
        // `transceiver.Sender().GetParameters().Codecs`: the receiver's (see the header)
        let mut codecs = transceiver.receiver().unwrap().get_parameters().codecs;
        for i in 0..codecs.len() {
            if codecs[i].mime_type == "audio/opus" {
                if i != 0 {
                    codecs.swap(0, i);
                }
                break;
            }
        }
        transceiver.set_codec_preferences(codecs.clone()).unwrap();
        let sdp = pc.create_offer(None).unwrap();
        let _ = pc.set_local_description(sdp.clone());
        // opus should be preferred
        assert_eq!(codecs[0].mime_type, "audio/opus", "{name}: {}", sdp.sdp);
        let offer_id = 0xffffffu32;

        let sink = Arc::new(FakeMessageSink::default());
        participant.swap_response_sink(Some(sink.clone()), types::SignallingCloseReason::Unknown);
        let answer: Arc<Mutex<Option<SessionDescription>>> = Arc::new(Mutex::new(None));
        let answer_received = Arc::new(AtomicBool::new(false));
        let answer_id_received = Arc::new(AtomicU32::new(0));
        {
            let answer = answer.clone();
            let answer_received = answer_received.clone();
            let answer_id_received = answer_id_received.clone();
            let pc = pc.clone();
            sink.write_message_calls(move |msg| {
                if let Some(livekit::signal_response::Message::Answer(sd)) = response_message(&msg)
                {
                    let (sd, answer_id, _) = protosignalling::from_proto_session_description(sd);
                    let _ = pc.set_remote_description(sd.clone());
                    *answer.lock() = Some(sd);
                    answer_received.store(true, Ordering::SeqCst);
                    answer_id_received.store(answer_id, Ordering::SeqCst);
                }
                Ok(())
            });
        }
        let _ = participant.handle_offer(&livekit::SessionDescription {
            r#type: "offer".to_string(),
            sdp: sdp.sdp.clone(),
            id: offer_id,
            ..Default::default()
        });
        eventually_async(
            || {
                answer_received.load(Ordering::SeqCst)
                    && answer_id_received.load(Ordering::SeqCst) == offer_id
            },
            FIVE_SECONDS,
            TEN_MS,
        )
        .await;

        let mut red_preferred = false;
        let answer = answer.lock().clone().unwrap();
        let parsed = answer.unmarshal().unwrap();
        let mut audio_section_index = 0;
        for m in &parsed.media_descriptions {
            if m.media_name.media == "audio" {
                if audio_section_index == idx {
                    let codecs = lksdp::codecs_from_media_description(m).unwrap();
                    // nack is always enabled. if red is preferred, server will not generate nack request
                    let mut nack_enabled = false;
                    for c in &codecs {
                        if c.name == "opus" {
                            for fb in &c.rtcp_feedback {
                                if fb.contains("nack") {
                                    nack_enabled = true;
                                    break;
                                }
                            }
                        }
                    }
                    assert!(nack_enabled, "{name}: nack should be enabled for opus");

                    if mime::is_mime_type_codec_string_red(&codecs[0].name) {
                        red_preferred = true;
                        break;
                    }
                }
                audio_section_index += 1;
            }
        }
        assert_eq!(
            !disable_red, red_preferred,
            "{name}: offer : \n{}\nanswer sdp: \n{}",
            sdp.sdp, answer.sdp
        );
    }
    let _ = pc.close();
}

#[derive(Default)]
pub(in crate::rtc) struct ParticipantOpts {
    pub(in crate::rtc) permissions: Option<livekit::ParticipantPermission>,
    pub(in crate::rtc) protocol_version: types::ProtocolVersion,
    pub(in crate::rtc) publisher: bool,
    pub(in crate::rtc) client_conf: Option<livekit::ClientConfiguration>,
    pub(in crate::rtc) client_info: Option<livekit::ClientInfo>,
    pub(in crate::rtc) migration: bool,
    pub(in crate::rtc) one_shot: bool,
    // `p.params.EnableDataTracks = true` of participant_data_track_test.go, which sets it
    // after the participant is made: the params cannot change then here
    pub(in crate::rtc) enable_data_tracks: bool,
    // `p.params.LimitConfig.X = ...` of the tests of 042900449, which set it after the
    // participant is made: as `enable_data_tracks`
    pub(in crate::rtc) limit_config: config::LimitConfig,
    // `p.params.ReceiveFilter = ...` of the tests of livekit/livekit#5285: as
    // `enable_data_tracks`
    pub(in crate::rtc) receive_filter: Option<Arc<dyn types::ReceiveFilter>>,
    // `p.params.TURNSEnabled = true` and `tm.params.AllowTCPFallback = true` of the tests of
    // livekit/livekit#5268 and #5270: as `enable_data_tracks`
    pub(in crate::rtc) turns_enabled: bool,
    pub(in crate::rtc) allow_tcp_fallback: bool,
    // `p.params.Config.TCPMuxListener = &net.TCPListener{}` of the same tests: a node with a TCP
    // listener, where `None` is a node without one
    pub(in crate::rtc) node: Option<Node>,
}

pub(in crate::rtc) fn new_participant_for_test_with_opts(
    identity: &str,
    opts: Option<ParticipantOpts>,
) -> Arc<ParticipantImpl> {
    let mut opts = opts.unwrap_or_default();
    if opts.protocol_version.0 == 0 {
        opts.protocol_version = types::ProtocolVersion(6);
    }
    let mut conf = config::Config::new("", true).unwrap();
    // disable mux, it doesn't play too well with unit test
    conf.rtc.rtc_config.tcp_port = 0;
    let mut rtc_conf = WebRtcConfig::new(&conf).unwrap();
    let ff = buffer::FactoryOfBufferFactory::new(500, 200);
    rtc_conf.set_buffer_factory(ff.create_buffer_factory());
    let mut grants = auth::ClaimGrants {
        video: Some(auth::VideoGrant::default()),
        ..Default::default()
    };
    if let Some(permissions) = &opts.permissions {
        let video = grants.video.as_mut().unwrap();
        video.set_can_publish(permissions.can_publish);
        video.set_can_publish_data(permissions.can_publish_data);
        video.set_can_subscribe(permissions.can_subscribe);
    }

    let mut enabled_codecs = Vec::with_capacity(conf.room.enabled_codecs.len());
    for c in &conf.room.enabled_codecs {
        enabled_codecs.push(livekit::Codec {
            mime: c.mime.clone(),
            fmtp_line: c.fmtp_line.clone(),
        });
    }
    let identity = livekit::ParticipantIdentity::from(identity);
    let sid = livekit::ParticipantId::from(guid::new(putils::PARTICIPANT_PREFIX).as_str());
    let p = ParticipantImpl::new(ParticipantParams {
        sid: sid.clone(),
        identity: identity.clone(),
        config: Arc::new(rtc_conf),
        sink: Some(Arc::new(FakeMessageSink::default())),
        protocol_version: opts.protocol_version,
        session_start_time: time::now(),
        pli_throttle_config: conf.rtc.pli_throttle,
        grants: Some(Arc::new(grants)),
        publish_enabled_codecs: enabled_codecs.clone(),
        subscribe_enabled_codecs: enabled_codecs,
        client_conf: opts.client_conf,
        client_info: ClientInfo {
            client_info: opts.client_info.map(Arc::new),
        },
        logger: logger_with_participant(&logger::get_logger(), &identity, &sid, false),
        // `Reporter: roomobs.NewNoopParticipantSessionReporter()`: not there (see the header
        // of participant.rs)
        telemetry_listener: Some(Arc::new(FakeParticipantTelemetryListener::default())),
        version_generator: putils::new_default_timed_version_generator(),
        participant_listener: Some(Arc::new(FakeLocalParticipantListener::default())),
        participant_helper: Some(Arc::new(FakeLocalParticipantHelper::default())),
        migration: opts.migration,
        use_one_shot_signalling_mode: opts.one_shot,
        node: opts.node.unwrap_or_else(new_node),
        // Go's zero values for the rest
        name: Default::default(),
        audio_config: Default::default(),
        video_config: Default::default(),
        limit_config: opts.limit_config,
        trailer: Vec::new(),
        congestion_control_config: Default::default(),
        sim_tracks: HashMap::new(),
        token_expires_at: Time::ZERO,
        initial_version: 0,
        region: String::new(),
        reconnect: false,
        adaptive_stream: false,
        allow_tcp_fallback: opts.allow_tcp_fallback,
        tcp_fallback_rtt_threshold: 0,
        allow_udp_unstable_fallback: false,
        turns_enabled: opts.turns_enabled,
        disable_supervisor: false,
        reconnect_on_publication_error: false,
        reconnect_on_subscription_error: false,
        reconnect_on_data_channel_error: false,
        disable_dynacast: false,
        disable_data_track_dynacast: false,
        subscriber_allow_pause: false,
        subscription_limit_audio: 0,
        subscription_limit_video: 0,
        subscribe_pacer: None,
        playout_delay: None,
        sync_streams: false,
        forward_stats: None,
        disable_sender_report_pass_through: false,
        enable_metrics: false,
        data_channel_max_buffered_amount: 0,
        datachannel_slow_threshold: 0,
        datachannel_lossy_target_latency: Duration::ZERO,
        datachannel_data_track_target_latency: Duration::ZERO,
        fire_on_track_by_sdp: false,
        disable_codec_regression: false,
        last_pub_reliable_seq: 0,
        country: String::new(),
        prefer_video_size_from_media: false,
        use_single_peer_connection: false,
        enable_data_tracks: opts.enable_data_tracks,
        enable_rtp_stream_restart_detection: false,
        force_backup_codec_policy_simulcast: false,
        disable_transceiver_reuse_for_e2ee: false,
        enable_participant_data_blob: false,
        enable_start_at_desired_quality: false,
        migration_wait_duration: Duration::ZERO,
        exclude_ipv6_local_candidates: false,
        enable_warp: false,
        media_batch_io_enabled: false,
        api_key: String::new(),
        candidate_protocol: livekit::CandidateProtocol::Udp,
        enable_dtls_pqc: false,
        disable_nomination_follower: false,
        receive_filter: opts.receive_filter,
    })
    .unwrap();
    p.is_publisher.store(opts.publisher);
    p.update_state(livekit::participant_info::State::Active);

    p
}

pub(in crate::rtc) fn new_participant_for_test(identity: &str) -> Arc<ParticipantImpl> {
    new_participant_for_test_with_opts(identity, None)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unsequenced_reliable_data_buffered_while_joining() {
    // unsequenced reliable data, i. e. room service SendData, arriving before the
    // reliable data channel is writable should be held and replayed, not dropped
    {
        // buffers and replays
        let p = new_participant_for_test("test");
        assert!(
            !p.reliable_data_info
                .joining_message_lock
                .lock()
                .can_write_reliable
        );

        let empty = livekit::ParticipantId::default();
        assert_eq!(
            Ok(()),
            p.send_data_message(livekit::data_packet::Kind::Reliable, b"one", &empty, 0)
        );
        assert_eq!(
            Ok(()),
            p.send_data_message(livekit::data_packet::Kind::Reliable, b"two", &empty, 0)
        );

        {
            let joining = p.reliable_data_info.joining_message_lock.lock();
            assert_eq!(
                vec![b"one".to_vec(), b"two".to_vec()],
                joining.unsequenced_messages
            );
            assert_eq!(6, joining.unsequenced_bytes);
        }

        p.replay_joining_reliable_messages();

        let joining = p.reliable_data_info.joining_message_lock.lock();
        assert!(joining.can_write_reliable, "buffers and replays");
        assert!(
            joining.unsequenced_messages.is_empty(),
            "buffers and replays"
        );
        assert_eq!(0, joining.unsequenced_bytes, "buffers and replays");
    }

    {
        // does not buffer once writable
        let p = new_participant_for_test("test");
        p.replay_joining_reliable_messages();

        // no data channel in test, so the write through fails rather than getting buffered
        assert!(
            p.send_data_message(
                livekit::data_packet::Kind::Reliable,
                b"one",
                &livekit::ParticipantId::default(),
                0
            )
            .is_err(),
            "does not buffer once writable"
        );
        assert!(
            p.reliable_data_info
                .joining_message_lock
                .lock()
                .unsequenced_messages
                .is_empty(),
            "does not buffer once writable"
        );
    }

    {
        // bounded buffer
        let p = new_participant_for_test("test");

        let data = vec![0u8; C_MAX_JOINING_UNSEQUENCED_RELIABLE_BYTES];
        let empty = livekit::ParticipantId::default();
        assert_eq!(
            Ok(()),
            p.send_data_message(livekit::data_packet::Kind::Reliable, &data, &empty, 0)
        );
        assert!(
            p.send_data_message(livekit::data_packet::Kind::Reliable, b"overflow", &empty, 0)
                .is_err(),
            "bounded buffer"
        );

        let joining = p.reliable_data_info.joining_message_lock.lock();
        assert_eq!(1, joining.unsequenced_messages.len(), "bounded buffer");
        assert_eq!(1, joining.unsequenced_dropped, "bounded buffer");
    }

    {
        // lossy is not buffered
        let p = new_participant_for_test("test");

        assert!(
            p.send_data_message(
                livekit::data_packet::Kind::Lossy,
                b"one",
                &livekit::ParticipantId::default(),
                0
            )
            .is_err(),
            "lossy is not buffered"
        );
        assert!(
            p.reliable_data_info
                .joining_message_lock
                .lock()
                .unsequenced_messages
                .is_empty(),
            "lossy is not buffered"
        );
    }

    {
        // unlabeled data is not buffered once writable
        let p = new_participant_for_test("test");
        p.replay_joining_reliable_messages();

        // No data channel in this test: delivery is attempted and fails.
        assert!(
            p.send_data_message_unlabeled(b"one", false, &"alice".into())
                .is_err(),
            "unlabeled data is not buffered once writable"
        );
        assert!(
            p.reliable_data_info
                .joining_message_lock
                .lock()
                .unsequenced_messages
                .is_empty(),
            "unlabeled data is not buffered once writable"
        );
        let _ = p.close(false, types::ParticipantCloseReason::None, false);
    }
}

struct DenySequence(u32);

impl types::ReceiveFilter for DenySequence {
    fn can_receive_data_packet(&self, _: &auth::ClaimGrants, dp: &livekit::DataPacket) -> bool {
        dp.sequence != self.0
    }
}

struct RequireMetricsGrant;

impl types::ReceiveFilter for RequireMetricsGrant {
    fn can_receive_data_packet(&self, grants: &auth::ClaimGrants, _: &livekit::DataPacket) -> bool {
        grants
            .video
            .as_ref()
            .is_some_and(|video| video.get_can_subscribe_metrics())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_receive_filter_sees_permission_updates() {
    let p = new_participant_for_test_with_opts(
        "receiver",
        Some(ParticipantOpts {
            receive_filter: Some(Arc::new(RequireMetricsGrant)),
            ..Default::default()
        }),
    );
    let mut granted = video_grant(&p.claim_grants()).to_permission();
    granted.can_subscribe_metrics = true;
    let mut revoked = video_grant(&p.claim_grants()).to_permission();
    revoked.can_subscribe_metrics = false;

    assert!(p.set_permission(Some(&granted)));
    assert!(p.can_receive_data_packet(&livekit::DataPacket::default()));
    assert!(p.set_permission(Some(&revoked)));
    assert!(!p.can_receive_data_packet(&livekit::DataPacket::default()));
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_joining_replay_skips_packets_the_receive_filter_denies() {
    let sender = livekit::ParticipantId::from("PA_sender");
    let mut cached = Vec::new();
    for seq in 1..=2u32 {
        let data = livekit::DataPacket {
            sequence: seq,
            ..Default::default()
        }
        .encode_to_vec();
        cached.push(Arc::new(types::DataMessageCache {
            sender_id: sender.clone(),
            seq,
            data: data.into(),
            ..Default::default()
        }));
    }
    let p = new_participant_for_test_with_opts(
        "joiner",
        Some(ParticipantOpts {
            receive_filter: Some(Arc::new(DenySequence(2))),
            ..Default::default()
        }),
    );
    fakes::downcast::<FakeLocalParticipantHelper>(p.params.participant_helper.clone().unwrap())
        .get_cached_reliable_data_message_returns(cached);

    p.replay_joining_reliable_messages();

    assert_eq!(
        Some(&1),
        p.reliable_data_info
            .joining_message_lock
            .lock()
            .last_written_seqs
            .get(&sender)
    );
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_migrating_in_participant_waits_for_reconnect_response() {
    // a migrating in participant resumes on a ReconnectResponse, the client takes it only
    // as the first message on the resumed signal connection, so everything else waits
    let new_migrating_participant = || {
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                migration: true,
                protocol_version: types::ProtocolVersion(17),
                client_info: Some(livekit::ClientInfo {
                    sdk: livekit::client_info::Sdk::Js as i32,
                    version: "2.15.2".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        let sink = fake_sink(&p);
        (p, sink)
    };

    {
        // not ready until the response is sent
        let name = "not ready until the response is sent";
        let (p, sink) = new_migrating_participant();
        assert!(!p.is_ready(), "{name}");

        assert_eq!(
            Ok(()),
            p.handle_reconnect_and_send_response(
                &livekit::ReconnectResponse {
                    last_message_seq: 21,
                    ..Default::default()
                },
                &[],
                0,
            )
        );
        assert!(p.is_ready(), "{name}");

        assert_eq!(1, sink.write_message_call_count(), "{name}");
        let res = signal_response(sink.write_message_args_for_call(0));
        let Some(livekit::signal_response::Message::Reconnect(reconnect)) = res.message else {
            panic!("{name}: not a ReconnectResponse: {res:?}");
        };
        assert_eq!(21, reconnect.last_message_seq, "{name}");
    }

    {
        // the response goes out first
        let name = "the response goes out first";
        let (p, sink) = new_migrating_participant();

        // a room update while waiting is dropped, it is re-sent after the migration
        assert_eq!(
            Ok(()),
            p.send_room_update(&livekit::Room {
                name: "test".to_string(),
                ..Default::default()
            })
        );
        // participant updates while waiting are queued
        assert_eq!(
            Ok(()),
            p.send_participant_update(&[livekit::ParticipantInfo {
                sid: "PA_other".to_string(),
                identity: "other".to_string(),
                version: 1,
                ..Default::default()
            }])
        );
        assert_eq!(0, sink.write_message_call_count(), "{name}");

        assert_eq!(
            Ok(()),
            p.handle_reconnect_and_send_response(&livekit::ReconnectResponse::default(), &[], 0,)
        );

        assert_eq!(2, sink.write_message_call_count(), "{name}");
        let first = signal_response(sink.write_message_args_for_call(0));
        assert!(
            matches!(
                first.message,
                Some(livekit::signal_response::Message::Reconnect(_))
            ),
            "{name}"
        );
        let second = signal_response(sink.write_message_args_for_call(1));
        let Some(livekit::signal_response::Message::Update(update)) = second.message else {
            panic!("{name}: not an update: {second:?}");
        };
        assert_eq!(1, update.participants.len(), "{name}");
        assert_eq!("PA_other", update.participants[0].sid, "{name}");
    }

    {
        // a client that cannot handle the response is ready right away
        let name = "a client that cannot handle the response is ready right away";
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                migration: true,
                protocol_version: types::ProtocolVersion(17),
                client_info: Some(livekit::ClientInfo {
                    sdk: livekit::client_info::Sdk::Js as i32,
                    version: "1.6.2".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        let sink = fake_sink(&p);

        assert_eq!(
            Ok(()),
            p.handle_reconnect_and_send_response(&livekit::ReconnectResponse::default(), &[], 0,)
        );
        assert!(p.is_ready(), "{name}");
        assert_eq!(0, sink.write_message_call_count(), "{name}");

        assert_eq!(
            Ok(()),
            p.send_room_update(&livekit::Room {
                name: "test".to_string(),
                ..Default::default()
            })
        );
        assert_eq!(1, sink.write_message_call_count(), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resumed_participant_waits_for_reconnect_response() {
    // a resumed connection has to open with the ReconnectResponse too, and the
    // participant is ready throughout, so the signaller holds messages back
    let new_resumed_participant = |version: &str| {
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                protocol_version: types::ProtocolVersion(17),
                client_info: Some(livekit::ClientInfo {
                    sdk: livekit::client_info::Sdk::Js as i32,
                    version: version.to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        assert!(p.is_ready());

        let sink = Arc::new(FakeMessageSink::default());
        p.swap_response_sink(Some(sink.clone()), types::SignallingCloseReason::Resume);
        (p, sink)
    };

    {
        // the response goes out first
        let name = "the response goes out first";
        let (p, sink) = new_resumed_participant("2.15.2");

        // a room update in this window is dropped, the resume path re-sends room state
        assert_eq!(
            Ok(()),
            p.send_room_update(&livekit::Room {
                name: "test".to_string(),
                ..Default::default()
            })
        );
        // participant updates are queued
        assert_eq!(
            Ok(()),
            p.send_participant_update(&[livekit::ParticipantInfo {
                sid: "PA_other".to_string(),
                identity: "other".to_string(),
                version: 1,
                ..Default::default()
            }])
        );
        assert_eq!(0, sink.write_message_call_count(), "{name}");

        assert_eq!(
            Ok(()),
            p.handle_reconnect_and_send_response(
                &livekit::ReconnectResponse {
                    last_message_seq: 7,
                    ..Default::default()
                },
                &[],
                0,
            )
        );

        assert_eq!(2, sink.write_message_call_count(), "{name}");
        let first = signal_response(sink.write_message_args_for_call(0));
        let Some(livekit::signal_response::Message::Reconnect(reconnect)) = first.message else {
            panic!("{name}: not a ReconnectResponse: {first:?}");
        };
        assert_eq!(7, reconnect.last_message_seq, "{name}");
        let second = signal_response(sink.write_message_args_for_call(1));
        let Some(livekit::signal_response::Message::Update(update)) = second.message else {
            panic!("{name}: not an update: {second:?}");
        };
        assert_eq!("PA_other", update.participants[0].sid, "{name}");
    }

    {
        // a connection that opens without a response still delivers the queue
        let name = "a connection that opens without a response still delivers the queue";
        let (p, sink) = new_resumed_participant("2.15.2");

        assert_eq!(
            Ok(()),
            p.send_participant_update(&[livekit::ParticipantInfo {
                sid: "PA_other".to_string(),
                identity: "other".to_string(),
                version: 1,
                ..Default::default()
            }])
        );
        assert_eq!(0, sink.write_message_call_count(), "{name}");

        // no ReconnectResponse written, this is what the handshake window does on expiry
        p.signaller.open_handshake();

        assert_eq!(1, sink.write_message_call_count(), "{name}");
        let res = signal_response(sink.write_message_args_for_call(0));
        let Some(livekit::signal_response::Message::Update(update)) = res.message else {
            panic!("{name}: not an update: {res:?}");
        };
        assert_eq!("PA_other", update.participants[0].sid, "{name}");
    }

    {
        // a client that cannot handle the response is not held back
        let name = "a client that cannot handle the response is not held back";
        let (p, sink) = new_resumed_participant("1.6.2");

        assert_eq!(
            Ok(()),
            p.handle_reconnect_and_send_response(&livekit::ReconnectResponse::default(), &[], 0,)
        );
        assert_eq!(0, sink.write_message_call_count(), "{name}");

        assert_eq!(
            Ok(()),
            p.send_room_update(&livekit::Room {
                name: "test".to_string(),
                ..Default::default()
            })
        );
        assert_eq!(1, sink.write_message_call_count(), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_leave_join_session() {
    let p = new_participant_for_test("leave-join-session");
    // `p.params.LoggerResolver = zaputil.NoOpDeferrer{}` and the reporter's resolver: not
    // there (see the header)
    let tl = fakes::downcast::<FakeParticipantTelemetryListener>(p.get_telemetry_listener());

    let track = Arc::new(FakeLocalMediaTrack::default());
    track.id_returns("TR_test".into());
    track.published_returns(true);
    p.up_track_manager.add_published_track(track);

    // leaving reports the track unpublished, then runs the leave under the left session's
    // guard, and the next session gets a fresh one
    let prev_guard = p.telemetry_guard().unwrap();
    let left = Arc::new(AtomicBool::new(false));
    {
        let left = left.clone();
        let p2 = p.clone();
        let prev_guard = prev_guard.clone();
        let tl = tl.clone();
        p.leave_session(Some(Box::new(move || {
            left.store(true, Ordering::SeqCst);
            assert!(Arc::ptr_eq(&prev_guard, &p2.telemetry_guard().unwrap()));
            assert_eq!(1, tl.on_track_unpublished_call_count());
        })));
    }
    assert!(left.load(Ordering::SeqCst));
    assert!(!Arc::ptr_eq(&prev_guard, &p.telemetry_guard().unwrap()));
    assert_eq!(1, tl.on_track_unpublished_call_count());
    let (_, _, _, was_published, should_send) = tl.on_track_unpublished_args_for_call(0);
    assert!(was_published);
    assert!(should_send);

    // joining runs the join first, then reports the track published again
    let joined = Arc::new(AtomicBool::new(false));
    {
        let joined = joined.clone();
        let tl = tl.clone();
        p.join_session(Some(Box::new(move || {
            joined.store(true, Ordering::SeqCst);
            assert_eq!(0, tl.on_track_published_call_count());
        })));
    }
    assert!(joined.load(Ordering::SeqCst));
    assert_eq!(1, tl.on_track_published_call_count());
    let (_, _, _, should_send) = tl.on_track_published_args_for_call(0);
    assert!(should_send);
    // each re-report pairs with a publish request that sends no event
    assert_eq!(1, tl.on_track_publish_requested_call_count());
    let (_, _, _, should_send) = tl.on_track_publish_requested_args_for_call(0);
    assert!(!should_send);

    // nil callbacks are fine
    p.leave_session(None);
    p.join_session(None);
    assert_eq!(2, tl.on_track_unpublished_call_count());
    assert_eq!(2, tl.on_track_published_call_count());
    assert_eq!(2, tl.on_track_publish_requested_call_count());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_release_pending_track_on_unknown_codec() {
    let p = new_participant_for_test_with_opts(
        "test",
        Some(ParticipantOpts {
            protocol_version: types::ProtocolVersion(7),
            ..Default::default()
        }),
    );
    let sink = fake_sink(&p);

    let camera = p.add_pending_track(&livekit::AddTrackRequest {
        cid: "camera".to_string(),
        name: "camera".to_string(),
        r#type: livekit::TrackType::Video as i32,
        ..Default::default()
    });
    let camera = camera.expect("camera");
    p.pending_tracks_lock
        .write()
        .pending_tracks
        .get_mut("camera")
        .unwrap()
        .track_infos[0]
        .codecs = vec![
        livekit::SimulcastCodecInfo {
            mime_type: mime::MimeType::H264.to_string(),
            cid: "camera".to_string(),
            ..Default::default()
        },
        livekit::SimulcastCodecInfo {
            mime_type: mime::MimeType::Vp8.to_string(),
            cid: "camera-backup".to_string(),
            ..Default::default()
        },
    ];

    // the webrtc track id differs from the signal cid, the camera is the only pending video track to match by type
    let (_, ti, _, _, _) = p.pending_tracks_lock.write().get_pending_track(
        "webrtc-camera",
        livekit::TrackType::Video,
        true,
    );
    let ti = ti.expect("track info");
    assert_eq!(camera.sid, ti.sid);

    let screen = p.add_pending_track(&livekit::AddTrackRequest {
        cid: "screen".to_string(),
        name: "screen".to_string(),
        r#type: livekit::TrackType::Video as i32,
        ..Default::default()
    });
    assert!(screen.is_some());

    {
        let mut pt = p.pending_tracks_lock.write();
        // a codec the track lists keeps it pending
        assert!(!p.release_pending_track_on_unknown_codec_locked(
            &mut pt,
            "camera",
            &ti,
            "webrtc-camera",
            &mime::MimeType::Vp8.to_string(),
        ));
        assert!(pt.pending_tracks.contains_key("camera"));

        // a codec the track does not list releases it, counts a failed publish and tells the client
        //
        // The metrics are shared by every test of the crate: compared with "at least", as in
        // test_close_records_unfinished_publishes_and_session_start.
        let failures = publish_failures("VIDEO");
        let failure_samples = publish_failure_samples("VIDEO");
        let written = sink.write_message_call_count();
        assert!(p.release_pending_track_on_unknown_codec_locked(
            &mut pt,
            "camera",
            &ti,
            "webrtc-camera",
            &mime::MimeType::H265.to_string(),
        ));
        assert!(publish_failures("VIDEO") > failures);
        assert!(publish_failure_samples("VIDEO") > failure_samples);
        assert!(!pt.pending_tracks.contains_key("camera"));
        assert_eq!(written + 1, sink.write_message_call_count());
        let res = signal_response(sink.write_message_args_for_call(written));
        let Some(livekit::signal_response::Message::TrackUnpublished(unpublished)) = res.message
        else {
            panic!("not a TrackUnpublished: {res:?}");
        };
        assert_eq!(camera.sid, unpublished.track_sid);

        // a later layer of the same webrtc track does not claim the screen share
        let (_, ti, _, _, _) =
            pt.get_pending_track("webrtc-camera", livekit::TrackType::Video, true);
        assert!(ti.is_none());
        assert!(pt.pending_tracks.contains_key("screen"));
    }

    // a corrected publish of the camera clears the webrtc track id too, so its media on the reused transceiver matches it
    let republished = p.add_pending_track(&livekit::AddTrackRequest {
        cid: "camera".to_string(),
        name: "camera".to_string(),
        r#type: livekit::TrackType::Video as i32,
        ..Default::default()
    });
    assert!(republished.is_some());
    let (_, ti, _, _, _) = p.pending_tracks_lock.write().get_pending_track(
        "webrtc-camera",
        livekit::TrackType::Video,
        true,
    );
    // a released id returns nil before any matching, so a match shows the id was cleared
    assert!(ti.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_keep_pending_track_with_queued_replacement_on_unknown_codec() {
    let p = new_participant_for_test_with_opts(
        "test",
        Some(ParticipantOpts {
            protocol_version: types::ProtocolVersion(7),
            ..Default::default()
        }),
    );

    let camera = p.add_pending_track(&livekit::AddTrackRequest {
        cid: "camera".to_string(),
        name: "camera".to_string(),
        r#type: livekit::TrackType::Video as i32,
        ..Default::default()
    });
    assert!(camera.is_some());
    p.pending_tracks_lock
        .write()
        .pending_tracks
        .get_mut("camera")
        .unwrap()
        .track_infos[0]
        .codecs = vec![livekit::SimulcastCodecInfo {
        mime_type: mime::MimeType::H264.to_string(),
        cid: "camera".to_string(),
        ..Default::default()
    }];
    // a second request for the same cid is queued behind the pending one
    assert!(
        p.add_pending_track(&livekit::AddTrackRequest {
            cid: "camera".to_string(),
            name: "camera".to_string(),
            r#type: livekit::TrackType::Video as i32,
            ..Default::default()
        })
        .is_none()
    );
    assert_eq!(2, pending_track_infos(&p, "camera").len());

    let mut pt = p.pending_tracks_lock.write();
    let ti = pt.pending_tracks["camera"].track_infos[0].clone();
    assert!(!p.release_pending_track_on_unknown_codec_locked(
        &mut pt,
        "camera",
        &ti,
        "webrtc-camera",
        &mime::MimeType::H265.to_string(),
    ));
    assert_eq!(2, pt.pending_tracks["camera"].track_infos.len());
    assert!(!pt.is_released_track_cid_locked("webrtc-camera"));
}

const PENDING_TRACK_CID: &str = "C";
// `parkDeadline` is the longest the original waits for a request to park on the lock; here the
// time a request is given to reach it (see `wait_for_pending_tracks_lock_waiter`)
const PARK_WAIT: StdDuration = StdDuration::from_millis(100);

fn new_participant_with_pending_track(kind: livekit::TrackType) -> (Arc<ParticipantImpl>, String) {
    let p = new_participant_for_test("test");
    p.add_track(&livekit::AddTrackRequest {
        cid: PENDING_TRACK_CID.to_string(),
        name: "track".to_string(),
        r#type: kind as i32,
        width: 640,
        height: 360,
        ..Default::default()
    });
    assert!(has_pending_track(&p, PENDING_TRACK_CID));
    let sid = pending_track_infos(&p, PENDING_TRACK_CID)[0].sid.clone();
    (p, sid)
}

// the same move mediaTrackReceived performs, with pendingTracksLock held
fn publish_pending_track_locked(
    p: &ParticipantImpl,
    pt: &mut PendingTracks,
    kind: livekit::TrackType,
) -> Arc<MediaTrack> {
    let (signal_cid, ti, _, _, _) = pt.get_pending_track(PENDING_TRACK_CID, kind, true);
    p.add_media_track(pt, &signal_cid, &ti.unwrap())
}

fn publish_pending_track(p: &ParticipantImpl, kind: livekit::TrackType) -> Arc<MediaTrack> {
    let mut pt = p.pending_tracks_lock.write();
    publish_pending_track_locked(p, &mut pt, kind)
}

// The original finds the request's goroutine parked on pendingTracksLock in the stacks of all
// goroutines (`runtime.Stack`); another thread's stack cannot be read here, so the request is
// given `PARK_WAIT` to reach the lock, and must not have returned by then.
fn wait_for_pending_tracks_lock_waiter<R>(method: &str, returned: &tokio::task::JoinHandle<R>) {
    std::thread::sleep(PARK_WAIT);
    assert!(
        !returned.is_finished(),
        "{method} returned without waiting on pendingTracksLock"
    );
}

// publishes while request waits on pendingTracksLock, so a request that looks up
// published tracks before taking the lock misses the track in both places
async fn request_during_publish<R: Send + 'static>(
    p: &Arc<ParticipantImpl>,
    kind: livekit::TrackType,
    method: &str,
    request: impl FnOnce() -> R + Send + 'static,
) -> (Arc<MediaTrack>, R) {
    let (mt, returned) = {
        let mut pt = p.pending_tracks_lock.write();
        let returned = tokio::task::spawn_blocking(request);
        wait_for_pending_tracks_lock_waiter(method, &returned);
        (publish_pending_track_locked(p, &mut pt, kind), returned)
    };
    let r = returned.await.unwrap();
    (mt, r)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_set_track_muted_while_track_moves_to_published() {
    let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Audio);
    let (mt, info) = request_during_publish(&p, livekit::TrackType::Audio, "setTrackMuted", {
        let p = p.clone();
        move || p.set_track_muted(&livekit::MuteTrackRequest { sid, muted: true }, false)
    })
    .await;
    assert!(info.is_some(), "mute answered NOT_FOUND");
    assert!(mt.is_muted());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_audio_track_while_track_moves_to_published() {
    let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Audio);
    let (mt, result) = request_during_publish(&p, livekit::TrackType::Audio, "UpdateAudioTrack", {
        let p = p.clone();
        move || {
            p.update_audio_track(&livekit::UpdateLocalAudioTrack {
                track_sid: sid,
                features: vec![livekit::AudioTrackFeature::TfStereo as i32],
            })
        }
    })
    .await;
    assert!(result.is_ok(), "{result:?}");
    assert!(
        mt.to_proto()
            .audio_features
            .contains(&(livekit::AudioTrackFeature::TfStereo as i32))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_video_track_while_track_moves_to_published() {
    let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Video);
    let (mt, result) = request_during_publish(&p, livekit::TrackType::Video, "UpdateVideoTrack", {
        let p = p.clone();
        move || {
            p.update_video_track(&livekit::UpdateLocalVideoTrack {
                track_sid: sid,
                width: 1280,
                height: 720,
            })
        }
    })
    .await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(1280, mt.to_proto().width);
}

// readers are never ordered with each other, so writes made under RLock from
// two goroutines are a race report even without overlapping in time
//
// (Go's race detector finds that; here a write under a read guard does not compile, so the
// tests that use this cannot fail. They are ported for what they run.)
fn race_on_pending_track(request: impl Fn() + Sync) {
    let runtime = tokio::runtime::Handle::current();
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                let _runtime = runtime.enter();
                request();
            });
        }
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn test_set_track_muted_writes_pending_under_write_lock() {
    let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Audio);
    race_on_pending_track(|| {
        p.set_track_muted(
            &livekit::MuteTrackRequest {
                sid: sid.clone(),
                muted: true,
            },
            false,
        );
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_audio_track_writes_pending_under_write_lock() {
    let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Audio);
    race_on_pending_track(|| {
        let _ = p.update_audio_track(&livekit::UpdateLocalAudioTrack {
            track_sid: sid.clone(),
            features: vec![livekit::AudioTrackFeature::TfStereo as i32],
        });
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_video_track_writes_pending_under_write_lock() {
    let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Video);
    race_on_pending_track(|| {
        let _ = p.update_video_track(&livekit::UpdateLocalVideoTrack {
            track_sid: sid.clone(),
            width: 1280,
            height: 720,
        });
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_track_of_other_kind_leaves_pending_track_unchanged() {
    let pending_info = |p: &ParticipantImpl| pending_track_infos(p, PENDING_TRACK_CID)[0].clone();

    {
        let name = "video update on an audio track";
        let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Audio);
        let before = pending_info(&p);
        assert!(
            p.update_video_track(&livekit::UpdateLocalVideoTrack {
                track_sid: sid,
                width: 1920,
                height: 1080,
            })
            .is_err(),
            "{name}"
        );
        assert_eq!(
            before,
            pending_info(&p),
            "{name}: pending audio track changed"
        );
    }

    {
        let name = "audio update on a video track";
        let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Video);
        let before = pending_info(&p);
        assert!(
            p.update_audio_track(&livekit::UpdateLocalAudioTrack {
                track_sid: sid,
                features: vec![
                    livekit::AudioTrackFeature::TfStereo as i32,
                    livekit::AudioTrackFeature::TfNoDtx as i32,
                ],
            })
            .is_err(),
            "{name}"
        );
        assert_eq!(
            before,
            pending_info(&p),
            "{name}: pending video track changed"
        );
    }

    {
        let name = "update of the same kind still applies";
        let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Video);
        p.update_video_track(&livekit::UpdateLocalVideoTrack {
            track_sid: sid,
            width: 1920,
            height: 1080,
        })
        .unwrap();
        assert_eq!(1920, pending_info(&p).width, "{name}");
        assert_eq!(1080, pending_info(&p).height, "{name}");

        let (p, sid) = new_participant_with_pending_track(livekit::TrackType::Audio);
        p.update_audio_track(&livekit::UpdateLocalAudioTrack {
            track_sid: sid,
            features: vec![livekit::AudioTrackFeature::TfStereo as i32],
        })
        .unwrap();
        #[allow(deprecated)]
        let stereo = pending_info(&p).stereo;
        assert!(stereo, "{name}");
    }
}

// the publisher's renegotiation offer for the pending track, as pion parses it
fn pending_video_offer() -> String {
    format!(
        "v=0\r\n\
         o=- 1 1 IN IP4 127.0.0.1\r\n\
         s=-\r\n\
         t=0 0\r\n\
         m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
         c=IN IP4 0.0.0.0\r\n\
         a=mid:0\r\n\
         a=sendonly\r\n\
         a=msid:stream {PENDING_TRACK_CID}\r\n\
         a=rtpmap:96 VP8/90000\r\n\
         a=rid:q send\r\n\
         a=rid:h send\r\n\
         a=rid:f send\r\n\
         a=simulcast:send q;h;f\r\n"
    )
}

// MutePublishedTrack and the TrackMuted telemetry event marshal the returned
// TrackInfo outside the lock, while the publisher offer writes the pending one's layers
//
// (a race for Go's race detector; the returned info is a copy here, and the test cannot fail)
#[tokio::test(flavor = "multi_thread")]
async fn test_set_track_muted_return_is_unshared_with_publisher_offer() {
    let p = new_participant_for_test("test");
    let layer = |quality: livekit::VideoQuality, width: u32, height: u32| livekit::VideoLayer {
        quality: quality as i32,
        width,
        height,
        ..Default::default()
    };
    p.add_track(&livekit::AddTrackRequest {
        cid: PENDING_TRACK_CID.to_string(),
        name: "track".to_string(),
        r#type: livekit::TrackType::Video as i32,
        width: 1280,
        height: 720,
        layers: vec![
            layer(livekit::VideoQuality::Low, 320, 180),
            layer(livekit::VideoQuality::Medium, 640, 360),
            layer(livekit::VideoQuality::High, 1280, 720),
        ],
        ..Default::default()
    });
    let info = p.set_track_muted(
        &livekit::MuteTrackRequest {
            sid: pending_track_infos(&p, PENDING_TRACK_CID)[0].sid.clone(),
            muted: true,
        },
        true,
    );
    let info = info.expect("track info");

    let offer = SessionDescription {
        r#type: SdpType::Offer,
        sdp: pending_video_offer(),
    }
    .unmarshal()
    .unwrap();
    let runtime = tokio::runtime::Handle::current();
    std::thread::scope(|s| {
        s.spawn(|| {
            let _ = info.encode_to_vec();
        });
        s.spawn(|| {
            let _runtime = runtime.enter();
            let media: Vec<&sdp::MediaDescription> = offer.media_descriptions.iter().collect();
            p.update_rids_from_sdp(&offer, &media);
        });
    });
}

// the signal sink marshals the TrackPublished response on its own goroutine,
// so a later update must not write the TrackInfo it carries
//
// (a race for Go's race detector; the sink is handed a message of its own here, and the tests
// that use this cannot fail)
fn update_while_track_published_marshals(
    kind: livekit::TrackType,
    update: impl FnOnce(&ParticipantImpl, &str) -> Result<(), Error>,
) {
    let p = new_participant_for_test("test");
    let (marshaled_tx, marshaled) = std::sync::mpsc::channel::<()>();
    let marshaled_tx = Mutex::new(marshaled_tx);
    fake_sink(&p).write_message_calls(move |msg| {
        let marshaled_tx = marshaled_tx.lock().clone();
        std::thread::spawn(move || {
            if let Message::SignalResponse(res) = &msg {
                let _ = res.encode_to_vec();
            }
            let _ = marshaled_tx.send(());
        });
        Ok(())
    });
    p.add_track(&livekit::AddTrackRequest {
        cid: PENDING_TRACK_CID.to_string(),
        name: "track".to_string(),
        r#type: kind as i32,
        ..Default::default()
    });
    let sid = pending_track_infos(&p, PENDING_TRACK_CID)[0].sid.clone();
    update(&p, &sid).unwrap();
    marshaled.recv().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_audio_track_leaves_sent_track_info_unshared() {
    update_while_track_published_marshals(livekit::TrackType::Audio, |p, sid| {
        p.update_audio_track(&livekit::UpdateLocalAudioTrack {
            track_sid: sid.to_string(),
            features: vec![livekit::AudioTrackFeature::TfStereo as i32],
        })
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_video_track_leaves_sent_track_info_unshared() {
    update_while_track_published_marshals(livekit::TrackType::Video, |p, sid| {
        p.update_video_track(&livekit::UpdateLocalVideoTrack {
            track_sid: sid.to_string(),
            width: 1280,
            height: 720,
        })
    });
}

// a second AddTrack for a pending cid queues a replacement that reuses the SID,
// so it is still pending once the first one publishes
fn new_participant_with_queued_replacement(
    kind: livekit::TrackType,
) -> (Arc<ParticipantImpl>, String) {
    let (p, sid) = new_participant_with_pending_track(kind);
    p.add_track(&livekit::AddTrackRequest {
        cid: PENDING_TRACK_CID.to_string(),
        name: "track".to_string(),
        r#type: kind as i32,
        width: 640,
        height: 360,
        ..Default::default()
    });
    publish_pending_track(&p, kind);
    assert_eq!(sid, pending_track_infos(&p, PENDING_TRACK_CID)[0].sid);
    (p, sid)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_set_track_muted_reaches_queued_replacement() {
    let (p, sid) = new_participant_with_queued_replacement(livekit::TrackType::Audio);
    assert!(
        p.set_track_muted(&livekit::MuteTrackRequest { sid, muted: true }, false,)
            .is_some()
    );
    assert!(pending_track_infos(&p, PENDING_TRACK_CID)[0].muted);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_audio_track_reaches_queued_replacement() {
    let (p, sid) = new_participant_with_queued_replacement(livekit::TrackType::Audio);
    p.update_audio_track(&livekit::UpdateLocalAudioTrack {
        track_sid: sid,
        features: vec![livekit::AudioTrackFeature::TfStereo as i32],
    })
    .unwrap();
    #[allow(deprecated)]
    let stereo = pending_track_infos(&p, PENDING_TRACK_CID)[0].stereo;
    assert!(stereo);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_video_track_reaches_queued_replacement() {
    let (p, sid) = new_participant_with_queued_replacement(livekit::TrackType::Video);
    p.update_video_track(&livekit::UpdateLocalVideoTrack {
        track_sid: sid,
        width: 1280,
        height: 720,
    })
    .unwrap();
    assert_eq!(1280, pending_track_infos(&p, PENDING_TRACK_CID)[0].width);
}

// the response timeout forwarded to the callee is the caller's less the round trip, and must not
// wrap around when the round trip is not below the timeout.
#[tokio::test(flavor = "multi_thread")]
async fn test_perform_rpc_forwarded_response_timeout() {
    struct Case {
        name: &'static str,
        timeout: u32,
        rtt: u32,
        expected: u32,
    }
    let cases = [
        Case {
            name: "no rtt",
            timeout: 15000,
            rtt: 0,
            expected: 15000,
        },
        Case {
            name: "rtt taken off",
            timeout: 15000,
            rtt: 150,
            expected: 14850,
        },
        Case {
            name: "rtt just under the timeout",
            timeout: 1000,
            rtt: 999,
            expected: 1,
        },
        Case {
            name: "rtt equal to the timeout",
            timeout: 1000,
            rtt: 1000,
            expected: 1000,
        },
        Case {
            name: "rtt above the timeout",
            timeout: 1000,
            rtt: 1500,
            expected: 1000,
        },
    ];
    for c in cases {
        let name = c.name;
        let p = new_participant_for_test("test");
        p.lock.write().last_rtt = c.rtt;

        let (result_tx, _result_rx) = mpsc::channel::<String>(1);
        let (error_tx, _error_rx) = mpsc::channel::<Error>(2);
        p.perform_rpc(
            &livekit::PerformRpcRequest {
                destination_identity: "test".to_string(),
                method: "method".to_string(),
                response_timeout_ms: c.timeout,
                ..Default::default()
            },
            result_tx,
            error_tx,
        );

        // the reliable channel is not writable yet, so the request is held for when it opens
        let mut held: Vec<Vec<u8>> = Vec::new();
        eventually_async(
            || {
                let joining = p.reliable_data_info.joining_message_lock.lock();
                held = joining.unsequenced_messages.clone();
                held.len() == 1
            },
            StdDuration::from_secs(1),
            StdDuration::from_millis(1),
        )
        .await;

        let dp = livekit::DataPacket::decode(held[0].as_slice()).unwrap();
        let Some(livekit::data_packet::Value::RpcRequest(rpc_request)) = dp.value else {
            panic!("{name}: not an RpcRequest: {dp:?}");
        };
        assert_eq!(c.expected, rpc_request.response_timeout_ms, "{name}");
    }
}

// The original changes `p.params.TURNSEnabled` and `p.params.Config.TCPMuxListener` halfway:
// the params cannot change here, so the second half runs on a participant made with them
// (on a node with a TCP listener), which reports to the same list.
#[tokio::test(flavor = "multi_thread")]
async fn test_ice_config_changed_reports_only_learned() {
    let reported: Arc<Mutex<Vec<livekit::IceConfig>>> = Arc::new(Mutex::new(Vec::new()));
    let on_ice_config_changed = || {
        let reported = reported.clone();
        Box::new(
            move |_: Arc<dyn types::LocalParticipant>, ice_config: &livekit::IceConfig| {
                reported.lock().push(*ice_config);
            },
        )
    };
    let force_relay = |p: &ParticipantImpl| {
        p.get_client_configuration()
            .unwrap_or_default()
            .force_relay()
    };

    let p = new_participant_for_test("test");
    p.on_ice_config_changed(on_ice_config_changed());

    let tls = livekit::IceConfig {
        preference_subscriber: livekit::IceCandidateType::IctTls as i32,
        preference_publisher: livekit::IceCandidateType::IctTls as i32,
    };
    p.set_ice_config(Some(&tls));
    assert!(
        reported.lock().is_empty(),
        "explicit config must not be reported as learned"
    );
    assert_eq!(livekit::ClientConfigSetting::Enabled, force_relay(&p));

    let tcp = livekit::IceConfig {
        preference_subscriber: livekit::IceCandidateType::IctTcp as i32,
        preference_publisher: livekit::IceCandidateType::IctTcp as i32,
    };
    p.transport_manager.configure_ice(&tcp, false);
    assert_eq!(1, reported.lock().len());
    assert_eq!(tcp, reported.lock()[0]);
    assert_eq!(livekit::ClientConfigSetting::Unset, force_relay(&p));

    // a simulated transport that the node does not offer is not kept for the rejoin
    p.simulate_ice_fallback(Some(&tls));
    assert_eq!(Some(tls), p.get_ice_config());
    p.simulate_ice_fallback(Some(&tcp));
    assert_eq!(Some(tcp), p.get_ice_config());
    assert_eq!(1, reported.lock().len());
    let _ = p.close(false, types::ParticipantCloseReason::None, false);

    // the client rejoins after the simulate, so its config is kept like a learned fallback
    // (`p.params.TURNSEnabled = true`)
    let p = new_participant_for_test_with_opts(
        "test",
        Some(ParticipantOpts {
            turns_enabled: true,
            node: Some(Node::new_with_tcp(NodeConfig::default(), 0).unwrap()),
            ..Default::default()
        }),
    );
    p.on_ice_config_changed(on_ice_config_changed());
    p.simulate_ice_fallback(Some(&tls));
    assert_eq!(2, reported.lock().len());
    assert_eq!(tls, reported.lock()[1]);
    assert_eq!(livekit::ClientConfigSetting::Enabled, force_relay(&p));

    // (`p.params.Config.TCPMuxListener = &net.TCPListener{}`: the node has one from the start)
    p.simulate_ice_fallback(Some(&tcp));
    assert_eq!(3, reported.lock().len());
    assert_eq!(tcp, reported.lock()[2]);

    // a config equal to the current one is reported too, the cache can be empty
    p.simulate_ice_fallback(Some(&tcp));
    assert_eq!(4, reported.lock().len());

    // no preference and an unknown value do not replace a cached fallback
    p.simulate_ice_fallback(Some(&livekit::IceConfig::default()));
    p.simulate_ice_fallback(Some(&livekit::IceConfig {
        preference_subscriber: 99,
        preference_publisher: 99,
    }));
    assert_eq!(4, reported.lock().len());
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_joining_reliable_packets_respect_destination_sids() {
    let p = new_participant_for_test("joiner");
    let helper =
        fakes::downcast::<FakeLocalParticipantHelper>(p.params.participant_helper.clone().unwrap());
    let cached = |sender_id: &str,
                  seq: u32,
                  dest_sids: Vec<livekit::ParticipantId>,
                  dest_identities: Vec<livekit::ParticipantIdentity>| {
        Arc::new(types::DataMessageCache {
            sender_id: sender_id.into(),
            seq,
            dest_identities,
            dest_sids,
            ..Default::default()
        })
    };
    helper.get_cached_reliable_data_message_returns(vec![
        cached("private", 1, vec!["someone-else".into()], Vec::new()),
        cached("broadcast", 2, Vec::new(), Vec::new()),
        cached("sid-match", 3, vec![p.id()], Vec::new()),
        cached(
            "identity-match",
            4,
            vec!["someone-else".into()],
            vec![p.identity()],
        ),
    ]);
    p.replay_joining_reliable_messages();
    {
        let joining = p.reliable_data_info.joining_message_lock.lock();
        let seqs = &joining.last_written_seqs;
        assert!(!seqs.contains_key(&livekit::ParticipantId::from("private")));
        assert_eq!(
            Some(&2),
            seqs.get(&livekit::ParticipantId::from("broadcast"))
        );
        assert_eq!(
            Some(&3),
            seqs.get(&livekit::ParticipantId::from("sid-match"))
        );
        assert_eq!(
            Some(&4),
            seqs.get(&livekit::ParticipantId::from("identity-match"))
        );
    }
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_participant_unsequenced_messages_do_not_fill_server_join_queue() {
    let p = new_participant_for_test("joining");
    p.send_data_message(
        livekit::data_packet::Kind::Reliable,
        &vec![0; C_MAX_JOINING_UNSEQUENCED_RELIABLE_BYTES],
        &"publisher".into(),
        0,
    )
    .unwrap();
    assert!(
        p.reliable_data_info
            .joining_message_lock
            .lock()
            .unsequenced_messages
            .is_empty()
    );
    p.send_data_message(
        livekit::data_packet::Kind::Reliable,
        b"server",
        &livekit::ParticipantId::default(),
        0,
    )
    .unwrap();
    assert_eq!(
        1,
        p.reliable_data_info
            .joining_message_lock
            .lock()
            .unsequenced_messages
            .len()
    );
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unlabeled_participant_messages_do_not_fill_server_join_queue() {
    for (name, source_id, identity) in [
        ("local", "publisher", "alice"),
        ("relayed", "", "alice"),
        ("relayed without identity", "", ""),
    ] {
        let p = new_participant_for_test("joining");
        let room = Arc::new(FakeRoom::default());
        room.get_local_participants_returns(vec![p.clone() as Arc<dyn LocalParticipant>]);
        broadcast_data_message_for_room_from(
            room.as_ref(),
            &source_id.into(),
            &identity.into(),
            &vec![0; 60000],
            &logger::get_logger(),
        );

        {
            let joining = p.reliable_data_info.joining_message_lock.lock();
            assert!(joining.unsequenced_messages.is_empty(), "{name}");
            assert_eq!(0, joining.unsequenced_bytes, "{name}");
        }
        assert_eq!(
            Ok(()),
            p.send_data_message(
                livekit::data_packet::Kind::Reliable,
                &vec![0; C_MAX_JOINING_UNSEQUENCED_RELIABLE_BYTES],
                &livekit::ParticipantId::default(),
                0
            ),
            "{name}"
        );
        let joining = p.reliable_data_info.joining_message_lock.lock();
        assert_eq!(1, joining.unsequenced_messages.len(), "{name}");
        assert_eq!(0, joining.unsequenced_dropped, "{name}");
        drop(joining);
        let _ = p.close(false, types::ParticipantCloseReason::None, false);
    }
}

fn attributes(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_metadata_limit_errors() {
    for (name, update) in [
        (
            "name",
            livekit::UpdateParticipantMetadata {
                name: "too long a name".to_string(),
                ..Default::default()
            },
        ),
        (
            "metadata",
            livekit::UpdateParticipantMetadata {
                metadata: "too much metadata".to_string(),
                ..Default::default()
            },
        ),
        (
            "attributes",
            livekit::UpdateParticipantMetadata {
                attributes: attributes(&[("a", "too much data")]),
                ..Default::default()
            },
        ),
        (
            "merged attributes",
            livekit::UpdateParticipantMetadata {
                attributes: attributes(&[("b", "12345")]),
                ..Default::default()
            },
        ),
    ] {
        let p = new_participant_for_test_with_opts(
            "metadata-limits",
            Some(ParticipantOpts {
                limit_config: config::LimitConfig {
                    max_participant_name_length: 10,
                    max_metadata_size: 10,
                    max_attributes_size: 10,
                    ..Default::default()
                },
                ..Default::default()
            }),
        );
        p.set_attributes(&attributes(&[("a", "12345")]));
        let sink = fake_sink(&p);
        let before = sink.write_message_call_count();

        let err = p.update_metadata(&update, true);
        // `psrpc.InvalidArgument`: see the header
        let Err(Error::Signalling(err)) = err else {
            panic!("{name}: {err:?}");
        };
        assert_eq!(
            Some(crate::routing::PsrpcErrorCode::InvalidArgument),
            err.psrpc_code(),
            "{name}: {err:?}"
        );
        assert_eq!(before + 1, sink.write_message_call_count(), "{name}");
        let res = signal_response(sink.write_message_args_for_call(before));
        let Some(livekit::signal_response::Message::RequestResponse(rr)) = res.message else {
            panic!("{name}: not a RequestResponse: {res:?}");
        };
        assert_eq!(
            livekit::request_response::Reason::LimitExceeded,
            rr.reason(),
            "{name}"
        );
        assert_eq!(
            attributes(&[("a", "12345")]),
            p.claim_grants().attributes,
            "{name}"
        );
        let _ = p.close(false, types::ParticipantCloseReason::None, false);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_attributes_limit_after_merge() {
    let p = new_participant_for_test_with_opts(
        "attributes",
        Some(ParticipantOpts {
            limit_config: config::LimitConfig {
                max_attributes_size: 10,
                ..Default::default()
            },
            ..Default::default()
        }),
    );
    let update = |pairs: &[(&str, &str)]| livekit::UpdateParticipantMetadata {
        attributes: attributes(pairs),
        ..Default::default()
    };
    assert_eq!(Ok(()), p.update_metadata(&update(&[("a", "12345")]), true));
    assert!(p.update_metadata(&update(&[("b", "12345")]), true).is_err());
    assert_eq!(attributes(&[("a", "12345")]), p.claim_grants().attributes);
    assert_eq!(
        Ok(()),
        p.update_metadata(&update(&[("a", ""), ("b", "12345")]), true)
    );
    assert_eq!(attributes(&[("b", "12345")]), p.claim_grants().attributes);
    std::thread::scope(|s| {
        for i in 0..8 {
            let p = &p;
            s.spawn(move || {
                let _ = p.set_attributes_internal(&attributes(&[(&i.to_string(), "12")]));
            });
        }
    });
    assert!(
        p.params
            .limit_config
            .check_attributes_size(&p.claim_grants().attributes)
    );
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_client_speaker_data_packet_is_not_forwarded() {
    let p = new_participant_for_test("publisher");
    let listener = fake_listener(&p);

    p.handle_received_data_message(
        livekit::data_packet::Kind::Reliable,
        livekit::DataPacket {
            value: Some(livekit::data_packet::Value::Speaker(
                livekit::ActiveSpeakerUpdate::default(),
            )),
            ..Default::default()
        },
    );
    assert_eq!(0, listener.on_data_message_call_count());

    // payloads unknown to this server are still forwarded
    p.handle_received_data_message(
        livekit::data_packet::Kind::Reliable,
        livekit::DataPacket::default(),
    );
    assert_eq!(1, listener.on_data_message_call_count());
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[test]
fn test_add_track_description_limits() {
    let good = livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Video as i32,
        source: livekit::TrackSource::Camera as i32,
        name: "a".repeat(limits::MAX_IDENTIFIER_LENGTH),
        stream: "camera".to_string(),
        layers: vec![livekit::VideoLayer {
            quality: livekit::VideoQuality::High as i32,
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(valid_add_track_request(&good));
    let mut bad = good.clone();
    bad.name += "x";
    assert!(!valid_add_track_request(&bad));
    let mut bad = good.clone();
    bad.layers = vec![livekit::VideoLayer::default(); 4];
    assert!(!valid_add_track_request(&bad));
    // `bad.Layers[0].ProtoReflect().SetUnknown(...)` of 17 KiB: prost's messages keep no
    // unknown fields, so a list of audio features of that size stands for it
    let mut bad = good.clone();
    bad.audio_features = vec![livekit::AudioTrackFeature::TfStereo as i32; 17 * 1024];
    assert!(
        !valid_add_track_request(&bad),
        "retained fields count toward the description cap"
    );
}

#[test]
fn test_media_track_requires_negotiated_codec_and_kind() {
    let opus = RtpCodecParameters {
        rtp_codec_capability: RtpCodecCapability {
            mime_type: "audio/opus".to_string(),
            clock_rate: 48000,
            ..Default::default()
        },
        payload_type: 111,
    };
    let params = webrtc::RtpParameters {
        codecs: vec![opus.clone()],
        ..Default::default()
    };
    assert!(valid_media_track_codec(RtpCodecType::Audio, &params, &opus));
    assert!(!valid_media_track_codec(
        RtpCodecType::Video,
        &params,
        &opus
    ));
    // `webrtc.RTPCodecType(0)`
    assert!(!valid_media_track_codec(
        RtpCodecType::Unknown,
        &params,
        &opus
    ));
    assert!(!valid_media_track_codec(
        RtpCodecType::Audio,
        &webrtc::RtpParameters::default(),
        &opus
    ));
    let mut bad = opus.clone();
    bad.payload_type = 112;
    assert!(!valid_media_track_codec(RtpCodecType::Audio, &params, &bad));
    let mut bad = opus.clone();
    bad.rtp_codec_capability.clock_rate = 0;
    assert!(!valid_media_track_codec(RtpCodecType::Audio, &params, &bad));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_track_source_kind_and_pending_match() {
    for (source, kind, valid) in [
        (
            livekit::TrackSource::Microphone,
            livekit::TrackType::Video,
            false,
        ),
        (
            livekit::TrackSource::Camera,
            livekit::TrackType::Audio,
            false,
        ),
        (
            livekit::TrackSource::ScreenShareAudio,
            livekit::TrackType::Audio,
            true,
        ),
        (
            livekit::TrackSource::ScreenShare,
            livekit::TrackType::Video,
            true,
        ),
    ] {
        assert_eq!(valid, valid_track_source_kind(source, kind));
    }

    let mismatched = new_participant_for_test("mismatched");
    let sink = fake_sink(&mismatched);
    mismatched.add_track(&livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Video as i32,
        source: livekit::TrackSource::Microphone as i32,
        ..Default::default()
    });
    assert_eq!(1, sink.write_message_call_count());
    let res = signal_response(sink.write_message_args_for_call(0));
    let Some(livekit::signal_response::Message::RequestResponse(rr)) = res.message else {
        panic!("expected a RequestResponse, got {res:?}");
    };
    assert_eq!(
        livekit::request_response::Reason::InvalidRequest,
        rr.reason()
    );
    assert_eq!(0, num_pending_tracks(&mismatched));
    let _ = mismatched.close(false, types::ParticipantCloseReason::None, false);

    let p = new_participant_for_test("publisher");
    p.add_track(&livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Audio as i32,
        source: livekit::TrackSource::Microphone as i32,
        ..Default::default()
    });
    let (_, ti, _, _, _) =
        p.pending_tracks_lock
            .read()
            .get_pending_track("cid", livekit::TrackType::Video, false);
    assert!(ti.is_none(), "a matching cid must not override media kind");
    let (_, ti, _, _, _) =
        p.pending_tracks_lock
            .read()
            .get_pending_track("cid", livekit::TrackType::Audio, false);
    assert!(ti.is_some());
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_close_callback_registration_during_close() {
    let p = new_participant_for_test("test");
    let inner = p.lock.write();
    let (callback_tx, callback) = std::sync::mpsc::channel::<()>();
    let runtime = tokio::runtime::Handle::current();
    let registering = {
        let p = p.clone();
        std::thread::spawn(move || {
            let _runtime = runtime.enter();
            p.add_on_close(
                "callback",
                Some(Box::new(move |_| {
                    let _ = callback_tx.send(());
                })),
            );
        })
    };
    // `runtime.Stack` shows when the goroutine is in AddOnClose, waiting for the lock: there
    // is no such look here, the thread is given the time to get there (see the header)
    std::thread::sleep(StdDuration::from_millis(100));
    p.is_closed.store(true);
    drop(inner);
    registering.join().unwrap();
    assert!(
        callback.recv_timeout(StdDuration::from_secs(1)).is_ok(),
        "callback registered during close was lost"
    );
    assert!(p.lock.read().on_close.is_empty());

    // the participant was not closed, only marked so
    p.is_closed.store(false);
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

// `capturedClientLogs` is the log capture of `testutils`, as in uptrackmanager_test.rs: the
// warnings are the lines it captured, and the bytes those of the lines.
#[test]
fn test_signal_dispatch_diagnostics_are_bounded() {
    let p = Arc::new(FakeLocalParticipant::default());
    p.update_audio_track_returns(Err(Error::TrackNotFound));
    let participant: Arc<dyn LocalParticipant> = p.clone();
    let handler = signalling::SignalHandler::new(signalling::SignalHandlerParams {
        logger: logger::get_logger(),
        participant: Arc::downgrade(&participant),
    });
    let capture = crate::testutils::capture_log(tracing::Level::WARN, || {
        assert_eq!(
            Ok(()),
            handler.handle_message(
                livekit::SignalRequest {
                    message: Some(livekit::signal_request::Message::UpdateAudioTrack(
                        livekit::UpdateLocalAudioTrack {
                            track_sid: "\x01".repeat(200000),
                            ..Default::default()
                        }
                    )),
                }
                .into()
            )
        );
    });
    assert_eq!(1, capture.lines().count());
    assert!(capture.len() < 16 * 1024);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_disconnect_timer_waits_for_migration_out() {
    const CLEANUP_DURATION: Duration = Duration::from_millis(20);

    let setup = || {
        let p = new_participant_for_test("test");
        let helper = fakes::downcast::<FakeLocalParticipantHelper>(
            p.params.participant_helper.clone().unwrap(),
        );
        helper.is_migrating_out_returns(true);
        (p, helper)
    };
    // `t.Cleanup(func() { _ = p.Close(false, types.ParticipantCloseReasonNone, false) })`
    let cleanup = |p: &Arc<ParticipantImpl>| {
        let _ = p.close(false, types::ParticipantCloseReason::None, false);
    };
    // the wait spans more than one timer period
    let require_waiting = async |p: &Arc<ParticipantImpl>, helper: &FakeLocalParticipantHelper| {
        eventually_async(
            || helper.is_migrating_out_call_count() >= 3,
            StdDuration::from_secs(1),
            StdDuration::from_millis(5),
        )
        .await;
        assert!(!p.is_closed());
    };
    let require_disconnected = async |p: &Arc<ParticipantImpl>| {
        eventually_async(
            || p.close_reason() == types::ParticipantCloseReason::PeerConnectionDisconnected,
            StdDuration::from_secs(1),
            StdDuration::from_millis(5),
        )
        .await;
    };

    {
        // no migration out closes after the cleanup duration
        let (p, helper) = setup();
        helper.is_migrating_out_returns(false);

        p.setup_disconnect_timer(CLEANUP_DURATION, Duration::from_secs(60), disconnect_expiry);
        require_disconnected(&p).await;
        cleanup(&p);
    }

    {
        // closes when the migration out ends without a close
        let (p, helper) = setup();

        p.setup_disconnect_timer(CLEANUP_DURATION, Duration::from_secs(60), disconnect_expiry);
        require_waiting(&p, &helper).await;

        helper.is_migrating_out_returns(false);
        require_disconnected(&p).await;
        cleanup(&p);
    }

    {
        // closes when the migration out outlasts the longest wait
        let (p, helper) = setup();

        p.setup_disconnect_timer(CLEANUP_DURATION, CLEANUP_DURATION * 5, disconnect_expiry);
        require_disconnected(&p).await;
        assert!(
            helper.is_migrating_out_call_count() >= 2,
            "closes when the migration out outlasts the longest wait"
        );
        cleanup(&p);
    }

    {
        // a cleared timer stays cleared
        let (p, helper) = setup();

        p.setup_disconnect_timer(CLEANUP_DURATION, Duration::from_secs(60), disconnect_expiry);
        require_waiting(&p, &helper).await;

        p.clear_disconnect_timer();
        helper.is_migrating_out_returns(false);
        tokio::time::sleep((CLEANUP_DURATION * 5).to_std()).await;
        assert!(!p.is_closed(), "a cleared timer stays cleared");
        cleanup(&p);
    }

    {
        // a timer cleared during the migration check stays cleared
        let (p, helper) = setup();
        let (checking_tx, checking) = std::sync::mpsc::channel::<()>();
        let (cleared_tx, cleared) = std::sync::mpsc::channel::<()>();
        let checking_tx = Mutex::new(checking_tx);
        let cleared = Mutex::new(cleared);
        helper.is_migrating_out_calls(move |_| {
            let _ = checking_tx.lock().send(());
            let _ = cleared.lock().recv();
            false
        });

        p.setup_disconnect_timer(CLEANUP_DURATION, Duration::from_secs(60), disconnect_expiry);
        tokio::task::block_in_place(|| checking.recv()).unwrap();
        p.clear_disconnect_timer();
        drop(cleared_tx);

        tokio::time::sleep((CLEANUP_DURATION * 5).to_std()).await;
        assert!(
            !p.is_closed(),
            "a timer cleared during the migration check stays cleared"
        );
        cleanup(&p);
    }

    {
        // a running timer keeps its longest wait and expiry
        let (p, _) = setup();

        p.setup_disconnect_timer(CLEANUP_DURATION, CLEANUP_DURATION * 5, disconnect_expiry);
        p.setup_disconnect_timer(CLEANUP_DURATION, Duration::from_secs(60), |p| {
            let _ = p.close(true, types::ParticipantCloseReason::NegotiateFailed, false);
        });
        require_disconnected(&p).await;
        cleanup(&p);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_negotiation_failed_while_migrating_out() {
    let setup = |migrating_out: bool| {
        let p = new_participant_for_test_with_opts(
            "test",
            Some(ParticipantOpts {
                protocol_version: types::ProtocolVersion(types::CURRENT_PROTOCOL),
                client_info: Some(livekit::ClientInfo::default()),
                ..Default::default()
            }),
        );
        let helper = fakes::downcast::<FakeLocalParticipantHelper>(
            p.params.participant_helper.clone().unwrap(),
        );
        helper.is_migrating_out_returns(migrating_out);
        (p, helper)
    };
    // `t.Cleanup(...)`, as above
    let cleanup = |p: &Arc<ParticipantImpl>| {
        let _ = p.close(false, types::ParticipantCloseReason::None, false);
    };
    // `p.disconnectTimer`: whether there is one and which it is (see the header of
    // participant.rs)
    let disconnect_timer = |p: &ParticipantImpl| {
        let inner = p.lock.read();
        inner
            .disconnect_timer
            .as_ref()
            .map(|_| inner.disconnect_timer_seq)
    };
    let require_reconnect_leave = |sink: &FakeMessageSink, name: &str| {
        let mut leave = None;
        for i in 0..sink.write_message_call_count() {
            if let Some(livekit::signal_response::Message::Leave(l)) =
                response_message(&sink.write_message_args_for_call(i))
            {
                leave = Some(l.clone());
            }
        }
        let leave = leave.unwrap_or_else(|| panic!("{name}: no leave request"));
        assert_eq!(
            livekit::leave_request::Action::Reconnect as i32,
            leave.action,
            "{name}"
        );
    };

    {
        let name = "no migration out issues a full reconnect";
        let (p, _) = setup(false);

        p.on_any_transport_negotiation_failed();
        assert_eq!(
            types::ParticipantCloseReason::NegotiateFailed,
            p.close_reason(),
            "{name}"
        );
        require_reconnect_leave(&fake_sink(&p), name);
        cleanup(&p);
    }

    {
        let name = "a migration out that ends without a close issues a full reconnect";
        let (p, helper) = setup(true);
        // the migration out detaches the signal connection
        p.close_signal_connection(types::SignallingCloseReason::Migration);

        p.on_any_transport_negotiation_failed();
        assert!(!p.is_closed(), "{name}");
        assert!(disconnect_timer(&p).is_some(), "{name}");

        // the client signals this node again and the migration out ends
        let sink = Arc::new(FakeMessageSink::default());
        p.swap_response_sink(Some(sink.clone()), types::SignallingCloseReason::Unknown);
        helper.is_migrating_out_returns(false);
        eventually_async(
            || p.close_reason() == types::ParticipantCloseReason::NegotiateFailed,
            (DISCONNECT_CLEANUP_DURATION * 2).to_std(),
            StdDuration::from_millis(50),
        )
        .await;
        require_reconnect_leave(&sink, name);
        cleanup(&p);
    }

    {
        let name = "a migration out keeps a running disconnect timer";
        let (p, helper) = setup(true);
        p.setup_disconnect_timer(
            Duration::from_millis(20),
            Duration::from_secs(60),
            disconnect_expiry,
        );
        let timer = disconnect_timer(&p);

        p.on_any_transport_negotiation_failed();
        assert!(!p.is_closed(), "{name}");
        assert!(timer.is_some(), "{name}");
        assert_eq!(timer, disconnect_timer(&p), "{name}");

        helper.is_migrating_out_returns(false);
        eventually_async(
            || p.close_reason() == types::ParticipantCloseReason::PeerConnectionDisconnected,
            StdDuration::from_secs(1),
            StdDuration::from_millis(5),
        )
        .await;
        cleanup(&p);
    }
}

// `disconnectExpiry(p)`: the timer gives the participant to its expiry here (see the header of
// participant.rs)
fn disconnect_expiry(p: &Arc<ParticipantImpl>) {
    let _ = p.close(
        true,
        types::ParticipantCloseReason::PeerConnectionDisconnected,
        false,
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_migration_timer_shuts_down_publisher_ice() {
    let p = new_participant_for_test_with_opts(
        "test",
        Some(ParticipantOpts {
            publisher: true,
            ..Default::default()
        }),
    );

    p.notify_migration();

    let publisher = p.transport_manager.publisher.clone();
    let subscriber = p.transport_manager.subscriber.clone().unwrap();
    assert!(!publisher.is_ice_shutdown());
    eventually_async(
        || publisher.is_ice_shutdown() && subscriber.test_is_closed(),
        (MIGRATION_WAIT_DURATION + Duration::from_secs(2)).to_std(),
        StdDuration::from_millis(50),
    )
    .await;
    assert!(!publisher.test_is_closed());

    let _ = p.close(
        false,
        types::ParticipantCloseReason::ClientRequestLeave,
        false,
    );
}

// The metrics are shared by every test of the crate, which run at the same time: what the close
// adds is compared with "at least", as in transport_test.rs.
#[tokio::test(flavor = "multi_thread")]
async fn test_close_records_unfinished_publishes_and_session_start() {
    use crate::telemetry::prometheus::{PROM_PUB_SUB_TIME, PROM_SESSION_START_TIME};

    let p = new_participant_for_test("close-unfinished");
    let failures = publish_failures("VIDEO");
    let failure_samples = publish_failure_samples("VIDEO");
    // `promSum(t, "livekit_session_start_time_ms", nil)`
    let start_samples = || -> u64 {
        PROM_SESSION_START_TIME
            .children()
            .iter()
            .map(|(_, h)| h.snapshot().count)
            .sum()
    };
    // `promSum(t, "livekit_pubsubtime_ms", {"direction": "publish", "type": "VIDEO"})`
    let legacy_samples = || -> u64 {
        PROM_PUB_SUB_TIME
            .children()
            .iter()
            .filter(|(labels, _)| labels[0] == "publish" && labels[2] == "VIDEO")
            .map(|(_, h)| h.snapshot().count)
            .sum()
    };
    let start = start_samples();
    let legacy = legacy_samples();

    // a pending camera with a queued request behind it, and a migrated track that never published again
    assert!(
        p.add_pending_track(&add_track_request("camera", "camera"))
            .is_some()
    );
    assert!(
        p.add_pending_track(&add_track_request("camera", "camera"))
            .is_none()
    );
    p.pending_tracks_lock.write().pending_tracks.insert(
        "migrated".to_string(),
        PendingTrackInfo {
            track_infos: vec![livekit::TrackInfo {
                sid: "TR_migrated".to_string(),
                r#type: livekit::TrackType::Video as i32,
                ..Default::default()
            }],
            migrated: true,
            created_at: time::now(),
            ..Default::default()
        },
    );

    // a close that is not a cancel, before the connection came up
    assert_eq!(
        Ok(()),
        p.close(false, types::ParticipantCloseReason::JoinTimeout, false)
    );

    // each pending request is one failure and one sample, and the session start is recorded once
    assert!(publish_failures("VIDEO") >= failures + 3);
    assert!(publish_failure_samples("VIDEO") >= failure_samples + 3);
    assert!(start_samples() > start);
    assert!(legacy_samples() >= legacy + 3);
}

// promSum adds the values of the counters, or the sample counts of the histograms, named name
// whose labels include labels.
//
// Here one function per metric and labels that the tests read: `promSum(t,
// "livekit_track_publish_counter", {"kind": kind, "state": "failure"})`,
fn publish_failures(kind: &str) -> u64 {
    prometheus::PROM_TRACK_PUBLISH_COUNTER
        .children()
        .iter()
        .filter(|(labels, _)| labels[0] == kind && labels[1] == "failure")
        .map(|(_, c)| c.get())
        .sum()
}

// and `promSum(t, "livekit_pubsub_outcome_ms", {"direction": "publish", "type": kind,
// "outcome": "failure"})`.
fn publish_failure_samples(kind: &str) -> u64 {
    prometheus::PROM_PUB_SUB_OUTCOME
        .children()
        .iter()
        .filter(|(labels, _)| labels[0] == "publish" && labels[1] == kind && labels[2] == "failure")
        .map(|(_, h)| h.snapshot().count)
        .sum()
}

// Upstream's tests of a failed media bind, from mediatrack_test.go (see the header).

// unboundAudioTrack carries a codec that its receiver negotiated, so it passes the codec
// check, but it cannot bind: the buffer factory has no buffer for its SSRC.
struct UnboundAudioTrack {
    codec: RtpCodecParameters,
}

fn new_unbound_audio_track(receiver: &Arc<dyn webrtc::RtpReceiver>) -> Arc<UnboundAudioTrack> {
    for c in receiver.get_parameters().codecs {
        if mime::is_mime_type_string_opus(&c.mime_type) {
            return Arc::new(UnboundAudioTrack { codec: c });
        }
    }
    panic!("opus is not negotiated on the receiver");
}

impl sfu::TrackRemote for UnboundAudioTrack {
    fn id(&self) -> String {
        "cid".to_string()
    }

    fn rid(&self) -> String {
        String::new()
    }

    fn msid(&self) -> String {
        "stream cid".to_string()
    }

    fn ssrc(&self) -> webrtc::Ssrc {
        1
    }

    fn rtx_ssrc(&self) -> webrtc::Ssrc {
        0
    }

    fn stream_id(&self) -> String {
        "stream".to_string()
    }

    fn kind(&self) -> RtpCodecType {
        RtpCodecType::Audio
    }

    fn codec(&self) -> RtpCodecParameters {
        self.codec.clone()
    }

    // `nil` upstream
    fn rtc_track(&self) -> Arc<dyn webrtc::TrackRemote> {
        panic!("the unbound track has no webrtc track")
    }
}

// the index of the last TrackUnpublished of the track that the publisher was sent
fn track_unpublished_at(sink: &FakeMessageSink, sid: &str) -> Option<usize> {
    let mut at = None;
    for i in 0..sink.write_message_call_count() {
        if let Some(livekit::signal_response::Message::TrackUnpublished(u)) =
            response_message(&sink.write_message_args_for_call(i))
            && u.track_sid == sid
        {
            at = Some(i);
        }
    }
    at
}

#[tokio::test(flavor = "multi_thread")]
async fn test_failed_media_bind_does_not_announce_track() {
    let p = new_participant_for_test_with_opts(
        "publisher",
        Some(ParticipantOpts {
            protocol_version: types::ProtocolVersion(types::CURRENT_PROTOCOL),
            ..Default::default()
        }),
    );
    let (pc, receiver) = add_recvonly_audio_transceiver(&p).await;
    p.add_track(&livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Audio as i32,
        ..Default::default()
    });
    let sid = pending_track_infos(&p, "cid")[0].sid.clone();

    let (track, is_new, added, _) =
        p.media_track_received(new_unbound_audio_track(&receiver), receiver);
    assert!(track.is_none());
    assert!(!is_new);
    assert!(!added);
    assert_eq!(0, fake_listener(&p).on_track_published_call_count());
    assert!(p.up_track_manager.get_published_tracks().is_empty());
    assert!(
        p.pending_tracks_lock
            .read()
            .pending_publishing_tracks
            .is_empty()
    );

    // the publisher was told the track was published, so it must be told that it is removed
    assert!(
        track_unpublished_at(&fake_sink(&p), &sid).is_some(),
        "publisher not told that the track was removed"
    );
    let _ = pc.close();
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_failed_media_bind_unpublishes_before_queued_replacement() {
    let p = new_participant_for_test_with_opts(
        "publisher",
        Some(ParticipantOpts {
            protocol_version: types::ProtocolVersion(types::CURRENT_PROTOCOL),
            ..Default::default()
        }),
    );
    let (pc, receiver) = add_recvonly_audio_transceiver(&p).await;
    p.add_track(&livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Audio as i32,
        name: "first".to_string(),
        ..Default::default()
    });
    p.add_track(&livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Audio as i32,
        name: "replacement".to_string(),
        ..Default::default()
    });
    let infos = pending_track_infos(&p, "cid");
    let sid = infos[0].sid.clone();
    assert_eq!(sid, infos[1].sid);

    let (track, _, _, _) = p.media_track_received(new_unbound_audio_track(&receiver), receiver);
    assert!(track.is_none());

    let sink = fake_sink(&p);
    let unpublished_at = track_unpublished_at(&sink, &sid);
    let mut replacement_at = None;
    for i in 0..sink.write_message_call_count() {
        if let Some(livekit::signal_response::Message::TrackPublished(published)) =
            response_message(&sink.write_message_args_for_call(i))
            && published
                .track
                .as_ref()
                .is_some_and(|t| t.name == "replacement")
        {
            replacement_at = Some(i);
        }
    }
    let unpublished_at = unpublished_at.expect("no TrackUnpublished");
    let replacement_at = replacement_at.expect("no TrackPublished of the replacement");
    assert!(
        unpublished_at < replacement_at,
        "do not unpublish the SID after acknowledging its replacement"
    );
    let _ = pc.close();
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

// `p.TransportManager.publisher.pc.AddTransceiverFromKind(audio, recvonly)` with
// `transceiver.SetMid("0")`, whose receiver is returned: a client offers the publisher an
// audio section (see the header). The client's connection is returned to be closed.
async fn add_recvonly_audio_transceiver(
    p: &ParticipantImpl,
) -> (PeerConnection, Arc<dyn webrtc::RtpReceiver>) {
    let pc = new_pion_default_peer_connection();
    pc.add_transceiver_from_kind(
        RtpCodecType::Audio,
        Some(RtpTransceiverInit {
            direction: RtpTransceiverDirection::Sendonly,
        }),
    )
    .unwrap();
    let offer = pc.create_offer(None).unwrap();
    pc.set_local_description(offer.clone()).unwrap();
    // an offer before the migration is complete is held
    p.set_migrate_state(types::MigrateState::Complete);
    p.handle_offer(&livekit::SessionDescription {
        r#type: "offer".to_string(),
        sdp: offer.sdp,
        ..Default::default()
    })
    .unwrap();
    eventually_async(
        || {
            p.transport_manager
                .get_publisher_rtp_receiver("0")
                .is_some()
        },
        FIVE_SECONDS,
        TEN_MS,
    )
    .await;
    let receiver = p.transport_manager.get_publisher_rtp_receiver("0").unwrap();
    (pc, receiver)
}

fn previous_subscriber_sdp() -> (SessionDescription, SessionDescription) {
    let offerer = new_pion_default_peer_connection();
    let answerer = new_pion_default_peer_connection();

    offerer.create_data_channel("_reliable", None).unwrap();
    let offer = offerer.create_offer(None).unwrap();
    offerer.set_local_description(offer.clone()).unwrap();
    answerer.set_remote_description(offer.clone()).unwrap();
    let answer = answerer.create_answer().unwrap();
    let _ = offerer.close();
    let _ = answerer.close();
    (offer, answer)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_failed_media_bind_sends_no_unmatched_unpublish() {
    let p = new_participant_for_test("publisher");
    let (pc, receiver) = add_recvonly_audio_transceiver(&p).await;
    p.add_track(&livekit::AddTrackRequest {
        cid: "cid".to_string(),
        r#type: livekit::TrackType::Audio as i32,
        ..Default::default()
    });

    let (track, _, _, _) = p.media_track_received(new_unbound_audio_track(&receiver), receiver);
    assert!(track.is_none());

    let tl = fakes::downcast::<FakeParticipantTelemetryListener>(p.get_telemetry_listener());
    eventually_async(
        || tl.on_track_unpublished_call_count() > 0,
        StdDuration::from_secs(2),
        TEN_MS,
    )
    .await;
    assert_eq!(0, tl.on_track_published_call_count());
    for i in 0..tl.on_track_unpublished_call_count() {
        let (_, _, ti, was_published, should_send_event) = tl.on_track_unpublished_args_for_call(i);
        assert!(
            !was_published,
            "track_unpublished reported for {}, which was never announced as published",
            ti.sid
        );
        assert!(
            !should_send_event,
            "track_unpublished event sent for {}, which was never announced as published",
            ti.sid
        );
    }
    let _ = pc.close();
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_failed_migrated_media_bind_clears_pending_track() {
    let p = new_participant_for_test("publisher");
    let (pc, receiver) = add_recvonly_audio_transceiver(&p).await;

    const SID: &str = "TR_migrated";
    let (prev_offer, prev_answer) = previous_subscriber_sdp();
    p.set_migrate_info(
        Some(&prev_offer),
        Some(&prev_answer),
        &[livekit::TrackPublishedResponse {
            cid: "cid".to_string(),
            track: Some(livekit::TrackInfo {
                sid: SID.to_string(),
                r#type: livekit::TrackType::Audio as i32,
                ..Default::default()
            }),
        }],
        &[],
        &[],
        &[],
    );
    assert!(p.has_pending_migrated_track());

    let (track, _, _, _) = p.media_track_received(new_unbound_audio_track(&receiver), receiver);
    assert!(track.is_none());

    let tl = fakes::downcast::<FakeParticipantTelemetryListener>(p.get_telemetry_listener());
    eventually_async(
        || tl.on_track_unpublished_call_count() > 0,
        StdDuration::from_secs(2),
        TEN_MS,
    )
    .await;
    // the previous node announced the migrated track, so its end is reported, but it was
    // not counted as published on this node
    let (_, _, ti, was_published, should_send_event) = tl.on_track_unpublished_args_for_call(0);
    assert_eq!(SID, ti.sid);
    assert!(!was_published);
    assert!(should_send_event);

    for ti in p.to_proto().tracks {
        assert_ne!(
            SID, ti.sid,
            "closed migrated track still advertised in participant info"
        );
    }
    assert!(!p.has_pending_migrated_track());
    let _ = pc.close();
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

// ---- helpers of this file, new

// A node of its own, as a pion connection has sockets of its own.
fn new_node() -> Node {
    Node::new(NodeConfig::default()).unwrap()
}

// `webrtc.NewAPI(webrtc.WithMediaEngine(me)).NewPeerConnection(webrtc.Configuration{})`, on a
// node of its own.
fn new_peer_connection_with(me: MediaEngine) -> PeerConnection {
    PeerConnection::new(
        &new_node(),
        Configuration {
            media_engine: me,
            ..Default::default()
        },
    )
    .unwrap()
}

// `webrtc.NewPeerConnection(webrtc.Configuration{})`: pion's default codecs (see the header).
fn new_pion_default_peer_connection() -> PeerConnection {
    let codecs: Vec<livekit::Codec> = pion_default_codecs()
        .into_iter()
        .map(|mime_type| livekit::Codec {
            mime: mime_type.as_str().to_string(),
            ..Default::default()
        })
        .collect();
    new_peer_connection_with(
        create_media_engine(&codecs, &DirectionConfig::default(), false).unwrap(),
    )
}

// The codecs of pion's `RegisterDefaultCodecs` that `create_media_engine` registers, in pion's
// order (G722 is not among them).
fn pion_default_codecs() -> Vec<mime::MimeType> {
    vec![
        mime::MimeType::Opus,
        mime::MimeType::Pcmu,
        mime::MimeType::Pcma,
        mime::MimeType::Vp8,
        mime::MimeType::Vp9,
        mime::MimeType::H264,
        mime::MimeType::Av1,
        mime::MimeType::H265,
        mime::MimeType::Rtx,
    ]
}

// pion's offer of a sender with these encodings: its SSRCs left out, the rids of the layers and
// `a=simulcast` added to its (one) media section, as pion writes them.
fn as_simulcast_offer(offer: &SessionDescription, rids: &[&str]) -> SessionDescription {
    let mut sdp = String::new();
    for line in offer.sdp.lines() {
        if !line.starts_with("a=ssrc") {
            sdp.push_str(line);
            sdp.push_str("\r\n");
        }
    }
    for rid in rids {
        sdp.push_str(&format!("a=rid:{rid} send\r\n"));
    }
    sdp.push_str(&format!("a=simulcast:send {}\r\n", rids.join(";")));
    SessionDescription {
        r#type: SdpType::Offer,
        sdp,
    }
}

// `webrtc.NewTrackLocalStaticRTP(capability, id, streamID, webrtc.WithRTPStreamID(rid))`: binds
// to the first codec it is offered whose MIME type is its own.
struct StaticTrack {
    capability: RtpCodecCapability,
    id: String,
    stream_id: String,
    rid: String,
}

impl StaticTrack {
    fn new(
        capability: RtpCodecCapability,
        id: &str,
        stream_id: &str,
        rid: &str,
    ) -> Arc<StaticTrack> {
        Arc::new(StaticTrack {
            capability,
            id: id.to_string(),
            stream_id: stream_id.to_string(),
            rid: rid.to_string(),
        })
    }
}

impl webrtc::TrackLocal for StaticTrack {
    fn bind(&self, t: Arc<dyn TrackLocalContext>) -> Result<RtpCodecParameters, webrtc::Error> {
        t.codec_parameters()
            .into_iter()
            .find(|c| {
                c.rtp_codec_capability
                    .mime_type
                    .eq_ignore_ascii_case(&self.capability.mime_type)
            })
            .ok_or(webrtc::Error::UnsupportedCodec)
    }

    fn unbind(&self, _t: Arc<dyn TrackLocalContext>) -> Result<(), webrtc::Error> {
        Ok(())
    }

    fn id(&self) -> String {
        self.id.clone()
    }

    fn rid(&self) -> String {
        self.rid.clone()
    }

    fn stream_id(&self) -> String {
        self.stream_id.clone()
    }

    fn kind(&self) -> RtpCodecType {
        if mime::is_mime_type_string_audio(&self.capability.mime_type) {
            RtpCodecType::Audio
        } else {
            RtpCodecType::Video
        }
    }
}

// `p.params.Sink.(*routingfakes.FakeMessageSink)`
pub(in crate::rtc) fn fake_sink(p: &ParticipantImpl) -> Arc<FakeMessageSink> {
    fakes::downcast::<FakeMessageSink>(p.params.sink.clone().unwrap())
}

// `p.listener().(*typesfakes.FakeLocalParticipantListener)`
fn fake_listener(p: &ParticipantImpl) -> Arc<FakeLocalParticipantListener> {
    fakes::downcast::<FakeLocalParticipantListener>(p.listener())
}

// `msg.(*livekit.SignalResponse)`
pub(in crate::rtc) fn signal_response(msg: Message) -> livekit::SignalResponse {
    match msg {
        Message::SignalResponse(res) => *res,
        msg => panic!("not a SignalResponse: {msg:?}"),
    }
}

// what a `*livekit.SignalResponse` carries, `None` for another message
fn response_message(msg: &Message) -> Option<&livekit::signal_response::Message> {
    match msg {
        Message::SignalResponse(res) => res.message.as_ref(),
        _ => None,
    }
}

// `&livekit.AddTrackRequest{Cid: cid, Name: name, Type: livekit.TrackType_VIDEO}`
fn add_track_request(cid: &str, name: &str) -> livekit::AddTrackRequest {
    livekit::AddTrackRequest {
        cid: cid.to_string(),
        name: name.to_string(),
        r#type: livekit::TrackType::Video as i32,
        ..Default::default()
    }
}

// `p.pendingTracks[cid].trackInfos`
fn pending_track_infos(p: &ParticipantImpl, cid: &str) -> Vec<livekit::TrackInfo> {
    p.pending_tracks_lock.read().pending_tracks[cid]
        .track_infos
        .clone()
}

// `p.pendingTracks[cid] != nil`
fn has_pending_track(p: &ParticipantImpl, cid: &str) -> bool {
    p.pending_tracks_lock
        .read()
        .pending_tracks
        .contains_key(cid)
}

// `len(p.pendingTracks)`
fn num_pending_tracks(p: &ParticipantImpl) -> usize {
    p.pending_tracks_lock.read().pending_tracks.len()
}

// New for Musivum: when the worker of the sender reports panics, the process goes on, and the
// client is asked to come back with a new session. The panic is that of a subscribed track
// without a down track, which the original dereferences.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_panic_of_the_sender_report_worker_ends_the_session() {
    let p = new_participant_for_test_with_opts(
        "alice",
        Some(ParticipantOpts {
            protocol_version: types::ProtocolVersion(16),
            ..Default::default()
        }),
    );
    let helper = fakes::downcast::<FakeLocalParticipantHelper>(p.helper());
    helper.resolve_media_track_calls(|_, track_id| {
        let st = Arc::new(FakeSubscribedTrack::default());
        st.id_returns(track_id.clone());
        let track = Arc::new(FakeMediaTrack::default());
        track.add_subscriber_returns(Ok(Some(st)));
        types::MediaResolverResult {
            track: Some(track),
            has_permission: true,
            publisher_id: "PA_bob".into(),
            publisher_identity: "bob".into(),
            ..Default::default()
        }
    });
    p.subscription_manager
        .subscribe_to_track(&"TR_bob".into(), true);
    assert_eq!(1, p.subscription_manager.get_subscribed_tracks().len());
    let sink = fakes::downcast::<FakeMessageSink>(p.get_response_sink().unwrap());

    ParticipantImpl::subscriber_rtcp_worker(Arc::downgrade(&p), p.get_logger()).await;

    assert!(p.is_closed());
    assert!(p.is_disconnected());
    assert_eq!(
        types::ParticipantCloseReason::WorkerPanicked,
        p.close_reason()
    );
    let leave = (0..sink.write_message_call_count())
        .find_map(|i| match sink.write_message_args_for_call(i) {
            routing::Message::SignalResponse(res) => match res.message {
                Some(livekit::signal_response::Message::Leave(leave)) => Some(leave),
                _ => None,
            },
            _ => None,
        })
        .expect("the client is told to leave");
    assert_eq!(livekit::leave_request::Action::Reconnect, leave.action());
    assert_eq!(livekit::DisconnectReason::StateMismatch, leave.reason());
}

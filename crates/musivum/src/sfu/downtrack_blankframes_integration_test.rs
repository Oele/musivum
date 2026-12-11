// Ported from LiveKit, pkg/sfu/downtrack_blankframes_integration_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The file is a module of downtrack.rs, compiled for
// tests only, and takes the harness of `downtrack_downstream_integration_test.rs` (see its
// header for how a down track is bound without pion's virtual network): the down track is
// made with its own parameters, as in the original, and bound with a context whose write
// stream is the far side that `captureTrack` reads. The two cases, which the original runs
// as sub-tests, are a loop whose assertions name the case. `require.Never` is written out
// at the end of the file. The pacer is stopped at the end of each case, where the original
// has `t.Cleanup(p.Stop)`.

use std::sync::{Arc, Weak};
use std::time::{Duration as StdDuration, Instant};

use bytes::Bytes;

use super::downtrack_downstream_integration_test::{
    MediaEngineConfig, PacketCapture, new_buffer_factory, new_context, new_fake_track_receiver,
    new_null_bwe, new_transceiver, vp8_codec_params,
};
use super::{DownTrack, DownTrackParams, VP8_KEY_FRAME_8X8};
use crate::mediatransportutil::codec;
use crate::protocol::livekit;
use crate::protocol::logger;
use crate::sfu::buffer;
use crate::sfu::pacer;
use crate::sfu::testutils;
use crate::sfu::{DownTrackListener, FakeDownTrackListener, RtxBudgetConfig, TrackReceiver};
use crate::testutils::eventually_async;

const TICK: StdDuration = StdDuration::from_millis(20);

// TestDownTrackBlankVideoFramesOnClose closes a video DownTrack with flush and
// checks on the wire whether the subscriber receives blank key frames.
#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_blank_video_frames_on_close() {
    for (name, disabled) in [("sent by default", false), ("not sent when disabled", true)] {
        let factory = new_buffer_factory();
        let p = pacer::PassThrough::new(logger::get_logger(), new_null_bwe());

        let me_cfg = MediaEngineConfig {
            video: true,
            ..Default::default()
        };
        // captureTrack(sub): what arrives at the subscriber
        let capture = Arc::new(PacketCapture::default());

        let rcv = new_fake_track_receiver(&vp8_codec_params());
        let receiver: Arc<dyn TrackReceiver> = rcv.clone();
        let listener = Arc::new(FakeDownTrackListener::default());
        let weak_listener = Arc::downgrade(&listener);
        let weak_listener: Weak<dyn DownTrackListener> = weak_listener;
        let dt = DownTrack::new(DownTrackParams {
            codecs: vec![vp8_codec_params()],
            bindable_codecs: Vec::new(),
            is_encrypted: false,
            source: livekit::TrackSource::Unknown,
            receiver,
            buffer_factory: factory.clone(),
            sub_id: "fake-sub".into(),
            stream_id: "fake-stream".to_string(),
            max_track: 500,
            playout_delay_limit: None,
            pacer: p.clone(),
            logger: logger::get_logger(),
            trailer: Bytes::new(),
            rtcp_writer: None,
            disable_sender_report_pass_through: false,
            supports_codec_change: false,
            strip_packet_trailer: false,
            disable_blank_video_frames: disabled,
            enable_start_at_desired_quality: false,
            rtx_budget: RtxBudgetConfig::default(),
            enable_flex_fec: false,
            on_fec_sent: None,
            listener: weak_listener,
        })
        .unwrap_or_else(|err| panic!("{name}: {err}"));

        let tr = new_transceiver(me_cfg);
        dt.set_transceiver(tr.clone());

        // vnettest.SignalPair: the connection binds the track when the negotiation is done
        dt.bind(new_context(me_cfg, &capture))
            .unwrap_or_else(|err| panic!("{name}: {err}"));
        dt.set_connected();
        // downtrack did not become writable
        eventually_async(
            || dt.is_writable_for_test(),
            StdDuration::from_secs(10),
            TICK,
        )
        .await;
        dt.force_forward_layer_for_test(buffer::VideoLayer {
            spatial: 0,
            temporal: 0,
        });

        const NUM_FRAMES: usize = 5;
        for i in 0..NUM_FRAMES {
            let ep = testutils::get_test_ext_packet_vp8(
                &testutils::TestExtPacketParams {
                    sequence_number: (6000 + i) as u16,
                    timestamp: (270000 + i * 3000) as u32,
                    ssrc: 0x44444444,
                    payload_type: 96,
                    payload_size: 100,
                    is_key_frame: true,
                    marker: true,
                    ..Default::default()
                },
                &codec::Vp8 {
                    first_byte: 0x10,
                    s: true,
                    picture_id: (i + 1) as u16,
                    is_key_frame: true,
                    ..Default::default()
                },
            )
            .unwrap_or_else(|err| panic!("{name}: {err}"));
            assert_eq!(
                1,
                dt.write_rtp(&ep, 0),
                "{name}: frame {i} should be forwarded"
            );
        }
        // expected all forwarded media packets to arrive
        eventually_async(
            || capture.count() >= NUM_FRAMES,
            StdDuration::from_secs(10),
            TICK,
        )
        .await;

        dt.close_with_flush(true, true);

        let blank_frames = || {
            let mut n = 0;
            for pkt in capture.all() {
                if pkt
                    .payload
                    .windows(VP8_KEY_FRAME_8X8.len())
                    .any(|w| w == VP8_KEY_FRAME_8X8)
                {
                    n += 1;
                }
            }
            n
        };
        if disabled {
            never_async(
                || blank_frames() > 0,
                StdDuration::from_millis(500),
                TICK,
                &format!("{name}: subscriber received blank frames"),
            )
            .await;
            assert_eq!(
                NUM_FRAMES,
                capture.count(),
                "{name}: only forwarded media should arrive"
            );
        } else {
            // subscriber did not receive blank frames
            eventually_async(|| blank_frames() > 0, StdDuration::from_secs(10), TICK).await;
        }

        pacer::Pacer::stop(&*p);
    }
}

// testify's `require.Never(t, condition, wait_for, tick, msg)`: tries the condition every
// `tick` for `wait_for` and fails as soon as it holds.
async fn never_async(
    mut condition: impl FnMut() -> bool,
    wait_for: StdDuration,
    tick: StdDuration,
    msg: &str,
) {
    let deadline = Instant::now() + wait_for;
    while Instant::now() < deadline {
        tokio::time::sleep(tick).await;
        assert!(!condition(), "{msg}");
    }
}

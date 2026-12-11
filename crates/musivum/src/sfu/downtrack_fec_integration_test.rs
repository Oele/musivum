// Ported from LiveKit, pkg/sfu/downtrack_fec_integration_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust, on the harness of
// downtrack_downstream_integration_test.rs in place of pion's virtual network and two peer
// connections (see its header): the down track is bound with the context the sender's
// connection would give it, whose codecs have FlexFEC-03 (payload type 118) and whose
// repair SSRC is set when both sides register the codec (`MediaEngineConfig.flex_fec`), and
// the far side records every packet on the wire, as `fecWireCapture` does before pion
// demultiplexes the repair stream. The SDP that the original checks for the repair stream
// (`a=ssrc-group:FEC-FR` in the sender's offer, `flexfec-03/90000` in the subscriber's
// answer) is not made here; the tests of the transport check it
// (`rtc/transport_fec_test.rs`). The repair SSRC is the context's, where the original reads
// it from the sender's parameters. `ReplaceTrack` of the resumed subscription is a bind of
// the new down track with a context of the same SSRCs, as pion's sender binds the new track
// with its own. The payload of a packet is `Bytes`, which the down track shares and cannot
// change, so `clear(ep.Packet.Payload)` after a write has nothing to check here. The
// subtests are a loop that carries the name in the assertion messages.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration as StdDuration;

use bytes::Bytes;

use super::downtrack_downstream_integration_test::{
    MediaEngineConfig, PacketCapture, TICK, distinctive_payload, new_buffer_factory, new_context,
    new_fake_track_receiver, new_null_bwe, new_transceiver, secs, vp8_codec_params,
};
use super::{DownTrack, DownTrackParams, OnFecSent};
use crate::go::time::Duration;
use crate::mediatransportutil::codec;
use crate::protocol::livekit;
use crate::protocol::logger;
use crate::sfu::buffer;
use crate::sfu::flexfec;
use crate::sfu::pacer;
use crate::sfu::testutils;
use crate::sfu::{DownTrackListener, FakeDownTrackListener, TrackReceiver};
use crate::testutils::eventually_async;

fn fec_disabled() -> Option<livekit::FecProtection> {
    Some(livekit::FecProtection::default())
}

fn fec_fixed(level: livekit::FecProtectionLevel) -> Option<livekit::FecProtection> {
    Some(livekit::FecProtection {
        mode: livekit::FecProtectionMode::FecModeFixed as i32,
        level: level as i32,
    })
}

struct Case {
    name: &'static str,
    enabled: bool,
    negotiated: bool,
    encrypted: bool,
    pacing: &'static str,
    level: Option<livekit::FecProtection>,
    protection_percent: u32,
    frame_packets: usize,
    frame_repairs: usize,
}

// The `sfu.NewDownTrack` of the original, with what the harness has the receiver for.
fn new_fec_down_track(
    p: Arc<dyn pacer::Pacer>,
    factory: &Arc<buffer::Factory>,
    listener: &Arc<FakeDownTrackListener>,
    enable_flex_fec: bool,
    is_encrypted: bool,
    on_fec_sent: Option<OnFecSent>,
) -> Arc<DownTrack> {
    let receiver: Arc<dyn TrackReceiver> = new_fake_track_receiver(&vp8_codec_params());
    let weak_listener: Weak<dyn DownTrackListener> = Arc::downgrade(listener) as _;
    DownTrack::new(DownTrackParams {
        codecs: vec![vp8_codec_params()],
        bindable_codecs: Vec::new(),
        is_encrypted,
        source: livekit::TrackSource::Unknown,
        receiver,
        buffer_factory: factory.clone(),
        sub_id: "fec-sub".into(),
        stream_id: "fec-stream".to_string(),
        max_track: 500,
        playout_delay_limit: None,
        pacer: p,
        logger: logger::get_logger(),
        trailer: Bytes::new(),
        rtcp_writer: None,
        disable_sender_report_pass_through: false,
        supports_codec_change: false,
        strip_packet_trailer: false,
        disable_blank_video_frames: false,
        enable_start_at_desired_quality: false,
        rtx_budget: Default::default(),
        enable_flex_fec,
        on_fec_sent,
        listener: weak_listener,
    })
    .expect("the down track is made")
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_flex_fec_on_wire() {
    use livekit::FecProtectionLevel::{FecLevelHigh, FecLevelLow, FecLevelMedium};
    #[rustfmt::skip]
    let cases = [
        ("pass through", true, true, false, "pass", fec_fixed(FecLevelMedium), 25, 20, 5),
        ("queued", true, true, false, "queue", fec_fixed(FecLevelMedium), 25, 20, 5),
        ("low", true, true, false, "queue", fec_fixed(FecLevelLow), 15, 20, 3),
        ("high", true, true, false, "leaky", fec_fixed(FecLevelHigh), 35, 20, 7),
        ("none", true, true, false, "pass", fec_disabled(), 0, 20, 0),
        ("default none", true, true, false, "pass", None, 0, 20, 0),
        ("paced encrypted", true, true, true, "leaky", fec_fixed(FecLevelMedium), 25, 20, 5),
        ("subscriber declines", true, false, false, "pass", fec_fixed(FecLevelHigh), 35, 20, 0),
        ("disabled", false, true, false, "pass", fec_fixed(FecLevelHigh), 35, 20, 0),
        ("single packet frames", true, true, false, "pass", fec_fixed(FecLevelLow), 15, 1, 1),
        ("small frames", true, true, false, "queue", fec_fixed(FecLevelLow), 15, 2, 1),
        ("large frames", true, true, false, "leaky", fec_fixed(FecLevelHigh), 35, 99, 35),
    ];
    for (
        name,
        enabled,
        negotiated,
        encrypted,
        pacing,
        level,
        protection_percent,
        frame_packets,
        frame_repairs,
    ) in cases
    {
        run_case(Case {
            name,
            enabled,
            negotiated,
            encrypted,
            pacing,
            level,
            protection_percent,
            frame_packets,
            frame_repairs,
        })
        .await;
    }
}

async fn run_case(tc: Case) {
    let name = tc.name;
    let factory = new_buffer_factory();
    let capture = Arc::new(PacketCapture::default());
    // both media engines have FlexFEC-03 only when the sender enables it and the
    // subscriber registers it
    let me_cfg = MediaEngineConfig {
        video: true,
        flex_fec: tc.enabled && tc.negotiated,
        ..Default::default()
    };
    let p: Arc<dyn pacer::Pacer> = match tc.pacing {
        "queue" => pacer::NoQueue::new(logger::get_logger(), new_null_bwe()),
        "leaky" => pacer::LeakyBucket::new(
            logger::get_logger(),
            new_null_bwe(),
            Duration::from_millis(1),
            10_000_000,
        ),
        _ => pacer::PassThrough::new(logger::get_logger(), new_null_bwe()),
    };
    let repairs_sent = Arc::new(AtomicUsize::new(0));
    let listener = Arc::new(FakeDownTrackListener::default());
    let mut dt = new_fec_down_track(
        p.clone(),
        &factory,
        &listener,
        tc.enabled,
        tc.encrypted,
        Some(Arc::new({
            let repairs_sent = repairs_sent.clone();
            move |n, _| {
                repairs_sent.fetch_add(n, Ordering::Relaxed);
            }
        })),
    );
    if let Some(level) = &tc.level {
        dt.set_fec_protection(Some(level));
    }
    let tr = new_transceiver(me_cfg);
    dt.set_transceiver(tr.clone());
    let ctx = new_context(me_cfg, &capture);
    dt.bind(ctx.clone()).expect("the down track binds");
    dt.set_connected();
    eventually_async(|| dt.is_writable_for_test(), secs(10), TICK).await;
    dt.force_forward_layer_for_test(buffer::VideoLayer {
        spatial: 0,
        temporal: 0,
    });

    let negotiated = tc.enabled && tc.negotiated;
    let fec_ssrc = ctx.ssrc_forward_error_correction();
    if negotiated {
        assert_ne!(0, fec_ssrc, "{name}");
    } else {
        assert_eq!(0, fec_ssrc, "{name}");
    }

    const FRAME_COUNT: usize = 2;
    let media_count = FRAME_COUNT * tc.frame_packets;
    let send_media = |dt: &DownTrack, start: usize, count: usize| {
        for i in start..start + count {
            let frame_index = i / tc.frame_packets;
            let mut ep = testutils::get_test_ext_packet_vp8(
                &testutils::TestExtPacketParams {
                    sequence_number: (6000 + i) as u16,
                    timestamp: (270000 + frame_index * 3000) as u32,
                    ssrc: 0x44444444,
                    payload_type: 96,
                    payload_size: 100 + i,
                    is_key_frame: true,
                    marker: i % tc.frame_packets == tc.frame_packets - 1,
                    ..Default::default()
                },
                &codec::Vp8 {
                    first_byte: 0x10,
                    s: i % tc.frame_packets == 0,
                    picture_id: (frame_index + 1) as u16,
                    is_key_frame: true,
                    ..Default::default()
                },
            )
            .expect("a VP8 packet");
            ep.packet.payload = Bytes::from(distinctive_payload(i as u8, 100 + i));
            assert_eq!(1, dt.write_rtp(&ep, 0), "{name}");
        }
    };
    send_media(&dt, 0, media_count);
    let mut expected = media_count;
    if negotiated {
        expected += FRAME_COUNT * tc.frame_repairs;
    }
    eventually_async(|| capture.count() >= expected, secs(10), TICK).await;
    assert_eq!(expected, capture.count(), "{name}");
    let packets = capture.all();
    let mut media = Vec::new();
    let mut repair = Vec::new();
    for packet in packets {
        if packet.ssrc == dt.ssrc() {
            media.push(packet);
        } else {
            assert_eq!(fec_ssrc, packet.ssrc, "{name}");
            assert_eq!(118, packet.payload_type, "{name}");
            repair.push(packet);
        }
    }
    assert_eq!(media_count, media.len(), "{name}");
    assert_eq!(repair.len(), repairs_sent.load(Ordering::Relaxed), "{name}");
    let repair_payload_bytes: usize = repair.iter().map(|packet| packet.payload.len()).sum();
    let stats = dt.get_track_stats().expect("the down track's statistics");
    assert_eq!(
        repair.len() as u32,
        stats.fec_packets,
        "{name}: account repairs on the down track"
    );
    assert_eq!(repair_payload_bytes as u64, stats.fec_bytes, "{name}");
    if !negotiated || tc.protection_percent == 0 {
        assert!(repair.is_empty(), "{name}");
        dt.close_with_flush(false, true);
        p.stop();
        return;
    }
    assert_eq!(FRAME_COUNT * tc.frame_repairs, repair.len(), "{name}");
    for i in 1..repair.len() {
        assert_eq!(
            repair[i - 1].sequence_number.wrapping_add(1),
            repair[i].sequence_number,
            "{name}"
        );
    }
    // Drop media from the first and last frames and recover from the actual wire
    // representation, including translated SSRC/PT/sequence and payload.
    let mut stored: HashMap<u16, Vec<u8>> = HashMap::new();
    for (i, packet) in media.iter().enumerate() {
        if i != 0 && i != media_count - 1 {
            stored.insert(packet.sequence_number, packet.marshal().unwrap());
        }
    }
    let mut decoder = flexfec::Decoder::new(fec_ssrc, dt.ssrc(), logger::get_logger());
    let mut recovered_packets: HashMap<u16, Vec<u8>> = HashMap::new();
    for packet in &repair {
        let recovered = {
            let lookup =
                |sn: u16, dst: &mut [u8]| -> Result<usize, flexfec::MediaPacketLookupError> {
                    let Some(raw) = stored.get(&sn) else {
                        return Err("dropped media".into());
                    };
                    let n = raw.len().min(dst.len());
                    dst[..n].copy_from_slice(&raw[..n]);
                    Ok(n)
                };
            decoder.decode_fec(packet, Some(&lookup))
        };
        for recovered in recovered {
            let raw = recovered.marshal().expect("the recovered packet marshals");
            recovered_packets.insert(recovered.sequence_number, raw.clone());
            stored.insert(recovered.sequence_number, raw);
        }
    }
    assert_eq!(2, recovered_packets.len(), "{name}");
    for lost in [&media[0], &media[media_count - 1]] {
        let want = lost.marshal().unwrap();
        assert_eq!(
            Some(&want),
            recovered_packets.get(&lost.sequence_number),
            "{name}"
        );
    }
    if tc.name == "pass through" {
        // Updating protection keeps the same negotiated repair stream.
        let mut sequence = repair[repair.len() - 1].sequence_number;
        let mut start = media_count;
        for (level, repairs_per_frame) in [
            (fec_fixed(livekit::FecProtectionLevel::FecLevelHigh), 7),
            (fec_disabled(), 0),
            (fec_fixed(livekit::FecProtectionLevel::FecLevelLow), 3),
        ] {
            let before = capture.count();
            dt.set_fec_protection(level.as_ref());
            send_media(&dt, start, media_count);
            start += media_count;
            let num_repair = FRAME_COUNT * repairs_per_frame;
            eventually_async(
                || capture.count() >= before + media_count + num_repair,
                StdDuration::from_secs(5),
                TICK,
            )
            .await;
            assert_eq!(before + media_count + num_repair, capture.count(), "{name}");
            for packet in &capture.all()[before..] {
                if packet.ssrc == fec_ssrc {
                    assert_eq!(sequence.wrapping_add(1), packet.sequence_number, "{name}");
                    sequence = packet.sequence_number;
                }
            }
        }

        // Resume a subscription on its cached transceiver, including the
        // repair sequence. The receiver's existing SRTP replay window must
        // accept every packet without another negotiation.
        dt.close_with_flush(false, false);
        let state = dt.get_state();
        assert_eq!(
            sequence.wrapping_add(1),
            state.fec_state.next_sequence_number,
            "{name}"
        );
        let next = new_fec_down_track(p.clone(), &factory, &listener, true, false, None);
        let weak_next = Arc::downgrade(&next);
        next.on_binding(move |res| {
            if res.is_ok()
                && let Some(next) = weak_next.upgrade()
            {
                next.seed_state(state.clone());
            }
        });
        next.set_transceiver(tr.clone());
        next.set_fec_protection(fec_fixed(livekit::FecProtectionLevel::FecLevelMedium).as_ref());
        // tr.Sender().ReplaceTrack(next): the sender binds the new track with its context
        next.bind(new_context(me_cfg, &capture))
            .expect("the new down track binds");
        dt = next;
        dt.set_connected();
        eventually_async(
            || dt.is_writable_for_test(),
            StdDuration::from_secs(5),
            TICK,
        )
        .await;
        dt.force_forward_layer_for_test(buffer::VideoLayer {
            spatial: 0,
            temporal: 0,
        });
        let before = capture.count();
        send_media(&dt, start, media_count);
        eventually_async(
            || capture.count() >= before + media_count + FRAME_COUNT * 5,
            StdDuration::from_secs(5),
            TICK,
        )
        .await;
        let mut repairs = 0;
        for packet in &capture.all()[before..] {
            if packet.ssrc == fec_ssrc {
                assert_eq!(sequence.wrapping_add(1), packet.sequence_number, "{name}");
                sequence = packet.sequence_number;
                repairs += 1;
            }
        }
        assert_eq!(FRAME_COUNT * 5, repairs, "{name}");
    }
    dt.close_with_flush(false, true);
    p.stop();
}

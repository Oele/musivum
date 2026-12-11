// Ported from LiveKit, pkg/sfu/downtrack_fec_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The original makes its down tracks as struct
// literals with only the fields a test needs; here they are made with `DownTrack::new` (the
// fake receiver of downtrack_downstream_integration_test.rs, whose layered bitrate is what
// `fecTrackReceiver` answers; a VP8 or, for "audio", an Opus codec), and the fields are set
// after that. The negotiated codecs, which the original sets on the down track, are handed
// to `bind_fec`, which is given them by its caller here (see downtrack_fec.rs). The stream
// allocator listener is the fake, set on the field as the original sets it, so that no
// gratuitous allocation is counted. A down track's forwarder is always there, so `bindFEC`
// sets the measurement layer of the new encoder to the forwarder's current layer, which is
// the invalid layer the encoder starts with as long as nothing is forwarded. The encoder's
// callback reaches the down track, whose statistics count the repairs as well. Subtests
// are loops that carry their names in the assertion messages; `require.Same` and
// `require.NotSame` compare the `Arc`s.

use std::sync::{Arc, Weak};

use super::super::downtrack_downstream_integration_test::{
    new_buffer_factory, new_fake_track_receiver, new_null_bwe, vp8_codec_params,
};
use super::*;
use crate::protocol::logger;
use crate::sfu::pacer;
use crate::sfu::{
    DownTrackListener, DownTrackParams, DownTrackStreamAllocatorListener, FakeDownTrackListener,
    FakeDownTrackStreamAllocatorListener, FakeTrackReceiver, TrackReceiver,
};
use crate::webrtc::rtp;

fn fec_disabled() -> livekit::FecProtection {
    livekit::FecProtection::default()
}

fn fec_fixed(level: i32) -> livekit::FecProtection {
    livekit::FecProtection {
        mode: livekit::FecProtectionMode::FecModeFixed as i32,
        level,
    }
}

const LOW: i32 = livekit::FecProtectionLevel::FecLevelLow as i32;
const MEDIUM: i32 = livekit::FecProtectionLevel::FecLevelMedium as i32;
const HIGH: i32 = livekit::FecProtectionLevel::FecLevelHigh as i32;
const UNSPECIFIED: i32 = livekit::FecProtectionLevel::FecLevelUnspecified as i32;

struct FecTrackContext {
    ssrc_fec: u32,
}

// The original embeds `webrtc.TrackLocalContext`, which is nil: only the SSRC of the
// repairs is there, which is all `bindFEC` reads. The rest answers nothing.
impl webrtc::TrackLocalContext for FecTrackContext {
    fn codec_parameters(&self) -> Vec<webrtc::RtpCodecParameters> {
        Vec::new()
    }

    fn header_extensions(&self) -> Vec<webrtc::RtpHeaderExtensionParameter> {
        Vec::new()
    }

    fn ssrc(&self) -> webrtc::Ssrc {
        0
    }

    fn ssrc_retransmission(&self) -> webrtc::Ssrc {
        0
    }

    fn ssrc_forward_error_correction(&self) -> webrtc::Ssrc {
        self.ssrc_fec
    }

    fn write_stream(&self) -> Arc<dyn webrtc::TrackLocalWriter> {
        Arc::new(DiscardWriter)
    }
}

struct DiscardWriter;

impl webrtc::TrackLocalWriter for DiscardWriter {
    fn write_rtp(&self, _header: &rtp::Header, _payload: &[u8]) -> Result<usize, webrtc::Error> {
        Ok(0)
    }
}

fn flex_fec_codec(payload_type: u8) -> webrtc::RtpCodecParameters {
    webrtc::RtpCodecParameters {
        rtp_codec_capability: webrtc::RtpCodecCapability {
            mime_type: webrtc::MIME_TYPE_FLEX_FEC03.to_string(),
            ..Default::default()
        },
        payload_type,
    }
}

// `Bitrates{{...}, {...}}`: the rows given, the rest zero.
fn bitrates(rows: &[&[i64]]) -> Bitrates {
    let mut brs = Bitrates::default();
    for (spatial, row) in rows.iter().enumerate() {
        brs[spatial][..row.len()].copy_from_slice(row);
    }
    brs
}

// A down track of the test, closed when it goes.
struct FecTestDownTrack {
    d: Arc<DownTrack>,
    receiver: Arc<FakeTrackReceiver>,
    _listener: Arc<FakeDownTrackListener>,
}

impl Drop for FecTestDownTrack {
    fn drop(&mut self) {
        self.d.close();
    }
}

fn new_fec_down_track(
    enable_flex_fec: bool,
    codec: webrtc::RtpCodecParameters,
    rates: Option<Bitrates>,
) -> FecTestDownTrack {
    let receiver = new_fake_track_receiver(&codec);
    if let Some(rates) = rates {
        // fecTrackReceiver
        receiver.get_layered_bitrate_returns((vec![0, 1], rates));
    }
    let listener = Arc::new(FakeDownTrackListener::default());
    let weak_listener: Weak<dyn DownTrackListener> = Arc::downgrade(&listener) as _;
    let track_receiver: Arc<dyn TrackReceiver> = receiver.clone();
    let d = DownTrack::new(DownTrackParams {
        codecs: vec![codec],
        bindable_codecs: Vec::new(),
        is_encrypted: false,
        source: livekit::TrackSource::Unknown,
        receiver: track_receiver,
        buffer_factory: new_buffer_factory(),
        sub_id: "fec-sub".into(),
        stream_id: "fec-stream".to_string(),
        max_track: 500,
        playout_delay_limit: None,
        pacer: pacer::PassThrough::new(logger::get_logger(), new_null_bwe()),
        logger: logger::get_logger(),
        trailer: Default::default(),
        rtcp_writer: None,
        disable_sender_report_pass_through: false,
        supports_codec_change: false,
        strip_packet_trailer: false,
        disable_blank_video_frames: false,
        enable_start_at_desired_quality: false,
        rtx_budget: Default::default(),
        enable_flex_fec,
        on_fec_sent: None,
        listener: weak_listener,
    })
    .expect("the down track is made");
    FecTestDownTrack {
        d,
        receiver,
        _listener: listener,
    }
}

fn opus_codec() -> webrtc::RtpCodecParameters {
    webrtc::RtpCodecParameters {
        rtp_codec_capability: webrtc::RtpCodecCapability {
            mime_type: webrtc::MIME_TYPE_OPUS.to_string(),
            clock_rate: 48000,
            channels: 2,
            ..Default::default()
        },
        payload_type: 111,
    }
}

fn set_stream_allocator_listener(
    d: &DownTrack,
    listener: &Arc<FakeDownTrackStreamAllocatorListener>,
) {
    let weak: Weak<dyn DownTrackStreamAllocatorListener> = Arc::downgrade(listener) as _;
    *d.stream_allocator_listener.write() = Some(weak);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_fec_negotiation_and_lifecycle() {
    let fec_codec = webrtc::RtpCodecParameters {
        rtp_codec_capability: webrtc::RtpCodecCapability {
            mime_type: "video/FLEXFEC-03".to_string(),
            clock_rate: 90000,
            ..Default::default()
        },
        payload_type: 118,
    };
    for name in ["enabled", "disabled", "audio", "no codec", "no ssrc"] {
        let codec = if name == "audio" {
            opus_codec()
        } else {
            vp8_codec_params()
        };
        let t = new_fec_down_track(name != "disabled", codec, None);
        let d = &t.d;
        let mut negotiated_codec_parameters = vec![fec_codec.clone()];
        let mut c = FecTrackContext { ssrc_fec: 456 };
        match name {
            "no codec" => negotiated_codec_parameters.clear(),
            "no ssrc" => c.ssrc_fec = 0,
            _ => {}
        }
        d.set_fec_protection(Some(&fec_fixed(MEDIUM)));
        d.bind_fec(&c, &negotiated_codec_parameters);
        if name != "enabled" {
            assert!(d.fec_encoder.load().is_none(), "{name}");
            continue;
        }
        let old = d.fec_encoder.load().expect("an encoder");
        let mut p = rtp::Header {
            version: 2,
            ssrc: 123,
            payload_type: 96,
            ..Default::default()
        };
        let mut last_sequence_number = 0u16;
        for i in 0..5 {
            p.sequence_number = p.sequence_number.wrapping_add(1);
            p.marker = i == 4;
            let repair = old.encode(&p, &[1, 2, 3], false);
            if i == 4 {
                assert_eq!(1, repair.len());
                assert_eq!(456, repair[0].ssrc);
                assert_eq!(118, repair[0].payload_type, "use negotiated PT");
                last_sequence_number = repair[0].sequence_number;
            }
        }
        d.bind_fec(&c, &negotiated_codec_parameters);
        assert!(!Arc::ptr_eq(&old, &d.fec_encoder.load().unwrap()));
        for i in 0..5 {
            p.sequence_number = p.sequence_number.wrapping_add(1);
            p.marker = i == 4;
            assert!(
                old.encode(&p, &[1, 2, 3], false).is_empty(),
                "old queued writes cannot generate repair"
            );
            for repair in d.fec_encoder.load().unwrap().encode(&p, &[1, 2, 3], false) {
                assert_eq!(
                    last_sequence_number.wrapping_add(1),
                    repair.sequence_number,
                    "reusing an SSRC must preserve repair sequencing"
                );
            }
        }
        d.close_fec();
        assert!(d.fec_encoder.load().is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_fec_bandwidth_reservation() {
    let rates = bitrates(&[&[100_000, 200_000], &[300_000, 600_000]]);
    let t = new_fec_down_track(false, vp8_codec_params(), Some(rates));
    let d = &t.d;
    let (_, got) = d.get_layered_bitrate_with_fec();
    assert_eq!(rates, got);
    d.set_fec_protection(Some(&fec_fixed(MEDIUM)));
    let encoder = Arc::new(flexfec::Encoder::new(115, 456, None));
    encoder.set_protection_percent(25);
    d.fec_encoder.store(Some(encoder));
    let (layers, got) = d.get_layered_bitrate_with_fec();
    assert_eq!(vec![0, 1], layers);
    assert_eq!(125_000, got[0][0]);
    assert_eq!(750_000, got[1][1]);
    let (_, unchanged) = t.receiver.get_layered_bitrate();
    assert_eq!(
        rates, unchanged,
        "do not mutate shared upstream bitrate estimates"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_fec_skipped_while_disabled() {
    let t = new_fec_down_track(true, vp8_codec_params(), None);
    let d = &t.d;
    d.bind_fec(&FecTrackContext { ssrc_fec: 456 }, &[flex_fec_codec(115)]);
    assert!(d.fec_encoder.load().is_some());
    assert!(
        d.get_active_fec_encoder().is_none(),
        "negotiated FEC defaults to disabled and skips the encoder"
    );
    d.set_fec_protection(Some(&livekit::FecProtection {
        mode: livekit::FecProtectionMode::FecModeAdaptive as i32,
        ..Default::default()
    }));
    assert!(
        Arc::ptr_eq(
            &d.fec_encoder.load().unwrap(),
            &d.get_active_fec_encoder().unwrap()
        ),
        "adaptive protection tracks media before loss is reported"
    );
    d.set_fec_protection(Some(&fec_fixed(LOW)));
    assert!(Arc::ptr_eq(
        &d.fec_encoder.load().unwrap(),
        &d.get_active_fec_encoder().unwrap()
    ));
    d.set_fec_protection(Some(&fec_disabled()));
    assert!(d.get_active_fec_encoder().is_none());
    d.close_fec();
    assert!(d.get_active_fec_encoder().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_fec_measured_bandwidth_reservation() {
    let listener = Arc::new(FakeDownTrackStreamAllocatorListener::default());
    let t = new_fec_down_track(
        true,
        vp8_codec_params(),
        Some(bitrates(&[&[100_000], &[300_000]])),
    );
    let d = &t.d;
    set_stream_allocator_listener(d, &listener);
    d.set_fec_protection(Some(&fec_fixed(LOW)));
    d.bind_fec(&FecTrackContext { ssrc_fec: 456 }, &[flex_fec_codec(115)]);
    let e = d.fec_encoder.load().unwrap();
    let (_, rates) = d.get_layered_bitrate_with_fec();
    assert_eq!(115_000, rates[0][0]);
    assert_eq!(345_000, rates[1][0]);
    // forwarding the low layer, whose one-packet frames each get a repair
    e.set_measurement_layer(0);
    let mut p = rtp::Header {
        version: 2,
        ssrc: 123,
        payload_type: 96,
        marker: true,
        ..Default::default()
    };
    for _ in 0..2 {
        p.sequence_number = p.sequence_number.wrapping_add(1);
        let repairs = e.encode(&p, &[0u8; 100], false);
        assert_eq!(1, repairs.len());
        e.record_sent(1, repairs[0].payload.len(), repairs[0].marshal_size());
    }
    let (_, rates) = d.get_layered_bitrate_with_fec();
    assert_eq!(
        218_000, rates[0][0],
        "reserve actual small-frame overhead, including RTP/FEC headers"
    );
    assert_eq!(
        345_000, rates[1][0],
        "do not apply the low layer's overhead to a layer that was not measured"
    );
    assert_eq!(
        1,
        listener.on_subscription_changed_call_count(),
        "reallocate on an overhead change, not on every repair"
    );
    // switching to the high layer restarts the measurement there
    e.set_measurement_layer(1);
    d.maybe_notify_fec_overhead(&e);
    let (_, rates) = d.get_layered_bitrate_with_fec();
    assert_eq!(115_000, rates[0][0]);
    assert_eq!(345_000, rates[1][0]);
    assert_eq!(2, listener.on_subscription_changed_call_count());
    d.set_fec_protection(Some(&fec_disabled()));
    let (_, rates) = d.get_layered_bitrate_with_fec();
    assert_eq!(100_000, rates[0][0]);
    assert_eq!(300_000, rates[1][0]);
    assert_eq!(3, listener.on_subscription_changed_call_count());
    d.close_fec();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_fec_overhead_notify_hysteresis() {
    for (from, to, changed) in [
        (15, 15, false),
        (15, 16, false),
        (15, 19, false),
        (19, 15, false),
        (15, 20, true),
        (20, 15, true),
        (0, 1, true),
        (1, 0, true),
        (0, 0, false),
    ] {
        assert_eq!(changed, fec_overhead_changed(from, to), "{from} -> {to}");
    }

    let listener = Arc::new(FakeDownTrackStreamAllocatorListener::default());
    let t = new_fec_down_track(false, vp8_codec_params(), None);
    let d = &t.d;
    set_stream_allocator_listener(d, &listener);
    let e = Arc::new(flexfec::Encoder::new(115, 456, None));
    e.set_protection_percent(15);
    d.fec_encoder.store(Some(e.clone()));
    d.set_fec_notified_overhead(e.overhead());
    d.maybe_notify_fec_overhead(&e);
    assert_eq!(
        0,
        listener.on_subscription_changed_call_count(),
        "an unchanged overhead does not reallocate"
    );
    e.set_protection_percent(18);
    d.maybe_notify_fec_overhead(&e);
    assert_eq!(
        0,
        listener.on_subscription_changed_call_count(),
        "a small change does not reallocate"
    );
    e.set_protection_percent(20);
    d.maybe_notify_fec_overhead(&e);
    assert_eq!(
        1,
        listener.on_subscription_changed_call_count(),
        "changes accumulate against the last notified overhead"
    );
    e.set_measurement_layer(0);
    d.maybe_notify_fec_overhead(&e);
    assert_eq!(
        2,
        listener.on_subscription_changed_call_count(),
        "a new measured layer changes the reservation shape"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_fec_protection_changes() {
    let t = new_fec_down_track(true, vp8_codec_params(), Some(bitrates(&[&[100_000]])));
    let d = &t.d;
    let negotiated_codec_parameters = [flex_fec_codec(115)];
    // Cached settings can arrive before Pion binds the track.
    d.set_fec_protection(Some(&fec_fixed(MEDIUM)));
    d.bind_fec(
        &FecTrackContext { ssrc_fec: 456 },
        &negotiated_codec_parameters,
    );
    let encoder = d.fec_encoder.load().expect("an encoder");
    let (_, rates) = d.get_layered_bitrate_with_fec();
    assert_eq!(125_000, rates[0][0]);
    let mut p = rtp::Header {
        version: 2,
        ssrc: 123,
        payload_type: 96,
        ..Default::default()
    };
    let mut send = || {
        let mut count = 0;
        for i in 0..20 {
            p.sequence_number = p.sequence_number.wrapping_add(1);
            p.marker = i == 19;
            count += d
                .fec_encoder
                .load()
                .unwrap()
                .encode(&p, &[1, 2, 3], false)
                .len();
        }
        count as i64
    };
    assert_eq!(5, send());
    for (level, percent) in [
        (Some(fec_disabled()), 0i64),
        (Some(fec_fixed(LOW)), 15),
        (Some(fec_fixed(MEDIUM)), 25),
        (Some(fec_fixed(HIGH)), 35),
        (None, 0),
        (
            Some(livekit::FecProtection {
                mode: -1,
                level: HIGH,
            }),
            0,
        ),
        (
            Some(livekit::FecProtection {
                mode: 99,
                level: HIGH,
            }),
            0,
        ),
        // an unspecified or unknown level is the server default, low
        (Some(fec_fixed(UNSPECIFIED)), 15),
        (Some(fec_fixed(99)), 15),
        // without receiver reports, adaptive protection is off and minimum
        // protection is at its floor
        (
            Some(livekit::FecProtection {
                mode: livekit::FecProtectionMode::FecModeAdaptive as i32,
                level: HIGH,
            }),
            0,
        ),
        (
            Some(livekit::FecProtection {
                mode: livekit::FecProtectionMode::FecModeMinimum as i32,
                level: MEDIUM,
            }),
            25,
        ),
    ] {
        d.set_fec_protection(level.as_ref());
        assert!(
            Arc::ptr_eq(&encoder, &d.fec_encoder.load().unwrap()),
            "updates do not rebind or reset repair sequencing"
        );
        let (_, rates) = d.get_layered_bitrate_with_fec();
        assert_eq!(100_000 + 1000 * percent, rates[0][0], "{level:?}");
        assert_eq!(percent / 5, send(), "{level:?}");
    }
    d.close_fec();
    d.set_fec_protection(Some(&fec_fixed(HIGH)));
    d.bind_fec(
        &FecTrackContext { ssrc_fec: 456 },
        &negotiated_codec_parameters,
    );
    assert!(!Arc::ptr_eq(&encoder, &d.fec_encoder.load().unwrap()));
    assert_eq!(7, send(), "rebind retains the subscriber's preset");
}

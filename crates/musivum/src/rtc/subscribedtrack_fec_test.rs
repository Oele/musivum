// Ported from LiveKit, pkg/rtc/subscribedtrack_fec_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The original makes the subscribed track by hand around
// a down track of its own (with a fake listener); here it is made by `SubscribedTrack::new`
// from the helpers of wrappedreceiver_test.rs, with FlexFEC on in the subscriber's direction,
// and its down track is the one the original makes: VP8 on a fake receiver of one layer at
// 100 kbps, bound with a context of the negotiated FlexFEC-03 codec and a repair SSRC. A
// down track only tells the subscribed track that it is bound when a subscriber asks it to
// (`on_binding`), so the subscribed track has no settings until a test gives it some, as
// there. `sub.debouncer = func(f func()) { pending = f }` is a debouncer that waits an hour,
// and `pending()` the call of what it would run, `applySettings` (`update_video_layer`); the
// debouncer has nothing that says that something waits in it, so `require.NotNil(t,
// pending)` is an assertion that the newer settings were stored. The goroutines are
// blocking tasks. Unknown enum values are the `i32`s that prost keeps.

use std::sync::Arc;

use super::super::*;
use super::merge_subscriber_settings;
use crate::go::time::Duration;
use crate::protocol::logger;
use crate::rtc::subscriptionmanager::MediaTrackSubscription;
use crate::rtc::wrappedreceiver::wrappedreceiver_test::*;
use crate::rtc::{FlexFecDirectionConfig, types};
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
const ADAPTIVE: i32 = livekit::FecProtectionMode::FecModeAdaptive as i32;
const MINIMUM: i32 = livekit::FecProtectionMode::FecModeMinimum as i32;

#[test]
fn test_subscriber_fec_settings() {
    assert!(
        merge_subscriber_settings(None, &livekit::UpdateTrackSettings::default())
            .fec
            .is_none()
    );
    for (requested, want) in [
        (fec_disabled(), fec_disabled()),
        (fec_fixed(LOW), fec_fixed(LOW)),
        (fec_fixed(MEDIUM), fec_fixed(MEDIUM)),
        (fec_fixed(HIGH), fec_fixed(HIGH)),
        (
            livekit::FecProtection {
                mode: ADAPTIVE,
                ..Default::default()
            },
            livekit::FecProtection {
                mode: ADAPTIVE,
                ..Default::default()
            },
        ),
        (
            livekit::FecProtection {
                mode: MINIMUM,
                level: HIGH,
            },
            livekit::FecProtection {
                mode: MINIMUM,
                level: HIGH,
            },
        ),
        // unknown modes and levels are kept as sent, the DownTrack interprets them
        (
            livekit::FecProtection {
                mode: -1,
                level: LOW,
            },
            livekit::FecProtection {
                mode: -1,
                level: LOW,
            },
        ),
        (
            livekit::FecProtection {
                mode: 99,
                ..Default::default()
            },
            livekit::FecProtection {
                mode: 99,
                ..Default::default()
            },
        ),
        (fec_fixed(99), fec_fixed(99)),
    ] {
        let requested = livekit::UpdateTrackSettings {
            fec: Some(requested),
            ..Default::default()
        };
        let original = requested.fec.clone();
        let cached = merge_subscriber_settings(None, &requested);
        assert!(cached.fec.is_some());
        assert_eq!(
            Some(&want),
            cached.fec.as_ref(),
            "got {:?}, want {want:?}",
            cached.fec
        );
        assert_eq!(
            original, requested.fec,
            "do not change caller-owned messages"
        );
        let legacy_update = livekit::UpdateTrackSettings {
            disabled: true,
            width: 640,
            ..Default::default()
        };
        let mut merged = merge_subscriber_settings(Some(&cached), &legacy_update);
        assert!(merged.disabled);
        assert_eq!(640, merged.width);
        assert_eq!(cached.fec, merged.fec);
        assert!(legacy_update.fec.is_none());
        merged.fec.as_mut().unwrap().level = 42;
        assert_eq!(
            Some(&want),
            cached.fec.as_ref(),
            "cached option must not alias later settings"
        );
    }
}

#[test]
fn test_subscriber_fec_persists_across_resubscription() {
    let sub =
        MediaTrackSubscription::new("subscriber".into(), "track".into(), logger::get_logger());
    sub.set_settings(&livekit::UpdateTrackSettings {
        fec: Some(fec_fixed(MEDIUM)),
        ..Default::default()
    });
    let first = Arc::new(types::FakeSubscribedTrack::default());
    sub.set_subscribed_track(Some(first.clone()));
    let (got, immediate) = first.update_subscriber_settings_args_for_call(0);
    assert_eq!(Some(fec_fixed(MEDIUM)), got.fec);
    assert!(immediate);
    sub.set_settings(&livekit::UpdateTrackSettings {
        width: 640,
        height: 360,
        ..Default::default()
    });
    let (got, immediate) = first.update_subscriber_settings_args_for_call(1);
    assert_eq!(Some(fec_fixed(MEDIUM)), got.fec);
    assert!(!immediate);
    sub.set_settings(&livekit::UpdateTrackSettings {
        fec: Some(fec_disabled()),
        ..Default::default()
    });
    sub.set_settings(&livekit::UpdateTrackSettings {
        quality: livekit::VideoQuality::High as i32,
        ..Default::default()
    });
    sub.set_subscribed_track(None);
    let second = Arc::new(types::FakeSubscribedTrack::default());
    sub.set_subscribed_track(Some(second.clone()));
    let (got, immediate) = second.update_subscriber_settings_args_for_call(0);
    assert!(got.fec.is_some());
    assert_eq!(
        Some(fec_disabled()),
        got.fec,
        "explicit off must survive resubscription and quality updates"
    );
    assert!(immediate);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscriber_fec_applies_to_down_track() {
    let (sub, _) = new_subscriber_fec_test_track();
    let dt = sub.dt();
    for (level, want) in [
        (None, 100_000),
        (Some(fec_fixed(MEDIUM)), 125_000),
        (None, 125_000),
        (Some(fec_disabled()), 100_000),
        (None, 100_000),
        (Some(fec_fixed(LOW)), 115_000),
        (Some(fec_fixed(HIGH)), 135_000),
        (
            Some(livekit::FecProtection {
                mode: 99,
                level: HIGH,
            }),
            100_000,
        ),
        (
            Some(livekit::FecProtection {
                mode: MINIMUM,
                ..Default::default()
            }),
            115_000,
        ),
        (None, 115_000),
        (
            Some(livekit::FecProtection {
                mode: ADAPTIVE,
                ..Default::default()
            }),
            100_000,
        ),
    ] {
        sub.update_subscriber_settings(
            &livekit::UpdateTrackSettings {
                quality: livekit::VideoQuality::High as i32,
                fec: level,
                ..Default::default()
            },
            true,
        );
        dt.allocate_optimal(false, false);
        assert_eq!(
            want,
            dt.bandwidth_requested(),
            "client settings must reach the negotiated encoder and allocator"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscriber_fec_settings_superseded_during_apply() {
    let (sub, media_track) = new_subscriber_fec_test_track();
    sub.update_subscriber_settings(
        &livekit::UpdateTrackSettings {
            quality: livekit::VideoQuality::High as i32,
            ..Default::default()
        },
        true,
    );
    sub.debouncer.set_duration(Duration::from_secs(3600));
    let weak_sub = Arc::downgrade(&sub);
    media_track.get_quality_for_dimension_calls(move |_, _, _| {
        // A settings update can arrive while layer selection runs without settingsLock.
        if let Some(sub) = weak_sub.upgrade() {
            sub.update_subscriber_settings(
                &livekit::UpdateTrackSettings {
                    quality: livekit::VideoQuality::High as i32,
                    fec: Some(fec_fixed(HIGH)),
                    ..Default::default()
                },
                false,
            );
        }
        livekit::VideoQuality::High
    });
    sub.update_subscriber_settings(
        &livekit::UpdateTrackSettings {
            width: 640,
            fec: Some(fec_fixed(MEDIUM)),
            ..Default::default()
        },
        true,
    );
    let dt = sub.dt();
    dt.allocate_optimal(false, false);
    assert_eq!(
        100_000,
        dt.bandwidth_requested(),
        "superseded settings must not apply part of a newer update"
    );
    // require.NotNil(t, pending): see the header
    assert_eq!(
        Some(fec_fixed(HIGH)),
        sub.settings_lock
            .lock()
            .settings
            .as_ref()
            .and_then(|s| s.fec.clone())
    );
    // pending()
    sub.update_video_layer();
    dt.allocate_optimal(false, false);
    assert_eq!(135_000, dt.bandwidth_requested());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscriber_fec_concurrent_settings() {
    let (sub, _) = new_subscriber_fec_test_track();
    let mut wg = Vec::new();
    for level in 0..4 {
        let sub = sub.clone();
        wg.push(tokio::task::spawn_blocking(move || {
            for _ in 0..100 {
                sub.update_subscriber_settings(
                    &livekit::UpdateTrackSettings {
                        width: 640,
                        fec: Some(livekit::FecProtection { mode: level, level }),
                        ..Default::default()
                    },
                    true,
                );
            }
        }));
    }
    for g in wg {
        g.await.unwrap();
    }
}

// The subscribed track of the tests, whose down track is closed when it goes.
struct SubscriberFecTestTrack(Arc<SubscribedTrack>);

impl std::ops::Deref for SubscriberFecTestTrack {
    type Target = Arc<SubscribedTrack>;

    fn deref(&self) -> &Arc<SubscribedTrack> {
        &self.0
    }
}

impl Drop for SubscriberFecTestTrack {
    fn drop(&mut self) {
        // t.Cleanup(func() { dt.CloseWithFlush(false, true) })
        self.0.dt().close_with_flush(false, true);
    }
}

fn new_subscriber_fec_test_track() -> (SubscriberFecTestTrack, Arc<types::FakeMediaTrack>) {
    let codec = vp8();
    let receiver = receiver(&codec);
    let mut rates = sfu::Bitrates::default();
    rates[0][0] = 100_000;
    receiver.get_layered_bitrate_returns((vec![0], rates));
    let media_track = new_media_track(&livekit::TrackInfo {
        sid: "track".to_string(),
        r#type: livekit::TrackType::Video as i32,
        ..Default::default()
    });
    let sub = SubscribedTrack::new(SubscribedTrackParams {
        receiver_config: ReceiverConfig {
            packet_buffer_size_video: 500,
            packet_buffer_size_audio: 500,
        },
        subscriber_config: DirectionConfig {
            flex_fec: FlexFecDirectionConfig { enabled: true },
            ..Default::default()
        },
        subscriber: new_participant("PA_sub", false),
        media_track: media_track.clone(),
        adaptive_stream: false,
        enable_start_at_desired_quality: false,
        telemetry_listener: Arc::new(types::FakeParticipantTelemetryListener::default()),
        wrapped_receiver: wrapped(
            &[(&receiver, 0)],
            "track",
            "PA_pub|track",
            vec![codec.clone()],
            true,
            false,
        ),
        is_relayed: false,
        on_down_track_created: None,
        on_down_track_closed: None,
        on_subscriber_max_quality_change: None,
        on_subscriber_audio_codec_change: None,
    })
    .expect("the subscribed track is made");
    let dt = sub.dt();
    dt.bind(Arc::new(SubscriberFecTrackContext {
        codecs: vec![
            codec,
            webrtc::RtpCodecParameters {
                rtp_codec_capability: webrtc::RtpCodecCapability {
                    mime_type: webrtc::MIME_TYPE_FLEX_FEC03.to_string(),
                    clock_rate: 90000,
                    ..Default::default()
                },
                payload_type: 115,
            },
        ],
    }))
    .expect("the down track binds");
    dt.up_track_max_published_layer_change(0);
    dt.up_track_max_temporal_layer_seen_change(0);
    (SubscriberFecTestTrack(sub), media_track)
}

struct SubscriberFecTrackContext {
    codecs: Vec<webrtc::RtpCodecParameters>,
}

// The original's returns a nil writer; this one takes what is written.
struct SubscriberFecTrackWriter;

impl webrtc::TrackLocalWriter for SubscriberFecTrackWriter {
    fn write_rtp(&self, _header: &rtp::Header, payload: &[u8]) -> Result<usize, webrtc::Error> {
        Ok(payload.len())
    }
}

impl webrtc::TrackLocalContext for SubscriberFecTrackContext {
    fn codec_parameters(&self) -> Vec<webrtc::RtpCodecParameters> {
        self.codecs.clone()
    }

    // the original's embedded context is nil: nothing asks for this
    fn header_extensions(&self) -> Vec<webrtc::RtpHeaderExtensionParameter> {
        Vec::new()
    }

    fn ssrc(&self) -> webrtc::Ssrc {
        123
    }

    fn ssrc_retransmission(&self) -> webrtc::Ssrc {
        0
    }

    fn ssrc_forward_error_correction(&self) -> webrtc::Ssrc {
        456
    }

    fn write_stream(&self) -> Arc<dyn webrtc::TrackLocalWriter> {
        Arc::new(SubscriberFecTrackWriter)
    }
}

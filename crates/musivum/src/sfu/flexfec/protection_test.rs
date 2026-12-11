// Ported from LiveKit, pkg/sfu/flexfec/protection_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The fields of the encoder that the original sets are
// behind its lock here. The subtests are loops that carry their names in the assertion
// messages. The adaptive state is held by value, so `TestEncoderProtectionModes` has nothing
// to ask about it being there.

use super::super::decoder_test::{TEST_FEC_PT, TEST_FEC_SSRC};
use super::super::encoder::{Encoder, NetworkStats, new_adaptive_state};
use super::*;
use crate::go::time::{self, Duration};
use crate::webrtc::rtp;

#[test]
fn test_protection_factor_percent_conversion() {
    for (percent, factor) in [
        (0u32, 0u8),
        (15, 38),
        (25, 63),
        (35, 89),
        (40, 102),
        (100, 255),
        (101, 255),
    ] {
        assert_eq!(factor, protection_factor_from_percent(percent));
        assert_eq!(
            percent.min(MAX_PROTECTION_PERCENT),
            protection_factor_to_percent(factor)
        );
    }
}

#[test]
fn test_adaptive_protection_factors_match_libwebrtc() {
    struct Case {
        name: &'static str,
        loss: u8,
        rtt_ms: i64,
        bitrate_kbps: f64,
        frame_rate: f64,
        width: i64,
        height: i64,
        packets_per_frame: f64,
        packets_per_frame_key: f64,
        delta: u8,
        key: u8,
    }
    let case =
        |name, loss, rtt_ms, bitrate_kbps, frame_rate, width, height, ppf, ppfk, delta, key| Case {
            name,
            loss,
            rtt_ms,
            bitrate_kbps,
            frame_rate,
            width,
            height,
            packets_per_frame: ppf,
            packets_per_frame_key: ppfk,
            delta,
            key,
        };
    // Expected values were computed from libwebrtc's fec_rate_table.h with an
    // independent implementation of VCMNackFecMethod::UpdateParameters.
    for tc in [
        case(
            "10% loss", 26, 100, 1000.0, 30.0, 704, 576, 3.0, 15.0, 95, 255,
        ),
        case(
            "low rtt is nack only for delta frames",
            26,
            10,
            1000.0,
            30.0,
            704,
            576,
            3.0,
            15.0,
            0,
            255,
        ),
        case(
            "bit rate too low",
            26,
            100,
            100.0,
            30.0,
            704,
            576,
            3.0,
            15.0,
            0,
            0,
        ),
        case("no loss", 0, 100, 1000.0, 30.0, 704, 576, 3.0, 15.0, 0, 0),
        case("720p", 13, 50, 2500.0, 30.0, 1280, 720, 4.0, 20.0, 64, 170),
        case(
            "high rtt keeps fec at low rate",
            64,
            300,
            300.0,
            15.0,
            320,
            180,
            1.0,
            4.0,
            253,
            255,
        ),
        case(
            "loss above table range",
            200,
            100,
            1500.0,
            30.0,
            640,
            360,
            2.0,
            8.0,
            253,
            255,
        ),
        case(
            "unknown resolution uses the default",
            13,
            50,
            2500.0,
            30.0,
            0,
            0,
            4.0,
            20.0,
            0,
            0,
        ),
    ] {
        let (delta, key) = adaptive_protection_factors(AdaptiveParams {
            loss: tc.loss,
            rtt_ms: tc.rtt_ms,
            bitrate_kbps: tc.bitrate_kbps,
            frame_rate: tc.frame_rate,
            packets_per_frame: tc.packets_per_frame,
            packets_per_frame_key: tc.packets_per_frame_key,
            width: tc.width,
            height: tc.height,
        });
        if tc.name == "unknown resolution uses the default" {
            let (expected_delta, expected_key) = adaptive_protection_factors(AdaptiveParams {
                loss: tc.loss,
                rtt_ms: tc.rtt_ms,
                bitrate_kbps: tc.bitrate_kbps,
                frame_rate: tc.frame_rate,
                packets_per_frame: tc.packets_per_frame,
                packets_per_frame_key: tc.packets_per_frame_key,
                width: ADAPTIVE_DEFAULT_WIDTH,
                height: ADAPTIVE_DEFAULT_HEIGHT,
            });
            assert_eq!(expected_delta, delta, "{}", tc.name);
            assert_eq!(expected_key, key, "{}", tc.name);
            continue;
        }
        assert_eq!(tc.delta, delta, "{}: delta", tc.name);
        assert_eq!(tc.key, key, "{}: key", tc.name);
    }
}

#[test]
fn test_loss_filter_keeps_max_over_ten_seconds() {
    let mut f = new_loss_filter();
    assert_eq!(10, f.filtered_loss(0, 10));
    assert_eq!(50, f.filtered_loss(500, 50), "max within the short window");
    assert_eq!(50, f.filtered_loss(1000, 0));
    assert_eq!(50, f.filtered_loss(5000, 0));
    assert_eq!(50, f.filtered_loss(10_000, 0));
    // The window holding 50 was recorded at 1000ms and expires 10s later.
    assert_eq!(50, f.filtered_loss(11_000, 0));
    assert_eq!(0, f.filtered_loss(12_000, 0));
    assert_eq!(20, f.filtered_loss(13_000, 20));
}

// adaptiveTestSender sends 30 fps frames of 5 packets at the given offset.
struct AdaptiveTestSender<'a> {
    e: &'a Encoder,
    now: i64,
    sn: u16,
    ts: u32,
}

impl AdaptiveTestSender<'_> {
    fn send_frames(&mut self, frames: i64, key_every: i64) -> usize {
        let mut repairs = 0;
        let base = self.now;
        for i in 0..frames {
            self.now = base + i * time::SECOND.0 / 30;
            let key = key_every != 0 && i % key_every == 0;
            let mut packets = 5;
            if key {
                packets = 25;
            }
            for j in 0..packets {
                let h = rtp::Header {
                    version: 2,
                    ssrc: 1,
                    payload_type: 96,
                    sequence_number: self.sn,
                    timestamp: self.ts,
                    marker: j == packets - 1,
                    ..Default::default()
                };
                self.sn = self.sn.wrapping_add(1);
                repairs += self
                    .e
                    .encode_inner(self.now, &h, &[0u8; 1000], key && j == 0)
                    .len();
            }
            self.ts = self.ts.wrapping_add(3000);
        }
        // the original's deferred function
        self.now = base + frames * time::SECOND.0 / 30;
        repairs
    }
}

#[test]
fn test_encoder_adaptive_protection() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    let start = time::HOUR.0;
    {
        let mut inner = e.inner.lock();
        inner.protection = Protection {
            mode: PROTECTION_ADAPTIVE,
            factor: 0,
        };
        inner.adaptive = new_adaptive_state(start);
    }
    let mut s = AdaptiveTestSender {
        e: &e,
        now: start,
        sn: 0,
        ts: 0,
    };

    assert_eq!(
        0,
        s.send_frames(30, 0),
        "no repairs before a receiver report"
    );
    let stats = NetworkStats {
        fraction_lost: 26,
        rtt: Duration::from_millis(100),
        width: 1280,
        height: 720,
    };
    e.on_receiver_report_inner(s.now, stats);
    let (mut delta, mut key) = e.protection_factors();
    assert_ne!(0, delta);
    assert!(key >= delta);
    assert_eq!(
        protection_factor_to_percent(delta),
        e.overhead_percent(),
        "reserve adaptive overhead"
    );
    assert_ne!(0, s.send_frames(30, 0));

    // Loss subsides: protection is held by the 10 second max filter.
    for _ in 0..9 {
        s.send_frames(30, 0);
        e.on_receiver_report_inner(
            s.now,
            NetworkStats {
                rtt: stats.rtt,
                width: stats.width,
                height: stats.height,
                ..Default::default()
            },
        );
        let (held, _) = e.protection_factors();
        assert_eq!(delta, held);
    }
    for _ in 0..3 {
        s.send_frames(30, 0);
        e.on_receiver_report_inner(
            s.now,
            NetworkStats {
                rtt: stats.rtt,
                width: stats.width,
                height: stats.height,
                ..Default::default()
            },
        );
    }
    (delta, key) = e.protection_factors();
    assert_eq!(0, delta);
    assert_eq!(0, key);
    assert_eq!(0, e.overhead_percent());
    assert_eq!(0, s.send_frames(30, 0));

    // At low RTT, NACK protects delta frames and FEC only key frames.
    e.on_receiver_report_inner(
        s.now,
        NetworkStats {
            fraction_lost: 26,
            rtt: Duration::from_millis(5),
            width: 1280,
            height: 720,
        },
    );
    (delta, key) = e.protection_factors();
    assert_eq!(0, delta);
    assert_ne!(0, key);
    assert_ne!(0, s.send_frames(30, 10), "key frames are protected");
    assert_eq!(0, s.send_frames(9, 0), "delta frames are not protected");
}

#[test]
fn test_encoder_minimum_protection() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    let floor = protection_factor_from_percent(15);
    e.set_protection(Protection {
        mode: PROTECTION_MINIMUM,
        factor: floor,
    });
    let start = time::HOUR.0;
    e.inner.lock().adaptive = new_adaptive_state(start);
    let mut s = AdaptiveTestSender {
        e: &e,
        now: start,
        sn: 0,
        ts: 0,
    };

    let (mut delta, mut key) = e.protection_factors();
    assert_eq!(floor, delta);
    assert_eq!(floor, key);
    assert_eq!(15, e.overhead_percent());
    assert_eq!(
        30,
        s.send_frames(30, 0),
        "one repair for each 5 packet frame at the floor"
    );

    e.on_receiver_report_inner(
        s.now,
        NetworkStats {
            fraction_lost: 26,
            rtt: Duration::from_millis(100),
            width: 1280,
            height: 720,
        },
    );
    (delta, _) = e.protection_factors();
    assert!(delta > floor, "rises adaptively with loss");
    assert!(s.send_frames(30, 0) > 30);

    for _ in 0..12 {
        s.send_frames(30, 0);
        e.on_receiver_report_inner(
            s.now,
            NetworkStats {
                rtt: Duration::from_millis(100),
                width: 1280,
                height: 720,
                ..Default::default()
            },
        );
    }
    (delta, key) = e.protection_factors();
    assert_eq!(floor, delta, "returns to the floor once loss subsides");
    assert_eq!(floor, key);
    assert_eq!(15, e.overhead_percent());
}

#[test]
fn test_encoder_protection_modes() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    let report = NetworkStats {
        fraction_lost: 26,
        rtt: Duration::from_millis(100),
        width: 1280,
        height: 720,
    };
    for (protection, want) in [
        (
            Protection {
                mode: PROTECTION_FIXED,
                factor: 63,
            },
            Protection {
                mode: PROTECTION_FIXED,
                factor: 63,
            },
        ),
        (
            Protection {
                mode: PROTECTION_DISABLED,
                factor: 63,
            },
            Protection::default(),
        ),
        (
            Protection {
                mode: PROTECTION_ADAPTIVE,
                factor: 63,
            },
            Protection {
                mode: PROTECTION_ADAPTIVE,
                factor: 0,
            },
        ),
        (
            Protection {
                mode: PROTECTION_MINIMUM,
                factor: 63,
            },
            Protection {
                mode: PROTECTION_MINIMUM,
                factor: 63,
            },
        ),
        (
            Protection {
                mode: ProtectionMode(99),
                factor: 63,
            },
            Protection::default(),
        ),
    ] {
        let name = protection.mode.to_string();
        e.set_protection(protection);
        // `hasAdaptive := e.adaptive != nil`: held by value here, always there
        let protection = e.inner.lock().protection;
        assert_eq!(want, protection, "{name}");
        assert_eq!(want.mode != PROTECTION_DISABLED, e.enabled(), "{name}");
        // Receiver reports only affect adaptive and minimum protection.
        let (before, _) = e.protection_factors();
        e.on_receiver_report(report);
        let (after, _) = e.protection_factors();
        if !want.uses_adaptive() {
            assert_eq!(before, after, "{name}");
        }
    }
    e.close();
    e.on_receiver_report(report);
}

#[test]
fn test_encoder_adaptive_state_tracked_in_every_mode() {
    for from in [
        Protection::default(),
        Protection {
            mode: PROTECTION_FIXED,
            factor: 38,
        },
    ] {
        let name = from.mode.to_string();
        let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
        let start = time::HOUR.0;
        e.inner.lock().adaptive = new_adaptive_state(start);
        e.set_protection(from);
        let mut s = AdaptiveTestSender {
            e: &e,
            now: start,
            sn: 0,
            ts: 0,
        };
        let report = NetworkStats {
            fraction_lost: 26,
            rtt: Duration::from_millis(100),
            width: 1280,
            height: 720,
        };
        s.send_frames(30, 0);
        e.on_receiver_report_inner(s.now, report);
        s.send_frames(30, 0);
        e.on_receiver_report_inner(
            s.now,
            NetworkStats {
                rtt: report.rtt,
                width: report.width,
                height: report.height,
                ..Default::default()
            },
        );
        let (before, _) = e.protection_factors();
        assert_eq!(
            from.factor, before,
            "{name}: the override applies on top of the tracked adaptive rate"
        );

        // Switching to adaptive starts from the loss history recorded so far,
        // without waiting for another receiver report.
        e.set_protection(Protection {
            mode: PROTECTION_ADAPTIVE,
            factor: 0,
        });
        let (delta, key) = e.protection_factors();
        assert_ne!(0, delta, "{name}");
        assert!(key >= delta, "{name}");
        assert_ne!(0, s.send_frames(30, 0), "{name}");
    }
}

#[test]
fn test_loss_filter_keeps_window_closing_sample() {
    let mut f = new_loss_filter();
    assert_eq!(10, f.filtered_loss(0, 10));
    assert_eq!(10, f.filtered_loss(500, 10));
    // the sample closing a window with a nonzero maximum is kept
    assert_eq!(100, f.filtered_loss(1000, 100));
    assert_eq!(100, f.filtered_loss(1500, 0));
    assert_eq!(100, f.filtered_loss(2000, 0));
}

#[test]
#[allow(clippy::manual_div_ceil)] // the rounding as the original has it
fn test_encoder_key_only_overhead_uses_all_media() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    let start = time::HOUR.0;
    {
        let mut inner = e.inner.lock();
        inner.protection = Protection {
            mode: PROTECTION_ADAPTIVE,
            factor: 0,
        };
        inner.adaptive = new_adaptive_state(start);
    }
    let mut s = AdaptiveTestSender {
        e: &e,
        now: start,
        sn: 0,
        ts: 0,
    };
    s.send_frames(30, 0);

    // at low RTT only key frames are protected
    e.on_receiver_report_inner(
        s.now,
        NetworkStats {
            fraction_lost: 26,
            rtt: Duration::from_millis(5),
            width: 1280,
            height: 720,
        },
    );
    let (delta, key) = e.protection_factors();
    assert_eq!(0, delta);
    assert_ne!(0, key);

    // 29 unprotected delta frames of 5 packets, then a protected key frame of 25
    assert_eq!(0, s.send_frames(29, 0));
    let repairs = s.send_frames(1, 1);
    assert_ne!(0, repairs);

    const MEDIA_PACKET_BYTES: u64 = 12 + 1000;
    const REPAIR_BYTES: usize = 1100;
    let media_bytes = (29 * 5 + 25) * MEDIA_PACKET_BYTES;
    e.record_sent(repairs, repairs * 1000, repairs * REPAIR_BYTES);

    let expected = (((repairs * REPAIR_BYTES) as u64 * 100 + media_bytes - 1) / media_bytes) as u32;
    assert_eq!(
        expected,
        e.overhead_percent(),
        "repairs relative to all media, not only the key frame"
    );
    assert!(e.overhead_percent() < 50);
}

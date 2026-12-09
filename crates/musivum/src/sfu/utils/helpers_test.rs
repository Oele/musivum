// Ported from LiveKit, pkg/sfu/utils/helpers_test.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the subtests are a loop over the table. Upstream added
// this file after v1.13.11. Has upstream's fixes after v1.13.11: 94edd5da7
// (livekit/livekit#5135).

use super::*;

#[test]
fn test_find_rtx_payload_type() {
    let rtx = |pt: webrtc::PayloadType, fmtp: &str| webrtc::RtpCodecParameters {
        rtp_codec_capability: webrtc::RtpCodecCapability {
            mime_type: mime::MimeType::Rtx.to_string(),
            clock_rate: 90000,
            sdp_fmtp_line: fmtp.to_string(),
            ..Default::default()
        },
        payload_type: pt,
    };
    let vp8 = webrtc::RtpCodecParameters {
        rtp_codec_capability: webrtc::RtpCodecCapability {
            mime_type: mime::MimeType::Vp8.to_string(),
            clock_rate: 90000,
            ..Default::default()
        },
        payload_type: 96,
    };

    struct Test {
        name: &'static str,
        haystack: Vec<webrtc::RtpCodecParameters>,
        expected: webrtc::PayloadType,
    }
    let tests = [
        Test {
            name: "apt only",
            haystack: vec![vp8.clone(), rtx(97, "apt=96")],
            expected: 97,
        },
        Test {
            name: "apt with rtx-time",
            haystack: vec![vp8.clone(), rtx(97, "apt=96;rtx-time=3000")],
            expected: 97,
        },
        Test {
            name: "rtx-time before apt",
            haystack: vec![vp8.clone(), rtx(97, "rtx-time=3000; apt=96")],
            expected: 97,
        },
        Test {
            name: "other codec",
            haystack: vec![vp8.clone(), rtx(99, "apt=98"), rtx(97, "apt=96")],
            expected: 97,
        },
        Test {
            name: "apt prefix",
            haystack: vec![vp8.clone(), rtx(97, "apt=960")],
            expected: 0,
        },
        Test {
            name: "no rtx",
            haystack: vec![vp8.clone()],
            expected: 0,
        },
    ];
    for tc in tests {
        assert_eq!(
            tc.expected,
            find_rtx_payload_type(96, &tc.haystack),
            "{}",
            tc.name
        );
    }
}

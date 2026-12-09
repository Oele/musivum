// Ported from LiveKit, pkg/sfu/utils/helpers_test.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the subtests are loops over their tables. Upstream
// added this file after v1.13.11. Has upstream's fixes after v1.13.11: 94edd5da7
// (livekit/livekit#5135), 9ceb00633 (livekit/livekit#5182).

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

#[test]
fn test_is_fec_enabled() {
    let codec = |mime_type: mime::MimeType, fmtp: &str| webrtc::RtpCodecParameters {
        rtp_codec_capability: webrtc::RtpCodecCapability {
            mime_type: mime_type.to_string(),
            sdp_fmtp_line: fmtp.to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    let opus_on = codec(mime::MimeType::Opus, "minptime=10;useinbandfec=1");
    let opus_off = codec(mime::MimeType::Opus, "minptime=10;useinbandfec=0");
    let red = codec(mime::MimeType::Red, "111/111");
    let vp8 = codec(mime::MimeType::Vp8, "");

    // t.Run("fmtp")
    {
        let tests = [
            ("minptime=10;useinbandfec=1", true),
            ("useinbandfec=1", true),
            ("useinbandfec=1;stereo=1", true),
            ("minptime=10; useinbandfec = 1", true),
            ("minptime=10;  useinbandfec=1 ;stereo=1", true),
            ("minptime=10;UseInbandFEC=1", true),
            ("minptime=10;useinbandfec=0", false),
            ("minptime=10;useinbandfec=10", false),
            ("minptime=10;xuseinbandfec=1", false),
            ("minptime=10", false),
            ("", false),
        ];
        for (fmtp, expected) in tests {
            let opus = codec(mime::MimeType::Opus, fmtp);
            assert_eq!(
                expected,
                is_fec_enabled(&opus, std::slice::from_ref(&opus)),
                "fmtp/{fmtp}"
            );
        }
    }

    // t.Run("codecs")
    {
        let tests = [
            (
                "opus with FEC",
                opus_on.clone(),
                vec![opus_on.clone()],
                true,
            ),
            (
                "opus without FEC",
                opus_off.clone(),
                vec![opus_off.clone()],
                false,
            ),
            (
                "RED over opus with FEC",
                red.clone(),
                vec![red.clone(), opus_on.clone()],
                true,
            ),
            (
                "RED over opus without FEC",
                red.clone(),
                vec![red.clone(), opus_off],
                false,
            ),
            ("RED without an opus codec", red.clone(), vec![red], false),
            ("video", vp8.clone(), vec![vp8], false),
            (
                "no codec",
                webrtc::RtpCodecParameters::default(),
                vec![opus_on],
                false,
            ),
        ];
        for (name, codec, codecs, expected) in tests {
            assert_eq!(expected, is_fec_enabled(&codec, &codecs), "codecs/{name}");
        }
    }
}

// Ported from LiveKit, pkg/rtc/transport_fec_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The offer of `TestMediaEngineRegistersFlexFEC` is made
// by a connection of musivum's layer on a node of its own, where the original uses pion's API.
// The subtests are blocks or loops that carry their names in the messages of their
// assertions. `*c`, the copy of a configuration in `TestWebRTCConfigSetFlexFEC`, is a clone.
// The transports of the single peer connection tests have the configuration of
// `transport_test.rs`'s `web_rtc_config` with the FlexFEC of a direction set, where the
// original's has nothing else set. A transceiver that sends is added with a track
// (`AddTransceiverFromTrack`, as a subscription's is), where the original adds it by kind:
// pion's `AddTransceiverFromKind` gives its sender a track of its own with the SSRCs of the
// repair streams, the connection layer's a sender without a track, whose stream `rtc` makes
// when a track is given (see `add_transceiver_from_kind` there), and the offer would have no
// `ssrc-group` for it. `tr.SetMid("0")` is not in the connection layer, which gives a
// transceiver its mid when it makes an offer: the recvonly transceiver gets its mid from an
// offer made before the receiver's codecs are restricted.

use std::collections::HashMap;
use std::io::Cursor;

use super::transport_test::{codec, new_peer_connection_with, sendrecv};
use super::*;
use crate::protocol::codecs::{
    FLEX_FEC03_CODEC_PARAMETERS, OPUS_CODEC_PARAMETERS, PCMA_CODEC_PARAMETERS,
    PCMU_CODEC_PARAMETERS, RED_CODEC_PARAMETERS, VIDEO_CODECS_PARAMETERS,
};
use crate::protocol::logger;
use crate::rtc::FlexFecDirectionConfig;

fn parse(offer: &str) -> sdp::SessionDescription {
    sdp::SessionDescription::unmarshal(&mut Cursor::new(offer.as_bytes())).unwrap()
}

fn ssrc_group(value: Option<&str>) -> sdp::Attribute {
    sdp::Attribute {
        key: sdp::ATTR_KEY_SSRC_GROUP.to_string(),
        value: value.map(str::to_string),
    }
}

#[test]
fn test_fec_pairs_from_sdp() {
    let offer = "v=0
o=- 8541913762120318441 2 IN IP4 127.0.0.1
s=-
t=0 0
m=video 9 UDP/TLS/RTP/SAVPF 96 97 115
c=IN IP4 0.0.0.0
a=mid:0
a=sendonly
a=rtpmap:96 VP8/90000
a=rtpmap:97 rtx/90000
a=fmtp:97 apt=96
a=rtpmap:115 flexfec-03/90000
a=fmtp:115 repair-window=10000000
a=ssrc-group:FID 1111 2222
a=ssrc-group:FEC-FR 1111 3333
a=ssrc:1111 cname:test
a=ssrc:2222 cname:test
a=ssrc:3333 cname:test
";
    let parsed = parse(offer);

    let fec_pairs = fec_pairs_from_sdp(&parsed, &logger::get_logger());
    assert_eq!(1, fec_pairs.len());
    assert_eq!(Some(&1111), fec_pairs.get(&3333));

    // FID pairs are not picked up as FEC
    let rtx_pairs = non_simulcast_rtx_repairs_from_sdp(&parsed, &logger::get_logger());
    assert_eq!(1, rtx_pairs.len());
    assert_eq!(Some(&1111), rtx_pairs.get(&2222));
}

#[test]
fn test_fec_pairs_from_sdp_no_groups() {
    let offer = "v=0
o=- 8541913762120318441 2 IN IP4 127.0.0.1
s=-
t=0 0
m=video 9 UDP/TLS/RTP/SAVPF 96
c=IN IP4 0.0.0.0
a=mid:0
a=sendonly
a=rtpmap:96 VP8/90000
a=ssrc:1111 cname:test
";
    let parsed = parse(offer);
    assert!(fec_pairs_from_sdp(&parsed, &logger::get_logger()).is_empty());
}

#[test]
fn test_fec_pairs_from_sdp_ignores_malformed_groups() {
    let description = sdp::SessionDescription {
        media_descriptions: vec![sdp::MediaDescription {
            attributes: vec![
                ssrc_group(None),
                ssrc_group(Some("FEC-FR 1111")),
                ssrc_group(Some("FEC-FR invalid 3333")),
                ssrc_group(Some("FEC-FR 1111 invalid")),
                ssrc_group(Some("FEC-FR 1111 3333 4444")),
            ],
            ..Default::default()
        }],
        ..Default::default()
    };

    // `require.NotPanics`: a panic fails the test
    assert!(fec_pairs_from_sdp(&description, &logger::get_logger()).is_empty());
}

#[test]
fn test_fec_pairs_from_sdp_handles_whitespace() {
    let description = sdp::SessionDescription {
        media_descriptions: vec![sdp::MediaDescription {
            attributes: vec![ssrc_group(Some("  FEC-FR   1111\t3333  "))],
            ..Default::default()
        }],
        ..Default::default()
    };

    assert_eq!(
        HashMap::from([(3333, 1111)]),
        fec_pairs_from_sdp(&description, &logger::get_logger())
    );
}

#[test]
fn test_flex_fec_payload_type_does_not_collide() {
    let flex_fec_payload_type = FLEX_FEC03_CODEC_PARAMETERS.payload_type;
    assert!(flex_fec_payload_type <= 127);
    for codec in VIDEO_CODECS_PARAMETERS.iter() {
        assert_ne!(
            codec.payload_type, flex_fec_payload_type,
            "{}",
            codec.rtp_codec_capability.mime_type
        );
        assert_ne!(
            codec.payload_type.wrapping_add(1),
            flex_fec_payload_type,
            "{} RTX",
            codec.rtp_codec_capability.mime_type
        );
    }
    for codec in [
        &*OPUS_CODEC_PARAMETERS,
        &*RED_CODEC_PARAMETERS,
        &*PCMU_CODEC_PARAMETERS,
        &*PCMA_CODEC_PARAMETERS,
    ] {
        assert_ne!(
            codec.payload_type, flex_fec_payload_type,
            "{}",
            codec.rtp_codec_capability.mime_type
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_media_engine_registers_flex_fec() {
    let enabled_codecs = vec![codec("video/VP8"), codec("video/rtx")];

    for (name, enabled) in [("disabled", false), ("enabled", true)] {
        let me = create_media_engine(
            &enabled_codecs,
            &DirectionConfig {
                flex_fec: FlexFecDirectionConfig { enabled },
                rtcp_feedback: RtcpFeedbackConfig {
                    video: vec![webrtc::RtcpFeedback {
                        r#type: webrtc::TYPE_RTCP_FB_TRANSPORT_CC.to_string(),
                        parameter: String::new(),
                    }],
                    ..Default::default()
                },
                ..Default::default()
            },
            false,
        )
        .unwrap();

        let pc = new_peer_connection_with(me);
        pc.add_transceiver_from_kind(RtpCodecType::Video, Some(sendrecv()))
            .unwrap();
        let offer = pc.create_offer(None).unwrap();

        let flex_fec_params = FLEX_FEC03_CODEC_PARAMETERS.clone();
        assert_eq!(
            "repair-window=10000000", flex_fec_params.rtp_codec_capability.sdp_fmtp_line,
            "{name}"
        );
        let filtered = filter_codecs(
            &[flex_fec_params],
            &enabled_codecs,
            &RtcpFeedbackConfig::default(),
            false,
            enabled,
        );
        if enabled {
            assert_eq!(1, filtered.len(), "{name}");
            assert_eq!(
                webrtc::MIME_TYPE_FLEX_FEC03,
                filtered[0].rtp_codec_capability.mime_type,
                "{name}"
            );
            assert!(
                offer.sdp.contains("a=rtpmap:115 flexfec-03/90000"),
                "{name}: {}",
                offer.sdp
            );
            assert!(
                offer.sdp.contains("a=fmtp:115 repair-window=10000000"),
                "{name}: {}",
                offer.sdp
            );
        } else {
            assert!(filtered.is_empty(), "{name}");
            assert!(!offer.sdp.contains("flexfec-03"), "{name}: {}", offer.sdp);
        }
        let _ = pc.close();
    }
}

#[test]
fn test_web_rtc_config_flex_fec() {
    let new_config = || {
        let mut conf = config::Config::new("", true).unwrap();
        conf.rtc.rtc_config.tcp_port = 0;
        conf
    };

    // "defaults and publisher updates"
    {
        let mut conf = new_config();
        conf.rtc.flex_fec = config::FlexFecConfig {
            upstream_enabled: true,
            ..Default::default()
        };

        let mut web_rtc_config = WebRtcConfig::new(&conf).unwrap();
        assert_eq!(
            FlexFecDirectionConfig { enabled: true },
            web_rtc_config.publisher.flex_fec
        );
        assert!(!web_rtc_config.subscriber.flex_fec.enabled);

        web_rtc_config.update_publisher_config(true);
        assert!(web_rtc_config.publisher.flex_fec.enabled);
    }
}

#[test]
fn test_web_rtc_config_set_flex_fec() {
    let new_config = |node: config::FlexFecConfig| -> WebRtcConfig {
        let mut conf = config::Config::new("", true).unwrap();
        conf.rtc.rtc_config.tcp_port = 0;
        conf.rtc.flex_fec = node;
        WebRtcConfig::new(&conf).unwrap()
    };

    let session = config::FlexFecConfig {
        upstream_enabled: true,
        downstream_enabled: false,
    };

    // "before updates"
    {
        let mut c = new_config(config::FlexFecConfig {
            upstream_enabled: false,
            downstream_enabled: true,
        });
        c.set_flex_fec(session);
        c.update_publisher_config(true);
        c.update_subscriber_config(&config::CongestionControlConfig {
            use_send_side_bwe: true,
            ..Default::default()
        });

        assert_eq!(session, c.flex_fec());
        assert!(c.publisher.flex_fec.enabled);
        assert!(!c.subscriber.flex_fec.enabled);
    }

    // "after updates"
    {
        let mut c = new_config(config::FlexFecConfig {
            upstream_enabled: false,
            downstream_enabled: true,
        });
        c.update_publisher_config(false);
        c.update_subscriber_config(&config::CongestionControlConfig::default());
        c.set_flex_fec(session);

        assert!(c.publisher.flex_fec.enabled);
        assert!(!c.subscriber.flex_fec.enabled);
    }

    // the publisher's buffers use upstream repairs only if the session enables
    // upstream, whatever the node config and whichever call comes first
    for (name, node, session, first) in [
        ("session enables, factory first", false, true, "factory"),
        ("session enables, FlexFEC first", false, true, "flexfec"),
        ("session disables, factory first", true, false, "factory"),
        ("session disables, FlexFEC first", true, false, "flexfec"),
    ] {
        let name = format!("buffer factory: {name}");
        let mut c = new_config(config::FlexFecConfig {
            upstream_enabled: node,
            ..Default::default()
        });
        let factory = buffer::FactoryOfBufferFactory::new(500, 200)
            .with_flex_fec(node)
            .create_buffer_factory();
        let session = config::FlexFecConfig {
            upstream_enabled: session,
            ..Default::default()
        };
        if first == "factory" {
            c.set_buffer_factory(factory.clone());
            c.set_flex_fec(session);
        } else {
            c.set_flex_fec(session);
            c.set_buffer_factory(factory.clone());
        }
        assert_eq!(
            session.upstream_enabled,
            factory.is_flex_fec_enabled(),
            "{name}"
        );
        assert_eq!(
            session.upstream_enabled, c.publisher.flex_fec.enabled,
            "{name}"
        );
    }

    // "buffer factory follows node config without a session override"
    {
        let mut c = new_config(config::FlexFecConfig {
            upstream_enabled: true,
            ..Default::default()
        });
        let factory = buffer::FactoryOfBufferFactory::new(500, 200).create_buffer_factory();
        c.set_buffer_factory(factory.clone());
        assert!(factory.is_flex_fec_enabled());
    }

    // "copy keeps node settings"
    {
        let node = config::FlexFecConfig {
            upstream_enabled: false,
            downstream_enabled: true,
        };
        let c = new_config(node);
        let mut session_conf = c.clone();
        session_conf.set_flex_fec(session);
        session_conf.update_publisher_config(true);

        assert_eq!(node, c.flex_fec());
        assert!(!c.publisher.flex_fec.enabled);
        assert!(c.subscriber.flex_fec.enabled);
    }
}

#[test]
fn test_web_rtc_config_downstream_flex_fec() {
    for upstream in [false, true] {
        for downstream in [false, true] {
            let mut conf = config::Config::new("", true).unwrap();
            conf.rtc.rtc_config.tcp_port = 0;
            conf.rtc.flex_fec = config::FlexFecConfig {
                upstream_enabled: upstream,
                downstream_enabled: downstream,
            };
            let mut c = WebRtcConfig::new(&conf).unwrap();
            for twcc in [false, true] {
                c.update_subscriber_config(&config::CongestionControlConfig {
                    use_send_side_bwe: twcc,
                    ..Default::default()
                });
                c.update_publisher_config(true);
                assert_eq!(upstream, c.publisher.flex_fec.enabled);
                assert_eq!(downstream, c.subscriber.flex_fec.enabled);
            }
        }
    }
}

// A sending transport with `conf` and the direction configuration `direction_config`,
// as the original's `NewPCTransport(TransportParams{Config: conf, DirectionConfig: ...,
// IsSendSide: true, ...})`.
fn new_send_side_transport(
    conf: WebRtcConfig,
    direction_config: DirectionConfig,
    codecs: &[livekit::Codec],
) -> Arc<PcTransport> {
    let mut params = super::transport_test::transport_params(&Arc::new(
        crate::rtc::transport::FakeHandler::default(),
    ));
    params.config = Arc::new(conf);
    params.direction_config = direction_config;
    params.is_send_side = true;
    params.enabled_publish_codecs = codecs.to_vec();
    params.enabled_subscribe_codecs = codecs.to_vec();
    PcTransport::new(params).unwrap()
}

// The track a transceiver that sends is added with (see the header).
fn vp8_track() -> Arc<dyn webrtc::TrackLocal> {
    super::transport_media_sections_test::StaticTrack::new(
        webrtc::RtpCodecCapability {
            mime_type: webrtc::MIME_TYPE_VP8.to_string(),
            clock_rate: 90000,
            ..Default::default()
        },
        "video",
        "stream",
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn test_single_pc_downstream_flex_fec() {
    let codecs = vec![codec("video/VP8"), codec("video/rtx")];
    for direction in [
        RtpTransceiverDirection::Sendonly,
        RtpTransceiverDirection::Sendrecv,
        RtpTransceiverDirection::Recvonly,
    ] {
        let name = direction.to_string();
        let mut conf = (*super::transport_test::web_rtc_config()).clone();
        conf.subscriber.flex_fec = FlexFecDirectionConfig { enabled: true };
        let server = new_send_side_transport(conf, DirectionConfig::default(), &codecs);
        let init = Some(RtpTransceiverInit { direction });
        let tr = if direction == RtpTransceiverDirection::Recvonly {
            server
                .pc
                .add_transceiver_from_kind(RtpCodecType::Video, init)
                .unwrap()
        } else {
            server
                .pc
                .add_transceiver_from_track(vp8_track(), init)
                .unwrap()
        };
        if direction != RtpTransceiverDirection::Recvonly {
            server.queue_or_configure_sender(
                tr.clone(),
                &codecs,
                &RtcpFeedbackConfig::default(),
                false,
                true,
            );
            let pending = server.senders_pending_config_mu.lock().clone();
            assert_eq!(1, pending.len(), "{name}");
            assert!(pending[0].enable_flex_fec, "{name}");
            configure_sender(&pending[0], None);
        }
        if direction == RtpTransceiverDirection::Recvonly {
            // receiver codecs are only restricted once negotiation assigned a mid
            server.pc.create_offer(None).unwrap();
            assert!(!tr.mid().is_empty(), "{name}");
        }
        server.restrict_receiver_codecs_to_publish_list();
        let offer = server.pc.create_offer(None).unwrap();
        if direction == RtpTransceiverDirection::Recvonly {
            assert!(!offer.sdp.contains("flexfec-03"), "{name}: {}", offer.sdp);
        } else {
            assert!(
                offer.sdp.contains("flexfec-03/90000"),
                "{name}: {}",
                offer.sdp
            );
            assert!(
                offer.sdp.contains("ssrc-group:FEC-FR"),
                "{name}: {}",
                offer.sdp
            );
        }
        server.close();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_single_pc_upstream_flex_fec_with_subscription() {
    let codecs = vec![codec("video/VP8"), codec("video/rtx")];
    let mut conf = (*super::transport_test::web_rtc_config()).clone();
    conf.publisher.flex_fec = FlexFecDirectionConfig { enabled: true };
    let direction_config = conf.publisher.clone();
    let server = new_send_side_transport(conf, direction_config, &codecs);
    let tr = server
        .pc
        .add_transceiver_from_track(vp8_track(), Some(sendrecv()))
        .unwrap();
    server.queue_or_configure_sender(tr, &codecs, &RtcpFeedbackConfig::default(), false, true);
    let pending = server.senders_pending_config_mu.lock().clone();
    assert_eq!(1, pending.len());
    configure_sender(&pending[0], None);
    server.restrict_receiver_codecs_to_publish_list();
    let offer = server.pc.create_offer(None).unwrap();
    assert!(
        offer.sdp.contains("flexfec-03/90000"),
        "subscribing on a shared m-section must retain upstream FEC when downstream FEC is disabled: {}",
        offer.sdp
    );
    server.close();
}

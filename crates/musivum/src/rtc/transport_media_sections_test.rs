// Ported from LiveKit, pkg/rtc/transport_media_sections_test.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The client is a connection of musivum's layer on a
// node of its own; `webrtc.NewTrackLocalStaticRTP` is `StaticTrack` here, a local track that
// binds to the first codec of its MIME type it is offered, as pion's does. `t.Cleanup` is the
// harness's `Drop`. The waits of the harness are on the runtime. `multiCodecTrack` embeds the
// static track and hands its methods on to it; its `BindableCodecs` is the method of
// `webrtc::TrackLocal` that stands for it (see `webrtc/track.rs`). `newOneShotMediaSectionsOffer`
// gives the client with the transport, and its `t.Cleanup` is the `Drop` of what it gives.
// Has upstream's fixes after v1.13.11: 8eb162f10 (livekit/livekit#5117), 042900449
// (livekit/livekit#5335).

use std::sync::Arc;
use std::time::Duration as StdDuration;

use parking_lot::Mutex;

use super::transport_test::{
    codec, new_node, new_peer_connection_with, register_codecs, transport_params, web_rtc_config,
};
use super::*;
use crate::rtc::transport::FakeHandler;
use crate::testutils::eventually_async;
use crate::webrtc::peerconnection::register_codec;
use crate::webrtc::{
    MIME_TYPE_AV1, MIME_TYPE_H264, MIME_TYPE_OPUS, MIME_TYPE_RTX, MIME_TYPE_VP8, MIME_TYPE_VP9,
    RtpCodecCapability, TrackLocalContext,
};

#[derive(Default)]
struct HarnessState {
    answer: Option<SessionDescription>,
    answers: i32,
    requirements: i32,
    requested_audios: u32,
    requested_videos: u32,
    pending_audios: u32,
    pending_videos: u32,
    offer_id: u32,
}

struct MediaSectionsHarness {
    server: Arc<PcTransport>,
    handler: Arc<FakeHandler>,
    client: PeerConnection,

    mu: Arc<Mutex<HarnessState>>,
}

fn new_media_sections_harness() -> MediaSectionsHarness {
    let codecs = vec![codec(MIME_TYPE_OPUS), codec(MIME_TYPE_VP8)];
    let client_me = register_codecs(&codecs, RtcpFeedbackConfig::default());
    new_media_sections_harness_with_client(codecs, client_me)
}

fn new_media_sections_harness_with_client(
    codecs: Vec<livekit::Codec>,
    client_me: MediaEngine,
) -> MediaSectionsHarness {
    let handler = Arc::new(FakeHandler::default());
    let mu = Arc::new(Mutex::new(HarnessState::default()));

    let mut params = transport_params(&handler);
    params.enabled_publish_codecs = codecs.clone();
    params.enabled_subscribe_codecs = codecs;
    params.is_send_side = true;
    let server = PcTransport::new(params).unwrap();

    let client = PeerConnection::new(
        &new_node(),
        Configuration {
            media_engine: client_me,
            ..Default::default()
        },
    )
    .unwrap();

    handler.on_answer_calls({
        let mu = mu.clone();
        move |sd, _, _| {
            let mut h = mu.lock();
            h.answer = Some(sd);
            h.answers += 1;
            Ok(())
        }
    });
    handler.on_unmatched_media_calls({
        let mu = mu.clone();
        move |num_audios, num_videos| {
            let mut h = mu.lock();
            h.requirements += 1;
            h.requested_audios += num_audios;
            h.requested_videos += num_videos;
            h.pending_audios += num_audios;
            h.pending_videos += num_videos;
            Ok(())
        }
    });

    MediaSectionsHarness {
        server,
        handler,
        client,
        mu,
    }
}

// `t.Cleanup` of the original
impl Drop for MediaSectionsHarness {
    fn drop(&mut self) {
        self.server.close();
        let _ = self.client.close();
    }
}

impl MediaSectionsHarness {
    async fn negotiate(&self, options: Option<OfferOptions>) {
        let (answers_before, offer_id) = {
            let mut h = self.mu.lock();
            for _ in 0..h.pending_audios {
                self.client
                    .add_transceiver_from_kind(
                        RtpCodecType::Audio,
                        Some(RtpTransceiverInit {
                            direction: RtpTransceiverDirection::Recvonly,
                        }),
                    )
                    .unwrap();
            }
            for _ in 0..h.pending_videos {
                self.client
                    .add_transceiver_from_kind(
                        RtpCodecType::Video,
                        Some(RtpTransceiverInit {
                            direction: RtpTransceiverDirection::Recvonly,
                        }),
                    )
                    .unwrap();
            }
            (h.pending_audios, h.pending_videos) = (0, 0);
            let answers_before = h.answers;
            h.offer_id += 1;
            (answers_before, h.offer_id)
        };

        let offer = self.client.create_offer(options).unwrap();
        self.client.set_local_description(offer).unwrap();
        self.server
            .handle_remote_description(self.client.local_description().unwrap(), offer_id)
            .unwrap();

        // "server did not produce answer"
        eventually_async(
            || self.mu.lock().answers > answers_before,
            StdDuration::from_secs(5),
            StdDuration::from_millis(10),
        )
        .await;

        let answer = self.mu.lock().answer.clone().unwrap();
        self.client.set_remote_description(answer).unwrap();
    }

    fn add_video_track(&self, id: &str) -> (Arc<RtpSender>, Arc<RtpTransceiver>) {
        let track = StaticTrack::new(
            RtpCodecCapability {
                mime_type: MIME_TYPE_VP8.to_string(),
                clock_rate: 90000,
                ..Default::default()
            },
            id,
            id,
        );

        self.server
            .add_track(
                track,
                types::AddTrackParams::default(),
                &[codec(MIME_TYPE_VP8)],
                &RtcpFeedbackConfig::default(),
            )
            .unwrap()
    }

    fn requested(&self) -> (i32, u32, u32) {
        let h = self.mu.lock();
        (h.requirements, h.requested_audios, h.requested_videos)
    }

    fn client_video_transceivers(&self) -> usize {
        self.client
            .get_transceivers()
            .iter()
            .filter(|tr| tr.kind() == RtpCodecType::Video)
            .count()
    }
}

// `webrtc.NewTrackLocalStaticRTP(capability, id, streamID)`: binds to the first codec it is
// offered whose MIME type is its own.
struct StaticTrack {
    capability: RtpCodecCapability,
    id: String,
    stream_id: String,
}

impl StaticTrack {
    fn new(capability: RtpCodecCapability, id: &str, stream_id: &str) -> Arc<StaticTrack> {
        Arc::new(StaticTrack {
            capability,
            id: id.to_string(),
            stream_id: stream_id.to_string(),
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
        String::new()
    }

    fn stream_id(&self) -> String {
        self.stream_id.clone()
    }

    // pion's: by the prefix of the MIME type
    fn kind(&self) -> RtpCodecType {
        if self.capability.mime_type.starts_with("audio/") {
            RtpCodecType::Audio
        } else {
            RtpCodecType::Video
        }
    }
}

fn sendonly() -> Option<RtpTransceiverInit> {
    Some(RtpTransceiverInit {
        direction: RtpTransceiverDirection::Sendonly,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn test_media_sections_requirement_not_repeated_for_unmatchable_transceiver() {
    let h = new_media_sections_harness();
    h.client
        .add_transceiver_from_kind(RtpCodecType::Audio, sendonly())
        .unwrap();
    h.negotiate(None).await;
    let (sender, transceiver) = h.add_video_track("v1");
    assert!(transceiver.mid().is_empty());
    h.server.remove_track(&sender).unwrap();

    const ROUNDS: usize = 5;
    for _ in 0..ROUNDS {
        h.negotiate(None).await;
    }
    h.negotiate(None).await;

    let (_, _, requested_videos) = h.requested();
    assert!(
        requested_videos <= 1,
        "unmatchable transceiver re-requested on every answer: {requested_videos} video sections requested over {ROUNDS} rounds"
    );
    assert!(h.client_video_transceivers() <= 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_media_sections_requirement_after_transceiver_reuse() {
    let h = new_media_sections_harness();

    h.client
        .add_transceiver_from_kind(RtpCodecType::Audio, sendonly())
        .unwrap();
    h.negotiate(None).await;

    let (sender, released) = h.add_video_track("v1");
    h.server.remove_track(&sender).unwrap();
    h.negotiate(None).await;
    h.negotiate(None).await;
    assert!(released.mid().is_empty());

    let (_, transceiver) = h.add_video_track("v2");
    assert!(
        Arc::ptr_eq(&released, &transceiver),
        "released transceiver should be reused"
    );
    assert!(transceiver.mid().is_empty());
    h.negotiate(None).await;
    h.server.negotiate(true);
    h.negotiate(None).await;
    h.negotiate(None).await;

    assert!(
        !transceiver.mid().is_empty(),
        "subscribed track never got a media section"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_media_sections_requirement_reissued_when_lost() {
    let h = new_media_sections_harness();

    h.client
        .add_transceiver_from_kind(RtpCodecType::Audio, sendonly())
        .unwrap();
    h.negotiate(None).await;

    let (_, transceiver) = h.add_video_track("v1");
    h.negotiate(None).await;
    h.mu.lock().pending_videos = 0;

    h.negotiate(Some(OfferOptions { ice_restart: true })).await;
    h.negotiate(None).await;
    h.negotiate(None).await;

    assert!(
        !transceiver.mid().is_empty(),
        "lost requirement was never re-issued"
    );
}

// firefoxMediaEngine registers the payload types Firefox offers.
fn firefox_media_engine() -> MediaEngine {
    let mut me = MediaEngine::default();
    register_codec(
        &mut me,
        &RtpCodecParameters {
            rtp_codec_capability: RtpCodecCapability {
                mime_type: MIME_TYPE_OPUS.to_string(),
                clock_rate: 48000,
                channels: 2,
                sdp_fmtp_line: "maxplaybackrate=48000;stereo=1;useinbandfec=1".to_string(),
                ..Default::default()
            },
            payload_type: 109,
        },
        RtpCodecType::Audio,
    )
    .unwrap();
    let mut video = |pt: u8, mime_type: &str, fmtp: &str| {
        register_codec(
            &mut me,
            &RtpCodecParameters {
                rtp_codec_capability: RtpCodecCapability {
                    mime_type: mime_type.to_string(),
                    clock_rate: 90000,
                    sdp_fmtp_line: fmtp.to_string(),
                    ..Default::default()
                },
                payload_type: pt,
            },
            RtpCodecType::Video,
        )
        .unwrap();
    };
    video(120, MIME_TYPE_VP8, "max-fs=12288;max-fr=60");
    video(124, MIME_TYPE_RTX, "apt=120");
    video(121, MIME_TYPE_VP9, "max-fs=12288;max-fr=60");
    video(125, MIME_TYPE_RTX, "apt=121");
    video(
        126,
        MIME_TYPE_H264,
        "profile-level-id=42e01f;level-asymmetry-allowed=1;packetization-mode=1",
    );
    video(127, MIME_TYPE_RTX, "apt=126");
    video(
        97,
        MIME_TYPE_H264,
        "profile-level-id=42e01f;level-asymmetry-allowed=1",
    );
    video(98, MIME_TYPE_RTX, "apt=97");
    video(99, MIME_TYPE_AV1, "profile=0;level-idx=9;tier=0");
    video(100, MIME_TYPE_RTX, "apt=99");
    me
}

// videoRtpmaps returns payload type -> "codec/clockrate" of the first video section.
fn video_rtpmaps(sdp_text: &str) -> HashMap<u8, String> {
    let sd = SessionDescription {
        r#type: SdpType::Offer,
        sdp: sdp_text.to_string(),
    };
    let parsed = sd.unmarshal().unwrap();
    let mut rtpmaps = HashMap::new();
    if let Some(md) = parsed
        .media_descriptions
        .iter()
        .find(|md| md.media_name.media == "video")
    {
        for attr in &md.attributes {
            if attr.key != "rtpmap" {
                continue;
            }
            // `fmt.Sscanf(attr.Value, "%d %s", &pt, &codec)`
            let value = attr.value.as_deref().unwrap_or("");
            let mut fields = value.split_whitespace();
            let pt: u8 = fields.next().unwrap().parse().unwrap();
            let codec = fields.next().unwrap().to_string();
            rtpmaps.insert(pt, codec);
        }
    }
    rtpmaps
}

// Single peer connection mode: the answer must echo the offered video payload
// types. Firefox receives on the payload types it offered, so a server-chosen
// payload type is never decoded (livekit/livekit#5030).
#[tokio::test(flavor = "multi_thread")]
async fn test_media_sections_answer_echoes_offered_video_payload_types() {
    let codecs = vec![
        codec(MIME_TYPE_OPUS),
        codec(MIME_TYPE_VP8),
        codec(MIME_TYPE_VP9),
        codec(MIME_TYPE_H264),
    ];
    let h = new_media_sections_harness_with_client(codecs, firefox_media_engine());

    h.client.create_data_channel("d", None).unwrap();
    h.client
        .add_transceiver_from_kind(RtpCodecType::Audio, sendonly())
        .unwrap();
    h.negotiate(None).await;

    h.add_video_track("v1");
    // an unrelated offer/answer round while the video sender has no media section
    h.negotiate(None).await;
    // "media section for video was never requested"
    eventually_async(
        || h.mu.lock().pending_videos > 0,
        StdDuration::from_secs(5),
        StdDuration::from_millis(10),
    )
    .await;
    h.negotiate(None).await;

    let offered = video_rtpmaps(&h.client.local_description().unwrap().sdp);
    assert!(!offered.is_empty());
    let answered = video_rtpmaps(&h.mu.lock().answer.as_ref().unwrap().sdp);
    assert!(!answered.is_empty());
    for (pt, codec) in &answered {
        assert_eq!(
            Some(codec),
            offered.get(pt),
            "answer payload type {pt} ({codec}) is not what the client offered"
        );
    }
}

// multiCodecTrack exposes several upstream codecs, like a DownTrack before Bind.
struct MultiCodecTrack {
    track_local_static_rtp: Arc<StaticTrack>,
    codecs: Vec<RtpCodecParameters>,
}

impl webrtc::TrackLocal for MultiCodecTrack {
    // the methods of the embedded track

    fn bind(&self, t: Arc<dyn TrackLocalContext>) -> Result<RtpCodecParameters, webrtc::Error> {
        self.track_local_static_rtp.bind(t)
    }

    fn unbind(&self, t: Arc<dyn TrackLocalContext>) -> Result<(), webrtc::Error> {
        self.track_local_static_rtp.unbind(t)
    }

    fn id(&self) -> String {
        self.track_local_static_rtp.id()
    }

    fn rid(&self) -> String {
        self.track_local_static_rtp.rid()
    }

    fn stream_id(&self) -> String {
        self.track_local_static_rtp.stream_id()
    }

    fn kind(&self) -> RtpCodecType {
        self.track_local_static_rtp.kind()
    }

    fn bindable_codecs(&self) -> Option<Vec<RtpCodecParameters>> {
        Some(self.codecs.clone())
    }
}

// A subscribed track is kept out of the answer only when the client offers none of
// its upstream codecs. A later upstream codec that the client offers keeps it.
#[tokio::test(flavor = "multi_thread")]
async fn test_suppress_codec_mismatched_sender() {
    let server_codecs = vec![
        codec(&mime::MimeType::Opus.to_string()),
        codec(&mime::MimeType::Red.to_string()),
        codec(&mime::MimeType::Vp8.to_string()),
        codec(&mime::MimeType::H264.to_string()),
    ];
    let client_codecs = vec![
        codec(&mime::MimeType::Opus.to_string()),
        codec(&mime::MimeType::Vp8.to_string()),
    ];
    let codec = |m: mime::MimeType, clock_rate: u32| RtpCodecParameters {
        rtp_codec_capability: RtpCodecCapability {
            mime_type: m.to_string(),
            clock_rate,
            ..Default::default()
        },
        ..Default::default()
    };
    let (opus, red) = (
        codec(mime::MimeType::Opus, 48000),
        codec(mime::MimeType::Red, 48000),
    );
    let (vp8, h264) = (
        codec(mime::MimeType::Vp8, 90000),
        codec(mime::MimeType::H264, 90000),
    );

    struct Case {
        name: &'static str,
        bind_codec: RtpCodecParameters,
        upstream: Vec<RtpCodecParameters>,
        suppressed: bool,
    }
    let cases = vec![
        Case {
            name: "no offered codec",
            bind_codec: h264.clone(),
            upstream: vec![h264.clone()],
            suppressed: true,
        },
        Case {
            name: "RED first, Opus offered",
            bind_codec: opus.clone(),
            upstream: vec![red.clone(), opus.clone()],
            suppressed: false,
        },
        Case {
            name: "H264 first, VP8 offered",
            bind_codec: vp8.clone(),
            upstream: vec![h264.clone(), vp8.clone()],
            suppressed: false,
        },
    ];
    for c in cases {
        let name = c.name;
        let client_me = register_codecs(&client_codecs, RtcpFeedbackConfig::default());
        let h = new_media_sections_harness_with_client(server_codecs.clone(), client_me);

        h.client
            .add_transceiver_from_kind(RtpCodecType::Audio, sendonly())
            .unwrap();
        h.negotiate(None).await;

        let r#static = StaticTrack::new(
            c.bind_codec.rtp_codec_capability.clone(),
            "subtrack",
            "subtrack",
        );
        let mut enabled = Vec::with_capacity(c.upstream.len());
        for u in &c.upstream {
            enabled.push(livekit::Codec {
                mime: u.mime_type.clone(),
                ..Default::default()
            });
        }
        let (sender, _) = h
            .server
            .add_track(
                Arc::new(MultiCodecTrack {
                    track_local_static_rtp: r#static,
                    codecs: c.upstream.clone(),
                }),
                types::AddTrackParams::default(),
                &enabled,
                &RtcpFeedbackConfig::default(),
            )
            .unwrap();

        h.negotiate(None).await;
        h.negotiate(None).await;
        h.negotiate(None).await;

        let answer_sdp = h.mu.lock().answer.as_ref().unwrap().sdp.clone();
        if c.suppressed {
            assert!(
                sender.track().is_none(),
                "{name}: codec mismatched sender was not parked"
            );
            assert!(
                !answer_sdp.contains("subtrack"),
                "{name}: answer advertises a track the subscriber cannot receive"
            );
            assert!(h.handler.on_subscribed_track_codec_unmatched_call_count() > 0);
            assert_eq!(
                livekit::TrackId::from("subtrack"),
                h.handler
                    .on_subscribed_track_codec_unmatched_args_for_call(0),
                "{name}"
            );
        } else {
            assert!(
                sender.track().is_some(),
                "{name}: decodable sender was parked"
            );
            assert!(
                answer_sdp.contains("subtrack"),
                "{name}: answer drops a track the subscriber can receive"
            );
            assert_eq!(
                0,
                h.handler.on_subscribed_track_codec_unmatched_call_count(),
                "{name}"
            );
        }
    }
}

#[test]
fn test_remote_description_resource_limits() {
    let media = || sdp::MediaDescription {
        media_name: sdp::MediaName {
            formats: vec!["96".to_string()],
            ..Default::default()
        },
        ..Default::default()
    };
    let mut description = sdp::SessionDescription {
        media_descriptions: vec![media()],
        ..Default::default()
    };
    assert_eq!(Ok(()), validate_remote_sdp(&description));
    description.media_descriptions[0].media_name.formats =
        vec![String::new(); limits::MAX_SDP_FORMATS + 1];
    assert_eq!(
        Err(Error::RemoteDescriptionLimit),
        validate_remote_sdp(&description)
    );
    description.media_descriptions[0] = media();
    description.media_descriptions[0].attributes =
        vec![sdp::Attribute::default(); limits::MAX_SDP_ATTRIBUTES_PER_SECTION + 1];
    assert_eq!(
        Err(Error::RemoteDescriptionLimit),
        validate_remote_sdp(&description)
    );
    description.media_descriptions = (0..1028).map(|_| media()).collect();
    assert_eq!(Ok(()), validate_remote_sdp(&description));
    description.media_descriptions =
        vec![sdp::MediaDescription::default(); limits::MAX_SDP_MEDIA_SECTIONS + 1];
    assert_eq!(
        Err(Error::RemoteDescriptionLimit),
        validate_remote_sdp(&description)
    );
    description.media_descriptions = vec![media()];
    for _ in 0..limits::MAX_ICE_CANDIDATES + 1 {
        description.media_descriptions[0]
            .attributes
            .push(sdp::Attribute::new(
                "candidate".to_string(),
                Some("1 1 udp 1 192.0.2.1 5000 typ host".to_string()),
            ));
    }
    assert_eq!(
        Err(Error::RemoteDescriptionLimit),
        validate_remote_sdp(&description)
    );
}

// What `newOneShotMediaSectionsOffer` gives; `t.Cleanup` is its `Drop`.
pub(super) struct OneShotMediaSectionsOffer {
    pub(super) tr: Arc<PcTransport>,
    client: PeerConnection,
    pub(super) offer: SessionDescription,
}

impl Drop for OneShotMediaSectionsOffer {
    fn drop(&mut self) {
        self.tr.close();
        let _ = self.client.close();
    }
}

pub(super) fn new_one_shot_media_sections_offer(
    num_media_sections: usize,
) -> OneShotMediaSectionsOffer {
    let codecs = vec![codec(MIME_TYPE_VP8)];
    let handler = Arc::new(FakeHandler::default());
    let mut params = transport_params(&handler);
    let mut config = (*web_rtc_config()).clone();
    config.buffer_factory =
        Some(buffer::FactoryOfBufferFactory::new(500, 200).create_buffer_factory());
    params.config = Arc::new(config);
    params.enabled_publish_codecs = codecs.clone();
    params.use_one_shot_signalling_mode = true;
    let tr = PcTransport::new(params).unwrap();
    let engine = register_codecs(&codecs, RtcpFeedbackConfig::default());
    let client = new_peer_connection_with(engine);
    for _ in 0..num_media_sections {
        client
            .add_transceiver_from_kind(RtpCodecType::Video, sendonly())
            .unwrap();
    }
    let offer = client.create_offer(None).unwrap();
    client.set_local_description(offer.clone()).unwrap();
    OneShotMediaSectionsOffer { tr, client, offer }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ice_restart_rejects_fragment_expansion_before_patching() {
    let o = new_one_shot_media_sections_offer(32);
    let tr = &o.tr;
    tr.handle_remote_description(o.offer.clone(), 1).unwrap();
    tr.get_answer().unwrap();
    let before = tr.pc.current_remote_description().unwrap().sdp;
    let mut fragment = format!(
        "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:{}\r\na=ice-ufrag:restartUfrag\r\na=ice-pwd:restartPwd0123456789abcdef\r\n",
        tr.pc.get_transceivers()[0].mid()
    );
    let address = format!("{}local", format!("{}.", "a".repeat(50)).repeat(4));
    for i in 0..limits::MAX_ICE_CANDIDATES {
        fragment +=
            &format!("a=candidate:{i} 1 udp 2122260223 {address} 61764 typ host generation 0\r\n");
    }
    // Each input independently fits its limits; only their repeated expansion
    // exceeds the budget. It must be rejected before mutating the current offer.
    assert!(fragment.len() < limits::MAX_REMOTE_SDP_SIZE);
    let mut parsed = lksdp::SdpFragment::default();
    parsed.unmarshal(&fragment).unwrap();
    assert_eq!(Ok(()), validate_ice_fragment(&parsed));
    assert_eq!(
        Err(Error::RemoteDescriptionLimit),
        tr.handle_ice_restart_sdp_fragment(&fragment)
    );
    assert_eq!(before, tr.pc.current_remote_description().unwrap().sdp);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ice_restart_repeated_candidate_expansion() {
    let o = new_one_shot_media_sections_offer(32);
    let tr = &o.tr;
    tr.handle_remote_description(o.offer.clone(), 1).unwrap();
    tr.get_answer().unwrap();
    let mut fragment = format!(
        "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:{}\r\na=ice-ufrag:restartUfrag\r\na=ice-pwd:restartPwd0123456789abcdef\r\n",
        tr.pc.get_transceivers()[0].mid()
    );
    const NUM_CANDIDATES: usize = 9;
    for i in 0..NUM_CANDIDATES {
        fragment += &format!(
            "a=candidate:{i} 1 udp 2122260223 192.0.2.1 {} typ host\r\n",
            5000 + i
        );
    }
    tr.handle_ice_restart_sdp_fragment(&fragment).unwrap();
    // Nine input candidates become 288 attributes across the 32 media sections.
    // Those internal copies must not prevent another valid restart.
    tr.handle_ice_restart_sdp_fragment(&fragment.replace("restartUfrag", "secondUfrag"))
        .unwrap();

    // Input limits still apply after accepting expanded descriptions.
    let before = tr.pc.current_remote_description().unwrap().sdp;
    let oversized_fragment = fragment
        + &"a=candidate:1 1 udp 1 192.0.2.1 6000 typ host\r\n"
            .repeat(limits::MAX_ICE_CANDIDATES - NUM_CANDIDATES + 1);
    assert_eq!(
        Err(Error::InvalidSdpFragment),
        tr.handle_ice_restart_sdp_fragment(&oversized_fragment)
    );
    assert_eq!(before, tr.pc.current_remote_description().unwrap().sdp);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ice_restart_rejects_duplicate_credential_expansion() {
    let mut o = new_one_shot_media_sections_offer(1);
    let mut parsed_offer = o.offer.unmarshal().unwrap();
    let (_, pwd) = lksdp::extract_ice_credential(&parsed_offer).unwrap();
    for _ in 0..600 {
        parsed_offer.media_descriptions[0]
            .attributes
            .push(sdp::Attribute::new(
                "ice-pwd".to_string(),
                Some(pwd.clone()),
            ));
    }
    o.offer.sdp = parsed_offer.marshal();
    let tr = &o.tr;
    tr.handle_remote_description(o.offer.clone(), 1).unwrap();
    tr.get_answer().unwrap();
    let before = tr.pc.current_remote_description().unwrap().sdp;
    let fragment = format!(
        "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:{}\r\na=ice-ufrag:restartUfrag\r\na=ice-pwd:{}\r\n",
        tr.pc.get_transceivers()[0].mid(),
        "x".repeat(4096)
    );
    // The coarse estimate fits, but replacing every duplicate password would
    // make the serialized description exceed the limit.
    assert!(before.len() + fragment.len() < limits::MAX_REMOTE_SDP_SIZE);
    assert_eq!(
        Err(Error::RemoteDescriptionLimit),
        tr.handle_ice_restart_sdp_fragment(&fragment)
    );
    assert_eq!(before, tr.pc.current_remote_description().unwrap().sdp);
}

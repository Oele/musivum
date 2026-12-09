// Ported from LiveKit, pkg/rtc/participant_sdp_test.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The file is not in v1.13.11: upstream added it after
// that version, with the first fix below, and it is ported as it is there. It is attached to
// participant.rs, beside participant_internal_test.rs, whose `new_participant_for_test` it
// uses (the two are one package in Go). The goroutine that moves the track runs on the
// runtime's blocking threads (making a media track needs the runtime); `close(done)` is a
// flag and the join of that thread. `TryRLock` is the participant's lock's `try_read`, which
// fails, as Go's does, while a writer holds the lock or waits for it. pion's
// `Attribute.String()` is `attribute_string`, a copy. A `t.Run` is a block that names its
// subtest in the messages of its assertions.
// Has upstream's fixes after v1.13.11: 0dd174b3e (livekit/livekit#5146), 6087e6bef
// (livekit/livekit#5148), fc8104b41 (livekit/livekit#5166).

use std::sync::atomic::{AtomicBool, Ordering};

use super::participant_internal_test::new_participant_for_test;
use super::*;
use crate::rtc::types::FakeLocalMediaTrack;
use crate::webrtc::peerconnection::SdpType;

fn new_participant_with_opus_offer(
    cid: &str,
    features: &[livekit::AudioTrackFeature],
) -> Arc<ParticipantImpl> {
    let p = new_participant_for_test("test");
    p.add_track(&livekit::AddTrackRequest {
        cid: cid.to_string(),
        name: "mic".to_string(),
        r#type: livekit::TrackType::Audio as i32,
        audio_features: features.iter().map(|f| *f as i32).collect(),
        ..Default::default()
    });
    let offer = SessionDescription {
        r#type: SdpType::Offer,
        sdp: [
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 UDP/TLS/RTP/SAVPF 111",
            "c=IN IP4 0.0.0.0",
            "a=mid:0",
            &format!("a=msid:- {cid}"),
            "a=sendonly",
            "a=rtpmap:111 opus/48000/2",
            "a=fmtp:111 minptime=10;stereo=1;useinbandfec=1",
            "",
        ]
        .join("\r\n"),
    }
    .unmarshal()
    .unwrap();
    p.transport_manager
        .publisher
        .set_remote_offer_parsed(SdpType::Offer, Some(Arc::new(offer)));
    p
}

// the opus fmtp of the configured answer as pion parses it, payload type included, or "" when the line was dropped
fn publisher_answer_fmtp(p: &ParticipantImpl, answer_fmtp: &str) -> String {
    let answer = p.configure_publisher_answer(SessionDescription {
        r#type: SdpType::Answer,
        sdp: [
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 UDP/TLS/RTP/SAVPF 111",
            "c=IN IP4 0.0.0.0",
            "a=mid:0",
            "a=recvonly",
            "a=rtpmap:111 opus/48000/2",
            &format!("a=fmtp:111 {answer_fmtp}"),
            "",
        ]
        .join("\r\n"),
    });
    let parsed = answer.unmarshal().unwrap();
    sdp::attribute(&parsed.media_descriptions[0].attributes, "fmtp")
        .unwrap_or_default()
        .to_string()
}

// opus at 11 prefixes RED's 111, and RED's fmtp must not go through the opus rewrite
#[tokio::test(flavor = "multi_thread")]
async fn test_configure_publisher_answer_matches_opus_payload_type_exactly() {
    let p = new_participant_with_opus_offer("C", &[]);
    let answer = p.configure_publisher_answer(SessionDescription {
        r#type: SdpType::Answer,
        sdp: [
            "v=0",
            "o=- 0 0 IN IP4 127.0.0.1",
            "s=-",
            "t=0 0",
            "m=audio 9 UDP/TLS/RTP/SAVPF 11 111",
            "c=IN IP4 0.0.0.0",
            "a=mid:0",
            "a=recvonly",
            "a=rtpmap:11 opus/48000/2",
            "a=fmtp:11 useinbandfec=1",
            "a=rtpmap:111 red/48000/2",
            "a=fmtp:111 11/11",
            "",
        ]
        .join("\r\n"),
    });
    let parsed = answer.unmarshal().unwrap();
    let mut attrs = Vec::new();
    for attr in &parsed.media_descriptions[0].attributes {
        attrs.push(attribute_string(attr));
    }
    assert_eq!(
        vec![
            "mid:0",
            "recvonly",
            "rtpmap:11 opus/48000/2",
            "fmtp:11 useinbandfec=1;usedtx=1",
            "rtpmap:111 red/48000/2",
            "fmtp:111 11/11",
        ],
        attrs
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_configure_publisher_answer_while_track_moves_to_published() {
    const CID: &str = "C";
    let p = new_participant_with_opus_offer(CID, &[]);

    let done = Arc::new(AtomicBool::new(false));
    let mover: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>> = Arc::new(Mutex::new(None));
    let started = AtomicBool::new(false);
    let decoy = Arc::new(FakeLocalMediaTrack::default());
    decoy.is_open_returns(true);
    {
        let weak = Arc::downgrade(&p);
        let done = done.clone();
        let mover = mover.clone();
        decoy.has_sdp_cid_calls(move |_| {
            if started.swap(true, Ordering::SeqCst) {
                return false;
            }
            let p = weak.upgrade().unwrap();
            *mover.lock() = Some(tokio::task::spawn_blocking({
                let p = p.clone();
                let done = done.clone();
                move || {
                    let mut pt = p.pending_tracks_lock.write();
                    let (signal_cid, ti, _, _, _) =
                        pt.get_pending_track(CID, livekit::TrackType::Audio, true);
                    p.add_media_track(&mut pt, &signal_cid, &ti.unwrap());
                    drop(pt);
                    done.store(true, Ordering::SeqCst);
                }
            }));
            // a failed TryRLock means the mover holds the lock or is queued, and a queued writer blocks later readers
            loop {
                if done.load(Ordering::SeqCst) {
                    return false;
                }
                if p.pending_tracks_lock.try_read().is_none() {
                    return false;
                }
                std::thread::yield_now();
            }
        });
    }
    p.up_track_manager.add_published_track(decoy);

    let fmtp = publisher_answer_fmtp(&p, "minptime=10;stereo=1;useinbandfec=1");
    // <-done
    let mover = mover.lock().take().expect("the mover was started");
    mover.await.unwrap();
    assert!(!fmtp.contains("stereo=1"), "{fmtp}");
    assert!(fmtp.contains("usedtx=1"), "{fmtp}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_configure_publisher_answer_rewrites_opus_fmtp_by_key() {
    struct Case {
        name: &'static str,
        features: Vec<livekit::AudioTrackFeature>,
        fmtp: &'static str,
        want: &'static str,
    }
    for tc in [
        Case {
            name: "leading stereo is dropped",
            features: vec![],
            fmtp: "stereo=1;useinbandfec=1",
            want: "111 useinbandfec=1;usedtx=1",
        },
        Case {
            name: "params keep their order",
            features: vec![livekit::AudioTrackFeature::TfStereo],
            fmtp: "minptime=10;useinbandfec=1",
            want: "111 minptime=10;useinbandfec=1;usedtx=1;stereo=1;maxaveragebitrate=510000",
        },
        Case {
            name: "upper-case stereo and an existing maxaveragebitrate are replaced",
            features: vec![livekit::AudioTrackFeature::TfStereo],
            fmtp: "STEREO=1;maxaveragebitrate=64000;useinbandfec=1",
            want: "111 useinbandfec=1;usedtx=1;stereo=1;maxaveragebitrate=510000",
        },
        Case {
            name: "no params kept drops the fmtp line",
            features: vec![livekit::AudioTrackFeature::TfNoDtx],
            fmtp: "stereo=1",
            want: "",
        },
    ] {
        let p = new_participant_with_opus_offer("C", &tc.features);
        assert_eq!(tc.want, publisher_answer_fmtp(&p, tc.fmtp), "{}", tc.name);
    }
}

// pion/sdp's `Attribute.String()`. A copy (see the header).
fn attribute_string(a: &sdp::Attribute) -> String {
    match a.value.as_deref() {
        Some(value) if !value.is_empty() => format!("{}:{}", a.key, value),
        _ => a.key.clone(),
    }
}

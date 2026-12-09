// Ported from LiveKit, pkg/rtc/participant_sdp_test.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The file is not in v1.13.11: upstream added it after
// that version, with the first fix below, and it is ported as it is there. It is attached to
// participant.rs, beside participant_internal_test.rs, whose `new_participant_for_test` it
// uses (the two are one package in Go). The goroutine that moves the track runs on the
// runtime's blocking threads (making a media track needs the runtime); `close(done)` is a
// flag and the join of that thread. `TryRLock` is the participant's lock's `try_read`, which
// fails, as Go's does, while a writer holds the lock or waits for it.
// Has upstream's fixes after v1.13.11: 0dd174b3e (livekit/livekit#5146).

use std::sync::atomic::{AtomicBool, Ordering};

use super::participant_internal_test::new_participant_for_test;
use super::*;
use crate::rtc::types::FakeLocalMediaTrack;
use crate::webrtc::peerconnection::SdpType;

#[tokio::test(flavor = "multi_thread")]
async fn test_configure_publisher_answer_while_track_moves_to_published() {
    const CID: &str = "C";
    let p = new_participant_for_test("test");
    p.add_track(&livekit::AddTrackRequest {
        cid: CID.to_string(),
        name: "mic".to_string(),
        r#type: livekit::TrackType::Audio as i32,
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
            &format!("a=msid:- {CID}"),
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

    let done = Arc::new(AtomicBool::new(false));
    let mover: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>> = Arc::new(Mutex::new(None));
    let started = AtomicBool::new(false);
    let decoy = Arc::new(FakeLocalMediaTrack::default());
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
            "a=fmtp:111 minptime=10;stereo=1;useinbandfec=1",
            "",
        ]
        .join("\r\n"),
    });

    // <-done
    let mover = mover.lock().take().expect("the mover was started");
    mover.await.unwrap();

    let parsed = answer.unmarshal().unwrap();
    let fmtp = sdp::attribute(&parsed.media_descriptions[0].attributes, "fmtp");
    let fmtp = fmtp.expect("fmtp");
    assert!(!fmtp.contains("stereo=1"), "{fmtp}");
    assert!(fmtp.contains("usedtx=1"), "{fmtp}");
}

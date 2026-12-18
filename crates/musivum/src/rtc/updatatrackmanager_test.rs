// Ported from LiveKit, pkg/rtc/updatatrackmanager_test.go at v1.14.1.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the subtests are blocks. The manager holds its
// participant weakly, as the participant gives it: the test holds it. `TestUpDataTrackManagerDemand`
// makes real data tracks, with the data track of `rtc`, and waits with the thread. The tests after
// upstream's are new for Musivum. What they expect is the original's: it is what a Go test
// laid over `pkg/rtc` at v1.13.11 printed for the same calls, but for what closing tells the
// listener (livekit/livekit#5246) and for the tracks adding refuses (livekit/livekit#5335),
// which are v1.14.0's.

use std::sync::Arc;
use std::time::Duration as StdDuration;

use parking_lot::Mutex;

use super::*;
use crate::go::time::Duration;
use crate::protocol::livekit::request_response::Reason;
use crate::protocol::logger;
use crate::rtc::types::{FakeDataTrack, FakeParticipant, FakeParticipantListener};
use crate::rtc::{DataTrack, DataTrackParams};
use crate::testutils::eventually;

fn new_up_data_track_manager_for_test() -> (
    UpDataTrackManager,
    Arc<dyn types::Participant>,
    Arc<FakeParticipantListener>,
) {
    let listener = Arc::new(FakeParticipantListener::default());
    let participant = Arc::new(FakeParticipant::default());
    participant.get_participant_listener_returns(listener.clone());
    // the manager holds it weakly: the test holds it
    let participant: Arc<dyn types::Participant> = participant;

    (
        UpDataTrackManager::new(UpDataTrackManagerParams {
            logger: logger::get_logger(),
            participant: Arc::downgrade(&participant),
            limit_config: Default::default(),
        }),
        participant,
        listener,
    )
}

fn new_fake_data_track_for_test(handle: u16) -> Arc<FakeDataTrack> {
    let dt = Arc::new(FakeDataTrack::default());
    dt.pub_handle_returns(handle);
    // the manager rejects a second track with the same name
    dt.name_returns(handle.to_string());
    dt
}

fn unpublished_data_tracks(
    listener: &FakeParticipantListener,
    participant: &Arc<dyn types::Participant>,
) -> Vec<Arc<dyn types::DataTrack>> {
    let mut tracks = Vec::new();
    for i in 0..listener.on_data_track_unpublished_call_count() {
        let (p, dt) = listener.on_data_track_unpublished_args_for_call(i);
        assert!(Arc::ptr_eq(participant, &p));
        tracks.push(dt);
    }
    tracks
}

#[test]
fn test_up_data_track_manager_close() {
    {
        // reports each track unpublished once
        let (u, participant, listener) = new_up_data_track_manager_for_test();
        let dt1 = new_fake_data_track_for_test(1);
        let dt2 = new_fake_data_track_for_test(2);
        u.add_published_data_track(dt1.clone());
        u.add_published_data_track(dt2.clone());

        u.close();

        // `require.ElementsMatch`: the same tracks, in any order
        let tracks = unpublished_data_tracks(&listener, &participant);
        assert_eq!(2, tracks.len());
        assert!(tracks.iter().any(|t| is_track(Some(t.clone()), &dt1)));
        assert!(tracks.iter().any(|t| is_track(Some(t.clone()), &dt2)));
        assert_eq!(1, dt1.close_call_count());
        assert_eq!(1, dt2.close_call_count());
        assert!(u.get_published_data_tracks().is_empty());
    }

    {
        // second close reports nothing
        let (u, _participant, listener) = new_up_data_track_manager_for_test();
        let dt = new_fake_data_track_for_test(1);
        u.add_published_data_track(dt.clone());

        u.close();
        u.close();

        assert_eq!(1, listener.on_data_track_unpublished_call_count());
        assert_eq!(1, dt.close_call_count());
    }

    {
        // track unpublished before close is not reported again
        let (u, participant, listener) = new_up_data_track_manager_for_test();
        let dt1 = new_fake_data_track_for_test(1);
        let dt2 = new_fake_data_track_for_test(2);
        u.add_published_data_track(dt1.clone());
        u.add_published_data_track(dt2.clone());

        u.remove_published_data_track(dt1.clone());
        u.close();

        let tracks = unpublished_data_tracks(&listener, &participant);
        assert_eq!(2, tracks.len());
        assert!(is_track(Some(tracks[0].clone()), &dt1));
        assert!(is_track(Some(tracks[1].clone()), &dt2));
        assert_eq!(1, dt1.close_call_count());
        assert_eq!(1, dt2.close_call_count());
    }

    {
        // no tracks reports nothing
        let (u, _participant, listener) = new_up_data_track_manager_for_test();

        u.close();

        assert_eq!(0, listener.on_data_track_unpublished_call_count());
    }
}

#[test]
fn test_up_data_track_manager_demand() {
    let (u, _participant, _listener) = new_up_data_track_manager_for_test();

    let reported: Arc<Mutex<Vec<String>>> = Arc::default();
    let new_track = |handle: u16| {
        let name = handle.to_string();
        DataTrack::new(
            DataTrackParams {
                logger: logger::get_logger(),
                participant_id: Box::new(|| "pubID".into()),
                participant_identity: "pub".into(),
                bytes_track_stats: None,
                on_demand_changed: Some(Box::new({
                    let name = name.clone();
                    let reported = reported.clone();
                    move |has_subscribers: bool| {
                        reported.lock().push(format!("{name}:{has_subscribers}"));
                    }
                })),
                demand_notify_queue: Some(u.demand_notify_queue()),
                dynacast_pause_delay: Duration::ZERO,
            },
            &livekit::DataTrackInfo {
                pub_handle: handle as u32,
                sid: format!("DTR_{name}"),
                name,
                ..Default::default()
            },
        )
    };
    let require_reported = |expected: &[&str]| {
        eventually(
            || *reported.lock() == expected,
            StdDuration::from_secs(1),
            StdDuration::from_millis(5),
        );
    };

    let (dt1, dt2) = (new_track(1), new_track(2));
    for dt in [&dt1, &dt2] {
        assert_eq!(Reason::Ok, u.add_published_data_track(dt.clone()));
    }

    dt1.start_demand_updates();
    dt1.notify_subscription_node(&"nodeB".into(), true);
    dt2.start_demand_updates();
    require_reported(&["1:false", "1:true", "2:false"]);

    reported.lock().clear();
    u.resend_data_track_demand();
    // the order across tracks is not defined
    eventually(
        || {
            let reported = reported.lock();
            reported.len() == 2
                && reported.iter().any(|r| r == "1:true")
                && reported.iter().any(|r| r == "2:false")
        },
        StdDuration::from_secs(1),
        StdDuration::from_millis(5),
    );

    u.close();
}

// ------------------------------------------------
// New for Musivum, from here on.

fn new_data_track(pub_handle: u16, name: &str) -> Arc<FakeDataTrack> {
    let dt = Arc::new(FakeDataTrack::default());
    dt.pub_handle_returns(pub_handle);
    dt.name_returns(name.to_string());
    dt.to_proto_returns(livekit::DataTrackInfo {
        pub_handle: pub_handle as u32,
        sid: format!("DTR_{name}"),
        name: name.to_string(),
        ..Default::default()
    });
    dt
}

fn is_track(dt: Option<Arc<dyn types::DataTrack>>, expected: &Arc<FakeDataTrack>) -> bool {
    dt.is_some_and(|dt| std::ptr::addr_eq(Arc::as_ptr(&dt), Arc::as_ptr(expected)))
}

// The manager keeps one track per handle. It refuses, and closes, a second track under a
// handle that is taken or of a name that is taken, and any track once it is closed.
#[test]
fn the_manager_keeps_the_published_data_tracks_by_handle() {
    let listener = Arc::new(FakeParticipantListener::default());
    let p = Arc::new(FakeParticipant::default());
    p.get_participant_listener_returns(listener.clone());
    let participant: Arc<dyn types::Participant> = p.clone();
    let u = UpDataTrackManager::new(UpDataTrackManagerParams {
        logger: logger::get_logger(),
        participant: Arc::downgrade(&participant),
        limit_config: Default::default(),
    });

    let first = new_data_track(5, "first");
    let second = new_data_track(5, "second");
    let same_name = new_data_track(7, "first");
    let other = new_data_track(6, "other");

    assert_eq!(Reason::Ok, u.add_published_data_track(first.clone()));
    assert_eq!(1, u.get_published_data_tracks().len());
    assert_eq!(1, listener.on_data_track_published_call_count());
    assert!(is_track(u.get_published_data_track(5), &first));

    // a second track under the same handle, or of the same name, is refused and closed
    assert_eq!(
        Reason::DuplicateHandle,
        u.add_published_data_track(second.clone())
    );
    assert_eq!(
        Reason::DuplicateName,
        u.add_published_data_track(same_name.clone())
    );
    assert_eq!(1, u.get_published_data_tracks().len());
    assert_eq!(1, listener.on_data_track_published_call_count());
    assert!(is_track(u.get_published_data_track(5), &first));
    assert!(u.get_published_data_track(7).is_none());
    assert_eq!(0, first.close_call_count());
    assert_eq!(1, second.close_call_count());
    assert_eq!(1, same_name.close_call_count());

    assert_eq!(Reason::Ok, u.add_published_data_track(other.clone()));
    assert_eq!(2, u.get_published_data_tracks().len());
    assert_eq!(2, listener.on_data_track_published_call_count());
    // the listener is told of whose track, and of which
    let (of, track) = listener.on_data_track_published_args_for_call(1);
    assert!(Arc::ptr_eq(&of, &participant));
    assert!(is_track(Some(track), &other));
    let mut names: Vec<String> = u.to_proto().into_iter().map(|dti| dti.name).collect();
    names.sort();
    assert_eq!(vec!["first", "other"], names);
    assert!(u.get_published_data_track(9).is_none());

    // a packet goes to the track of its handle, one of no track nowhere
    let packet_of = |handle: u16| datatrack::Packet {
        header: datatrack::Header {
            handle,
            ..Default::default()
        },
        ..Default::default()
    };
    u.handle_received_data_track_message(&[1, 2, 3], &packet_of(5), 77);
    u.handle_received_data_track_message(&[1, 2, 3], &packet_of(9), 78);
    assert_eq!(1, first.handle_packet_call_count());
    assert_eq!(0, second.handle_packet_call_count());
    assert_eq!(0, other.handle_packet_call_count());
    let (data, handled, arrival_time) = first.handle_packet_args_for_call(0);
    assert_eq!(vec![1, 2, 3], data);
    assert_eq!(5, handled.handle);
    assert_eq!(77, arrival_time);

    // only the track that is there under its handle is removed, closed and told of
    u.remove_published_data_track(second.clone());
    assert_eq!(2, u.get_published_data_tracks().len());
    assert_eq!(1, second.close_call_count());
    assert_eq!(0, listener.on_data_track_unpublished_call_count());
    u.remove_published_data_track(first.clone());
    assert_eq!(1, u.get_published_data_tracks().len());
    assert_eq!(1, first.close_call_count());
    assert_eq!(1, listener.on_data_track_unpublished_call_count());
    let (of, track) = listener.on_data_track_unpublished_args_for_call(0);
    assert!(Arc::ptr_eq(&of, &participant));
    assert!(is_track(Some(track), &first));
    u.remove_published_data_track(first.clone());
    assert_eq!(1, first.close_call_count());
    assert_eq!(1, listener.on_data_track_unpublished_call_count());

    // closing closes what is left, once, and tells the listener of each, once
    u.close();
    assert!(u.get_published_data_tracks().is_empty());
    assert_eq!(1, other.close_call_count());
    assert_eq!(2, listener.on_data_track_unpublished_call_count());
    let (of, track) = listener.on_data_track_unpublished_args_for_call(1);
    assert!(Arc::ptr_eq(&of, &participant));
    assert!(is_track(Some(track), &other));
    u.close();
    assert_eq!(1, other.close_call_count());
    assert_eq!(2, listener.on_data_track_unpublished_call_count());

    // a closed manager takes no track: it is refused and closed
    let late = new_data_track(8, "late");
    assert_eq!(Reason::NotAllowed, u.add_published_data_track(late.clone()));
    assert!(u.get_published_data_tracks().is_empty());
    assert_eq!(2, listener.on_data_track_published_call_count());
    assert_eq!(1, late.close_call_count());
}

// The manager holds its participant weakly: without one, tracks come and go and no listener
// is told.
#[test]
fn a_manager_whose_participant_is_gone_tells_nobody() {
    let listener = Arc::new(FakeParticipantListener::default());
    let p = Arc::new(FakeParticipant::default());
    p.get_participant_listener_returns(listener.clone());
    let participant: Arc<dyn types::Participant> = p.clone();
    let u = UpDataTrackManager::new(UpDataTrackManagerParams {
        logger: logger::get_logger(),
        participant: Arc::downgrade(&participant),
        limit_config: Default::default(),
    });
    let weak = Arc::downgrade(&p);
    drop(participant);
    drop(p);
    assert!(weak.upgrade().is_none());

    let dt = new_data_track(5, "first");
    u.add_published_data_track(dt.clone());
    assert!(is_track(u.get_published_data_track(5), &dt));
    u.remove_published_data_track(dt.clone());
    assert!(u.get_published_data_track(5).is_none());
    assert_eq!(1, dt.close_call_count());
    assert_eq!(0, listener.on_data_track_published_call_count());
    assert_eq!(0, listener.on_data_track_unpublished_call_count());
}

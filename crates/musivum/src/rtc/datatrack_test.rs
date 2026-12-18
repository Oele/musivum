// Ported from LiveKit, pkg/rtc/datatrack_test.go at v1.14.1.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The subscriber of the tests is given a transport for
// data tracks: the fake has none to return by itself, where counterfeiter's returns nil.
// `GetReporterReturns` is left out with the reporter. A `defer dt.Close()` is a call at the
// end of its block, and so is a `t.Cleanup(dt.Close)`. The data track manager of the tests is
// given its participant weakly, as the participant gives it, and the test holds the
// participant. Goroutines are threads. The tests of the demand wait with the thread, as
// upstream's do, while the track's timers run on the runtime. The benchmark is left out. The tests after upstream's ("New for Musivum") are new: upstream's
// do not reach the down tracks. What they expect is the original's: it is what a Go test
// laid over `pkg/rtc` at v1.13.11 printed for the same calls; v1.14.0 changes none of it.
// The counts of the byte statistics follow from the sizes of the packets.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;

use super::*;
use crate::config;
use crate::go::time::{MILLISECOND, SECOND};
use crate::protocol::livekit::request_response::Reason;
use crate::protocol::logger;
use crate::rtc::datatrack_stats::DataTrackStatsInner;
use crate::rtc::participant::participant_internal_test::new_participant_for_test;
use crate::rtc::room::ALLOWED_SUBSCRIBERS_MAP_THRESHOLD;
use crate::rtc::types::{
    FakeDataTrack, FakeDataTrackTransport, FakeLocalParticipant, FakeLocalParticipantListener,
    FakeParticipant, FakeParticipantTelemetryListener, Participant,
};
use crate::rtc::{UpDataTrackManager, UpDataTrackManagerParams};
use crate::telemetry;
use crate::testutils::{eventually, fakes};

fn new_test_data_track_subscriber(
    id: &str,
    identity: &str,
    is_recorder: bool,
) -> Arc<FakeLocalParticipant> {
    let sub = Arc::new(FakeLocalParticipant::default());
    sub.id_returns(id.into());
    sub.identity_returns(identity.into());
    sub.is_recorder_returns(is_recorder);
    sub.get_logger_returns(logger::get_logger());
    sub.get_next_subscribed_data_track_handle_returns(1);
    // `sub.GetReporterReturns(roomobs.NewNoopParticipantSessionReporter())`: the reporters
    // are not ported
    sub.get_telemetry_listener_returns(Arc::new(FakeParticipantTelemetryListener::default()));
    sub.get_data_track_transport_returns(Arc::new(FakeDataTrackTransport::default()));
    sub
}

#[test]
fn test_data_track_revoke_disallowed_subscribers() {
    let dt = DataTrack::new(
        DataTrackParams {
            logger: logger::get_logger(),
            participant_id: Box::new(|| "pubID".into()),
            participant_identity: "pub".into(),
            bytes_track_stats: None,
            on_demand_changed: None,
            demand_notify_queue: None,
            dynacast_pause_delay: Duration::ZERO,
        },
        &livekit::DataTrackInfo {
            pub_handle: 1,
            sid: "DTR_test".into(),
            name: "test".into(),
            ..Default::default()
        },
    );

    let allowed = new_test_data_track_subscriber("allowedID", "allowed", false);
    let disallowed = new_test_data_track_subscriber("disallowedID", "disallowed", false);
    let recorder = new_test_data_track_subscriber("recorderID", "recorder", true);

    for sub in [&allowed, &disallowed, &recorder] {
        let res = dt.add_subscriber(sub.clone());
        assert_eq!(None, res.err());
        assert!(dt.is_subscriber(&sub.id()));
    }

    let revoked = dt.revoke_disallowed_subscribers(&["allowed".into()]);
    assert_eq!(
        vec![livekit::ParticipantIdentity::from("disallowed")],
        revoked
    );

    // disallowed subscriber is removed, allowed and permission exempt (recorder) subscribers are kept
    assert!(dt.is_subscriber(&allowed.id()));
    assert!(!dt.is_subscriber(&disallowed.id()));
    assert!(dt.is_subscriber(&recorder.id()));

    dt.close();
}

fn new_test_revoke_data_track(sid: &str, name: &str) -> Arc<DataTrack> {
    DataTrack::new(
        DataTrackParams {
            logger: logger::get_logger(),
            participant_id: Box::new(|| "pubID".into()),
            participant_identity: "pub".into(),
            bytes_track_stats: None,
            on_demand_changed: None,
            demand_notify_queue: None,
            dynacast_pause_delay: Duration::ZERO,
        },
        &livekit::DataTrackInfo {
            pub_handle: 1,
            sid: sid.into(),
            name: name.into(),
            ..Default::default()
        },
    )
}

fn new_test_data_track_allowed_identities(n: usize) -> Vec<livekit::ParticipantIdentity> {
    (0..n)
        .map(|i| livekit::ParticipantIdentity::from(format!("sub_{i:04}")))
        .collect()
}

fn add_test_data_track_subscribers(dt: &DataTrack, n: usize, include_recorder: bool) {
    for i in 0..n {
        let id = format!("PA_{i:04}");
        let identity = format!("sub_{i:04}");
        let res = dt.add_subscriber(new_test_data_track_subscriber(&id, &identity, false));
        assert_eq!(None, res.err());
    }
    if include_recorder {
        let res = dt.add_subscriber(new_test_data_track_subscriber("PA_rec", "rec", true));
        assert_eq!(None, res.err());
    }
}

// `require.ElementsMatch`: the same identities, in any order.
#[track_caller]
fn assert_elements_match(expected: &[&str], actual: Vec<livekit::ParticipantIdentity>, name: &str) {
    let mut expected: Vec<livekit::ParticipantIdentity> =
        expected.iter().map(|&e| e.into()).collect();
    let mut actual = actual;
    expected.sort();
    actual.sort();
    assert_eq!(expected, actual, "{name}");
}

#[test]
fn test_data_track_revoke_disallowed_subscribers_large_allowlist() {
    {
        let name = "empty subscribers";
        let dt = new_test_revoke_data_track("DTR_empty", "empty");
        assert!(
            dt.revoke_disallowed_subscribers(&["sub_0000".into()])
                .is_empty(),
            "{name}"
        );
        dt.close();
    }

    {
        let name = "single subscriber with large allowlist";
        let dt = new_test_revoke_data_track("DTR_single", "single");
        add_test_data_track_subscribers(&dt, 1, false);

        let allowed = new_test_data_track_allowed_identities(15);
        assert!(
            dt.revoke_disallowed_subscribers(&allowed).is_empty(),
            "{name}"
        );
        assert!(dt.is_subscriber(&"PA_0000".into()), "{name}");

        let revoked = dt.revoke_disallowed_subscribers(&allowed[1..]);
        assert_eq!(
            vec![livekit::ParticipantIdentity::from("sub_0000")],
            revoked,
            "{name}"
        );
        assert!(!dt.is_subscriber(&"PA_0000".into()), "{name}");
        dt.close();
    }

    {
        let name = "non-nil empty allowlist revokes all non-exempt";
        let dt = new_test_revoke_data_track("DTR_empty_allow", "empty_allow");
        add_test_data_track_subscribers(&dt, 3, true);

        let revoked = dt.revoke_disallowed_subscribers(&[]);
        assert_elements_match(&["sub_0000", "sub_0001", "sub_0002"], revoked, name);
        assert!(dt.is_subscriber(&"PA_rec".into()), "{name}");
        assert!(dt.revoke_disallowed_subscribers(&[]).is_empty(), "{name}");
        dt.close();
    }

    {
        let name = "threshold boundary and large allowlist";
        let dt = new_test_revoke_data_track("DTR_test", "test");
        add_test_data_track_subscribers(&dt, 20, true);

        let revoked = dt.revoke_disallowed_subscribers(&new_test_data_track_allowed_identities(15));
        let expected = ["sub_0015", "sub_0016", "sub_0017", "sub_0018", "sub_0019"];
        assert_elements_match(&expected, revoked, name);
        assert!(
            dt.revoke_disallowed_subscribers(&new_test_data_track_allowed_identities(15))
                .is_empty(),
            "{name}"
        );

        let revoked_boundary = dt.revoke_disallowed_subscribers(
            &new_test_data_track_allowed_identities(ALLOWED_SUBSCRIBERS_MAP_THRESHOLD),
        );
        assert_eq!(
            15 - ALLOWED_SUBSCRIBERS_MAP_THRESHOLD,
            revoked_boundary.len(),
            "{name}"
        );

        for i in 0..ALLOWED_SUBSCRIBERS_MAP_THRESHOLD {
            assert!(dt.is_subscriber(&format!("PA_{i:04}").into()), "{name}");
        }
        for i in ALLOWED_SUBSCRIBERS_MAP_THRESHOLD..20 {
            assert!(!dt.is_subscriber(&format!("PA_{i:04}").into()), "{name}");
        }
        assert!(dt.is_subscriber(&"PA_rec".into()), "{name}");
        dt.close();
    }
}

#[test]
fn test_data_track_revoke_disallowed_subscribers_concurrent() {
    let dt = new_test_revoke_data_track("DTR_conc", "conc");

    let res = dt.add_subscriber(new_test_data_track_subscriber("PA_rec", "rec", true));
    assert_eq!(None, res.err());

    let allowlists = [
        new_test_data_track_allowed_identities(20),
        new_test_data_track_allowed_identities(ALLOWED_SUBSCRIBERS_MAP_THRESHOLD),
        Vec::new(),
    ];

    std::thread::scope(|scope| {
        for worker in 0..4 {
            let dt = &dt;
            scope.spawn(move || {
                for i in 0..30 {
                    let idx = (worker * 7 + i) % 24;
                    let id = format!("PA_{idx:04}");
                    let identity = format!("sub_{idx:04}");
                    let _ =
                        dt.add_subscriber(new_test_data_track_subscriber(&id, &identity, false));
                    if i % 3 == 0 {
                        dt.remove_subscriber(&id.as_str().into());
                    }
                }
            });
        }

        for worker in 0..4 {
            let dt = &dt;
            let allowlists = &allowlists;
            scope.spawn(move || {
                for i in 0..40 {
                    let _ = dt.revoke_disallowed_subscribers(
                        &allowlists[(worker + i) % allowlists.len()],
                    );
                }
            });
        }
    });

    assert!(dt.is_subscriber(&"PA_rec".into()));
    dt.close();
}

// `BenchmarkDataTrackRevokeDisallowedSubscribers` and its `benchDataTrackParticipant` are left
// out, as benchmarks are.

// `ParticipantImpl{nextSubscribedDataTrackHandle: 65534}`: a participant of the tests whose
// counter is set so; the participant needs the runtime.
#[tokio::test(flavor = "multi_thread")]
async fn test_data_track_handle_exhaustion() {
    let p = new_participant_for_test("test");
    p.lock.write().next_subscribed_data_track_handle = 65534;
    assert_eq!(65535, p.get_next_subscribed_data_track_handle());
    assert_eq!(0, p.get_next_subscribed_data_track_handle());
    assert_eq!(0, p.get_next_subscribed_data_track_handle());
    let dt = DataTrack::new(
        DataTrackParams {
            logger: logger::get_logger(),
            participant_id: Box::new(|| "pub".into()),
            participant_identity: Default::default(),
            bytes_track_stats: None,
            on_demand_changed: None,
            demand_notify_queue: None,
            dynacast_pause_delay: Duration::ZERO,
        },
        &livekit::DataTrackInfo {
            sid: "DTR_test".into(),
            ..Default::default()
        },
    );
    let sub = Arc::new(FakeLocalParticipant::default());
    sub.id_returns("sub".into());
    let err = dt.add_subscriber(sub).err();
    assert_eq!(Some(Error::DataTrackSubscriberHandlesExhausted), err);
    assert!(err.unwrap().to_string().contains("handles exhausted"));
    assert!(!dt.is_subscriber(&"sub".into()));
    dt.close();
    let _ = p.close(false, types::ParticipantCloseReason::None, false);
}

fn new_up_data_track_manager_with_listener(
    limit_config: config::LimitConfig,
) -> (
    UpDataTrackManager,
    Arc<dyn types::Participant>,
    Arc<FakeLocalParticipantListener>,
) {
    let listener = Arc::new(FakeLocalParticipantListener::default());
    let p = Arc::new(FakeParticipant::default());
    p.get_participant_listener_returns(listener.clone());
    // the manager holds it weakly: the test holds it
    let participant: Arc<dyn types::Participant> = p;
    let manager = UpDataTrackManager::new(UpDataTrackManagerParams {
        logger: logger::get_logger(),
        participant: Arc::downgrade(&participant),
        limit_config,
    });
    (manager, participant, listener)
}

fn fake_data_track(handle: u16, name: &str) -> Arc<FakeDataTrack> {
    let dt = Arc::new(FakeDataTrack::default());
    dt.pub_handle_returns(handle);
    dt.name_returns(name.to_string());
    dt
}

#[test]
fn test_data_track_manager_admission_and_close() {
    let limit_config = config::DEFAULT_CONFIG.limit.clone();
    let (manager, _participant, _listener) =
        new_up_data_track_manager_with_listener(limit_config.clone());
    let track = fake_data_track;
    let first = track(1, "first");
    assert_eq!(Reason::Ok, manager.add_published_data_track(first));
    let duplicate = track(1, "duplicate");
    assert_eq!(
        Reason::DuplicateHandle,
        manager.add_published_data_track(duplicate.clone())
    );
    assert_eq!(1, duplicate.close_call_count());
    for i in 2..=limit_config.max_data_tracks_per_participant {
        assert_eq!(
            Reason::Ok,
            manager.add_published_data_track(track(i as u16, &i.to_string()))
        );
    }
    let overflow = track(30, "overflow");
    assert_eq!(
        Reason::LimitExceeded,
        manager.add_published_data_track(overflow.clone())
    );
    assert_eq!(1, overflow.close_call_count());
    manager.close();
    assert!(manager.get_published_data_tracks().is_empty());
    let late = track(31, "late");
    assert_eq!(
        Reason::NotAllowed,
        manager.add_published_data_track(late.clone())
    );
    assert_eq!(1, late.close_call_count());
}

#[test]
fn test_data_track_manager_concurrent_duplicate() {
    let (manager, _participant, _listener) =
        new_up_data_track_manager_with_listener(Default::default());
    let results: Vec<Reason> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..16)
            .map(|_| s.spawn(|| manager.add_published_data_track(fake_data_track(1, "same"))))
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let accepted = results.iter().filter(|&&r| r == Reason::Ok).count();
    assert_eq!(1, accepted);
    assert_eq!(1, manager.get_published_data_tracks().len());
    manager.close();
}

#[test]
fn test_data_track_publication_notification_races_close() {
    let (manager, _participant, listener) =
        new_up_data_track_manager_with_listener(Default::default());
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let last_event = Arc::new(parking_lot::Mutex::new(""));
    {
        let last_event = last_event.clone();
        let entered_tx = parking_lot::Mutex::new(entered_tx);
        let release_rx = parking_lot::Mutex::new(release_rx);
        listener.on_data_track_published_calls(move |_, _| {
            let _ = entered_tx.lock().send(());
            let _ = release_rx.lock().recv();
            *last_event.lock() = "published";
        });
    }
    {
        let last_event = last_event.clone();
        listener.on_data_track_unpublished_calls(move |_, _| {
            *last_event.lock() = "unpublished";
        });
    }
    let dt = fake_data_track(1, "test");
    std::thread::scope(|s| {
        let done = s.spawn(|| manager.add_published_data_track(dt));
        entered_rx.recv().unwrap();
        manager.close();
        release_tx.send(()).unwrap();
        done.join().unwrap();
    });
    assert!(manager.get_published_data_tracks().is_empty());
    assert_eq!("unpublished", *last_event.lock());
}

#[test]
fn test_data_track_close_notifies_unpublish() {
    let (manager, _participant, listener) =
        new_up_data_track_manager_with_listener(Default::default());
    let dt = fake_data_track(1, "track");
    manager.add_published_data_track(dt.clone());
    manager.close();
    manager.close();
    assert_eq!(1, dt.close_call_count());
    assert_eq!(1, listener.on_data_track_unpublished_call_count());
    assert!(manager.get_published_data_tracks().is_empty());
}

// `OnDemandChanged` that records what it is told.
fn record_demand(reported: &Arc<Mutex<Vec<bool>>>) -> Option<Box<dyn Fn(bool) + Send + Sync>> {
    let reported = reported.clone();
    Some(Box::new(move |has_subscribers| {
        reported.lock().push(has_subscribers);
    }))
}

#[test]
fn test_data_track_demand() {
    let reported: Arc<Mutex<Vec<bool>>> = Arc::default();
    let require_reported = |expected: &[bool]| {
        eventually(
            || reported.lock().as_slice() == expected,
            SECOND.to_std(),
            (10 * MILLISECOND).to_std(),
        );
    };

    let dt = DataTrack::new(
        DataTrackParams {
            logger: logger::get_logger(),
            participant_id: Box::new(|| "pubID".into()),
            participant_identity: "pub".into(),
            bytes_track_stats: None,
            on_demand_changed: record_demand(&reported),
            demand_notify_queue: None,
            dynacast_pause_delay: Duration::ZERO,
        },
        &livekit::DataTrackInfo {
            pub_handle: 1,
            sid: "DTR_test".into(),
            name: "test".into(),
            ..Default::default()
        },
    );

    let sub = new_test_data_track_subscriber("subID", "sub", false);
    let res = dt.add_subscriber(sub.clone());
    assert_eq!(None, res.err());
    dt.remove_subscriber(&sub.id());

    dt.start_demand_updates();
    require_reported(&[false]);

    let res = dt.add_subscriber(sub.clone());
    assert_eq!(None, res.err());
    dt.notify_subscription_node(&"nodeB".into(), true);
    dt.remove_subscriber(&sub.id());
    require_reported(&[false, true]);

    dt.notify_subscription_node(&"nodeB".into(), false);
    require_reported(&[false, true, false]);

    dt.notify_subscription_node(&"nodeB".into(), true);
    dt.notify_subscription_node(&"nodeC".into(), true);
    require_reported(&[false, true, false, true]);
    dt.clear_subscriber_nodes();
    require_reported(&[false, true, false, true, false]);

    dt.close();
}

#[test]
fn test_data_track_get_all_subscribers() {
    let dt = DataTrack::new(
        DataTrackParams {
            logger: logger::get_logger(),
            participant_id: Box::new(|| "pubID".into()),
            participant_identity: "pub".into(),
            bytes_track_stats: None,
            on_demand_changed: None,
            demand_notify_queue: None,
            dynacast_pause_delay: Duration::ZERO,
        },
        &livekit::DataTrackInfo {
            pub_handle: 1,
            sid: "DTR_test".into(),
            name: "test".into(),
            ..Default::default()
        },
    );

    assert!(dt.get_all_subscribers().is_empty());

    let sub_a = new_test_data_track_subscriber("subA", "a", false);
    let sub_b = new_test_data_track_subscriber("subB", "b", false);
    for sub in [&sub_a, &sub_b] {
        let res = dt.add_subscriber(sub.clone());
        assert_eq!(None, res.err());
    }
    // `require.ElementsMatch`
    let mut all = dt.get_all_subscribers();
    all.sort();
    assert_eq!(vec![sub_a.id(), sub_b.id()], all);

    dt.remove_subscriber(&sub_a.id());
    assert_eq!(vec![sub_b.id()], dt.get_all_subscribers());

    dt.close();
}

// `newDemandRecordingDataTrack(t, offDelay)`: the track, and a function that gives a copy of
// what it reported. The test closes the track at its end (`t.Cleanup(dt.Close)`).
fn new_demand_recording_data_track(
    off_delay: Duration,
) -> (Arc<DataTrack>, impl Fn() -> Vec<bool>) {
    let reported: Arc<Mutex<Vec<bool>>> = Arc::default();
    let dt = DataTrack::new(
        DataTrackParams {
            logger: logger::get_logger(),
            participant_id: Box::new(|| "pubID".into()),
            participant_identity: "pub".into(),
            bytes_track_stats: None,
            on_demand_changed: record_demand(&reported),
            demand_notify_queue: None,
            dynacast_pause_delay: off_delay,
        },
        &livekit::DataTrackInfo {
            pub_handle: 1,
            sid: "DTR_test".into(),
            name: "test".into(),
            ..Default::default()
        },
    );
    (dt, move || reported.lock().clone())
}

// The publisher is told the track has no subscribers only once it has had none for the
// off delay, so a subscriber that leaves and comes back does not stop the data.
#[test]
fn test_data_track_demand_off_delay() {
    const OFF_DELAY: Duration = Duration::from_millis(200);
    let (dt, reported) = new_demand_recording_data_track(OFF_DELAY);
    dt.start_demand_updates();
    let sub = new_test_data_track_subscriber("subID", "sub", false);

    let res = dt.add_subscriber(sub.clone());
    assert_eq!(None, res.err());
    eventually(
        || reported() == [false, true],
        SECOND.to_std(),
        (5 * MILLISECOND).to_std(),
    );

    // leaves and comes back within the delay: nothing reported
    dt.remove_subscriber(&sub.id());
    std::thread::sleep((OFF_DELAY / 2).to_std());
    let res = dt.add_subscriber(sub.clone());
    assert_eq!(None, res.err());
    std::thread::sleep(OFF_DELAY.to_std());
    assert_eq!(vec![false, true], reported());

    // a subscriber on another node also keeps the data flowing
    dt.notify_subscription_node(&"nodeB".into(), true);
    dt.remove_subscriber(&sub.id());
    std::thread::sleep((OFF_DELAY * 3 / 2).to_std());
    assert_eq!(vec![false, true], reported());

    // gone for longer than the delay: reported once
    let start = time::now();
    dt.notify_subscription_node(&"nodeB".into(), false);
    eventually(
        || reported() == [false, true, false],
        SECOND.to_std(),
        (5 * MILLISECOND).to_std(),
    );
    assert!(time::since(start) >= OFF_DELAY);

    dt.close();
}

// After a migration, the publisher keeps sending until the subscriber nodes report again,
// and stops only if none does within the wait.
#[test]
fn test_data_track_demand_after_migration() {
    const WAIT: Duration = Duration::from_millis(200);

    {
        let name = "a subscriber node reports within the wait";
        let (dt, reported) = new_demand_recording_data_track(Duration::ZERO);
        dt.start_demand_updates_deferred(WAIT);
        eventually(
            || reported() == [true],
            SECOND.to_std(),
            (5 * MILLISECOND).to_std(),
        );

        dt.notify_subscription_node(&"nodeB".into(), true);
        std::thread::sleep((WAIT * 3 / 2).to_std());
        assert_eq!(vec![true], reported(), "{name}");

        // later changes follow the normal rules
        dt.notify_subscription_node(&"nodeB".into(), false);
        eventually(
            || reported() == [true, false],
            SECOND.to_std(),
            (5 * MILLISECOND).to_std(),
        );
        dt.close();
    }

    {
        let name = "no subscriber node reports";
        let (dt, reported) = new_demand_recording_data_track(Duration::ZERO);
        let start = time::now();
        dt.start_demand_updates_deferred(WAIT);
        eventually(
            || reported() == [true, false],
            SECOND.to_std(),
            (5 * MILLISECOND).to_std(),
        );
        assert!(time::since(start) >= WAIT, "{name}");
        dt.close();
    }

    {
        let name = "a node that reports no subscribers does not cut the wait short";
        let (dt, reported) = new_demand_recording_data_track(Duration::ZERO);
        dt.start_demand_updates_deferred(WAIT);
        dt.notify_subscription_node(&"nodeB".into(), false);
        std::thread::sleep((WAIT / 2).to_std());
        assert_eq!(vec![true], reported(), "{name}");

        // another node, slower to report, still finds the track on
        dt.notify_subscription_node(&"nodeC".into(), true);
        std::thread::sleep(WAIT.to_std());
        assert_eq!(vec![true], reported(), "{name}");
        dt.close();
    }

    {
        let name = "already has a local subscriber";
        let (dt, reported) = new_demand_recording_data_track(Duration::ZERO);
        let res = dt.add_subscriber(new_test_data_track_subscriber("subID", "sub", false));
        assert_eq!(None, res.err(), "{name}");
        dt.start_demand_updates_deferred(WAIT);
        std::thread::sleep((WAIT * 3 / 2).to_std());
        assert_eq!(vec![true], reported(), "{name}");
        dt.close();
    }
}

#[test]
fn test_data_track_resend_demand() {
    let (dt, reported) = new_demand_recording_data_track(time::HOUR);

    // nothing to resend before demand updates start
    dt.resend_demand();
    std::thread::sleep((20 * MILLISECOND).to_std());
    assert!(reported().is_empty());

    dt.start_demand_updates();
    dt.notify_subscription_node(&"nodeB".into(), true);
    dt.resend_demand();
    eventually(
        || reported() == [false, true, true],
        SECOND.to_std(),
        (5 * MILLISECOND).to_std(),
    );

    // while the off delay runs, the publisher was last told there are subscribers
    dt.notify_subscription_node(&"nodeB".into(), false);
    dt.resend_demand();
    eventually(
        || reported() == [false, true, true, true],
        SECOND.to_std(),
        (5 * MILLISECOND).to_std(),
    );

    dt.close();
}

// ------------------------------------------------
// New for Musivum, from here on.

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

// What a publisher sends: a packet without extensions that starts a frame, and one with two
// extensions (E2EE and user timestamp) that ends it, both under the publisher's handle 7.
const IN_0: &str = "10000007006400050102030468656c6c6f";
const IN_1: &str =
    "0c00000700650005010203050006010d030102030405060708090a0b0c0208010203040506070800deadbeef0001";

struct Subscribed {
    dt: Arc<DataTrack>,
    bytes: Arc<BytesTrackStats>,
    sub1: Arc<FakeLocalParticipant>,
    tl1: Arc<FakeParticipantTelemetryListener>,
    tr1: Arc<FakeDataTrackTransport>,
    ddt1: Arc<dyn types::DataDownTrack>,
    tr2: Arc<FakeDataTrackTransport>,
    ddt2: Arc<dyn types::DataDownTrack>,
}

fn new_subscriber_with_transport(
    id: &str,
    identity: &str,
    handle: u16,
    tr: &Arc<FakeDataTrackTransport>,
) -> Arc<FakeLocalParticipant> {
    let sub = new_test_data_track_subscriber(id, identity, false);
    sub.get_next_subscribed_data_track_handle_returns(handle);
    sub.get_data_track_transport_returns(tr.clone());
    sub
}

// A data track under the handle 7 with byte statistics and two subscribers, whose down
// tracks have the handles 0x1234 and 0x00ab.
fn new_subscribed_data_track() -> Subscribed {
    let bytes = BytesTrackStats::new(
        "",
        &"DTR_test".into(),
        &"pubID".into(),
        || Arc::new(FakeParticipantTelemetryListener::default()),
        None,
    );
    let dt = DataTrack::new(
        DataTrackParams {
            logger: logger::get_logger(),
            participant_id: Box::new(|| "pubID".into()),
            participant_identity: "pub".into(),
            bytes_track_stats: Some(bytes.clone()),
            on_demand_changed: None,
            demand_notify_queue: None,
            dynacast_pause_delay: Duration::ZERO,
        },
        &livekit::DataTrackInfo {
            pub_handle: 7,
            sid: "DTR_test".into(),
            name: "test".into(),
            ..Default::default()
        },
    );

    let tr1 = Arc::new(FakeDataTrackTransport::default());
    let tr2 = Arc::new(FakeDataTrackTransport::default());
    let sub1 = new_subscriber_with_transport("sub1ID", "sub1", 0x1234, &tr1);
    let tl1 = Arc::new(FakeParticipantTelemetryListener::default());
    sub1.get_telemetry_listener_returns(tl1.clone());
    let sub2 = new_subscriber_with_transport("sub2ID", "sub2", 0x00ab, &tr2);
    let ddt1 = dt.add_subscriber(sub1.clone()).unwrap().unwrap();
    let ddt2 = dt.add_subscriber(sub2).unwrap().unwrap();
    Subscribed {
        dt,
        bytes,
        sub1,
        tl1,
        tr1,
        ddt1,
        tr2,
        ddt2,
    }
}

// As the participant does with what arrives: the packet is parsed, and goes to the track
// with the bytes it came in.
fn handle_raw(dt: &DataTrack, raw: &str, arrival_time: i64) {
    let raw = Bytes::from(unhex(raw));
    let mut packet = datatrack::Packet::default();
    packet.unmarshal(&raw).unwrap();
    dt.handle_packet(&raw, &packet, arrival_time);
}

fn stats_of(dt: &DataTrack) -> DataTrackStatsInner {
    dt.stats.inner.lock().clone()
}

#[test]
fn a_packet_arrives_at_each_subscribed_down_track_under_its_handle() {
    let s = new_subscribed_data_track();
    assert_eq!(4660, s.ddt1.handle());
    assert_eq!(171, s.ddt2.handle());

    // a subscriber subscribes once
    let res = s.dt.add_subscriber(s.sub1.clone());
    assert_eq!(Some(Error::AlreadySubscribed), res.err());
    assert_eq!("already subscribed", Error::AlreadySubscribed.to_string());

    // the handle is the down track's, the rest of the packet is as it came
    let expected = [
        (
            IN_0,
            "10001234006400050102030468656c6c6f",
            "100000ab006400050102030468656c6c6f",
        ),
        (
            IN_1,
            "0c00123400650005010203050006010d030102030405060708090a0b0c0208010203040506070800deadbeef0001",
            "0c0000ab00650005010203050006010d030102030405060708090a0b0c0208010203040506070800deadbeef0001",
        ),
    ];
    for (i, (raw, out1, out2)) in expected.into_iter().enumerate() {
        handle_raw(&s.dt, raw, 1000 + i as i64);
        assert_eq!(i + 1, s.tr1.send_data_track_message_call_count());
        assert_eq!(i + 1, s.tr2.send_data_track_message_call_count());
        assert_eq!(
            unhex(out1),
            s.tr1.send_data_track_message_args_for_call(i),
            "packet {i}"
        );
        assert_eq!(
            unhex(out2),
            s.tr2.send_data_track_message_args_for_call(i),
            "packet {i}"
        );
    }

    // the track counts what arrived, with the bytes as they came
    let stats = stats_of(&s.dt);
    assert_eq!(1000, stats.start_time);
    assert_eq!(0, stats.end_time);
    assert_eq!(101, stats.highest_sequence_number);
    assert_eq!(2, stats.num_packets);
    assert_eq!(0, stats.num_packets_lost);
    assert_eq!(0, stats.num_packets_out_of_order);
    assert_eq!(1, stats.num_frames);
    assert_eq!(63, stats.num_bytes);

    // the bytes are counted as they came, by the track's statistics,
    let totals = s.bytes.get_traffic_totals();
    assert_eq!(63, totals.recv_bytes);
    assert_eq!(2, totals.recv_messages);
    assert_eq!(0, totals.send_bytes);
    assert_eq!(0, totals.send_messages);
    // and as they went, by the statistics of each down track, which tell the subscriber's
    // telemetry when the down track is closed
    s.ddt1.close();
    eventually(
        || s.tl1.on_track_stats_call_count() == 1,
        (5 * SECOND).to_std(),
        (10 * MILLISECOND).to_std(),
    );
    let (key, stat) = s.tl1.on_track_stats_args_for_call(0);
    assert_eq!(
        telemetry::stats_key_for_data(
            "",
            livekit::StreamType::Downstream,
            "sub1ID".into(),
            "DTR_test".into()
        ),
        key
    );
    assert_eq!(1, stat.streams.len());
    assert_eq!(63, stat.streams[0].primary_bytes);
    assert_eq!(2, stat.streams[0].primary_packets);
    s.ddt2.close();
    s.dt.close();

    assert_eq!(7, s.dt.pub_handle());
    assert_eq!("DTR_test", s.dt.id().as_str());
    assert_eq!("test", s.dt.name());
    assert_eq!("pubID", s.dt.publisher_id().as_str());
    assert_eq!("pub", s.dt.publisher_identity().as_str());
    assert_eq!(7, s.dt.to_proto().pub_handle);
}

#[test]
fn a_closed_down_track_gets_nothing_more() {
    let s = new_subscribed_data_track();
    handle_raw(&s.dt, IN_0, 1000);
    handle_raw(&s.dt, IN_1, 1001);

    // removed as a subscriber, the down track is closed and says so once
    let closed = Arc::new(AtomicUsize::new(0));
    {
        let closed = closed.clone();
        s.ddt2.on_close(Some(Box::new(move || {
            closed.fetch_add(1, Ordering::SeqCst);
        })));
    }
    s.dt.remove_subscriber(&"sub2ID".into());
    assert_eq!(1, closed.load(Ordering::SeqCst));
    assert!(!s.dt.is_subscriber(&"sub2ID".into()));
    assert!(s.dt.is_subscriber(&"sub1ID".into()));
    s.ddt2.close();
    assert_eq!(1, closed.load(Ordering::SeqCst));
    // a callback set on a closed down track is called at once
    let late = Arc::new(AtomicUsize::new(0));
    {
        let late = late.clone();
        s.ddt2.on_close(Some(Box::new(move || {
            late.fetch_add(1, Ordering::SeqCst);
        })));
    }
    assert_eq!(1, late.load(Ordering::SeqCst));

    handle_raw(&s.dt, IN_0, 1002);
    assert_eq!(3, s.tr1.send_data_track_message_call_count());
    assert_eq!(2, s.tr2.send_data_track_message_call_count());

    // A down track that is closed by itself gets nothing more either, and stays a
    // subscription of the track.
    s.ddt1.close();
    handle_raw(&s.dt, IN_0, 1003);
    assert_eq!(3, s.tr1.send_data_track_message_call_count());
    assert!(s.dt.is_subscriber(&"sub1ID".into()));
    let res = s.dt.add_subscriber(s.sub1.clone());
    assert_eq!(Some(Error::AlreadySubscribed), res.err());

    let d1 = fakes::downcast::<DataDownTrack>(s.ddt1.clone());
    assert!(d1.subscriber_id().as_str().starts_with("sub1ID:"));
    assert_eq!("DTR_test", d1.id().as_str());
    assert_eq!("test", d1.name());
    let publish_data_track = d1.publish_data_track().unwrap();
    assert!(std::ptr::addr_eq(
        Arc::as_ptr(&publish_data_track),
        Arc::as_ptr(&s.dt)
    ));
    drop(publish_data_track);

    // a transport that fails is asked once per packet
    let tr3 = Arc::new(FakeDataTrackTransport::default());
    tr3.send_data_track_message_returns(Err(Error::TransportFailure));
    let sub3 = new_subscriber_with_transport("sub3ID", "sub3", 9, &tr3);
    assert_eq!(None, s.dt.add_subscriber(sub3).err());
    handle_raw(&s.dt, IN_0, 1004);
    assert_eq!(1, tr3.send_data_track_message_call_count());

    // a closed track takes no new subscriber, the ones it has still get packets
    s.dt.close();
    let tr4 = Arc::new(FakeDataTrackTransport::default());
    let sub4 = new_subscriber_with_transport("sub4ID", "sub4", 10, &tr4);
    let res = s.dt.add_subscriber(sub4);
    assert_eq!(Some(Error::ReceiverClosed), res.as_ref().err().cloned());
    assert!(res.is_err_and(|err| err.to_string() == "datatrack is closed"));
    assert!(!s.dt.is_subscriber(&"sub4ID".into()));
    handle_raw(&s.dt, IN_0, 1005);
    assert_eq!(2, tr3.send_data_track_message_call_count());
    assert_eq!(0, tr4.send_data_track_message_call_count());

    // the packets that came again were counted as out of order, the one after the close
    // by its bytes only
    let stats = stats_of(&s.dt);
    assert_eq!(1000, stats.start_time);
    assert_ne!(0, stats.end_time);
    assert_eq!(101, stats.highest_sequence_number);
    assert_eq!(5, stats.num_packets);
    assert_eq!(0, stats.num_packets_lost);
    assert_eq!(3, stats.num_packets_out_of_order);
    assert_eq!(1, stats.num_frames);
    assert_eq!(131, stats.num_bytes);
}

// What Go's garbage collector does by itself: a track that nobody holds any more goes, with
// subscribers and down tracks in it, and a down track that is still held outlives it.
#[test]
fn a_down_track_does_not_keep_its_data_track() {
    let Subscribed {
        dt,
        bytes,
        ddt1,
        ddt2,
        ..
    } = new_subscribed_data_track();
    let weak = Arc::downgrade(&dt);
    drop(dt);
    assert!(weak.upgrade().is_none());

    assert!(ddt1.publish_data_track().is_none());
    let d1 = fakes::downcast::<DataDownTrack>(ddt1.clone());
    assert_eq!("", d1.id().as_str());
    assert_eq!("", d1.name());
    let closed = Arc::new(AtomicUsize::new(0));
    {
        let closed = closed.clone();
        ddt1.on_close(Some(Box::new(move || {
            closed.fetch_add(1, Ordering::SeqCst);
        })));
    }
    ddt1.close();
    assert_eq!(1, closed.load(Ordering::SeqCst));
    ddt2.close();
    bytes.stop();

    // and no down track is made for a track that is gone
    let res = DataDownTrack::new(DataDownTrackParams {
        logger: logger::get_logger(),
        subscriber_id: "subID".into(),
        publish_data_track: weak,
        handle: 1,
        transport: Arc::new(FakeDataTrackTransport::default()),
        bytes_track_stats: None,
    });
    assert_eq!(Some(Error::ReceiverClosed), res.err());
}

// Ported from LiveKit, pkg/rtc/room_test.go at v1.14.1.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The two `init()` have no counterpart: the counters of
// `telemetry::prometheus` need no `Init`, the logger no configuration, and
// `roomUpdateInterval = defaultDelay` is the value `ROOM_UPDATE_INTERVAL` has in a test build
// (room.rs). `newRoomWithParticipants` gives the room `FakeTelemetryService` where upstream
// builds the real telemetry service around a webhook notifier with a fake key provider:
// that service is not ported, and no test here looks at what reaches telemetry or its
// webhooks, so nothing that is asserted is lost. `t.Cleanup(rm.Close)` is a guard that closes
// the room when it is dropped (`TestRoom`). `WebRTCConfig{}` is a configuration of the node
// with the receiver's sizes zero, as in the original, made once. A `t.Run` is a block that
// names its subtest in the messages of its assertions; a table is a loop.
// `require.Empty(t, manager.tracks)` of `TestClosedTrackNotRegistered` asks the manager for
// the one track's info, as the map is private to its module.
// `TestJoinWatchdogRegistersCloseCleanup` records the callback with a stub installed before
// the participant joins, as the fake does not keep the callbacks it is handed; and its
// participant is one that joins, not one of the room's from the start. The tests of the
// agents' dispatches and of egress are not here: a comment says so at their place. Not ported
// either, as Musivum has no agents and no egress: room_agent_test.go and
// room_dispatch_test.go, which test the agents' dispatches of the room, and egress_test.go,
// which tests egress.go.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, LazyLock};
use std::time::Duration as StdDuration;

use parking_lot::Mutex;

use super::*;
use crate::config;
use crate::go::atomic;
use crate::go::time;
use crate::protocol::livekit;
use crate::rtc::config::{ReceiverConfig, WebRtcConfig};
use crate::rtc::testutils::{new_mock_participant, new_mock_track};
use crate::rtc::types::{
    self, FakeLocalParticipant, FakeMediaTrack, LocalParticipant as _, Participant as _,
};
use crate::sfu;
use crate::sfu::audio;
use crate::telemetry::FakeTelemetryService;
use crate::testutils::{eventually_async, fakes, with_timeout_async};

const NUM_PARTICIPANTS: usize = 3;
const DEFAULT_DELAY: StdDuration = StdDuration::from_millis(10);
const AUDIO_UPDATE_INTERVAL: u32 = 25;

pub(in crate::rtc) fn ice_servers_for_room() -> Vec<livekit::IceServer> {
    vec![livekit::IceServer {
        urls: vec!["stun:stun.l.google.com:19302".to_string()],
        ..Default::default()
    }]
}

// `p == op` of two interfaces upstream: the same participant.
fn same<T: ?Sized, U: ?Sized>(a: &Arc<T>, b: &Arc<U>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

fn downcast(p: &Arc<dyn types::LocalParticipant>) -> Arc<FakeLocalParticipant> {
    fakes::downcast::<FakeLocalParticipant>(p.clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_joined_state() {
    {
        let name = "new room should return joinedAt 0";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 0,
            ..Default::default()
        });
        assert_eq!(0, rm.first_joined_at(), "{name}");
        assert_eq!(0, rm.last_left_at(), "{name}");
    }

    {
        let name = "should be current time when a participant joins";
        let s = time::now().unix_secs();
        let rm = new_room_with_participants(TestRoomOpts {
            num: 1,
            ..Default::default()
        });
        assert!(s <= rm.first_joined_at(), "{name}");
        assert_eq!(0, rm.last_left_at(), "{name}");
    }

    {
        let name = "should be set when a participant leaves";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 1,
            ..Default::default()
        });
        let p0 = rm.get_participants()[0].clone();
        let s = time::now().unix_secs();
        rm.remove_participant(
            &p0.identity(),
            &p0.id(),
            types::ParticipantCloseReason::ClientRequestLeave,
        );
        assert!(s <= rm.last_left_at(), "{name}");
    }

    {
        let name = "LastLeftAt should be set when there are still participants in the room";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            ..Default::default()
        });
        let p0 = rm.get_participants()[0].clone();
        rm.remove_participant(
            &p0.identity(),
            &p0.id(),
            types::ParticipantCloseReason::ClientRequestLeave,
        );
        assert!(rm.last_left_at() > 0, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_room_join() {
    {
        let name = "joining returns existing participant data";
        let rm = new_room_with_participants(TestRoomOpts {
            num: NUM_PARTICIPANTS,
            ..Default::default()
        });
        let p_new = new_mock_participant(
            "new".into(),
            types::ProtocolVersion(types::CURRENT_PROTOCOL),
            false,
            false,
            rm.local_participant_listener(),
        );

        let _ = rm.join(p_new.clone(), None, None, &ice_servers_for_room());

        // expect new participant to get a JoinReply
        let res = p_new.send_join_response_args_for_call(0);
        assert_eq!(
            livekit::RoomId::from(&res.room.as_ref().unwrap().sid),
            rm.id(),
            "{name}"
        );
        assert_eq!(NUM_PARTICIPANTS, res.other_participants.len(), "{name}");
        assert_eq!(NUM_PARTICIPANTS + 1, rm.get_participants().len(), "{name}");
        assert!(!res.ice_servers.is_empty(), "{name}");
    }

    {
        let name = "subscribe to existing channels upon join";
        let num_existing = 3;
        let rm = new_room_with_participants(TestRoomOpts {
            num: num_existing,
            ..Default::default()
        });
        let lpl = rm.local_participant_listener();
        let p = new_mock_participant(
            "new".into(),
            types::ProtocolVersion(types::CURRENT_PROTOCOL),
            false,
            false,
            lpl.clone(),
        );

        let err = rm.join(
            p.clone(),
            None,
            Some(ParticipantOptions {
                auto_subscribe: true,
                ..Default::default()
            }),
            &ice_servers_for_room(),
        );
        assert_eq!(Ok(()), err, "{name}");

        p.state_returns(livekit::participant_info::State::Active);
        lpl.on_state_change(p.clone());

        // it should become a subscriber when connectivity changes
        let mut num_tracks = 0;
        for op in rm.get_participants() {
            if same(&p, &op) {
                continue;
            }

            num_tracks += op.get_published_tracks().len();
        }
        assert_eq!(num_tracks, p.subscribe_to_track_call_count(), "{name}");
    }

    {
        let name = "participant state change is broadcasted to others";
        let rm = new_room_with_participants(TestRoomOpts {
            num: NUM_PARTICIPANTS,
            ..Default::default()
        });
        let changed_participant: Arc<Mutex<Option<Arc<dyn types::Participant>>>> = Arc::default();
        {
            let changed_participant = changed_participant.clone();
            rm.on_participant_changed(move |participant| {
                *changed_participant.lock() = Some(participant);
            });
        }
        let participants = rm.get_participants();
        let p = downcast(&participants[0]);
        let disconnected_participant = downcast(&participants[1]);
        disconnected_participant.state_returns(livekit::participant_info::State::Disconnected);

        rm.remove_participant(
            &p.identity(),
            &p.id(),
            types::ParticipantCloseReason::ClientRequestLeave,
        );
        tokio::time::sleep(DEFAULT_DELAY).await;

        assert!(
            changed_participant
                .lock()
                .as_ref()
                .is_some_and(|changed| same(&p, changed)),
            "{name}"
        );

        let mut num_updates = 0;
        for op in &participants {
            if same(op, &p) || same(op, &disconnected_participant) {
                assert_eq!(0, p.send_participant_update_call_count(), "{name}");
                continue;
            }
            let fake_p = downcast(op);
            assert_eq!(1, fake_p.send_participant_update_call_count(), "{name}");
            num_updates += 1;
        }
        assert_eq!(NUM_PARTICIPANTS - 2, num_updates, "{name}");
    }

    {
        let name = "cannot exceed max participants";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 1,
            ..Default::default()
        });
        rm.lock.write().proto_room.max_participants = 1;
        let p = new_mock_participant(
            "second".into(),
            types::ProtocolVersion(0),
            false,
            false,
            rm.local_participant_listener(),
        );

        let err = rm.join(p, None, None, &ice_servers_for_room());
        assert_eq!(Err(Error::MaxParticipantsExceeded), err, "{name}");
    }
}

// various state changes to participant and that others are receiving update
#[tokio::test(flavor = "multi_thread")]
async fn test_participant_update() {
    type Action = fn(&dyn types::LocalParticipant);
    let tests: [(&str, bool, Action); 3] = [
        ("track mutes are sent to everyone", true, |p| {
            p.set_track_muted(
                &livekit::MuteTrackRequest {
                    muted: true,
                    ..Default::default()
                },
                false,
            );
        }),
        ("track metadata updates are sent to everyone", true, |p| {
            p.set_metadata("");
        }),
        (
            "track publishes are sent to existing participants",
            true,
            |p| {
                p.add_track(&livekit::AddTrackRequest {
                    r#type: livekit::TrackType::Video as i32,
                    ..Default::default()
                });
            },
        ),
    ];

    for (name, send_to_sender, action) in tests {
        let rm = new_room_with_participants(TestRoomOpts {
            num: 3,
            ..Default::default()
        });
        // remember how many times send has been called for each
        let mut call_counts: HashMap<livekit::ParticipantId, usize> = HashMap::new();
        for p in rm.get_participants() {
            let fp = downcast(&p);
            call_counts.insert(p.id(), fp.send_participant_update_call_count());
        }

        let sender = rm.get_participants()[0].clone();
        action(&*sender);

        // go through the other participants, make sure they've received update
        for p in rm.get_participants() {
            let mut expected = call_counts[&p.id()];
            if !same(&p, &sender) || send_to_sender {
                expected += 1;
            }
            let fp = downcast(&p);
            assert_eq!(expected, fp.send_participant_update_call_count(), "{name}");
        }
    }
}

type Validate = Box<dyn Fn(&str, &Room, &[ParticipantUpdate])>;

#[derive(Default)]
struct PushAndDequeueCase {
    name: &'static str,
    pi: livekit::ParticipantInfo,
    close_reason: types::ParticipantCloseReason,
    immediate: bool,
    existing: Option<ParticipantUpdate>,
    expected: Vec<ParticipantUpdate>,
    validate: Option<Validate>,
}

#[tokio::test(flavor = "multi_thread")]
async fn test_push_and_dequeue_updates() {
    let identity: &'static str = "test_user";
    let publisher1v1 = livekit::ParticipantInfo {
        identity: identity.to_string(),
        sid: "1".to_string(),
        is_publisher: true,
        version: 1,
        joined_at: 0,
        ..Default::default()
    };
    let publisher1v2 = livekit::ParticipantInfo {
        identity: identity.to_string(),
        sid: "1".to_string(),
        is_publisher: true,
        version: 2,
        joined_at: 1,
        ..Default::default()
    };
    let publisher2 = livekit::ParticipantInfo {
        identity: identity.to_string(),
        sid: "2".to_string(),
        is_publisher: true,
        version: 1,
        joined_at: 2,
        ..Default::default()
    };
    let subscriber1v1 = livekit::ParticipantInfo {
        identity: identity.to_string(),
        sid: "1".to_string(),
        version: 1,
        joined_at: 0,
        ..Default::default()
    };
    let subscriber1v2 = livekit::ParticipantInfo {
        identity: identity.to_string(),
        sid: "1".to_string(),
        version: 2,
        joined_at: 1,
        ..Default::default()
    };

    fn require_pi_equals(name: &str, a: &livekit::ParticipantInfo, b: &livekit::ParticipantInfo) {
        assert_eq!(a.sid, b.sid, "{name}");
        assert_eq!(a.identity, b.identity, "{name}");
        assert_eq!(a.version, b.version, "{name}");
    }
    let queued = move |rm: &Room| {
        rm.batched_updates_mu
            .lock()
            .batched_updates
            .get(&livekit::ParticipantIdentity::from(identity))
            .cloned()
    };
    let update = |pi: &livekit::ParticipantInfo| ParticipantUpdate {
        participant_info: pi.clone(),
        ..Default::default()
    };

    let test_cases = vec![
        PushAndDequeueCase {
            name: "publisher updates are immediate",
            pi: publisher1v1.clone(),
            expected: vec![update(&publisher1v1)],
            ..Default::default()
        },
        PushAndDequeueCase {
            name: "subscriber updates are queued",
            pi: subscriber1v1.clone(),
            ..Default::default()
        },
        PushAndDequeueCase {
            name: "last version is enqueued",
            pi: subscriber1v2.clone(),
            // clone the existing value since it can be modified when setting to disconnected
            existing: Some(update(&subscriber1v1)),
            validate: Some({
                let subscriber1v2 = subscriber1v2.clone();
                Box::new(move |name, rm, _| {
                    let queued = queued(rm);
                    assert!(queued.is_some(), "{name}");
                    require_pi_equals(name, &subscriber1v2, &queued.unwrap().participant_info);
                })
            }),
            ..Default::default()
        },
        PushAndDequeueCase {
            name: "latest version when immediate",
            pi: subscriber1v2.clone(),
            existing: Some(update(&subscriber1v1)),
            immediate: true,
            expected: vec![update(&subscriber1v2)],
            validate: Some(Box::new(move |name, rm, _| {
                let queued = queued(rm);
                assert!(queued.is_none(), "{name}");
            })),
            ..Default::default()
        },
        PushAndDequeueCase {
            name: "out of order updates are rejected",
            pi: subscriber1v1.clone(),
            existing: Some(update(&subscriber1v2)),
            validate: Some({
                let subscriber1v2 = subscriber1v2.clone();
                Box::new(move |name, rm, _| {
                    let queued = queued(rm);
                    require_pi_equals(name, &subscriber1v2, &queued.unwrap().participant_info);
                })
            }),
            ..Default::default()
        },
        PushAndDequeueCase {
            name: "sid change is broadcasted immediately with synthsized disconnect",
            pi: publisher2.clone(),
            // just to test if update contain the close reason
            close_reason: types::ParticipantCloseReason::ServiceRequestRemoveParticipant,
            existing: Some(ParticipantUpdate {
                participant_info: subscriber1v2.clone(),
                close_reason: types::ParticipantCloseReason::Stale,
                ..Default::default()
            }),
            expected: vec![
                ParticipantUpdate {
                    participant_info: livekit::ParticipantInfo {
                        identity: identity.to_string(),
                        sid: "1".to_string(),
                        version: 2,
                        state: livekit::participant_info::State::Disconnected as i32,
                        ..Default::default()
                    },
                    is_synthesized_disconnect: true,
                    close_reason: types::ParticipantCloseReason::Stale,
                },
                ParticipantUpdate {
                    participant_info: publisher2.clone(),
                    close_reason: types::ParticipantCloseReason::ServiceRequestRemoveParticipant,
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
        PushAndDequeueCase {
            name: "when switching to publisher, queue is cleared",
            pi: publisher1v2.clone(),
            existing: Some(update(&subscriber1v1)),
            expected: vec![update(&publisher1v2)],
            validate: Some(Box::new(|name, rm, _| {
                assert!(
                    rm.batched_updates_mu.lock().batched_updates.is_empty(),
                    "{name}"
                );
            })),
            ..Default::default()
        },
    ];

    for tc in test_cases {
        let name = tc.name;
        let rm = new_room_with_participants(TestRoomOpts {
            num: 1,
            ..Default::default()
        });
        if let Some(existing) = &tc.existing {
            rm.batched_updates_mu.lock().batched_updates.insert(
                livekit::ParticipantIdentity::from(&existing.participant_info.identity),
                existing.clone(),
            );
        }
        let mut b = rm.batched_updates_mu.lock();
        let updates = push_and_dequeue_updates(
            tc.pi.clone(),
            tc.close_reason,
            tc.immediate,
            rm.get_participant(&livekit::ParticipantIdentity::from(&tc.pi.identity))
                .as_deref()
                .map(|p| p as &dyn types::Participant),
            &mut b.batched_updates,
        );
        drop(b);
        assert_eq!(tc.expected.len(), updates.len(), "{name}");
        for (i, item) in tc.expected.iter().enumerate() {
            require_pi_equals(name, &item.participant_info, &updates[i].participant_info);
            assert_eq!(
                item.is_synthesized_disconnect, updates[i].is_synthesized_disconnect,
                "{name}"
            );
            assert_eq!(item.close_reason, updates[i].close_reason, "{name}");
        }

        if let Some(validate) = &tc.validate {
            validate(name, &rm, &updates);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_room_closure() {
    {
        let name = "room closes after participant leaves";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 1,
            ..Default::default()
        });
        let closed: Arc<Mutex<(bool, types::RoomCloseReason)>> = Arc::default();
        {
            let closed = closed.clone();
            rm.on_close(move |reason| {
                *closed.lock() = (true, reason);
            });
        }
        let p = rm.get_participants()[0].clone();
        // allows immediate close after
        rm.lock.write().proto_room.empty_timeout = 0;
        rm.remove_participant(
            &p.identity(),
            &p.id(),
            types::ParticipantCloseReason::ClientRequestLeave,
        );

        tokio::time::sleep(
            StdDuration::from_secs(rm.to_proto().departure_timeout as u64) + DEFAULT_DELAY,
        )
        .await;

        rm.close_if_empty();
        assert_eq!(0, rm.get_participants().len(), "{name}");
        let (is_closed, close_reason) = *closed.lock();
        assert!(is_closed, "{name}");
        assert_eq!(types::RoomCloseReason::IdleTimeout, close_reason, "{name}");

        assert_eq!(
            Err(Error::RoomClosed),
            rm.join(p, None, None, &ice_servers_for_room()),
            "{name}"
        );
    }

    // the idle check runs every second and can land while the last participant
    // is still closing, when the room is empty but its departure has not been
    // recorded yet
    let close_during_remove = |prior_departure: bool| -> bool {
        let rm = new_room_with_participants(TestRoomOpts {
            num: 1,
            ..Default::default()
        });
        let is_closed = Arc::new(atomic::Bool::new(false));
        {
            let is_closed = is_closed.clone();
            rm.on_close(move |_| {
                is_closed.store(true);
            });
        }

        {
            let mut r = rm.lock.write();
            r.proto_room.departure_timeout = 20;
            if prior_departure {
                // someone left earlier in the session, so a departure is recorded
                r.proto_room.creation_time = time::now().unix_secs();
                rm.left_at.store(time::now().add(-time::MINUTE).unix_secs());
            } else {
                // older than the empty timeout, as a room in a call for a while is
                r.proto_room.creation_time = time::now().add(-10 * time::MINUTE).unix_secs();
            }
        }

        let p = downcast(&rm.get_participants()[0]);
        // `closing` and `release`, channels that are closed upstream
        let closing = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        {
            let (closing, release) = (closing.clone(), release.clone());
            p.close_stub(move |_, _, _| {
                closing.wait();
                release.wait();
                Ok(())
            });
        }

        let remove = {
            let (rm, p) = (rm.0.clone(), p.clone());
            std::thread::spawn(move || {
                rm.remove_participant(
                    &p.identity(),
                    &p.id(),
                    types::ParticipantCloseReason::ClientRequestLeave,
                );
            })
        };

        closing.wait();
        assert!(rm.get_participants().is_empty());
        rm.close_if_empty();
        release.wait();
        remove.join().unwrap();

        is_closed.load()
    };

    {
        let name = "room does not close while the last participant is closing";
        assert!(!close_during_remove(false), "{name}");
    }

    {
        let name =
            "room does not close while the last participant is closing, after an earlier departure";
        assert!(!close_during_remove(true), "{name}");
    }

    {
        let name = "room does not close before empty timeout";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 0,
            ..Default::default()
        });
        let closed: Arc<Mutex<(bool, types::RoomCloseReason)>> = Arc::default();
        {
            let closed = closed.clone();
            rm.on_close(move |reason| {
                *closed.lock() = (true, reason);
            });
        }
        assert_ne!(0, rm.lock.read().proto_room.empty_timeout, "{name}");
        rm.close_if_empty();
        let (is_closed, close_reason) = *closed.lock();
        assert!(!is_closed, "{name}");
        assert_eq!(types::RoomCloseReason::Unknown, close_reason, "{name}");
    }

    {
        let name = "room closes after empty timeout";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 0,
            ..Default::default()
        });
        let closed: Arc<Mutex<(bool, types::RoomCloseReason)>> = Arc::default();
        {
            let closed = closed.clone();
            rm.on_close(move |reason| {
                *closed.lock() = (true, reason);
            });
        }
        rm.lock.write().proto_room.empty_timeout = 1;

        tokio::time::sleep(StdDuration::from_millis(1010)).await;
        rm.close_if_empty();
        let (is_closed, close_reason) = *closed.lock();
        assert!(is_closed, "{name}");
        assert_eq!(types::RoomCloseReason::IdleTimeout, close_reason, "{name}");
    }
}

/// New for Musivum: a room is torn down also when closing one of its participants panics.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_room_whose_participant_panics_as_it_closes_is_torn_down() {
    let rm = new_room_with_participants(TestRoomOpts {
        num: 3,
        ..Default::default()
    });
    let closed = Arc::new(AtomicBool::new(false));
    {
        let closed = closed.clone();
        rm.on_close(move |_| closed.store(true, Ordering::SeqCst));
    }
    let participants: Vec<_> = rm.get_participants().iter().map(downcast).collect();
    for p in &participants[..2] {
        p.close_stub(|_, _, _| panic!("boom"));
    }

    let room = rm.0.clone();
    let close = std::thread::spawn(move || room.close(types::RoomCloseReason::ApiDelete));
    let panic = close.join().unwrap_err();

    assert_eq!(Some(&"boom"), panic.downcast_ref::<&str>());
    assert!(closed.load(Ordering::SeqCst), "the room was not torn down");
    for p in &participants {
        assert_eq!(1, p.close_call_count());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_new_track() {
    {
        let name = "new track should be added to ready participants";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 3,
            ..Default::default()
        });
        let lpl = rm.local_participant_listener();

        let participants = rm.get_participants();
        let p0 = downcast(&participants[0]);
        p0.state_returns(livekit::participant_info::State::Joined);
        let p1 = downcast(&participants[1]);
        p1.state_returns(livekit::participant_info::State::Active);

        let publisher = downcast(&participants[2]);

        // pub adds track
        let track = new_mock_track(livekit::TrackType::Video, "webcam");
        lpl.on_track_published(publisher, track);

        // only p1 should've been subscribed to
        assert_eq!(0, p0.subscribe_to_track_call_count(), "{name}");
        assert_eq!(1, p1.subscribe_to_track_call_count(), "{name}");
    }

    // a one-shot signalling participant (WHIP) subscribes synchronously and the track
    // resolver takes the room lock again; holding it across SubscribeToTrack deadlocks
    // the room as soon as a writer queues in between
    {
        let name = "subscribes without holding the room lock";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 3,
            ..Default::default()
        });
        let lpl = rm.local_participant_listener();

        let no_auto_sub = new_mock_participant(
            "noAutoSub".into(),
            types::ProtocolVersion(types::CURRENT_PROTOCOL),
            false,
            true,
            lpl.clone(),
        );
        assert_eq!(
            Ok(()),
            rm.join(
                no_auto_sub.clone(),
                None,
                Some(ParticipantOptions {
                    auto_subscribe: false,
                    ..Default::default()
                }),
                &ice_servers_for_room(),
            ),
            "{name}"
        );
        no_auto_sub.state_returns(livekit::participant_info::State::Active);

        let get_participant =
            |identity: &str| downcast(&rm.get_participant(&identity.into()).unwrap());
        let publisher = get_participant("p0");
        let subs = [get_participant("p1"), get_participant("p2")];
        let blocked = Arc::new(atomic::Int32::default());
        for p in rm.get_participants() {
            // the room weakly: the participants it holds keep their stubs
            let room = Arc::downgrade(&*rm);
            let blocked = blocked.clone();
            downcast(&p).subscribe_to_track_calls(move |_track_id, _is_sync| {
                let Some(room) = room.upgrade() else {
                    return;
                };
                // a writer has to get through while the subscribe runs
                let (acquired_tx, acquired) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    let _r = room.lock.write();
                    let _ = acquired_tx.send(());
                });
                if acquired.recv_timeout(StdDuration::from_secs(1)).is_err() {
                    blocked.inc();
                }
            });
        }

        let track = new_mock_track(livekit::TrackType::Video, "webcam");
        lpl.on_track_published(publisher.clone(), track);

        for sub in &subs {
            assert_eq!(1, sub.subscribe_to_track_call_count(), "{name}");
        }
        assert_eq!(0, publisher.subscribe_to_track_call_count(), "{name}");
        assert_eq!(0, no_auto_sub.subscribe_to_track_call_count(), "{name}");
        assert_eq!(
            0,
            blocked.load(),
            "{name}: SubscribeToTrack called with the room lock held"
        );
    }
}

fn get_active_speaker_updates(p: &FakeLocalParticipant) -> Vec<Vec<livekit::SpeakerInfo>> {
    let mut updates = Vec::new();
    let num_calls = p.send_speaker_update_call_count();
    for i in 0..num_calls {
        let (infos, _) = p.send_speaker_update_args_for_call(i);
        updates.push(infos);
    }
    updates
}

#[tokio::test(flavor = "multi_thread")]
async fn test_active_speakers() {
    let audio_update_duration = StdDuration::from_millis(AUDIO_UPDATE_INTERVAL as u64 + 10);
    {
        let name = "participant should not be getting audio updates (protocol 2)";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 1,
            protocol: 2,
            ..Default::default()
        });
        let p = downcast(&rm.get_participants()[0]);
        assert!(rm.get_active_speakers().is_empty(), "{name}");

        tokio::time::sleep(audio_update_duration).await;

        let updates = get_active_speaker_updates(&p);
        assert!(updates.is_empty(), "{name}");
    }

    {
        let name = "speakers should be sorted by loudness";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            ..Default::default()
        });
        let participants = rm.get_participants();
        let p = downcast(&participants[0]);
        let p2 = downcast(&participants[1]);
        p.get_audio_level_returns((20.0, true));
        p2.get_audio_level_returns((10.0, true));

        let speakers = rm.get_active_speakers();
        assert_eq!(2, speakers.len(), "{name}");
        assert_eq!(p.id().as_str(), speakers[0].sid, "{name}");
        assert_eq!(p2.id().as_str(), speakers[1].sid, "{name}");
    }

    {
        let name = "participants are getting audio updates (protocol 3+)";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            protocol: 3,
            ..Default::default()
        });
        let participants = rm.get_participants();
        let p = downcast(&participants[0]);
        tokio::time::sleep(StdDuration::from_millis(1)).await; // let the first update cycle run
        p.get_audio_level_returns((30.0, true));

        let speakers = rm.get_active_speakers();
        assert!(!speakers.is_empty(), "{name}");
        assert_eq!(p.id().as_str(), speakers[0].sid, "{name}");

        with_timeout_async(
            || {
                for op in &participants {
                    let op = downcast(op);
                    let updates = get_active_speaker_updates(&op);
                    if updates.is_empty() {
                        return format!("{} did not get any audio updates", op.identity());
                    }
                }
                String::new()
            },
            None,
        )
        .await;

        // no longer speaking, send update with empty items
        p.get_audio_level_returns((127.0, false));

        with_timeout_async(
            || {
                let updates = get_active_speaker_updates(&p);
                let last_update = &updates[updates.len() - 1];
                if last_update.is_empty() {
                    return "did not get updates of speaker going quiet".to_string();
                }
                if last_update[0].active {
                    return "speaker should not have been active".to_string();
                }
                String::new()
            },
            None,
        )
        .await;
    }

    {
        // audio level is smoothed
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            protocol: 3,
            audio_smooth_intervals: 3,
            ..Default::default()
        });

        let participants = rm.get_participants();
        let p = downcast(&participants[0]);
        let op = downcast(&participants[1]);
        p.get_audio_level_returns((30.0, true));
        let converted_level = audio::convert_audio_level(30.0) as f32;

        with_timeout_async(
            || {
                let updates = get_active_speaker_updates(&op);
                if updates.is_empty() {
                    return "no speaker updates received".to_string();
                }
                let last_speakers = &updates[updates.len() - 1];
                if last_speakers.is_empty() {
                    return "no speakers in the update".to_string();
                }
                if last_speakers[0].level > converted_level {
                    return String::new();
                }
                "level mismatch".to_string()
            },
            None,
        )
        .await;

        with_timeout_async(
            || {
                let updates = get_active_speaker_updates(&op);
                if updates.is_empty() {
                    return "no updates received".to_string();
                }
                let last_speakers = &updates[updates.len() - 1];
                if last_speakers.is_empty() {
                    return "no speakers found".to_string();
                }
                if last_speakers[0].level > converted_level {
                    return String::new();
                }
                "did not match expected levels".to_string()
            },
            None,
        )
        .await;

        p.get_audio_level_returns((127.0, false));
        with_timeout_async(
            || {
                let updates = get_active_speaker_updates(&op);
                if updates.is_empty() {
                    return "no speaker updates received".to_string();
                }
                let last_speakers = &updates[updates.len() - 1];
                if last_speakers.len() == 1 && !last_speakers[0].active {
                    return String::new();
                }
                "speakers didn't go back to zero".to_string()
            },
            None,
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_channel() {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mode {
        CurApi,
        LegacySid,
        LegacyIdentity,
    }
    let modes = [Mode::CurApi, Mode::LegacySid, Mode::LegacyIdentity];
    let mode_name = |mode: Mode| match mode {
        Mode::CurApi => "cur",
        Mode::LegacySid => "legacy sid",
        Mode::LegacyIdentity => "legacy identity",
    };

    fn user(dp: &mut livekit::DataPacket) -> &mut livekit::UserPacket {
        match &mut dp.value {
            Some(livekit::data_packet::Value::User(u)) => u,
            _ => panic!("not a user packet"),
        }
    }
    let set_source =
        |mode: Mode, dp: &mut livekit::DataPacket, p: &dyn types::LocalParticipant| match mode {
            Mode::CurApi => dp.participant_identity = p.identity().to_string(),
            Mode::LegacySid => user(dp).participant_sid = p.id().to_string(),
            Mode::LegacyIdentity => user(dp).participant_identity = p.identity().to_string(),
        };
    let set_dest =
        |mode: Mode, dp: &mut livekit::DataPacket, p: &dyn types::LocalParticipant| match mode {
            Mode::CurApi => dp.destination_identities = vec![p.identity().to_string()],
            Mode::LegacySid => user(dp).destination_sids = vec![p.id().to_string()],
            Mode::LegacyIdentity => {
                user(dp).destination_identities = vec![p.identity().to_string()];
            }
        };

    for mode in modes {
        let name = format!("participants should receive data/{}", mode_name(mode));
        let rm = new_room_with_participants(TestRoomOpts {
            num: 3,
            ..Default::default()
        });

        let lpl = rm.local_participant_listener();

        let participants = rm.get_participants();
        let p = downcast(&participants[0]);

        let mut packet = livekit::DataPacket {
            kind: livekit::data_packet::Kind::Reliable as i32,
            value: Some(livekit::data_packet::Value::User(livekit::UserPacket {
                payload: b"message..".to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        };
        set_source(mode, &mut packet, &*p);

        let mut packet_exp = packet.clone();
        if mode != Mode::LegacySid {
            packet_exp.participant_identity = p.identity().to_string();
            user(&mut packet_exp).participant_identity = p.identity().to_string();
        }

        let encoded = packet_exp.encode_to_vec();
        lpl.on_data_message(p.clone(), packet.kind(), &packet);

        // ensure everyone has received the packet
        for op in &participants {
            let fp = downcast(op);
            if same(&fp, &p) {
                assert_eq!(0, fp.send_data_message_call_count(), "{name}");
                continue;
            }
            assert_eq!(1, fp.send_data_message_call_count(), "{name}");
            let (_, got, _, _) = fp.send_data_message_args_for_call(0);
            assert_eq!(encoded, got, "{name}");
        }
    }

    for mode in modes {
        let name = format!(
            "only one participant should receive the data/{}",
            mode_name(mode)
        );
        let rm = new_room_with_participants(TestRoomOpts {
            num: 4,
            ..Default::default()
        });

        let lpl = rm.local_participant_listener();

        let participants = rm.get_participants();
        let p = downcast(&participants[0]);
        let p1 = downcast(&participants[1]);

        let mut packet = livekit::DataPacket {
            kind: livekit::data_packet::Kind::Reliable as i32,
            value: Some(livekit::data_packet::Value::User(livekit::UserPacket {
                payload: b"message to p1..".to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        };
        set_source(mode, &mut packet, &*p);
        set_dest(mode, &mut packet, &*p1);

        let mut packet_exp = packet.clone();
        if mode != Mode::LegacySid {
            packet_exp.participant_identity = p.identity().to_string();
            user(&mut packet_exp).participant_identity = p.identity().to_string();
            packet_exp.destination_identities = vec![p1.identity().to_string()];
            user(&mut packet_exp).destination_identities = vec![p1.identity().to_string()];
        }

        let encoded = packet_exp.encode_to_vec();
        lpl.on_data_message(p.clone(), packet.kind(), &packet);

        // only p1 should receive the data
        for op in &participants {
            let fp = downcast(op);
            if !same(&fp, &p1) {
                assert_eq!(0, fp.send_data_message_call_count(), "{name}");
            }
        }
        assert_eq!(1, p1.send_data_message_call_count(), "{name}");
        let (_, got, _, _) = p1.send_data_message_args_for_call(0);
        assert_eq!(encoded, got, "{name}");
    }

    {
        let name = "unlabeled broadcast without source";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            ..Default::default()
        });

        broadcast_data_message_for_room(&**rm, None, b"relayed", &rm.logger);

        for op in &rm.get_participants() {
            let fp = downcast(op);
            assert_eq!(1, fp.send_data_message_unlabeled_call_count(), "{name}");
            let (got, _, sender) = fp.send_data_message_unlabeled_args_for_call(0);
            assert_eq!(b"relayed".to_vec(), got, "{name}");
            assert!(sender.as_str().is_empty(), "{name}");
        }
    }

    {
        let name = "unlabeled broadcast from a remote identity";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            ..Default::default()
        });

        broadcast_data_message_for_room_from(
            &**rm,
            &"".into(),
            &"remote".into(),
            b"relayed",
            &rm.logger,
        );

        for op in &rm.get_participants() {
            let fp = downcast(op);
            assert_eq!(1, fp.send_data_message_unlabeled_call_count(), "{name}");
            let (got, _, sender) = fp.send_data_message_unlabeled_args_for_call(0);
            assert_eq!(b"relayed".to_vec(), got, "{name}");
            assert_eq!(
                livekit::ParticipantIdentity::from("remote"),
                sender,
                "{name}"
            );
        }
    }

    {
        let name = "unlabeled broadcast from a local id skips the source";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            ..Default::default()
        });

        let participants = rm.get_participants();
        let p = downcast(&participants[0]);
        broadcast_data_message_for_room_from(&**rm, &p.id(), &p.identity(), b"local", &rm.logger);

        assert_eq!(0, p.send_data_message_unlabeled_call_count(), "{name}");
        for op in &participants[1..] {
            let fp = downcast(op);
            assert_eq!(1, fp.send_data_message_unlabeled_call_count(), "{name}");
            let (_, _, sender) = fp.send_data_message_unlabeled_args_for_call(0);
            assert_eq!(p.identity(), sender, "{name}");
        }
    }

    {
        let name = "publishing disallowed";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            ..Default::default()
        });

        let participants = rm.get_participants();
        let p = downcast(&participants[0]);
        p.can_publish_data_returns(false);

        let packet = livekit::DataPacket {
            kind: livekit::data_packet::Kind::Reliable as i32,
            value: Some(livekit::data_packet::Value::User(livekit::UserPacket {
                payload: Vec::new(),
                ..Default::default()
            })),
            ..Default::default()
        };
        if p.can_publish_data() {
            let lpl = rm.local_participant_listener();
            lpl.on_data_message(p.clone(), packet.kind(), &packet);
        }

        // no one should've been sent packet
        for op in &participants {
            let fp = downcast(op);
            assert_eq!(0, fp.send_data_message_call_count(), "{name}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_broadcast_skips_participants_the_receive_filter_denies() {
    let rm = new_room_with_participants(TestRoomOpts {
        num: 3,
        ..Default::default()
    });
    let sender = downcast(&rm.get_participant(&"p0".into()).unwrap());
    let allowed = downcast(&rm.get_participant(&"p1".into()).unwrap());
    let denied = downcast(&rm.get_participant(&"p2".into()).unwrap());
    denied.can_receive_data_packet_returns(false);

    broadcast_data_packet_for_room(
        &**rm,
        Some(sender.as_ref()),
        livekit::data_packet::Kind::Reliable,
        &mut livekit::DataPacket {
            value: Some(livekit::data_packet::Value::ChatMessage(
                livekit::ChatMessage {
                    message: "hi".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        },
        &rm.logger,
    );
    broadcast_metrics_for_room(
        &**rm,
        sender.as_ref(),
        &livekit::DataPacket {
            value: Some(livekit::data_packet::Value::Metrics(
                livekit::MetricsBatch::default(),
            )),
            ..Default::default()
        },
        &rm.logger,
    );

    assert_eq!(1, allowed.send_data_message_call_count());
    assert_eq!(1, allowed.handle_metrics_call_count());
    assert_eq!(0, denied.send_data_message_call_count());
    assert_eq!(0, denied.handle_metrics_call_count());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_joining_replay_caches_the_packet_live_receivers_get() {
    let rm = new_room_with_participants(TestRoomOpts {
        num: 2,
        ..Default::default()
    });
    let sender = downcast(&rm.get_participant(&"p0".into()).unwrap());
    rm.on_data_message(
        Some(sender.clone()),
        livekit::data_packet::Kind::Reliable,
        &livekit::DataPacket {
            sequence: 1,
            value: Some(livekit::data_packet::Value::User(livekit::UserPacket {
                participant_identity: "p0".to_string(),
                destination_identities: vec!["p1".to_string()],
                ..Default::default()
            })),
            ..Default::default()
        },
    );

    let cached = rm.get_cached_reliable_data_message(&HashMap::from([(sender.id(), 0)]));
    assert_eq!(1, cached.len());
    assert_eq!(
        vec![livekit::ParticipantIdentity::from("p1")],
        cached[0].dest_identities
    );
    let dp = livekit::DataPacket::decode(&cached[0].data[..]).unwrap();
    assert_eq!(livekit::data_packet::Kind::Reliable, dp.kind());
    assert_eq!("p0", dp.participant_identity);
    assert_eq!(vec!["p1".to_string()], dp.destination_identities);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_hidden_participants() {
    {
        let name = "other participants don't receive hidden updates";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            num_hidden: 1,
            ..Default::default()
        });

        let p_new = new_mock_participant(
            "new".into(),
            types::ProtocolVersion(types::CURRENT_PROTOCOL),
            false,
            false,
            rm.local_participant_listener(),
        );
        let _ = rm.join(p_new.clone(), None, None, &ice_servers_for_room());

        // expect new participant to get a JoinReply
        let res = p_new.send_join_response_args_for_call(0);
        assert_eq!(
            livekit::RoomId::from(&res.room.as_ref().unwrap().sid),
            rm.id(),
            "{name}"
        );
        assert_eq!(2, res.other_participants.len(), "{name}");
        assert_eq!(4, rm.get_participants().len(), "{name}");
        assert!(!res.ice_servers.is_empty(), "{name}");
        assert_eq!("testregion", res.server_info.unwrap().region, "{name}");
    }

    {
        // hidden participant subscribes to tracks
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            ..Default::default()
        });
        let lpl = rm.local_participant_listener();
        let hidden = new_mock_participant(
            "hidden".into(),
            types::ProtocolVersion(types::CURRENT_PROTOCOL),
            true,
            false,
            lpl.clone(),
        );

        let err = rm.join(
            hidden.clone(),
            None,
            Some(ParticipantOptions {
                auto_subscribe: true,
                ..Default::default()
            }),
            &ice_servers_for_room(),
        );
        assert_eq!(Ok(()), err, "hidden participant subscribes to tracks");

        hidden.state_returns(livekit::participant_info::State::Active);
        lpl.on_state_change(hidden.clone());

        eventually_async(
            || hidden.subscribe_to_track_call_count() == 2,
            StdDuration::from_secs(5),
            StdDuration::from_millis(10),
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_room_update() {
    {
        let name = "updates are sent when participant joined";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 1,
            ..Default::default()
        });

        let p1 = downcast(&rm.get_participants()[0]);
        assert_eq!(0, p1.send_room_update_call_count(), "{name}");

        let p2 = new_mock_participant(
            "p2".into(),
            types::ProtocolVersion(types::CURRENT_PROTOCOL),
            false,
            false,
            rm.local_participant_listener(),
        );
        assert_eq!(
            Ok(()),
            rm.join(p2, None, None, &ice_servers_for_room()),
            "{name}"
        );

        // Wait for the asynchronous room-update callback.
        eventually_async(
            || p1.send_room_update_call_count() >= 1,
            StdDuration::from_secs(1),
            StdDuration::from_millis(1),
        )
        .await;
        assert_eq!(
            2,
            p1.send_room_update_args_for_call(p1.send_room_update_call_count() - 1)
                .num_participants,
            "{name}"
        );
    }

    {
        let name = "participants should receive metadata update";
        let rm = new_room_with_participants(TestRoomOpts {
            num: 2,
            ..Default::default()
        });

        rm.set_metadata("test metadata...");

        // callbacks are updated from goroutine
        tokio::time::sleep(2 * DEFAULT_DELAY).await;

        for op in rm.get_participants() {
            let fp = downcast(&op);
            // room updates are now sent for both participant joining and room metadata
            assert!(fp.send_room_update_call_count() >= 1, "{name}");
        }
    }
}

#[derive(Default)]
pub(in crate::rtc) struct TestRoomOpts {
    pub(in crate::rtc) num: usize,
    pub(in crate::rtc) num_hidden: usize,
    pub(in crate::rtc) protocol: i32,
    pub(in crate::rtc) audio_smooth_intervals: u32,
}

// The room of a test, closed when the test is done with it: `t.Cleanup(rm.Close)`.
pub(in crate::rtc) struct TestRoom(Arc<Room>);

impl Deref for TestRoom {
    type Target = Arc<Room>;

    fn deref(&self) -> &Arc<Room> {
        &self.0
    }
}

impl Drop for TestRoom {
    fn drop(&mut self) {
        self.0.close(types::RoomCloseReason::Unknown);
    }
}

// `WebRTCConfig{}`: a configuration of the node with nothing set that the room reads.
fn web_rtc_config() -> WebRtcConfig {
    static CONFIG: LazyLock<WebRtcConfig> = LazyLock::new(|| {
        let mut conf = config::Config::new("", true).unwrap();
        conf.rtc.rtc_config.tcp_port = 0;
        let mut c = WebRtcConfig::new(&conf).unwrap();
        c.web_rtc_config.setting_engine = Default::default();
        c.web_rtc_config.ice_servers = Vec::new();
        c.web_rtc_config.nat_1to1_ips = Vec::new();
        c.web_rtc_config.use_mdns = false;
        c.buffer_factory = None;
        c.receiver = ReceiverConfig::default();
        c
    });
    CONFIG.clone()
}

pub(in crate::rtc) fn new_room_with_participants(opts: TestRoomOpts) -> TestRoom {
    // Not here: the fake key provider and the webhook notifier, which upstream builds the
    // telemetry service from: see the header.
    let rm = TestRoom(Room::new(
        &livekit::Room {
            name: "room".to_string(),
            ..Default::default()
        },
        None,
        web_rtc_config(),
        config::RoomConfig {
            empty_timeout: 5 * 60,
            departure_timeout: 1,
            ..Default::default()
        },
        config::DEFAULT_CONFIG.limit.clone(),
        &sfu::AudioConfig {
            audio_level_config: audio::AudioLevelConfig {
                update_interval: AUDIO_UPDATE_INTERVAL,
                smooth_intervals: opts.audio_smooth_intervals,
                ..Default::default()
            },
            ..Default::default()
        },
        &livekit::ServerInfo {
            edition: livekit::server_info::Edition::Standard as i32,
            // `version.Version` of LiveKit: the version of this crate here
            version: env!("CARGO_PKG_VERSION").to_string(),
            protocol: types::CURRENT_PROTOCOL,
            node_id: "testnode".to_string(),
            region: "testregion".to_string(),
            ..Default::default()
        },
        Arc::new(FakeTelemetryService::default()),
    ));
    for i in 0..opts.num + opts.num_hidden {
        let identity = livekit::ParticipantIdentity::from(format!("p{i}"));
        let participant = new_mock_participant(
            identity,
            types::ProtocolVersion(opts.protocol),
            i >= opts.num,
            true,
            rm.local_participant_listener(),
        );
        let err = rm.join(
            participant.clone(),
            None,
            Some(ParticipantOptions {
                auto_subscribe: true,
                ..Default::default()
            }),
            &ice_servers_for_room(),
        );
        assert_eq!(Ok(()), err);
        participant.state_returns(livekit::participant_info::State::Active);
        participant.is_ready_returns(true);
        // each participant has a track
        participant.get_published_tracks_returns(vec![Arc::new(FakeMediaTrack::default())]);
    }
    rm
}

// `parkedReaderDeadline` is the longest the original waits for a reader to park; here the time
// the request is given to reach the lock (see `wait_for_parked_reader`)
const PARKED_READER_WAIT: StdDuration = StdDuration::from_millis(100);

// The original finds a goroutine parked in RLock under `frame` in the stacks of all goroutines
// (`runtime.Stack`); another thread's stack cannot be read here, so the reader is given
// `PARKED_READER_WAIT` to reach the lock, and must not have returned by then.
fn wait_for_parked_reader<R>(frame: &str, returned: &tokio::task::JoinHandle<R>) {
    std::thread::sleep(PARKED_READER_WAIT);
    assert!(
        !returned.is_finished(),
        "no goroutine parked in RLock under {frame}"
    );
}

// The original parks the move in `AddPublishedTrack` on the up track manager's lock, which the
// test holds, and lets the resume run into it: on release Go's RWMutex lets the parked reader
// in before the waiting writer. parking_lot's lock hands it to whoever waits first, which is
// mostly the move, so the resume of v1.13.11 would see the moved track there and the test
// would not fail. The window is made here as the participant's tests of the same fix make it:
// the test holds the pending tracks lock, lets the resume run into it and makes the move with
// the lock held.
#[tokio::test(flavor = "multi_thread")]
async fn test_sync_state_while_track_moves_to_published() {
    const CID: &str = "C";
    let p = crate::rtc::participant::participant_internal_test::new_participant_for_test("test");
    p.add_track(&livekit::AddTrackRequest {
        cid: CID.to_string(),
        name: "mic".to_string(),
        r#type: livekit::TrackType::Audio as i32,
        ..Default::default()
    });
    let sid = p.pending_tracks_lock.read().pending_tracks[CID].track_infos[0]
        .sid
        .clone();

    // `(&Room{})`: a room of no participants
    let rm = new_room_with_participants(TestRoomOpts::default());
    let returned = {
        let mut pt = p.pending_tracks_lock.write();
        let returned = tokio::task::spawn_blocking({
            let rm = rm.0.clone();
            let p = p.clone();
            move || {
                rm.on_sync_state(
                    p,
                    &livekit::SyncState {
                        publish_tracks: vec![livekit::TrackPublishedResponse {
                            track: Some(livekit::TrackInfo {
                                sid,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                )
            }
        });
        wait_for_parked_reader("(*Room).onSyncState", &returned);
        let (signal_cid, ti, _, _, _) = pt.get_pending_track(CID, livekit::TrackType::Audio, true);
        p.add_media_track(&mut pt, &signal_cid, &ti.unwrap());
        returned
    };
    returned.await.unwrap().unwrap();
    assert!(
        !p.is_closed(),
        "resume forced a full reconnect for a track that moved to published"
    );
}

// Not here: `TestParticipantEgressGuardOnRemove`, as Musivum has no egress.

#[tokio::test(flavor = "multi_thread")]
async fn test_simulate_switch_candidate_protocol_keeps_config() {
    let rm = new_room_with_participants(TestRoomOpts {
        num: 1,
        ..Default::default()
    });
    let p = fakes::downcast::<FakeLocalParticipant>(rm.get_participants()[0].clone());

    assert_eq!(
        Ok(()),
        rm.on_simulate_scenario(
            p.clone(),
            &livekit::SimulateScenario {
                scenario: Some(
                    livekit::simulate_scenario::Scenario::SwitchCandidateProtocol(
                        livekit::CandidateProtocol::Tls as i32
                    )
                ),
            }
        )
    );

    // the client rejoins after the simulate, so the config must be reported for that join
    assert_eq!(1, p.simulate_ice_fallback_call_count());
    let ice_config = p.simulate_ice_fallback_args_for_call(0).unwrap();
    assert_eq!(
        livekit::IceCandidateType::IctTls as i32,
        ice_config.preference_subscriber
    );
    assert_eq!(
        livekit::IceCandidateType::IctTls as i32,
        ice_config.preference_publisher
    );
}

// `tm.params.AllowTCPFallback`, `tm.params.TURNSEnabled` and `tm.params.Config.TCPMuxListener`,
// which the original sets on the participant's transport manager after it is made, are the
// participant's options here (a node with a TCP listener for the last), from which it makes
// its manager (participant_internal_test.rs); `pc.connectionDetails.Type = c.failed` selects a
// pair of that protocol (`set_connection_type` of transportmanager_test.rs).
#[tokio::test(flavor = "multi_thread")]
async fn test_resume_uses_fallback_learned_on_reconnect() {
    use crate::routing::{FakeMessageSink, FakeMessageSource, Message};
    use crate::rtc::participant::participant_internal_test::{
        ParticipantOpts, new_participant_for_test_with_opts,
    };
    use crate::rtc::transportmanager::transportmanager_test::set_connection_type;
    use crate::webrtc::peerconnection::{Node, NodeConfig};

    const NONE: i32 = livekit::IceCandidateType::IctNone as i32;
    const TCP: i32 = livekit::IceCandidateType::IctTcp as i32;
    const TLS: i32 = livekit::IceCandidateType::IctTls as i32;
    const TCP_PAIR: types::IceConnectionType = types::IceConnectionType::Tcp;
    const UDP_PAIR: types::IceConnectionType = types::IceConnectionType::Udp;
    struct Case {
        name: &'static str,
        // connection type of the pair that failed right after it connected
        failed: types::IceConnectionType,
        tcp_listener: bool,
        turns: bool,
        // the server saw the failure and chose the fallback before the client resumed
        server_saw_failure: bool,
        expected: i32,
    }
    #[rustfmt::skip]
    let cases = [
        Case { name: "TCP failure reported by the client", failed: TCP_PAIR, tcp_listener: true, turns: true, server_saw_failure: false, expected: TLS },
        Case { name: "UDP failure reported by the client", failed: UDP_PAIR, tcp_listener: true, turns: true, server_saw_failure: false, expected: TCP },
        Case { name: "UDP failure reported by the client, no ICE/TCP", failed: UDP_PAIR, tcp_listener: false, turns: true, server_saw_failure: false, expected: TLS },
        Case { name: "UDP failure reported by the client, no ICE/TCP, no TURN/TLS", failed: UDP_PAIR, tcp_listener: false, turns: false, server_saw_failure: false, expected: NONE },
        Case { name: "UDP failure seen by the server before the resume", failed: UDP_PAIR, tcp_listener: true, turns: true, server_saw_failure: true, expected: TCP },
        Case { name: "UDP failure seen by the server before the resume, no ICE/TCP", failed: UDP_PAIR, tcp_listener: false, turns: true, server_saw_failure: true, expected: TLS },
    ];
    for c in &cases {
        let name = c.name;
        let room = new_room_with_participants(TestRoomOpts::default());
        let p = new_participant_for_test_with_opts(
            "resumer",
            Some(ParticipantOpts {
                protocol_version: types::ProtocolVersion(17),
                client_info: Some(livekit::ClientInfo {
                    sdk: livekit::client_info::Sdk::Js as i32,
                    version: "2.15.2".to_string(),
                    ..Default::default()
                }),
                allow_tcp_fallback: true,
                turns_enabled: c.turns,
                node: c
                    .tcp_listener
                    .then(|| Node::new_with_tcp(NodeConfig::default(), 0).unwrap()),
                ..Default::default()
            }),
        );

        let tm = &p.transport_manager;
        let subscriber = tm.subscriber.as_ref().unwrap();
        for pc in [&tm.publisher, subscriber] {
            set_connection_type(pc, c.failed);
        }
        subscriber.test_set_ice_first_connected_at(time::now());
        p.update_last_seen_signal();

        // resolves the config like the room manager: the learned fallback, else no preference
        let learned: Arc<Mutex<Option<livekit::IceConfig>>> = Arc::new(Mutex::new(None));
        p.on_ice_config_changed(Box::new({
            let learned = learned.clone();
            move |_, ice_config| *learned.lock() = Some(*ice_config)
        }));
        let learned_preference = || learned.lock().map_or(NONE, |l| l.preference_subscriber);
        let tls_servers = vec![livekit::IceServer {
            urls: vec!["turns:turn.example.com:443?transport=tcp".to_string()],
            ..Default::default()
        }];
        let resolve_ice = || {
            let ice_config = learned.lock().unwrap_or_default();
            p.set_ice_config(Some(&ice_config));
            if ice_config.preference_subscriber == TLS {
                return (ice_config, tls_servers.clone());
            }
            (ice_config, ice_servers_for_room())
        };

        if c.server_saw_failure {
            tm.handle_connection_failed(true, c.failed);
            assert_eq!(c.expected, learned_preference(), "{name}");
        }
        // the previous signal connection closed before the client resumed
        p.set_signal_source_valid(false);

        let sink = Arc::new(FakeMessageSink::default());
        assert_eq!(
            Ok(()),
            room.resume_participant(
                p.clone(),
                Some(Arc::new(FakeMessageSource::default())),
                Some(sink.clone()),
                resolve_ice,
                livekit::ReconnectReason::RrSubscriberFailed,
                0,
            ),
            "{name}"
        );

        let mut res = None;
        for i in 0..sink.write_message_call_count() {
            if let Message::SignalResponse(r) = sink.write_message_args_for_call(i)
                && let Some(livekit::signal_response::Message::Reconnect(r)) = r.message
            {
                res = Some(r);
                break;
            }
        }
        let res = res.unwrap_or_else(|| panic!("{name}: no reconnect response"));
        let force_relay = res.client_configuration.unwrap_or_default().force_relay();
        if c.expected == TLS {
            assert_eq!(livekit::ClientConfigSetting::Enabled, force_relay, "{name}");
            assert_eq!(tls_servers, res.ice_servers, "{name}");
        } else {
            assert_eq!(livekit::ClientConfigSetting::Unset, force_relay, "{name}");
            assert_eq!(ice_servers_for_room(), res.ice_servers, "{name}");
        }
        assert_eq!(
            c.expected,
            p.get_ice_config().unwrap_or_default().preference_subscriber,
            "{name}"
        );

        // the publisher has the pair from before the resume, a late failure of it keeps the fallback
        tm.handle_connection_failed(true, c.failed);
        assert_eq!(
            c.expected,
            p.get_ice_config().unwrap_or_default().preference_subscriber,
            "{name}"
        );
        assert_eq!(c.expected, learned_preference(), "{name}");

        let _ = p.close(false, types::ParticipantCloseReason::None, false);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_simulated_speaker_update_bound() {
    use livekit::simulate_scenario::Scenario;

    let room = new_room_with_participants(TestRoomOpts {
        num: 1,
        ..Default::default()
    });
    let p = room.get_participants()[0].clone();
    let pending = || room.simulation_lock.lock().simulated_speaker_updates.len();
    let speaker_update = |seconds| livekit::SimulateScenario {
        scenario: Some(Scenario::SpeakerUpdate(seconds)),
    };

    assert!(
        room.on_simulate_scenario(p.clone(), &speaker_update(2147483647))
            .is_err()
    );
    for _ in 0..100 {
        assert_eq!(
            Ok(()),
            room.on_simulate_scenario(p.clone(), &speaker_update(1))
        );
    }
    assert_eq!(1, pending());
    eventually_async(
        || pending() == 0,
        StdDuration::from_secs(3),
        StdDuration::from_millis(50),
    )
    .await;
}

#[test]
fn test_closed_track_not_registered() {
    use crate::rtc::types::MediaTrack as _;

    let manager = RoomTrackManager::new(logger::get_logger());
    let track = new_mock_track(livekit::TrackType::Audio, "mic");
    manager.add_track(track.clone(), &"publisher".into(), &"pubID".into());
    assert!(manager.get_track_info(&track.id()).is_none());
    track.is_open_returns_on_call(1, true);
    track.is_open_returns_on_call(2, false);
    manager.add_track(track.clone(), &"publisher".into(), &"pubID".into());
    assert!(manager.get_track_info(&track.id()).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_publisher_updates_throttled() {
    let rm = new_room_with_participants(TestRoomOpts {
        num: 2,
        ..Default::default()
    });
    let publisher = downcast(&rm.get_participant(&"p0".into()).unwrap());
    let sub = downcast(&rm.get_participant(&"p1".into()).unwrap());
    tokio::time::sleep((PUBLISHER_UPDATE_INTERVAL * 2).to_std()).await;
    let base = sub.send_participant_update_call_count();

    // first update is sent right away, the rest are coalesced into one
    for _ in 0..3 {
        rm.broadcast_participant_state(
            publisher.clone(),
            BroadcastOptions {
                skip_source: true,
                ..Default::default()
            },
        );
    }
    assert_eq!(base + 1, sub.send_participant_update_call_count());
    eventually_async(
        || sub.send_participant_update_call_count() == base + 2,
        StdDuration::from_secs(1),
        StdDuration::from_millis(10),
    )
    .await;

    // disconnect is not throttled
    let mut pi = publisher.to_proto();
    pi.state = livekit::participant_info::State::Disconnected as i32;
    publisher.to_proto_returns(pi);
    rm.broadcast_participant_state(
        publisher.clone(),
        BroadcastOptions {
            skip_source: true,
            ..Default::default()
        },
    );
    assert_eq!(base + 3, sub.send_participant_update_call_count());
}

// Not here: `recordingDispatchDeletionStore` and `TestDeletedDispatchLeavesPersistentStore`,
// as Musivum has no agents.

#[tokio::test(flavor = "multi_thread")]
async fn test_replaced_participant_state_is_ignored() {
    let room = new_room_with_participants(TestRoomOpts {
        num: 1,
        ..Default::default()
    });
    let changed: Arc<Mutex<Vec<Arc<dyn types::Participant>>>> = Arc::default();
    room.on_participant_changed({
        let changed = changed.clone();
        move |p| changed.lock().push(p)
    });

    // replaced session of p0
    let stale = new_mock_participant(
        "p0".into(),
        types::ProtocolVersion(types::CURRENT_PROTOCOL),
        false,
        false,
        room.local_participant_listener(),
    );
    stale.state_returns(livekit::participant_info::State::Active);
    room.on_state_change(stale);
    assert!(changed.lock().is_empty());

    // removed session still reports DISCONNECTED
    let removed = new_mock_participant(
        "p1".into(),
        types::ProtocolVersion(types::CURRENT_PROTOCOL),
        false,
        false,
        room.local_participant_listener(),
    );
    removed.state_returns(livekit::participant_info::State::Disconnected);
    room.on_state_change(removed.clone());
    let changed = changed.lock();
    assert_eq!(1, changed.len());
    assert!(same(&changed[0], &removed));
}

// Not here: `TestAgentDispatchCountBound`, as Musivum has no agents.

#[tokio::test(flavor = "multi_thread")]
async fn test_hidden_participant_counts() {
    let room = new_room_with_participants(TestRoomOpts {
        num: 1,
        num_hidden: 1,
        ..Default::default()
    });
    let visible = downcast(&room.get_participant(&"p0".into()).unwrap());
    let hidden = downcast(&room.get_participant(&"p1".into()).unwrap());
    visible.is_publisher_returns(true);
    hidden.is_publisher_returns(true);
    let info = room.update_proto();
    assert_eq!(1, info.num_participants);
    assert_eq!(1, info.num_publishers);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unknown_tracks_do_not_create_room_notifiers() {
    let room = new_room_with_participants(TestRoomOpts::default());
    let sub: Arc<dyn types::LocalParticipant> = new_mock_participant(
        "sub".into(),
        types::ProtocolVersion(types::CURRENT_PROTOCOL),
        false,
        false,
        room.local_participant_listener(),
    );
    for i in 0..1000 {
        let id = livekit::TrackId::from(format!("unknown-{i}"));
        assert!(
            room.resolve_media_track_for_subscriber(sub.clone(), &id)
                .track_changed_notifier
                .is_none()
        );
        assert!(
            room.resolve_data_track_for_subscriber(sub.clone(), &id)
                .track_changed_notifier
                .is_none()
        );
        assert!(
            room.track_manager
                .changed_notifier
                .get_notifier(id.as_str())
                .is_none()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_hidden_participant_data_blob_lookup() {
    let room = new_room_with_participants(TestRoomOpts {
        num: 1,
        num_hidden: 1,
        ..Default::default()
    });
    let visible = downcast(&room.get_participant(&"p0".into()).unwrap());
    let hidden = downcast(&room.get_participant(&"p1".into()).unwrap());
    room.on_get_data_blob(
        visible.clone(),
        &livekit::GetDataBlobRequest {
            participant_identity: "p1".to_string(),
            ..Default::default()
        },
    );
    let (_, publisher) = visible.process_get_data_blob_request_args_for_call(0);
    assert!(publisher.is_none());
    room.on_get_data_blob(
        hidden.clone(),
        &livekit::GetDataBlobRequest {
            participant_identity: "p1".to_string(),
            ..Default::default()
        },
    );
    let (_, publisher) = hidden.process_get_data_blob_request_args_for_call(0);
    assert!(same(&publisher.unwrap(), &hidden));
}

#[test]
fn test_track_published_subscribes_without_room_lock() {
    let room = new_room_with_participants(TestRoomOpts {
        num: 2,
        ..Default::default()
    });
    let ps = room.get_participants();
    let publisher = ps[0].clone();
    let subscriber = downcast(&ps[1]);
    subscriber.subscribe_to_track_calls({
        let room = Arc::downgrade(&room.0);
        move |_, _| {
            let room = room.upgrade().unwrap();
            let r = room.lock.write();
            assert!(!r.participants.is_empty());
            drop(r);
        }
    });
    let track = new_mock_track(livekit::TrackType::Audio, "mic");
    track.is_open_returns(true);
    let (done_tx, done) = std::sync::mpsc::channel();
    std::thread::spawn({
        let room = room.0.clone();
        move || {
            room.on_track_published(publisher, track);
            let _ = done_tx.send(());
        }
    });
    if done.recv_timeout(StdDuration::from_secs(1)).is_err() {
        // the stuck call holds the room's lock, which closing the room would wait for
        std::mem::forget(room);
        panic!("subscription called while holding room lock");
    }
    assert_eq!(1, subscriber.subscribe_to_track_call_count());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_join_watchdog_registers_close_cleanup() {
    let room = new_room_with_participants(TestRoomOpts {
        num: 1,
        ..Default::default()
    });
    let participant = new_mock_participant(
        "p1".into(),
        types::ProtocolVersion(types::CURRENT_PROTOCOL),
        false,
        false,
        room.local_participant_listener(),
    );
    let found = Arc::new(AtomicBool::new(false));
    {
        let found = found.clone();
        let other: Arc<dyn types::LocalParticipant> = participant.clone();
        participant.add_on_close_calls(move |key, callback| {
            if key == types::PARTICIPANT_CLOSE_KEY_JOIN_TIMER {
                found.store(true, Ordering::SeqCst);
                if let Some(callback) = callback {
                    callback(other.clone());
                }
            }
        });
    }
    let _ = room.join(participant.clone(), None, None, &ice_servers_for_room());
    assert!(
        found.load(Ordering::SeqCst),
        "join watchdog must register participant close cleanup"
    );
}

// The original makes a `Room` of its own with only the fields the test needs; here it is the
// room of `new_room_with_participants`, of no participants, which the test gives its own.
#[test]
fn test_publisher_flush_respects_each_publisher_deadline() {
    let listener: Arc<dyn types::LocalParticipantListener> =
        Arc::new(types::NullLocalParticipantListener::default());
    let new_participant = |identity: &str, publisher: bool| {
        new_mock_participant(
            identity.into(),
            types::ProtocolVersion(types::CURRENT_PROTOCOL),
            false,
            publisher,
            listener.clone(),
        )
    };
    let a = new_participant("a", true);
    let b = new_participant("b", true);
    let sub = new_participant("sub", false);
    let mut b_next = b.to_proto();
    b_next.version += 1;
    struct Delivery {
        at: time::Time,
        info: livekit::ParticipantInfo,
    }
    let (sent_b_tx, sent_b) = std::sync::mpsc::sync_channel(1);
    sub.send_participant_update_calls(move |updates| {
        for pi in updates {
            if pi.identity == "b" {
                sent_b_tx
                    .send(Delivery {
                        at: time::now(),
                        info: pi.clone(),
                    })
                    .unwrap();
            }
        }
        Ok(())
    });
    let room = new_room_with_participants(TestRoomOpts::default());
    {
        let mut r = room.lock.write();
        for p in [&a, &b, &sub] {
            r.participants
                .insert(p.identity(), p.clone() as Arc<dyn types::LocalParticipant>);
        }
    }
    {
        let mut batched = room.batched_updates_mu.lock();
        batched.batched_updates.insert(
            "a".into(),
            ParticipantUpdate {
                participant_info: a.to_proto(),
                ..Default::default()
            },
        );
        batched.batched_updates.insert(
            "b".into(),
            ParticipantUpdate {
                participant_info: b_next.clone(),
                ..Default::default()
            },
        );
        batched.publisher_updates_sent_at.insert(
            "a".into(),
            time::now().add(-(PUBLISHER_UPDATE_INTERVAL * 2)),
        );
        batched.publisher_updates_flush_queued = true;
    }
    // A is due, while B must remain queued until its own deadline.
    let last_sent_b = time::now();
    room.batched_updates_mu
        .lock()
        .publisher_updates_sent_at
        .insert("b".into(), last_sent_b);
    room.flush_publisher_updates();
    match sent_b.recv_timeout(StdDuration::from_secs(2)) {
        Ok(sent) => {
            assert!(sent.at.sub(last_sent_b) >= PUBLISHER_UPDATE_INTERVAL);
            assert_eq!(b_next, sent.info);
        }
        Err(_) => panic!("publisher B was not flushed"),
    }
    let queued = room.batched_updates_mu.lock().batched_updates.len();
    assert_eq!(0, queued);
}

// The original runs `changeUpdateWorker` on a `Room` of its own with only the fields the test
// needs; here the worker is the one of the room of `new_room_with_participants`, of no
// participants, which the test gives its own. Its first tick, as the original's, is a
// `SUBSCRIBER_UPDATE_INTERVAL` after it started.
#[tokio::test(flavor = "multi_thread")]
async fn test_subscriber_batch_does_not_flush_publisher_early() {
    let listener: Arc<dyn types::LocalParticipantListener> =
        Arc::new(types::NullLocalParticipantListener::default());
    let publisher = new_mock_participant(
        "pub".into(),
        types::ProtocolVersion(types::CURRENT_PROTOCOL),
        false,
        true,
        listener.clone(),
    );
    let sub = new_mock_participant(
        "sub".into(),
        types::ProtocolVersion(types::CURRENT_PROTOCOL),
        false,
        false,
        listener,
    );
    let room = new_room_with_participants(TestRoomOpts::default());
    {
        let mut r = room.lock.write();
        for p in [&publisher, &sub] {
            r.participants
                .insert(p.identity(), p.clone() as Arc<dyn types::LocalParticipant>);
        }
    }
    {
        let mut batched = room.batched_updates_mu.lock();
        for p in [&publisher, &sub] {
            batched.batched_updates.insert(
                p.identity(),
                ParticipantUpdate {
                    participant_info: p.to_proto(),
                    ..Default::default()
                },
            );
        }
    }
    // The subscriber batch must leave all publisher entries to their timer.
    eventually_async(
        || sub.send_participant_update_call_count() != 0,
        (SUBSCRIBER_UPDATE_INTERVAL * 2).to_std(),
        StdDuration::from_millis(10),
    )
    .await;
    assert_eq!(
        vec![sub.to_proto()],
        sub.send_participant_update_args_for_call(0)
    );
    let batched = room.batched_updates_mu.lock();
    let publisher_queued = batched.batched_updates.contains_key(&"pub".into());
    let subscriber_queued = batched.batched_updates.contains_key(&"sub".into());
    drop(batched);
    assert!(publisher_queued);
    assert!(!subscriber_queued);
}

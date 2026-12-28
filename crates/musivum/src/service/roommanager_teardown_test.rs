// Ported from LiveKit, pkg/service/roommanager_teardown_test.go, which upstream added after
// v1.14.1.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Has upstream's fixes after v1.14.1: fb1bd9096 (livekit/livekit#5356), which added the file.
// Changes: translated from Go to Rust. The creates and deletes run on threads, where the
// original has goroutines. The room manager is made as roommanager_test.rs makes it, with the
// router of one node in place of the original's fake one. Not here, because Musivum has one node:
// `nodeEntries` and the three tests with it (`TestCreateRoomRestoresNodeEntryClearedByTeardown`,
// `TestCreateRoomFailsWhenAnotherNodeHoldsTheRoom`, `TestTeardownClearsNodeEntryAfterStoreDelete`).
// `test_a_create_during_a_teardown_makes_the_room_that_stays` is new.

use std::sync::Barrier;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration as StdDuration;

use parking_lot::Condvar;

use super::*;
use crate::protocol::utils::new_default_timed_version_generator;
use crate::routing::{
    LocalNodeImpl, NodeStatsConfig, PsrpcErrorCode, create_router, new_local_message_bus,
    new_room_manager_client, new_signal_client,
};
use crate::service::{LocalStore, OssServiceStore, ServiceStore, new_room_allocator};
use crate::telemetry::FakeTelemetryService;
use crate::testutils::eventually;
use crate::webrtc::peerconnection::NodeConfig;

const WAIT: StdDuration = StdDuration::from_secs(5);
const TICK: StdDuration = StdDuration::from_millis(1);

// teardownStore delays, blocks or fails the delete of a room, and counts the rooms that are
// stored while a delete is in flight.
struct TeardownStore {
    store: Arc<LocalStore>,

    delete_delay: StdDuration,
    delete_err: Option<Error>,
    // while it is true, it holds every `delete_room`
    delete_block: Mutex<bool>,
    unblocked: Condvar,

    deleting: AtomicI32,
    stored_during_delete: AtomicI32,
}

impl TeardownStore {
    fn new(delete_delay: StdDuration, delete_err: Option<Error>, block: bool) -> Arc<Self> {
        Arc::new(TeardownStore {
            store: LocalStore::new(),
            delete_delay,
            delete_err,
            delete_block: Mutex::new(block),
            unblocked: Condvar::new(),
            deleting: AtomicI32::new(0),
            stored_during_delete: AtomicI32::new(0),
        })
    }

    fn unblock(&self) {
        *self.delete_block.lock() = false;
        self.unblocked.notify_all();
    }

    fn until_deleting(&self) {
        eventually(|| self.deleting.load(Ordering::SeqCst) > 0, WAIT, TICK);
    }
}

impl ObjectStore for TeardownStore {
    fn lock_room(
        &self,
        room_name: &livekit::RoomName,
        duration: Duration,
    ) -> Result<String, Error> {
        self.store.lock_room(room_name, duration)
    }

    fn unlock_room(&self, room_name: &livekit::RoomName, uid: &str) -> Result<(), Error> {
        self.store.unlock_room(room_name, uid)
    }

    fn store_room(
        &self,
        room: &livekit::Room,
        internal: Option<&livekit::RoomInternal>,
    ) -> Result<(), Error> {
        if self.deleting.load(Ordering::SeqCst) > 0 {
            self.stored_during_delete.fetch_add(1, Ordering::SeqCst);
        }
        self.store.store_room(room, internal)
    }

    fn store_participant(
        &self,
        room_name: &livekit::RoomName,
        participant: &livekit::ParticipantInfo,
    ) -> Result<(), Error> {
        self.store.store_participant(room_name, participant)
    }

    fn delete_participant(
        &self,
        room_name: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
    ) -> Result<(), Error> {
        self.store.delete_participant(room_name, identity)
    }
}

impl ServiceStore for TeardownStore {
    fn load_room(
        &self,
        room_name: &livekit::RoomName,
        include_internal: bool,
    ) -> Result<(livekit::Room, Option<livekit::RoomInternal>), Error> {
        self.store.load_room(room_name, include_internal)
    }

    fn room_exists(&self, room_name: &livekit::RoomName) -> Result<bool, Error> {
        self.store.room_exists(room_name)
    }

    fn list_rooms(
        &self,
        room_names: Option<&[livekit::RoomName]>,
    ) -> Result<Vec<livekit::Room>, Error> {
        self.store.list_rooms(room_names)
    }
}

impl OssServiceStore for TeardownStore {
    fn delete_room(&self, room_name: &livekit::RoomName) -> Result<(), Error> {
        self.deleting.fetch_add(1, Ordering::SeqCst);
        {
            let mut block = self.delete_block.lock();
            while *block {
                self.unblocked.wait(&mut block);
            }
        }
        thread::sleep(self.delete_delay);
        let res = match &self.delete_err {
            Some(err) => Err(err.clone()),
            None => self.store.delete_room(room_name),
        };
        self.deleting.fetch_sub(1, Ordering::SeqCst);
        res
    }

    fn has_participant(
        &self,
        room_name: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
    ) -> Result<bool, Error> {
        self.store.has_participant(room_name, identity)
    }

    fn load_participant(
        &self,
        room_name: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
    ) -> Result<livekit::ParticipantInfo, Error> {
        self.store.load_participant(room_name, identity)
    }

    fn list_participants(
        &self,
        room_name: &livekit::RoomName,
    ) -> Result<Vec<livekit::ParticipantInfo>, Error> {
        self.store.list_participants(room_name)
    }
}

struct TeardownRoomManager {
    rm: Arc<RoomManager>,
    // the rooms count in the gauges of rooms: see `TestNode` in roommanager_test.rs
    _room_gauges: parking_lot::RwLockReadGuard<'static, ()>,
}

// `t.Cleanup(rm.Stop)`
impl Drop for TeardownRoomManager {
    fn drop(&mut self) {
        self.rm.stop();
    }
}

fn new_teardown_room_manager(store: &Arc<TeardownStore>) -> TeardownRoomManager {
    let room_gauges = crate::telemetry::prometheus::ROOM_GAUGE_TESTS.read();
    let mut conf = Config::new("", true).unwrap();
    // no fixed RTC ports, so that the test does not bind the defaults
    conf.rtc.rtc_config.tcp_port = 0;
    conf.rtc.rtc_config.udp_port = Default::default();
    let conf = Arc::new(conf);

    let node = LocalNodeImpl::new(Some(&conf)).unwrap();
    let bus = new_local_message_bus();
    let router = create_router(
        node.clone(),
        new_signal_client(node.node_id(), bus.clone()).unwrap(),
        new_room_manager_client(bus.clone(), conf.room.clone()).unwrap(),
        NodeStatsConfig::default(),
    );
    let ra = new_room_allocator(conf.clone(), store.clone());
    let rtc_conf = Arc::new(rtc::WebRtcConfig::new(&conf).unwrap());
    let rm = RoomManager::new_local(
        conf,
        store.clone(),
        node,
        router,
        ra,
        Arc::new(FakeTelemetryService::default()),
        new_default_timed_version_generator(),
        None,
        bus,
        None,
        rtc_conf,
        Node::new(NodeConfig::default()).unwrap(),
    )
    .unwrap();
    TeardownRoomManager {
        rm,
        _room_gauges: room_gauges,
    }
}

fn create(rm: &RoomManager, name: &str) -> Result<livekit::Room, Error> {
    rm.create_room(&livekit::CreateRoomRequest {
        name: name.to_string(),
        ..Default::default()
    })
}

fn delete(rm: &RoomManager, name: &str) -> Result<livekit::DeleteRoomResponse, Error> {
    rm.delete_room(&livekit::DeleteRoomRequest {
        room: name.to_string(),
    })
}

fn exists(store: &TeardownStore, name: &str) -> bool {
    store.room_exists(&livekit::RoomName::from(name)).unwrap()
}

// A failed store delete during the teardown is the answer of the delete, not only a log line.
#[test]
fn test_delete_room_reports_failed_teardown() {
    let err = Error::Turn("store unavailable".to_string());
    let store = TeardownStore::new(StdDuration::ZERO, Some(err), false);
    let node = new_teardown_room_manager(&store);

    create(&node.rm, "room-a").unwrap();

    let err = delete(&node.rm, "room-a").unwrap_err();
    assert_eq!("store unavailable", err.to_string());
}

// A create that overlaps a delete of the same room must leave a room that is in the store: a create
// afterwards must not answer OK for a room that the delete then wipes.
#[test]
fn test_create_room_races_delete_room() {
    let store = TeardownStore::new(StdDuration::from_millis(2), None, false);
    let node = new_teardown_room_manager(&store);
    let rm = &*node.rm;

    // the delay of the create relative to the delete, in microseconds; a negative delay delays the
    // delete
    let delays: [i64; 5] = [-1500, 0, 500, 1500, 3000];
    let sleep_for = |us: i64| {
        if us > 0 {
            thread::sleep(StdDuration::from_micros(us as u64));
        }
    };

    for i in 0..150 {
        let name = format!("room-{i}");
        create(rm, &name).unwrap();

        let delay = delays[i % delays.len()];
        let start = Barrier::new(3);
        thread::scope(|s| {
            s.spawn(|| {
                start.wait();
                sleep_for(-delay);
                let _ = delete(rm, &name);
            });
            // two creates, so that one can find the room closing while the other allocates
            for _ in 0..2 {
                s.spawn(|| {
                    start.wait();
                    sleep_for(delay);
                    // New: it waits for the teardown, and does not run into `closingRoomWait`
                    create(rm, &name).unwrap();
                });
            }
        });

        create(rm, &name).unwrap();
        assert!(
            exists(&store, &name),
            "room {name}: CreateRoom answered OK, but the room is not in the store"
        );
    }
    assert_eq!(
        0,
        store.stored_during_delete.load(Ordering::SeqCst),
        "a room was written while the delete of its predecessor was in flight"
    );
}

// A create that finds a room whose teardown does not end fails after `closingRoomWait`, rather
// than put a room in its place that the teardown would wipe.
#[test]
fn test_create_room_fails_while_teardown_is_stuck() {
    let store = TeardownStore::new(StdDuration::ZERO, None, true);
    let node = new_teardown_room_manager(&store);
    let rm = &*node.rm;
    rm.closing_room_wait
        .set(StdDuration::from_millis(20))
        .unwrap();

    create(rm, "room-a").unwrap();

    thread::scope(|s| {
        let deleted = s.spawn(|| delete(rm, "room-a"));
        store.until_deleting();

        let res = create(rm, "room-a");
        // before the asserts, so that the test ends when one fails
        store.unblock();
        let err = res.unwrap_err();
        assert_eq!(Error::RoomClosing, err);
        // a client gets a code after which it may try again
        assert_eq!(
            PsrpcErrorCode::Unavailable,
            err.psrpc_error().unwrap().code()
        );
        deleted.join().unwrap().unwrap();
    });

    create(rm, "room-a").unwrap();
    assert!(exists(&store, "room-a"));
}

// A teardown that does not end holds up creates of its own room only.
#[test]
fn test_create_room_does_not_wait_for_another_rooms_teardown() {
    let store = TeardownStore::new(StdDuration::ZERO, None, true);
    let node = new_teardown_room_manager(&store);
    let rm = &*node.rm;

    create(rm, "room-a").unwrap();
    thread::scope(|s| {
        let deleted = s.spawn(|| delete(rm, "room-a"));
        store.until_deleting();

        let (created, res) = mpsc::channel();
        s.spawn(move || created.send(create(rm, "room-b")).unwrap());
        let res = res.recv_timeout(StdDuration::from_secs(10));
        store.unblock();
        res.expect("a create waited for the teardown of another room")
            .unwrap();
        deleted.join().unwrap().unwrap();
    });
}

// The locks of room names are bounded: a create past the bound is refused, and leaves nothing.
#[test]
fn test_create_room_fails_when_too_many_room_locks() {
    let store = TeardownStore::new(StdDuration::ZERO, None, true);
    let node = new_teardown_room_manager(&store);
    let rm = &*node.rm;
    rm.name_locks.set_max(1);
    rm.closing_room_wait
        .set(StdDuration::from_millis(20))
        .unwrap();

    create(rm, "room-a").unwrap();
    thread::scope(|s| {
        let deleted = s.spawn(|| delete(rm, "room-a"));
        store.until_deleting();

        let res = create(rm, "room-b");
        let stored = exists(&store, "room-b");
        store.unblock();
        assert_eq!(Error::TooManyRoomLocks, res.unwrap_err());
        assert!(!stored, "a refused create stored the room");
        deleted.join().unwrap().unwrap();
    });

    create(rm, "room-b").unwrap();
}

/// New for Musivum: whoever comes in while the room of the name is closing gets the room that the
/// next one gets too. The teardown took the room of that name out of the manager, also when
/// another had replaced the closed one: two who joined one after the other were in two rooms.
#[test]
fn test_a_create_during_a_teardown_makes_the_room_that_stays() {
    let store = TeardownStore::new(StdDuration::ZERO, None, false);
    let node = new_teardown_room_manager(&store);
    let rm = &*node.rm;
    let name = livekit::RoomName::from("room-a");

    create(rm, "room-a").unwrap();
    let closing = rm.get_room(&name).unwrap();
    // a room is closed some time before its teardown starts: its participants are closed first
    let (closed, is_closed) = mpsc::channel();
    let teardown = closing.on_close_callback().unwrap();
    closing.on_close(move |reason| {
        closed.send(()).unwrap();
        thread::sleep(StdDuration::from_millis(50));
        teardown(reason);
    });
    thread::scope(|s| {
        let close = s.spawn(|| closing.close(types::RoomCloseReason::IdleTimeout));
        is_closed.recv().unwrap();
        create(rm, "room-a").unwrap();
        let second = rm.get_room(&name).unwrap();
        close.join().unwrap();

        create(rm, "room-a").unwrap();
        let third = rm.get_room(&name).unwrap();
        assert!(!Arc::ptr_eq(&closing, &second));
        assert!(Arc::ptr_eq(&second, &third), "two rooms of one name");
        assert!(exists(&store, "room-a"));
    });
}

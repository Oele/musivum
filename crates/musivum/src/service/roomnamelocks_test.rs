// Ported from LiveKit, pkg/service/roomnamelocks_test.go, which upstream added after v1.14.1.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Has upstream's fixes after v1.14.1: fb1bd9096 (livekit/livekit#5356), which added the file.
// Changes: translated from Go to Rust, with threads for the goroutines. A caller whose context is
// canceled is one whose deadline has passed here. Releasing twice, which the original checks to be
// harmless, cannot be written with a guard. The counters of `TestRoomNameLocksExcludeSameName` are
// read and written in two steps, so that two callers inside one lock lose a count, where the
// original leaves that to Go's race detector.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use super::*;

fn name(name: &str) -> livekit::RoomName {
    livekit::RoomName::from(name)
}

// a deadline that has passed
fn canceled() -> Option<Instant> {
    Some(Instant::now())
}

#[test]
fn test_room_name_locks_other_names_do_not_wait() {
    let locks = RoomNameLocks::new(10);
    let _unlock_a = locks.lock(&name("a"), true, None).unwrap();

    let (got, res) = mpsc::channel();
    thread::scope(|s| {
        s.spawn(|| {
            // a deadline, so that the test ends when it fails
            let deadline = Instant::now() + Duration::from_secs(20);
            got.send(locks.lock(&name("b"), true, Some(deadline)).map(|_| ()))
                .unwrap();
        });
        res.recv_timeout(Duration::from_secs(10))
            .expect("a lock of another name waited for a held lock")
            .unwrap();
    });
}

#[test]
fn test_room_name_locks_same_name_waits() {
    let locks = RoomNameLocks::new(10);
    let unlock = locks.lock(&name("a"), true, None).unwrap();

    // while the lock is held, another caller does not get it
    let res = locks.lock(&name("a"), true, canceled());
    assert!(matches!(res, Err(Error::RoomLockFailed)));

    drop(unlock);

    let unlock = locks.lock(&name("a"), true, None).unwrap();
    // New: a caller that waits gets it once it is unlocked
    thread::scope(|s| {
        let waits = s.spawn(|| locks.lock(&name("a"), true, None).is_ok());
        while locks.mu.lock().locks[&name("a")].refs < 2 {
            thread::yield_now();
        }
        drop(unlock);
        assert!(waits.join().unwrap());
    });
    assert_eq!(0, locks.size());
}

#[test]
fn test_room_name_locks_are_dropped_when_unused() {
    let locks = RoomNameLocks::new(10);
    assert_eq!(0, locks.size());

    let unlock = locks.lock(&name("a"), true, None).unwrap();
    assert_eq!(1, locks.size());

    // a caller that gives up while it waits does not leave a lock behind, and does not drop the one
    // that is held
    assert!(locks.lock(&name("a"), true, canceled()).is_err());
    assert_eq!(1, locks.size());

    drop(unlock);
    assert_eq!(0, locks.size());
}

#[test]
fn test_room_name_locks_limit() {
    let locks = RoomNameLocks::new(2);
    let unlock_a = locks.lock(&name("a"), true, None).unwrap();
    let unlock_b = locks.lock(&name("b"), true, None).unwrap();

    let res = locks.lock(&name("c"), true, None);
    assert!(matches!(res, Err(Error::TooManyRoomLocks)));
    assert_eq!(2, locks.size(), "a refused lock must not be counted");

    // a name that has a lock is not refused: it waits like any other caller
    let res = locks.lock(&name("a"), true, canceled());
    assert!(matches!(res, Err(Error::RoomLockFailed)));

    // a teardown is never refused
    let unlock_c = locks.lock(&name("c"), false, None).unwrap();
    assert_eq!(3, locks.size());
    drop(unlock_c);

    // a lock can be created again once another is dropped
    drop(unlock_a);
    drop(locks.lock(&name("c"), true, None).unwrap());
    drop(unlock_b);
    assert_eq!(0, locks.size());
}

#[test]
fn test_room_name_locks_exclude_same_name() {
    let locks = RoomNameLocks::new(10);
    let names = ["a", "b", "c"].map(name);
    let counters = [const { AtomicUsize::new(0) }; 3];

    thread::scope(|s| {
        for i in 0..60 {
            let (locks, name, counter) = (&locks, &names[i % 3], &counters[i % 3]);
            s.spawn(move || {
                for _ in 0..50 {
                    let _unlock = locks.lock(name, true, None).unwrap();
                    // two steps, kept together by nothing but the lock
                    let count = counter.load(Ordering::Relaxed);
                    thread::yield_now();
                    counter.store(count + 1, Ordering::Relaxed);
                }
            });
        }
    });

    for counter in &counters {
        assert_eq!(20 * 50, counter.load(Ordering::Relaxed));
    }
    assert_eq!(0, locks.size());
}

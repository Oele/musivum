// Ported from LiveKit, pkg/service/roomnamelocks.go, which upstream added after v1.14.1.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Has upstream's fixes after v1.14.1: fb1bd9096 (livekit/livekit#5356), which added the file.
// Changes: translated from Go to Rust. `lock` takes a deadline in place of a context; a caller
// that is still waiting then gets `ErrRoomLockFailed`, which the original's `getOrCreateRoom` makes
// of the context's error. The function that unlocks is a guard, which unlocks when it is dropped.
// The channel of one place that a lock is upstream, is a flag with a condition variable: it wakes
// who waits longest, but a caller that comes at that moment may be ahead of it, where a channel
// keeps the order.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::{Condvar, Mutex};

use super::Error;
use crate::go::core::block_in_place;
use crate::protocol::livekit;

// maxRoomNameLocks limits how many room names can have a lock at the same time.
pub(super) const MAX_ROOM_NAME_LOCKS: usize = 10_000;

// roomNameLocks is a set of locks, one per room name. A lock exists only while a caller holds it or
// waits for it, so callers with different names never wait for each other.
pub(super) struct RoomNameLocks {
    mu: Mutex<Locks>,
}

struct Locks {
    locks: HashMap<livekit::RoomName, RoomNameLock>,
    max: usize,
}

struct RoomNameLock {
    held: bool,
    unlocked: Arc<Condvar>,
    refs: usize, // callers that hold the lock or wait for it
}

/// The lock of a room name, held until this is dropped.
pub(super) struct RoomNameGuard<'a> {
    locks: &'a RoomNameLocks,
    room_name: livekit::RoomName,
}

impl RoomNameLocks {
    pub(super) fn new(max: usize) -> RoomNameLocks {
        RoomNameLocks {
            mu: Mutex::new(Locks {
                locks: HashMap::new(),
                max,
            }),
        }
    }

    // lock takes the lock of the room name, and waits for it until the deadline, if there is one.
    // With limited set it fails with ErrTooManyRoomLocks when the name has no lock yet and the
    // limit is reached.
    pub(super) fn lock(
        &self,
        room_name: &livekit::RoomName,
        limited: bool,
        deadline: Option<Instant>,
    ) -> Result<RoomNameGuard<'_>, Error> {
        {
            let mut l = self.mu.lock();
            if limited && l.locks.len() >= l.max && !l.locks.contains_key(room_name) {
                return Err(Error::TooManyRoomLocks);
            }
            let rl = l
                .locks
                .entry(room_name.clone())
                .or_insert_with(|| RoomNameLock {
                    held: false,
                    unlocked: Arc::new(Condvar::new()),
                    refs: 0,
                });
            rl.refs += 1;
            if !rl.held {
                rl.held = true;
                return Ok(self.guard(room_name));
            }
        }
        block_in_place(|| self.wait(room_name, deadline))
    }

    // Waits for the lock of a caller that is counted in its `refs`, so that it exists.
    fn wait(
        &self,
        room_name: &livekit::RoomName,
        deadline: Option<Instant>,
    ) -> Result<RoomNameGuard<'_>, Error> {
        let mut l = self.mu.lock();
        let mut timed_out = false;
        loop {
            let rl = l
                .locks
                .get_mut(room_name)
                .expect("a lock that is waited for");
            if !rl.held {
                rl.held = true;
                return Ok(self.guard(room_name));
            }
            if timed_out {
                l.release(room_name);
                return Err(Error::RoomLockFailed);
            }
            let unlocked = rl.unlocked.clone();
            match deadline {
                Some(deadline) => timed_out = unlocked.wait_until(&mut l, deadline).timed_out(),
                None => unlocked.wait(&mut l),
            }
        }
    }

    fn guard(&self, room_name: &livekit::RoomName) -> RoomNameGuard<'_> {
        RoomNameGuard {
            locks: self,
            room_name: room_name.clone(),
        }
    }

    #[cfg(test)]
    pub(super) fn size(&self) -> usize {
        self.mu.lock().locks.len()
    }

    /// `SetMaxRoomNameLocks` of export_test.go, for these locks.
    #[cfg(test)]
    pub(super) fn set_max(&self, max: usize) {
        self.mu.lock().max = max;
    }
}

impl Locks {
    fn release(&mut self, room_name: &livekit::RoomName) {
        if let Some(rl) = self.locks.get_mut(room_name) {
            rl.refs -= 1;
            if rl.refs == 0 {
                self.locks.remove(room_name);
            }
        }
    }
}

impl Drop for RoomNameGuard<'_> {
    fn drop(&mut self) {
        let mut l = self.locks.mu.lock();
        if let Some(rl) = l.locks.get_mut(&self.room_name) {
            rl.held = false;
            rl.unlocked.notify_one();
        }
        l.release(&self.room_name);
    }
}

#[cfg(test)]
#[path = "roomnamelocks_test.rs"]
mod roomnamelocks_test;

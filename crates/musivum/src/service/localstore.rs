// Ported from LiveKit, pkg/service/localstore.go at v1.14.0.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the agent dispatches and jobs (`StoreAgentDispatch`,
// `DeleteAgentDispatch`, `ListAgentDispatches`, `StoreAgentJob`, `DeleteAgentJob` and their
// maps) are not here, since agents are left out. The store keeps copies of what it is given
// and hands out copies, where the original keeps and hands out the pointers it is given;
// `StoreRoom` therefore sets the creation time of a room without one on its copy, not on
// the caller's room. The global lock, a Go mutex locked by `LockRoom` and unlocked by
// `UnlockRoom`, is a flag with a condition variable, since a Rust mutex's guard cannot be
// held from one call to the next. The methods are in three blocks, one per trait they belong
// to, each in the original's order; `RevokeRoomParticipant` and `IsRoomParticipantRevoked`
// are a fourth, for `TokenRevocationStore`. The revocations' queue ordered by expiry
// (`container/list`, whose elements each revocation keeps) is an ordered map, keyed by the
// expiry and a number counting up with every insertion, so that revocations of the same
// expiry stay in the order they were queued in, as in the list; the key is what a revocation
// keeps as its element.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use parking_lot::{Condvar, Mutex, RwLock};

use super::{
    Error, ObjectStore, OssServiceStore, ServiceStore, TokenRevocationStore,
    gen_room_participant_revocation_identifier,
};
use crate::go::time::{self, Duration, Time};
use crate::protocol::livekit;

const TOKEN_REVOCATION_CLEANUP_INTERVAL: Duration = time::MINUTE;

#[derive(Clone, Debug)]
struct TokenRevocation {
    id: String,
    not_before: Time,
    expires_at: Time,
    expire_ele: ExpireEle,
}

// `*list.Element`: the revocation's key in the queue
type ExpireEle = (Time, u64);

// encapsulates CRUD operations for room settings
pub struct LocalStore {
    // `revocationLock sync.RWMutex` and what it guards
    revocation_lock: RwLock<TokenRevocations>,

    lock: RwLock<LocalStoreInner>,
    // `globalLock sync.Mutex`: whether it is locked, and where a locker waits for it
    global_lock: Mutex<bool>,
    global_unlocked: Condvar,
}

#[derive(Default)]
struct LocalStoreInner {
    // map of roomName => room
    rooms: HashMap<livekit::RoomName, livekit::Room>,
    room_internal: HashMap<livekit::RoomName, livekit::RoomInternal>,
    // map of roomName => { identity: participant }
    participants:
        HashMap<livekit::RoomName, HashMap<livekit::ParticipantIdentity, livekit::ParticipantInfo>>,
}

struct TokenRevocations {
    token_revocations: HashMap<String, TokenRevocation>,
    // ordered by expiresAt
    token_revocation_queue: BTreeMap<ExpireEle, String>,
    // the number of the next insertion into the queue
    queued: u64,
    last_revocation_cleanup: Time,
}

impl LocalStore {
    pub fn new() -> Arc<LocalStore> {
        Arc::new(LocalStore {
            revocation_lock: RwLock::new(TokenRevocations {
                token_revocations: HashMap::new(),
                token_revocation_queue: BTreeMap::new(),
                queued: 0,
                last_revocation_cleanup: time::now(),
            }),

            lock: RwLock::new(LocalStoreInner::default()),
            global_lock: Mutex::new(false),
            global_unlocked: Condvar::new(),
        })
    }
}

impl ObjectStore for LocalStore {
    fn store_room(
        &self,
        room: &livekit::Room,
        internal: Option<&livekit::RoomInternal>,
    ) -> Result<(), Error> {
        let mut room = room.clone();
        if room.creation_time == 0 {
            let now = time::now();
            room.creation_time = now.unix_secs();
            room.creation_time_ms = now.unix_milli();
        }
        let room_name = livekit::RoomName::from(room.name.as_str());

        let mut inner = self.lock.write();
        inner.rooms.insert(room_name.clone(), room);
        match internal {
            Some(internal) => {
                inner.room_internal.insert(room_name, internal.clone());
            }
            None => {
                inner.room_internal.remove(&room_name);
            }
        }
        drop(inner);

        Ok(())
    }

    fn lock_room(
        &self,
        _room_name: &livekit::RoomName,
        _duration: Duration,
    ) -> Result<String, Error> {
        // local rooms lock & unlock globally
        let mut locked = self.global_lock.lock();
        while *locked {
            self.global_unlocked.wait(&mut locked);
        }
        *locked = true;
        Ok(String::new())
    }

    fn unlock_room(&self, _room_name: &livekit::RoomName, _uid: &str) -> Result<(), Error> {
        let mut locked = self.global_lock.lock();
        if !*locked {
            // what Go's sync.Mutex does on an unlock without a lock
            panic!("sync: unlock of unlocked mutex");
        }
        *locked = false;
        self.global_unlocked.notify_one();
        Ok(())
    }

    fn store_participant(
        &self,
        room_name: &livekit::RoomName,
        participant: &livekit::ParticipantInfo,
    ) -> Result<(), Error> {
        let mut inner = self.lock.write();
        let room_participants = inner.participants.entry(room_name.clone()).or_default();
        room_participants.insert(
            livekit::ParticipantIdentity::from(participant.identity.as_str()),
            participant.clone(),
        );
        Ok(())
    }

    fn delete_participant(
        &self,
        room_name: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
    ) -> Result<(), Error> {
        let mut inner = self.lock.write();

        if let Some(room_participants) = inner.participants.get_mut(room_name) {
            room_participants.remove(identity);
        }
        Ok(())
    }
}

impl ServiceStore for LocalStore {
    fn load_room(
        &self,
        room_name: &livekit::RoomName,
        include_internal: bool,
    ) -> Result<(livekit::Room, Option<livekit::RoomInternal>), Error> {
        let inner = self.lock.read();

        let Some(room) = inner.rooms.get(room_name) else {
            return Err(Error::RoomNotFound);
        };

        let mut internal = None;
        if include_internal {
            internal = inner.room_internal.get(room_name).cloned();
        }

        Ok((room.clone(), internal))
    }

    fn room_exists(&self, room_name: &livekit::RoomName) -> Result<bool, Error> {
        match self.load_room(room_name, false) {
            Err(Error::RoomNotFound) => Ok(false),
            Err(err) => Err(err),
            Ok(_) => Ok(true),
        }
    }

    fn list_rooms(
        &self,
        room_names: Option<&[livekit::RoomName]>,
    ) -> Result<Vec<livekit::Room>, Error> {
        let names: HashSet<&str> = room_names
            .unwrap_or_default()
            .iter()
            .map(|name| name.as_str())
            .collect();
        let inner = self.lock.read();
        let mut rooms = Vec::with_capacity(inner.rooms.len());
        for r in inner.rooms.values() {
            let found = names.contains(r.name.as_str());
            if room_names.is_none() || found {
                rooms.push(r.clone());
            }
        }
        Ok(rooms)
    }
}

impl OssServiceStore for LocalStore {
    fn delete_room(&self, room_name: &livekit::RoomName) -> Result<(), Error> {
        let room = match self.load_room(room_name, false) {
            Err(Error::RoomNotFound) => return Ok(()),
            Err(err) => return Err(err),
            Ok((room, _)) => room,
        };

        let mut inner = self.lock.write();

        let name = livekit::RoomName::from(room.name.as_str());
        inner.participants.remove(&name);
        inner.rooms.remove(&name);
        inner.room_internal.remove(&name);
        // agentDispatches and agentJobs: not here
        Ok(())
    }

    fn load_participant(
        &self,
        room_name: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
    ) -> Result<livekit::ParticipantInfo, Error> {
        let inner = self.lock.read();

        let Some(room_participants) = inner.participants.get(room_name) else {
            return Err(Error::ParticipantNotFound);
        };
        let Some(participant) = room_participants.get(identity) else {
            return Err(Error::ParticipantNotFound);
        };
        Ok(participant.clone())
    }

    fn has_participant(
        &self,
        room_name: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
    ) -> Result<bool, Error> {
        // p != nil, utils.ScreenError(err, ErrParticipantNotFound)
        match self.load_participant(room_name, identity) {
            Ok(_) => Ok(true),
            Err(Error::ParticipantNotFound) => Ok(false),
            Err(err) => Err(err),
        }
    }

    fn list_participants(
        &self,
        room_name: &livekit::RoomName,
    ) -> Result<Vec<livekit::ParticipantInfo>, Error> {
        let inner = self.lock.read();

        let Some(room_participants) = inner.participants.get(room_name) else {
            // empty array
            return Ok(Vec::new());
        };

        let mut items = Vec::with_capacity(room_participants.len());
        for p in room_participants.values() {
            items.push(p.clone());
        }

        Ok(items)
    }
}

// StoreAgentDispatch, DeleteAgentDispatch, ListAgentDispatches, StoreAgentJob and
// DeleteAgentJob: not ported (agents are left out).

impl TokenRevocationStore for LocalStore {
    fn revoke_room_participant(
        &self,
        room: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
        not_before: Time,
        ttl: Duration,
    ) -> Result<(), Error> {
        let now = time::now();
        let not_before = Time::unix(not_before.unix_secs(), 0);
        let expires_at = now.add(ttl);

        let mut s = self.revocation_lock.write();

        s.cleanup_revoked_tokens_locked(now);

        let id = gen_room_participant_revocation_identifier(identity, room);
        let Some(mut r) = s.token_revocations.get(&id).cloned() else {
            let mut r = TokenRevocation {
                id: id.clone(),
                not_before,
                expires_at,
                expire_ele: (Time::ZERO, 0),
            };
            s.queue_token_revocation_locked(&mut r);
            s.token_revocations.insert(id, r);
            return Ok(());
        };

        // an expired revocation that was not cleaned up yet is replaced
        if !now.before(r.expires_at) || not_before.after(r.not_before) {
            r.not_before = not_before;
        }
        if expires_at.after(r.expires_at) {
            r.expires_at = expires_at;
            s.token_revocation_queue.remove(&r.expire_ele);
            s.queue_token_revocation_locked(&mut r);
        }
        s.token_revocations.insert(id, r);
        Ok(())
    }

    fn is_room_participant_revoked(
        &self,
        identity: &livekit::ParticipantIdentity,
        room: &livekit::RoomName,
    ) -> Result<(bool, Option<Time>), Error> {
        let now = time::now();

        let s = self.revocation_lock.read();
        let mut not_before = None;
        if let Some(r) = s
            .token_revocations
            .get(&gen_room_participant_revocation_identifier(identity, room))
            && now.before(r.expires_at)
        {
            not_before = Some(r.not_before);
        }
        let cleanup_due = s.is_revoked_tokens_cleanup_due_locked(now);
        drop(s);

        if cleanup_due {
            self.revocation_lock
                .write()
                .cleanup_revoked_tokens_locked(now);
        }

        Ok((not_before.is_some(), not_before))
    }
}

impl TokenRevocations {
    fn queue_token_revocation_locked(&mut self, r: &mut TokenRevocation) {
        // after every revocation that does not expire later, where the original inserts it
        r.expire_ele = (r.expires_at, self.queued);
        self.queued += 1;
        self.token_revocation_queue
            .insert(r.expire_ele, r.id.clone());
    }

    fn is_revoked_tokens_cleanup_due_locked(&self, now: Time) -> bool {
        !self.token_revocation_queue.is_empty()
            && now.sub(self.last_revocation_cleanup) >= TOKEN_REVOCATION_CLEANUP_INTERVAL
    }

    fn cleanup_revoked_tokens_locked(&mut self, now: Time) {
        if !self.is_revoked_tokens_cleanup_due_locked(now) {
            return;
        }
        self.last_revocation_cleanup = now;

        while let Some(entry) = self.token_revocation_queue.first_entry() {
            if now.before(self.token_revocations[entry.get()].expires_at) {
                break;
            }
            let id = entry.remove();
            self.token_revocations.remove(&id);
        }
    }
}

#[cfg(test)]
#[path = "tokenrevocation_internal_test.rs"]
mod tokenrevocation_internal_test;

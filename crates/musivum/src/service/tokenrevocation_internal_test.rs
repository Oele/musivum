// Ported from LiveKit, pkg/service/tokenrevocation_internal_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; a module of the local store's, whose fields the
// helpers read as the original's do. The context parameters are dropped.

use super::*;
use crate::go::time::{HOUR, MINUTE, SECOND};

fn get_revocation(s: &LocalStore, identity: &str, room: &str) -> Option<TokenRevocation> {
    let s = s.revocation_lock.read();
    s.token_revocations
        .get(&gen_room_participant_revocation_identifier(
            &identity.into(),
            &room.into(),
        ))
        .cloned()
}

fn revocation_queue(s: &LocalStore) -> Vec<String> {
    let s = s.revocation_lock.read();
    let mut identities = Vec::new();
    for id in s.token_revocation_queue.values() {
        identities.push(id[id.rfind(':').map_or(0, |i| i + 1)..].to_string());
    }
    identities
}

fn make_revocation_cleanup_due(s: &LocalStore) {
    let mut s = s.revocation_lock.write();
    s.last_revocation_cleanup = time::now().add(-TOKEN_REVOCATION_CLEANUP_INTERVAL);
}

// `require.WithinDuration`
fn assert_within_duration(expected: Time, actual: Time, delta: Duration) {
    let dt = expected.sub(actual);
    assert!(
        dt >= -delta && dt <= delta,
        "max difference between {expected:?} and {actual:?} allowed is {delta:?}, but difference was {dt:?}"
    );
}

fn revoke(s: &LocalStore, identity: &str, not_before: Time, ttl: Duration) {
    s.revoke_room_participant(&"room".into(), &identity.into(), not_before, ttl)
        .unwrap();
}

fn is_revoked(s: &LocalStore, identity: &str) -> (bool, Option<Time>) {
    s.is_room_participant_revoked(&identity.into(), &"room".into())
        .unwrap()
}

#[test]
fn test_local_store_revocation_cleanup() {
    let s = LocalStore::new();
    revoke(&s, "expired", time::now(), -MINUTE);
    revoke(&s, "fresh", time::now(), HOUR);

    let (revoked, _) = is_revoked(&s, "expired");
    assert!(!revoked);

    // cleanup runs at most once per interval
    assert!(get_revocation(&s, "expired", "room").is_some());

    make_revocation_cleanup_due(&s);
    let (revoked, _) = is_revoked(&s, "fresh");
    assert!(revoked);
    assert!(get_revocation(&s, "expired", "room").is_none());
    assert_eq!(vec!["fresh"], revocation_queue(&s));

    // revoking cleans up as well
    revoke(&s, "expired", time::now(), -MINUTE);
    make_revocation_cleanup_due(&s);
    revoke(&s, "other", time::now(), HOUR);
    assert!(get_revocation(&s, "expired", "room").is_none());
    assert_eq!(vec!["fresh", "other"], revocation_queue(&s));
}

#[test]
fn test_local_store_revocation_queue_order() {
    let s = LocalStore::new();
    revoke(&s, "a", time::now(), HOUR);
    revoke(&s, "b", time::now(), MINUTE);
    revoke(&s, "c", time::now(), 30 * MINUTE);
    assert_eq!(vec!["b", "c", "a"], revocation_queue(&s));

    // a later expiry moves the revocation back in the queue
    revoke(&s, "b", time::now(), 2 * HOUR);
    assert_eq!(vec!["c", "a", "b"], revocation_queue(&s));
}

#[test]
fn test_local_store_revocation_ttl() {
    let s = LocalStore::new();
    revoke(&s, "identity", time::now(), 24 * HOUR);

    let r = get_revocation(&s, "identity", "room").unwrap();
    assert_within_duration(time::now().add(24 * HOUR), r.expires_at, 5 * SECOND);

    // a shorter revocation does not cut the existing one short
    revoke(&s, "identity", time::now(), MINUTE);
    let r = get_revocation(&s, "identity", "room").unwrap();
    assert_within_duration(time::now().add(24 * HOUR), r.expires_at, 5 * SECOND);
}

#[test]
fn test_local_store_revocation_replaces_expired() {
    let s = LocalStore::new();
    let later = time::now().add(HOUR);
    revoke(&s, "identity", later, -MINUTE);

    // the expired revocation is not merged into the new one
    let now = time::now();
    revoke(&s, "identity", now, HOUR);
    let (revoked, not_before) = is_revoked(&s, "identity");
    assert!(revoked);
    assert_eq!(now.unix_secs(), not_before.unwrap().unix_secs());
}

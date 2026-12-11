// Ported from LiveKit, pkg/service/tokenrevocation_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the context parameters are dropped. Not here: the
// tests of the Redis store (`TestRedisStoreTokenRevocation`, `TestRedisStoreTokenRevocationTTL`,
// `TestRedisStoreTokenRevocationReportsErrors`; there is no Redis store).

use crate::config::Config;
use crate::go::time::{self, HOUR, SECOND, Time};
use crate::protocol::livekit;
use crate::protocol::utils::guid;
use crate::service::{
    LocalStore, TokenRevocationStore, gen_room_participant_revocation_identifier,
};

const REVOCATION_TEST_TTL: time::Duration = HOUR;

// tokens whose nbf is earlier than notBefore minus the one minute leeway are revoked
fn revoke_for_test(store: &dyn TokenRevocationStore, room: &str, identity: &str, not_before: Time) {
    store
        .revoke_room_participant(
            &room.into(),
            &identity.into(),
            not_before,
            REVOCATION_TEST_TTL,
        )
        .unwrap();
}

#[test]
fn test_gen_room_participant_revocation_identifier() {
    let id = gen_room_participant_revocation_identifier(&"identity".into(), &"room".into());
    assert_eq!("token_revocation:room:room:participant:identity", id);

    // separators inside names must not cause collisions
    assert_ne!(
        gen_room_participant_revocation_identifier(&"b:participant:c".into(), &"a".into()),
        gen_room_participant_revocation_identifier(&"c".into(), &"a:participant:b".into()),
    );
}

fn test_token_revocation_store(store: &dyn TokenRevocationStore) {
    let room = livekit::RoomName::from(guid::new("room_"));
    let identity = livekit::ParticipantIdentity::from(guid::new("identity_"));
    let other_identity = livekit::ParticipantIdentity::from(format!("{identity}_other"));
    let other_room = livekit::RoomName::from(format!("{room}_other"));

    let (revoked, _) = store.is_room_participant_revoked(&identity, &room).unwrap();
    assert!(!revoked);

    let revoked_at = Time::unix(time::now().unix_secs(), 0);
    revoke_for_test(store, room.as_str(), identity.as_str(), revoked_at);

    let (revoked, stored_revoked_at) = store.is_room_participant_revoked(&identity, &room).unwrap();
    assert!(revoked);
    assert!(stored_revoked_at.is_some());
    assert_eq!(
        revoked_at.unix_secs(),
        stored_revoked_at.unwrap().unix_secs()
    );

    // revocation is scoped to the room and identity
    let (revoked, _) = store
        .is_room_participant_revoked(&other_identity, &room)
        .unwrap();
    assert!(!revoked);

    let (revoked, _) = store
        .is_room_participant_revoked(&identity, &other_room)
        .unwrap();
    assert!(!revoked);

    // revoking again moves the revocation time forward
    revoke_for_test(
        store,
        room.as_str(),
        identity.as_str(),
        revoked_at.add(30 * SECOND),
    );

    let (revoked, stored_revoked_at) = store.is_room_participant_revoked(&identity, &room).unwrap();
    assert!(revoked);
    assert_eq!(
        revoked_at.add(30 * SECOND).unix_secs(),
        stored_revoked_at.unwrap().unix_secs()
    );

    // but never back
    revoke_for_test(store, room.as_str(), identity.as_str(), revoked_at);

    let (revoked, stored_revoked_at) = store.is_room_participant_revoked(&identity, &room).unwrap();
    assert!(revoked);
    assert_eq!(
        revoked_at.add(30 * SECOND).unix_secs(),
        stored_revoked_at.unwrap().unix_secs()
    );
}

#[test]
fn test_local_store_token_revocation() {
    test_token_revocation_store(LocalStore::new().as_ref());
}

#[test]
fn test_local_store_token_revocation_concurrent() {
    let store = LocalStore::new();

    std::thread::scope(|scope| {
        for i in 0..20 {
            let store = store.clone();
            scope.spawn(move || {
                let identity = livekit::ParticipantIdentity::from(format!("identity_{i}"));
                for _ in 0..100 {
                    let _ = store.revoke_room_participant(
                        &"room".into(),
                        &identity,
                        time::now(),
                        REVOCATION_TEST_TTL,
                    );
                    let _ = store.is_room_participant_revoked(&identity, &"room".into());
                }
            });
        }
    });

    for i in 0..20 {
        let (revoked, _) = store
            .is_room_participant_revoked(&format!("identity_{i}").into(), &"room".into())
            .unwrap();
        assert!(revoked);
    }
}

// The revocation TTL can be raised above the validity of the tokens handed out to participants.
#[test]
fn test_token_revocation_ttl_config() {
    let conf = Config::new("", true).unwrap();
    assert!(!conf.token_revocation.enabled);
    assert!(
        conf.token_revocation.ttl.is_zero(),
        "unset, the room service falls back to its default"
    );

    let conf = Config::new("token_revocation:\n  enabled: true\n  ttl: 48h\n", true).unwrap();
    assert!(conf.token_revocation.enabled);
    assert_eq!(48 * HOUR, conf.token_revocation.ttl);
}

// Not here: TestRedisStoreTokenRevocation, TestRedisStoreTokenRevocationTTL and
// TestRedisStoreTokenRevocationReportsErrors (see the header).

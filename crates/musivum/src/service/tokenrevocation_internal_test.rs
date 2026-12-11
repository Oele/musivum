// Ported from LiveKit, pkg/service/tokenrevocation_internal_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; a module of the local store's, whose fields the
// helpers read as the original's do. The context parameters are dropped; the context of a
// call to the room service is an `Extensions`. The participant client's fake answers a call
// it was not told about with an empty response, where Go's gives nil (which the service turns
// into an empty response all the same where it matters); the error Go's fake is told to give
// (`errors.New(...)`) is a psrpc error of code `Unknown` with that text, as such an error
// arrives through psrpc.

use std::sync::Arc;

use http::Extensions;

use super::*;
use crate::config::{ApiConfig, LimitConfig};
use crate::go::time::{HOUR, MINUTE, SECOND};
use crate::protocol::auth::{ClaimGrants, VideoGrant};
use crate::routing::{
    FakeRouter, FakeTypedParticipantClient, FakeTypedRoomClient, PsrpcError, PsrpcErrorCode,
    new_topic_formatter,
};
use crate::service::{
    NilRevokeTokenClient, OssServiceStore, RevokeTokenClient, RoomService,
    TOKEN_REVOCATION_DEFAULT_TTL, new_store_revoke_token_client, with_api_key,
};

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

#[derive(Clone, Debug, PartialEq)]
struct RevocationCall {
    room: livekit::RoomName,
    identity: livekit::ParticipantIdentity,
    not_before: Time,
    ttl: Duration,
}

#[derive(Default)]
struct RecordingRevocationStore {
    err: Mutex<Option<Error>>,
    calls: Mutex<Vec<RevocationCall>>,
}

impl TokenRevocationStore for RecordingRevocationStore {
    fn revoke_room_participant(
        &self,
        room: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
        not_before: Time,
        ttl: Duration,
    ) -> Result<(), Error> {
        if let Some(err) = &*self.err.lock() {
            return Err(err.clone());
        }
        self.calls.lock().push(RevocationCall {
            room: room.clone(),
            identity: identity.clone(),
            not_before,
            ttl,
        });
        Ok(())
    }

    fn is_room_participant_revoked(
        &self,
        _identity: &livekit::ParticipantIdentity,
        _room: &livekit::RoomName,
    ) -> Result<(bool, Option<Time>), Error> {
        Ok((false, None))
    }
}

impl RecordingRevocationStore {
    fn calls(&self) -> Vec<RevocationCall> {
        self.calls.lock().clone()
    }
}

struct RevocationRoomServiceTest {
    svc: Arc<RoomService>,
    room_store: Arc<LocalStore>,
    revocations: Arc<RecordingRevocationStore>,
    participant_client: Arc<FakeTypedParticipantClient>,
}

fn new_revocation_room_service_test(ttl: Duration, enabled: bool) -> RevocationRoomServiceTest {
    let room_store = LocalStore::new();
    let revocations = Arc::new(RecordingRevocationStore::default());
    let participant_client = Arc::new(FakeTypedParticipantClient::default());
    let mut revoke_token_client: Arc<dyn RevokeTokenClient> = Arc::new(NilRevokeTokenClient);
    if enabled {
        revoke_token_client = new_store_revoke_token_client(revocations.clone(), ttl);
    }
    let limit_conf = LimitConfig {
        max_room_name_length: 16,
        max_participant_identity_length: 16,
        ..Default::default()
    };
    let svc = RoomService::new(
        limit_conf,
        ApiConfig::default(),
        Arc::new(FakeRouter::default()),
        // nil upstream, which the calls under test do not use
        Arc::new(crate::service::FakeRoomAllocator::default()),
        room_store.clone(),
        Some(room_store.clone() as Arc<dyn OssServiceStore>),
        new_topic_formatter(),
        Arc::new(FakeTypedRoomClient::default()),
        participant_client.clone(),
        revoke_token_client,
    )
    .unwrap();
    RevocationRoomServiceTest {
        svc,
        room_store,
        revocations,
        participant_client,
    }
}

impl RevocationRoomServiceTest {
    fn add_participant(&self, identity: &str) {
        self.room_store
            .store_participant(
                &"room".into(),
                &livekit::ParticipantInfo {
                    identity: identity.into(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
}

fn revocation_admin_context() -> Extensions {
    let mut ctx = Extensions::new();
    with_api_key(
        &mut ctx,
        Some(ClaimGrants {
            video: Some(VideoGrant {
                room: "room".into(),
                room_admin: true,
                ..Default::default()
            }),
            ..Default::default()
        }),
        "",
    );
    ctx
}

#[test]
fn test_room_service_remove_participant_token_revocation() {
    let ctx = revocation_admin_context();
    let req = |identity: &str, revoke_token_ts: i64| livekit::RoomParticipantIdentity {
        room: "room".into(),
        identity: identity.into(),
        revoke_token_ts,
    };
    let now_unix = || time::now().unix_secs();

    // "disabled"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, false);

        // revoke_token_ts is still validated, but nothing is revoked and not found is kept
        let err = tt
            .svc
            .remove_participant(&ctx, &req("absent", 1))
            .unwrap_err();
        assert!(err.is(&Error::InvalidRevokeTokenTs), "{err}");
        let err = tt
            .svc
            .remove_participant(&ctx, &req("absent", now_unix()))
            .unwrap_err();
        assert!(err.is(&Error::ParticipantNotFound), "{err}");
        let err = tt
            .svc
            .remove_participant(&ctx, &req("identity_exceeding_limit", 0))
            .unwrap_err();
        assert!(err.is(&Error::ParticipantIdentityExceedsLimits), "{err}");
        assert!(tt.revocations.calls().is_empty());
    }

    // "cutoff defaults to now"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);
        tt.add_participant("alice");

        let res = tt.svc.remove_participant(&ctx, &req("alice", 0));
        assert!(res.is_ok());
        assert_eq!(1, tt.participant_client.remove_participant_call_count());
        let calls = tt.revocations.calls();
        assert_eq!(1, calls.len());
        let call = &calls[0];
        assert_eq!(livekit::RoomName::from("room"), call.room);
        assert_eq!(livekit::ParticipantIdentity::from("alice"), call.identity);
        assert_within_duration(time::now(), call.not_before, 2 * SECOND);
        assert_eq!(TOKEN_REVOCATION_DEFAULT_TTL, call.ttl);
    }

    // "revoke_token_ts adds the leeway"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);
        tt.add_participant("alice");

        let ts = now_unix();
        tt.svc.remove_participant(&ctx, &req("alice", ts)).unwrap();
        let calls = tt.revocations.calls();
        assert_eq!(1, calls.len());
        assert_eq!(ts + 60, calls[0].not_before.unix_secs());
    }

    // "revoke_token_ts out of range"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);
        tt.add_participant("alice");

        for ts in [now_unix() - 120, now_unix() + 120] {
            let err = tt
                .svc
                .remove_participant(&ctx, &req("alice", ts))
                .unwrap_err();
            assert!(err.is(&Error::InvalidRevokeTokenTs), "{err}");
        }
        assert_eq!(0, tt.participant_client.remove_participant_call_count());
        assert!(tt.revocations.calls().is_empty());
    }

    // "absent participant is revoked and not found is returned"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);

        let err = tt
            .svc
            .remove_participant(&ctx, &req("absent", 0))
            .unwrap_err();
        assert!(err.is(&Error::ParticipantNotFound), "{err}");
        assert_eq!(1, tt.revocations.calls().len());
    }

    // "absent participant with revoke_token_ts succeeds"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);

        let res = tt.svc.remove_participant(&ctx, &req("absent", now_unix()));
        assert!(res.is_ok());
        assert_eq!(1, tt.revocations.calls().len());
    }

    // "not found from the participant node is revoked"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);
        tt.add_participant("alice");
        tt.participant_client
            .remove_participant_returns(Err(PsrpcError::new(
                PsrpcErrorCode::Unknown,
                Error::ParticipantNotFound.to_string(),
            )));

        assert!(tt.svc.remove_participant(&ctx, &req("alice", 0)).is_err());
        assert_eq!(1, tt.revocations.calls().len());
    }

    // "other removal errors do not revoke"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);
        tt.add_participant("alice");
        tt.participant_client
            .remove_participant_returns(Err(PsrpcError::new(PsrpcErrorCode::Unknown, "timeout")));

        assert!(tt.svc.remove_participant(&ctx, &req("alice", 0)).is_err());
        assert!(tt.revocations.calls().is_empty());
    }

    // "store failure is returned only with revoke_token_ts"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);
        tt.add_participant("alice");
        let store_err: Error = std::io::Error::other("store unavailable").into();
        *tt.revocations.err.lock() = Some(store_err.clone());

        assert!(tt.svc.remove_participant(&ctx, &req("alice", 0)).is_ok());

        let err = tt
            .svc
            .remove_participant(&ctx, &req("alice", now_unix()))
            .unwrap_err();
        assert_eq!(store_err, err);
    }

    // "configured ttl"
    {
        let tt = new_revocation_room_service_test(48 * HOUR, true);
        tt.add_participant("alice");

        tt.svc.remove_participant(&ctx, &req("alice", 0)).unwrap();
        assert_eq!(48 * HOUR, tt.revocations.calls()[0].ttl);
    }

    // "length limits"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);

        let err = tt
            .svc
            .remove_participant(&ctx, &req("identity_exceeding_limit", 0))
            .unwrap_err();
        assert!(err.is(&Error::ParticipantIdentityExceedsLimits), "{err}");
        assert!(tt.revocations.calls().is_empty());
    }
}

#[test]
fn test_room_service_update_participant_token_revocation() {
    let ctx = revocation_admin_context();

    // "permission update revokes"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);
        tt.add_participant("alice");

        tt.svc
            .update_participant(
                &ctx,
                &livekit::UpdateParticipantRequest {
                    room: "room".into(),
                    identity: "alice".into(),
                    permission: Some(livekit::ParticipantPermission {
                        can_subscribe: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .unwrap();
        let calls = tt.revocations.calls();
        assert_eq!(1, calls.len());
        assert_within_duration(time::now(), calls[0].not_before, 2 * SECOND);
    }

    // "metadata update does not revoke"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, true);
        tt.add_participant("alice");

        tt.svc
            .update_participant(
                &ctx,
                &livekit::UpdateParticipantRequest {
                    room: "room".into(),
                    identity: "alice".into(),
                    metadata: "metadata".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(tt.revocations.calls().is_empty());
    }

    // "disabled"
    {
        let tt = new_revocation_room_service_test(Duration::ZERO, false);
        tt.add_participant("alice");

        tt.svc
            .update_participant(
                &ctx,
                &livekit::UpdateParticipantRequest {
                    room: "room".into(),
                    identity: "alice".into(),
                    permission: Some(livekit::ParticipantPermission {
                        can_subscribe: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(tt.revocations.calls().is_empty());
    }
}

// Ported from LiveKit, pkg/service/tokenrevocation_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the context parameters are dropped. Not here: the
// tests of the Redis store (`TestRedisStoreTokenRevocation`, `TestRedisStoreTokenRevocationTTL`,
// `TestRedisStoreTokenRevocationReportsErrors`; there is no Redis store), and
// `TestAuthChainsTokenRevocation`, whose chains are the server's: its "api" case is in
// musivum-server's `service::server_test`, its "agent endpoint" and "webtransport" cases are
// left out with agents and WebTransport. The middleware is called as the server calls it
// (`serve_http`, then the handler on an `Ok`); the fake key provider is a `SimpleKeyProvider`
// of the test's key. The tokens of `TestAuthMiddlewareTokenRevocationWithoutNotBefore` are
// signed with `jwt::signed_string`, which is `jwt.NewWithClaims(...).SignedString`.

use std::io;
use std::sync::Arc;

use http::{HeaderMap, Request, StatusCode};
use serde::Serialize;

use crate::config::Config;
use crate::go::time::{self, Duration, HOUR, MINUTE, SECOND, Time};
use crate::protocol::auth::jwt::{self, NumericDate, RegisteredClaims};
use crate::protocol::auth::{AccessToken, ClaimGrants, SimpleKeyProvider, VideoGrant};
use crate::protocol::livekit;
use crate::protocol::utils::guid;
use crate::service::{
    ApiKeyAuthMiddleware, Error, LocalStore, TokenRevocationStore,
    gen_room_participant_revocation_identifier, get_grants, set_authorization_token,
};

const REVOCATION_TEST_API_KEY: &str = "APIabcdefg";
const REVOCATION_TEST_SECRET: &str = "somesecretencodedinbase62extendto32bytes";
const REVOCATION_TEST_ROOM: &str = "revocation_room";
const REVOCATION_TEST_TTL: Duration = HOUR;

struct StubTokenRevocationStore {
    check_err: Option<Error>,
}

impl TokenRevocationStore for StubTokenRevocationStore {
    fn revoke_room_participant(
        &self,
        _room: &livekit::RoomName,
        _identity: &livekit::ParticipantIdentity,
        _not_before: Time,
        _ttl: Duration,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn is_room_participant_revoked(
        &self,
        _identity: &livekit::ParticipantIdentity,
        _room: &livekit::RoomName,
    ) -> Result<(bool, Option<Time>), Error> {
        match &self.check_err {
            Some(err) => Err(err.clone()),
            None => Ok((false, None)),
        }
    }
}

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

fn new_revocation_test_token(identity: &str, grant: VideoGrant) -> String {
    AccessToken::new(REVOCATION_TEST_API_KEY, REVOCATION_TEST_SECRET)
        .set_identity(identity)
        .set_video_grant(grant)
        .to_jwt()
        .unwrap()
}

// the status, the grants the handler saw, and the body of the answer
fn serve_with_revocation_store(
    store: Arc<dyn TokenRevocationStore>,
    target: &str,
    token: &str,
) -> (StatusCode, Option<ClaimGrants>, String) {
    let provider = Arc::new(SimpleKeyProvider::new(
        REVOCATION_TEST_API_KEY,
        REVOCATION_TEST_SECRET,
    ));

    let mut r = Request::get(target).body(()).unwrap().into_parts().0;
    set_authorization_token(&mut r, token);
    let mut w = HeaderMap::new();
    match ApiKeyAuthMiddleware::new(provider, Some(store)).serve_http(&mut w, &mut r) {
        // the handler: the grants, and 200
        Ok(()) => (
            StatusCode::OK,
            get_grants(&r.extensions).cloned(),
            String::new(),
        ),
        Err(res) => (res.status, None, res.body),
    }
}

fn video_grant() -> VideoGrant {
    VideoGrant {
        room: REVOCATION_TEST_ROOM.into(),
        room_join: true,
        ..Default::default()
    }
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

// Not here: TestRedisStoreTokenRevocation (see the header).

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

// Not here: TestRedisStoreTokenRevocationTTL and TestRedisStoreTokenRevocationReportsErrors
// (see the header).

#[test]
fn test_auth_middleware_token_revocation() {
    // "not revoked"
    let (code, grants, _) = serve_with_revocation_store(
        LocalStore::new(),
        "/rtc",
        &new_revocation_test_token("alice", video_grant()),
    );
    assert_eq!(StatusCode::OK, code);
    assert_eq!("alice", grants.unwrap().identity);

    // "token issued before revocation is rejected"
    let store = LocalStore::new();
    let token = new_revocation_test_token("alice", video_grant());
    revoke_for_test(
        store.as_ref(),
        REVOCATION_TEST_ROOM,
        "alice",
        time::now().add(2 * MINUTE),
    );
    let (code, grants, _) = serve_with_revocation_store(store, "/rtc", &token);
    assert_eq!(StatusCode::UNAUTHORIZED, code);
    assert!(grants.is_none());

    // "token issued within the leeway of the revocation is accepted"
    let store = LocalStore::new();
    revoke_for_test(store.as_ref(), REVOCATION_TEST_ROOM, "alice", time::now());
    let (code, grants, _) = serve_with_revocation_store(
        store,
        "/rtc",
        &new_revocation_test_token("alice", video_grant()),
    );
    assert_eq!(StatusCode::OK, code);
    assert!(grants.is_some());

    // "other participants are not affected"
    let store = LocalStore::new();
    revoke_for_test(
        store.as_ref(),
        REVOCATION_TEST_ROOM,
        "alice",
        time::now().add(2 * MINUTE),
    );
    let (code, grants, _) = serve_with_revocation_store(
        store,
        "/rtc",
        &new_revocation_test_token("bob", video_grant()),
    );
    assert_eq!(StatusCode::OK, code);
    assert!(grants.is_some());
}

// When the revocation state cannot be read, the token must not be accepted.
#[test]
fn test_auth_middleware_token_revocation_store_failure() {
    let store = Arc::new(StubTokenRevocationStore {
        check_err: Some(io::Error::other("dial tcp 10.0.0.5:6379: connection refused").into()),
    });
    let token = new_revocation_test_token("alice", video_grant());

    let (code, grants, body) = serve_with_revocation_store(store, "/rtc", &token);
    assert_eq!(StatusCode::SERVICE_UNAVAILABLE, code);
    assert!(grants.is_none());

    // the store error is not returned to the client
    assert_eq!("could not check token revocation", body);
}

// The stored cutoff is revoke_token_ts plus the leeway, so tokens whose nbf is before revoke_token_ts are revoked.
#[test]
fn test_auth_middleware_token_revocation_boundary() {
    let token = new_revocation_test_token("alice", video_grant());

    let v = crate::protocol::auth::parse_api_token(&token).unwrap();
    let (claims, _) = v.verify(REVOCATION_TEST_SECRET).unwrap();
    assert!(claims.not_before.is_some());
    let nbf = claims.not_before.unwrap().time();

    // "nbf before revoke_token_ts is rejected"
    let store = LocalStore::new();
    revoke_for_test(
        store.as_ref(),
        REVOCATION_TEST_ROOM,
        "alice",
        nbf.add(MINUTE + SECOND),
    );
    let (code, grants, _) = serve_with_revocation_store(store, "/rtc", &token);
    assert_eq!(StatusCode::UNAUTHORIZED, code);
    assert!(grants.is_none());

    // "nbf at revoke_token_ts is accepted"
    let store = LocalStore::new();
    revoke_for_test(
        store.as_ref(),
        REVOCATION_TEST_ROOM,
        "alice",
        nbf.add(MINUTE),
    );
    let (code, grants, _) = serve_with_revocation_store(store, "/rtc", &token);
    assert_eq!(StatusCode::OK, code);
    assert!(grants.is_some());
}

#[test]
fn test_auth_middleware_token_revocation_without_not_before() {
    let now = time::now();
    let new_token = |issued_at: Option<NumericDate>| {
        #[derive(Serialize)]
        struct Claims {
            #[serde(flatten)]
            registered_claims: RegisteredClaims,
            #[serde(flatten)]
            claim_grants: ClaimGrants,
        }
        let claims = Claims {
            registered_claims: RegisteredClaims {
                issuer: REVOCATION_TEST_API_KEY.into(),
                subject: "alice".into(),
                issued_at,
                expires_at: Some(NumericDate::new(now.add(HOUR))),
                ..Default::default()
            },
            claim_grants: ClaimGrants {
                identity: "alice".into(),
                video: Some(video_grant()),
                ..Default::default()
            },
        };
        jwt::signed_string(&claims, REVOCATION_TEST_SECRET.as_bytes()).unwrap()
    };

    for (name, issued_at, accepted) in [
        (
            "iat before revocation",
            Some(NumericDate::new(now.add(-HOUR))),
            false,
        ),
        (
            "iat after revocation",
            Some(NumericDate::new(now.add(-MINUTE))),
            true,
        ),
        ("without iat", None, false),
    ] {
        let token = new_token(issued_at);
        let store = LocalStore::new();

        // the token itself is valid
        let (code, grants, _) = serve_with_revocation_store(store.clone(), "/rtc", &token);
        assert_eq!(StatusCode::OK, code, "{name}");
        assert!(grants.is_some(), "{name}");

        revoke_for_test(
            store.as_ref(),
            REVOCATION_TEST_ROOM,
            "alice",
            now.add(-30 * MINUTE),
        );

        let (code, grants, _) = serve_with_revocation_store(store, "/rtc", &token);
        if accepted {
            assert_eq!(StatusCode::OK, code, "{name}");
            assert!(grants.is_some(), "{name}");
        } else {
            assert_eq!(StatusCode::UNAUTHORIZED, code, "{name}");
            assert!(grants.is_none(), "{name}");
        }
    }
}

// TestAuthChainsTokenRevocation: see the header.

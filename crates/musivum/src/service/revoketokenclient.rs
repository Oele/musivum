// Ported from LiveKit, pkg/service/revoketokenclient.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; the context parameters are dropped.

use std::sync::Arc;

use super::roommanager::TOKEN_DEFAULT_TTL;
use super::{Error, RevokeTokenClient, TokenRevocationStore};
use crate::go::time::{Duration, Time};
use crate::protocol::livekit;
use crate::protocol::logger;
use crate::warnw;

// matches LiveKit Cloud: 70s on top of the TTL of tokens refreshed by the server
pub(super) const TOKEN_REVOCATION_DEFAULT_TTL: Duration =
    Duration(TOKEN_DEFAULT_TTL.0 + Duration::from_secs(70).0);

// NilRevokeTokenClient is used when token revocation is off
pub struct NilRevokeTokenClient;

impl RevokeTokenClient for NilRevokeTokenClient {
    fn is_revoke_token_enabled(&self, _room: &livekit::RoomName) -> bool {
        false
    }

    fn revoke_token(
        &self,
        _room: &livekit::RoomName,
        _identity: &livekit::ParticipantIdentity,
        _not_before: Time,
    ) -> Result<(), Error> {
        Ok(())
    }
}

pub(super) struct StoreRevokeTokenClient {
    store: Arc<dyn TokenRevocationStore>,
    ttl: Duration,
}

pub fn new_store_revoke_token_client(
    store: Arc<dyn TokenRevocationStore>,
    mut ttl: Duration,
) -> Arc<dyn RevokeTokenClient> {
    if ttl <= Duration::ZERO {
        ttl = TOKEN_REVOCATION_DEFAULT_TTL;
    }
    Arc::new(StoreRevokeTokenClient { store, ttl })
}

impl RevokeTokenClient for StoreRevokeTokenClient {
    fn is_revoke_token_enabled(&self, _room: &livekit::RoomName) -> bool {
        true
    }

    fn revoke_token(
        &self,
        room: &livekit::RoomName,
        identity: &livekit::ParticipantIdentity,
        not_before: Time,
    ) -> Result<(), Error> {
        if let Err(err) = self
            .store
            .revoke_room_participant(room, identity, not_before, self.ttl)
        {
            warnw!(logger::get_logger(), "could not revoke participant tokens", err,
                "room" => room,
                "participant" => identity,
            );
            return Err(err);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tokenrevocation_test.rs"]
mod tokenrevocation_test;

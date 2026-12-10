// Ported from LiveKit, pkg/service/turnpermission.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The budget is made as an `Arc`, which the event
// handler and the permission handlers share. `OnCreated` and `OnDeleted` take the addresses
// as `Option`s, as pion's event handler hands them. A peer is an `IpAddr`, which is always
// an address, so `Allow` has no check of `peer.To16() == nil`; its key is the address with an
// IPv4 address in an IPv6 one written as the IPv4 address, as Go's `net.IP.String` writes it.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::Arc;

use parking_lot::Mutex;

use super::turnquota::src_addr_key;
use crate::webrtc::turn::net::Addr;

// turnPermissionBudget admits at most limit distinct peer IPs for each source
// with a live authenticated allocation. Admission reserves the IP before Pion
// installs its permission, bounding a multi-address request atomically. Peers
// remain charged until the last allocation for the source closes, including
// after a permission expires; this avoids unbounded admission/timer bookkeeping.
// Pion's permission callback lacks the allocation's destination, so sources
// shared across server addresses conservatively share one budget.
pub(crate) struct TurnPermissionBudget {
    limit: usize,

    // what `mu` guards: clients
    pub(crate) mu: Mutex<HashMap<String, TurnClientPermissions>>,
}

#[derive(Default)]
pub(crate) struct TurnClientPermissions {
    allocations: HashMap<String, i64>,
    peers: HashSet<String>,
}

pub(crate) fn new_turn_permission_budget(limit: usize) -> Arc<TurnPermissionBudget> {
    Arc::new(TurnPermissionBudget {
        limit,
        mu: Mutex::new(HashMap::new()),
    })
}

impl TurnPermissionBudget {
    pub(crate) fn on_created(&self, src: Option<Addr>, dst: Option<Addr>) {
        let mut clients = self.mu.lock();
        let key = src_addr_key(src);
        let client = clients.entry(key).or_default();
        *client.allocations.entry(src_addr_key(dst)).or_default() += 1;
    }

    pub(crate) fn on_deleted(&self, src: Option<Addr>, dst: Option<Addr>) {
        let mut clients = self.mu.lock();
        let key = src_addr_key(src);
        if let Some(client) = clients.get_mut(&key) {
            // A replacement allocation can be created before the previous one's
            // deletion callback runs. Keep both lifecycle references in that case.
            let destination = src_addr_key(dst);
            match client.allocations.get_mut(&destination) {
                Some(n) if *n > 1 => *n -= 1,
                _ => {
                    client.allocations.remove(&destination);
                }
            }
            if client.allocations.is_empty() {
                clients.remove(&key);
            }
        }
    }

    pub(crate) fn allow(&self, src: Addr, peer: IpAddr) -> bool {
        let mut clients = self.mu.lock();
        let Some(client) = clients.get_mut(&src_addr_key(Some(src))) else {
            return false;
        };
        let key = peer.to_canonical().to_string();
        if client.peers.contains(&key) {
            return true;
        }
        if client.peers.len() >= self.limit {
            return false;
        }
        client.peers.insert(key);
        true
    }
}

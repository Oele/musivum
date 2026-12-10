// Ported from LiveKit, pkg/utils/iceconfigcache.go at v1.13.11.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0. (The original
// has no copyright line of its own; this is the notice of its repository.)
// Changes: translated from Go to Rust; the cache library of the original
// (jellydator/ttlcache) is replaced by `TtlCache` below, a map with expiry times written new
// for this file, with what the original asks of the library: one time to live for every item,
// set when the item is put and not prolonged by reading it, an item that has expired not
// given, and `DeleteExpired`. An ICE config is kept by value (the message is two numbers), so
// there is no nil config to put or to get.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), with which the cache
// has no worker: expired items are removed by `Put`, and `Stop` does nothing.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::go::time::{self, Duration, Time};
use crate::protocol::livekit;

const ICE_CONFIG_TTL_MIN: Duration = Duration::from_secs(5 * 60);

pub struct IceConfigCache<T> {
    c: Arc<TtlCache<T, livekit::IceConfig>>,
}

impl<T: Eq + Hash + Send + 'static> IceConfigCache<T> {
    pub fn new(ttl: Duration) -> Self {
        let cache = TtlCache::new(ttl.max(ICE_CONFIG_TTL_MIN));
        Self { c: cache }
    }

    // Stop is a no-op. Expired entries are evicted in Put, so the cache has no
    // background worker to stop.
    pub fn stop(&self) {}

    pub fn put(&self, key: T, ice_config: livekit::IceConfig) {
        // All entries share one TTL, so this only pops entries from the head of the
        // expiration queue. Get ignores expired entries on its own.
        self.c.delete_expired();
        self.c.set(key, ice_config);
    }

    pub fn get(&self, key: &T) -> livekit::IceConfig {
        if let Some(it) = self.c.get(key) {
            return it;
        }
        livekit::IceConfig::default()
    }
}

/// What the original takes from jellydator/ttlcache. Written new.
struct TtlCache<K, V> {
    ttl: Duration,
    items: Mutex<HashMap<K, TtlCacheItem<V>>>,
}

struct TtlCacheItem<V> {
    value: V,
    expires_at: Time,
}

impl<K: Eq + Hash + Send + 'static, V: Clone + Send + 'static> TtlCache<K, V> {
    fn new(ttl: Duration) -> Arc<Self> {
        Arc::new(Self {
            ttl,
            items: Mutex::new(HashMap::new()),
        })
    }

    fn set(&self, key: K, value: V) {
        self.set_with_ttl(key, value, self.ttl);
    }

    // ttlcache's `Set` with a time to live of its own; the cache's own use passes its one
    fn set_with_ttl(&self, key: K, value: V, ttl: Duration) {
        let expires_at = time::now().add(ttl);
        self.items
            .lock()
            .insert(key, TtlCacheItem { value, expires_at });
    }

    fn get(&self, key: &K) -> Option<V> {
        let items = self.items.lock();
        let item = items.get(key)?;
        if !item.expires_at.after(time::now()) {
            return None;
        }
        Some(item.value.clone())
    }

    fn delete_expired(&self) {
        let now = time::now();
        self.items
            .lock()
            .retain(|_, item| item.expires_at.after(now));
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.items.lock().len()
    }

    #[cfg(test)]
    fn contains(&self, key: &K) -> bool {
        self.items.lock().contains_key(key)
    }
}

#[cfg(test)]
#[path = "iceconfigcache_test.rs"]
mod iceconfigcache_test;

// Ported from LiveKit, pkg/rtc/types/statsreportergroup.go at v1.14.1.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The group is made as an `Arc`, which its worker, a
// task, holds until it is stopped, as the goroutine holds the group; its ticker is the
// runtime's interval. A nil group, which upstream is valid and never reports, is `None` at
// the holder (an `Option<Arc<StatsReporterGroup>>`), and the checks for nil that open `Add`,
// `Remove` and `Stop` are the holder's. A member is an `Arc<dyn PeriodicReporter>`, kept in
// the map under its address, which is what Go's map of interface values compares; `remove`
// takes the member by reference and finds it by the same address. `done`, a `core.Fuse`, is
// a `CancellationToken`.
// Who holds whom: the group holds its members until they are removed, as the map does; a
// member that keeps a way back to its group holds it weakly (signalanddatastats.rs).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::go::time::{self, Duration};

pub trait PeriodicReporter: Send + Sync {
    fn report(&self);
}

// StatsReporterGroup reports all its members from one goroutine, instead of one goroutine per member.
// A nil group is valid and never reports.
pub struct StatsReporterGroup {
    // what `mu sync.Mutex` guards upstream
    members: Mutex<HashMap<usize, Arc<dyn PeriodicReporter>>>,
    done: CancellationToken,
}

// The key of a member in the map: its address, which Go's map of interface values compares.
fn member_key(r: &dyn PeriodicReporter) -> usize {
    r as *const dyn PeriodicReporter as *const () as usize
}

impl StatsReporterGroup {
    pub fn new(interval: Duration) -> Arc<StatsReporterGroup> {
        let g = Arc::new(StatsReporterGroup {
            members: Mutex::new(HashMap::new()),
            done: CancellationToken::new(),
        });
        time::spawn(g.clone().worker(interval));
        g
    }

    pub fn add(&self, r: Arc<dyn PeriodicReporter>) {
        // `if g == nil`: see the header
        self.members.lock().insert(member_key(r.as_ref()), r);
    }

    // Remove does not wait for a running report, so r can be reported once more after Remove returns.
    pub fn remove(&self, r: &dyn PeriodicReporter) {
        // `if g == nil`: see the header
        self.members.lock().remove(&member_key(r));
    }

    pub fn stop(&self) {
        // `if g == nil`: see the header
        self.done.cancel();
    }

    async fn worker(self: Arc<Self>, interval: Duration) {
        // Go's `time.NewTicker(interval)`: the first tick comes after the interval, and ticks
        // that the receiver is too slow for are dropped.
        let mut ticker = tokio::time::interval_at(
            tokio::time::Instant::now() + interval.to_std(),
            interval.to_std(),
        );
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        // reports run outside the lock so that a slow report does not block Add and Remove
        let mut members: Vec<Arc<dyn PeriodicReporter>> = Vec::new();
        loop {
            tokio::select! {
                _ = self.done.cancelled() => {
                    return;
                }
                _ = ticker.tick() => {
                    members.extend(self.members.lock().values().cloned());

                    for r in &members {
                        r.report();
                    }
                    // drop the references so that removed members can be collected
                    members.clear();
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "statsreportergroup_test.rs"]
mod statsreportergroup_test;

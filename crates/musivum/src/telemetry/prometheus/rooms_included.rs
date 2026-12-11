// Ported from LiveKit, pkg/telemetry/prometheus/rooms_included.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The gauge is musivum's own (see the module's
// description), a static; `prometheus.NewGauge` and `prometheus.Register` mark it as
// registered, which cannot fail here, and only a registered gauge is gathered, so the metric
// is exported only once `InitRoomIncludedStats` has had a pattern, as upstream. The constant
// labels `node_id` and `node_type` are left to whoever serves the metrics, so the first two
// parameters are not read. `atomic.Pointer[regexp.Regexp]` is a lock around an
// `Option<Arc<Regex>>`. The pattern is compiled by the `regex` crate, whose syntax is RE2's,
// as that of Go's `regexp` is, and `MatchString` is `is_match` (unanchored in both). The
// differences: `\d`, `\w`, `\s` and `\b` are Unicode-aware in Rust's regex and ASCII in Go's
// (`(?-u:\d)` and the like give Go's), so a pattern with them can match more room names here;
// Go's quoting `\Q...\E` is refused here, and so is a pattern whose compiled form is over the
// crate's size limit. The error of an invalid pattern is the `regex` crate's, with its text.

use std::sync::{Arc, Once};

use parking_lot::RwLock;
use regex::Regex;

use super::{Gauge, MetricFamily};
use crate::go::atomic;
use crate::protocol::livekit;

// livekit_room_included_total is an additional, opt-in gauge. It counts active rooms whose name
// does NOT match prometheus.room_exclude_regex, so synthetic rooms (load tests, health checks)
static ROOM_EXCLUDE_REGEX: RwLock<Option<Arc<Regex>>> = RwLock::new(None);
pub static PROM_ROOM_INCLUDED_CURRENT: Gauge = Gauge::new();
static ROOM_INCLUDED_INIT_ONCE: Once = Once::new();
// whether `prometheus.Register` has been called for the gauge (see the header)
static PROM_ROOM_INCLUDED_REGISTERED: atomic::Bool = atomic::Bool::new(false);

// The collector of this file under the name upstream registers it with, once it is registered.
pub(super) fn collect(families: &mut Vec<MetricFamily>) {
    if PROM_ROOM_INCLUDED_REGISTERED.load() {
        families.push(MetricFamily::of(
            "livekit_room_included_total",
            "Number of active rooms whose name does not match prometheus.room_exclude_regex",
            &PROM_ROOM_INCLUDED_CURRENT,
        ));
    }
}

// InitRoomIncludedStats registers livekit_room_included_total when pattern is non-empty.
// Call once at startup, before any room is created, so start/end decisions use the same regex.
// An empty pattern is a no-op and the metric is not exported.
pub fn init_room_included_stats(
    _node_id: &str,
    _node_type: livekit::NodeType,
    pattern: &str,
) -> Result<(), regex::Error> {
    if pattern.is_empty() {
        return Ok(());
    }
    let re = Regex::new(pattern)?;

    ROOM_INCLUDED_INIT_ONCE.call_once(|| {
        PROM_ROOM_INCLUDED_REGISTERED.store(true);
    });
    *ROOM_EXCLUDE_REGEX.write() = Some(Arc::new(re));
    Ok(())
}

fn room_included(room_name: &str) -> bool {
    let re = ROOM_EXCLUDE_REGEX.read().clone();
    re.is_some_and(|re| !re.is_match(room_name))
}

// RoomIncludedStarted increments livekit_room_included_total unless the room is excluded.
pub fn room_included_started(room_name: &livekit::RoomName) {
    if room_included(room_name.as_str()) {
        PROM_ROOM_INCLUDED_CURRENT.add(1.0);
    }
}

// RoomIncludedEnded decrements livekit_room_included_total unless the room is excluded.
pub fn room_included_ended(room_name: &livekit::RoomName) {
    if room_included(room_name.as_str()) {
        PROM_ROOM_INCLUDED_CURRENT.sub(1.0);
    }
}

// The tests that look at the gauges of rooms exactly (`livekit_room_total` and the one of this
// file) hold this lock to write, and the tests that start and end rooms (those of the room
// manager and of the node's statistics) hold it to read: upstream's run in a process of their
// own package, where all tests of the crate share these gauges here. New for musivum.
#[cfg(test)]
pub(crate) static ROOM_GAUGE_TESTS: RwLock<()> = RwLock::new(());

#[cfg(test)]
#[path = "rooms_included_test.rs"]
mod rooms_included_test;

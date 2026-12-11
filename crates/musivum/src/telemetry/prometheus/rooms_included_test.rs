// Ported from LiveKit, pkg/telemetry/prometheus/rooms_included_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. There is no `Init` (the collectors are statics). The
// gauges are shared with every test of the crate: `TestRoomIncludedTotal` and
// `TestRoomIncludedDisabledIsSafe`, which set the regex, hold `ROOM_GAUGE_TESTS` to write (see
// rooms_included.rs). `TestRoomIncludedTotal` also asserts that the registered gauge is
// gathered (new).

use super::*;
use crate::go::time::Time;
use crate::telemetry::prometheus::{PROM_ROOM_CURRENT, gather, room_ended, room_started};

fn gauge_value(gauge: &Gauge) -> f64 {
    gauge.get()
}

// `t.Cleanup(func() { roomExcludeRegex.Store(nil) })`
struct ClearRegex;

impl Drop for ClearRegex {
    fn drop(&mut self) {
        *ROOM_EXCLUDE_REGEX.write() = None;
    }
}

#[test]
fn test_init_room_included_stats_invalid_regex() {
    assert!(init_room_included_stats("test", livekit::NodeType::Server, "([").is_err());
}

#[test]
fn test_init_room_included_stats_empty_is_noop() {
    assert!(init_room_included_stats("test", livekit::NodeType::Server, "").is_ok());
}

#[test]
fn test_room_included_total() {
    let _serial = ROOM_GAUGE_TESTS.write();
    // `Init("test", livekit.NodeType_SERVER)`: not here (see the header)
    assert!(
        init_room_included_stats(
            "test",
            livekit::NodeType::Server,
            "^(loadtest|healthcheck)-"
        )
        .is_ok()
    );
    let _clear = ClearRegex;
    assert!(
        gather()
            .iter()
            .any(|family| family.name == "livekit_room_included_total")
    );

    let total_before = gauge_value(&PROM_ROOM_CURRENT);
    let included_before = gauge_value(&PROM_ROOM_INCLUDED_CURRENT);

    for name in ["interview-1", "loadtest-42", "healthcheck-a"] {
        room_started();
        room_included_started(&name.into());
    }
    // existing metric still counts every room
    assert_eq!(total_before + 3.0, gauge_value(&PROM_ROOM_CURRENT));
    assert_eq!(
        included_before + 1.0,
        gauge_value(&PROM_ROOM_INCLUDED_CURRENT)
    );

    room_included_ended(&"loadtest-42".into());
    assert_eq!(
        included_before + 1.0,
        gauge_value(&PROM_ROOM_INCLUDED_CURRENT)
    );

    room_included_ended(&"interview-1".into());
    assert_eq!(included_before, gauge_value(&PROM_ROOM_INCLUDED_CURRENT));

    for _ in 0..3 {
        room_ended(Time::ZERO);
    }
    room_included_ended(&"healthcheck-a".into());
    assert_eq!(total_before, gauge_value(&PROM_ROOM_CURRENT));
    assert_eq!(included_before, gauge_value(&PROM_ROOM_INCLUDED_CURRENT));
}

#[test]
fn test_room_included_disabled_is_safe() {
    let _serial = ROOM_GAUGE_TESTS.write();
    *ROOM_EXCLUDE_REGEX.write() = None;
    // must not panic even if the gauge was never registered
    room_included_started(&"interview-1".into());
    room_included_ended(&"interview-1".into());
}

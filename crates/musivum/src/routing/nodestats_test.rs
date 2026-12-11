// Ported from LiveKit, pkg/routing/nodestats_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's map of cases is a list in the same order as the
// source; a case leaves the fields it does not name at Go's zero values, where this
// configuration's `Default` is the default configuration. `require.NotPanics` is the calls
// themselves: a panic fails the test.

use super::*;

#[test]
fn test_node_stats_degenerate_config() {
    let cases = [
        (
            "no rate intervals",
            NodeStatsConfig {
                stats_update_interval: 2 * time::SECOND,
                stats_rate_measurement_intervals: Vec::new(),
                stats_max_delay: Duration::ZERO,
            },
        ),
        (
            "zero update interval",
            NodeStatsConfig {
                stats_update_interval: Duration::ZERO,
                stats_rate_measurement_intervals: vec![10 * time::SECOND],
                stats_max_delay: Duration::ZERO,
            },
        ),
        (
            "neither",
            NodeStatsConfig {
                stats_update_interval: Duration::ZERO,
                stats_rate_measurement_intervals: Vec::new(),
                stats_max_delay: Duration::ZERO,
            },
        ),
    ];
    for (_name, conf) in cases {
        let n = NodeStats::new(Some(&conf), time::now().unix_secs());
        let _ = n.get_latest_node_stats();
    }
}

// Ported from LiveKit, pkg/rtc/types/statsreportergroup_test.go at v1.14.1.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The test that runs the worker runs on the runtime,
// and its `defer g.Stop()` is a call at the end. `TestNilStatsReporterGroupIsNoop` has no
// counterpart: a nil group is `None`, and there is nothing to call `Add`, `Remove` and
// `Stop` on (see the header of statsreportergroup.rs).

use std::sync::Arc;
use std::time::Duration as StdDuration;

use super::*;
use crate::go::atomic;
use crate::testutils::eventually_async;

#[derive(Default)]
struct CountingReporter {
    reports: atomic::Int32,
}

impl PeriodicReporter for CountingReporter {
    fn report(&self) {
        self.reports.inc();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_stats_reporter_group_reports_members_until_removed() {
    let g = StatsReporterGroup::new(5 * time::MILLISECOND);

    let (a, b) = (
        Arc::new(CountingReporter::default()),
        Arc::new(CountingReporter::default()),
    );
    g.add(a.clone());
    g.add(b.clone());
    eventually_async(
        || a.reports.load() >= 2 && b.reports.load() >= 2,
        StdDuration::from_secs(1),
        StdDuration::from_millis(1),
    )
    .await;

    // a tick that started before Remove can still report a once, so wait for it to finish
    g.remove(a.as_ref());
    let wait_ticks = |n: i32| {
        let at = b.reports.load();
        let b = b.clone();
        eventually_async(
            move || b.reports.load() >= at + n,
            StdDuration::from_secs(1),
            StdDuration::from_millis(1),
        )
    };
    wait_ticks(2).await;
    let removed_at = a.reports.load();
    wait_ticks(2).await;
    assert_eq!(removed_at, a.reports.load());

    g.stop();
}

// `TestNilStatsReporterGroupIsNoop`: no counterpart (see the header).

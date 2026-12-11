// Ported from LiveKit, pkg/sfu/flexfec/loss_aggregator_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; `update` gives an `Option`, so a fraction and `ok`
// are one value.

use super::*;

#[test]
fn test_loss_aggregator_waits_for_enough_packets() {
    let mut a = LossAggregator::default();
    let ok = a.update(1000, 0);
    assert!(ok.is_none(), "the first report only sets the baseline");

    // Frequent reports of 4 packets with 1 lost each read as 25% loss on
    // their own; aggregated, every fourth packet over 20 packets is 25% too,
    // but a single loss in 20 packets is 5%, not 25%.
    let ok = a.update(1004, 1);
    assert!(ok.is_none());
    for seq in (1008u32..1020).step_by(4) {
        let ok = a.update(seq, 1);
        assert!(ok.is_none());
    }
    let fraction = a.update(1020, 1);
    assert_eq!(Some(((1u32 << 8) / 20) as u8), fraction);

    // The next sample starts from scratch.
    let ok = a.update(1030, 3);
    assert!(ok.is_none());
    let fraction = a.update(1040, 5);
    assert_eq!(Some(((4u32 << 8) / 20) as u8), fraction);
}

#[test]
fn test_loss_aggregator_handles_counter_edge_cases() {
    let mut a = LossAggregator::default();
    a.update(0xffff_fff0, 0xff_fffe); // cumulative loss -2 as signed 24-bit

    // Sequence wrap and signed 24-bit cumulative loss wrap.
    let fraction = a.update(0x0000_0004, 0x00_0003);
    assert_eq!(Some(((5u32 << 8) / 20) as u8), fraction);

    // Duplicates decrease the cumulative loss; it never goes below zero.
    let fraction = a.update(0x0000_0018, 0x00_0001);
    assert_eq!(Some(0), fraction);

    // Loss above the expected packets is capped.
    let fraction = a.update(0x0000_002c, 0x00_0040);
    assert_eq!(Some(255), fraction);

    // A large jump or a step back resets the baseline.
    let ok = a.update(0x0001_0000, 0x00_0040);
    assert!(ok.is_none());
    let ok = a.update(0x0000_ff00, 0x00_0040);
    assert!(ok.is_none());
    let fraction = a.update(0x0000_ff14, 0x00_0042);
    assert_eq!(Some(((2u32 << 8) / 20) as u8), fraction);
}

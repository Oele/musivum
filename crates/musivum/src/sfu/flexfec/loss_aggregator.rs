// Ported from LiveKit, pkg/sfu/flexfec/loss_aggregator.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; `Update` gives an `Option` where the original gives a
// fraction and a bool.

// Minimum number of expected packets a loss sample covers (kLimitNumPackets in
// libwebrtc's SendSideBandwidthEstimation).
const MIN_LOSS_SAMPLE_PACKETS: i64 = 20;

// Larger jumps of the extended highest sequence number are treated as a
// stream reset rather than as packets sent.
const MAX_LOSS_SAMPLE_SEQUENCE_JUMP: i64 = 1 << 15;

// LossAggregator turns RTCP reception reports into loss samples for adaptive
// protection, like libwebrtc's SendSideBandwidthEstimation::UpdatePacketsLost.
//
// A receiver can send a report every few packets, for example with each NACK,
// and the fraction lost of such a report is very noisy: one lost packet out of
// four reads as 25%. Fed straight into the max-window loss filter, those
// samples overestimate the loss several times. The aggregator instead derives
// the expected and lost packets from the cumulative counters and produces a
// sample only once it covers at least minLossSamplePackets expected packets.
//
// It is not safe for concurrent use.
#[derive(Clone, Copy, Debug, Default)]
pub struct LossAggregator {
    initialized: bool,
    highest_seq: u32,
    total_lost: u32,
    expected: i64,
    lost: i64,
}

impl LossAggregator {
    // Update accounts a reception report, given its extended highest sequence
    // number and its cumulative number of packets lost. It returns the Q8 loss
    // fraction of the packets expected since the previous sample, and false while
    // too few packets are expected to produce one.
    pub fn update(&mut self, highest_seq: u32, total_lost: u32) -> Option<u8> {
        if !self.initialized {
            self.reset(highest_seq, total_lost);
            return None;
        }

        let expected = highest_seq.wrapping_sub(self.highest_seq) as i32 as i64;
        #[allow(clippy::manual_range_contains)]
        if expected < 0 || expected > MAX_LOSS_SAMPLE_SEQUENCE_JUMP {
            self.reset(highest_seq, total_lost);
            return None;
        }
        // The cumulative number of packets lost is a signed 24-bit value.
        let lost = ((total_lost.wrapping_sub(self.total_lost) << 8) as i32 >> 8) as i64;
        self.highest_seq = highest_seq;
        self.total_lost = total_lost;

        self.expected += expected;
        // Duplicates can make the cumulative loss decrease.
        self.lost = (self.lost + lost).max(0);
        if self.expected < MIN_LOSS_SAMPLE_PACKETS {
            return None;
        }

        let fraction = ((self.lost.min(self.expected) << 8) / self.expected).min(255);
        self.expected = 0;
        self.lost = 0;
        Some(fraction as u8)
    }

    fn reset(&mut self, highest_seq: u32, total_lost: u32) {
        *self = LossAggregator {
            initialized: true,
            highest_seq,
            total_lost,
            ..Default::default()
        };
    }
}

#[cfg(test)]
#[path = "loss_aggregator_test.rs"]
mod loss_aggregator_test;

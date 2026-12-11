// Ported from LiveKit, pkg/sfu/rtpstats/rtpstats_test.go at v1.14.0.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; what the tests read of a statistics object they read
// through its lock; a `t.Cleanup(r.Stop)` is a `stop` at the end of the block that made the
// object; the benchmarks (`BenchmarkRTPStatsReceiver_Update`, `BenchmarkRTPStatsSender_Update`,
// `BenchmarkRTPStatsReceiver_UpdateVideo`, `BenchmarkRTPStatsReceiver_UpdateManyStreams` and
// `BenchmarkRTPStatsSender_UpdateManyStreams`) are left out. In
// `Test_RTPStatsSender_ProcessedReceptionReportsLog` zapcore's map encoder is the `Debug` text
// of the logger: the reports are read back from it in order. The subtests of
// `Test_RTPStatsSender_Seed` are blocks; its goroutine closes `done` by dropping the sender of
// a channel.

use std::cell::Cell;

use bytes::Bytes;

use super::rtpstats_base_lite::C_FIRST_SNAPSHOT_ID;
use super::rtpstats_receiver::{RESTART_MAX_SN_GAP, RESTART_MIN_DURATION};
use super::rtpstats_sender::{C_MAX_PROCESSED_RECEPTION_REPORTS, WrappedReceptionReportsLogger};
use super::*;
use crate::go::time::{self, Duration, Time};
use crate::mediatransportutil::to_ntp_time;
use crate::protocol::livekit;
use crate::protocol::utils::mono;
use crate::testutils::assert_in_delta;
use crate::webrtc::rtcp::reception_report::ReceptionReport;
use crate::webrtc::rtcp::sender_report::SenderReport;
use crate::webrtc::rtp;

fn get_packet(sn: u16, ts: u32, payload_size: usize) -> rtp::Packet {
    rtp::Packet {
        header: rtp::Header {
            sequence_number: sn,
            timestamp: ts,
            ..Default::default()
        },
        payload: Bytes::from(vec![0u8; payload_size]),
        ..Default::default()
    }
}

#[test]
fn test_rtp_stats_receiver_update() {
    let clock_rate = 90000u32;
    let r = RtpStatsReceiver::new(RtpStatsParams::default());
    r.set_clock_rate(clock_rate);

    let mut sequence_number = (rand::random::<f64>() * (1u64 << 16) as f64) as u16;
    let mut timestamp = (rand::random::<f64>() * (1u64 << 32) as f64) as u32;
    let mut packet = get_packet(sequence_number, timestamp, 1000);
    let mut flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    let _ = flow_state;
    assert!(r.lock.lock().rtp_stats_base.rtp_stats_base_lite.initialized);
    assert_eq!(sequence_number, r.lock.lock().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.lock().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.lock().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.lock().timestamp.get_extended_highest() as u32
    );

    // in-order, no loss
    sequence_number = sequence_number.wrapping_add(1);
    timestamp = timestamp.wrapping_add(3000);
    packet = get_packet(sequence_number, timestamp, 1000);
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    let _ = flow_state;
    assert_eq!(sequence_number, r.lock.lock().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.lock().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.lock().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.lock().timestamp.get_extended_highest() as u32
    );

    // out-of-order, would cause a restart which is disallowed
    packet = get_packet(
        sequence_number.wrapping_sub(10),
        timestamp.wrapping_sub(30000),
        1000,
    );
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    assert_eq!(
        RtpFlowUnhandledReason::PreStartTimestamp,
        flow_state.unhandled_reason
    );
    assert_eq!(sequence_number, r.lock.lock().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.lock().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.lock().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.lock().timestamp.get_extended_highest() as u32
    );
    assert_eq!(
        0u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert_eq!(0u64, r.lock.lock().rtp_stats_base.packets_duplicate);

    // duplicate of the above out-of-order packet, but would not be handled as it causes a restart
    packet = get_packet(
        sequence_number.wrapping_sub(10),
        timestamp.wrapping_sub(30000),
        1000,
    );
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    assert_eq!(
        RtpFlowUnhandledReason::PreStartTimestamp,
        flow_state.unhandled_reason
    );
    assert_eq!(sequence_number, r.lock.lock().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.lock().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.lock().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.lock().timestamp.get_extended_highest() as u32
    );
    assert_eq!(
        0u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert_eq!(0u64, r.lock.lock().rtp_stats_base.packets_duplicate);

    // loss
    sequence_number = sequence_number.wrapping_add(10);
    timestamp = timestamp.wrapping_add(30000);
    packet = get_packet(sequence_number, timestamp, 1000);
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    assert_eq!(
        sequence_number.wrapping_sub(9) as u64,
        flow_state.loss_start_inclusive
    );
    assert_eq!(sequence_number as u64, flow_state.loss_end_exclusive);
    assert_eq!(
        9u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_lost
    );

    // out-of-order should decrement number of lost packets
    packet = get_packet(
        sequence_number.wrapping_sub(6),
        timestamp.wrapping_sub(18000),
        1000,
    );
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    let _ = flow_state;
    assert_eq!(sequence_number, r.lock.lock().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.lock().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.lock().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.lock().timestamp.get_extended_highest() as u32
    );
    assert_eq!(
        1u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert_eq!(0u64, r.lock.lock().rtp_stats_base.packets_duplicate);
    assert_eq!(
        8u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_lost
    );

    // test sequence number history
    // with a gap
    sequence_number = sequence_number.wrapping_add(2);
    timestamp = timestamp.wrapping_add(6000);
    packet = get_packet(sequence_number, timestamp, 1000);
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    assert_eq!(
        sequence_number.wrapping_sub(1) as u64,
        flow_state.loss_start_inclusive
    );
    assert_eq!(sequence_number as u64, flow_state.loss_end_exclusive);
    assert_eq!(
        9u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_lost
    );
    assert!(
        !r.lock
            .lock()
            .history
            .is_set((sequence_number as u64).wrapping_sub(1))
    );

    // out-of-order
    sequence_number = sequence_number.wrapping_sub(1);
    timestamp = timestamp.wrapping_sub(3000);
    packet = get_packet(sequence_number, timestamp, 999);
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    let _ = flow_state;
    assert_eq!(
        8u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_lost
    );
    assert_eq!(
        2u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert!(r.lock.lock().history.is_set(sequence_number as u64));

    // padding only
    sequence_number = sequence_number.wrapping_add(2);
    timestamp = timestamp.wrapping_add(3000);
    packet = get_packet(sequence_number, timestamp, 0);
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        25,
    );
    let _ = flow_state;
    assert_eq!(
        8u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_lost
    );
    assert_eq!(
        2u64,
        r.lock
            .lock()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert!(r.lock.lock().history.is_set(sequence_number as u64));
    assert!(
        r.lock
            .lock()
            .history
            .is_set((sequence_number as u64).wrapping_sub(1))
    );
    assert!(
        r.lock
            .lock()
            .history
            .is_set((sequence_number as u64).wrapping_sub(2))
    );

    // old packet, but simulating increasing sequence number after roll over
    packet = get_packet(
        sequence_number.wrapping_add(400),
        timestamp.wrapping_sub(6000),
        300,
    );
    flow_state = r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    assert_eq!(
        RtpFlowUnhandledReason::OldSequenceNumber,
        flow_state.unhandled_reason
    );
    assert_eq!(sequence_number, r.lock.lock().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.lock().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.lock().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.lock().timestamp.get_extended_highest() as u32
    );

    r.stop();
}

#[test]
fn test_rtp_stats_receiver_update_fec() {
    let r = RtpStatsReceiver::new(RtpStatsParams::default());
    r.set_clock_rate(90000);
    let snapshot_id = r.new_snapshot_id();

    let packet = get_packet(100, 3000, 1000);
    r.update(
        time::now().unix_nano(),
        packet.header.sequence_number,
        packet.header.timestamp,
        packet.header.marker,
        packet.header.marshal_size(),
        packet.payload.len(),
        0,
    );
    r.update_fec(3, 900, 1, 2);

    let mut stats = r.to_proto().unwrap();
    assert_eq!(3, stats.fec_packets);
    assert_eq!(900, stats.fec_bytes);
    assert_eq!(1, stats.fec_packets_discarded);
    assert_eq!(2, stats.fec_packets_recovered);

    let mut delta = r.delta_info(snapshot_id).unwrap();
    assert_eq!(3, delta.fec_packets);
    assert_eq!(900, delta.fec_bytes);
    assert_eq!(1, delta.fec_packets_discarded);
    assert_eq!(2, delta.fec_packets_recovered);

    // FEC-only intervals are reported even if no primary packet arrived.
    r.update_fec(2, 500, 1, 1);
    delta = r.delta_info(snapshot_id).unwrap();
    assert_eq!(2, delta.fec_packets);
    assert_eq!(500, delta.fec_bytes);
    assert_eq!(1, delta.fec_packets_discarded);
    assert_eq!(1, delta.fec_packets_recovered);

    r.stop();
    r.update_fec(1, 100, 1, 1);
    stats = r.to_proto().unwrap();
    assert_eq!(5, stats.fec_packets);
    assert_eq!(1400, stats.fec_bytes);
    assert_eq!(2, stats.fec_packets_discarded);
    assert_eq!(3, stats.fec_packets_recovered);
}

#[test]
fn test_rtp_stats_receiver_reception_report_counts_repaired_as_lost() {
    let r = RtpStatsReceiver::new(RtpStatsParams::default());
    r.set_clock_rate(90000);
    let snapshot_id = r.new_snapshot_id();

    let update = |sn: u16| -> RtpFlowState {
        let packet = get_packet(sn, 3000 * sn as u32, 1000);
        r.update(
            time::now().unix_nano(),
            packet.header.sequence_number,
            packet.header.timestamp,
            packet.header.marker,
            packet.header.marshal_size(),
            packet.payload.len(),
            0,
        )
    };

    // 101-104 are lost
    update(100);
    for sn in 105u16..110 {
        assert!(!update(sn).is_loss_filled);
    }
    // 101 and 102 are repaired, 103 is only reordered
    for sn in [101u16, 102] {
        assert!(update(sn).is_loss_filled);
        r.update_repaired();
    }
    assert!(update(103).is_loss_filled);
    // a duplicate does not fill a loss
    assert!(!update(102).is_loss_filled);
    for sn in 110u16..120 {
        update(sn);
    }

    // 20 packets expected, 1 still lost and 2 repaired
    let rr = r.get_rtcp_reception_report(1234, 0, snapshot_id);
    let rr = rr.expect("a reception report");
    assert_eq!(38, rr.fraction_lost); // 3/20 in Q8
    assert_eq!(3, rr.total_lost);

    // a late repair does not take loss away from the next interval
    assert!(update(104).is_loss_filled);
    r.update_repaired();
    for sn in 120u16..130 {
        update(sn);
    }
    let rr = r.get_rtcp_reception_report(1234, 0, snapshot_id);
    let rr = rr.expect("a reception report");
    assert_eq!(0, rr.fraction_lost);
    assert_eq!(3, rr.total_lost);

    // the proxied loss still applies when it is higher
    for sn in 130u16..140 {
        update(sn);
    }
    let rr = r.get_rtcp_reception_report(1234, 64, snapshot_id);
    let rr = rr.expect("a reception report");
    assert_eq!(64, rr.fraction_lost);
}

#[test]
fn test_rtp_stats_receiver_restart() {
    let frame = 33 * time::MILLISECOND.0;
    // one packet per frame, returns the reason of each packet
    let feed = |r: &RtpStatsReceiver,
                at: &mut i64,
                sn: u16,
                ts: u32,
                n: usize|
     -> Vec<RtpFlowUnhandledReason> {
        let mut reasons = Vec::with_capacity(n);
        for i in 0..n {
            let fs = r.update(
                *at,
                sn.wrapping_add(i as u16),
                ts.wrapping_add((i as u32).wrapping_mul(3000)),
                true,
                12,
                1000,
                0,
            );
            reasons.push(fs.unhandled_reason);
            *at += frame;
        }
        reasons
    };
    // `t.Cleanup(r.Stop)` of the original is a `stop` at the end of each block
    let new_receiver = || -> (RtpStatsReceiver, i64) {
        let r = RtpStatsReceiver::new(RtpStatsParams::default());
        r.set_clock_rate(90000);
        let at = time::now().unix_nano();
        (r, at)
    };
    let count_restarts = |reasons: &[RtpFlowUnhandledReason]| -> usize {
        let mut n = 0;
        for reason in reasons {
            if *reason == RtpFlowUnhandledReason::Restart {
                n += 1;
            }
        }
        n
    };

    {
        let name = "late packets from before the start do not restart";
        let (r, mut at) = new_receiver();
        feed(&r, &mut at, 7784, 1554058566, 1);
        for sn in 7779u16..7784 {
            let fs = r.update(at, sn, 1554058566, false, 12, 1000, 0);
            assert_eq!(
                RtpFlowUnhandledReason::PreStartSequenceNumber,
                fs.unhandled_reason,
                "{name}"
            );
        }
        assert_eq!(
            0,
            count_restarts(&feed(&r, &mut at, 7785, 1554058566 + 3000, 60)),
            "{name}"
        );
        assert_eq!(0, r.lock.lock().restart_run.count, "{name}");
        r.stop();
    }

    {
        let name = "timestamp jump with continuous sequence numbers restarts once";
        let (r, mut at) = new_receiver();
        feed(&r, &mut at, 3411, 3099713139, 29);
        let reasons = feed(&r, &mut at, 3440, 1127077245, 90);
        assert_eq!(1, count_restarts(&reasons), "{name}");
        // declared only after the run lasted restartMinDuration
        let declared_at = reasons
            .iter()
            .position(|reason| *reason == RtpFlowUnhandledReason::Restart)
            .map_or(-1, |i| i as i64);
        assert!(declared_at * frame >= RESTART_MIN_DURATION, "{name}");
        assert!((declared_at - 1) * frame < RESTART_MIN_DURATION, "{name}");
        assert!(r.lock.lock().restart_run.is_declared, "{name}");
        assert_eq!(90, r.lock.lock().restart_run.count, "{name}");
        r.stop();
    }

    {
        let name = "timestamp steps back after the start and moves forward from there";
        let (r, mut at) = new_receiver();
        feed(&r, &mut at, 100, 500_000_000, 300);
        // sequence numbers continue, timestamp is behind the highest but ahead of the start
        let fs = r.update(at, 400, 500_000_000 + 30_000, true, 12, 1000, 0);
        assert_eq!(
            RtpFlowUnhandledReason::OldSequenceNumber,
            fs.unhandled_reason,
            "{name}"
        );
        assert_eq!(
            1,
            count_restarts(&feed(&r, &mut at, 401, 500_000_000 + 33_000, 90)),
            "{name}"
        );
        r.stop();
    }

    {
        let name = "loss inside the run still restarts";
        let (r, mut at) = new_receiver();
        feed(&r, &mut at, 3411, 3099713139, 29);
        let mut restarts = 0;
        let (mut sn, mut ts) = (3440u16, 1127077245u32);
        while sn < 3540 {
            restarts += count_restarts(&feed(&r, &mut at, sn, ts, 2));
            (sn, ts) = (sn.wrapping_add(3), ts.wrapping_add(9000));
        }
        assert_eq!(1, restarts, "{name}");
        r.stop();
    }

    {
        let name = "accepted packet ends the run";
        let (r, mut at) = new_receiver();
        feed(&r, &mut at, 3411, 3099713139, 29);
        assert_eq!(
            0,
            count_restarts(&feed(&r, &mut at, 3440, 1127077245, 20)),
            "{name}"
        );
        assert_eq!(20, r.lock.lock().restart_run.count, "{name}");
        // the stream returns to its timeline before the run lasted long enough
        assert_eq!(
            0,
            count_restarts(&feed(&r, &mut at, 3460, 3099713139 + 49 * 3000, 60)),
            "{name}"
        );
        assert_eq!(0, r.lock.lock().restart_run.count, "{name}");
        r.stop();
    }

    {
        let name = "reordered and duplicate packets inside the run still restart";
        let (r, mut at) = new_receiver();
        feed(&r, &mut at, 3411, 3099713139, 29);
        let mut restarts = 0;
        let (mut sn, mut ts) = (3440u16, 1127077245u32);
        while sn < 3540 {
            restarts += count_restarts(&feed(&r, &mut at, sn, ts, 10));
            // a duplicate of the last packet and a packet from 3 back
            restarts += count_restarts(&feed(&r, &mut at, sn + 9, ts + 9 * 3000, 1));
            restarts += count_restarts(&feed(&r, &mut at, sn + 6, ts + 6 * 3000, 1));
            (sn, ts) = (sn.wrapping_add(10), ts.wrapping_add(30000));
        }
        assert_eq!(1, restarts, "{name}");
        r.stop();
    }

    {
        let name = "padding burst inside the run still restarts";
        let (r, mut at) = new_receiver();
        feed(&r, &mut at, 3411, 3099713139, 29);
        let mut restarts = 0;
        let (mut sn, mut ts) = (3440u16, 1127077245u32);
        for _ in 0..10 {
            restarts += count_restarts(&feed(&r, &mut at, sn, ts, 10));
            (sn, ts) = (sn.wrapping_add(10), ts.wrapping_add(30000));
            // padding burst longer than restartMaxSNGap at the timestamp of the last packet
            for _ in 0..2 * RESTART_MAX_SN_GAP {
                let fs = r.update(at, sn, ts.wrapping_sub(3000), false, 12, 0, 200);
                assert_ne!(
                    RtpFlowUnhandledReason::Restart,
                    fs.unhandled_reason,
                    "{name}"
                );
                sn = sn.wrapping_add(1);
            }
        }
        assert_eq!(1, restarts, "{name}");
        r.stop();
    }

    {
        let name = "skipped sequence numbers do not end the run";
        let (r, mut at) = new_receiver();
        feed(&r, &mut at, 3411, 3099713139, 29);
        let mut restarts = 0;
        let (mut sn, mut ts) = (3440u16, 1127077245u32);
        for _ in 0..10 {
            // skipped sequence number is reported at the highest timestamp with no payload
            r.update(at, sn, r.highest_timestamp(), false, 0, 0, 0);
            sn = sn.wrapping_add(1);
            restarts += count_restarts(&feed(&r, &mut at, sn, ts, 10));
            (sn, ts) = (sn.wrapping_add(10), ts.wrapping_add(30000));
        }
        assert_eq!(1, restarts, "{name}");
        r.stop();
    }
}

#[test]
fn test_rtp_stats_sender_get_interval_stats() {
    // packetsNotFoundMetadata should match lost packets
    {
        let r = RtpStatsSender::new(RtpStatsParams::default(), 1024);
        let stats = r.lock.lock().get_interval_stats(0, 10000, 10000);
        assert_eq!(
            8977, stats.packets_not_found_metadata,
            "packetsNotFoundMetadata should match lost packets"
        );
    }
}

#[test]
fn test_rtp_stats_sender_receiver_report_cycles() {
    let new_sender = |start_sn: u64, num_packets: usize| -> (RtpStatsSender, u64) {
        let r = RtpStatsSender::new(RtpStatsParams::default(), 128);
        r.set_clock_rate(90000);
        let mut at = time::now().unix_nano();
        for i in 0..num_packets {
            r.update(
                at,
                start_sn + i as u64,
                (1000 + i * 3000) as u64,
                true,
                12,
                1000,
                0,
                false,
            );
            at += time::MILLISECOND.0;
        }
        (r, start_sn + num_packets as u64 - 1)
    };

    {
        let name = "cycle count one below the actual";
        // started at 1169, no roll over yet, remote reports cycles as 0xFFFF
        let (r, highest) = new_sender(1169, 2000);
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: 0xFFFF_0000 | (highest - 10) as u32,
            ..Default::default()
        });
        {
            let l = r.lock.lock();
            assert_eq!(
                highest - 10,
                l.ext_highest_sn_from_rr + (l.ext_start_sn & 0xFFFF_FFFF_FFFF_0000),
                "{name}"
            );
        }

        // alignment holds for the next report
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: 0xFFFF_0000 | highest as u32,
            ..Default::default()
        });
        assert_eq!(highest, r.lock.lock().ext_highest_sn_from_rr, "{name}");
        r.stop();
    }

    {
        let name = "missed roll over";
        let (r, highest) = new_sender(1169, 70000);
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: (highest & 0xFFFF) as u32,
            ..Default::default()
        });
        assert_eq!(highest, r.lock.lock().ext_highest_sn_from_rr, "{name}");
        r.stop();
    }

    {
        let name = "report ahead of the highest sent is dropped";
        let (r, highest) = new_sender(1169, 2000);
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: (highest - 10) as u32,
            ..Default::default()
        });
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: (highest + 3) as u32,
            ..Default::default()
        });
        assert_eq!(highest - 10, r.lock.lock().ext_highest_sn_from_rr, "{name}");
        r.stop();
    }

    {
        let name = "report ahead of the highest sent is dropped after a roll over";
        let (r, highest) = new_sender(1169, 70000);
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: (highest + 3) as u32 & 0xFFFF,
            jitter: 50,
            ..Default::default()
        });
        assert_eq!(0, r.lock.lock().ext_highest_sn_from_rr, "{name}");
        assert_eq!(0.0, r.lock.lock().jitter_from_rr, "{name}");
        r.stop();
    }

    {
        let name = "repeated stale report does not replace a newer report";
        let (r, _) = new_sender(1169, 2000);
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: 3000,
            jitter: 10,
            total_lost: 5,
            ..Default::default()
        });
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: 2900,
            jitter: 99,
            total_lost: 1,
            ..Default::default()
        });
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: 2900,
            jitter: 99,
            total_lost: 1,
            ..Default::default()
        });
        assert_eq!(3000, r.lock.lock().ext_highest_sn_from_rr, "{name}");
        assert_eq!(10.0, r.lock.lock().jitter_from_rr, "{name}");
        assert_eq!(5, r.lock.lock().packets_lost_from_rr, "{name}");
        r.stop();
    }

    {
        let name = "report from before the start does not block later reports";
        // start is above the first cycle, the first report is for a packet before the start
        let (r, highest) = new_sender(65540, 101);
        let start_cycles = 65536u64;
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: 0xFFFF_FFFE,
            ..Default::default()
        });
        assert_eq!(0, r.lock.lock().ext_highest_sn_from_rr, "{name}");

        // remote extended sequence number wraps
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: (highest - 10) as u32 & 0xFFFF,
            ..Default::default()
        });
        assert_eq!(
            highest - 10,
            r.lock.lock().ext_highest_sn_from_rr + start_cycles,
            "{name}"
        );
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: highest as u32 & 0xFFFF,
            ..Default::default()
        });
        assert_eq!(
            highest,
            r.lock.lock().ext_highest_sn_from_rr + start_cycles,
            "{name}"
        );
        r.stop();
    }

    {
        let name = "report that never changes does not move with the highest sent";
        let (r, highest) = new_sender(1169, 2000);
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: (highest - 10) as u32,
            ..Default::default()
        });
        let at = time::now().unix_nano();
        for i in 1..=70000u64 {
            r.update(at, highest + i, 1000 + i * 3000, true, 12, 1000, 0, false);
        }
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: (highest - 10) as u32,
            ..Default::default()
        });
        assert_eq!(highest - 10, r.lock.lock().ext_highest_sn_from_rr, "{name}");
        r.stop();
    }
}

#[test]
fn test_rtp_stats_sender_publisher_clock_rate() {
    const CLOCK_RATE: u32 = 48000;
    // feeds publisher reports that are 3 seconds apart and advance at reportRate
    let run = |report_rate: i64, pass_through: bool| -> Vec<Option<SenderReport>> {
        let r = RtpStatsSender::new(RtpStatsParams::default(), 128);
        r.set_clock_rate(CLOCK_RATE);
        r.update(time::now().unix_nano(), 100, 1000, true, 12, 100, 0, false);

        let now = mono::unix_nano();
        let mut reports = Vec::new();
        for i in (0..=3i64).rev() {
            // each report is used as soon as it is received
            reports.push(r.get_rtcp_sender_report(
                1234,
                Some(&livekit::RtcpSenderReportState {
                    ntp_timestamp: to_ntp_time(Time::unix(0, now - i * 3 * time::SECOND.0)).0,
                    rtp_timestamp_ext: 500_000 + ((3 - i) * 3 * report_rate) as u64,
                    at: mono::unix_nano(),
                    at_adjusted: mono::unix_nano(),
                    ..Default::default()
                }),
                0,
                pass_through,
            ));
        }
        r.stop();
        reports
    };

    for pass_through in [true, false] {
        let name = format!("passThrough {pass_through}");
        // rate is not known on the first report, the report is sent
        let muted = run(8000, pass_through);
        assert!(muted[0].is_some(), "{name}");
        assert!(muted[1].is_none(), "{name}");
        assert!(muted[2].is_none(), "{name}");
        assert!(muted[3].is_none(), "{name}");

        for report in run(CLOCK_RATE as i64, pass_through) {
            assert!(report.is_some(), "{name}");
        }
        // publisher time stamp does not advance at all
        let stopped = run(0, pass_through);
        assert!(stopped[0].is_some(), "{name}");
        assert!(stopped[1].is_none(), "{name}");
        assert!(stopped[3].is_none(), "{name}");
        // off by less than the factor
        for report in run(CLOCK_RATE as i64 * 3 / 4, pass_through) {
            assert!(report.is_some(), "{name}");
        }
        // a high rate is not skipped, the pair of reports across an unmute reads high
        for report in run(CLOCK_RATE as i64 * 3, pass_through) {
            assert!(report.is_some(), "{name}");
        }
    }

    // feeds one publisher report, ntpOffset is relative to a fixed base
    let base = mono::unix_nano();
    let new_sender = || -> RtpStatsSender {
        let r = RtpStatsSender::new(RtpStatsParams::default(), 128);
        r.set_clock_rate(CLOCK_RATE);
        r.update(time::now().unix_nano(), 100, 1000, true, 12, 100, 0, false);
        r
    };
    let feed = |r: &RtpStatsSender,
                ntp_offset: Duration,
                rtp_ext: u64,
                ts_offset: u64|
     -> Option<SenderReport> {
        r.get_rtcp_sender_report(
            1234,
            Some(&livekit::RtcpSenderReportState {
                ntp_timestamp: to_ntp_time(Time::unix(0, base + ntp_offset.0)).0,
                rtp_timestamp_ext: rtp_ext,
                at: mono::unix_nano(),
                at_adjusted: mono::unix_nano(),
                ..Default::default()
            }),
            ts_offset,
            false,
        )
    };
    let clock_rate = CLOCK_RATE as u64;

    {
        let name = "reports close together do not give a rate";
        let r = new_sender();
        assert!(feed(&r, Duration(0), 500_000, 0).is_some(), "{name}");
        // 10 ms later with a mapping error of one video frame, rate would be far above the factor
        assert!(
            feed(
                &r,
                Duration(10 * time::MILLISECOND.0),
                500_000 + 480 + 3000,
                0
            )
            .is_some(),
            "{name}"
        );
        assert!(!r.lock.lock().is_publisher_clock_rate_known, "{name}");
        // measured against the first report once far enough from it
        assert!(
            feed(
                &r,
                Duration(3 * time::SECOND.0),
                500_000 + 3 * clock_rate,
                0
            )
            .is_some(),
            "{name}"
        );
        assert!(r.lock.lock().is_publisher_clock_rate_known, "{name}");
        r.stop();
    }

    {
        let name = "older report starts a new measurement";
        let r = new_sender();
        assert!(
            feed(&r, Duration(10 * time::SECOND.0), 500_000, 0).is_some(),
            "{name}"
        );
        assert!(
            feed(&r, Duration(13 * time::SECOND.0), 500_000 + 3 * 8000, 0).is_none(),
            "{name}"
        );
        // rate is not known on the older report, the report is sent
        assert!(feed(&r, Duration(0), 2_000_000, 0).is_some(), "{name}");
        assert!(!r.lock.lock().is_publisher_clock_rate_known, "{name}");
        assert!(
            feed(
                &r,
                Duration(3 * time::SECOND.0),
                2_000_000 + 3 * clock_rate,
                0
            )
            .is_some(),
            "{name}"
        );
        r.stop();
    }

    {
        let name = "reports from sources with different timestamp bases";
        let r = new_sender();
        // both sources map to the same output timeline through their offsets
        assert!(feed(&r, Duration(0), 500_000, 400_000).is_some(), "{name}");
        assert!(
            feed(
                &r,
                Duration(3 * time::SECOND.0),
                3_000_000_000,
                3_000_000_000 - 100_000 - 3 * clock_rate
            )
            .is_some(),
            "{name}"
        );
        assert!(r.lock.lock().is_publisher_clock_rate_known, "{name}");
        assert_in_delta(CLOCK_RATE as f64, r.lock.lock().publisher_clock_rate, 1.0);
        r.stop();
    }
}

#[test]
fn test_rtp_stats_sender_receiver_report_total_lost() {
    let r = RtpStatsSender::new(RtpStatsParams::default(), 1024);
    r.set_clock_rate(90000);
    let snapshot_id = r.new_sender_snapshot_id();

    let esn = Cell::new(1000u64);
    let at = Cell::new(time::now().unix_nano());
    let send = |num_packets: i64| {
        for _ in 0..num_packets {
            esn.set(esn.get() + 1);
            r.update(
                at.get(),
                esn.get(),
                esn.get() * 3000,
                true,
                12,
                1000,
                0,
                false,
            );
            at.set(at.get() + time::MILLISECOND.nanoseconds());
        }
    };
    let report = |total_lost: u32| -> RtpDeltaInfo {
        r.update_from_receiver_report(&ReceptionReport {
            last_sequence_number: esn.get() as u32,
            total_lost,
            ..Default::default()
        });
        let (_, receiver_view) = r.delta_info_sender(snapshot_id);
        receiver_view.unwrap()
    };

    send(100);
    assert_eq!(3, report(3).packets_lost);

    send(100);
    assert_eq!(7, report(10).packets_lost);

    // a remote that received duplicates reports the cumulative loss as -1, that is not a loss
    send(100);
    assert_eq!(0, report(0xFF_FFFF).packets_lost);
    assert_eq!(0, r.lock.lock().packets_lost_from_rr);

    send(100);
    assert_eq!(4, report(4).packets_lost);

    // t.Cleanup(r.Stop)
    r.stop();
}

#[test]
fn test_rtp_stats_sender_processed_reception_reports_log() {
    for num_reports in [3usize, C_MAX_PROCESSED_RECEPTION_REPORTS + 6] {
        let r = RtpStatsSender::new(RtpStatsParams::default(), 1024);
        r.set_clock_rate(90000);
        let snapshot_id = r.new_sender_snapshot_id();

        let at = time::now().unix_nano();
        for i in 1..=num_reports {
            r.update(
                at,
                (1000 + i) as u64,
                (i * 3000) as u64,
                true,
                12,
                1000,
                0,
                false,
            );
            r.update_from_receiver_report(&ReceptionReport {
                last_sequence_number: (1000 + i) as u32,
                total_lost: i as u32,
                ..Default::default()
            });
        }

        // reports are logged oldest first
        let logged = {
            let inner = r.lock.lock();
            let view =
                &inner.sender_snapshots[(snapshot_id - C_FIRST_SNAPSHOT_ID) as usize].receiver_view;
            format!(
                "{:?}",
                WrappedReceptionReportsLogger {
                    sender_snapshot_receiver_view: view,
                }
            )
        };
        // the entries in the order they are logged: the key and the report's total_lost
        let parts: Vec<&str> = logged.split("ReceptionReport {").collect();
        let fields: Vec<(usize, usize)> = parts
            .windows(2)
            .map(|w| {
                let key = w[0].trim_end_matches(": ");
                let key = key.rsplit(['{', ' ']).next().unwrap();
                let total_lost = w[1].split("total_lost: ").nth(1).unwrap();
                let total_lost = total_lost
                    .split(|c: char| !c.is_ascii_digit())
                    .next()
                    .unwrap();
                (key.parse().unwrap(), total_lost.parse().unwrap())
            })
            .collect();
        let num_logged = num_reports.min(C_MAX_PROCESSED_RECEPTION_REPORTS);
        assert_eq!(num_logged, fields.len(), "{num_reports}");
        for (i, &(key, total_lost)) in fields.iter().enumerate() {
            assert_eq!(i, key, "{num_reports}");
            assert_eq!(
                num_reports - num_logged + i + 1,
                total_lost,
                "{num_reports}"
            );
        }
        r.stop();
    }
}

#[test]
fn test_rtp_stats_sender_seed() {
    let new_sender = |start_sn: u64| -> RtpStatsSender {
        let r = RtpStatsSender::new(RtpStatsParams::default(), 128);
        r.set_clock_rate(90000);
        let mut at = time::now().unix_nano();
        for i in 0..10u64 {
            r.update(at, start_sn + i, 1000 + i * 3000, true, 12, 1000, 0, false);
            at += time::MILLISECOND.0;
        }
        r
    };

    // copies state
    {
        let from = new_sender(100);
        from.update_fec(2, 300, 0, 0);
        let r = RtpStatsSender::new(RtpStatsParams::default(), 128);
        r.seed(&from);
        {
            let f = from.lock.lock();
            let s = r.lock.lock();
            assert_eq!(f.ext_start_sn, s.ext_start_sn);
            assert_eq!(f.ext_highest_sn, s.ext_highest_sn);
            assert_eq!(
                f.rtp_stats_base.rtp_stats_base_lite.bytes,
                s.rtp_stats_base.rtp_stats_base_lite.bytes
            );
            assert_eq!(2, s.rtp_stats_base.fec_packets);
            assert_eq!(f.sn_infos, s.sn_infos);
            assert!(
                !std::ptr::eq(&f.sn_infos[0], &s.sn_infos[0]),
                "do not share the packet cache"
            );
        }

        // an initialized sender is not seeded again
        let other = new_sender(5000);
        r.seed(&other);
        assert_eq!(from.lock.lock().ext_start_sn, r.lock.lock().ext_start_sn);
    }

    // mutual seeding does not deadlock
    {
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let a = std::sync::Arc::new(new_sender(100));
        let b = std::sync::Arc::new(new_sender(200));
        std::thread::spawn(move || {
            let _done = done_tx; // defer close(done)
            std::thread::scope(|s| {
                s.spawn(|| {
                    for _ in 0..100_000 {
                        b.seed(&a);
                    }
                });
                for _ in 0..100_000 {
                    a.seed(&b);
                }
            });
        });
        if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
            done_rx.recv_timeout(std::time::Duration::from_secs(10))
        {
            panic!("senders seeding from each other deadlocked");
        }
    }
}

#[test]
fn test_sender_metadata_uses_unsigned_sequence_slots() {
    let r = RtpStatsSender::new(RtpStatsParams::default(), 256);
    let esn = (1u64 << 63) + 3;
    // require.NotPanics: a panic fails the test
    let mut s = r.lock.lock();
    s.set_sn_info(esn, esn, 100, 12, 88, true, false);
    assert_eq!(3, s.get_sn_info_out_of_order_slot(esn, esn));
    assert!(!s.is_sn_info_lost(esn, esn));
    assert_eq!(1u64, s.get_interval_stats(esn, esn + 1, esn).packets);
    s.clear_sn_infos(esn, esn + 1);
    assert!(s.is_sn_info_lost(esn, esn));
}

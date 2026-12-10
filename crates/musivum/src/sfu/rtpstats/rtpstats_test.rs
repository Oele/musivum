// Ported from LiveKit, pkg/sfu/rtpstats/rtpstats_test.go at v1.13.11.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; what the tests read of a statistics object they read
// through its lock; `BenchmarkRTPStatsReceiver_Update` is left out. In
// `Test_RTPStatsSender_ProcessedReceptionReportsLog` zapcore's map encoder is the `Debug` text
// of the logger: the reports are read back from it in order. The tests upstream has before
// these two (from livekit/livekit#5220, not taken) are not here. Has upstream's fixes after
// v1.13.11: e55b16039 (livekit/livekit#5238), 042900449 (livekit/livekit#5335).

use std::cell::Cell;

use bytes::Bytes;

use super::rtpstats_base_lite::C_FIRST_SNAPSHOT_ID;
use super::rtpstats_receiver::RESTART_THRESHOLD;
use super::rtpstats_sender::{C_MAX_PROCESSED_RECEPTION_REPORTS, WrappedReceptionReportsLogger};
use super::*;
use crate::go::time;
use crate::webrtc::rtcp::reception_report::ReceptionReport;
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
    assert!(r.lock.read().rtp_stats_base.rtp_stats_base_lite.initialized);
    assert_eq!(sequence_number, r.lock.read().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.read().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.read().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.read().timestamp.get_extended_highest() as u32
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
    assert_eq!(sequence_number, r.lock.read().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.read().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.read().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.read().timestamp.get_extended_highest() as u32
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
    assert_eq!(sequence_number, r.lock.read().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.read().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.read().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.read().timestamp.get_extended_highest() as u32
    );
    assert_eq!(
        0u64,
        r.lock
            .read()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert_eq!(0u64, r.lock.read().rtp_stats_base.packets_duplicate);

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
    assert_eq!(sequence_number, r.lock.read().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.read().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.read().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.read().timestamp.get_extended_highest() as u32
    );
    assert_eq!(
        0u64,
        r.lock
            .read()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert_eq!(0u64, r.lock.read().rtp_stats_base.packets_duplicate);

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
            .read()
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
    assert_eq!(sequence_number, r.lock.read().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.read().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.read().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.read().timestamp.get_extended_highest() as u32
    );
    assert_eq!(
        1u64,
        r.lock
            .read()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert_eq!(0u64, r.lock.read().rtp_stats_base.packets_duplicate);
    assert_eq!(
        8u64,
        r.lock
            .read()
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
            .read()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_lost
    );
    assert!(
        !r.lock
            .read()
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
            .read()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_lost
    );
    assert_eq!(
        2u64,
        r.lock
            .read()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert!(r.lock.read().history.is_set(sequence_number as u64));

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
            .read()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_lost
    );
    assert_eq!(
        2u64,
        r.lock
            .read()
            .rtp_stats_base
            .rtp_stats_base_lite
            .packets_out_of_order
    );
    assert!(r.lock.read().history.is_set(sequence_number as u64));
    assert!(
        r.lock
            .read()
            .history
            .is_set((sequence_number as u64).wrapping_sub(1))
    );
    assert!(
        r.lock
            .read()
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
    assert_eq!(sequence_number, r.lock.read().sequence_number.get_highest());
    assert_eq!(
        sequence_number,
        r.lock.read().sequence_number.get_extended_highest() as u16
    );
    assert_eq!(timestamp, r.lock.read().timestamp.get_highest());
    assert_eq!(
        timestamp,
        r.lock.read().timestamp.get_extended_highest() as u32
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
fn test_rtp_stats_receiver_restart() {
    let clock_rate = 90000u32;
    let r = RtpStatsReceiver::new(RtpStatsParams::default());
    r.set_clock_rate(clock_rate);

    // should not restart till there are at least threshold packets
    assert!(!r.lock.write().maybe_restart(10, 20, 1000));
    assert!(!r.lock.write().maybe_restart(11, 20, 1000));
    assert!(!r.lock.write().maybe_restart(13, 20, 1000));
    assert!(!r.lock.write().maybe_restart(14, 20, 1000));
    // although adding 5th packet should have enough packets for a check,
    // still should not restart as there is a sequence number gap between 11 and 13
    assert!(!r.lock.write().maybe_restart(15, 20, 1000));
    assert!(!r.lock.write().maybe_restart(16, 19, 1000));
    // has enough packets, but still cannot restart because timestamps are not increasing
    assert!(!r.lock.write().maybe_restart(17, 21, 1000));
    assert!(!r.lock.write().maybe_restart(18, 21, 1000));
    assert!(!r.lock.write().maybe_restart(19, 21, 1000));
    // can restart as there are enough packets with proper sequencing
    assert!(r.lock.write().maybe_restart(20, 21, 1000));
    assert_eq!(RESTART_THRESHOLD, r.lock.read().restart_packets_n);

    r.lock.write().reset_restart();
    assert_eq!(0, r.lock.read().restart_packets_n);

    r.stop();
}

#[test]
fn test_rtp_stats_sender_get_interval_stats() {
    // packetsNotFoundMetadata should match lost packets
    {
        let r = RtpStatsSender::new(RtpStatsParams::default(), 1024);
        let stats = r.lock.read().get_interval_stats(0, 10000, 10000);
        assert_eq!(
            8977, stats.packets_not_found_metadata,
            "packetsNotFoundMetadata should match lost packets"
        );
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
    assert_eq!(0, r.lock.read().packets_lost_from_rr);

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
            let inner = r.lock.read();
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

// Upstream's `Test_RTPStatsSender_Seed`, which comes before this test, is from
// livekit/livekit#5220, not taken (see the header).
#[test]
fn test_sender_metadata_uses_unsigned_sequence_slots() {
    let r = RtpStatsSender::new(RtpStatsParams::default(), 256);
    let esn = (1u64 << 63) + 3;
    // require.NotPanics: a panic fails the test
    let mut s = r.lock.write();
    s.set_sn_info(esn, esn, 100, 12, 88, true, false);
    assert_eq!(3, s.get_sn_info_out_of_order_slot(esn, esn));
    assert!(!s.is_sn_info_lost(esn, esn));
    assert_eq!(1u64, s.get_interval_stats(esn, esn + 1, esn).packets);
    s.clear_sn_infos(esn, esn + 1);
    assert!(s.is_sn_info_lost(esn, esn));
}

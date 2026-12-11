// Ported from LiveKit, pkg/sfu/flexfec/encoder_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The media packets and the test decoder are those of
// decoder_test.rs (see there: the payloads come from a generator of the port's own). The
// fields of the encoder that the original reads and writes are behind its lock here. The
// subtests are loops that carry their names in the assertion messages. In
// `TestEncoderRecoveryWithReusedMemory` the payload and the header handed to the encoder are
// copies of the test's own, which it clears after the call as the original clears the
// packet's; the bytes of the header's extensions are `Bytes`, which cannot be written to, and
// are not cleared. `TestEncoderAccumulationReusesStorage` keeps its loop without the
// assertion on allocations per run (`testing.AllocsPerRun`). The callback of
// `TestEncoderMeasuredOverhead` reaches the encoder through a `Weak` of it. `BenchmarkEncoder`
// is left out.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use bytes::Bytes;

use super::super::decoder_test::{
    TEST_FEC_PT, TEST_FEC_SSRC, TEST_MEDIA_PT, TEST_MEDIA_SSRC, make_media_packets,
    new_test_decoder, require_packet_equal,
};
use super::*;
use crate::protocol::logger;

fn make_encoder_frame(base: u16, count: usize) -> Vec<rtp::Packet> {
    let mut packets = make_media_packets(base, count);
    for packet in packets.iter_mut() {
        packet.timestamp = (base as u32).wrapping_mul(3000);
    }
    packets
}

#[test]
fn test_encoder_defaults_to_no_protection() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    let mut p = rtp::Header {
        version: 2,
        ssrc: TEST_MEDIA_SSRC,
        payload_type: TEST_MEDIA_PT,
        marker: true,
        ..Default::default()
    };
    for _ in 0..100 {
        p.sequence_number = p.sequence_number.wrapping_add(1);
        assert!(e.encode(&p, &[1, 2, 3], false).is_empty());
    }
    let inner = e.inner.lock();
    assert_eq!(0, inner.count);
    assert!(
        inner.media.is_none(),
        "negotiation alone must not allocate packet storage"
    );
}

#[test]
fn test_encoder_frame_protection_counts() {
    // Expected counts from upstream's 38/63/89 Q8 presets, including minimum-one
    // protection and rounding cases where a nominal percentage alone differs.
    for (packets, low, medium, high) in [
        (1, 1, 1, 1),
        (2, 1, 1, 1),
        (3, 1, 1, 1),
        (5, 1, 1, 2),
        (6, 1, 1, 2),
        (8, 1, 2, 3),
        (20, 3, 5, 7),
        (48, 7, 12, 17),
    ] {
        for (percent, want) in [
            (0u32, 0usize),
            (15, low),
            (25, medium),
            (35, high),
            (100, packets),
            (101, packets),
        ] {
            let name = format!("packets_{packets}/percent_{percent}");
            let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
            e.set_protection_percent(percent);
            for (i, p) in make_encoder_frame(100, packets).iter().enumerate() {
                let repairs = e.encode(&p.header, &p.payload, false);
                if i == packets - 1 {
                    assert_eq!(want, repairs.len(), "{name}");
                    for repair in &repairs {
                        assert_eq!(p.timestamp, repair.timestamp, "{name}");
                    }
                } else {
                    assert!(
                        repairs.is_empty(),
                        "{name}: do not close the group before the frame ends"
                    );
                }
            }
            assert_eq!(0, e.inner.lock().count, "{name}");
        }
    }
}

#[test]
fn test_encoder_sparse_frames() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    e.set_protection_percent(15);
    // No wall-clock wait is necessary: complete frames must not depend on the
    // previous frame's group age or on the arrival of a later frame.
    for i in 0..3u16 {
        e.inner.lock().started_at -= 10 * MAX_ENCODER_GROUP_AGE.0;
        let p = make_encoder_frame(100 + i, 1).remove(0);
        let repairs = e.encode(&p.header, &p.payload, false);
        assert_eq!(
            1,
            repairs.len(),
            "even the first isolated frame needs immediate protection"
        );
        let mut decoder = new_test_decoder(TEST_FEC_SSRC, TEST_MEDIA_SSRC, logger::get_logger());
        let recovered = decoder.decode_fec(&repairs[0]);
        assert_eq!(1, recovered.len());
        require_packet_equal(&p, &recovered[0]);
    }
}

#[test]
fn test_encoder_state() {
    let mut e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    e.set_protection_percent(20);
    e.seed_state(EncoderState {
        ssrc: TEST_FEC_SSRC,
        next_sequence_number: 65535,
    });
    for sn in [65535u16, 0] {
        let p = make_encoder_frame(100, 1).remove(0);
        let repair = e.encode(&p.header, &p.payload, false);
        assert_eq!(1, repair.len());
        assert_eq!(sn, repair[0].sequence_number);
        e.close();
        let state = e.get_state();
        assert_eq!(sn.wrapping_add(1), state.next_sequence_number);
        e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
        e.seed_state(state);
        e.set_protection_percent(20);
    }
    let state = e.get_state();
    e.seed_state(EncoderState {
        ssrc: TEST_FEC_SSRC + 1,
        next_sequence_number: state.next_sequence_number.wrapping_add(100),
    });
    assert_eq!(state, e.get_state(), "do not seed a different repair SSRC");
}

#[test]
#[allow(clippy::needless_range_loop)] // the loop of the original
fn test_encoder_recovery_with_reused_memory() {
    for base in [100u16, 65533] {
        let mut media = make_encoder_frame(base, 5);
        media.extend(make_encoder_frame(base.wrapping_add(5), 5));
        let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
        e.set_protection_percent(20);
        e.inner.lock().sequence_number = 65535;
        let mut decoder = new_test_decoder(TEST_FEC_SSRC, TEST_MEDIA_SSRC, logger::get_logger());
        let mut repair = Vec::new();
        for i in 0..media.len() {
            media[i].csrc = vec![123, 456];
            assert_eq!(
                Ok(()),
                media[i].set_extension(3, Bytes::from(vec![i as u8, 2, 3]))
            );
            assert_eq!(
                Ok(()),
                media[i].set_extension(5, Bytes::from(vec![7, i as u8]))
            );
            let mut header = media[i].header.clone();
            let mut payload = media[i].payload.to_vec();
            repair.extend(e.encode(&header, &payload, false));
            payload.fill(0);
            header.csrc.fill(0);
            drop(header); // packet.Header = rtp.Header{}
            if i != 2 && i != 7 {
                decoder.decode_fec(&media[i]);
            }
        }
        assert_eq!(2, repair.len());
        assert_eq!(65535u16, repair[0].sequence_number);
        assert_eq!(0, repair[1].sequence_number);
        for (i, packet) in repair.iter().enumerate() {
            let recovered = decoder.decode_fec(packet);
            assert_eq!(1, recovered.len());
            require_packet_equal(&media[i * 5 + 2], &recovered[0]);
        }
    }
}

#[test]
fn test_encoder_group_boundaries() {
    for name in [
        "gap",
        "duplicate",
        "out of order",
        "codec",
        "ssrc",
        "timestamp",
        "stale",
        "oversized",
        "padding",
        "empty",
    ] {
        let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
        e.set_protection_percent(20);
        let mut media = make_encoder_frame(100, 5);
        for packet in media.iter().take(3) {
            assert!(
                e.encode(&packet.header, &packet.payload, false).is_empty(),
                "{name}"
            );
        }
        let p = &mut media[3];
        match name {
            "gap" => p.sequence_number = p.sequence_number.wrapping_add(1),
            "duplicate" => p.sequence_number = p.sequence_number.wrapping_sub(1),
            "out of order" => p.sequence_number = p.sequence_number.wrapping_sub(2),
            "codec" => p.payload_type += 1,
            "ssrc" => p.ssrc += 1,
            "timestamp" => p.timestamp += 1,
            "stale" => e.inner.lock().started_at -= MAX_ENCODER_GROUP_AGE.0,
            "oversized" => p.payload = Bytes::from(vec![0u8; MAX_ENCODER_MEDIA_PACKET_SIZE]),
            "padding" => p.padding = true,
            "empty" => p.payload = Bytes::new(),
            _ => unreachable!(),
        }
        assert!(e.encode(&p.header, &p.payload, false).is_empty(), "{name}");
        assert!(
            e.inner.lock().count <= 1,
            "{name}: discard the previous partial block"
        );
        let fresh = make_encoder_frame(200, 1).remove(0);
        let repairs = e.encode(&fresh.header, &fresh.payload, false);
        assert_eq!(1, repairs.len(), "{name}");
        let mut decoder = new_test_decoder(TEST_FEC_SSRC, TEST_MEDIA_SSRC, logger::get_logger());
        let recovered = decoder.decode_fec(&repairs[0]);
        assert_eq!(
            1,
            recovered.len(),
            "{name}: a missing marker must not mix consecutive frames"
        );
        require_packet_equal(&fresh, &recovered[0]);
    }
}

#[test]
fn test_encoder_large_frame() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    e.set_protection_percent(35);
    let media = make_encoder_frame(65510, 2 * MAX_MEDIA_PACKETS_PER_GROUP + 3);
    let mut decoder = new_test_decoder(TEST_FEC_SSRC, TEST_MEDIA_SSRC, logger::get_logger());
    let mut repair = Vec::new();
    for (i, packet) in media.iter().enumerate() {
        let out = e.encode(&packet.header, &packet.payload, false);
        match i {
            47 | 95 => assert_eq!(17, out.len()),
            98 => assert_eq!(1, out.len(), "protect the tail of the large frame"),
            _ => assert!(out.is_empty()),
        }
        assert!(e.inner.lock().count < MAX_MEDIA_PACKETS_PER_GROUP);
        repair.extend(out);
        if i != 47 && i != 95 && i != 98 {
            decoder.decode_fec(packet);
        }
    }
    let mut recovered = Vec::new();
    for packet in &repair {
        recovered.extend(decoder.decode_fec(packet));
    }
    assert_eq!(3, recovered.len());
    for (i, lost) in [47, 95, 98].into_iter().enumerate() {
        require_packet_equal(&media[lost], &recovered[i]);
    }
}

#[test]
fn test_encoder_size_limit_and_close() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    e.set_protection_percent(1); // one repair covering all three packet masks
    let mut p = rtp::Header {
        version: 2,
        ssrc: TEST_MEDIA_SSRC,
        payload_type: TEST_MEDIA_PT,
        ..Default::default()
    };
    let payload = vec![0u8; MAX_ENCODER_MEDIA_PACKET_SIZE - 12];
    for i in 0..MAX_MEDIA_PACKETS_PER_GROUP {
        p.sequence_number = p.sequence_number.wrapping_add(1);
        let mut out = e.encode(&p, &payload, false);
        if i == MAX_MEDIA_PACKETS_PER_GROUP - 1 {
            assert_eq!(1, out.len());
            out[0].extension = true;
            out[0].extension_profile = 0x1000; // RFC 8285 two-byte extensions
            assert_eq!(
                Ok(()),
                out[0].set_extension(20, Bytes::from_static(&[1, 2, 3]))
            );
            assert_eq!(
                Ok(()),
                out[0].set_extension(22, Bytes::from_static(&[1, 2]))
            );
            assert!(out[0].marshal_size() <= MAX_MEDIA_PACKET_SIZE);
        }
    }
    e.close();
    p.marker = true;
    for _ in 0..10 {
        p.sequence_number = p.sequence_number.wrapping_add(1);
        assert!(e.encode(&p, &payload, false).is_empty());
    }
    assert!(e.inner.lock().media.is_none());
}

#[test]
fn test_encoder_accumulation_reuses_storage() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    e.set_protection_percent(20);
    let mut p = rtp::Header {
        version: 2,
        ssrc: TEST_MEDIA_SSRC,
        ..Default::default()
    };
    assert_eq!(Ok(()), p.set_extension(3, Bytes::from_static(&[1, 2, 3])));
    let payload = vec![0u8; 1200];
    assert!(e.encode(&p, &payload, false).is_empty());
    {
        let inner = e.inner.lock();
        let media = inner
            .media
            .as_ref()
            .expect("storage once a packet is encoded");
        assert!(media.storage[0].is_some());
        assert!(
            media.storage[1].is_none(),
            "small frames do not allocate large-frame payload storage"
        );
    }
    // testing.AllocsPerRun of the original, which then requires no allocations: left out,
    // counting allocations needs `unsafe`. Its function, once.
    e.inner.lock().count = 0;
    for _ in 0..MAX_MEDIA_PACKETS_PER_GROUP - 1 {
        p.sequence_number = p.sequence_number.wrapping_add(1);
        e.encode(&p, &payload, false);
    }
}

#[test]
fn test_encoder_protection_percent_changes() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    e.set_protection_percent(20);
    let mut p = make_encoder_frame(100, 1).remove(0);
    let first = e.encode(&p.header, &p.payload, false);
    assert_eq!(1, first.len());
    p.marker = false;
    for _ in 0..3 {
        p.sequence_number = p.sequence_number.wrapping_add(1);
        assert!(e.encode(&p.header, &p.payload, false).is_empty());
    }
    e.set_protection_percent(40);
    p.sequence_number = p.sequence_number.wrapping_add(1);
    p.marker = true;
    let mut repairs = e.encode(&p.header, &p.payload, false);
    assert_eq!(
        2,
        repairs.len(),
        "like libwebrtc, keep the partial frame and protect it at the new rate"
    );
    assert_eq!(
        first[0].sequence_number.wrapping_add(1),
        repairs[0].sequence_number
    );
    repairs = repairs[1..].to_vec();
    e.set_protection_percent(0);
    assert!(e.encode(&p.header, &p.payload, false).is_empty());
    assert_eq!(0, e.overhead_percent());
    e.set_protection_percent(40);
    p.marker = false;
    for _ in 0..4 {
        p.sequence_number = p.sequence_number.wrapping_add(1);
        assert!(e.encode(&p.header, &p.payload, false).is_empty());
    }
    e.set_protection_percent(40);
    p.sequence_number = p.sequence_number.wrapping_add(1);
    p.marker = true;
    let last = e.encode(&p.header, &p.payload, false);
    assert_eq!(2, last.len(), "unchanged settings retain the partial frame");
    assert_eq!(
        repairs[0].sequence_number.wrapping_add(1),
        last[0].sequence_number
    );
}

#[test]
fn test_encoder_measured_overhead() {
    let callbacks = Arc::new(AtomicUsize::new(0));
    let e = Arc::new_cyclic(|weak: &Weak<Encoder>| {
        let weak = weak.clone();
        let callbacks = callbacks.clone();
        Encoder::new(
            TEST_FEC_PT,
            TEST_FEC_SSRC,
            Some(Box::new(move |_, _| {
                // callbacks must be outside the encoder lock
                weak.upgrade().expect("the encoder").get_state();
                callbacks.fetch_add(1, Ordering::Relaxed);
            })),
        )
    });
    e.set_protection_percent(15);
    assert_eq!(15, e.overhead_percent());
    let mut p = rtp::Header {
        version: 2,
        ssrc: TEST_MEDIA_SSRC,
        marker: true,
        ..Default::default()
    };
    let payload = vec![0u8; 100];
    let mut repairs = e.encode(&p, &payload, false);
    assert_eq!(1, repairs.len());
    e.record_sent(1, repairs[0].payload.len(), repairs[0].marshal_size());
    assert_eq!(
        118,
        e.overhead_percent(),
        "132 repair bytes / 112 media bytes, rounded up"
    );
    p.marker = false;
    for i in 0..20 {
        p.sequence_number = p.sequence_number.wrapping_add(1);
        p.marker = i == 19;
        repairs = e.encode(&p, &payload, false);
    }
    assert_eq!(3, repairs.len());
    e.inner.lock().overhead_updated_at -= OVERHEAD_UPDATE_INTERVAL.0;
    e.record_sent(
        3,
        3 * repairs[0].payload.len(),
        3 * repairs[0].marshal_size(),
    );
    assert_eq!(
        19,
        e.overhead_percent(),
        "adapt when frames become larger, including the longer FEC masks"
    );
    assert_eq!(2, callbacks.load(Ordering::Relaxed));
    e.set_protection_percent(25);
    assert_eq!(
        25,
        e.overhead_percent(),
        "clear stale measurements on a preset change"
    );
}

#[test]
fn test_encoder_measurement_layer() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    e.set_protection_percent(15);
    assert_eq!(
        OverheadEstimate {
            configured_percent: 15,
            layer_percent: 15,
            layer: INVALID_LAYER
        },
        e.overhead()
    );
    e.set_measurement_layer(0);
    let mut p = rtp::Header {
        version: 2,
        ssrc: TEST_MEDIA_SSRC,
        marker: true,
        ..Default::default()
    };
    let repairs = e.encode(&p, &[0u8; 100], false);
    assert_eq!(1, repairs.len());
    e.record_sent(1, repairs[0].payload.len(), repairs[0].marshal_size());
    let overhead = e.overhead();
    assert_eq!(
        OverheadEstimate {
            configured_percent: 15,
            layer_percent: 118,
            layer: 0
        },
        overhead
    );
    assert_eq!(118, overhead.percent_for_layer(0));
    assert_eq!(
        15,
        overhead.percent_for_layer(1),
        "other layers use the configured rate"
    );

    e.set_measurement_layer(0);
    assert_eq!(
        118,
        e.overhead_percent(),
        "the same layer keeps its measurement"
    );
    e.set_measurement_layer(1);
    assert_eq!(
        OverheadEstimate {
            configured_percent: 15,
            layer_percent: 15,
            layer: 1
        },
        e.overhead(),
        "a new layer restarts the measurement"
    );
    p.sequence_number = p.sequence_number.wrapping_add(1);
    let repairs = e.encode(&p, &[0u8; 100], false);
    assert_eq!(1, repairs.len());
    e.record_sent(1, repairs[0].payload.len(), repairs[0].marshal_size());
    assert_eq!(
        118,
        e.overhead_percent(),
        "the first repair on the new layer refreshes immediately"
    );
}

#[test]
fn test_encoder_concurrent_protection_changes_and_close() {
    let e = Encoder::new(TEST_FEC_PT, TEST_FEC_SSRC, None);
    e.set_protection_percent(20);
    std::thread::scope(|s| {
        s.spawn(|| {
            for i in 0..1000u32 {
                e.set_protection_percent(i % 101);
                e.overhead_percent();
            }
        });
        s.spawn(|| {
            let mut p = rtp::Header {
                version: 2,
                ssrc: TEST_MEDIA_SSRC,
                marker: true,
                ..Default::default()
            };
            for _ in 0..1000 {
                p.sequence_number = p.sequence_number.wrapping_add(1);
                let repair = e.encode(&p, &[1, 2, 3], false);
                for packet in &repair {
                    e.record_sent(1, packet.payload.len(), packet.marshal_size());
                }
            }
        });
        s.spawn(|| e.close());
    });
}

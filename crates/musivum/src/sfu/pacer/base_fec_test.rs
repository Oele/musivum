// Ported from LiveKit, pkg/sfu/pacer/base_fec_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. `fecTestBWE` is `RecBwe` of base_test.rs, which hands
// out the sequence numbers from 1 as the original's does. A write stream is given the header
// to read (`&rtp::Header`), so `fecTestWriter` cannot change the pacer's header as an
// interceptor of pion does during `WriteRTP`: what it writes of transport-cc goes on its own
// copy of the packet, and the header the pacer sends in
// `TestPacerFECZeroesInterceptorTransportWideSequence` carries transport-cc already, as the
// interceptor would have left it, for the pacer to zero before it encodes. The extension 7
// that the original's writer sets on media, which models an interceptor changing a header
// after the pacer has patched it, is left out for the same reason (here nothing can change
// the header then). The decoder is the package's own with the lookup of the sent media; the
// callback of the encoder counts in atomics. The subtests are a loop that carries the name
// in the assertion messages.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use parking_lot::Mutex;

use super::base_test::RecBwe;
use super::*;
use crate::protocol::logger;
use crate::sfu::flexfec;
use crate::webrtc::TrackLocalWriter;

#[derive(Default)]
struct FecTestWriter {
    // interceptorTWCC models Pion's TWCC header extension interceptor, which
    // writes transport-cc (ID 5) on every packet during WriteRTP.
    interceptor_twcc: bool,
    fail_media: bool,
    fail_repair: bool,
    no_writer: bool,
    no_repair_writer: bool,
    // twccSequence and packets
    state: Mutex<(u16, Vec<rtp::Packet>)>,
}

impl FecTestWriter {
    fn packets(&self) -> Vec<rtp::Packet> {
        self.state.lock().1.clone()
    }
}

impl TrackLocalWriter for FecTestWriter {
    fn write_rtp(&self, h: &rtp::Header, payload: &[u8]) -> Result<usize, webrtc::Error> {
        if self.no_writer || (self.no_repair_writer && h.ssrc == 456) {
            // Pion returns (0, nil) until its interceptor writer is installed.
            return Ok(0);
        }
        if (self.fail_media && h.ssrc == 123) || (self.fail_repair && h.ssrc == 456) {
            return Err(webrtc::Error::ClosedPipe);
        }
        let mut state = self.state.lock();
        let mut p = rtp::Packet {
            header: h.clone(),
            payload: Bytes::copy_from_slice(payload),
            ..Default::default()
        };
        if self.interceptor_twcc {
            state.0 = state.0.wrapping_add(1);
            let _ = p
                .header
                .set_extension(5, Bytes::copy_from_slice(&state.0.to_be_bytes()));
        }
        // Model an interceptor changing a header after the pacer has patched it: see the
        // header.
        let size = p.marshal_size();
        state.1.push(p);
        Ok(size)
    }
}

fn decode_from_sent(media: HashMap<u16, Vec<u8>>, repair: &rtp::Packet) -> Vec<rtp::Packet> {
    let mut decoder = flexfec::Decoder::new(456, 123, logger::get_logger());
    decoder.decode_fec(
        repair,
        Some(&|sn, dst: &mut [u8]| {
            let Some(raw) = media.get(&sn) else {
                return Err("missing".into());
            };
            let n = raw.len().min(dst.len());
            dst[..n].copy_from_slice(&raw[..n]);
            Ok(n)
        }),
    )
}

#[test]
fn test_pacer_fec_final_headers_and_accounting() {
    let bw = RecBwe::new(1);
    let b = Base::new(logger::get_logger(), Some(bw.clone()));
    let w = Arc::new(FecTestWriter::default());
    let sent = Arc::new(AtomicUsize::new(0));
    let payload_bytes = Arc::new(AtomicUsize::new(0));
    let encoder = Arc::new(flexfec::Encoder::new(
        115,
        456,
        Some(Box::new({
            let (sent, payload_bytes) = (sent.clone(), payload_bytes.clone());
            move |n, bytes| {
                sent.fetch_add(n, Ordering::Relaxed);
                payload_bytes.fetch_add(bytes, Ordering::Relaxed);
            }
        })),
    ));
    encoder.set_protection_percent(20);
    let mut total = 0;
    for i in 0..5u16 {
        let mut h = rtp::Header {
            version: 2,
            ssrc: 123,
            payload_type: 96,
            sequence_number: i,
            timestamp: 3000,
            marker: i == 4,
            ..Default::default()
        };
        let _ = h.set_extension(3, Bytes::from_static(&[0, 0, 0]));
        let _ = h.set_extension(5, Bytes::from_static(&[0, 0]));
        let _ = h.set_extension(7, Bytes::from_static(&[0, 0]));
        let mut p = Packet::new(w.clone());
        p.header_size = h.marshal_size();
        p.header = h;
        p.payload = Bytes::from(vec![i as u8, 4, 5]);
        p.fec = Some(encoder.clone());
        p.abs_send_time_ext_id = 3;
        p.transport_wide_ext_id = 5;
        let n = b.send_packet(p).expect("the send");
        total += n;
    }
    let packets = w.packets();
    let sizes: Vec<usize> = bw.told().iter().map(|t| t.size).collect();
    assert_eq!(6, packets.len());
    assert_eq!(6, sizes.len());
    assert_eq!(1, sent.load(Ordering::Relaxed));
    assert_eq!(
        packets[5].payload.len(),
        payload_bytes.load(Ordering::Relaxed)
    );
    let mut wire_bytes = 0;
    let mut media = HashMap::new();
    for (i, p) in packets.iter().enumerate() {
        wire_bytes += p.marshal_size();
        assert_eq!(
            p.marshal_size(),
            sizes[i],
            "BWE must account for every media and repair byte"
        );
        let twcc = p.get_extension(5).expect("transport-cc");
        assert_eq!(i as u16 + 1, u16::from_be_bytes([twcc[0], twcc[1]]));
        if i < 5 && i != 2 {
            media.insert(
                p.sequence_number,
                zero_mutable_extensions(p).marshal().unwrap(),
            );
        }
    }
    assert_eq!(
        wire_bytes, total,
        "repair bytes must consume the pacer budget"
    );
    let recovered = decode_from_sent(media, &packets[5]);
    assert_eq!(1, recovered.len());
    let expected = zero_mutable_extensions(&packets[2]).marshal().unwrap();
    let actual = recovered[0].marshal().unwrap();
    assert_eq!(
        expected, actual,
        "FEC must cover post-interceptor headers with zeroed AST/TWCC"
    );
}

#[test]
fn test_pacer_fec_zeroes_interceptor_transport_wide_sequence() {
    let b = Base::new(logger::get_logger(), None);
    let w = Arc::new(FecTestWriter {
        interceptor_twcc: true,
        ..Default::default()
    });
    let encoder = Arc::new(flexfec::Encoder::new(115, 456, None));
    encoder.set_protection_percent(20);
    for i in 0..5u16 {
        let mut h = rtp::Header {
            version: 2,
            ssrc: 123,
            payload_type: 96,
            sequence_number: i,
            timestamp: 3000,
            marker: i == 4,
            ..Default::default()
        };
        // the pacer does not write transport-cc, the interceptor does: what it would have
        // written on the header, see the header of this file
        let _ = h.set_extension(5, Bytes::copy_from_slice(&(0xab00 + i).to_be_bytes()));
        let mut p = Packet::new(w.clone());
        p.header_size = h.marshal_size();
        p.header = h;
        p.payload = Bytes::from(vec![i as u8, 4, 5]);
        p.fec = Some(encoder.clone());
        p.fec_transport_wide_ext_id = 5;
        b.send_packet(p).expect("the send");
    }
    let packets = w.packets();
    assert_eq!(6, packets.len());
    let mut media = HashMap::new();
    for (i, p) in packets.iter().enumerate() {
        let twcc = p.get_extension(5).expect("transport-cc");
        assert_eq!(i as u16 + 1, u16::from_be_bytes([twcc[0], twcc[1]]));
        if i < 5 && i != 2 {
            media.insert(
                p.sequence_number,
                zero_mutable_extensions(p).marshal().unwrap(),
            );
        }
    }
    let recovered = decode_from_sent(media, &packets[5]);
    assert_eq!(1, recovered.len());
    let expected = zero_mutable_extensions(&packets[2]).marshal().unwrap();
    let actual = recovered[0].marshal().unwrap();
    assert_eq!(
        expected, actual,
        "FEC must protect interceptor-written transport-cc as zeros"
    );
}

// zeroMutableExtensions returns a copy of a sent packet with abs-send-time
// (ID 3) and the transport-wide sequence number (ID 5) zeroed, as a libwebrtc
// FlexFEC receiver does before recovery.
fn zero_mutable_extensions(p: &rtp::Packet) -> rtp::Packet {
    let mut p = p.clone();
    for id in [3u8, 5] {
        zero_header_extension(&mut p.header, id);
    }
    p
}

#[test]
fn test_pacer_fec_skips_rtx_probes_and_failed_writes() {
    for mode in [
        "rtx",
        "probe",
        "media failure",
        "repair failure",
        "writer not ready",
        "repair writer not ready",
    ] {
        let b = Base::new(logger::get_logger(), None);
        let w = Arc::new(FecTestWriter {
            fail_media: mode == "media failure",
            fail_repair: mode == "repair failure",
            no_writer: mode == "writer not ready",
            no_repair_writer: mode == "repair writer not ready",
            ..Default::default()
        });
        let sent = Arc::new(AtomicUsize::new(0));
        let e = Arc::new(flexfec::Encoder::new(
            115,
            456,
            Some(Box::new({
                let sent = sent.clone();
                move |n, _| {
                    sent.fetch_add(n, Ordering::Relaxed);
                }
            })),
        ));
        e.set_protection_percent(20);
        for i in 0..10u16 {
            let mut p = Packet::new(w.clone());
            p.header = rtp::Header {
                version: 2,
                ssrc: 123,
                sequence_number: i,
                marker: true,
                ..Default::default()
            };
            p.header_size = 12;
            p.payload = Bytes::from_static(&[1]);
            p.fec = Some(e.clone());
            p.is_rtx = mode == "rtx";
            p.is_probe = mode == "probe";
            let result = b.send_packet(p);
            if w.fail_media {
                assert!(
                    matches!(result, Err(Error::Write(webrtc::Error::ClosedPipe))),
                    "{mode}"
                );
            } else {
                let n = result.expect(mode);
                if w.no_writer {
                    assert_eq!(0, n, "{mode}");
                } else {
                    assert!(n > 0, "{mode}");
                }
            }
        }
        assert_eq!(0, sent.load(Ordering::Relaxed), "{mode}");
        for p in w.packets() {
            assert_eq!(123, p.ssrc, "{mode}");
        }
    }
}

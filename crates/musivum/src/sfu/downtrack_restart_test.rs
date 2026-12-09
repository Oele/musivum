// Ported from LiveKit, pkg/sfu/downtrack_restart_test.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The file is a module of downtrack.rs, compiled for
// tests only, and takes the harness of `downtrack_downstream_integration_test.rs` (see its
// header for how it binds a down track without pion's virtual network). The stages, which
// the original runs as sub-tests, are a loop whose assertions name the stage; the
// `t.Cleanup` of the receiver is a guard that closes it, the pacer is stopped at the end of
// each stage. `t.Errorf` on a repair that is wrong is an assertion, which stops the stage.
// Has upstream's fixes after v1.13.11: 1d0bae0f7 (livekit/livekit#5213), which added the file.

use std::sync::{Arc, Weak};

use bytes::Bytes;

use super::downtrack_downstream_integration_test::{
    CapturedRtx, CapturingPacer, MediaEngineConfig, feed_receiver_report, new_bound_down_track,
    new_buffer_factory, new_null_bwe, vp8_codec_params,
};
use super::export_test::NACK_IGNORE_WINDOW_FOR_TEST;
use crate::go::time;
use crate::protocol::livekit;
use crate::protocol::logger;
use crate::sfu::buffer;
use crate::sfu::bwe;
use crate::sfu::pacer;
use crate::sfu::{
    DownTrackStreamAllocatorListener, FakeDownTrackStreamAllocatorListener, ReceiverBase,
    ReceiverBaseParams, ReceiverCodecState,
};
use crate::webrtc;
use crate::webrtc::rtp;

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_retransmit_across_receiver_restart() {
    test_down_track_repair_across_receiver_restart(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_down_track_probe_across_receiver_restart() {
    test_down_track_repair_across_receiver_restart(true).await;
}

// t.Cleanup(func() { receiver.Close("test", true) })
struct CloseOnDrop(Arc<ReceiverBase>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close("test", true);
    }
}

async fn test_down_track_repair_across_receiver_restart(probe: bool) {
    for stage in ["none", "before lookup", "before read", "after read"] {
        let factory = new_buffer_factory();
        let cp = Arc::new(CapturingPacer::new(pacer::PassThrough::new(
            logger::get_logger(),
            new_null_bwe(),
        )));
        let dh = new_bound_down_track(
            factory,
            vp8_codec_params(),
            cp.clone(),
            MediaEngineConfig {
                video: true,
                header_extensions: probe,
            },
            None,
            |_| {},
        )
        .await;
        assert_ne!(0, dh.dt.ssrc_rtx(), "{stage}");
        let listener = Arc::new(FakeDownTrackStreamAllocatorListener::default());
        if probe {
            listener.is_bwe_enabled_returns(true);
            listener.bwe_type_returns(bwe::BweType::Remote);
            let weak_listener: Weak<dyn DownTrackStreamAllocatorListener> =
                Arc::downgrade(&listener) as _;
            dh.dt.set_stream_allocator_listener(Some(weak_listener));
            dh.dt.set_rtp_header_extensions_for_test();
            let (abs, twcc) = dh.dt.ext_ids_for_test();
            assert_ne!(0, abs | twcc, "{stage}");
        }
        dh.dt.force_forward_layer_for_test(buffer::VideoLayer {
            spatial: 0,
            temporal: 0,
        });

        let receiver = ReceiverBase::new(
            ReceiverBaseParams {
                track_id: "source".into(),
                stream_id: "stream".to_string(),
                kind: webrtc::RtpCodecType::Video,
                codec: vp8_codec_params(),
                logger: logger::get_logger(),
                ..Default::default()
            },
            &livekit::TrackInfo {
                sid: "source".to_string(),
                r#type: livekit::TrackType::Video as i32,
                source: livekit::TrackSource::Camera as i32,
                ..Default::default()
            },
            ReceiverCodecState::Normal,
        );
        let _close = CloseOnDrop(receiver.clone());
        let buff = buffer::Buffer::new(123, 500, 500);
        buff.on_rtcp_feedback(|_| {});
        assert_eq!(
            Ok(()),
            buff.bind(
                webrtc::RtpParameters {
                    codecs: vec![vp8_codec_params()],
                    ..Default::default()
                },
                &vp8_codec_params().rtp_codec_capability,
                0,
            ),
            "{stage}"
        );
        receiver.add_buffer(buff.clone(), 0);
        assert_eq!(Ok(()), receiver.add_down_track(dh.dt.clone()), "{stage}");

        let write = {
            let buff = buff.clone();
            move |tail: u8| {
                let pkt = rtp::Packet {
                    header: rtp::Header {
                        version: 2,
                        payload_type: 96,
                        sequence_number: 6000,
                        timestamp: 90000,
                        ssrc: 123,
                        marker: true,
                        ..Default::default()
                    },
                    payload: Bytes::copy_from_slice(&[0x10, 0x00, tail]),
                    ..Default::default()
                };
                let raw = pkt.marshal().unwrap();
                assert_eq!(Ok(0), buff.write(Bytes::from(raw)));
            }
        };
        write(0x11);
        let ep = buff.read_extended(&mut [0u8; 1500]).unwrap().unwrap();
        assert_eq!(1, dh.dt.write_rtp(&ep, 0), "{stage}");
        let original = ep.packet.payload.to_vec();
        if probe {
            feed_receiver_report(&dh.dt, 6000);
        }

        let restart = {
            let receiver = receiver.clone();
            move || {
                receiver.restart("test");
                write(0x22);
            }
        };
        let restart = Arc::new(restart);
        dh.receiver.read_rtp_calls({
            let (receiver, restart) = (receiver.clone(), restart.clone());
            move |buf: &mut [u8], layer: u8, esn: u64, stream_generation: u64| {
                if stage == "before read" {
                    restart();
                }
                let res = receiver.read_rtp(buf, layer, esn, stream_generation);
                if stage == "after read" {
                    restart();
                }
                res
            }
        });
        // Age the original past the sequencer's duplicate-NACK suppression.
        time::sleep(NACK_IGNORE_WINDOW_FOR_TEST + 10 * time::MILLISECOND).await;
        if stage == "before lookup" {
            restart();
        }
        let mut repairs: Vec<CapturedRtx> = Vec::new();
        if probe {
            assert!(dh.dt.write_probe_packets(1, false) > 0, "{stage}");
            for p in cp.probe_packets() {
                if !p.payload.is_empty() {
                    repairs.push(p);
                }
            }
        } else {
            dh.dt.retransmit_packets_for_test(&[6000]);
            repairs = cp.rtx_packets();
        }
        if stage == "none" || stage == "after read" {
            assert_eq!(1, repairs.len(), "{stage}");
        }
        for repair in &repairs {
            assert!(
                repair.payload.len() >= 2
                    && u16::from_be_bytes([repair.payload[0], repair.payload[1]]) == 6000
                    && repair.hdr.timestamp == 90000
                    && repair.payload[2..] == original[..],
                "{stage}: repair combined old metadata with different media: timestamp={} payload={:02x?} original={:02x?}",
                repair.hdr.timestamp,
                repair.payload,
                original
            );
        }

        // t.Cleanup(cp.Stop)
        cp.stop();
    }
}

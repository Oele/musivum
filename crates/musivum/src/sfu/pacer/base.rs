// Ported from LiveKit, pkg/sfu/pacer/base.go at v1.14.0.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; `send_packet` takes the packet, which owns its header
// and its payload, and drops it when it is done, where the original hands the header, the
// payload and the packet back to their pools; the two extensions it patches are made as
// `Bytes` for the header to hold, where the original marshals them into scratch buffers of
// the packet (so a send allocates for each of them, which the original's does not); the
// estimator that may be nil is an `Option`; the embedded `ProbeObserver` is a field; what
// `send_packet` fails with, an error of the header's extensions or of the write, is one
// `Error` enum; a size is a `usize`. A repair packet is sent with a header and a payload of
// its own, so the size of the repair that the original reads after the send, with the two
// extensions patched in, is taken before, with the placeholders of the same lengths.
// `zeroHeaderExtension` sets the extension again as zeros, as the header holds its bytes as
// `Bytes`, which are not written to.

use std::sync::Arc;

use bytes::Bytes;

use crate::errorw;
use crate::go::atomic;
use crate::go::time::Duration;
use crate::mediatransportutil;
use crate::protocol::logger::Logger;
use crate::protocol::utils::mono;
use crate::sfu::bwe::Bwe;
use crate::webrtc;
use crate::webrtc::rtp;

use super::{Packet, ProbeObserver};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// What setting an extension on the header failed with.
    #[error(transparent)]
    Rtp(#[from] rtp::Error),
    /// What the write stream failed with.
    #[error(transparent)]
    Write(#[from] webrtc::Error),
}

pub struct Base {
    logger: Logger,

    bwe: Option<Arc<dyn Bwe>>,

    last_packet_sent_at: atomic::Int64,

    pub probe_observer: ProbeObserver,
}

impl Base {
    pub fn new(logger: Logger, bwe: Option<Arc<dyn Bwe>>) -> Base {
        Base {
            logger: logger.clone(),
            bwe,
            last_packet_sent_at: atomic::Int64::new(0),
            probe_observer: ProbeObserver::new(logger),
        }
    }

    pub fn set_interval(&self, _interval: Duration) {}

    pub fn set_bitrate(&self, _bitrate: i64) {}

    pub fn time_since_last_sent_packet(&self) -> Duration {
        Duration(mono::unix_nano().wrapping_sub(self.last_packet_sent_at.load()))
    }

    pub fn send_packet(&self, mut p: Packet) -> Result<usize, Error> {
        // The original's deferred function hands the header, the payload and the packet back
        // to their pools: here they are dropped with `p` when this returns.

        if let Err(err) = self.patch_rtp_header_extensions(&mut p) {
            errorw!(self.logger, "patching rtp header extensions err", err);
            return Err(err.into());
        }

        let mut written = match p.write_stream.write_rtp(&p.header, &p.payload) {
            Ok(written) => written,
            Err(err) => {
                if err != webrtc::Error::ClosedPipe {
                    errorw!(self.logger, "write rtp packet failed", err);
                }
                return Err(err.into());
            }
        };

        if let Some(encoder) = &p.fec
            && written > 0
            && !p.is_rtx
            && !p.is_probe
        {
            // libwebrtc generates FEC before the sender fills in abs-send-time and
            // the transport-wide sequence number, and its FlexFEC receiver zeroes
            // both in media packets before recovery. Protect them as zeros too, or
            // recovered packets get wrong bytes there, and in the payload when the
            // header lengths in a group differ. The media is already written.
            // A send-side BWE interceptor writes transport-cc in WriteRTP, when
            // TransportWideExtID is zero, so zero the negotiated ID as well.
            zero_header_extension(&mut p.header, p.abs_send_time_ext_id);
            zero_header_extension(&mut p.header, p.transport_wide_ext_id);
            if p.fec_transport_wide_ext_id != p.transport_wide_ext_id {
                zero_header_extension(&mut p.header, p.fec_transport_wide_ext_id);
            }
            let repair = encoder.encode(&p.header, &p.payload, p.is_key_frame);
            let (mut sent, mut payload_bytes, mut rtp_bytes) = (0, 0, 0);
            for packet in repair {
                let mut fec = Packet::new(p.write_stream.clone());
                fec.header = packet.header;
                fec.payload = packet.payload;
                fec.abs_send_time_ext_id = p.abs_send_time_ext_id;
                fec.transport_wide_ext_id = p.transport_wide_ext_id;
                fec.probe_cluster_id = p.probe_cluster_id;
                // Include extension space in BWE/probe accounting before patching.
                if fec.abs_send_time_ext_id != 0 {
                    let _ = fec
                        .header
                        .set_extension(fec.abs_send_time_ext_id, Bytes::from_static(&[0, 0, 0]));
                }
                if fec.transport_wide_ext_id != 0 {
                    let _ = fec
                        .header
                        .set_extension(fec.transport_wide_ext_id, Bytes::from_static(&[0, 0]));
                }
                fec.header_size = fec.header.marshal_size();
                // what the original reads of the repair after the send: see the header
                let (repair_payload_bytes, repair_rtp_bytes) =
                    (fec.payload.len(), fec.header_size + fec.payload.len());
                // Charge repair bytes to this send's pacer budget. Repairs immediately
                // follow their media group even when there is a long media queue.
                let fec_result = self.send_packet(fec);
                let n = *fec_result.as_ref().unwrap_or(&0);
                written += n;
                if fec_result.is_ok() && n > 0 {
                    sent += 1;
                    payload_bytes += repair_payload_bytes;
                    rtp_bytes += repair_rtp_bytes;
                }
            }
            encoder.record_sent(sent, payload_bytes, rtp_bytes);
        }
        Ok(written)
    }
}

fn zero_header_extension(header: &mut rtp::Header, id: u8) {
    // clear(header.GetExtension(id)): see the header; an extension is at most 255 bytes long
    static ZEROS: [u8; 256] = [0; 256];
    if id != 0
        && let Some(ext) = header.get_extension(id)
    {
        let _ = header.set_extension(id, Bytes::from_static(&ZEROS[..ext.len()]));
    }
}

impl Base {
    // patch just abs-send-time and transport-cc extensions if applicable
    fn patch_rtp_header_extensions(&self, p: &mut Packet) -> Result<(), rtp::Error> {
        let sending_at = mono::now();
        if p.abs_send_time_ext_id != 0 {
            let abs_send_time_ext = rtp::AbsSendTimeExtension {
                timestamp: mediatransportutil::to_ntp_time(sending_at).0 >> 14,
            };
            let mut abs_send_time_buf = [0u8; 3];
            abs_send_time_ext.marshal_to(&mut abs_send_time_buf)?;

            p.header.set_extension(
                p.abs_send_time_ext_id,
                Bytes::copy_from_slice(&abs_send_time_buf),
            )?;

            self.last_packet_sent_at.store(sending_at.unix_nano());
        }

        let packet_size = p.header_size + p.payload.len() + p.header.padding_size as usize;
        if p.transport_wide_ext_id != 0
            && let Some(bwe) = &self.bwe
        {
            let twcc_sn = bwe.record_packet_send_and_get_sequence_number(
                sending_at.unix_micro(),
                packet_size,
                p.is_rtx,
                p.probe_cluster_id,
                p.is_probe,
            );
            let twcc_ext = rtp::TransportCcExtension {
                transport_sequence: twcc_sn,
            };
            let mut twcc_buf = [0u8; 2];
            twcc_ext.marshal_to(&mut twcc_buf)?;

            p.header
                .set_extension(p.transport_wide_ext_id, Bytes::copy_from_slice(&twcc_buf))?;

            self.last_packet_sent_at.store(sending_at.unix_nano());
        }

        self.probe_observer
            .record_packet(packet_size, p.is_rtx, p.probe_cluster_id, p.is_probe);
        Ok(())
    }
}

// ------------------------------------------------

#[cfg(test)]
#[path = "base_test.rs"]
pub(super) mod base_test;

#[cfg(test)]
#[path = "base_fec_test.rs"]
mod base_fec_test;

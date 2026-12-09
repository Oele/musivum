// Ported from LiveKit, pkg/sfu/packettrailer/packet_trailer.go at v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The `switch` of `shrink_last_aggregated_nalu` is a
// chain of `if`s. Has upstream's fixes after v1.13.11: 4cbf2d3eb (livekit/livekit#5125).

use crate::protocol::codecs::mime;

pub const MAGIC: [u8; 4] = *b"LKTS";

const XOR_BYTE: u8 = 0xFF;

const ENVELOPE_SIZE: usize = 5; // 1B trailer_len + 4B magic

const H264_STAP_A: u8 = 0x18;
const H265_AP: u8 = 0x30;

// StripTrailer returns the number of bytes to strip from the end of an RTP
// payload if it contains an LKTS trailer. The trailer is located by checking
// for the "LKTS" magic suffix and then reading the XORed trailer_len byte
// immediately before it. isEndOfFrame must be set only for packets ending an
// encoded frame, i. e. where a trailer could have been appended. Returns 0 if
// absent or ineligible.
//
// The trailer is appended to the encoded frame before packetization, so in an
// aggregation packet it is counted in the size of the last NAL unit. That size
// is reduced in place, see ShrinkLastAggregatedNALU.
pub fn strip_trailer(
    payload: &mut [u8],
    mime_type: mime::MimeType,
    is_end_of_frame: bool,
) -> usize {
    if !is_end_of_frame || payload.len() < ENVELOPE_SIZE {
        return 0;
    }

    let tail = &payload[payload.len() - 4..];
    if tail[0] != MAGIC[0] || tail[1] != MAGIC[1] || tail[2] != MAGIC[2] || tail[3] != MAGIC[3] {
        return 0;
    }

    let trailer_len = (payload[payload.len() - 5] ^ XOR_BYTE) as usize;
    if trailer_len < ENVELOPE_SIZE || trailer_len > payload.len() {
        return 0;
    }

    if !shrink_last_aggregated_nalu(payload, mime_type, trailer_len) {
        return 0;
    }

    trailer_len
}

// ShrinkLastAggregatedNALU reduces, in place, the size field of the last NAL
// unit in an H.264 STAP-A or H.265 aggregation packet by n bytes, so that the
// packet stays well formed once n bytes are cut from its end. Other payloads
// are left untouched. Returns false if the payload is an aggregation packet
// whose last NAL unit does not end the payload or is not longer than n.
pub fn shrink_last_aggregated_nalu(
    payload: &mut [u8],
    mime_type: mime::MimeType,
    n: usize,
) -> bool {
    let mut offset: usize;
    if mime_type == mime::MimeType::H264 && !payload.is_empty() && payload[0] & 0x1F == H264_STAP_A
    {
        offset = 1;
    } else if mime_type == mime::MimeType::H265
        && payload.len() >= 2
        && (payload[0] >> 1) & 0x3F == H265_AP
    {
        offset = 2;
    } else {
        return true;
    }

    while offset + 2 <= payload.len() {
        let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
        let end = offset + 2 + size;
        if end == payload.len() {
            if size <= n {
                return false;
            }
            payload[offset..offset + 2].copy_from_slice(&((size - n) as u16).to_be_bytes());
            return true;
        }
        offset = end;
    }
    false
}

#[cfg(test)]
#[path = "packet_trailer_test.rs"]
mod packet_trailer_test;

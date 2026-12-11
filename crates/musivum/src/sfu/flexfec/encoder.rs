// Ported from LiveKit, pkg/sfu/flexfec/encoder.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The fields that `mu` guards are `EncoderInner`; the
// atomics, and `onSent`, which is set when the encoder is made and only read after that, are
// outside the lock. A function the original calls with the lock held is a method of
// `EncoderInner` where it only touches what the lock guards, and takes it (`&mut`) where it
// also stores to the atomics (`set_factors_locked`). `NewEncoder` gives the encoder by value;
// whoever shares it puts it in an `Arc`. The adaptive state, a pointer upstream that is
// never nil, is held by value; pion's encoder, which `Close` sets to nil, is an `Option`.
// The unexported `encode` and `onReceiverReport`, which take the time, are `encode_inner`
// and `on_receiver_report_inner`: Rust has one name for both spellings. A packet of a group
// is marshalled into the group's storage, as upstream, and parsed from a copy of it (a
// `Bytes`, which a parsed packet keeps), where the original parses the storage in place: an
// encoded packet costs an allocation here, which the original's does not. `EncoderState`'s
// `MarshalLogObject` is `Debug`. Counts and sizes, Go's `int`, are `usize`. Where the
// original declares a type between two methods, the `impl` is split there, so that the order
// is the original's.

use std::fmt;

use bytes::Bytes;
use parking_lot::Mutex;

use crate::go::atomic;
use crate::go::time::{self, Duration};
use crate::protocol::utils::mono;
use crate::webrtc::interceptor::flexfec as pionflexfec;
use crate::webrtc::rtp;

use super::decoder::MAX_MEDIA_PACKET_SIZE;
use super::protection::{
    ADAPTIVE_MAX_PAYLOAD_SIZE, AdaptiveParams, ExpFilter, LossFilter, PACKETS_PER_FRAME_ALPHA,
    PROTECTION_ADAPTIVE, PROTECTION_DISABLED, PROTECTION_FIXED, PROTECTION_MINIMUM, Protection,
    adaptive_protection_factors, new_exp_filter, new_loss_filter, protection_factor_from_percent,
    protection_factor_to_percent,
};

pub const MAX_PROTECTION_PERCENT: u32 = 100;
// MaxMediaPacketsPerGroup bounds memory and work for large frames. Like
// libwebrtc, use at most 48 media packets in a protection block.
pub const MAX_MEDIA_PACKETS_PER_GROUP: usize = 48;
pub(super) const MAX_ENCODER_GROUP_AGE: Duration = Duration::from_millis(200);
pub(super) const OVERHEAD_UPDATE_INTERVAL: Duration = time::SECOND;
// Reserve all three FEC masks and up to 16 bytes of outer RTP extensions
// (AST/TWCC). A 48-packet group can require the third mask.
pub(super) const MAX_ENCODER_MEDIA_PACKET_SIZE: usize =
    MAX_MEDIA_PACKET_SIZE - pionflexfec::BASE_FEC03_HEADER_SIZE - 12 - 16;

// EncoderState preserves the repair sequence when a sender SSRC is reused.
// Partial media groups are never carried over to a new binding.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct EncoderState {
    pub ssrc: u32,
    pub next_sequence_number: u16,
}

impl fmt::Debug for EncoderState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncoderState")
            .field("SSRC", &self.ssrc)
            .field("NextSequenceNumber", &self.next_sequence_number)
            .finish()
    }
}

pub(super) struct EncoderMediaGroup {
    pub(super) packets: [rtp::Packet; MAX_MEDIA_PACKETS_PER_GROUP],
    pub(super) storage:
        [Option<Box<[u8; MAX_ENCODER_MEDIA_PACKET_SIZE]>>; MAX_MEDIA_PACKETS_PER_GROUP],
}

impl Default for EncoderMediaGroup {
    fn default() -> Self {
        EncoderMediaGroup {
            packets: std::array::from_fn(|_| rtp::Packet::default()),
            storage: std::array::from_fn(|_| None),
        }
    }
}

type OnSent = Box<dyn Fn(usize, usize) + Send + Sync>;

// Encoder batches final, outgoing video packets for Pion's FlexFEC-03 encoder.
// It owns reusable wire storage: the caller may recycle headers, extensions and
// payloads as soon as Encode returns. It does not delay media or start workers.
// Methods are safe to call from concurrent pass-through pacer writes.
pub struct Encoder {
    // mu and what it guards
    pub(super) inner: Mutex<EncoderInner>,
    on_sent: Option<OnSent>, // func(packets int, bytes int)

    // enabled mirrors protection.Mode != ProtectionDisabled for lock-free reads.
    enabled: atomic::Bool,

    // overheadPercent is the larger of configuredPercent and measuredPercent;
    // the atomics let the allocator read without contending with encoding.
    overhead_percent: atomic::Uint32,
    configured_overhead: atomic::Uint32,
    // measuredLayer is the forwarded spatial layer measuredPercent belongs to.
    measured_layer: atomic::Int32,
}

pub(super) struct EncoderInner {
    encoder: Option<pionflexfec::FlexEncoder03>,
    pub(super) media: Option<Box<EncoderMediaGroup>>,
    pub(super) count: usize,
    pub(super) started_at: i64,
    pub(super) sequence_number: u16,
    ssrc: u32,
    closed: bool,

    pub(super) protection: Protection,
    // adaptive is updated in every mode, like libwebrtc runs its adaptive
    // computation before applying a protection override, so that switching
    // to adaptive or minimum protection starts from the current loss history.
    pub(super) adaptive: AdaptiveState,
    // effective Q8 repair-to-media packet ratios for delta and key frames
    delta_factor: u8,
    key_factor: u8,
    // whether the frame with frameTimestamp contains key frame packets
    frame_timestamp: u32,
    frame_key: bool,

    configured_percent: u32,
    measured_percent: u32,
    pub(super) overhead_updated_at: i64,
    sent_media_bytes: u64,
    sent_repair_bytes: u64,
}

impl Encoder {
    pub fn new(payload_type: u8, ssrc: u32, on_sent: Option<OnSent>) -> Encoder {
        let e = Encoder {
            inner: Mutex::new(EncoderInner {
                encoder: Some(pionflexfec::FlexEncoder03::new(payload_type, ssrc)),
                media: None,
                count: 0,
                started_at: 0,
                sequence_number: rand::random::<u32>() as u16,
                ssrc,
                closed: false,
                protection: Protection::default(),
                adaptive: new_adaptive_state(mono::unix_nano()),
                delta_factor: 0,
                key_factor: 0,
                frame_timestamp: 0,
                frame_key: false,
                configured_percent: 0,
                measured_percent: 0,
                overhead_updated_at: 0,
                sent_media_bytes: 0,
                sent_repair_bytes: 0,
            }),
            on_sent,
            enabled: atomic::Bool::new(false),
            overhead_percent: atomic::Uint32::new(0),
            configured_overhead: atomic::Uint32::new(0),
            measured_layer: atomic::Int32::new(0),
        };
        e.measured_layer.store(INVALID_LAYER);
        e
    }

    pub fn get_state(&self) -> EncoderState {
        let e = self.inner.lock();
        EncoderState {
            ssrc: e.ssrc,
            next_sequence_number: e.sequence_number,
        }
    }

    // SeedState must be called before forwarding starts. Only reuse sequencing for
    // the same repair SSRC; a new SSRC keeps its randomized initial sequence number.
    pub fn seed_state(&self, state: EncoderState) {
        let mut e = self.inner.lock();
        if e.closed || state.ssrc == 0 || state.ssrc != e.ssrc {
            return;
        }
        e.sequence_number = state.next_sequence_number;
        e.count = 0;
    }

    // Encode returns independently owned repairs at the end of a video frame (the
    // RTP marker), splitting large frames at MaxMediaPacketsPerGroup. Timestamp
    // changes discard an incomplete previous frame. Gaps, codec switches and stale
    // groups also reset the block; Pion requires consecutive sequence numbers.
    // Media is never delayed. No timer or worker is needed for sparse frames.
    // keyFrame marks packets of key frames, which use the key frame protection
    // factor; it is enough to mark one packet of each key frame.
    // Call after the media write, including any interceptor header modifications.
    pub fn encode(
        &self,
        header: &rtp::Header,
        payload: &[u8],
        key_frame: bool,
    ) -> Vec<rtp::Packet> {
        self.encode_inner(mono::unix_nano(), header, payload, key_frame)
    }

    // The original's unexported `encode`.
    pub(super) fn encode_inner(
        &self,
        now: i64,
        header: &rtp::Header,
        payload: &[u8],
        key_frame: bool,
    ) -> Vec<rtp::Packet> {
        let mut guard = self.inner.lock();
        let e = &mut *guard;
        if e.closed {
            return Vec::new();
        }

        let size = header.marshal_size() + payload.len();
        if header.timestamp != e.frame_timestamp {
            e.frame_timestamp = header.timestamp;
            e.frame_key = false;
        }
        e.frame_key = e.frame_key || key_frame;
        e.adaptive
            .on_media_packet(now, payload.len(), header.marker, e.frame_key);
        let mut factor = e.delta_factor;
        if e.frame_key {
            factor = e.key_factor;
        }
        if (e.delta_factor != 0 || e.key_factor != 0) && !header.padding && !payload.is_empty() {
            // Measure overhead against all media, protected or not: the allocator
            // scales the whole media bitrate by it, and with key frame only
            // protection most media is unprotected.
            e.sent_media_bytes += size as u64;
        }
        if factor == 0
            || header.padding
            || payload.is_empty()
            || size > MAX_ENCODER_MEDIA_PACKET_SIZE
        {
            e.count = 0;
            return Vec::new();
        }
        // Like the upstream recovery buffer, allocate packet storage only once
        // it is needed. Negotiated tracks with the default "none" stay small.
        let media = e.media.get_or_insert_with(Default::default);
        if e.count != 0 {
            let previous = &media.packets[e.count - 1];
            if header.sequence_number != previous.sequence_number.wrapping_add(1)
                || header.ssrc != previous.ssrc
                || header.payload_type != previous.payload_type
                || header.timestamp != previous.timestamp
                || now - e.started_at > MAX_ENCODER_GROUP_AGE.0
            {
                e.count = 0;
            }
        }
        if e.count == 0 {
            e.started_at = now;
        }

        // Retain only the packet buffers this stream has actually needed.
        let storage = media.storage[e.count]
            .get_or_insert_with(|| Box::new([0; MAX_ENCODER_MEDIA_PACKET_SIZE]));
        let raw = &mut storage[..size];
        let n = match header.marshal_to(raw) {
            Ok(n) => n,
            Err(_) => {
                e.count = 0;
                return Vec::new();
            }
        };
        let m = (raw.len() - n).min(payload.len());
        raw[n..n + m].copy_from_slice(&payload[..m]);
        if media.packets[e.count]
            .unmarshal(&Bytes::copy_from_slice(raw))
            .is_err()
        {
            e.count = 0;
            return Vec::new();
        }
        e.count += 1;
        if !header.marker && e.count < MAX_MEDIA_PACKETS_PER_GROUP {
            return Vec::new();
        }

        let count = e.count;
        e.count = 0;
        // Match libwebrtc's ForwardErrorCorrection::NumFecPackets: round the Q8
        // protection factor, with at least one repair for every protected block.
        // In particular, a one-packet frame is protected immediately at every preset.
        let num_repair = 1u32.max((count as u32 * factor as u32 + 128) >> 8);
        // pion's encoder is gone only after Close, which the check above has seen
        let Some(encoder) = e.encoder.as_mut() else {
            return Vec::new();
        };
        let mut repair = encoder.encode_fec(&media.packets[..count], num_repair);
        for r in repair.iter_mut() {
            // Pion's encoder uses a constant timestamp and a fixed initial sequence number.
            // Use this stream's media clock and a randomized, continuous repair sequence.
            r.timestamp = header.timestamp;
            r.sequence_number = e.sequence_number;
            e.sequence_number = e.sequence_number.wrapping_add(1);
        }
        repair
    }

    // SetProtection updates the requested protection without changing the repair
    // SSRC or sequence number. Like libwebrtc, a group that is already
    // accumulating is kept and protected with the new rate when it completes, and
    // the adaptive state keeps its history. Overhead measurements restart.
    // Disabling stops encoding before any packet copies.
    pub fn set_protection(&self, protection: Protection) {
        let mut protection = protection;
        let mut e = self.inner.lock();
        if protection.mode < PROTECTION_DISABLED || protection.mode > PROTECTION_MINIMUM {
            protection = Protection::default();
        }
        if protection.mode != PROTECTION_FIXED && protection.mode != PROTECTION_MINIMUM {
            protection.factor = 0;
        }
        if e.protection == protection {
            return;
        }
        e.protection = protection;
        self.enabled.store(protection.mode != PROTECTION_DISABLED);
        e.reset_measurement_locked();
        let (delta, key) = e.effective_factors_locked();
        self.set_factors_locked(&mut e, delta, key);
    }

    // Enabled reports whether protection is requested, without taking the encoder
    // lock. Callers may skip Encode while it is false: no repairs are generated,
    // and receiver reports still keep the loss history for adaptive protection.
    pub fn enabled(&self) -> bool {
        self.enabled.load()
    }
}

impl EncoderInner {
    fn reset_measurement_locked(&mut self) {
        self.measured_percent = 0;
        self.overhead_updated_at = 0;
        self.sent_media_bytes = 0;
        self.sent_repair_bytes = 0;
    }
}

// InvalidLayer marks a measurement that belongs to no forwarded layer.
pub const INVALID_LAYER: i32 = -1;

impl Encoder {
    // SetMeasurementLayer attributes overhead measurements to the forwarded
    // spatial layer. Frames of different layers have different packet counts, so
    // the repair overhead measured on one layer does not apply to another; a
    // layer change restarts the measurement.
    pub fn set_measurement_layer(&self, layer: i32) {
        let mut e = self.inner.lock();
        if self.measured_layer.load() == layer {
            return;
        }
        self.measured_layer.store(layer);
        e.reset_measurement_locked();
        self.overhead_percent.store(e.configured_percent);
    }

    // SetProtectionPercent sets a fixed repair-to-media packet percentage; values
    // above 100 are capped and zero disables encoding.
    pub fn set_protection_percent(&self, percent: u32) {
        if percent == 0 {
            self.set_protection(Protection::default());
            return;
        }
        self.set_protection(Protection {
            mode: PROTECTION_FIXED,
            factor: protection_factor_from_percent(percent),
        });
    }
}

// NetworkStats are the receiver-side inputs of adaptive protection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetworkStats {
    // FractionLost is the Q8 loss fraction from an RTCP reception report.
    pub fraction_lost: u8,
    pub rtt: Duration,
    // Width and Height of the forwarded video, zero when unknown.
    pub width: u32,
    pub height: u32,
}

impl Encoder {
    // OnReceiverReport updates the adaptive state from a reception report of the
    // protected media stream. It changes the effective rates only in adaptive and
    // minimum modes, but is tracked in every mode.
    pub fn on_receiver_report(&self, stats: NetworkStats) {
        self.on_receiver_report_inner(mono::unix_nano(), stats);
    }

    // The original's unexported `onReceiverReport`.
    pub(super) fn on_receiver_report_inner(&self, now: i64, stats: NetworkStats) {
        let mut e = self.inner.lock();
        if e.closed {
            return;
        }
        e.adaptive.update(now, stats);
        let (delta, key) = e.effective_factors_locked();
        self.set_factors_locked(&mut e, delta, key);
    }

    // ProtectionFactors returns the effective Q8 repair-to-media packet ratios for
    // delta and key frames.
    pub fn protection_factors(&self) -> (u8, u8) {
        let e = self.inner.lock();
        (e.delta_factor, e.key_factor)
    }
}

impl EncoderInner {
    // effectiveFactorsLocked applies the requested mode on top of the adaptive
    // factors, like libwebrtc's ApplyProtectionOverride.
    fn effective_factors_locked(&self) -> (u8, u8) {
        match self.protection.mode {
            PROTECTION_FIXED => (self.protection.factor, self.protection.factor),
            PROTECTION_ADAPTIVE => (self.adaptive.delta_factor, self.adaptive.key_factor),
            PROTECTION_MINIMUM => (
                self.adaptive.delta_factor.max(self.protection.factor),
                self.adaptive.key_factor.max(self.protection.factor),
            ),
            _ => (0, 0),
        }
    }
}

impl Encoder {
    fn set_factors_locked(&self, e: &mut EncoderInner, delta: u8, key: u8) {
        (e.delta_factor, e.key_factor) = (delta, key);
        if delta == 0 && key == 0 {
            // Nothing will be sent, so measurements would never refresh.
            e.count = 0;
            e.reset_measurement_locked();
        }
        // Reserve for delta frames; key frames are rare and are not reserved for.
        e.configured_percent = protection_factor_to_percent(delta);
        self.configured_overhead.store(e.configured_percent);
        self.overhead_percent
            .store(e.configured_percent.max(e.measured_percent));
    }

    // OverheadPercent reserves at least the configured rate, using measured RTP
    // bytes when frame rounding or repair headers increase the actual overhead.
    // The measurement belongs to one spatial layer; see Overhead.
    // Reads by the allocator do not contend with encoding.
    pub fn overhead_percent(&self) -> u32 {
        self.overhead_percent.load()
    }
}

// OverheadEstimate is the repair overhead to reserve per spatial layer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OverheadEstimate {
    // ConfiguredPercent is the nominal repair-to-media rate of every layer.
    pub configured_percent: u32,
    // LayerPercent applies to Layer instead, at least ConfiguredPercent and
    // raised by the overhead measured while forwarding it.
    pub layer_percent: u32,
    pub layer: i32,
}

impl OverheadEstimate {
    // PercentForLayer returns the overhead to reserve for a spatial layer.
    pub fn percent_for_layer(&self, layer: i32) -> u32 {
        if layer == self.layer {
            return self.layer_percent;
        }
        self.configured_percent
    }
}

impl Encoder {
    // Overhead returns the current estimate without contending with encoding.
    // Fields are read independently and may briefly mix two updates.
    pub fn overhead(&self) -> OverheadEstimate {
        OverheadEstimate {
            configured_percent: self.configured_overhead.load(),
            layer_percent: self.overhead_percent.load(),
            layer: self.measured_layer.load(),
        }
    }

    // RecordSent accounts successful repairs, including headers for the allocator
    // and payload bytes for the upstream-compatible telemetry callback. Refresh the
    // estimate on the first repair and at most once per second thereafter.
    // Callbacks run outside the encoder lock.
    #[allow(clippy::manual_div_ceil)] // the rounding as the original has it
    pub fn record_sent(&self, packets: usize, payload_bytes: usize, rtp_bytes: usize) {
        if packets == 0 {
            return;
        }
        let mut e = self.inner.lock();
        if !e.closed && e.protection.mode != PROTECTION_DISABLED {
            e.sent_repair_bytes += rtp_bytes as u64;
            let now = mono::unix_nano();
            if e.sent_media_bytes != 0
                && (e.overhead_updated_at == 0
                    || now - e.overhead_updated_at >= OVERHEAD_UPDATE_INTERVAL.0)
            {
                e.measured_percent = ((e.sent_repair_bytes * 100 + e.sent_media_bytes - 1)
                    / e.sent_media_bytes) as u32;
                self.overhead_percent
                    .store(e.configured_percent.max(e.measured_percent));
                e.overhead_updated_at = now;
                e.sent_media_bytes = 0;
                e.sent_repair_bytes = 0;
            }
        }
        drop(e);
        if let Some(on_sent) = &self.on_sent {
            on_sent(packets, payload_bytes);
        }
    }

    // Close prevents queued packets from generating repairs after unbind/close.
    pub fn close(&self) {
        let mut e = self.inner.lock();
        e.closed = true;
        e.count = 0;
        e.media = None;
        e.encoder = None;
    }
}

// adaptiveState holds the inputs of libwebrtc's loss protection logic that
// the encoder measures itself: sent bit rate, frame rate and packets per frame.
#[derive(Clone, Debug)]
pub(super) struct AdaptiveState {
    loss: LossFilter,

    packets_per_frame: ExpFilter,
    packets_per_frame_key: ExpFilter,
    packets_per_frame_at: i64,
    packets_per_frame_key_at: i64,
    frame_bytes: usize,
    window_start: i64,
    window_bytes: u64,
    window_frames: u64,
    bitrate_kbps: f64,
    frame_rate: f64,
    delta_factor: u8,
    key_factor: u8,
}

// Use at least this window to measure the sent bit and frame rates.
const MIN_RATE_WINDOW: Duration = Duration::from_millis(500);

pub(super) fn new_adaptive_state(now: i64) -> AdaptiveState {
    AdaptiveState {
        loss: new_loss_filter(),
        packets_per_frame: new_exp_filter(PACKETS_PER_FRAME_ALPHA),
        packets_per_frame_key: new_exp_filter(PACKETS_PER_FRAME_ALPHA),
        packets_per_frame_at: now,
        packets_per_frame_key_at: now,
        frame_bytes: 0,
        window_start: now,
        window_bytes: 0,
        window_frames: 0,
        bitrate_kbps: 0.0,
        frame_rate: 0.0,
        delta_factor: 0,
        key_factor: 0,
    }
}

impl AdaptiveState {
    fn on_media_packet(&mut self, now: i64, payload_size: usize, marker: bool, key_frame: bool) {
        self.window_bytes += payload_size as u64;
        self.frame_bytes += payload_size;
        if !marker {
            return;
        }
        self.window_frames += 1;
        // Like FecControllerDefault::UpdateWithEncodedData, estimate packets from
        // the frame size so that the key/delta ratio does not depend on packetization.
        let packets = self.frame_bytes as f64 / ADAPTIVE_MAX_PAYLOAD_SIZE;
        self.frame_bytes = 0;
        if key_frame {
            self.packets_per_frame_key
                .apply((now - self.packets_per_frame_key_at) as f64 / 1e6, packets);
            self.packets_per_frame_key_at = now;
        } else {
            self.packets_per_frame
                .apply((now - self.packets_per_frame_at) as f64 / 1e6, packets);
            self.packets_per_frame_at = now;
        }
    }

    fn update(&mut self, now: i64, stats: NetworkStats) {
        let elapsed = now - self.window_start;
        if elapsed >= MIN_RATE_WINDOW.0 {
            let elapsed_ms = elapsed as f64 / 1e6;
            // bits per millisecond is kbps
            self.bitrate_kbps = self.window_bytes as f64 * 8.0 / elapsed_ms;
            self.frame_rate = self.window_frames as f64 * 1000.0 / elapsed_ms;
            self.window_start = now;
            self.window_bytes = 0;
            self.window_frames = 0;
        }
        (self.delta_factor, self.key_factor) = adaptive_protection_factors(AdaptiveParams {
            loss: self
                .loss
                .filtered_loss(now / 1_000_000, stats.fraction_lost),
            rtt_ms: stats.rtt.milliseconds(),
            bitrate_kbps: self.bitrate_kbps,
            frame_rate: self.frame_rate,
            packets_per_frame: self.packets_per_frame.filtered,
            packets_per_frame_key: self.packets_per_frame_key.filtered,
            width: stats.width as i64,
            height: stats.height as i64,
        });
    }
}

#[cfg(test)]
#[path = "encoder_test.rs"]
mod encoder_test;

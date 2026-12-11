// Ported from LiveKit, pkg/sfu/flexfec/protection.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. `ProtectionMode` is an `int` upstream whose values
// outside the four constants are told apart (`String` gives "unknown", the encoder's
// `SetProtection` turns them into no protection): it is a newtype of `i64` here, with the
// constants as values of it, so that such a value can be held as there. Go's `int` is `i64`.
// The untyped constants are typed by what they are used with: `adaptiveMaxPayloadSize`,
// `packetsPerFrameAlpha` and `expFilterValueUndefined` are `f64`, the sizes of arrays
// `usize`, the others `i64`. Go's `max` and `min` of floats are `f64::max` and `f64::min`,
// which differ from Go's only for a NaN, which none of the values here can be.

use std::fmt;

use super::encoder::MAX_PROTECTION_PERCENT;
use super::fec_rate_table::FEC_RATE_TABLE;

// ProtectionMode selects how the repair rate of a protected stream is chosen.
// The modes follow libwebrtc's RtpFecProtection::Mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProtectionMode(pub i64);

// ProtectionDisabled generates no repairs.
pub const PROTECTION_DISABLED: ProtectionMode = ProtectionMode(0);
// ProtectionAdaptive follows observed packet loss, RTT, bits per frame and
// resolution, using libwebrtc's hybrid NACK/FEC protection logic.
pub const PROTECTION_ADAPTIVE: ProtectionMode = ProtectionMode(1);
// ProtectionFixed uses Protection.Factor regardless of network conditions.
pub const PROTECTION_FIXED: ProtectionMode = ProtectionMode(2);
// ProtectionMinimum uses the larger of the adaptive rate and Protection.Factor.
pub const PROTECTION_MINIMUM: ProtectionMode = ProtectionMode(3);

impl fmt::Display for ProtectionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            PROTECTION_DISABLED => "disabled",
            PROTECTION_ADAPTIVE => "adaptive",
            PROTECTION_FIXED => "fixed",
            PROTECTION_MINIMUM => "minimum",
            _ => "unknown",
        })
    }
}

// Protection is a requested protection setting.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Protection {
    pub mode: ProtectionMode,
    // Factor is the Q8 repair-to-media packet ratio used by ProtectionFixed and
    // ProtectionMinimum for both delta and key frames. It is ignored otherwise.
    pub factor: u8,
}

impl Protection {
    #[cfg_attr(not(test), allow(dead_code))] // only the tests call it, as upstream
    pub(super) fn uses_adaptive(&self) -> bool {
        self.mode == PROTECTION_ADAPTIVE || self.mode == PROTECTION_MINIMUM
    }
}

// ProtectionFactorFromPercent converts a repair-to-media percentage to the Q8
// FEC rate, truncating like the publish-track presets (38/63/89 for 15/25/35).
// Values above 100 are capped.
pub fn protection_factor_from_percent(percent: u32) -> u8 {
    (percent.min(MAX_PROTECTION_PERCENT) * 255 / 100) as u8
}

// protectionFactorToPercent rounds to the nearest percentage, so that a
// percentage converted with ProtectionFactorFromPercent maps back to itself.
pub(super) fn protection_factor_to_percent(factor: u8) -> u32 {
    (factor as u32 * 100 + 127) / 255
}

// The constants and functions below port libwebrtc's VCMNackFecMethod and
// VCMLossProtectionLogic (modules/video_coding/media_opt_util.{h,cc}) as used
// by FecControllerDefault with NACK and FEC both enabled, which is always the
// case for SFU subscribers that negotiate FlexFEC.

// Max value of loss rates in the off-line model; the table has this many columns.
const PACKET_LOSS_MAX: i64 = 129;
pub(super) const FEC_RATE_TABLE_SIZE: usize = 6450;

// The SFU protects every forwarded frame, so all forwarded temporal layers
// are accounted for as one layer.
const ADAPTIVE_NUM_LAYERS: i64 = 1;
// VCMProtectionMethod::_maxPayloadSize
pub(super) const ADAPTIVE_MAX_PAYLOAD_SIZE: f64 = 1460.0;
// Default VCMLossProtectionLogic resolution, used until one is known.
pub(super) const ADAPTIVE_DEFAULT_WIDTH: i64 = 704;
pub(super) const ADAPTIVE_DEFAULT_HEIGHT: i64 = 576;

// kLowRttNackMs: below this RTT, NACK alone protects delta frames.
const LOW_RTT_NACK_MS: i64 = 20;
// Max RTT for BitRateTooLowForFec to turn off FEC.
const MAX_RTT_TURN_OFF_FEC_MS: i64 = 200;
// Bytes-per-frame thresholds below which FEC is turned off.
const MAX_BYTES_PER_FRAME_FOR_FEC: i64 = 700;
const MAX_BYTES_PER_FRAME_FOR_FEC_LOW: i64 = 400;
const MAX_BYTES_PER_FRAME_FOR_FEC_HIGH: i64 = 1000;

// kLossPrHistorySize and kLossPrShortFilterWinMs for the max-window loss filter.
const LOSS_PR_HISTORY_SIZE: usize = 10;
const LOSS_PR_SHORT_FILTER_WIN_MS: i64 = 1000;
pub(super) const PACKETS_PER_FRAME_ALPHA: f64 = 0.9999;
const EXP_FILTER_VALUE_UNDEFINED: f64 = -1.0;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct AdaptiveParams {
    // filtered loss, Q8
    pub(super) loss: u8,
    pub(super) rtt_ms: i64,
    pub(super) bitrate_kbps: f64,
    pub(super) frame_rate: f64,
    // average packets per delta and key frame, or expFilterValueUndefined
    pub(super) packets_per_frame: f64,
    pub(super) packets_per_frame_key: f64,
    pub(super) width: i64,
    pub(super) height: i64,
}

impl AdaptiveParams {
    // bitsPerFrame returns the average kbits per frame (VCMFecMethod::BitsPerFrame).
    fn bits_per_frame(&self) -> i64 {
        let frame_rate = self.frame_rate.max(1.0);
        saturate_int(self.bitrate_kbps / frame_rate)
    }
}

// adaptiveProtectionFactors returns the Q8 delta and key frame protection
// factors relative to the number of media packets, which is what the encoder
// uses (VCMNackFecMethod::UpdateParameters).
pub(super) fn adaptive_protection_factors(p: AdaptiveParams) -> (u8, u8) {
    let (mut delta, mut key) = protection_factor(&p);
    // Hybrid NACK/FEC: below kLowRttNackMs NACK alone recovers delta frames.
    // Above it libwebrtc keeps the full rate (its RTT adjustment is 1.0).
    if p.rtt_ms < LOW_RTT_NACK_MS {
        delta = 0;
    }
    if bit_rate_too_low_for_fec(&p) {
        (delta, key) = (0, 0);
    }
    (convert_fec_rate(delta), convert_fec_rate(key))
}

// protectionFactor ports VCMFecMethod::ProtectionFactor. The factors are
// relative to the total number of source and repair packets.
#[allow(clippy::manual_clamp)] // the max and min of the original
fn protection_factor(p: &AdaptiveParams) -> (u8, u8) {
    let mut packet_loss = p.loss as i64;
    if packet_loss == 0 {
        return (0, 0);
    }

    // First partition protection: ~ 20%
    const FIRST_PARTITION_PROT: i64 = 51; // 255 * 0.20
    // Threshold on packetLoss and bitRate/frameRate (=average #packets),
    // above which protection covers at least the first partition.
    const LOSS_THR: i64 = 0;
    const PACKET_NUM_THR: i64 = 1;
    // Parameters for the range of the rate index of the table.
    const RATE_PAR1: i64 = 5;
    const RATE_PAR2: i64 = 49;

    // Spatial resolution size, relative to a reference size.
    let (mut width, mut height) = (p.width, p.height);
    if width <= 0 || height <= 0 {
        (width, height) = (ADAPTIVE_DEFAULT_WIDTH, ADAPTIVE_DEFAULT_HEIGHT);
    }
    let spatial_size_to_ref = (width * height) as f32 / (704 * 576) as f32;
    // resolnFac generally increases/decreases the FEC rate (for a fixed bit
    // rate and packet loss) based on system size, softened by an exponent < 1.
    let resoln_fac = 1.0f32 / (spatial_size_to_ref as f64).powf(0.3) as f32;

    let bit_rate_per_frame = p.bits_per_frame();

    // Average number of packets per frame (source and FEC).
    let avg_tot_packets = saturate_uint8(
        1.5 + bit_rate_per_frame as f64 * 1000.0 / (8.0 * ADAPTIVE_MAX_PAYLOAD_SIZE),
    );

    // The table index is based on an effective rate; its range corresponds to
    // ~200k to ~8000k bps at 30 fps.
    let eff_rate_fec_table =
        saturate_uint16((resoln_fac * bit_rate_per_frame as f32) as f64) as i64;
    let mut rate_index_table = ((eff_rate_fec_table - RATE_PAR1) / RATE_PAR1)
        .min(RATE_PAR2)
        .max(0);

    // The table is defined for loss up to 50%.
    if packet_loss >= PACKET_LOSS_MAX {
        packet_loss = PACKET_LOSS_MAX - 1;
    }

    // Protection factor for P frames.
    let mut delta =
        FEC_RATE_TABLE[(rate_index_table * PACKET_LOSS_MAX + packet_loss) as usize] as i64;
    if packet_loss > LOSS_THR && avg_tot_packets as i64 > PACKET_NUM_THR {
        // Set a minimum based on the first partition size.
        delta = delta.max(FIRST_PARTITION_PROT);
    }
    // 50% is the max protection for P frames.
    if delta >= PACKET_LOSS_MAX {
        delta = PACKET_LOSS_MAX - 1;
    }

    // Key frames are effectively at a higher rate, so scale/boost the rate.
    let packet_frame_delta = saturate_uint8(0.5 + p.packets_per_frame);
    let packet_frame_key = saturate_uint8(0.5 + p.packets_per_frame_key);
    let boost_key = boost_code_rate_key(packet_frame_delta, packet_frame_key);

    rate_index_table = (1 + (boost_key * eff_rate_fec_table - RATE_PAR1) / RATE_PAR1)
        .min(RATE_PAR2)
        .max(0);
    let index_table_key =
        (rate_index_table * PACKET_LOSS_MAX + packet_loss).min(FEC_RATE_TABLE_SIZE as i64 - 1);

    // Protection factor for I frames.
    let mut key = FEC_RATE_TABLE[index_table_key as usize] as i64;

    // Boosting for key frames (_scaleProtKey = 2.0).
    let mut boost_key_prot = 2 * delta;
    if boost_key_prot >= PACKET_LOSS_MAX {
        boost_key_prot = PACKET_LOSS_MAX - 1;
    }

    // Key frame protection is at least the delta frame protection and at
    // least the filtered packet loss.
    key = packet_loss.max(boost_key_prot).max(key);
    // 50% is the max protection for I frames.
    if key >= PACKET_LOSS_MAX {
        key = PACKET_LOSS_MAX - 1;
    }
    (delta as u8, key as u8)
}

// boostCodeRateKey ports VCMFecMethod::BoostCodeRateKey.
#[allow(clippy::manual_checked_ops)] // the check and the division as the original has them
fn boost_code_rate_key(packet_frame_delta: u8, packet_frame_key: u8) -> i64 {
    const BOOST_RATE_KEY: i64 = 2;
    // Default: ratio scales the FEC protection up for I frames.
    let mut ratio = 1;
    if packet_frame_delta > 0 {
        ratio = (packet_frame_key / packet_frame_delta) as i64;
    }
    BOOST_RATE_KEY.max(ratio)
}

// bitRateTooLowForFec ports VCMNackFecMethod::BitRateTooLowForFec, below which
// FEC is turned off regardless of reported packet loss.
fn bit_rate_too_low_for_fec(p: &AdaptiveParams) -> bool {
    let estimate_bytes_per_frame = 1000 * p.bits_per_frame() / 8;
    let mut max_bytes_per_frame = MAX_BYTES_PER_FRAME_FOR_FEC;
    let (mut width, mut height) = (p.width, p.height);
    if width <= 0 || height <= 0 {
        (width, height) = (ADAPTIVE_DEFAULT_WIDTH, ADAPTIVE_DEFAULT_HEIGHT);
    }
    let num_pixels = width * height;
    if num_pixels <= 352 * 288 {
        max_bytes_per_frame = MAX_BYTES_PER_FRAME_FOR_FEC_LOW;
    } else if num_pixels > 640 * 480 {
        max_bytes_per_frame = MAX_BYTES_PER_FRAME_FOR_FEC_HIGH;
    }
    estimate_bytes_per_frame < max_bytes_per_frame
        && ADAPTIVE_NUM_LAYERS < 3
        && p.rtt_ms < MAX_RTT_TURN_OFF_FEC_MS
}

// convertFECRate ports VCMFecMethod::ConvertFECRate: the table defines rates
// relative to source plus repair packets, the encoder relative to source packets.
fn convert_fec_rate(code_rate: u8) -> u8 {
    saturate_uint8(f64::min(
        255.0,
        0.5 + 255.0 * code_rate as f64 / (255 - code_rate as i64) as f64,
    ))
}

#[derive(Clone, Copy, Debug, Default)]
struct LossSample {
    loss_pr255: u8,
    time_ms: i64,
}

// lossFilter ports the max-window filter (kMaxFilter) of
// VCMLossProtectionLogic: the max loss over 1 second windows, for the last
// lossPrHistorySize seconds.
#[derive(Clone, Debug)]
pub(super) struct LossFilter {
    history: [LossSample; LOSS_PR_HISTORY_SIZE],
    short_max: u8,
}

pub(super) fn new_loss_filter() -> LossFilter {
    let mut f = LossFilter {
        history: [LossSample::default(); LOSS_PR_HISTORY_SIZE],
        short_max: 0,
    };
    for s in f.history.iter_mut() {
        s.time_ms = -1;
    }
    f
}

impl LossFilter {
    // filteredLoss records a received loss sample and returns the filtered loss.
    pub(super) fn filtered_loss(&mut self, now_ms: i64, loss_pr255: u8) -> u8 {
        self.update(loss_pr255, now_ms);
        self.max(now_ms)
    }

    fn update(&mut self, loss_pr255: u8, now_ms: i64) {
        if self.history[0].time_ms >= 0
            && now_ms - self.history[0].time_ms < LOSS_PR_SHORT_FILTER_WIN_MS
        {
            self.short_max = self.short_max.max(loss_pr255);
            return;
        }
        // Only add a new value to the history once a second.
        if self.history[0].time_ms != -1 {
            self.history.copy_within(..LOSS_PR_HISTORY_SIZE - 1, 1);
        }
        // Unlike libwebrtc, which drops the sample that closes a window when the
        // window already has a maximum, keep it, so a loss spike is not missed.
        self.history[0] = LossSample {
            loss_pr255: self.short_max.max(loss_pr255),
            time_ms: now_ms,
        };
        self.short_max = 0;
    }

    fn max(&self, now_ms: i64) -> u8 {
        let mut max_found = self.short_max;
        for s in &self.history {
            if s.time_ms == -1
                || now_ms - s.time_ms > LOSS_PR_HISTORY_SIZE as i64 * LOSS_PR_SHORT_FILTER_WIN_MS
            {
                // This sample (and all samples after this) is too old.
                break;
            }
            max_found = max_found.max(s.loss_pr255);
        }
        max_found
    }
}

// expFilter ports rtc_base ExpFilter without a max limit.
#[derive(Clone, Copy, Debug)]
pub(super) struct ExpFilter {
    alpha: f64,
    pub(super) filtered: f64,
}

pub(super) fn new_exp_filter(alpha: f64) -> ExpFilter {
    ExpFilter {
        alpha,
        filtered: EXP_FILTER_VALUE_UNDEFINED,
    }
}

impl ExpFilter {
    pub(super) fn apply(&mut self, exp: f64, sample: f64) {
        if self.filtered == EXP_FILTER_VALUE_UNDEFINED {
            self.filtered = sample;
            return;
        }
        let alpha = self.alpha.powf(exp);
        self.filtered = alpha * self.filtered + (1.0 - alpha) * sample;
    }
}

fn saturate_uint8(v: f64) -> u8 {
    if v.is_nan() || v <= 0.0 {
        0
    } else if v >= u8::MAX as f64 {
        u8::MAX
    } else {
        v as u8
    }
}

fn saturate_uint16(v: f64) -> u16 {
    if v.is_nan() || v <= 0.0 {
        0
    } else if v >= u16::MAX as f64 {
        u16::MAX
    } else {
        v as u16
    }
}

fn saturate_int(v: f64) -> i64 {
    if v.is_nan() || v <= 0.0 {
        0
    } else if v >= i32::MAX as f64 {
        i32::MAX as i64
    } else {
        v as i64
    }
}

#[cfg(test)]
#[path = "protection_test.rs"]
mod protection_test;

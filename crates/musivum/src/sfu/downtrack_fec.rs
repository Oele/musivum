// Ported from LiveKit, pkg/sfu/downtrack_fec.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. This is a module of the down track's, so that its
// methods reach the down track's fields as the original's do in the same package. What
// `fecLock` guards is `DownTrackFec` (see downtrack.rs); a method the original calls with it
// held is given it. `bindFEC` runs under `bindLock` and reads `negotiatedCodecParameters`,
// which that lock guards here: its caller hands them in. The encoder is shared (`Arc`) with
// the pacer packets that carry it, and its callback `d.onFECSent` holds the down track
// weakly. A subscriber's `*livekit.FECProtection` that may be nil is an `Option`, and an
// enum value the protocol does not know is the `i32` that prost keeps for it.
// `fecLevelPercent`, a map, is a list of pairs. The down track's statistics are always
// there, so `onFECSent` does not ask for them; nor does `bindFEC` for the forwarder. Where
// the original declares something between two methods, the `impl` is split there.

use std::sync::Arc;

use super::{Bitrates, DownTrack, DownTrackFec};
use crate::go::time::Duration;
use crate::protocol::livekit;
use crate::sfu::buffer;
use crate::sfu::flexfec;
use crate::webrtc;

impl DownTrack {
    // bindFEC runs under bindLock, using the complete negotiated codec list saved
    // before Pion narrows the TrackLocalContext to the selected media codec.
    pub(super) fn bind_fec(
        &self,
        t: &dyn webrtc::TrackLocalContext,
        negotiated_codec_parameters: &[webrtc::RtpCodecParameters],
    ) {
        let mut f = self.fec_lock.lock();
        self.close_fec_locked(&mut f);
        if !self.params.enable_flex_fec
            || self.kind != webrtc::RtpCodecType::Video
            || t.ssrc_forward_error_correction() == 0
        {
            return;
        }
        for codec in negotiated_codec_parameters {
            // strings.EqualFold: no letter of the name has another that folds to it
            if codec
                .mime_type
                .eq_ignore_ascii_case(webrtc::MIME_TYPE_FLEX_FEC03)
            {
                let this = self.this.clone();
                let encoder = Arc::new(flexfec::Encoder::new(
                    codec.payload_type,
                    t.ssrc_forward_error_correction(),
                    Some(Box::new(move |packets, bytes| {
                        if let Some(d) = this.upgrade() {
                            d.on_fec_sent(packets, bytes);
                        }
                    })),
                ));
                encoder.seed_state(f.fec_state);
                encoder.set_protection(f.fec_protection);
                encoder.set_measurement_layer(self.forwarder.current_layer().spatial);
                self.set_fec_notified_overhead(encoder.overhead());
                self.fec_encoder.store(Some(encoder));
                return;
            }
        }
    }

    // getActiveFECEncoder returns the encoder for forwarded media, or nil while
    // protection is disabled, the default for negotiated FEC, so that packets do
    // not take the encoder lock without generating repairs. Adaptive protection
    // then sees no media rates; it starts from the loss history and measures
    // rates again once enabled.
    pub(super) fn get_active_fec_encoder(&self) -> Option<Arc<flexfec::Encoder>> {
        self.fec_encoder.load().filter(|encoder| encoder.enabled())
    }

    pub(super) fn close_fec(&self) {
        let mut f = self.fec_lock.lock();
        self.close_fec_locked(&mut f);
    }

    fn close_fec_locked(&self, f: &mut DownTrackFec) {
        if let Some(encoder) = self.fec_encoder.swap(None) {
            encoder.close();
            // Close first so queued media cannot advance the sequence after it is saved.
            f.fec_state = encoder.get_state();
        }
    }

    pub(super) fn get_fec_state(&self) -> flexfec::EncoderState {
        let f = self.fec_lock.lock();
        if let Some(encoder) = self.fec_encoder.load() {
            return encoder.get_state();
        }
        f.fec_state
    }

    pub(super) fn seed_fec_state(&self, state: flexfec::EncoderState) {
        if state.ssrc == 0 {
            return;
        }
        let mut f = self.fec_lock.lock();
        f.fec_state = state;
        if let Some(encoder) = self.fec_encoder.load() {
            encoder.seed_state(state);
        }
    }

    fn on_fec_sent(&self, packets: usize, bytes: usize) {
        if let Some(on_fec_sent) = &self.params.on_fec_sent {
            on_fec_sent(packets, bytes);
        }
        // Account repairs separately from media, like the receiving side.
        self.rtp_stats
            .update_fec(packets as u64, bytes as u64, 0, 0);
        if let Some(encoder) = self.fec_encoder.load() {
            self.maybe_notify_fec_overhead(&encoder);
        }
    }

    // setFECMeasurementLayer attributes repair overhead measurements to the
    // spatial layer now forwarded. Called when forwarding starts, resumes or
    // switches layers.
    pub(super) fn set_fec_measurement_layer(&self) {
        let Some(encoder) = self.fec_encoder.load() else {
            return;
        };
        encoder.set_measurement_layer(self.forwarder.current_layer().spatial);
        self.maybe_notify_fec_overhead(&encoder);
    }
}

// Reallocate only when the reserved overhead moves by at least this many
// percentage points, so that per-second measurements and adaptive protection
// following every receiver report do not re-run allocation and flip layers
// near a capacity boundary, each switch costing a key frame.
const FEC_OVERHEAD_NOTIFY_THRESHOLD: u32 = 5;

impl DownTrack {
    fn set_fec_notified_overhead(&self, overhead: flexfec::OverheadEstimate) {
        *self.fec_notified_overhead.lock() = overhead;
    }

    // maybeNotifyFECOverhead lets the allocator reserve a changed repair overhead.
    fn maybe_notify_fec_overhead(&self, encoder: &flexfec::Encoder) {
        let overhead = encoder.overhead();
        let mut fec_notified_overhead = self.fec_notified_overhead.lock();
        let notified = *fec_notified_overhead;
        let changed = overhead.layer != notified.layer
            || fec_overhead_changed(notified.configured_percent, overhead.configured_percent)
            || fec_overhead_changed(notified.layer_percent, overhead.layer_percent);
        if changed {
            *fec_notified_overhead = overhead;
        }
        drop(fec_notified_overhead);
        if changed && let Some(listener) = self.get_stream_allocator_listener() {
            listener.on_subscription_changed(self);
        }
    }
}

// fecOverheadChanged reports a change past the threshold; turning repair on
// or off always counts.
fn fec_overhead_changed(mut from: u32, mut to: u32) -> bool {
    if (from == 0) != (to == 0) {
        return true;
    }
    if from > to {
        (from, to) = (to, from);
    }
    to - from >= FEC_OVERHEAD_NOTIFY_THRESHOLD
}

impl DownTrack {
    // Reserve repair overhead in every allocator input: the measured overhead on
    // the forwarded spatial layer, where small frames can require much more than
    // the nominal preset, and the configured rate on the other layers, whose
    // overhead is not measured. The pacer/BWE account actual bytes, including all
    // repair headers.
    pub(super) fn get_layered_bitrate_with_fec(&self) -> (Vec<i32>, Bitrates) {
        let (layers, mut bitrates) = self.receiver().get_layered_bitrate();
        if let Some(encoder) = self.fec_encoder.load() {
            let overhead = encoder.overhead();
            for (spatial, layer_bitrates) in bitrates.iter_mut().enumerate() {
                let percent = overhead.percent_for_layer(spatial as i32) as i64;
                if percent == 0 {
                    continue;
                }
                for bitrate in layer_bitrates.iter_mut() {
                    *bitrate += *bitrate * percent / 100;
                }
            }
        }
        (layers, bitrates)
    }
}

// Repair-to-media packet ratios of the protection levels, matching the
// publish-track options. FEC_LEVEL_UNSPECIFIED is the server default, low.
static FEC_LEVEL_PERCENT: [(livekit::FecProtectionLevel, u32); 4] = [
    (livekit::FecProtectionLevel::FecLevelUnspecified, 15),
    (livekit::FecProtectionLevel::FecLevelLow, 15),
    (livekit::FecProtectionLevel::FecLevelMedium, 25),
    (livekit::FecProtectionLevel::FecLevelHigh, 35),
];

// `fecLevelPercent[level]` with its `ok`.
fn fec_level_percent(level: i32) -> Option<u32> {
    FEC_LEVEL_PERCENT
        .iter()
        .find(|(l, _)| *l as i32 == level)
        .map(|&(_, percent)| percent)
}

// fecProtectionFromProto maps a subscriber's setting to encoder protection.
// nil and unknown modes disable FEC; unknown levels are treated as unspecified.
fn fec_protection_from_proto(fec: Option<&livekit::FecProtection>) -> flexfec::Protection {
    let mode = match livekit::FecProtectionMode::try_from(fec.map_or(0, |fec| fec.mode)) {
        Ok(livekit::FecProtectionMode::FecModeAdaptive) => {
            return flexfec::Protection {
                mode: flexfec::PROTECTION_ADAPTIVE,
                factor: 0,
            };
        }
        Ok(livekit::FecProtectionMode::FecModeFixed) => flexfec::PROTECTION_FIXED,
        Ok(livekit::FecProtectionMode::FecModeMinimum) => flexfec::PROTECTION_MINIMUM,
        _ => return flexfec::Protection::default(),
    };
    let percent = fec_level_percent(fec.map_or(0, |fec| fec.level)).unwrap_or_else(|| {
        fec_level_percent(livekit::FecProtectionLevel::FecLevelUnspecified as i32)
            .expect("the unspecified level has a percentage")
    });
    flexfec::Protection {
        mode,
        factor: flexfec::protection_factor_from_percent(percent),
    }
}

impl DownTrack {
    // SetFECProtection updates a subscriber's video FEC protection. Fixed and
    // minimum levels use the same 15/25/35 percent ratios as the publish-track
    // options; adaptive protection follows receiver reports like libwebrtc.
    // It can run before Bind and never enables FEC unless it was negotiated and
    // permitted by the server. Changes take effect without SDP renegotiation.
    pub fn set_fec_protection(&self, fec: Option<&livekit::FecProtection>) {
        let protection = fec_protection_from_proto(fec);
        let mut f = self.fec_lock.lock();
        if f.fec_protection == protection {
            return;
        }
        f.fec_protection = protection;
        let encoder = self.fec_encoder.load();
        if let Some(encoder) = &encoder {
            encoder.set_protection(protection);
            self.set_fec_notified_overhead(encoder.overhead());
        }
        drop(f);
        if encoder.is_some()
            && let Some(listener) = self.get_stream_allocator_listener()
        {
            listener.on_subscription_changed(self);
        }
    }

    // onFECReceiverReport feeds a loss sample aggregated from reception reports
    // of the media SSRC to adaptive and minimum protection, and lets the allocator
    // reserve a changed overhead.
    pub(super) fn on_fec_receiver_report(&self, fraction_lost: u8, rtt_ms: u32) {
        let Some(encoder) = self.fec_encoder.load() else {
            return;
        };
        let (width, height) = self.get_forwarded_video_dimensions();
        encoder.on_receiver_report(flexfec::NetworkStats {
            fraction_lost,
            rtt: Duration::from_millis(rtt_ms as i64),
            width,
            height,
        });
        self.maybe_notify_fec_overhead(&encoder);
    }

    // getForwardedVideoDimensions returns the published dimensions of the layer
    // currently forwarded, or zeros when they are unknown.
    fn get_forwarded_video_dimensions(&self) -> (u32, u32) {
        let spatial = self.forwarder.current_layer().spatial;
        if spatial < 0 {
            return (0, 0);
        }
        let mime_type = self.mime();
        let track_info = self.receiver().track_info();
        let quality = buffer::spatial_layer_to_video_quality(mime_type, spatial, Some(&track_info));
        for layer in buffer::get_video_layers_for_mime_type(mime_type, Some(&track_info)) {
            if layer.quality() == quality {
                return (layer.width, layer.height);
            }
        }
        (0, 0)
    }
}

#[cfg(test)]
#[path = "downtrack_fec_test.rs"]
mod downtrack_fec_test;

// Ported from LiveKit, pkg/rtc/subscribedtrack_fec.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. This is a module of the subscribed track's, whose
// fields its tests reach as the original's do in the same package; the subscription manager
// calls it through subscribedtrack.rs. Settings are values: the merged settings are a new
// value made from `next`, and settings that are nil in the original are `None`.

use crate::protocol::livekit;

// mergeSubscriberSettings retains the FEC protection across updates that omit
// the optional field, such as legacy clients' quality/mute updates. Clone both
// the incoming message and inherited value so cached settings are immutable.
// Unknown modes and levels are kept as sent; the DownTrack interprets them,
// see sfu.DownTrack.SetFECProtection.
pub(in crate::rtc) fn merge_subscriber_settings(
    previous: Option<&livekit::UpdateTrackSettings>,
    next: &livekit::UpdateTrackSettings,
) -> livekit::UpdateTrackSettings {
    let mut settings = next.clone();
    if settings.fec.is_none()
        && let Some(fec) = previous.and_then(|previous| previous.fec.as_ref())
    {
        settings.fec = Some(fec.clone());
    }
    settings
}

#[cfg(test)]
#[path = "subscribedtrack_fec_test.rs"]
mod subscribedtrack_fec_test;

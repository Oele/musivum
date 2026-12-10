// Ported from LiveKit, pkg/rtc/transport_sdp_limits.go, which upstream added after v1.13.11.
// Copyright LiveKit, Inc. (the original file has no notice of its own). Licensed under the
// Apache License, Version 2.0.
// Changes: translated from Go to Rust. `ErrRemoteDescriptionLimit` is the variant
// `RemoteDescriptionLimit` of the package's `Error` (errors.rs); the two functions are visible
// to the package only, as upstream.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

use crate::limits;
use crate::protocol::sdp as lksdp;
use crate::rtc::Error;
use crate::webrtc::sdp;

pub(super) fn validate_ice_fragment(f: &lksdp::SdpFragment) -> Result<(), Error> {
    if f.candidates().len() > limits::MAX_ICE_CANDIDATES {
        return Err(Error::InvalidSdpFragment);
    }
    Ok(())
}

pub(super) fn validate_remote_sdp(parsed: &sdp::SessionDescription) -> Result<(), Error> {
    if parsed.media_descriptions.len() > limits::MAX_SDP_MEDIA_SECTIONS
        || parsed.attributes.len() > limits::MAX_SDP_ATTRIBUTES_PER_SECTION
    {
        return Err(Error::RemoteDescriptionLimit);
    }
    let mut num_candidates = 0;
    let mut count_candidates = |attrs: &[sdp::Attribute]| {
        for a in attrs {
            if a.is_ice_candidate() {
                num_candidates += 1;
            }
        }
    };
    count_candidates(&parsed.attributes);
    for md in &parsed.media_descriptions {
        if md.media_name.formats.len() > limits::MAX_SDP_FORMATS
            || md.attributes.len() > limits::MAX_SDP_ATTRIBUTES_PER_SECTION
        {
            return Err(Error::RemoteDescriptionLimit);
        }
        count_candidates(&md.attributes);
    }
    if num_candidates > limits::MAX_ICE_CANDIDATES {
        return Err(Error::RemoteDescriptionLimit);
    }
    Ok(())
}

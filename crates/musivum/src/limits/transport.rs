// Ported from LiveKit, pkg/limits/transport.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's untyped constants are `usize` here, the type
// they are compared with in musivum; a caller that needs another casts at the comparison.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

// Bounds on remote session descriptions, ICE candidates, and media buffers.
// Descriptions and fragments over a bound are rejected. Trickled candidates
// over MaxICECandidates are ignored.

// MaxPendingRemoteDescriptions bounds remote descriptions that wait in the
// transport event queue.
pub const MAX_PENDING_REMOTE_DESCRIPTIONS: usize = 4;

// MaxRemoteSDPSize bounds a remote SDP, an ICE fragment, and the SDP that
// results when a fragment is applied.
pub const MAX_REMOTE_SDP_SIZE: usize = 2 * 1024 * 1024;

// MaxSDPMediaSections bounds media sections in a remote description.
pub const MAX_SDP_MEDIA_SECTIONS: usize = 1028;

// MaxMediaBuffers bounds RTP and RTCP buffers in a participant's shared buffer
// factory. It allows 4 buffers per media section: two subscriber RTCP readers
// (primary and RTX) and a publisher RTP/RTCP pair. Over the bound, all
// transports that share the factory are closed, because SRTP also keeps state
// for unknown SSRCs.
pub const MAX_MEDIA_BUFFERS: usize = MAX_SDP_MEDIA_SECTIONS * 4;

// MaxSDPFormats bounds payload formats in one media section.
pub const MAX_SDP_FORMATS: usize = 128;

// MaxSDPAttributesPerSection bounds attributes at session level and in each
// media section.
pub const MAX_SDP_ATTRIBUTES_PER_SECTION: usize = 1024;

// MaxICECandidates bounds remote ICE candidates. It is one bound for all paths
// that accept remote candidates: a remote description, an ICE fragment, and
// trickled candidates. Trickled candidates count toward it until the next ICE
// restart.
pub const MAX_ICE_CANDIDATES: usize = 256;

// Bounds on what a remote peer can hold open on one transport. When the peer
// goes over a bound, the server fails the transport.

// MaxRemoteDataChannels bounds data channels that the remote peer has open
// at one time.
pub const MAX_REMOTE_DATA_CHANNELS: usize = 32;

// MaxDataChannelBufferedAmount bounds bytes queued to send on one data
// channel. It applies even when the configurable
// rtc.data_channel_max_buffered_amount is not set. The server fails the
// transport instead of dropping reliable data.
pub const MAX_DATA_CHANNEL_BUFFERED_AMOUNT: usize = 16 * 1024 * 1024;

// Ported from LiveKit, pkg/limits/track.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's untyped constants are `usize` here, the type
// they are compared with in musivum; a caller that needs another casts at the comparison.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

// Bounds on track descriptions, which are kept for the life of a publication.
// A request over a bound is rejected.

// MaxTrackDescriptionSize bounds the encoded size of an AddTrackRequest.
pub const MAX_TRACK_DESCRIPTION_SIZE: usize = 16 * 1024;

// MaxSimulcastCodecs bounds the simulcast codecs in an AddTrackRequest.
pub const MAX_SIMULCAST_CODECS: usize = 4;

// MaxDataTrackDescriptionSize bounds the encoded size of a
// PublishDataTrackRequest.
pub const MAX_DATA_TRACK_DESCRIPTION_SIZE: usize = 4096;

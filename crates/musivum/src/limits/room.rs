// Ported from LiveKit, pkg/limits/room.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's untyped constants are `usize` here, the type
// they are compared with in musivum; a caller that needs another casts at the comparison.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

// MaxSubscriptionEntries bounds the media and data track subscription entries
// that one participant keeps, including settings received before a subscribe.
// A new entry over the bound is not created.
pub const MAX_SUBSCRIPTION_ENTRIES: usize = 4096;

// MaxSimulatedSpeakerUpdateSeconds bounds the duration of a simulated speaker
// update. A longer request is rejected.
pub const MAX_SIMULATED_SPEAKER_UPDATE_SECONDS: usize = 60;

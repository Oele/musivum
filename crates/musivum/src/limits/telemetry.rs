// Ported from LiveKit, pkg/limits/telemetry.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's untyped constants are `usize` here, the type
// they are compared with in musivum; a caller that needs another casts at the comparison.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

// MaxSubscribeCountLabel bounds the distinct values of the subscribe count metric
// label. Counts at or over the bound share one "<bound>+" label.
pub const MAX_SUBSCRIBE_COUNT_LABEL: usize = 100;

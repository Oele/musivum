// Ported from LiveKit, pkg/limits/stream.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's untyped constants are `usize` here, the type
// they are compared with in musivum; a caller that needs another casts at the comparison.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

// MaxFrameRateHistory bounds the frames that the H.26x frame rate calculator
// keeps for one stream. With persistent loss, a stream may never contain a
// continuous run of frames. Over the bound, the oldest frame is removed, so the
// calculation can recover after the loss ends. The bound must be larger than
// the number of frames that one calculation needs.
pub const MAX_FRAME_RATE_HISTORY: usize = 256;

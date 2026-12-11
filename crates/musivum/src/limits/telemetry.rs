// Ported from LiveKit, pkg/limits/telemetry.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's untyped constants are `usize` here, the type
// they are compared with in musivum; a caller that needs another casts at the comparison.

// MaxSubscribeCountLabel bounds the distinct values of the subscribe count metric
// label. Counts at or over the bound share one "<bound>+" label.
pub const MAX_SUBSCRIBE_COUNT_LABEL: usize = 100;

// Ported from LiveKit, pkg/limits/decode.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's untyped constants are `usize` here, the type
// they are compared with in musivum; a caller that needs another casts at the comparison.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

// Decode budgets bound the work and memory of decoding one client message, in
// proportion to the size limit of the path that accepts it. A message over its
// budget is rejected before it is decoded.
//
// The budgets are generous. The largest realistic messages, such as a 2 MiB SDP
// offer or a subscription to 100k tracks, use less than half of each budget.
// A message made of many empty repeated messages, which decodes to over 50
// times its size, is rejected.

// DecodeBytesPerField sets the field budget to one field for each this many
// bytes of the size limit. Messages that grow near the size limit, such as
// lists of track SIDs, use 16 or more bytes for each field, so a full-size
// realistic message uses at most half of the budget. Denser messages, such as
// small attribute maps, are bounded by their own limits far below the budget.
pub const DECODE_BYTES_PER_FIELD: usize = 8;

// DecodeAllocPerByte sets the allocation budget to this many decoded bytes
// for each byte of the size limit. Realistic messages decode to at most 8
// times their size, also as JSON, so a full-size realistic message uses at
// most half of the budget.
pub const DECODE_ALLOC_PER_BYTE: usize = 16;

// MaxDecodeDepth bounds message nesting. The messages that clients and API
// callers send nest at most 10 levels, about a third of the bound.
pub const MAX_DECODE_DEPTH: usize = 32;

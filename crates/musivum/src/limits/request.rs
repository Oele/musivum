// Ported from LiveKit, pkg/limits/request.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Go's untyped constants are `usize` here, the type
// they are compared with in musivum; a caller that needs another casts at the comparison.

// MaxIdentifierLength bounds identifiers in client requests, such as track IDs
// and agent names. A request with a longer identifier is rejected.
pub const MAX_IDENTIFIER_LENGTH: usize = 256;

// MaxLoggedProtoBytes bounds how much of a client-sent message is logged.
// The logged message is truncated at this size.
pub const MAX_LOGGED_PROTO_BYTES: usize = 1024;

// Ported from LiveKit, pkg/utils/protocol_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; `livekit.TrackSource_name` is
// `livekit::enum_value_names("livekit.TrackSource")`.

use std::collections::HashMap;

use super::*;

#[test]
fn test_enum_bound() {
    assert_eq!(
        livekit::TrackSource::ScreenShareAudio as i32 + 32,
        enum_bound(&livekit::enum_value_names("livekit.TrackSource"))
    );
    assert_eq!(
        42,
        enum_bound(&HashMap::from([(0, "a"), (10, "b"), (3, "c")]))
    );
}

// Ported from LiveKit, pkg/rtc/types/protocol_version_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust.

use super::*;

#[test]
fn test_protocol_version_metric_label() {
    assert_eq!(
        CURRENT_PROTOCOL.to_string(),
        ProtocolVersion(CURRENT_PROTOCOL).metric_label()
    );
    assert_eq!(
        (MAX_PROTOCOL_VERSION - 1).to_string(),
        ProtocolVersion(MAX_PROTOCOL_VERSION - 1).metric_label()
    ); // newer client
    for v in [-1, MAX_PROTOCOL_VERSION, 1 << 30] {
        assert_eq!("unknown", ProtocolVersion(v).metric_label(), "version {v}");
    }
}

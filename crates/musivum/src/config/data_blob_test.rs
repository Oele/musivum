// Ported from LiveKit, pkg/config/data_blob_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust; a subtest is a case of the table whose name is in the
// assertion's message. The blobs are in `Arc`s, as the participant keeps them.

use std::sync::Arc;

use super::*;

#[test]
fn test_limit_config_can_add_data_blob() {
    let blob = |key: &str, contents: &str| livekit::DataBlob {
        key: Some(livekit::DataBlobKey {
            key: Some(livekit::data_blob_key::Key::Generic(key.to_string())),
        }),
        contents: contents.as_bytes().to_vec(),
    };

    struct Test {
        name: &'static str,
        existing: Vec<Arc<livekit::DataBlob>>,
        to_add: livekit::DataBlob,
        allowed: bool,
    }
    for test in [
        Test {
            name: "equal size replacement",
            existing: vec![Arc::new(blob("a", "1234"))],
            to_add: blob("a", "5678"),
            allowed: true,
        },
        Test {
            name: "shrinking replacement",
            existing: vec![Arc::new(blob("a", "1234"))],
            to_add: blob("a", "56"),
            allowed: true,
        },
        Test {
            name: "growing replacement within limit",
            existing: vec![Arc::new(blob("a", "12"))],
            to_add: blob("a", "5678"),
            allowed: true,
        },
        Test {
            name: "oversized replacement",
            existing: vec![Arc::new(blob("a", "1234"))],
            to_add: blob("a", "56789"),
            allowed: false,
        },
        Test {
            name: "distinct key within limit",
            existing: vec![Arc::new(blob("a", "1"))],
            to_add: blob("b", "23"),
            allowed: true,
        },
        Test {
            name: "distinct key over limit",
            existing: vec![Arc::new(blob("a", "1"))],
            to_add: blob("b", "234"),
            allowed: false,
        },
        Test {
            name: "replacement with unrelated key within limit",
            existing: vec![Arc::new(blob("a", "1")), Arc::new(blob("b", "23"))],
            to_add: blob("a", "4"),
            allowed: true,
        },
        Test {
            name: "unrelated key still counts toward limit",
            existing: vec![Arc::new(blob("a", "1")), Arc::new(blob("b", "23"))],
            to_add: blob("a", "45"),
            allowed: false,
        },
    ] {
        let limit = LimitConfig {
            max_data_blob_size: 5,
            ..Default::default()
        };
        assert_eq!(
            test.allowed,
            limit.can_add_data_blob(&test.existing, &test.to_add),
            "{}",
            test.name
        );
    }
}

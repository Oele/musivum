// Ported in part from LiveKit's protocol, utils/decodebudget/wire_test.go, budget_test.go and
// protojson_test.go at v1.56.1-0.20261208141146-21c02abf2b6c.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Where the original decodes with `Unmarshal` it validates
// here (the decoding is prost's). Not ported, with what they test: extensions (prost decodes
// none), dynamicpb destinations, the required fields of proto2, a nil descriptor or message
// (a reference here), the quadratic growth of protobuf-go's slices (`TestProtoRejectsQuadratic*`:
// a Rust vector grows by doubling), a schema rebuilt at run time (`TestReloadedDescriptorLayout`:
// the layouts are worked out per walk), `Any`'s lookahead, the costs of Go's JSON strings, the
// calibration against Go's allocator (calibration_test.go, cost_test.go), `JSON` (json_test.go,
// see decodebudget.rs) and the benchmarks (bench_test.go).

use prost_reflect::prost_types::field_descriptor_proto::{Label, Type};
use prost_reflect::prost_types::{
    DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
    FieldOptions, FileDescriptorProto,
};
use prost_reflect::{DescriptorPool, MessageDescriptor};

use super::*;
use crate::protocol::livekit;
use musivum_protocol::Message as _;

fn tag(number: u32, wire_type: u32) -> Vec<u8> {
    varint(u64::from(number << 3 | wire_type))
}

fn varint(mut v: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
    out
}

// protowire.AppendBytes(protowire.AppendTag(nil, number, protowire.BytesType), value)
fn bytes_field(number: u32, value: &[u8]) -> Vec<u8> {
    let mut out = tag(number, 2);
    out.extend(varint(value.len() as u64));
    out.extend_from_slice(value);
    out
}

fn proto_test_file() -> DescriptorPool {
    let field =
        |name: &str, number: i32, label: Label, kind: Type, type_name: &str| FieldDescriptorProto {
            name: Some(name.into()),
            number: Some(number),
            label: Some(label as i32),
            r#type: Some(kind as i32),
            type_name: (!type_name.is_empty()).then(|| type_name.into()),
            ..Default::default()
        };
    let packed = |name: &str, number: i32, kind: Type, type_name: &str| FieldDescriptorProto {
        options: Some(FieldOptions {
            packed: Some(false),
            ..Default::default()
        }),
        ..field(name, number, Label::Repeated, kind, type_name)
    };
    let file = FileDescriptorProto {
        name: Some("decode_budget_test.proto".into()),
        package: Some("decode_budget_test".into()),
        syntax: Some("proto2".into()),
        enum_type: vec![EnumDescriptorProto {
            name: Some("State".into()),
            value: vec![
                EnumValueDescriptorProto {
                    name: Some("ZERO".into()),
                    number: Some(0),
                    ..Default::default()
                },
                EnumValueDescriptorProto {
                    name: Some("ONE".into()),
                    number: Some(1),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }],
        message_type: vec![
            DescriptorProto {
                name: Some("Node".into()),
                field: vec![
                    field(
                        "child",
                        1,
                        Label::Optional,
                        Type::Message,
                        ".decode_budget_test.Node",
                    ),
                    field("name", 2, Label::Optional, Type::String, ""),
                    field(
                        "children",
                        3,
                        Label::Repeated,
                        Type::Message,
                        ".decode_budget_test.Node",
                    ),
                ],
                ..Default::default()
            },
            DescriptorProto {
                name: Some("Repeated".into()),
                field: vec![
                    packed("integers", 1, Type::Int32, ""),
                    packed("states", 2, Type::Enum, ".decode_budget_test.State"),
                    packed("fixed32", 3, Type::Fixed32, ""),
                    packed("fixed64", 4, Type::Fixed64, ""),
                ],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let mut pool = DescriptorPool::new();
    pool.add_file_descriptor_proto(file).unwrap();
    pool
}

fn message(pool: &DescriptorPool, name: &str) -> MessageDescriptor {
    pool.get_message_by_name(&format!("decode_budget_test.{name}"))
        .unwrap()
}

fn livekit_message(name: &str) -> MessageDescriptor {
    livekit::descriptor_pool()
        .get_message_by_name(name)
        .unwrap()
}

fn budget(max_fields: i64, max_depth: i64) -> Proto {
    Proto {
        max_fields,
        max_depth,
        max_decoded_bytes: 0,
    }
}

#[test]
fn test_proto_fields() {
    let desc = message(&proto_test_file(), "Node");
    let encoded = bytes_field(2, b"value");
    let budget = budget(3, 3);
    assert_eq!(Ok(()), budget.validate(&encoded.repeat(3), &desc));
    assert_eq!(
        Err(Error::MessageComplexity),
        budget.validate(&encoded.repeat(4), &desc)
    );

    let unknown = bytes_field(9999, b"discard");
    assert_eq!(Ok(()), budget.validate(&unknown.repeat(3), &desc));
    assert_eq!(
        Err(Error::MessageComplexity),
        budget.validate(&unknown.repeat(4), &desc)
    );
}

#[test]
fn test_proto_packed_fields() {
    let desc = message(&proto_test_file(), "Repeated");
    for (name, value, wire_type) in [
        ("integers", varint(1), 0),
        ("states", varint(1), 0),
        ("fixed32", 1u32.to_le_bytes().to_vec(), 5),
        ("fixed64", 1u64.to_le_bytes().to_vec(), 1),
    ] {
        let field = desc.get_field_by_name(name).unwrap();
        assert!(!field.is_packed(), "{name}");
        let packed = |count: usize| bytes_field(field.number(), &value.repeat(count));
        let budget = budget(3, 3);
        assert_eq!(
            Err(Error::MessageComplexity),
            budget.validate(&packed(3), &desc),
            "{name}"
        );
        assert_eq!(Ok(()), budget.validate(&packed(2), &desc), "{name}");
        let mut unpacked = tag(field.number(), wire_type);
        unpacked.extend(&value);
        assert_eq!(
            Ok(()),
            budget.validate(&unpacked.repeat(3), &desc),
            "{name}"
        );
    }
}

#[test]
fn test_proto_maps() {
    let input = livekit::ParticipantInfo {
        attributes: [("a", "one"), ("b", "two")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        ..Default::default()
    };
    let data = input.encode_to_vec();
    let desc = livekit_message("livekit.ParticipantInfo");
    assert_eq!(
        Err(Error::MessageComplexity),
        budget(5, 2).validate(&data, &desc)
    );
    assert_eq!(Ok(()), budget(6, 2).validate(&data, &desc));
    assert_eq!(
        Err(Error::MessageComplexity),
        budget(6, 1).validate(&data, &desc)
    );
}

#[test]
fn test_proto_depth() {
    let desc = message(&proto_test_file(), "Node");
    let budget = budget(10, 3);
    let mut data = Vec::new();
    for depth in 1..=4 {
        if depth <= budget.max_depth {
            assert_eq!(Ok(()), budget.validate(&data, &desc), "depth {depth}");
        } else {
            assert_eq!(
                Err(Error::MessageComplexity),
                budget.validate(&data, &desc),
                "depth {depth}"
            );
        }
        data = bytes_field(1, &data);
    }
}

#[test]
fn test_proto_invalid_input() {
    let pool = proto_test_file();
    let desc = message(&pool, "Node");
    let budget = budget(10, 3);
    for data in [&[0xff][..], &[0x12, 5, b'x'], &[0x08, 0x80]] {
        assert!(budget.validate(data, &desc).is_err(), "{data:?}");
    }
    for wire_type in [3, 4] {
        assert_eq!(
            Err(Error::MessageComplexity),
            budget.validate(&tag(999, wire_type), &desc)
        );
    }
    let mut group = tag(999, 3);
    group.extend(tag(999, 4));
    assert_eq!(
        Err(Error::MessageComplexity),
        budget.validate(&group, &desc)
    );
    let repeated = message(&pool, "Repeated");
    for data in [
        &[0x0a, 1, 0x80][..],
        &[0x1a, 3, 1, 2, 3],
        &[0x22, 7, 1, 2, 3, 4, 5, 6, 7],
    ] {
        assert!(budget.validate(data, &repeated).is_err(), "{data:?}");
    }
    for invalid in [
        Proto::default(),
        Proto {
            max_fields: 1,
            ..Default::default()
        },
        Proto {
            max_depth: 1,
            ..Default::default()
        },
        Proto {
            max_fields: -1,
            max_depth: 1,
            ..Default::default()
        },
    ] {
        assert_eq!(Err(Error::LimitsNotPositive), invalid.validate(&[], &desc));
    }
}

// budget_test.go
#[test]
fn test_proto_decoded_bytes() {
    let input = livekit::ParticipantInfo {
        identity: "x".repeat(1000),
        attributes: [("a".to_string(), "one".to_string())].into(),
        ..Default::default()
    };
    let data = input.encode_to_vec();
    let desc = livekit_message("livekit.ParticipantInfo");

    let unlimited = budget(100, 4);
    let estimate = unlimited.estimate(&data, &desc).unwrap();
    assert!(estimate > 1000, "{estimate}");

    let with = |max_decoded_bytes| Proto {
        max_fields: 100,
        max_depth: 4,
        max_decoded_bytes,
    };
    assert_eq!(Ok(()), with(estimate).validate(&data, &desc));
    assert_eq!(
        Err(Error::MessageComplexity),
        with(estimate - 1).validate(&data, &desc)
    );
    assert!(with(-1).validate(&data, &desc).is_err());

    let json_data = serde_json::to_vec(&input).unwrap();
    let json_estimate = unlimited.estimate_proto_json(&json_data, &desc).unwrap();
    assert_eq!(
        Err(Error::MessageComplexity),
        with(json_estimate - 1).validate_proto_json(&json_data, &desc)
    );
}

// protojson_test.go
#[test]
fn test_proto_json_structure() {
    let desc = livekit_message("livekit.ParticipantInfo");
    let budget = budget(4, 2);
    assert_eq!(
        Ok(()),
        budget.validate_proto_json(br#"{"identity":"a","tracks":[{"sid":"TR"}]}"#, &desc)
    );
    assert_eq!(
        Err(Error::MessageComplexity),
        budget.validate_proto_json(
            br#"{"tracks":[{"sid":"a"},{"sid":"b"},{"sid":"c"}]}"#,
            &desc
        )
    );
    assert_eq!(
        Err(Error::MessageComplexity),
        budget.validate_proto_json(br#"{"tracks":[{"layers":[{}]}]}"#, &desc)
    );
    assert_eq!(
        Err(Error::MessageComplexity),
        budget.validate_proto_json(br#"{"unknown":[[[[1]]]]}"#, &desc)
    );
    assert!(budget.validate_proto_json(b"{} {}", &desc).is_err());
    assert!(
        budget
            .validate_proto_json(br#"{"identity":"#, &desc)
            .is_err()
    );
}

// New for musivum: prost boxes a message field that holds its message, and the box costs its
// struct where the field occurs, in both forms.
#[test]
fn a_boxed_message_costs_its_struct() {
    let desc = message(&proto_test_file(), "Node");
    let unlimited = budget(100, 10);
    let empty = unlimited.estimate(&[], &desc).unwrap();
    let with_child = unlimited.estimate(&bytes_field(1, &[]), &desc).unwrap();
    assert!(with_child > empty, "{with_child} {empty}");
    let json_empty = unlimited.estimate_proto_json(b"{}", &desc).unwrap();
    let json_child = unlimited
        .estimate_proto_json(br#"{"child":{}}"#, &desc)
        .unwrap();
    assert_eq!((empty, with_child), (json_empty, json_child));
}

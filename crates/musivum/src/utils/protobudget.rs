// Ported from LiveKit, pkg/utils/protobudget.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. A message is decoded with prost, which takes no
// descriptor: `unmarshal_proto_bounded` is given the message's (`livekit::message_descriptor`)
// and returns the decoded message. prost does not keep unknown fields, where Go's
// `proto.Unmarshal` does.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

use musivum_protocol::Message;
use prost_reflect::MessageDescriptor;

use crate::limits;
use crate::protocol::utils::decodebudget;

// ErrMessageComplexity indicates that a message is over its decode budget.
pub const ERR_MESSAGE_COMPLEXITY: decodebudget::Error = decodebudget::Error::MessageComplexity;

// defaultDecodeSizeLimit sizes the budget of a path that has no size limit. It
// matches the default signal message size limit.
const DEFAULT_DECODE_SIZE_LIMIT: i64 = 2 << 20;

// DecodeBudget returns the decode budget for a path that accepts messages of up
// to sizeLimit bytes. A sizeLimit of 0 or less means that the path has no limit,
// and the path gets the budget of defaultDecodeSizeLimit.
pub fn decode_budget(mut size_limit: i64) -> decodebudget::Proto {
    if size_limit <= 0 {
        size_limit = DEFAULT_DECODE_SIZE_LIMIT;
    }
    decodebudget::Proto {
        max_fields: size_limit / limits::DECODE_BYTES_PER_FIELD as i64,
        max_depth: limits::MAX_DECODE_DEPTH as i64,
        max_decoded_bytes: size_limit * limits::DECODE_ALLOC_PER_BYTE as i64,
    }
}

/// Why `unmarshal_proto_bounded` did not decode a message.
#[derive(Debug, thiserror::Error)]
pub enum UnmarshalBoundedError {
    #[error(transparent)]
    Budget(#[from] decodebudget::Error),
    #[error(transparent)]
    Decode(#[from] prost_reflect::prost::DecodeError),
}

// UnmarshalProtoBounded checks a binary message against the decode budget, then
// decodes it.
pub fn unmarshal_proto_bounded<M: Message + Default>(
    data: &[u8],
    desc: &MessageDescriptor,
    size_limit: i64,
) -> Result<M, UnmarshalBoundedError> {
    decode_budget(size_limit).validate(data, desc)?;
    Ok(M::decode(data)?)
}

// ValidateProtoJSONBounded checks a protojson message against the decode
// budget. The caller decodes it with its own options.
pub fn validate_proto_json_bounded(
    data: &[u8],
    desc: &MessageDescriptor,
    size_limit: i64,
) -> Result<(), decodebudget::Error> {
    decode_budget(size_limit).validate_proto_json(data, desc)
}

#[cfg(test)]
#[path = "protobudget_test.rs"]
mod protobudget_test;

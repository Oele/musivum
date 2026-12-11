//! The Go package `github.com/livekit/protocol/livekit`: the protocol's messages, and the
//! types the package adds by hand.
//!
//! Not here, of the package at v1.56.1-0.20261208141146-21c02abf2b6c: the messaging trunks
//! (messaging.go, livekit_messaging.pb.go, livekit_messaging.twirp.go), a service of its own
//! that LiveKit's server does not take part in, and the errors of SIP's sensitive input
//! (sensitive_input.go and its test), which only SIP's service gives.

use std::collections::HashMap;
use std::sync::OnceLock;

use prost_reflect::{DescriptorPool, MessageDescriptor};

mod types;

pub use musivum_protocol::livekit::*;
pub use types::*;

/// The descriptors of the protocol's messages, services and enums, as Go's generated code
/// registers them (`protoregistry.GlobalFiles`). Written new.
pub fn descriptor_pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        DescriptorPool::decode(musivum_protocol::FILE_DESCRIPTOR_SET)
            .expect("the protocol's descriptors are those its types are generated from")
    })
}

/// The descriptor of a message of the protocol, by its full name (`livekit.SignalRequest`): what
/// Go's `msg.ProtoReflect().Descriptor()` gives. Written new.
///
/// # Panics
///
/// When the protocol has no such message.
pub fn message_descriptor(full_name: &str) -> MessageDescriptor {
    descriptor_pool()
        .get_message_by_name(full_name)
        .unwrap_or_else(|| panic!("the protocol has no message {full_name}"))
}

/// The names of an enum's values by number, as Go's generated `<Enum>_name` map has them
/// (`ClientInfo_SDK_name` is `enum_value_names("livekit.ClientInfo.SDK")`); empty for an
/// enum the protocol does not have. Written new.
pub fn enum_value_names(full_name: &str) -> HashMap<i32, String> {
    let Some(e) = descriptor_pool().get_enum_by_name(full_name) else {
        return HashMap::new();
    };
    e.values()
        .map(|v| (v.number(), v.name().to_string()))
        .collect()
}

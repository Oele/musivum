// Ported from LiveKit, pkg/rtc/participant_data_on_behalf_test.go at v1.14.0.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. It is attached to participant.rs, beside
// participant_internal_test.rs, whose `new_participant_for_test` it uses (the two are one
// package in Go). The test cases are a table of a struct, as upstream; a `t.Run` is an
// iteration that names its case in the messages of its assertions. `p.grants.Store` is a
// write of the participant's grants.

use super::participant_internal_test::new_participant_for_test;
use super::*;
use crate::rtc::types::FakeLocalParticipantListener;
use crate::testutils::fakes;

struct TestCase {
    name: &'static str,
    agent: bool,
    hidden: bool,
    packet: livekit::DataPacket,
    expected_identity: &'static str,
    expected_on_behalf_of: &'static str,
    expected_sender: &'static str,
    expected_generated: bool,
}

impl Default for TestCase {
    fn default() -> Self {
        TestCase {
            name: "",
            agent: false,
            hidden: false,
            packet: livekit::DataPacket::default(),
            expected_identity: "",
            expected_on_behalf_of: "",
            expected_sender: "",
            expected_generated: false,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_data_packet_on_behalf_of() {
    use livekit::data_packet::Value;
    use livekit::data_stream;

    let text_header = || {
        Value::StreamHeader(data_stream::Header {
            stream_id: "s1".to_string(),
            content_header: Some(data_stream::header::ContentHeader::TextHeader(
                data_stream::TextHeader::default(),
            )),
            ..Default::default()
        })
    };
    let byte_header = || {
        Value::StreamHeader(data_stream::Header {
            stream_id: "s1".to_string(),
            content_header: Some(data_stream::header::ContentHeader::ByteHeader(
                data_stream::ByteHeader::default(),
            )),
            ..Default::default()
        })
    };
    let chunk = || {
        Value::StreamChunk(data_stream::Chunk {
            stream_id: "s1".to_string(),
            ..Default::default()
        })
    };
    let trailer = || {
        Value::StreamTrailer(data_stream::Trailer {
            stream_id: "s1".to_string(),
            ..Default::default()
        })
    };
    let encrypted = || {
        Value::EncryptedPacket(livekit::EncryptedPacket {
            encrypted_value: vec![1, 2, 3],
            ..Default::default()
        })
    };
    let chat_message = || {
        Value::ChatMessage(livekit::ChatMessage {
            id: "m1".to_string(),
            ..Default::default()
        })
    };
    let user_packet = || {
        #[allow(deprecated)]
        Value::User(livekit::UserPacket {
            payload: b"hi".to_vec(),
            ..Default::default()
        })
    };
    let rpc_request = || {
        Value::RpcRequest(livekit::RpcRequest {
            id: "r1".to_string(),
            method: "m".to_string(),
            ..Default::default()
        })
    };
    let packet = |participant_identity: &str, value: Value| livekit::DataPacket {
        participant_identity: participant_identity.to_string(),
        value: Some(value),
        ..Default::default()
    };
    // a client forging the fields as if an agent sent the packet on someone else's behalf
    let forge = |mut dp: livekit::DataPacket| {
        dp.data_stream_on_behalf_of_identity = "forged-on-behalf-of".to_string();
        dp.data_stream_actual_sender_identity = "forged-sender".to_string();
        dp
    };
    // naming the participant only in data_stream_on_behalf_of_identity, with participant_identity empty
    let on_behalf_only = |mut dp: livekit::DataPacket| {
        dp.data_stream_on_behalf_of_identity = "user".to_string();
        dp.data_stream_actual_sender_identity = "forged-sender".to_string();
        dp
    };

    let test_cases = vec![
        TestCase {
            name: "agent text stream header on behalf of another participant",
            agent: true,
            packet: forge(packet("user", text_header())),
            expected_identity: "user",
            expected_on_behalf_of: "user",
            expected_sender: "sender",
            expected_generated: true,
            ..Default::default()
        },
        TestCase {
            name: "agent chat message on behalf of another participant",
            agent: true,
            packet: forge(packet("user", chat_message())),
            expected_identity: "user",
            expected_on_behalf_of: "user",
            expected_sender: "sender",
            expected_generated: true,
            ..Default::default()
        },
        TestCase {
            name: "agent encrypted packet on behalf of another participant keeps the agent identity",
            agent: true,
            packet: forge(packet("user", encrypted())),
            expected_identity: "sender",
            expected_on_behalf_of: "user",
            expected_sender: "sender",
            ..Default::default()
        },
        TestCase {
            name: "hidden agent text stream header on behalf of another participant",
            agent: true,
            hidden: true,
            packet: packet("user", text_header()),
            expected_identity: "user",
            expected_on_behalf_of: "user",
            expected_sender: "",
            expected_generated: true,
        },
        TestCase {
            name: "hidden agent encrypted packet on behalf of another participant",
            agent: true,
            hidden: true,
            packet: packet("user", encrypted()),
            expected_identity: "",
            expected_on_behalf_of: "user",
            expected_sender: "",
            ..Default::default()
        },
        TestCase {
            name: "agent byte stream header cannot be sent on behalf of another participant",
            agent: true,
            packet: forge(packet("user", byte_header())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent stream chunk cannot be sent on behalf of another participant",
            agent: true,
            packet: forge(packet("user", chunk())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent stream trailer cannot be sent on behalf of another participant",
            agent: true,
            packet: forge(packet("user", trailer())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent user packet cannot be sent on behalf of another participant",
            agent: true,
            packet: forge(packet("user", user_packet())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent text stream header under its own identity",
            agent: true,
            packet: forge(packet("sender", text_header())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent encrypted packet without an identity",
            agent: true,
            packet: packet("", encrypted()),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent text stream header naming the participant only in on_behalf_of",
            agent: true,
            packet: on_behalf_only(packet("", text_header())),
            expected_identity: "user",
            expected_on_behalf_of: "user",
            expected_sender: "sender",
            expected_generated: true,
            ..Default::default()
        },
        TestCase {
            name: "agent chat message naming the participant only in on_behalf_of",
            agent: true,
            packet: on_behalf_only(packet("", chat_message())),
            expected_identity: "user",
            expected_on_behalf_of: "user",
            expected_sender: "sender",
            expected_generated: true,
            ..Default::default()
        },
        TestCase {
            name: "agent encrypted packet naming the participant only in on_behalf_of",
            agent: true,
            packet: on_behalf_only(packet("", encrypted())),
            expected_identity: "sender",
            expected_on_behalf_of: "user",
            expected_sender: "sender",
            ..Default::default()
        },
        TestCase {
            name: "hidden agent text stream header naming the participant only in on_behalf_of",
            agent: true,
            hidden: true,
            packet: on_behalf_only(packet("", text_header())),
            expected_identity: "user",
            expected_on_behalf_of: "user",
            expected_sender: "",
            expected_generated: true,
        },
        TestCase {
            name: "agent byte stream header cannot be sent on behalf via on_behalf_of",
            agent: true,
            packet: on_behalf_only(packet("", byte_header())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent stream chunk cannot be sent on behalf via on_behalf_of",
            agent: true,
            packet: on_behalf_only(packet("", chunk())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent naming itself in on_behalf_of is not sent on behalf",
            agent: true,
            packet: livekit::DataPacket {
                data_stream_on_behalf_of_identity: "sender".to_string(),
                value: Some(text_header()),
                ..Default::default()
            },
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "agent participant_identity takes precedence over on_behalf_of",
            agent: true,
            packet: forge(packet("user", text_header())),
            expected_identity: "user",
            expected_on_behalf_of: "user",
            expected_sender: "sender",
            expected_generated: true,
            ..Default::default()
        },
        TestCase {
            name: "regular participant cannot claim another identity via on_behalf_of",
            packet: on_behalf_only(packet("", text_header())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "regular participant text stream header cannot claim another identity",
            packet: forge(packet("user", text_header())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "regular participant chat message cannot claim another identity",
            packet: forge(packet("user", chat_message())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "regular participant encrypted packet cannot claim another identity",
            packet: forge(packet("user", encrypted())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "regular participant rpc request",
            packet: forge(packet("", rpc_request())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "regular participant stream chunk",
            packet: forge(packet("", chunk())),
            expected_identity: "sender",
            ..Default::default()
        },
        TestCase {
            name: "hidden participant's own packets carry no identity",
            hidden: true,
            packet: forge(packet("user", text_header())),
            expected_identity: "",
            ..Default::default()
        },
    ];

    for tc in test_cases {
        let name = tc.name;
        let p = new_participant_for_test("sender");
        *p.grants.write() = Arc::new(auth::ClaimGrants {
            video: Some(auth::VideoGrant {
                agent: tc.agent,
                hidden: tc.hidden,
                ..Default::default()
            }),
            ..Default::default()
        });

        p.handle_received_data_message(livekit::data_packet::Kind::Reliable, tc.packet);

        let listener = fakes::downcast::<FakeLocalParticipantListener>(p.listener());
        assert_eq!(1, listener.on_data_message_call_count(), "{name}");
        let (_, _, dp) = listener.on_data_message_args_for_call(0);
        assert_eq!(tc.expected_identity, dp.participant_identity, "{name}");
        assert_eq!(
            tc.expected_on_behalf_of, dp.data_stream_on_behalf_of_identity,
            "{name}"
        );
        assert_eq!(
            tc.expected_sender, dp.data_stream_actual_sender_identity,
            "{name}"
        );
        if let Some(Value::StreamHeader(header)) = &dp.value
            && let Some(data_stream::header::ContentHeader::TextHeader(text_header)) =
                &header.content_header
        {
            assert_eq!(tc.expected_generated, text_header.generated, "{name}");
        }
        if let Some(Value::ChatMessage(chat_message)) = &dp.value {
            assert_eq!(tc.expected_generated, chat_message.generated, "{name}");
        }
        let _ = p.close(false, types::ParticipantCloseReason::None, false);
    }
}

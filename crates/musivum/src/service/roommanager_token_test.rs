// Ported from LiveKit, pkg/service/roommanager_token_test.go at v1.14.1.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The original makes a bare `RoomManager` with only its configuration and ICE configuration cache; here it
// is made with `RoomManager::new_local`, as a server makes it, on a node of its own, and
// stopped at the end. Its configuration starts from Musivum's defaults, with what the test
// sets and what of the defaults would differ from Go's zero configuration (the TCP port, the
// STUN servers) set as the original's has it.

use std::collections::HashMap;
use std::sync::Arc;

use super::*;
use crate::config::{Config, TurnServer};
use crate::protocol::auth::{
    ApiKeyTokenVerifier, ClaimGrants, SimpleKeyProvider, VideoGrant, parse_api_token,
};
use crate::protocol::utils::new_default_timed_version_generator;
use crate::routing::{
    LocalNodeImpl, NodeStatsConfig, create_router, new_local_message_bus, new_room_manager_client,
    new_signal_client,
};
use crate::rtc::types::FakeLocalParticipant;
use crate::service::{LocalStore, new_room_allocator};
use crate::telemetry::FakeTelemetryService;
use crate::webrtc::peerconnection::NodeConfig;

// `&RoomManager{config: conf, iceConfigCache: sutils.NewIceConfigCache[iceConfigCacheKey](0)}`
fn new_room_manager(conf: Config) -> Arc<RoomManager> {
    // the node's WebRTC configuration without the TCP port, which is not bound here anyway
    let mut rtc_conf = conf.clone();
    rtc_conf.rtc.rtc_config.tcp_port = 0;
    rtc_conf.rtc.rtc_config.udp_port = Default::default();
    let rtc_conf = Arc::new(rtc::WebRtcConfig::new(&rtc_conf).unwrap());

    let conf = Arc::new(conf);
    let node = LocalNodeImpl::new(Some(&conf)).unwrap();
    let bus = new_local_message_bus();
    let router = create_router(
        node.clone(),
        new_signal_client(node.node_id(), bus.clone()).unwrap(),
        new_room_manager_client(bus.clone(), conf.room.clone()).unwrap(),
        NodeStatsConfig::default(),
    );
    let store = LocalStore::new();
    let ra = new_room_allocator(conf.clone(), store.clone());
    let turn_auth_handler = conf.turn.enabled.then(|| {
        super::super::new_turn_auth_handler(Arc::new(SimpleKeyProvider::new("key", "secret")))
    });
    RoomManager::new_local(
        conf,
        store,
        node,
        router,
        ra,
        Arc::new(FakeTelemetryService::default()),
        new_default_timed_version_generator(),
        turn_auth_handler,
        bus,
        None,
        rtc_conf,
        Node::new(NodeConfig::default()).unwrap(),
    )
    .unwrap()
}

// Go's `&config.Config{}`, as far as the functions under test read it
fn zero_config() -> Config {
    let mut conf = Config::new("", true).unwrap();
    conf.rtc.rtc_config.tcp_port = 0;
    conf.rtc.rtc_config.stun_servers = Vec::new();
    conf.rtc.turn_servers = Vec::new();
    conf.turn.enabled = false;
    conf.turn.tls_port = 0;
    conf
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_token_signing_key() {
    let keys: HashMap<String, String> = [
        ("key1", "secret1-secret1-secret1-secret1-secret1"),
        ("key2", "secret2-secret2-secret2-secret2-secret2"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    let mut conf = zero_config();
    conf.keys = keys.clone();
    let r = new_room_manager(conf);

    let refresh = |api_key: &str| -> ApiKeyTokenVerifier {
        let p = Arc::new(FakeLocalParticipant::default());
        p.api_key_returns(api_key.to_string());
        p.claim_grants_returns(Arc::new(ClaimGrants {
            video: Some(VideoGrant {
                room_join: true,
                ..Default::default()
            }),
            ..Default::default()
        }));
        let lp: Arc<dyn types::LocalParticipant> = p.clone();
        r.refresh_token(&lp).unwrap();
        assert_eq!(1, p.send_refresh_token_call_count());

        let v = parse_api_token(&p.send_refresh_token_args_for_call(0)).unwrap();
        v.verify(&keys[v.api_key()]).unwrap();
        v
    };

    // "join key"
    for api_key in keys.keys() {
        assert_eq!(api_key, refresh(api_key).api_key(), "join key");
    }

    // "unknown key falls back"
    assert!(
        keys.contains_key(refresh("unknown").api_key()),
        "unknown key falls back"
    );

    r.stop();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_get_ice_config_client_preference() {
    use livekit::CandidateProtocol as Cp;
    use livekit::IceCandidateType as Ict;
    let (none, tcp, tls) = (Ict::IctNone, Ict::IctTcp, Ict::IctTls);

    let mut full_conf = zero_config();
    full_conf.rtc.rtc_config.tcp_port = 7881;
    full_conf.turn.enabled = true;
    full_conf.turn.tls_port = 5349;
    full_conf.turn.domain = "turn.example.com".into();
    let mut tcp_only_conf = zero_config();
    tcp_only_conf.rtc.rtc_config.tcp_port = 7881;
    let udp_only_conf = zero_config();

    let full = new_room_manager(full_conf);
    let tcp_only = new_room_manager(tcp_only_conf);
    let udp_only = new_room_manager(udp_only_conf);

    let cases: [(&str, &Arc<RoomManager>, Ict, i32, Ict); 9] = [
        ("no preference", &full, none, Cp::Udp as i32, none),
        ("client tcp", &full, none, Cp::Tcp as i32, tcp),
        ("client tls", &full, none, Cp::Tls as i32, tls),
        (
            "client tls without turns",
            &tcp_only,
            none,
            Cp::Tls as i32,
            tcp,
        ),
        (
            "client tcp without ice/tcp",
            &udp_only,
            none,
            Cp::Tcp as i32,
            none,
        ),
        (
            "client tls without turns or ice/tcp",
            &udp_only,
            none,
            Cp::Tls as i32,
            none,
        ),
        (
            "cached tls beats client tcp",
            &full,
            tls,
            Cp::Tcp as i32,
            tls,
        ),
        (
            "client tls beats cached tcp",
            &full,
            tcp,
            Cp::Tls as i32,
            tls,
        ),
        ("unknown value ignored", &full, none, 7, none),
    ];
    for (name, r, cached, client, want) in cases {
        let p: Arc<dyn types::LocalParticipant> = {
            let p = FakeLocalParticipant::default();
            p.identity_returns("p".into());
            Arc::new(p)
        };
        let key = IceConfigCacheKey {
            room_name: "room".into(),
            participant_identity: "p".into(),
        };
        if cached != none {
            r.ice_config_cache.put(
                key.clone(),
                livekit::IceConfig {
                    preference_subscriber: cached as i32,
                    preference_publisher: cached as i32,
                },
            );
        }

        // `livekit.CandidateProtocol(7)`: a value the enum does not have, which prost keeps
        // as its number; the conversion is the one `ParticipantInit` makes of it
        let client = livekit::CandidateProtocol::try_from(client).unwrap_or_default();
        let ic = r.get_ice_config(&"room".into(), &p, client);
        assert_eq!(want as i32, ic.preference_subscriber, "{name}");
        assert_eq!(want as i32, ic.preference_publisher, "{name}");

        // each case has a cache of its own in the original
        r.ice_config_cache.put(key, livekit::IceConfig::default());
    }

    for r in [full, tcp_only, udp_only] {
        r.stop();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ice_servers_for_participant_tls_only() {
    let mut conf = zero_config();
    conf.rtc.turn_servers = vec![
        TurnServer {
            host: "udp.example.com".into(),
            port: 3478,
            protocol: "udp".into(),
            ..Default::default()
        },
        TurnServer {
            host: "tcp.example.com".into(),
            port: 3478,
            protocol: "tcp".into(),
            ..Default::default()
        },
        TurnServer {
            host: "tls.example.com".into(),
            port: 443,
            protocol: "tls".into(),
            ..Default::default()
        },
    ];
    let r = new_room_manager(conf);
    let p: Arc<dyn types::LocalParticipant> = {
        let p = FakeLocalParticipant::default();
        p.id_returns("PA_test".into());
        Arc::new(p)
    };

    let urls = |tls_only: bool| -> Vec<String> {
        r.ice_servers_for_participant("key", &"room".into(), &p, tls_only)
            .into_iter()
            .flat_map(|s| s.urls)
            .collect()
    };

    assert_eq!(
        vec![
            "turn:udp.example.com:3478?transport=udp",
            "turn:tcp.example.com:3478?transport=tcp",
            "turns:tls.example.com:443?transport=tcp",
        ],
        urls(false)
    );
    assert_eq!(vec!["turns:tls.example.com:443?transport=tcp"], urls(true));

    r.stop();
}

// New: the clients are told of the node's own STUN server where upstream names its default
// ones, and nowhere else.
#[tokio::test(flavor = "multi_thread")]
async fn own_stun_server_stands_in_for_the_default_ones() {
    let p: Arc<dyn types::LocalParticipant> = {
        let p = FakeLocalParticipant::default();
        p.id_returns("PA_test".into());
        Arc::new(p)
    };
    let urls = |r: &RoomManager| -> Vec<String> {
        r.ice_servers_for_participant("key", &"room".into(), &p, false)
            .into_iter()
            .flat_map(|s| s.urls)
            .collect()
    };

    let r = new_room_manager(zero_config());
    assert_eq!(
        vec![
            "stun:global.stun.twilio.com:3478",
            "stun:stun.l.google.com:19302",
            "stun:stun1.l.google.com:19302",
        ],
        urls(&r)
    );
    r.serve_own_stun();
    r.serve_own_stun();
    let own = r.node.candidates()[0];
    assert_eq!(vec![format!("stun:{own}")], urls(&r));
    r.stop();

    let mut conf = zero_config();
    conf.rtc.rtc_config.stun_servers = vec!["stun.example.com:3478".into()];
    let r = new_room_manager(conf);
    r.serve_own_stun();
    assert_eq!(vec!["stun:stun.example.com:3478"], urls(&r));
    r.stop();
}

#[test]
fn own_stun_servers_are_one_of_each_family_and_public_if_possible() {
    let own = |addresses: &[&str]| {
        super::own_stun_servers(addresses.iter().map(|a| a.parse().unwrap()).collect())
    };
    assert_eq!(
        vec!["203.0.113.7:50000", "[2001:db8::7]:50001"],
        own(&[
            "10.0.0.5:50000",
            "[fd00::5]:50001",
            "203.0.113.7:50000",
            "[2001:db8::7]:50001",
            "203.0.113.8:50000",
        ])
    );
    assert_eq!(
        vec!["10.0.0.5:50000"],
        own(&["10.0.0.5:50000", "10.0.0.6:50000"])
    );
    assert_eq!(Vec::<String>::new(), own(&[]));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resume_ice_uses_learned_fallback() {
    let mut conf = zero_config();
    conf.rtc.turn_servers = vec![
        TurnServer {
            host: "udp.example.com".into(),
            port: 3478,
            protocol: "udp".into(),
            ..Default::default()
        },
        TurnServer {
            host: "tls.example.com".into(),
            port: 443,
            protocol: "tls".into(),
            ..Default::default()
        },
    ];
    let r = new_room_manager(conf);
    let fp = Arc::new(FakeLocalParticipant::default());
    fp.identity_returns("p".into());
    fp.id_returns("PA_test".into());
    let p: Arc<dyn types::LocalParticipant> = fp.clone();

    let urls = |ice_servers: Vec<livekit::IceServer>| -> Vec<String> {
        ice_servers.into_iter().flat_map(|s| s.urls).collect()
    };

    let (ice_config, ice_servers) =
        r.resume_ice(&"room".into(), &p, "key", livekit::CandidateProtocol::Udp);
    assert_eq!(
        livekit::IceCandidateType::IctNone as i32,
        ice_config.preference_subscriber
    );
    assert_eq!(
        vec![
            "turn:udp.example.com:3478?transport=udp",
            "turns:tls.example.com:443?transport=tcp",
        ],
        urls(ice_servers)
    );

    // the participant reports a TLS fallback that it learned from a failure
    let tls = livekit::IceConfig {
        preference_subscriber: livekit::IceCandidateType::IctTls as i32,
        preference_publisher: livekit::IceCandidateType::IctTls as i32,
    };
    r.ice_config_cache.put(
        IceConfigCacheKey {
            room_name: "room".into(),
            participant_identity: "p".into(),
        },
        tls,
    );

    let (ice_config, ice_servers) =
        r.resume_ice(&"room".into(), &p, "key", livekit::CandidateProtocol::Udp);
    assert_eq!(tls, ice_config);
    assert_eq!(Some(tls), fp.set_ice_config_args_for_call(1));
    assert_eq!(
        vec!["turns:tls.example.com:443?transport=tcp"],
        urls(ice_servers)
    );

    r.stop();
}

#[test]
fn test_resume_candidate_protocol() {
    let (udp, tcp, tls) = (
        livekit::CandidateProtocol::Udp,
        livekit::CandidateProtocol::Tcp,
        livekit::CandidateProtocol::Tls,
    );
    assert_eq!(
        tls,
        resume_candidate_protocol(udp, tls),
        "no preference on resume keeps join"
    );
    assert_eq!(
        tcp,
        resume_candidate_protocol(tcp, tls),
        "tcp on resume replaces tls from join"
    );
    assert_eq!(
        tls,
        resume_candidate_protocol(tls, udp),
        "tls on resume replaces no preference"
    );
    assert_eq!(udp, resume_candidate_protocol(udp, udp));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resume_unsupported_preference_keeps_join() {
    // TURN/TLS configured, ICE/TCP off
    let mut conf = zero_config();
    conf.turn.enabled = true;
    conf.turn.tls_port = 5349;
    let r = new_room_manager(conf);
    let p: Arc<dyn types::LocalParticipant> = {
        let p = FakeLocalParticipant::default();
        p.identity_returns("p".into());
        Arc::new(p)
    };

    let cp = resume_candidate_protocol(
        r.supported_candidate_protocol(livekit::CandidateProtocol::Tcp),
        livekit::CandidateProtocol::Tls,
    );
    assert_eq!(
        livekit::IceCandidateType::IctTls as i32,
        r.get_ice_config(&"room".into(), &p, cp)
            .preference_subscriber
    );

    r.stop();
}

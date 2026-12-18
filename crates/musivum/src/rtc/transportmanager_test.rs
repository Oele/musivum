// Ported from LiveKit, pkg/rtc/transportmanager_test.go at v1.14.0, which upstream added after
// v1.13.11; the tests after "New for Musivum from here on." are Musivum's own, from the time
// the original had no test of transportmanager.go.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. Where the original takes the manager of a participant
// for the test (`newParticipantForTestWithOpts`) and changes its params, the manager is made
// with those params (`manager_for_fallback`); a `TCPMuxListener` in the configuration is a
// node with a TCP listener. A transport's connection type follows its selected pair here, so
// the tests select a pair of that protocol (`set_connection_type`). The transport's fields
// the original reads and sets are reached through accessors for the tests
// (`test_connection_details` and the others, in transport_impl.rs). `handleICEExchange` and
// `connectTransports` of transport_test.go are written out in
// `test_migrated_reliable_data_channel_is_ordered`, and the manager it makes with a struct
// literal has Go's zero values written out. That test is ignored: `rtc` reports no open for a
// negotiated data channel made once the SCTP association is up (said at the test), so the
// server's channels never open there.
//
// Musivum's own tests run a manager on real transports over the loopback interface, against
// a client side made of the same transports (each on a node of its own, as in
// transport_test.rs, whose helpers are private to transport_impl.rs and are written out
// again here).
//
// The expected values of the fallback decisions are what the Go original printed for the
// same inputs: a test file of its own (not kept in the repository) laid over `pkg/rtc` with
// `go test -overlay` made the three managers of `test_fallback_decisions_as_the_original`
// with the same params in the single-connection mode, set their publisher's connection type
// to UDP (as a connection over the loopback interface has it here), and for each row set
// the manager's fields as `run_failed_rows` and `run_loss_rows` do, ran
// `handleConnectionFailed` or `onMediaLossUpdate` of v1.13.11 and printed the fields
// after. Each row carries the name of its line of that output. For v1.14.0 the failure is
// reported for the UDP pair (`failed`), group A's node has a TCP listener (since
// livekit/livekit#5268 ICE/TCP is chosen only on a node that offers it), and rows a3, a4,
// a11 and b2, which v1.14.0 decides otherwise, were changed by hand from its code (said at
// each); `test_short_failure_fallback` has the same decisions as the original's cases.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration as StdDuration;

use parking_lot::Mutex;

use super::*;
use crate::rtc::transport::{FakeHandler, Handler};
use crate::rtc::types::{FakeParticipantTelemetryListener, ParticipantTelemetryListener};
use crate::testutils::eventually_async;
use crate::webrtc::peerconnection::{
    IceCandidate, IceCandidatePair, IceCandidateType, IceProtocol, NodeConfig,
};

const SECOND: StdDuration = StdDuration::from_secs(1);
const TEN_MS: StdDuration = StdDuration::from_millis(10);

const ICT_NONE: i32 = livekit::IceCandidateType::IctNone as i32;
const ICT_TCP: i32 = livekit::IceCandidateType::IctTcp as i32;
const ICT_TLS: i32 = livekit::IceCandidateType::IctTls as i32;

// `&WebRTCConfig{}` of transport_test.rs: a configuration with nothing set that the transport
// reads.
fn web_rtc_config() -> Arc<WebRtcConfig> {
    static CONFIG: LazyLock<Arc<WebRtcConfig>> = LazyLock::new(|| {
        let mut conf = config::Config::new("", true).unwrap();
        conf.rtc.rtc_config.tcp_port = 0;
        let mut c = WebRtcConfig::new(&conf).unwrap();
        c.web_rtc_config.setting_engine = Default::default();
        c.web_rtc_config.ice_servers = Vec::new();
        c.web_rtc_config.nat_1to1_ips = Vec::new();
        c.web_rtc_config.use_mdns = false;
        c.buffer_factory = None;
        Arc::new(c)
    });
    CONFIG.clone()
}

fn new_node() -> Node {
    Node::new(NodeConfig::default()).unwrap()
}

// A node that offers ICE/TCP, as one with `rtc.tcp_port` (upstream: a `TCPMuxListener` in
// the configuration), on a port of the system's choosing.
fn new_node_with_tcp() -> Node {
    Node::new_with_tcp(NodeConfig::default(), 0).unwrap()
}

// A transport of the client side, with Go's zero values where nothing is said.
fn client_params(
    handler: &Arc<FakeHandler>,
    transport: livekit::SignalTarget,
    is_offerer: bool,
) -> TransportParams {
    TransportParams {
        handler: handler.clone(),
        protocol_version: Default::default(),
        config: web_rtc_config(),
        twcc: None,
        direction_config: Default::default(),
        congestion_control_config: Default::default(),
        enabled_publish_codecs: Vec::new(),
        enabled_subscribe_codecs: Vec::new(),
        logger: Default::default(),
        transport,
        sim_tracks: HashMap::new(),
        client_info: Default::default(),
        is_offerer,
        is_send_side: false,
        migration: false,
        allow_playout_delay: false,
        use_one_shot_signalling_mode: false,
        exclude_ipv6_local_candidates: false,
        fire_on_track_by_sdp: false,
        data_channel_max_buffered_amount: 0,
        datachannel_slow_threshold: 0,
        datachannel_lossy_target_latency: Duration::ZERO,
        datachannel_data_track_target_latency: Duration::ZERO,
        datachannel_max_receiver_buffer_size: 0,
        enable_data_tracks: false,
        enable_warp: false,
        buffer_factory_overflow_once: None,
        node: new_node(),
    }
}

// The manager's params, Go's zero values where nothing is said.
fn manager_params(
    publisher_handler: &Arc<FakeHandler>,
    subscriber_handler: &Arc<FakeHandler>,
) -> TransportManagerParams {
    TransportManagerParams {
        subscriber_as_primary: false,
        use_single_peer_connection: false,
        config: web_rtc_config(),
        twcc: None,
        protocol_version: Default::default(),
        congestion_control_config: Default::default(),
        enabled_subscribe_codecs: Vec::new(),
        enabled_publish_codecs: Vec::new(),
        sim_tracks: HashMap::new(),
        client_info: Default::default(),
        migration: false,
        allow_tcp_fallback: false,
        tcp_fallback_rtt_threshold: 0,
        allow_udp_unstable_fallback: false,
        turns_enabled: false,
        allow_playout_delay: false,
        data_channel_max_buffered_amount: 0,
        datachannel_slow_threshold: 0,
        datachannel_lossy_target_latency: Duration::ZERO,
        datachannel_data_track_target_latency: Duration::ZERO,
        logger: Default::default(),
        publisher_handler: publisher_handler.clone(),
        subscriber_handler: subscriber_handler.clone(),
        data_channel_stats: BytesTrackStats::new(
            "",
            &"TR_data".into(),
            &"PA_1".into(),
            || {
                let l: Arc<dyn ParticipantTelemetryListener> =
                    Arc::new(FakeParticipantTelemetryListener::default());
                l
            },
            None,
        ),
        use_one_shot_signalling_mode: false,
        fire_on_track_by_sdp: false,
        enable_data_tracks: false,
        exclude_ipv6_local_candidates: false,
        enable_warp: false,
        node: new_node(),
    }
}

fn client_info(sdk: livekit::client_info::Sdk) -> ClientInfo {
    ClientInfo {
        client_info: Some(Arc::new(livekit::ClientInfo {
            sdk: sdk as i32,
            ..Default::default()
        })),
    }
}

// What the client's publisher creates before its first offer, as LiveKit's SDKs do: the two
// channels, in band, or negotiated with the ids of protocol 18 for a single connection.
fn create_client_data_channels(client: &PcTransport, negotiated: bool) {
    let id = |id: livekit::NegotiatedDataChannelId| negotiated.then_some(id as i32 as u16);
    client
        .create_data_channel(
            RELIABLE_DATA_CHANNEL,
            Some(DataChannelInit {
                ordered: Some(true),
                negotiated: Some(negotiated),
                id: id(livekit::NegotiatedDataChannelId::NdciReliable),
                ..Default::default()
            }),
        )
        .unwrap();
    client
        .create_data_channel(
            LOSSY_DATA_CHANNEL,
            Some(DataChannelInit {
                ordered: Some(false),
                max_retransmits: Some(0),
                negotiated: Some(negotiated),
                id: id(livekit::NegotiatedDataChannelId::NdciLossy),
                ..Default::default()
            }),
        )
        .unwrap();
}

// Candidates of one side handed to a transport of the other.
fn send_candidates_to(handler: &Arc<FakeHandler>, to: &Arc<PcTransport>) {
    let to = Arc::downgrade(to);
    handler.on_ice_candidate_calls(move |candidate, _target| {
        if let (Some(candidate), Some(to)) = (candidate, to.upgrade()) {
            to.add_ice_candidate(candidate.to_json().unwrap());
        }
        Ok(())
    });
}

// Candidates of the client handed to the manager with their target.
fn send_candidates_to_manager(handler: &Arc<FakeHandler>, to: &Arc<TransportManager>) {
    let to = Arc::downgrade(to);
    handler.on_ice_candidate_calls(move |candidate, target| {
        if let (Some(candidate), Some(to)) = (candidate, to.upgrade()) {
            to.add_ice_candidate(candidate.to_json().unwrap(), target);
        }
        Ok(())
    });
}

// The client's offers go to the manager (`HandleOffer`, pended while `pend` is set), the
// publisher's answers come back to the client through the participant's publisher handler.
fn route_publisher_negotiation(
    manager: &Arc<TransportManager>,
    publisher_handler: &Arc<FakeHandler>,
    client: &Arc<PcTransport>,
    client_handler: &Arc<FakeHandler>,
    pend: &Arc<AtomicBool>,
) {
    client_handler.on_offer_calls({
        let manager = Arc::downgrade(manager);
        let pend = pend.clone();
        move |offer, offer_id, _mid_to_track_id| {
            if let Some(manager) = manager.upgrade() {
                manager.handle_offer(offer, offer_id, pend.load(Ordering::SeqCst))?;
            }
            Ok(())
        }
    });
    publisher_handler.on_answer_calls({
        let client = Arc::downgrade(client);
        move |answer, answer_id, _mid_to_track_id| {
            if let Some(client) = client.upgrade() {
                let _ = client.handle_remote_description(answer, answer_id);
            }
            Ok(())
        }
    });
    send_candidates_to(publisher_handler, client);
    send_candidates_to_manager(client_handler, manager);
}

async fn until_fully_established(handlers: &[&Arc<FakeHandler>]) {
    // "transports did not become fully established"
    eventually_async(
        || {
            handlers
                .iter()
                .all(|h| h.on_fully_established_call_count() > 0)
        },
        10 * SECOND,
        TEN_MS,
    )
    .await;
}

// A manager in the single-connection mode with its client, connected.
struct SingleConnection {
    manager: Arc<TransportManager>,
    publisher_handler: Arc<FakeHandler>,
    subscriber_handler: Arc<FakeHandler>,
    client: Arc<PcTransport>,
    client_handler: Arc<FakeHandler>,
    // each change with whether it was learned
    ice_configs: Arc<Mutex<Vec<(livekit::IceConfig, bool)>>>,
}

impl SingleConnection {
    async fn connect(change: impl FnOnce(&mut TransportManagerParams)) -> SingleConnection {
        let publisher_handler = Arc::new(FakeHandler::default());
        let subscriber_handler = Arc::new(FakeHandler::default());
        let mut params = manager_params(&publisher_handler, &subscriber_handler);
        params.use_single_peer_connection = true;
        params.protocol_version = types::ProtocolVersion(18);
        change(&mut params);
        let (publish_codecs, subscribe_codecs) = (
            params.enabled_publish_codecs.clone(),
            params.enabled_subscribe_codecs.clone(),
        );
        let manager = TransportManager::new(params).unwrap();
        let ice_configs = Arc::new(Mutex::new(Vec::new()));
        manager.on_ice_config_changed(Box::new({
            let ice_configs = ice_configs.clone();
            move |ice_config, learned| ice_configs.lock().push((*ice_config, learned))
        }));

        let client_handler = Arc::new(FakeHandler::default());
        // the client can send what the manager receives, and receive what it sends
        let mut client_params =
            client_params(&client_handler, livekit::SignalTarget::Publisher, true);
        client_params.enabled_publish_codecs = subscribe_codecs;
        client_params.enabled_subscribe_codecs = publish_codecs;
        let client = PcTransport::new(client_params).unwrap();
        create_client_data_channels(&client, true);
        route_publisher_negotiation(
            &manager,
            &publisher_handler,
            &client,
            &client_handler,
            &Arc::new(AtomicBool::new(false)),
        );

        client.negotiate(true);
        until_fully_established(&[&publisher_handler, &client_handler]).await;

        SingleConnection {
            manager,
            publisher_handler,
            subscriber_handler,
            client,
            client_handler,
            ice_configs,
        }
    }

    fn close(&self) {
        self.client.close();
        self.manager.close();
    }
}

// `newParticipantForTestWithOpts` with protocol 17 and a JS client 2.15.2, whose manager's
// params the original's tests then change: here a manager in the two-connection mode, made
// with those params.
fn manager_for_fallback(
    handler: &Arc<FakeHandler>,
    change: impl FnOnce(&mut TransportManagerParams),
) -> Arc<TransportManager> {
    let mut params = manager_params(handler, handler);
    params.protocol_version = types::ProtocolVersion(17);
    params.client_info = ClientInfo {
        client_info: Some(Arc::new(livekit::ClientInfo {
            sdk: livekit::client_info::Sdk::Js as i32,
            version: "2.15.2".to_string(),
            ..Default::default()
        })),
    };
    change(&mut params);
    TransportManager::new(params).unwrap()
}

// `pc.connectionDetails.Type = typ`: the type follows the selected pair here, so a pair of
// that protocol is selected, or there is none.
pub(in crate::rtc) fn set_connection_type(pc: &PcTransport, typ: types::IceConnectionType) {
    let details = pc.test_connection_details();
    details.clear();
    let protocol = match typ {
        types::IceConnectionType::Unknown => return,
        types::IceConnectionType::Udp => IceProtocol::Udp,
        types::IceConnectionType::Tcp => IceProtocol::Tcp,
        types::IceConnectionType::Turn => unreachable!("not used"),
    };
    let candidate = IceCandidate {
        address: "127.0.0.1".to_string(),
        port: 9,
        protocol,
        typ: IceCandidateType::Host,
        ..Default::default()
    };
    details.add_local_candidate(&candidate, false, false);
    details.set_selected_pair(&IceCandidatePair::new(candidate.clone(), candidate));
    assert_eq!(typ, pc.get_ice_connection_type());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_short_failure_fallback() {
    const NONE: i32 = ICT_NONE;
    const TCP: i32 = ICT_TCP;
    const TLS: i32 = ICT_TLS;

    const UNKNOWN: types::IceConnectionType = types::IceConnectionType::Unknown;
    const UDP_PAIR: types::IceConnectionType = types::IceConnectionType::Udp;
    const TCP_PAIR: types::IceConnectionType = types::IceConnectionType::Tcp;

    struct Case {
        name: &'static str,
        tcp_listener: bool,
        turns: bool,
        publisher: types::IceConnectionType,
        subscriber: types::IceConnectionType,
        // connection type of the transport that failed
        failed: types::IceConnectionType,
        // the failure came soon after the transport connected, or from the TCP connect timer
        short: bool,
        current: i32,
        expected: i32,
    }
    #[rustfmt::skip]
    let cases = [
        Case { name: "UDP failed, node offers ICE/TCP", tcp_listener: true, turns: true, publisher: UDP_PAIR, subscriber: UDP_PAIR, failed: UDP_PAIR, short: true, current: NONE, expected: TCP },
        Case { name: "UDP failed, no ICE/TCP, TURN/TLS on", tcp_listener: false, turns: true, publisher: UDP_PAIR, subscriber: UDP_PAIR, failed: UDP_PAIR, short: true, current: NONE, expected: TLS },
        Case { name: "UDP failed, no ICE/TCP, no TURN/TLS", tcp_listener: false, turns: false, publisher: UDP_PAIR, subscriber: UDP_PAIR, failed: UDP_PAIR, short: true, current: NONE, expected: NONE },
        Case { name: "TCP failed, TURN/TLS on", tcp_listener: true, turns: true, publisher: TCP_PAIR, subscriber: TCP_PAIR, failed: TCP_PAIR, short: true, current: TCP, expected: TLS },
        Case { name: "TCP failed, no TURN/TLS", tcp_listener: true, turns: false, publisher: TCP_PAIR, subscriber: TCP_PAIR, failed: TCP_PAIR, short: true, current: TCP, expected: TCP },
        Case { name: "TCP never connected, TCP connect timer", tcp_listener: true, turns: true, publisher: UNKNOWN, subscriber: UNKNOWN, failed: UNKNOWN, short: true, current: TCP, expected: TLS },
        Case { name: "TCP never connected, ICE failure", tcp_listener: true, turns: true, publisher: UNKNOWN, subscriber: UNKNOWN, failed: UNKNOWN, short: false, current: TCP, expected: TLS },
        Case { name: "TCP never connected, no TURN/TLS", tcp_listener: true, turns: false, publisher: UNKNOWN, subscriber: UNKNOWN, failed: UNKNOWN, short: false, current: TCP, expected: NONE },
        Case { name: "nothing connected, no preference", tcp_listener: true, turns: true, publisher: UNKNOWN, subscriber: UNKNOWN, failed: UNKNOWN, short: false, current: NONE, expected: NONE },
        Case { name: "TURN/TLS never connected", tcp_listener: true, turns: true, publisher: UNKNOWN, subscriber: UNKNOWN, failed: UNKNOWN, short: false, current: TLS, expected: NONE },
        // the subscriber restarted in TCP mode, the publisher still has the UDP pair from before the preference
        Case { name: "TCP restart never connected, other transport on UDP", tcp_listener: true, turns: true, publisher: UDP_PAIR, subscriber: UNKNOWN, failed: UNKNOWN, short: false, current: TCP, expected: TLS },
        Case { name: "TCP restart never connected, other transport on UDP, no TURN/TLS", tcp_listener: true, turns: false, publisher: UDP_PAIR, subscriber: UNKNOWN, failed: UNKNOWN, short: false, current: TCP, expected: NONE },
        Case { name: "old UDP pair failed after a TCP preference", tcp_listener: true, turns: true, publisher: UDP_PAIR, subscriber: UNKNOWN, failed: UDP_PAIR, short: true, current: TCP, expected: TCP },
        Case { name: "old UDP pair failed after a TLS preference", tcp_listener: false, turns: true, publisher: UDP_PAIR, subscriber: UNKNOWN, failed: UDP_PAIR, short: true, current: TLS, expected: TLS },
    ];
    for c in &cases {
        let handler = Arc::new(FakeHandler::default());
        let tm = manager_for_fallback(&handler, |p| {
            p.allow_tcp_fallback = true;
            p.turns_enabled = c.turns;
            if c.tcp_listener {
                p.node = new_node_with_tcp();
            }
        });
        set_connection_type(&tm.publisher, c.publisher);
        set_connection_type(tm.subscriber.as_ref().unwrap(), c.subscriber);
        tm.update_last_seen_signal();
        tm.set_signal_source_valid(true);
        tm.set_ice_config(Some(&livekit::IceConfig {
            preference_subscriber: c.current,
            preference_publisher: c.current,
        }));

        tm.handle_connection_failed(c.short, c.failed);
        assert_eq!(
            c.expected,
            tm.get_ice_config().unwrap().preference_subscriber,
            "{}",
            c.name
        );
        tm.close();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_client_reconnect_fallback() {
    let tcp = ICT_TCP;
    let tls = ICT_TLS;
    // the subscriber restarted in TCP mode and did not connect, the publisher has the UDP pair from before
    let setup = || {
        let handler = Arc::new(FakeHandler::default());
        let tm = manager_for_fallback(&handler, |p| {
            p.allow_tcp_fallback = true;
            p.turns_enabled = true;
            p.node = new_node_with_tcp();
        });
        set_connection_type(&tm.publisher, types::IceConnectionType::Udp);
        set_connection_type(
            tm.subscriber.as_ref().unwrap(),
            types::IceConnectionType::Unknown,
        );
        for pc in [&tm.publisher, tm.subscriber.as_ref().unwrap()] {
            pc.test_set_ice_first_connected_at(time::now());
        }
        tm.update_last_seen_signal();
        tm.set_signal_source_valid(true);
        tm.set_ice_config(Some(&livekit::IceConfig {
            preference_subscriber: tcp,
            preference_publisher: tcp,
        }));
        tm
    };

    {
        // "report for the old UDP pair keeps the preference"
        let tm = setup();
        tm.handle_client_reconnect(livekit::ReconnectReason::RrPublisherFailed);
        assert_eq!(tcp, tm.get_ice_config().unwrap().preference_subscriber);
        tm.close();
    }

    {
        // "report for the transport that did not connect in TCP mode"
        let tm = setup();
        tm.handle_client_reconnect(livekit::ReconnectReason::RrSubscriberFailed);
        assert_eq!(tls, tm.get_ice_config().unwrap().preference_subscriber);
        tm.close();
    }

    {
        // "report after the server chose a fallback for the same failure"
        let tm = setup();
        tm.handle_connection_failed(false, types::IceConnectionType::Unknown);
        assert_eq!(tls, tm.get_ice_config().unwrap().preference_subscriber);

        tm.handle_client_reconnect(livekit::ReconnectReason::RrSubscriberFailed);
        assert_eq!(tls, tm.get_ice_config().unwrap().preference_subscriber);
        tm.close();
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "rtc does not report the open of a negotiated data channel made after the SCTP \
            association is up (create_data_channel opens it at once and queues no OnOpen, \
            where pion calls OnOpen): the server's channels never open"]
async fn test_migrated_reliable_data_channel_is_ordered() {
    let client_handler = Arc::new(FakeHandler::default());
    let client = PcTransport::new(client_params(
        &client_handler,
        livekit::SignalTarget::Publisher,
        true,
    ))
    .unwrap();

    let server_handler = Arc::new(FakeHandler::default());
    let server = PcTransport::new(client_params(
        &server_handler,
        livekit::SignalTarget::Publisher,
        false,
    ))
    .unwrap();

    let negotiated = true;
    let (lossy_id, reliable_id) = (1u16, 0u16);
    let (ordered, unordered) = (true, false);
    let retransmits = 0u16;
    client
        .test_pc()
        .create_data_channel(
            LOSSY_DATA_CHANNEL,
            Some(DataChannelInit {
                negotiated: Some(negotiated),
                id: Some(lossy_id),
                ordered: Some(unordered),
                max_retransmits: Some(retransmits),
                ..Default::default()
            }),
        )
        .unwrap();
    client
        .test_pc()
        .create_data_channel(
            RELIABLE_DATA_CHANNEL,
            Some(DataChannelInit {
                negotiated: Some(negotiated),
                id: Some(reliable_id),
                ordered: Some(ordered),
                ..Default::default()
            }),
        )
        .unwrap();

    // `handleICEExchange` and `connectTransports` of transport_test.go
    send_candidates_to(&client_handler, &server);
    send_candidates_to(&server_handler, &client);
    client_handler.on_offer_calls({
        let server = Arc::downgrade(&server);
        move |offer, offer_id, _mid_to_track_id| {
            if let Some(server) = server.upgrade() {
                let _ = server.handle_remote_description(offer, offer_id);
            }
            Ok(())
        }
    });
    server_handler.on_answer_calls({
        let client = Arc::downgrade(&client);
        move |answer, answer_id, _mid_to_track_id| {
            if let Some(client) = client.upgrade() {
                let _ = client.handle_remote_description(answer, answer_id);
            }
            Ok(())
        }
    });
    client.negotiate(true);
    // "transports did not connect"
    eventually_async(
        || {
            client_handler.on_initial_connected_call_count() > 0
                && server_handler.on_initial_connected_call_count() > 0
        },
        10 * SECOND,
        TEN_MS,
    )
    .await;

    // same order as the JS SDK reports channels on resume: lossy first
    // (`&TransportManager{params: ..., publisher: server, pendingDataChannelsPublisher: ...}`,
    // Go's zero values for the rest)
    let handler = Arc::new(FakeHandler::default());
    let tm = TransportManager {
        params: manager_params(&handler, &handler),
        lock: RwLock::new(TransportManagerInner {
            failure_count: 0,
            is_transport_reconfigured: false,
            last_failure: Time::ZERO,
            last_signal_at: Time::ZERO,
            pending_offer_publisher: None,
            pending_offer_id_publisher: 0,
            pending_data_channels_publisher: vec![
                livekit::DataChannelInfo {
                    label: LOSSY_DATA_CHANNEL.to_string(),
                    id: lossy_id as u32,
                    target: livekit::SignalTarget::Publisher as i32,
                },
                livekit::DataChannelInfo {
                    label: RELIABLE_DATA_CHANNEL.to_string(),
                    id: reliable_id as u32,
                    target: livekit::SignalTarget::Publisher as i32,
                },
            ],
            ice_config: livekit::IceConfig::default(),
            udp_loss_unstable_count: 0,
            signaling_rtt: 0,
            udp_rtt: 0,
            on_ice_config_changed: None,
        }),
        publisher: server.clone(),
        subscriber: None,
        signal_source_valid: atomic::Bool::new(false),
        media_loss_proxy: MediaLossProxy::new(MediaLossProxyParams {
            logger: Default::default(),
        }),
        data_channel_send_error_dropped_by_slow_reader_count: atomic::Uint32::new(0),
        data_channel_send_error_count: atomic::Uint32::new(0),
    };
    tm.process_pending_publisher_data_channels();

    // "reliable data channel did not open"
    eventually_async(|| server.test_reliable_dc().is_some(), 10 * SECOND, TEN_MS).await;

    let dc = server.test_reliable_dc().unwrap();
    assert!(dc.buffered_amount_getter().ordered());

    client.close();
    server.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ice_restart_after_shutdown_ice() {
    let handler = Arc::new(FakeHandler::default());
    let tm = TransportManager::new(manager_params(&handler, &handler)).unwrap();
    assert_eq!(Ok(()), tm.ice_restart(None));

    tm.publisher_shutdown_ice();
    assert_eq!(Err(Error::IceRestartAfterShutdown), tm.ice_restart(None));
    tm.close();
}

// New for Musivum from here on.

// The two modes negotiate with a client and reach "fully established"; an offer of the
// client goes to the publisher transport and its answer comes back through the publisher
// handler; a data message sent through the manager arrives over the primary connection, on
// the channel of its kind.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_connections_negotiate_route_and_send() {
    let publisher_handler = Arc::new(FakeHandler::default());
    let subscriber_handler = Arc::new(FakeHandler::default());
    let mut params = manager_params(&publisher_handler, &subscriber_handler);
    params.subscriber_as_primary = true;
    let manager = TransportManager::new(params).unwrap();
    assert!(manager.subscriber.is_some());

    let client_pub_handler = Arc::new(FakeHandler::default());
    let client_pub = PcTransport::new(client_params(
        &client_pub_handler,
        livekit::SignalTarget::Publisher,
        true,
    ))
    .unwrap();
    create_client_data_channels(&client_pub, false);
    let client_sub_handler = Arc::new(FakeHandler::default());
    let client_sub = PcTransport::new(client_params(
        &client_sub_handler,
        livekit::SignalTarget::Subscriber,
        false,
    ))
    .unwrap();

    // publisher: the client offers, the first offer pended as during a migration
    let pend = Arc::new(AtomicBool::new(true));
    route_publisher_negotiation(
        &manager,
        &publisher_handler,
        &client_pub,
        &client_pub_handler,
        &pend,
    );
    // subscriber: the manager offers through the subscriber handler, the client answers
    // through `HandleAnswer`
    subscriber_handler.on_offer_calls({
        let client_sub = Arc::downgrade(&client_sub);
        move |offer, offer_id, _mid_to_track_id| {
            if let Some(client_sub) = client_sub.upgrade() {
                let _ = client_sub.handle_remote_description(offer, offer_id);
            }
            Ok(())
        }
    });
    client_sub_handler.on_answer_calls({
        let manager = Arc::downgrade(&manager);
        move |answer, answer_id, _mid_to_track_id| {
            if let Some(manager) = manager.upgrade() {
                manager.handle_answer(answer, answer_id);
            }
            Ok(())
        }
    });
    send_candidates_to(&subscriber_handler, &client_sub);
    send_candidates_to_manager(&client_sub_handler, &manager);

    client_pub.negotiate(true);
    manager.negotiate_subscriber(true);

    // the client's offer is pended, the publisher has not seen it
    // "offer not pended"
    eventually_async(
        || manager.lock.read().pending_offer_publisher.is_some(),
        10 * SECOND,
        TEN_MS,
    )
    .await;
    assert_eq!(1, client_pub_handler.on_offer_call_count());
    assert!(manager.publisher.current_remote_description().is_none());
    assert_eq!(0, publisher_handler.on_answer_call_count());

    pend.store(false, Ordering::SeqCst);
    manager.process_pending_publisher_offer();
    assert!(manager.lock.read().pending_offer_publisher.is_none());

    until_fully_established(&[
        &publisher_handler,
        &subscriber_handler,
        &client_pub_handler,
        &client_sub_handler,
    ])
    .await;

    // the answer to the client's offer came through the publisher handler, the offer to the
    // client through the subscriber handler, and nothing else crossed
    assert_eq!(1, publisher_handler.on_answer_call_count());
    assert_eq!(0, publisher_handler.on_offer_call_count());
    assert_eq!(0, subscriber_handler.on_answer_call_count());
    assert!(subscriber_handler.on_offer_call_count() >= 1);
    assert!(manager.publisher.current_remote_description().is_some());
    assert!(manager.has_publisher_ever_connected());
    assert!(manager.has_subscriber_ever_connected());
    assert_eq!(2, manager.get_ice_connection_info().len());

    // the subscriber is the primary connection: data goes over it
    let data_track_transport = manager.get_data_track_transport();
    assert!(std::ptr::addr_eq(
        Arc::as_ptr(&data_track_transport),
        Arc::as_ptr(manager.subscriber.as_ref().unwrap())
    ));
    manager
        .send_data_message(livekit::data_packet::Kind::Reliable, b"reliable")
        .unwrap();
    manager
        .send_data_message(livekit::data_packet::Kind::Lossy, b"lossy")
        .unwrap();
    // "data messages did not arrive"
    eventually_async(
        || client_sub_handler.on_data_message_call_count() == 2,
        10 * SECOND,
        TEN_MS,
    )
    .await;
    let got: HashSet<_> = (0..2)
        .map(|i| client_sub_handler.on_data_message_args_for_call(i))
        .collect();
    assert_eq!(
        HashSet::from([
            (livekit::data_packet::Kind::Reliable, b"reliable".to_vec()),
            (livekit::data_packet::Kind::Lossy, b"lossy".to_vec()),
        ]),
        got
    );
    assert_eq!(0, client_pub_handler.on_data_message_call_count());

    client_pub.close();
    client_sub.close();
    manager.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn test_single_connection_negotiates_routes_and_sends() {
    let s = SingleConnection::connect(|_| {}).await;
    assert!(s.manager.subscriber.is_none());

    // one connection: the client's offer was answered through the publisher handler, and
    // nothing went through the subscriber handler
    assert_eq!(1, s.client_handler.on_offer_call_count());
    assert_eq!(1, s.publisher_handler.on_answer_call_count());
    assert_eq!(0, s.subscriber_handler.on_answer_call_count());
    assert_eq!(0, s.subscriber_handler.on_offer_call_count());
    assert_eq!(0, s.subscriber_handler.on_fully_established_call_count());
    assert!(s.manager.has_subscriber_ever_connected());
    assert_eq!(
        types::IceConnectionType::Udp,
        s.manager.get_lowest_priority_connection_type()
    );

    // over the channels the manager made as negotiated ones
    s.manager
        .send_data_message(livekit::data_packet::Kind::Reliable, b"reliable")
        .unwrap();
    // "data message did not arrive"
    eventually_async(
        || s.client_handler.on_data_message_call_count() == 1,
        10 * SECOND,
        TEN_MS,
    )
    .await;
    assert_eq!(
        (livekit::data_packet::Kind::Reliable, b"reliable".to_vec()),
        s.client_handler.on_data_message_args_for_call(0)
    );
    s.manager
        .send_data_message(livekit::data_packet::Kind::Lossy, b"lossy")
        .unwrap();
    // "data message did not arrive"
    eventually_async(
        || s.client_handler.on_data_message_call_count() == 2,
        10 * SECOND,
        TEN_MS,
    )
    .await;
    assert_eq!(
        (livekit::data_packet::Kind::Lossy, b"lossy".to_vec()),
        s.client_handler.on_data_message_args_for_call(1)
    );

    s.close();
}

// A connection that fails is reported upward and moves the ICE configuration on as the
// original's table says (row a1: UDP, short-lived, no preference yet, a client that can do
// ICE/TCP below the RTT threshold, a node with ICE/TCP: TCP on both, learned). The manager
// remembers that it reconfigured: a second failure changes nothing (row a8). Since v1.14.0
// (livekit/livekit#5268) the client's report of the same failure on its next attempt
// (`HandleClientReconnect`) does not start the decision afresh, and the fallback stays for
// the ICE restart; v1.13.11 reset it and went back to no preference.
#[tokio::test(flavor = "multi_thread")]
async fn test_failed_connection_is_reported_and_changes_ice_config() {
    let s = SingleConnection::connect(|p| {
        p.allow_tcp_fallback = true;
        p.turns_enabled = true;
        p.client_info = client_info(livekit::client_info::Sdk::Js);
        p.tcp_fallback_rtt_threshold = 100;
        p.allow_udp_unstable_fallback = true;
        p.node = new_node_with_tcp();
    })
    .await;

    s.manager.update_last_seen_signal();
    s.client.close();

    // the participant sees signal meanwhile, as its pings keep coming
    // "failure not reported"
    let manager = s.manager.clone();
    let publisher_handler = s.publisher_handler.clone();
    tokio::task::spawn_blocking(move || {
        let deadline = std::time::Instant::now() + 40 * SECOND;
        while publisher_handler.on_failed_call_count() == 0 {
            assert!(std::time::Instant::now() < deadline, "failure not reported");
            manager.update_last_seen_signal();
            std::thread::sleep(StdDuration::from_millis(500));
        }
    })
    .await
    .unwrap();

    let (is_short_lived, info) = s.publisher_handler.on_failed_args_for_call(0);
    assert!(is_short_lived);
    assert_eq!(livekit::SignalTarget::Publisher, info.transport);
    assert_eq!(types::IceConnectionType::Udp, info.r#type);
    let tcp = livekit::IceConfig {
        preference_subscriber: ICT_TCP,
        preference_publisher: ICT_TCP,
    };
    assert_eq!(Some(tcp), s.manager.get_ice_config());
    assert_eq!(vec![(tcp, true)], *s.ice_configs.lock());
    assert!(s.manager.lock.read().is_transport_reconfigured);

    // a second failure of the same attempt: remembered, nothing changes
    let handler = TransportManagerTransportHandler {
        handler: s.publisher_handler.clone(),
        t: Arc::new(OnceLock::from(Arc::downgrade(&s.manager))),
        logger: Default::default(),
    };
    let before = s.publisher_handler.on_failed_call_count();
    handler.on_failed(true, &info);
    assert_eq!(before + 1, s.publisher_handler.on_failed_call_count());
    assert_eq!(Some(tcp), s.manager.get_ice_config());
    assert_eq!(1, s.ice_configs.lock().len());

    // the client reports the same failure on its next attempt: the server chose the
    // fallback for it already, which stays
    s.manager
        .handle_client_reconnect(livekit::ReconnectReason::RrPublisherFailed);
    assert_eq!(Some(tcp), s.manager.get_ice_config());
    assert_eq!(vec![(tcp, true)], *s.ice_configs.lock());
    assert!(s.manager.lock.read().is_transport_reconfigured);

    s.close();
}

// One row of the table of `handleConnectionFailed`: the state before, what the original left.
struct FailedRow {
    name: &'static str,
    short: bool,
    pref: i32,
    failure_count: i64,
    last_failure_ago: Option<Duration>,
    reconfigured: bool,
    signal_ago: Duration,
    signal_invalid: bool,
    signaling_rtt: u32,
    // sub, pub, reconfigured, failureCount, lastFailure, changed
    expected: (i32, i32, bool, i64, &'static str, usize),
}

impl Default for FailedRow {
    fn default() -> Self {
        FailedRow {
            name: "",
            short: true,
            pref: ICT_NONE,
            failure_count: 0,
            last_failure_ago: None,
            reconfigured: false,
            signal_ago: Duration::ZERO,
            signal_invalid: false,
            signaling_rtt: 0,
            expected: (ICT_NONE, ICT_NONE, false, 0, "zero", 0),
        }
    }
}

fn last_failure_string(at: Time) -> &'static str {
    if at.is_zero() {
        "zero"
    } else if time::since(at) < time::SECOND {
        "now"
    } else {
        "earlier"
    }
}

fn run_failed_rows(s: &SingleConnection, rows: &[FailedRow]) {
    let t = &s.manager;
    for r in rows {
        s.ice_configs.lock().clear();
        {
            let mut inner = t.lock.write();
            inner.ice_config = livekit::IceConfig {
                preference_subscriber: r.pref,
                preference_publisher: r.pref,
            };
            inner.failure_count = r.failure_count;
            inner.last_failure = match r.last_failure_ago {
                Some(ago) => time::now().add(-ago),
                None => Time::ZERO,
            };
            inner.is_transport_reconfigured = r.reconfigured;
            inner.last_signal_at = time::now().add(-r.signal_ago);
            inner.signaling_rtt = r.signaling_rtt;
        }
        t.signal_source_valid.store(!r.signal_invalid);

        // as the transport's `OnFailed` reports it for its UDP pair
        t.handle_connection_failed(r.short, types::IceConnectionType::Udp);

        let inner = t.lock.read();
        assert_eq!(
            r.expected,
            (
                inner.ice_config.preference_subscriber,
                inner.ice_config.preference_publisher,
                inner.is_transport_reconfigured,
                inner.failure_count,
                last_failure_string(inner.last_failure),
                s.ice_configs.lock().len(),
            ),
            "{}",
            r.name
        );
    }
}

// One row of the table of `onMediaLossUpdate`.
struct LossRow {
    name: &'static str,
    losses: usize,
    loss: u8,
    media_rtts: &'static [u32],
    signaling_rtt: u32,
    // udpRTT, unstableCount, sub, reconfigured, changed, onFailed
    expected: (u32, u32, i32, bool, usize, usize),
}

fn run_loss_rows(s: &SingleConnection, rows: &[LossRow]) {
    let t = &s.manager;
    for r in rows {
        s.ice_configs.lock().clear();
        let before = s.publisher_handler.on_failed_call_count();
        {
            let mut inner = t.lock.write();
            inner.ice_config = livekit::IceConfig::default();
            inner.is_transport_reconfigured = false;
            inner.udp_loss_unstable_count = 0;
            inner.udp_rtt = 0;
            inner.last_signal_at = time::now();
        }
        for rtt in r.media_rtts {
            t.update_media_rtt(*rtt);
        }
        t.update_signaling_rtt(r.signaling_rtt);
        for _ in 0..r.losses {
            t.on_media_loss_update(r.loss);
        }
        let inner = t.lock.read();
        assert_eq!(
            r.expected,
            (
                inner.udp_rtt,
                inner.udp_loss_unstable_count,
                inner.ice_config.preference_subscriber,
                inner.is_transport_reconfigured,
                s.ice_configs.lock().len(),
                s.publisher_handler.on_failed_call_count() - before,
            ),
            "{}",
            r.name
        );
    }
}

// The fallback decisions on connected managers (UDP), row by row against the Go original's
// output for the same rows (see the header). Group A: TCP fallback and TURN allowed, a JS
// client, an RTT threshold of 100 ms, the unstable-UDP fallback on. Group B: TCP fallback
// allowed, no TURN, a Go client (no ICE/TCP), no threshold. Group C: as A without the TCP
// fallback.
#[tokio::test(flavor = "multi_thread")]
async fn test_fallback_decisions_as_the_original() {
    let group_a = SingleConnection::connect(|p| {
        p.allow_tcp_fallback = true;
        p.turns_enabled = true;
        p.client_info = client_info(livekit::client_info::Sdk::Js);
        p.tcp_fallback_rtt_threshold = 100;
        p.allow_udp_unstable_fallback = true;
        p.node = new_node_with_tcp();
    })
    .await;
    let group_b = SingleConnection::connect(|p| {
        p.allow_tcp_fallback = true;
        p.turns_enabled = false;
        p.client_info = client_info(livekit::client_info::Sdk::Go);
    })
    .await;
    let group_c = SingleConnection::connect(|p| {
        p.allow_tcp_fallback = false;
        p.turns_enabled = true;
        p.client_info = client_info(livekit::client_info::Sdk::Js);
        p.tcp_fallback_rtt_threshold = 100;
        p.allow_udp_unstable_fallback = true;
    })
    .await;
    for s in [&group_a, &group_b, &group_c] {
        assert_eq!(
            types::IceConnectionType::Udp,
            s.manager.get_lowest_priority_connection_type()
        );
    }

    let ten_seconds = Some(Duration::from_secs(10));
    run_failed_rows(
        &group_a,
        &[
            FailedRow {
                name: "a1",
                expected: (ICT_TCP, ICT_TCP, true, 0, "zero", 1),
                ..Default::default()
            },
            FailedRow {
                name: "a2",
                signaling_rtt: 150,
                expected: (ICT_TLS, ICT_TLS, true, 0, "zero", 1),
                ..Default::default()
            },
            FailedRow {
                name: "a3",
                pref: ICT_TCP,
                // v1.14.0 (by hand): the UDP pair is older than the preference, which stays
                expected: (ICT_TCP, ICT_TCP, false, 0, "zero", 0),
                ..Default::default()
            },
            FailedRow {
                name: "a4",
                pref: ICT_TLS,
                // v1.14.0 (by hand), as a3
                expected: (ICT_TLS, ICT_TLS, false, 0, "zero", 0),
                ..Default::default()
            },
            FailedRow {
                name: "a5",
                short: false,
                expected: (ICT_NONE, ICT_NONE, false, 1, "now", 0),
                ..Default::default()
            },
            FailedRow {
                name: "a6",
                short: false,
                failure_count: 1,
                last_failure_ago: ten_seconds,
                expected: (ICT_TCP, ICT_TCP, true, 0, "zero", 1),
                ..Default::default()
            },
            FailedRow {
                name: "a7",
                short: false,
                failure_count: 1,
                last_failure_ago: Some(Duration::from_secs(120)),
                expected: (ICT_NONE, ICT_NONE, false, 2, "now", 0),
                ..Default::default()
            },
            FailedRow {
                name: "a8",
                reconfigured: true,
                expected: (ICT_NONE, ICT_NONE, true, 0, "zero", 0),
                ..Default::default()
            },
            FailedRow {
                name: "a9",
                failure_count: 1,
                last_failure_ago: ten_seconds,
                signal_ago: Duration::from_secs(20),
                expected: (ICT_NONE, ICT_NONE, false, 0, "zero", 0),
                ..Default::default()
            },
            FailedRow {
                name: "a10",
                failure_count: 1,
                last_failure_ago: ten_seconds,
                signal_invalid: true,
                expected: (ICT_NONE, ICT_NONE, false, 0, "zero", 0),
                ..Default::default()
            },
            FailedRow {
                name: "a11",
                short: false,
                pref: ICT_TCP,
                failure_count: 1,
                last_failure_ago: ten_seconds,
                // v1.14.0 (by hand), as a3, after the failure is counted
                expected: (ICT_TCP, ICT_TCP, false, 2, "now", 0),
                ..Default::default()
            },
        ],
    );
    run_failed_rows(
        &group_b,
        &[
            FailedRow {
                name: "b1",
                expected: (ICT_NONE, ICT_NONE, false, 0, "zero", 0),
                ..Default::default()
            },
            FailedRow {
                name: "b2",
                pref: ICT_TCP,
                // v1.14.0 (by hand), as a3
                expected: (ICT_TCP, ICT_TCP, false, 0, "zero", 0),
                ..Default::default()
            },
        ],
    );
    run_failed_rows(
        &group_c,
        &[FailedRow {
            name: "c1",
            failure_count: 1,
            last_failure_ago: ten_seconds,
            expected: (ICT_NONE, ICT_NONE, false, 1, "earlier", 0),
            ..Default::default()
        }],
    );

    run_loss_rows(
        &group_a,
        &[
            LossRow {
                name: "m1",
                losses: 20,
                loss: 63,
                media_rtts: &[60, 41],
                signaling_rtt: 64,
                expected: (51, 0, ICT_TCP, true, 1, 1),
            },
            LossRow {
                name: "m2",
                losses: 20,
                loss: 62,
                media_rtts: &[60, 41],
                signaling_rtt: 64,
                expected: (51, 0, ICT_NONE, false, 0, 0),
            },
            LossRow {
                name: "m3",
                losses: 20,
                loss: 63,
                media_rtts: &[50],
                signaling_rtt: 65,
                expected: (50, 0xfffff, ICT_NONE, false, 0, 0),
            },
            LossRow {
                name: "m4",
                losses: 20,
                loss: 63,
                media_rtts: &[50],
                signaling_rtt: 64,
                expected: (50, 0, ICT_TCP, true, 1, 1),
            },
            LossRow {
                name: "m5",
                losses: 20,
                loss: 63,
                media_rtts: &[100],
                signaling_rtt: 120,
                expected: (100, 0xfffff, ICT_NONE, false, 0, 0),
            },
            LossRow {
                name: "m6",
                losses: 19,
                loss: 255,
                media_rtts: &[60, 41],
                signaling_rtt: 64,
                expected: (51, 0x7ffff, ICT_NONE, false, 0, 0),
            },
            LossRow {
                name: "m7",
                losses: 33,
                loss: 63,
                media_rtts: &[],
                signaling_rtt: 1,
                expected: (0, 0xffffffff, ICT_NONE, false, 0, 0),
            },
        ],
    );
    run_loss_rows(
        &group_b,
        &[LossRow {
            name: "m8",
            losses: 20,
            loss: 255,
            media_rtts: &[60, 41],
            signaling_rtt: 64,
            expected: (51, 0, ICT_NONE, false, 0, 0),
        }],
    );

    for s in [&group_a, &group_b, &group_c] {
        s.close();
    }
}

// What a send that fails tells the participant: a closed channel goes to the primary
// connection's handler (`OnDataSendError`), a missing one only to the caller.
#[tokio::test(flavor = "multi_thread")]
async fn test_send_errors_are_handed_on() {
    let publisher_handler = Arc::new(FakeHandler::default());
    let subscriber_handler = Arc::new(FakeHandler::default());
    let mut params = manager_params(&publisher_handler, &subscriber_handler);
    params.subscriber_as_primary = true;
    let manager = TransportManager::new(params).unwrap();

    // nothing is open before negotiation: the channel is not available
    assert_eq!(
        Err(Error::DataChannelUnavailable),
        manager.send_data_message(livekit::data_packet::Kind::Reliable, b"x")
    );
    assert_eq!(0, subscriber_handler.on_data_send_error_call_count());

    let closed = Error::DataChannelWriter(datachannel::Error::Channel(webrtc::Error::ClosedPipe));
    for (res, to_handler) in [
        (Err(closed.clone()), true),
        (
            Err(Error::Wrap {
                message: "wrapped",
                cause: Box::new(Error::Webrtc(webrtc::Error::StreamClosed)),
            }),
            true,
        ),
        (Err(Error::TransportFailure), false),
        (Err(Error::DataChannelBufferFull), false),
        (Ok(()), false),
    ] {
        let before = subscriber_handler.on_data_send_error_call_count();
        assert_eq!(res, manager.handle_send_data_result(res.clone(), "kind", 1));
        assert_eq!(
            usize::from(to_handler),
            subscriber_handler.on_data_send_error_call_count() - before,
            "{res:?}"
        );
    }
    assert_eq!(0, publisher_handler.on_data_send_error_call_count());
    assert_eq!(
        closed,
        subscriber_handler.on_data_send_error_args_for_call(0)
    );
    // counted: the error that is not one of the expected ones
    assert_eq!(1, manager.data_channel_send_error_count.load());

    manager.close();
}

// A client that stops a transceiver lets the next one recycle its m-line (JSEP 5.2.2): the new
// section, with a mid of its own, comes before sections that are already answered. On a
// single connection those are the server's sending sections, after the client's own. The
// Swift SDK does this when a track is published again. `GetUnmatchMediaForOffer` finds such a
// section by its mid (upstream since 0d762b4, livekit/livekit#5122); v1.13.11 stopped at the
// last answered section of the kind and did not reach it, so the participant never set its
// codec preferences.
#[tokio::test(flavor = "multi_thread")]
async fn test_unmatched_media_found_by_mid_not_position() {
    use crate::webrtc::RtpCodecType;
    use crate::webrtc::peerconnection::{RtpTransceiverDirection, RtpTransceiverInit};

    let s = SingleConnection::connect(|p| {
        let video = vec![
            livekit::Codec {
                mime: "video/VP8".to_string(),
                ..Default::default()
            },
            livekit::Codec {
                mime: "video/H264".to_string(),
                ..Default::default()
            },
        ];
        p.enabled_publish_codecs = video.clone();
        p.enabled_subscribe_codecs = video;
    })
    .await;
    // the client's camera, then two sections it receives on
    for direction in [
        RtpTransceiverDirection::Sendonly,
        RtpTransceiverDirection::Recvonly,
        RtpTransceiverDirection::Recvonly,
    ] {
        s.client
            .add_transceiver_from_kind(RtpCodecType::Video, RtpTransceiverInit { direction })
            .unwrap();
    }
    s.client.negotiate(true);
    // "second offer not answered"
    eventually_async(
        || s.publisher_handler.on_answer_call_count() == 2,
        10 * SECOND,
        TEN_MS,
    )
    .await;

    let offer = s.manager.last_publisher_offer_parsed().unwrap();
    let mids = |media: &[&sdp::MediaDescription]| -> Vec<String> {
        media
            .iter()
            .map(|m| {
                sdp::attribute(&m.attributes, sdp::ATTR_KEY_MID)
                    .unwrap_or("")
                    .to_string()
            })
            .collect()
    };
    let video_mids: Vec<String> = mids(
        &offer
            .media_descriptions
            .iter()
            .filter(|m| m.media_name.media == "video")
            .collect::<Vec<_>>(),
    );
    assert_eq!(3, video_mids.len());

    // the offer that was answered has nothing unmatched
    assert!(
        s.manager
            .get_unmatch_media_for_offer(&offer, "video")
            .unwrap()
            .is_empty()
    );

    // the camera's m-line recycled by a new transceiver, and one more section at the end
    let mut recycled = (*offer).clone();
    let set_mid = |m: &mut sdp::MediaDescription, mid: &str| {
        for a in &mut m.attributes {
            if a.key == sdp::ATTR_KEY_MID {
                a.value = Some(mid.to_string());
            }
        }
    };
    let camera = recycled
        .media_descriptions
        .iter()
        .position(|m| {
            sdp::attribute(&m.attributes, sdp::ATTR_KEY_MID) == Some(video_mids[0].as_str())
        })
        .unwrap();
    set_mid(&mut recycled.media_descriptions[camera], "recycled");
    let mut appended = recycled.media_descriptions[camera].clone();
    set_mid(&mut appended, "appended");
    recycled.media_descriptions.push(appended);

    let unmatched = s
        .manager
        .get_unmatch_media_for_offer(&recycled, "video")
        .unwrap();
    // from the end of the offer, as upstream collects them
    assert_eq!(vec!["appended", "recycled"], mids(&unmatched));
    assert!(
        s.manager
            .get_unmatch_media_for_offer(&recycled, "audio")
            .unwrap()
            .is_empty()
    );

    s.close();
}

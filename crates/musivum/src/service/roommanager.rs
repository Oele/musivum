// Ported from LiveKit, pkg/service/roommanager.go at v1.14.1.
// Copyright 2023 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Has upstream's fixes after v1.14.1: fb1bd9096 (livekit/livekit#5356).
// Changes: translated from Go to Rust, for one node and without psrpc. The context parameters
// are dropped.
// - Making it. `NewLocalRoomManager` is `RoomManager::new_local` and gives an `Arc`; the room
//   manager keeps a `Weak` of itself (`this`) for the tasks it starts. It registers itself on
//   the bus as the node's room manager server (`RegisterAllNodeTopics`, see `routing/bus.rs`),
//   which `Stop` undoes (`Kill`). It takes the WebRTC node its participants' connections are
//   on (`node`, new: made once per process by `rtcconfig::WebRtcConfig::new_node`), and closes
//   it in `Stop` where the original closes the UDP mux and the TCP listener of its WebRTC
//   configuration. It takes that WebRTC configuration (`rtc_config`, as an `Arc`) where the
//   original makes it (`rtc.NewWebRTCConfig(conf)`): the server makes it once, for the node's
//   sockets and the room manager both. It does not take `agentClient`, `agentStore`,
//   `egressLauncher` (agents and egress are not ported). Its `turnAuthHandler` is an `Option`
//   (the original's tests pass nil; one that is used is there).
//   `version.Version` and `agent.CurrentProtocol`, of packages that are not ported, are the
//   constants `VERSION` and `AGENT_CURRENT_PROTOCOL` here, with the original's values.
// - The servers of psrpc that the original makes per room and per participant
//   (`roomServers`, `participantServers`: the room API's `rpc.RoomServer` and
//   `rpc.ParticipantServer`) are the room manager itself, registered on the bus under the
//   room's and the participant's topic (`routing::RoomServerImpl`,
//   `routing::ParticipantServerImpl`, implemented at the end of this file). The bus replaces
//   a server on the same topic as `MultitonService.Replace` does; the two maps keep what was
//   registered, so that `Stop` can kill them all. Not here at all: the WHIP servers (`whipServer`,
//   `whipParticipantServers`, `httpSignalParticipantServers`; WHIP is not ported), the agents'
//   (`agentDispatchServers`, `ListDispatch`, `CreateDispatch`, `DeleteDispatch`), the start
//   of a room composite egress at the end of `getOrCreateRoom`, the session reporter and the
//   session timer of LiveKit's observability, and `MetricConfig` (`pkg/metric`).
// - The room manager holds the rooms. The callbacks a room holds (`OnClose`,
//   `OnRoomUpdated`, `OnParticipantChanged`) hold the room and the room manager weakly, and
//   so do the callbacks a participant holds (its `OnClose` uses the participant it is
//   handed, the same one the original uses by name) and the participant's helper
//   (`roomManagerParticipantHelper`); one that comes when the room is gone does what needs no
//   room (see each). `rtcSessionWorker` is a task that holds the room manager, the room, the
//   participant and the request source until it ends, as the goroutine does.
// - `deleteRoom`, whose name in Rust's spelling is `DeleteRoom`'s, is `delete_room_state`.
// - Of livekit/livekit#5356 the claim of a room's node is not here (`claimRoomNode`,
//   `Router.GetOrClaimNodeForRoom`, `ErrRoomOnOtherNode`): there is one node. `DeleteRoom` has no
//   context to end its wait for the teardown: it waits as long as a create does, and then
//   answers `ErrRoomClosing` too. `closingRoomWait`, which upstream's tests change, is a constant
//   and a field that the tests set.
// - `StartSession` takes the request source and the response sink as `Arc`s, never nil
//   (upstream's test passes nil without an identity, where neither is used).
//   `pi.Client.Protocol` and `pi.CreateRoom.Name`, which the original reads without checking
//   for nil, are `expect`ed with the message of a nil dereference; `pi.Client.GetSdk()` and the
//   other getters give the zero value of a client that is not there.
// - `PerformRpc` and `UpdateRoomMetadata` wait as the original does, blocking the caller's
//   thread (`block_on`, which tells a multi-threaded runtime so); the channels of `PerformRpc`
//   are tokio's (see the header of `rtc/participant.rs`). When the participant drops both
//   without an answer, the wait does not end, as Go's `select` on the two channels does not.
// - `rtc.Recover` in `rtcSessionWorker` is `rtc::recover_async` around the worker's loop. New:
//   where a panic there does not end the process (`rtc::exit_on_worker_panic`), it ends the
//   participant's session (`end_session_after_panic`).
// - `participantReq` is the trait `ParticipantReq`, implemented for the four requests the
//   original passes as one.
// - New, a deliberate difference: `set_advertised_turn_tls_port`. The `turns:` URL of the ICE
//   servers names port 443 whatever `turn.tls_port` is, as upstream (which expects a load
//   balancer on 443), unless a server that builds Musivum in names another port: it has no
//   proxy in front of it to rewrite the URL (`musivum_server::embed`).
// - New, a deliberate difference where it is asked for: `serve_own_stun`. The clients are told
//   of the node itself as their STUN server where upstream tells them of `DefaultStunServers`,
//   which are Twilio's and Google's and see the address of every participant.
// - New: `get_rooms`, every room of the node, for a server that builds Musivum in and sends
//   the participants back for a full reconnect when it restarts (`musivum_server::embed`).
// - Left out: `EnableDTLSPQC: true` of the participant's parameters (livekit/livekit#5310) is
//   false here, as `rtc` cannot choose the DTLS key exchange groups (rtc/transport_impl.rs).
//   `egress.AutoRoomRequest` (livekit/livekit#5294) is egress, which is not ported.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use base64::Engine as _;
use hmac::{Hmac, KeyInit, Mac};
use parking_lot::{Mutex, RwLock};
use sha1::Sha1;
use tokio::sync::mpsc;

use super::roomnamelocks::{MAX_ROOM_NAME_LOCKS, RoomNameLocks};
use super::{Error, ObjectStore, RoomAllocator, TurnAuthHandler, check_connect_limits};
use crate::clientconfiguration::{
    ClientConfigurationManager, STATIC_CONFIGURATIONS, StaticClientConfigurationManager,
};
use crate::config::{self, Config};
use crate::go::atomic;
use crate::go::core::block_in_place;
use crate::go::time::{self, Duration, Time};
use crate::mediatransportutil::rtcconfig::{self, is_public};
use crate::protocol::auth::AccessToken;
use crate::protocol::codecs::mime;
use crate::protocol::livekit;
use crate::protocol::logger;
use crate::protocol::utils::{self as putils, TimedVersionGenerator, guid};
use crate::routing::{self, LocalNode, MessageBus, MessageSink, MessageSource, Router};
use crate::rtc::{self, Room, types};
use crate::sfu;
use crate::telemetry::{self, prometheus};
use crate::utils as sutils;
use crate::webrtc::peerconnection::Node;
use crate::{debugw, errorw, infow, warnw};

const TOKEN_REFRESH_INTERVAL: Duration = Duration::from_secs(5 * 60);
// how long a create waits for the teardown of a closed room of the same name
const CLOSING_ROOM_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
pub(super) const TOKEN_DEFAULT_TTL: Duration = Duration::from_secs(10 * 60);

// `version.Version` of the server the original is built as
const VERSION: &str = "1.14.1";
// `agent.CurrentProtocol` (pkg/agent is not ported)
const AGENT_CURRENT_PROTOCOL: i32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct IceConfigCacheKey {
    room_name: livekit::RoomName,
    participant_identity: livekit::ParticipantIdentity,
}

// RoomManager manages rooms and its interaction with participants.
// It's responsible for creating, deleting rooms, as well as running sessions for participants
pub struct RoomManager {
    // New: the room manager as its tasks hold it.
    this: Weak<RoomManager>,

    // what `lock sync.RWMutex` guards: `rooms`
    lock: RwLock<HashMap<livekit::RoomName, Arc<Room>>>,
    // nameLocks serialize, per room name, registering a room with tearing down a closed one
    name_locks: RoomNameLocks,
    // New: `closingRoomWait` where a test sets it (see the header).
    closing_room_wait: OnceLock<std::time::Duration>,

    config: Arc<Config>,
    rtc_config: Arc<rtc::WebRtcConfig>,
    server_info: livekit::ServerInfo,
    current_node: Arc<dyn LocalNode>,
    router: Arc<dyn Router>,
    room_allocator: Arc<dyn RoomAllocator>,
    // `roomManagerServer`: the room manager itself, registered on `bus` (see the header)
    // Not here: `whipServer`, WHIP is not ported.
    room_store: Arc<dyn ObjectStore>,
    telemetry: Arc<dyn telemetry::TelemetryService>,
    client_conf_manager: Box<dyn ClientConfigurationManager>,
    // Not here: `agentClient`, `agentStore` and `egressLauncher`, agents and egress are not
    // ported.
    version_generator: Arc<dyn TimedVersionGenerator>,
    turn_auth_handler: Option<Arc<TurnAuthHandler>>,
    bus: Arc<MessageBus>,

    // `roomServers`, `participantServers`: what is registered on the bus under each topic
    // (see the header). Not here: `agentDispatchServers`, `httpSignalParticipantServers`,
    // `whipParticipantServers`.
    room_servers: Mutex<HashMap<routing::RoomTopic, routing::ServerId>>,
    participant_servers: Mutex<HashMap<routing::ParticipantTopic, routing::ServerId>>,
    ice_config_cache: sutils::IceConfigCache<IceConfigCacheKey>,

    forward_stats: Option<Arc<sfu::ForwardStats>>,

    subscribe_pacer: Option<Arc<rtc::SubscribePacer>>,

    // New: the node every participant's connections are on (see the header).
    node: Node,

    // New: the port the `turns:` URL names, 0 for upstream's 443 (see the header).
    advertised_turn_tls_port: atomic::Uint32,

    // New: the node's own STUN servers, once `serve_own_stun` was called (see the header).
    own_stun_servers: OnceLock<Vec<String>>,
}

// `defer room.Release()`
struct ReleaseOnDrop<'a>(&'a Room);

impl Drop for ReleaseOnDrop<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

impl RoomManager {
    #[allow(clippy::too_many_arguments)]
    pub fn new_local(
        conf: Arc<Config>,
        room_store: Arc<dyn ObjectStore>,
        current_node: Arc<dyn LocalNode>,
        router: Arc<dyn Router>,
        room_allocator: Arc<dyn RoomAllocator>,
        telemetry: Arc<dyn telemetry::TelemetryService>,
        version_generator: Arc<dyn TimedVersionGenerator>,
        turn_auth_handler: Option<Arc<TurnAuthHandler>>,
        bus: Arc<MessageBus>,
        forward_stats: Option<Arc<sfu::ForwardStats>>,
        rtc_conf: Arc<rtc::WebRtcConfig>,
        node: Node,
    ) -> Result<Arc<RoomManager>, Error> {
        // `rtc.NewWebRTCConfig(conf)`: the server's (see the header)

        let r = Arc::new_cyclic(|this| RoomManager {
            this: this.clone(),
            lock: RwLock::new(HashMap::new()),
            name_locks: RoomNameLocks::new(MAX_ROOM_NAME_LOCKS),
            closing_room_wait: OnceLock::new(),
            rtc_config: rtc_conf,
            current_node: current_node.clone(),
            router,
            room_allocator,
            room_store,
            telemetry,
            client_conf_manager: Box::new(StaticClientConfigurationManager::new(
                STATIC_CONFIGURATIONS.clone(),
            )),
            version_generator,
            turn_auth_handler,
            bus: bus.clone(),
            room_servers: Mutex::new(HashMap::new()),
            participant_servers: Mutex::new(HashMap::new()),
            forward_stats,
            subscribe_pacer: rtc::SubscribePacer::new(&conf.limit.subscribe_pace_shadow_rates),

            ice_config_cache: sutils::IceConfigCache::new(Duration::ZERO),

            server_info: livekit::ServerInfo {
                edition: livekit::server_info::Edition::Standard as i32,
                version: VERSION.to_string(),
                protocol: types::CURRENT_PROTOCOL,
                agent_protocol: AGENT_CURRENT_PROTOCOL,
                region: conf.region.clone(),
                node_id: current_node.node_id().to_string(),
                ..Default::default()
            },
            config: conf,
            node,
            advertised_turn_tls_port: atomic::Uint32::new(0),
            own_stun_servers: OnceLock::new(),
        });

        // `rpc.NewTypedRoomManagerServer(r, bus, ...)` and its `RegisterAllNodeTopics`, which
        // cannot fail here: nothing is left to clean up on a failure (`initialized`)
        bus.register_room_manager_server(&current_node.node_id(), r.clone());

        // Not here: `newWhipService` and its server, WHIP is not ported.

        Ok(r)
    }

    // cleanupOwnedResources releases the resources NewLocalRoomManager creates. It
    // runs from Stop and when the constructor fails part way, so each field may be
    // nil. Passed-in dependencies, such as the message bus, belong to the caller.
    fn cleanup_owned_resources(&self) {
        // Not here: the WHIP server and the ingress client of the WHIP service.
        // `r.roomManagerServer.Kill()`
        self.bus
            .deregister_room_manager_server(&self.current_node.node_id());
        // `r.rtcConfig.UDPMux.Close()` and `r.rtcConfig.TCPMuxListener.Close()`: the node's
        // sockets
        self.node.close();
        self.ice_config_cache.stop();
    }

    /// New: the port the `turns:` URL of the ICE servers names; `None` for 443, as upstream
    /// names whatever `turn.tls_port` is (see the header).
    pub fn set_advertised_turn_tls_port(&self, port: Option<u16>) {
        self.advertised_turn_tls_port
            .store(port.map_or(0, u32::from));
    }

    /// New: from now on the node answers STUN binding requests on its media ports, and the
    /// clients are told to ask it where upstream names its default STUN servers: without
    /// `rtc.stun_servers`, `rtc.turn_servers` and TURN over UDP. (Without any server in the
    /// list, LiveKit's Android SDK takes two of Google's.)
    pub fn serve_own_stun(&self) {
        self.own_stun_servers
            .get_or_init(|| own_stun_servers(self.node.serve_stun()));
    }

    fn arc(&self) -> Arc<RoomManager> {
        self.this
            .upgrade()
            .expect("the room manager is held by whoever calls it")
    }

    pub fn get_room(&self, room_name: &livekit::RoomName) -> Option<Arc<Room>> {
        let rooms = self.lock.read();
        rooms.get(room_name).cloned()
    }

    /// New: every room of the node (see the header).
    pub fn get_rooms(&self) -> Vec<Arc<Room>> {
        self.lock.read().values().cloned().collect()
    }

    // deleteRoom completely deletes all room information, including active sessions, room store, and routing info
    fn delete_room_state(
        &self,
        room: &Arc<Room>,
        room_name: &livekit::RoomName,
    ) -> Result<(), Error> {
        infow!(logger::get_logger(), "deleting room state", "room" => room_name);

        // a create of the same name either registers its room before this teardown starts, and then finds
        // this room closed and waits for it, or after it ends, and then allocates again
        let _unlock = self.name_locks.lock(room_name, false, None);

        // The shared store entry goes first, and the room-to-node entry after it (which matters
        // upstream, where a create is routed by it).
        let res = self.room_store.delete_room(room_name);
        let route_res = self.router.clear_room_state(room_name).map_err(Error::from);
        let res = res.and(route_res);

        // the closed room stays in r.rooms until its shared state is gone, so that a create for the same
        // name waits for this teardown instead of racing it
        {
            let mut rooms = self.lock.write();
            if rooms.get(room_name).is_some_and(|r| Arc::ptr_eq(r, room)) {
                rooms.remove(room_name);
            }
        }
        room.mark_cleaned(res.clone().map_err(|err| Arc::new(err) as _));

        res
    }

    fn closing_room_wait(&self) -> std::time::Duration {
        *self.closing_room_wait.get().unwrap_or(&CLOSING_ROOM_WAIT)
    }

    pub fn close_idle_rooms(&self) {
        let rooms: Vec<Arc<Room>> = self.lock.read().values().cloned().collect();

        for room in rooms {
            // New: a panic there, which ends the process upstream, must not end the server's
            // worker that calls this every second, nor keep the other rooms open
            if rtc::recover(Some(&room.logger()), || room.close_if_empty()).is_err() {
                rtc::worker_panicked();
            }
        }
    }

    pub fn has_participants(&self) -> bool {
        let rooms = self.lock.read();

        for room in rooms.values() {
            if !room.get_participants().is_empty() {
                return true;
            }
        }
        false
    }

    pub fn stop(&self) {
        // disconnect all clients
        let rooms: Vec<Arc<Room>> = self.lock.read().values().cloned().collect();

        for room in rooms {
            room.close(types::RoomCloseReason::ServerShutdown);
        }

        // `r.roomServers.Kill()`
        for (topic, id) in self.room_servers.lock().drain() {
            self.bus.deregister_room_server(&topic, id);
        }
        // Not here: the agent dispatch servers.
        // `r.participantServers.Kill()`
        for (topic, id) in self.participant_servers.lock().drain() {
            self.bus.deregister_participant_server(&topic, id);
        }
        // Not here: the HTTP signal and WHIP participant servers.

        self.cleanup_owned_resources();

        if let Some(forward_stats) = &self.forward_stats {
            forward_stats.stop();
        }
    }

    pub fn create_room(&self, req: &livekit::CreateRoomRequest) -> Result<livekit::Room, Error> {
        let room = self.get_or_create_room(Some(req))?;
        let _release = ReleaseOnDrop(&room);

        Ok(room.to_proto())
    }

    // StartSession starts WebRTC session when a new participant is connected, takes place on RTC node
    pub fn start_session(
        &self,
        pi: routing::ParticipantInit,
        request_source: Arc<dyn MessageSource>,
        response_sink: Arc<dyn MessageSink>,
        use_one_shot_signalling_mode: bool,
    ) -> Result<(), Error> {
        let session_start_time = time::now();

        if !pi.identity.is_empty()
            && let Some(grants) = &pi.grants
        {
            check_connect_limits(
                &logger::get_logger(),
                &self.config.limit,
                pi.identity.as_str(),
                &livekit::RoomName::from(
                    pi.create_room
                        .as_ref()
                        .map(|c| c.name.as_str())
                        .unwrap_or_default(),
                ),
                grants,
            )?;
        }

        let create_room = pi.create_room.as_ref();
        let room = match self.get_or_create_room(create_room) {
            Ok(room) => room,
            Err(err) => {
                if !pi.identity.is_empty() {
                    prometheus::increment_participant_rtc_canceled(1, false, client_sdk(&pi));
                }
                return Err(err);
            }
        };
        let _release = ReleaseOnDrop(&room);

        let (proto_room, room_internal) = (room.to_proto(), room.internal());

        // only create the room, but don't start a participant session
        if pi.identity.is_empty() {
            return Ok(());
        }

        // should not error out, error is logged in iceServersForParticipant even if it fails
        // since this is used for TURN server credentials, we don't want to fail the request even if there's no TURN for the session
        let api_key = self
            .get_first_key_pair()
            .map(|(key, _)| key)
            .unwrap_or_default();

        let participant = room.get_participant(&pi.identity);
        if let Some(participant) = participant {
            // When reconnecting, it means WS has interrupted but underlying peer connection is still ok in this state,
            // we'll keep the participant SID, and just swap the sink for the underlying connection
            if pi.reconnect {
                if participant.is_closed() {
                    // Send leave request if participant is closed, i. e. handle the case of client trying to resume crossing wires with
                    // server closing the participant due to some irrecoverable condition. Such a condition would have triggered
                    // a full reconnect when that condition occurred.
                    //
                    // It is possible that the client did not get that send request. So, send it again.
                    infow!(logger::get_logger(), "cannot restart a closed participant",
                        "room" => room.name(),
                        "nodeID" => self.current_node.node_id(),
                        "participant" => pi.identity,
                        "reason" => pi.reconnect_reason,
                    );

                    let pv = types::ProtocolVersion(client_protocol(&pi));
                    let leave = if pv.supports_regions_in_leave_request() {
                        livekit::LeaveRequest {
                            reason: livekit::DisconnectReason::StateMismatch as i32,
                            action: livekit::leave_request::Action::Reconnect as i32,
                            ..Default::default()
                        }
                    } else {
                        livekit::LeaveRequest {
                            can_reconnect: true,
                            reason: livekit::DisconnectReason::StateMismatch as i32,
                            ..Default::default()
                        }
                    };
                    let _ = response_sink.write_message(
                        livekit::SignalResponse {
                            message: Some(livekit::signal_response::Message::Leave(leave)),
                        }
                        .into(),
                    );
                    prometheus::increment_participant_rtc_canceled(
                        1,
                        participant.is_warp_enabled(),
                        participant_sdk(&participant),
                    );
                    return Err(Error::CouldNotRestartClosedParticipant);
                }

                infow!(participant.get_logger(), "resuming RTC session",
                    "nodeID" => self.current_node.node_id(),
                    "participantInit" => pi,
                    "numParticipants" => room.get_participant_count(),
                );
                if let Err(err) = room.resume_participant(
                    participant.clone(),
                    Some(request_source.clone()),
                    Some(response_sink.clone()),
                    // applied before the resume response, so it carries the matching client configuration
                    || self.resume_ice(&room.name(), &participant, &api_key, pi.candidate_protocol),
                    pi.reconnect_reason,
                    pi.last_pong_timestamp,
                ) {
                    warnw!(
                        participant.get_logger(),
                        "could not resume participant",
                        err
                    );
                    prometheus::increment_participant_rtc_canceled(
                        1,
                        participant.is_warp_enabled(),
                        participant_sdk(&participant),
                    );
                    return Err(err.into());
                }
                self.telemetry.participant_resumed(
                    &room.to_proto(),
                    &participant.to_proto(),
                    &self.current_node.node_id(),
                    pi.reconnect_reason,
                );
                prometheus::increment_participant_rtc_active(1, participant.is_warp_enabled());

                {
                    let room = room.clone();
                    let participant = participant.clone();
                    let sync_state = pi.sync_state.clone();
                    time::spawn(async move {
                        let _ = room.handle_sync_state(participant, sync_state.as_ref());
                    });
                }

                time::spawn(self.arc().rtc_session_worker(
                    room.clone(),
                    participant,
                    request_source,
                ));
                return Ok(());
            }

            // we need to clean up the existing participant, so a new one can join
            infow!(participant.get_logger(), "removing duplicate participant");
            room.remove_participant(
                &participant.identity(),
                &participant.id(),
                types::ParticipantCloseReason::DuplicateIdentity,
            );
        } else if pi.reconnect {
            // send leave request if participant is trying to reconnect without keep subscribe state
            // but missing from the room
            let pv = types::ProtocolVersion(client_protocol(&pi));
            let leave = if pv.supports_regions_in_leave_request() {
                livekit::LeaveRequest {
                    reason: livekit::DisconnectReason::StateMismatch as i32,
                    action: livekit::leave_request::Action::Reconnect as i32,
                    ..Default::default()
                }
            } else {
                livekit::LeaveRequest {
                    can_reconnect: true,
                    reason: livekit::DisconnectReason::StateMismatch as i32,
                    ..Default::default()
                }
            };
            let _ = response_sink.write_message(
                livekit::SignalResponse {
                    message: Some(livekit::signal_response::Message::Leave(leave)),
                }
                .into(),
            );
            prometheus::increment_participant_rtc_canceled(1, false, client_sdk(&pi));
            return Err(Error::CouldNotRestartParticipant);
        }

        let sid = livekit::ParticipantId::from(guid::new(putils::PARTICIPANT_PREFIX));
        let p_logger = rtc::logger_with_participant(
            &rtc::logger_with_room(&logger::get_logger(), &room.name(), &room.id()),
            &pi.identity,
            &sid,
            false,
        );
        infow!(p_logger, "starting RTC session",
            "room" => room.name(),
            "nodeID" => self.current_node.node_id(),
            "numParticipants" => room.get_participant_count(),
            "participantInit" => pi,
            "apiKey" => pi.api_key,
        );

        let client = pi
            .client
            .as_ref()
            .expect("invalid memory address or nil pointer dereference");
        let client_conf = self.client_conf_manager.get_configuration(client);

        let pv = types::ProtocolVersion(client.protocol);
        let mut rtc_conf = (*self.rtc_config).clone();
        rtc_conf.set_buffer_factory(room.get_buffer_factory());
        if pi.disable_ice_lite {
            rtc_conf.disable_ice_lite();
        }
        rtc_conf.update_publisher_config(pi.use_single_peer_connection);

        // default allow forceTCP
        let mut allow_fallback = true;
        if let Some(allow_tcp_fallback) = self.config.rtc.allow_tcp_fallback {
            allow_fallback = allow_tcp_fallback;
        }

        // default do not force full reconnect on a publication error
        let mut reconnect_on_publication_error = false;
        if let Some(v) = self.config.rtc.reconnect_on_publication_error {
            reconnect_on_publication_error = v;
        }

        // default do not force full reconnect on a subscription error
        let mut reconnect_on_subscription_error = false;
        if let Some(v) = self.config.rtc.reconnect_on_subscription_error {
            reconnect_on_subscription_error = v;
        }

        // default do not force full reconnect on a data channel error
        let mut reconnect_on_data_channel_error = false;
        if let Some(v) = self.config.rtc.reconnect_on_data_channel_error {
            reconnect_on_data_channel_error = v;
        }

        let mut subscriber_allow_pause = self.config.rtc.congestion_control.allow_pause;
        if let Some(v) = pi.subscriber_allow_pause {
            subscriber_allow_pause = v;
        }

        let mut enabled_codecs = proto_room.enabled_codecs.clone();
        if !enabled_codecs
            .iter()
            .any(|codec| mime::is_mime_type_string_rtx(&codec.mime))
        {
            enabled_codecs.push(livekit::Codec {
                mime: mime::MimeType::Rtx.as_str().to_string(),
                ..Default::default()
            });
        }

        let enable_warp = !use_one_shot_signalling_mode && self.config.rtc.enable_warp;
        let rtc_config = &self.config.rtc.rtc_config;
        let participant: Arc<dyn types::LocalParticipant> =
            match rtc::ParticipantImpl::new(rtc::ParticipantParams {
                identity: pi.identity.clone(),
                name: pi.name.clone(),
                sid,
                config: Arc::new(rtc_conf),
                sink: Some(response_sink.clone()),
                audio_config: self.config.audio,
                video_config: self.config.video.clone(),
                limit_config: self.config.limit.clone(),
                protocol_version: pv,
                session_start_time,
                // `SessionTimer`: LiveKit's observability, not ported
                telemetry_listener: Some(room.participant_telemetry_listener()),
                trailer: room.trailer(),
                pli_throttle_config: self.config.rtc.pli_throttle,
                congestion_control_config: self.config.rtc.congestion_control.clone(),
                publish_enabled_codecs: enabled_codecs.clone(),
                subscribe_enabled_codecs: enabled_codecs,
                grants: pi.grants.clone().map(Arc::new),
                token_expires_at: pi.token_expires_at,
                api_key: pi.api_key.clone(),
                reconnect: pi.reconnect,
                logger: p_logger.clone(),
                // `Reporter`: LiveKit's observability, not ported
                client_conf,
                client_info: rtc::ClientInfo {
                    client_info: pi.client.clone().map(Arc::new),
                },
                region: pi.region.clone(),
                adaptive_stream: pi.adaptive_stream,
                allow_tcp_fallback: allow_fallback,
                tcp_fallback_rtt_threshold: self.config.rtc.tcp_fallback_rtt_threshold,
                allow_udp_unstable_fallback: self.config.rtc.allow_udp_unstable_fallback,
                turns_enabled: self.config.is_turns_enabled(),
                participant_listener: Some(room.local_participant_listener()),
                participant_helper: Some(Arc::new(RoomManagerParticipantHelper {
                    room: Arc::downgrade(&room),
                    codec_regression_threshold: self.config.video.codec_regression_threshold,
                })),
                reconnect_on_publication_error,
                reconnect_on_subscription_error,
                reconnect_on_data_channel_error,
                version_generator: self.version_generator.clone(),
                subscriber_allow_pause,
                subscription_limit_audio: self.config.limit.subscription_limit_audio,
                subscription_limit_video: self.config.limit.subscription_limit_video,
                subscribe_pacer: self.subscribe_pacer.clone(),
                playout_delay: room_internal
                    .as_ref()
                    .and_then(|internal| internal.playout_delay),
                sync_streams: room_internal
                    .as_ref()
                    .is_some_and(|internal| internal.sync_streams),
                forward_stats: self.forward_stats.clone(),
                // `MetricConfig`: `pkg/metric` is not ported
                use_one_shot_signalling_mode,
                data_channel_max_buffered_amount: self.config.rtc.data_channel_max_buffered_amount,
                datachannel_slow_threshold: self.config.rtc.datachannel_slow_threshold,
                datachannel_lossy_target_latency: self.config.rtc.datachannel_lossy_target_latency,
                datachannel_data_track_target_latency: self
                    .config
                    .rtc
                    .datachannel_data_track_target_latency,
                fire_on_track_by_sdp: true,
                use_single_peer_connection: pi.use_single_peer_connection,
                enable_data_tracks: self.config.enable_data_tracks,
                enable_participant_data_blob: self.config.enable_participant_data_blob,
                enable_rtp_stream_restart_detection: self
                    .config
                    .rtc
                    .enable_rtp_stream_restart_detection,
                enable_warp,
                media_batch_io_enabled: rtc_config.batch_io.batch_size > 0
                    && (rtc_config.ice_port_range_start == 0 || rtc_config.ice_port_range_end == 0)
                    && rtc_config.udp_port.valid(),
                node: self.node.clone(),
                // Go's zero values for the fields the original does not set
                sim_tracks: HashMap::new(),
                initial_version: 0,
                migration: false,
                disable_supervisor: false,
                disable_dynacast: false,
                disable_data_track_dynacast: false,
                disable_sender_report_pass_through: false,
                enable_metrics: false,
                disable_codec_regression: false,
                last_pub_reliable_seq: 0,
                country: String::new(),
                prefer_video_size_from_media: false,
                force_backup_codec_policy_simulcast: false,
                disable_transceiver_reuse_for_e2ee: false,
                enable_start_at_desired_quality: false,
                migration_wait_duration: Duration::ZERO,
                exclude_ipv6_local_candidates: false,
                disable_nomination_follower: false,
                receive_filter: None,
                candidate_protocol: pi.candidate_protocol,
                // `EnableDTLSPQC: true` in the original: left out, see the header
                enable_dtls_pqc: false,
            }) {
                Ok(participant) => participant,
                Err(err) => {
                    prometheus::increment_participant_rtc_canceled(1, enable_warp, client_sdk(&pi));
                    return Err(err.into());
                }
            };
        let ice_config = self.set_ice_config(&room.name(), &participant, pi.candidate_protocol);

        // join room
        let mut opts = rtc::ParticipantOptions {
            auto_subscribe: pi.auto_subscribe,
            ..Default::default()
        };
        if let Some(auto_subscribe_data_track) = pi.auto_subscribe_data_track {
            opts.auto_subscribe_data_track = auto_subscribe_data_track;
        }
        let ice_servers = self.ice_servers_for_participant(
            &api_key,
            &room.name(),
            &participant,
            ice_config.preference_subscriber() == livekit::IceCandidateType::IctTls,
        );
        if let Err(err) = room.join(
            participant.clone(),
            Some(request_source.clone()),
            Some(opts),
            &ice_servers,
        ) {
            errorw!(p_logger, "could not join room", err);
            let _ = participant.close(true, types::ParticipantCloseReason::JoinFailed, false);
            prometheus::increment_participant_rtc_canceled(1, enable_warp, client_sdk(&pi));
            return Err(err.into());
        }

        let participant_topic =
            routing::format_participant_topic(&room.name(), &participant.identity());
        // `participantServers.Replace(participantTopic, participantServer)` with its
        // `RegisterAllParticipantTopics`, which cannot fail on the bus of one process. Not here:
        // the WHIP participant server of one-shot signalling mode (see the header).
        let participant_server_id = self.replace_participant_server(&participant_topic);

        if let Err(err) = self
            .room_store
            .store_participant(&room.name(), &participant.to_proto())
        {
            errorw!(p_logger, "could not store participant", err);
        }

        // update room store with new numParticipants
        persist_room_for_participant_count(
            &*self.room_store,
            &room,
            &*participant,
            &room.to_proto(),
        );

        let client_meta = livekit::AnalyticsClientMeta {
            region: self.current_node.region(),
            node: self.current_node.node_id().to_string(),
            ..Default::default()
        };
        self.telemetry.participant_joined(
            &proto_room,
            &participant.to_proto(),
            pi.client.as_ref(),
            Some(&client_meta),
            true,
            participant.telemetry_guard(),
        );
        {
            let room_store = self.room_store.clone();
            let telemetry = self.telemetry.clone();
            let room_name = room.name();
            let weak_room = Arc::downgrade(&room);
            let p_logger = p_logger.clone();
            let weak_r = self.this.clone();
            participant.add_on_close(
                types::PARTICIPANT_CLOSE_KEY_NORMAL,
                Some(Box::new(move |p: Arc<dyn types::LocalParticipant>| {
                    // `participantServerClosers.Close()`
                    if let Some(r) = weak_r.upgrade() {
                        r.kill_participant_server(&participant_topic, participant_server_id);
                    }

                    if let Err(err) = room_store.delete_participant(&room_name, &p.identity()) {
                        errorw!(p_logger, "could not delete participant", err);
                    }

                    // the room is there while it closes its participants; one that is gone
                    // has nothing to store or tell
                    let Some(room) = weak_room.upgrade() else {
                        return;
                    };
                    // update room store with new numParticipants
                    let proto = room.to_proto();
                    persist_room_for_participant_count(&*room_store, &room, &*p, &proto);
                    telemetry.participant_left(&proto, &p.to_proto(), true, p.telemetry_guard());
                })),
            );
        }
        {
            let weak_r = self.this.clone();
            let p_logger = p_logger.clone();
            participant.on_claims_changed(Box::new(
                move |participant: Arc<dyn types::LocalParticipant>| {
                    debugw!(p_logger, "refreshing client token after claims change");
                    let Some(r) = weak_r.upgrade() else {
                        return;
                    };
                    if let Err(err) = r.refresh_token(&participant) {
                        errorw!(p_logger, "could not refresh token", err);
                    }
                },
            ));
        }
        {
            let weak_r = self.this.clone();
            let room_name = room.name();
            participant.on_ice_config_changed(Box::new(
                move |participant: Arc<dyn types::LocalParticipant>,
                      ice_config: &livekit::IceConfig| {
                    let Some(r) = weak_r.upgrade() else {
                        return;
                    };
                    r.ice_config_cache.put(
                        IceConfigCacheKey {
                            room_name: room_name.clone(),
                            participant_identity: participant.identity(),
                        },
                        *ice_config,
                    );
                },
            ));
        }

        for add_track_request in &pi.add_track_requests {
            participant.add_track(add_track_request);
        }
        if let Some(publisher_offer) = &pi.publisher_offer {
            let _ = participant.handle_offer(publisher_offer);
        }

        time::spawn(
            self.arc()
                .rtc_session_worker(room.clone(), participant, request_source),
        );
        Ok(())
    }

    // create the actual room object, to be used on RTC node
    fn get_or_create_room(
        &self,
        create_room: Option<&livekit::CreateRoomRequest>,
    ) -> Result<Arc<Room>, Error> {
        let create_room = create_room.expect("invalid memory address or nil pointer dereference");
        let room_name = livekit::RoomName::from(create_room.name.as_str());

        let deadline = Instant::now() + self.closing_room_wait();

        // a closed room that is still being torn down must not be replaced yet: its teardown removes the
        // store entry by name, and would remove the entry of the room that replaces it. Wait for each such
        // room, for closingRoomWait in all, and fail with ErrRoomClosing after that rather than race it.
        let unlock = loop {
            // `currentRoom`
            if let Some(room) = self.get_room(&room_name) {
                if room.hold() {
                    return Ok(room);
                }
                if block_in_place(|| room.wait_cleaned(deadline)).is_none() {
                    return Err(Error::RoomClosing);
                }
                continue;
            }

            // fails when a teardown of this room is still removing its state
            let unlock = self.name_locks.lock(&room_name, true, Some(deadline))?;
            if self.get_room(&room_name).is_some() {
                // a room was registered while this create waited for the lock
                continue;
            }
            break unlock;
        };

        let mut last_seen_room = self.get_room(&room_name);

        // Not here: `claimRoomNode`, there is one node.

        // create new room, get details first
        // createRoom is reassigned to the request with the room preset applied, so that a room
        // composite egress from the preset, which RoomInternal has no field for, is started
        // (the request and `created` are read only for that egress, which is not ported)
        let (ri, internal, _create_room, _created) =
            self.room_allocator.create_room(create_room, true)?;

        let mut rooms = self.lock.write();

        let mut current_room = rooms.get(&room_name).cloned();
        while !same_room(&current_room, &last_seen_room) {
            drop(rooms);
            if let Some(current_room) = &current_room
                && current_room.hold()
            {
                return Ok(current_room.clone());
            }

            last_seen_room = current_room;
            rooms = self.lock.write();
            current_room = rooms.get(&room_name).cloned();
        }

        // construct ice servers
        let new_room = Room::new(
            &ri,
            internal.as_ref(),
            (*self.rtc_config).clone(),
            self.config.room.clone(),
            self.config.limit.clone(),
            &self.config.audio,
            &self.server_info,
            self.telemetry.clone(),
        );

        let room_topic = routing::format_room_topic(&room_name);
        // `roomServers.Replace(roomTopic, roomServer)` with its `RegisterAllRoomTopics`, which
        // cannot fail on the bus of one process. Not here: the agent dispatch server.
        let room_server_id = self.replace_room_server(&room_topic);

        {
            let weak_r = self.this.clone();
            let weak_room = Arc::downgrade(&new_room);
            let room_name = room_name.clone();
            new_room.on_close(move |reason: types::RoomCloseReason| {
                // `killRoomServer()`; not here: `killDispServer()`
                if let Some(r) = weak_r.upgrade() {
                    r.kill_room_server(&room_topic, room_server_id);
                }

                let (Some(r), Some(new_room)) = (weak_r.upgrade(), weak_room.upgrade()) else {
                    return;
                };
                let room_info = new_room.to_proto();
                r.telemetry.room_ended(&room_info, reason.to_proto());
                prometheus::room_ended(Time::unix(room_info.creation_time, 0));
                prometheus::room_included_ended(&room_name);
                if let Err(err) = r.delete_room_state(&new_room, &room_name) {
                    errorw!(new_room.logger(), "could not delete room", err);
                }

                infow!(new_room.logger(), "room closed");
            });
        }

        {
            let room_store = self.room_store.clone();
            let weak_room = Arc::downgrade(&new_room);
            new_room.on_room_updated(move || {
                let Some(new_room) = weak_room.upgrade() else {
                    return;
                };
                if let Err(err) =
                    room_store.store_room(&new_room.to_proto(), new_room.internal().as_ref())
                {
                    errorw!(new_room.logger(), "could not handle metadata update", err);
                }
            });
        }

        {
            let room_store = self.room_store.clone();
            let room_logger = new_room.logger();
            let room_name = room_name.clone();
            new_room.on_participant_changed(move |p: Arc<dyn types::Participant>| {
                if !p.is_disconnected()
                    && let Err(err) = room_store.store_participant(&room_name, &p.to_proto())
                {
                    errorw!(room_logger, "could not handle participant change", err);
                }
            });
        }

        rooms.insert(room_name.clone(), new_room.clone());

        drop(rooms);
        drop(unlock);

        new_room.hold();

        self.telemetry.room_started(&new_room.to_proto());
        prometheus::room_started();
        prometheus::room_included_started(&room_name);

        // Not here: the room composite egress of the request or its preset (`createRoom.Egress`
        // and `r.egressLauncher.StartEgress`), egress is not ported.

        Ok(new_room)
    }

    // manages an RTC session for a participant, runs on the RTC node
    async fn rtc_session_worker(
        self: Arc<Self>,
        room: Arc<Room>,
        participant: Arc<dyn types::LocalParticipant>,
        request_source: Arc<dyn MessageSource>,
    ) {
        let p_logger = participant.get_logger();

        let r = rtc::recover_async(
            Some(&p_logger),
            self.rtc_session_worker_loop(&room, &participant, &request_source, &p_logger),
        )
        .await;
        // the deferred `rtc.Recover`, which runs first
        if r.is_err() {
            rtc::worker_panicked();
            Self::end_session_after_panic(&room, &participant, &p_logger);
        }

        debugw!(p_logger, "RTC session finishing", "connID" => request_source.connection_id());
        request_source.close();
    }

    // New: the participant's worker is gone, so nobody handles its requests any more. The client
    // is asked to come back with a new session, and the participant leaves the room. Either may
    // panic too, on the state the first panic left.
    fn end_session_after_panic(
        room: &Room,
        participant: &Arc<dyn types::LocalParticipant>,
        p_logger: &logger::Logger,
    ) {
        let reason = types::ParticipantCloseReason::WorkerPanicked;
        let _ = rtc::recover(Some(p_logger), || participant.issue_full_reconnect(reason));
        let _ = rtc::recover(Some(p_logger), || {
            room.remove_participant(&participant.identity(), &participant.id(), reason);
        });
    }

    // The body of `rtcSessionWorker` after its deferred functions.
    async fn rtc_session_worker_loop(
        &self,
        room: &Room,
        participant: &Arc<dyn types::LocalParticipant>,
        request_source: &Arc<dyn MessageSource>,
        p_logger: &logger::Logger,
    ) {
        // send first refresh for cases when client token is close to expiring
        let _ = self.refresh_token(participant);
        let mut token_ticker = new_ticker(TOKEN_REFRESH_INTERVAL);
        let disconnected = participant.disconnected();
        let read_chan = request_source.read_chan();
        loop {
            tokio::select! {
                _ = disconnected.cancelled() => {
                    return;
                }

                _ = token_ticker.tick() => {
                    // refresh token with the first API Key/secret pair
                    if let Err(err) = self.refresh_token(participant) {
                        errorw!(p_logger, "could not refresh token", err,
                            "connID" => request_source.connection_id(),
                        );
                    }
                }

                obj = read_chan.recv() => {
                    let Some(obj) = obj else {
                        if room
                            .get_participant_request_source(&participant.identity())
                            .is_some_and(|rs| same_source(&rs, request_source))
                        {
                            participant.handle_signal_source_close();
                        }
                        return;
                    };

                    if participant.handle_signal_message(obj).is_err() {
                        // more specific errors are already logged
                        // treat errors returned as fatal
                        return;
                    }
                }
            }
        }
    }

    fn room_and_participant_for_req(
        &self,
        req: &dyn ParticipantReq,
    ) -> Result<(Arc<Room>, Arc<dyn types::LocalParticipant>), Error> {
        let Some(room) = self.get_room(&livekit::RoomName::from(req.get_room())) else {
            return Err(Error::RoomNotFound);
        };

        let Some(participant) =
            room.get_participant(&livekit::ParticipantIdentity::from(req.get_identity()))
        else {
            return Err(Error::ParticipantNotFound);
        };

        Ok((room, participant))
    }

    pub fn list_participants(
        &self,
        req: &livekit::ListParticipantsRequest,
    ) -> Result<livekit::ListParticipantsResponse, Error> {
        let Some(room) = self.get_room(&livekit::RoomName::from(&req.room)) else {
            return Err(Error::RoomNotFound);
        };

        let participants = room.get_participants();
        let mut items = Vec::with_capacity(participants.len());
        for p in &participants {
            items.push(p.to_proto());
        }

        Ok(livekit::ListParticipantsResponse {
            participants: items,
        })
    }

    pub fn get_participant(
        &self,
        req: &livekit::RoomParticipantIdentity,
    ) -> Result<livekit::ParticipantInfo, Error> {
        let Some(room) = self.get_room(&livekit::RoomName::from(&req.room)) else {
            return Err(Error::RoomNotFound);
        };

        let Some(participant) =
            room.get_participant(&livekit::ParticipantIdentity::from(&req.identity))
        else {
            return Err(Error::ParticipantNotFound);
        };

        Ok(participant.to_proto())
    }

    pub fn remove_participant(
        &self,
        req: &livekit::RoomParticipantIdentity,
    ) -> Result<livekit::RemoveParticipantResponse, Error> {
        let (room, participant) = self.room_and_participant_for_req(req)?;

        infow!(participant.get_logger(), "removing participant");
        room.remove_participant(
            &livekit::ParticipantIdentity::from(&req.identity),
            &livekit::ParticipantId::default(),
            types::ParticipantCloseReason::ServiceRequestRemoveParticipant,
        );
        Ok(livekit::RemoveParticipantResponse {})
    }

    pub fn mute_published_track(
        &self,
        req: &livekit::MuteRoomTrackRequest,
    ) -> Result<livekit::MuteRoomTrackResponse, Error> {
        let (_, participant) = self.room_and_participant_for_req(req)?;

        debugw!(participant.get_logger(), "setting track muted",
            "trackID" => req.track_sid, "muted" => req.muted);
        if !req.muted && !self.config.room.enable_remote_unmute {
            errorw!(
                participant.get_logger(),
                "cannot unmute track, remote unmute is disabled",
                nil
            );
            return Err(Error::RemoteUnmuteNoteEnabled);
        }
        let track = participant.set_track_muted(
            &livekit::MuteTrackRequest {
                sid: req.track_sid.clone(),
                muted: req.muted,
            },
            true,
        );
        Ok(livekit::MuteRoomTrackResponse { track })
    }

    pub fn update_participant(
        &self,
        req: &livekit::UpdateParticipantRequest,
    ) -> Result<livekit::ParticipantInfo, Error> {
        let (_, participant) = self.room_and_participant_for_req(req)?;

        if let Err(err) = participant.update_metadata(
            &livekit::UpdateParticipantMetadata {
                name: req.name.clone(),
                metadata: req.metadata.clone(),
                attributes: req.attributes.clone(),
                ..Default::default()
            },
            true,
        ) {
            if matches!(&err, rtc::Error::Signalling(e)
                if e.is(&rtc::signalling::Error::AttributesExceedsLimits))
            {
                // the request passed the patch check, but the merged attributes exceed a limit
                return Err(Error::Psrpc(routing::PsrpcError::new(
                    routing::PsrpcErrorCode::InvalidArgument,
                    err.to_string(),
                )));
            }
            return Err(err.into());
        }

        if let Some(permission) = &req.permission {
            debugw!(
                participant.get_logger(),
                "updating participant permission",
                "permission" => permission,
            );

            participant.set_permission(Some(permission));

            // the API revokes older tokens on every permission update, but the participant
            // only refreshes its token when the permission actually changed
            if self.config.token_revocation.enabled
                && let Err(err) = self.refresh_token(&participant)
            {
                errorw!(participant.get_logger(), "could not refresh token", err);
            }
        }

        Ok(participant.to_proto())
    }

    pub fn forward_participant(
        &self,
        _req: &livekit::ForwardParticipantRequest,
    ) -> Result<livekit::ForwardParticipantResponse, Error> {
        Err(Error::NotImplemented)
    }

    pub fn move_participant(
        &self,
        _req: &livekit::MoveParticipantRequest,
    ) -> Result<livekit::MoveParticipantResponse, Error> {
        Err(Error::NotImplemented)
    }

    pub fn perform_rpc(
        &self,
        req: &livekit::PerformRpcRequest,
    ) -> Result<livekit::PerformRpcResponse, Error> {
        let Some(room) = self.get_room(&livekit::RoomName::from(&req.room)) else {
            return Err(Error::RoomNotFound);
        };

        let Some(participant) = room.get_participant(&livekit::ParticipantIdentity::from(
            &req.destination_identity,
        )) else {
            return Err(Error::ParticipantNotFound);
        };

        let (result_chan_tx, mut result_chan) = mpsc::channel(1);
        let (error_chan_tx, mut error_chan) = mpsc::channel(1);

        participant.perform_rpc(req, result_chan_tx, error_chan_tx);

        block_on(async {
            tokio::select! {
                Some(result) = result_chan.recv() => {
                    Ok(livekit::PerformRpcResponse { payload: result })
                }
                Some(err) = error_chan.recv() => Err(err.into()),
                // both dropped without an answer: Go's `select` waits for ever (see the header)
                else => std::future::pending().await,
            }
        })
    }

    pub fn delete_room(
        &self,
        req: &livekit::DeleteRoomRequest,
    ) -> Result<livekit::DeleteRoomResponse, Error> {
        if let Some(room) = self.get_room(&livekit::RoomName::from(&req.room)) {
            infow!(room.logger(), "deleting room");
            room.close(types::RoomCloseReason::ApiDelete);
            // Close returns at once when another caller is already closing the room, so wait for the
            // teardown and report its result: the room is not deleted until its state is gone
            let deadline = Instant::now() + self.closing_room_wait();
            match block_in_place(|| room.wait_cleaned(deadline)) {
                Some(res) => res.map_err(|err| {
                    err.downcast_ref::<Error>()
                        .cloned()
                        .unwrap_or(Error::OperationFailed)
                })?,
                None => return Err(Error::RoomClosing),
            }
        } else {
            // special case of a non-RTC room e.g. room created but no participants joined
            debugw!(
                logger::get_logger(),
                "Deleting non-rtc room, loading from roomstore"
            );
            if let Err(err) = self
                .room_store
                .delete_room(&livekit::RoomName::from(&req.room))
            {
                debugw!(logger::get_logger(), "Error deleting non-rtc room", "err" => err);
                return Err(err);
            }
        }
        Ok(livekit::DeleteRoomResponse {})
    }

    pub fn update_subscriptions(
        &self,
        req: &livekit::UpdateSubscriptionsRequest,
    ) -> Result<livekit::UpdateSubscriptionsResponse, Error> {
        let (room, participant) = self.room_and_participant_for_req(req)?;

        debugw!(
            participant.get_logger(),
            "updating participant subscriptions"
        );
        room.update_subscriptions(
            participant,
            &livekit::strings_as_ids::<livekit::TrackId>(&req.track_sids),
            &req.participant_tracks,
            req.subscribe,
        );
        Ok(livekit::UpdateSubscriptionsResponse {})
    }

    pub fn send_data(
        &self,
        req: &livekit::SendDataRequest,
    ) -> Result<livekit::SendDataResponse, Error> {
        let Some(room) = self.get_room(&livekit::RoomName::from(&req.room)) else {
            return Err(Error::RoomNotFound);
        };

        debugw!(room.logger(), "api send data", "size" => req.data.len());
        room.send_data_packet(
            &livekit::DataPacket {
                kind: req.kind,
                destination_identities: req.destination_identities.clone(),
                value: Some(livekit::data_packet::Value::User(livekit::UserPacket {
                    payload: req.data.clone(),
                    destination_sids: req.destination_sids.clone(),
                    destination_identities: req.destination_identities.clone(),
                    topic: req.topic.clone(),
                    nonce: req.nonce.clone(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            req.kind(),
        );
        Ok(livekit::SendDataResponse {})
    }

    pub fn update_room_metadata(
        &self,
        req: &livekit::UpdateRoomMetadataRequest,
    ) -> Result<livekit::Room, Error> {
        let Some(room) = self.get_room(&livekit::RoomName::from(&req.room)) else {
            return Err(Error::RoomNotFound);
        };

        debugw!(room.logger(), "updating room");
        let done = room.set_metadata(&req.metadata);
        // wait till the update is applied
        block_on(done.cancelled());
        Ok(room.to_proto())
    }

    // Not here: `ListDispatch`, `CreateDispatch` and `DeleteDispatch`, agents are not ported.

    fn ice_servers_for_participant(
        &self,
        api_key: &str,
        room_name: &livekit::RoomName,
        participant: &Arc<dyn types::LocalParticipant>,
        mut tls_only: bool,
    ) -> Vec<livekit::IceServer> {
        let mut ice_servers = Vec::new();
        let rtc_conf = &self.config.rtc;

        if tls_only && !self.config.is_turns_enabled() {
            warnw!(
                logger::get_logger(),
                "tls only enabled but no turn tls config",
                nil
            );
            tls_only = false;
        }

        let mut has_stun = false;
        if self.config.turn.enabled {
            let mut urls = Vec::new();
            if self.config.turn.udp_port > 0 && !tls_only {
                // UDP TURN is used as STUN
                has_stun = true;
                for ip in self.config.rtc.rtc_config.node_ip.to_string_slice() {
                    let host = if ip.contains(':') {
                        format!("[{ip}]")
                    } else {
                        ip
                    };
                    urls.push(format!(
                        "turn:{host}:{}?transport=udp",
                        self.config.turn.udp_port
                    ));
                }
            }
            if self.config.turn.tls_port > 0 {
                // 443 upstream; another port where one is set (see the header)
                let port = match self.advertised_turn_tls_port.load() {
                    0 => 443,
                    port => port,
                };
                urls.push(format!(
                    "turns:{}:{port}?transport=tcp",
                    self.config.turn.domain
                ));
            }
            if !urls.is_empty() {
                let turn_auth_handler = self
                    .turn_auth_handler
                    .as_ref()
                    .expect("invalid memory address or nil pointer dereference");
                let principal =
                    super::turn::turn_quota_principal(api_key, room_name, &participant.identity());
                let (username, expiry) = turn_auth_handler.create_username(
                    api_key,
                    &principal,
                    self.config.turn.ttl_seconds,
                );
                match turn_auth_handler.create_password(api_key, &principal, expiry) {
                    Err(err) => {
                        warnw!(
                            participant.get_logger(),
                            "could not create turn password",
                            err
                        );
                        has_stun = false;
                    }
                    Ok(password) => ice_servers.push(livekit::IceServer {
                        urls,
                        username,
                        credential: password,
                    }),
                }
            }
        }

        if !rtc_conf.turn_servers.is_empty() {
            has_stun = true;
            for s in &self.config.rtc.turn_servers {
                if tls_only && s.protocol != "tls" {
                    continue;
                }
                let mut scheme = "turn";
                let mut transport = "tcp";
                match s.protocol.as_str() {
                    "tls" => scheme = "turns",
                    "udp" => transport = "udp",
                    _ => {}
                }

                let username: String;
                let credential: String;
                if !s.secret.is_empty() {
                    // Generate dynamic credentials using TURN static auth secrets.
                    // 0 means use the default; clamp the rest so a negative or overflowing TTL
                    // cannot produce a wrong-lifetime credential.
                    let mut ttl = s.ttl;
                    if ttl == 0 {
                        ttl = config::DEFAULT_EXTERNAL_TURN_TTL_SECONDS;
                    }
                    (ttl, _) = config::clamp_turn_ttl_seconds(ttl);

                    let expiry = time::now().add(ttl * time::SECOND).unix_secs();
                    let participant_id = participant.id();
                    username = format!("{expiry}:{participant_id}");

                    // HMAC-SHA1 signature
                    let mut h = Hmac::<Sha1>::new_from_slice(s.secret.as_bytes())
                        .expect("HMAC takes a key of any length");
                    h.update(username.as_bytes());
                    credential =
                        base64::engine::general_purpose::STANDARD.encode(h.finalize().into_bytes());
                } else {
                    // Use static credentials
                    username = s.username.clone();
                    credential = s.credential.clone();
                }

                let is = livekit::IceServer {
                    urls: vec![format!(
                        "{scheme}:{}:{}?transport={transport}",
                        s.host, s.port
                    )],
                    username,
                    credential,
                };
                ice_servers.push(is);
            }
        }

        if !rtc_conf.rtc_config.stun_servers.is_empty() {
            has_stun = true;
            ice_servers.push(ice_server_for_stun_servers(
                &self.config.rtc.rtc_config.stun_servers,
            ));
        }

        if !has_stun {
            ice_servers.push(match self.own_stun_servers.get() {
                Some(own) if !own.is_empty() => ice_server_for_stun_servers(own),
                _ => ice_server_for_stun_servers(&rtcconfig::DEFAULT_STUN_SERVERS),
            });
        }
        ice_servers
    }

    fn refresh_token(&self, participant: &Arc<dyn types::LocalParticipant>) -> Result<(), Error> {
        let (key, secret) = self.get_signing_key_pair(&participant.api_key())?;

        let grants = participant.claim_grants();

        // Preserve the original token's expiry
        let mut valid_for = TOKEN_DEFAULT_TTL;
        let expires_at = participant.token_expires_at();
        if !expires_at.is_zero() {
            let remaining = time::until(expires_at);
            if remaining > valid_for {
                valid_for = remaining;
            }
        }

        let token = AccessToken::new(&key, &secret)
            .set_name(&grants.name)
            .set_identity(participant.identity().as_str())
            .set_kind(grants.get_participant_kind())
            .set_valid_for(valid_for)
            .set_metadata(&grants.metadata)
            .set_attributes(&grants.attributes)
            .set_video_grant(grants.video.clone())
            .set_room_config(grants.get_room_configuration().cloned())
            .set_room_preset(&grants.room_preset);
        let jwt = token.to_jwt()?;
        participant.send_refresh_token(&jwt)?;

        Ok(())
    }

    fn set_ice_config(
        &self,
        room_name: &livekit::RoomName,
        participant: &Arc<dyn types::LocalParticipant>,
        client_preference: livekit::CandidateProtocol,
    ) -> livekit::IceConfig {
        let ice_config = self.get_ice_config(room_name, participant, client_preference);
        participant.set_ice_config(Some(&ice_config));
        ice_config
    }

    // resumeICE applies the ICE config for a resume and returns it with the ICE servers that match it.
    fn resume_ice(
        &self,
        room_name: &livekit::RoomName,
        participant: &Arc<dyn types::LocalParticipant>,
        api_key: &str,
        requested: livekit::CandidateProtocol,
    ) -> (livekit::IceConfig, Vec<livekit::IceServer>) {
        let ice_config = self.set_ice_config(
            room_name,
            participant,
            resume_candidate_protocol(
                self.supported_candidate_protocol(requested),
                participant.get_candidate_protocol(),
            ),
        );
        let ice_servers = self.ice_servers_for_participant(
            api_key,
            room_name,
            participant,
            ice_config.preference_subscriber == livekit::IceCandidateType::IctTls as i32,
        );
        (ice_config, ice_servers)
    }

    // getIceConfig returns the stronger of the learned fallback and the client preference (NONE < TCP < TLS).
    fn get_ice_config(
        &self,
        room_name: &livekit::RoomName,
        participant: &Arc<dyn types::LocalParticipant>,
        client_preference: livekit::CandidateProtocol,
    ) -> livekit::IceConfig {
        let ice_config = self.ice_config_cache.get(&IceConfigCacheKey {
            room_name: room_name.clone(),
            participant_identity: participant.identity(),
        });

        // CandidateProtocol and ICECandidateType share values (UDP/NONE, TCP, TLS)
        let preferred = self.supported_candidate_protocol(client_preference) as i32;
        if preferred <= ice_config.preference_subscriber {
            return ice_config;
        }
        livekit::IceConfig {
            preference_subscriber: preferred,
            preference_publisher: preferred,
        }
    }

    // supportedCandidateProtocol lowers a preference to a transport the server offers, as TCP mode drops UDP candidates.
    fn supported_candidate_protocol(
        &self,
        cp: livekit::CandidateProtocol,
    ) -> livekit::CandidateProtocol {
        let tcp_enabled = self.config.rtc.rtc_config.tcp_port != 0;
        match () {
            _ if cp == livekit::CandidateProtocol::Tls && self.config.is_turns_enabled() => {
                livekit::CandidateProtocol::Tls
            }
            _ if (cp == livekit::CandidateProtocol::Tcp
                || cp == livekit::CandidateProtocol::Tls)
                && tcp_enabled =>
            {
                livekit::CandidateProtocol::Tcp
            }
            _ => livekit::CandidateProtocol::Udp,
        }
    }

    // getSigningKeyPair prefers the key that signed the join token so refreshed tokens stay valid when other keys are rotated.
    fn get_signing_key_pair(&self, api_key: &str) -> Result<(String, String), Error> {
        if let Some(secret) = self.config.keys.get(api_key)
            && !api_key.is_empty()
            && !secret.is_empty()
        {
            return Ok((api_key.to_string(), secret.clone()));
        }
        self.get_first_key_pair()
    }

    // Go ranges over the map and returns its first pair, which is any of them; so does this.
    fn get_first_key_pair(&self) -> Result<(String, String), Error> {
        if let Some((key, secret)) = self.config.keys.iter().next() {
            return Ok((key.clone(), secret.clone()));
        }
        Err(Error::NoApiKeysConfigured)
    }
}

impl RoomManager {
    // `MultitonService.Replace` for the room's topic: registers the room manager as the room's
    // server, in place of one registered before.
    fn replace_room_server(&self, topic: &routing::RoomTopic) -> routing::ServerId {
        let this = self
            .this
            .upgrade()
            .expect("the room manager is alive while it works");
        let id = self.bus.register_room_server(topic, this);
        self.room_servers.lock().insert(topic.clone(), id);
        id
    }

    // The kill function that `Replace` returns: it kills only the server it registered.
    fn kill_room_server(&self, topic: &routing::RoomTopic, id: routing::ServerId) {
        self.bus.deregister_room_server(topic, id);
        let mut servers = self.room_servers.lock();
        if servers.get(topic) == Some(&id) {
            servers.remove(topic);
        }
    }

    fn replace_participant_server(&self, topic: &routing::ParticipantTopic) -> routing::ServerId {
        let this = self
            .this
            .upgrade()
            .expect("the room manager is alive while it works");
        let id = self.bus.register_participant_server(topic, this);
        self.participant_servers.lock().insert(topic.clone(), id);
        id
    }

    fn kill_participant_server(&self, topic: &routing::ParticipantTopic, id: routing::ServerId) {
        self.bus.deregister_participant_server(topic, id);
        let mut servers = self.participant_servers.lock();
        if servers.get(topic) == Some(&id) {
            servers.remove(topic);
        }
    }
}

// `rpc.RoomServerImpl`, which the room manager implements upstream with the methods above.
impl routing::RoomServerImpl for RoomManager {
    fn delete_room(
        &self,
        req: &livekit::DeleteRoomRequest,
    ) -> Result<livekit::DeleteRoomResponse, routing::PsrpcError> {
        RoomManager::delete_room(self, req).map_err(Into::into)
    }

    fn send_data(
        &self,
        req: &livekit::SendDataRequest,
    ) -> Result<livekit::SendDataResponse, routing::PsrpcError> {
        RoomManager::send_data(self, req).map_err(Into::into)
    }

    fn update_room_metadata(
        &self,
        req: &livekit::UpdateRoomMetadataRequest,
    ) -> Result<livekit::Room, routing::PsrpcError> {
        RoomManager::update_room_metadata(self, req).map_err(Into::into)
    }

    fn list_participants(
        &self,
        req: &livekit::ListParticipantsRequest,
    ) -> Result<livekit::ListParticipantsResponse, routing::PsrpcError> {
        RoomManager::list_participants(self, req).map_err(Into::into)
    }

    fn get_participant(
        &self,
        req: &livekit::RoomParticipantIdentity,
    ) -> Result<livekit::ParticipantInfo, routing::PsrpcError> {
        RoomManager::get_participant(self, req).map_err(Into::into)
    }
}

// `rpc.ParticipantServerImpl`, likewise.
impl routing::ParticipantServerImpl for RoomManager {
    fn remove_participant(
        &self,
        req: &livekit::RoomParticipantIdentity,
    ) -> Result<livekit::RemoveParticipantResponse, routing::PsrpcError> {
        RoomManager::remove_participant(self, req).map_err(Into::into)
    }

    fn mute_published_track(
        &self,
        req: &livekit::MuteRoomTrackRequest,
    ) -> Result<livekit::MuteRoomTrackResponse, routing::PsrpcError> {
        RoomManager::mute_published_track(self, req).map_err(Into::into)
    }

    fn update_participant(
        &self,
        req: &livekit::UpdateParticipantRequest,
    ) -> Result<livekit::ParticipantInfo, routing::PsrpcError> {
        RoomManager::update_participant(self, req).map_err(Into::into)
    }

    fn update_subscriptions(
        &self,
        req: &livekit::UpdateSubscriptionsRequest,
    ) -> Result<livekit::UpdateSubscriptionsResponse, routing::PsrpcError> {
        RoomManager::update_subscriptions(self, req).map_err(Into::into)
    }

    fn forward_participant(
        &self,
        req: &livekit::ForwardParticipantRequest,
    ) -> Result<livekit::ForwardParticipantResponse, routing::PsrpcError> {
        RoomManager::forward_participant(self, req).map_err(Into::into)
    }

    fn move_participant(
        &self,
        req: &livekit::MoveParticipantRequest,
    ) -> Result<livekit::MoveParticipantResponse, routing::PsrpcError> {
        RoomManager::move_participant(self, req).map_err(Into::into)
    }

    fn perform_rpc(
        &self,
        req: &livekit::PerformRpcRequest,
    ) -> Result<livekit::PerformRpcResponse, routing::PsrpcError> {
        RoomManager::perform_rpc(self, req).map_err(Into::into)
    }
}

// `rpc.RoomManagerServerImpl`, which the bus calls for the router's `CreateRoom`.
impl routing::RoomManagerServerImpl for RoomManager {
    fn create_room(
        &self,
        req: &livekit::CreateRoomRequest,
    ) -> Result<livekit::Room, routing::Error> {
        RoomManager::create_room(self, req).map_err(routing::Error::from)
    }
}

// `persistRoomForParticipantCount`, a closure of `StartSession` upstream, which `OnClose` of
// the participant calls too.
fn persist_room_for_participant_count(
    room_store: &dyn ObjectStore,
    room: &Room,
    participant: &dyn types::LocalParticipant,
    proto: &livekit::Room,
) {
    if !participant.hidden() && !room.is_closed() {
        let err = room_store.store_room(proto, room.internal().as_ref());
        if let Err(err) = err {
            errorw!(logger::get_logger(), "could not store room", err);
        }
    }
}

// `r == lastSeenRoom` of two rooms that may be nil: the same one, or none both times.
fn same_room(a: &Option<Arc<Room>>, b: &Option<Arc<Room>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        _ => false,
    }
}

// `room.GetParticipantRequestSource(...) == requestSource`: the same source.
fn same_source(a: &Arc<dyn MessageSource>, b: &Arc<dyn MessageSource>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

// `pi.Client.GetSdk()`
fn client_sdk(pi: &routing::ParticipantInit) -> livekit::client_info::Sdk {
    pi.client
        .as_ref()
        .map(|client| client.sdk())
        .unwrap_or_default()
}

// `pi.Client.Protocol`, which the original reads without checking for nil
fn client_protocol(pi: &routing::ParticipantInit) -> i32 {
    pi.client
        .as_ref()
        .expect("invalid memory address or nil pointer dereference")
        .protocol
}

// `participant.GetClientInfo().GetSdk()`
fn participant_sdk(participant: &Arc<dyn types::LocalParticipant>) -> livekit::client_info::Sdk {
    participant
        .get_client_info()
        .map(|client| client.sdk())
        .unwrap_or_default()
}

// Go's `time.NewTicker(d)`: the first tick comes after `d`, and ticks that the receiver is
// too slow for are dropped.
fn new_ticker(d: Duration) -> tokio::time::Interval {
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + d.to_std(), d.to_std());
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker
}

// Waits for `f` on the caller's thread, as the original's goroutine waits on a channel; a
// worker of a multi-threaded runtime tells the runtime so.
fn block_on<F: Future>(f: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(f))
        }
        _ => time::runtime().block_on(f),
    }
}

// ------------------------------------

// One address of each family, a public one where there is one: a client needs no more, and
// asks every server it is given.
fn own_stun_servers(addresses: Vec<SocketAddr>) -> Vec<String> {
    [SocketAddr::is_ipv4, SocketAddr::is_ipv6]
        .iter()
        .filter_map(|family| {
            let mut of_family = addresses.iter().filter(|a| family(a));
            let first = of_family.clone().next();
            of_family.find(|a| is_public(&a.ip())).or(first)
        })
        .map(SocketAddr::to_string)
        .collect()
}

fn ice_server_for_stun_servers(servers: &[impl AsRef<str>]) -> livekit::IceServer {
    let mut ice_server = livekit::IceServer::default();
    for stun_server in servers {
        ice_server
            .urls
            .push(format!("stun:{}", stun_server.as_ref()));
    }
    ice_server
}

// ------------------------------------

// `participantReq`: what the requests that name a room and a participant have in common.
trait ParticipantReq {
    fn get_room(&self) -> &str;
    fn get_identity(&self) -> &str;
}

macro_rules! participant_req {
    ($($t:ty),*) => {
        $(impl ParticipantReq for $t {
            fn get_room(&self) -> &str {
                &self.room
            }
            fn get_identity(&self) -> &str {
                &self.identity
            }
        })*
    };
}

participant_req!(
    livekit::RoomParticipantIdentity,
    livekit::MuteRoomTrackRequest,
    livekit::UpdateParticipantRequest,
    livekit::UpdateSubscriptionsRequest
);

// ------------------------------------

struct RoomManagerParticipantHelper {
    // the room holds the participant, which holds its helper: see the header
    room: Weak<Room>,
    codec_regression_threshold: i64,
}

impl types::LocalParticipantHelper for RoomManagerParticipantHelper {
    fn get_participant_info(
        &self,
        p_id: &livekit::ParticipantId,
    ) -> Option<livekit::ParticipantInfo> {
        let room = self.room.upgrade()?;
        if let Some(p) = room.get_participant_by_id(p_id) {
            return Some(p.to_proto());
        }
        None
    }

    fn get_region_settings(&self, _ip: &str) -> Option<livekit::RegionSettings> {
        None
    }

    fn get_subscriber_forwarder_state(
        &self,
        _lp: Arc<dyn types::LocalParticipant>,
    ) -> Result<HashMap<livekit::TrackId, livekit::RtpForwarderState>, rtc::Error> {
        Ok(HashMap::new())
    }

    // a room that is gone resolves nothing
    fn resolve_media_track(
        &self,
        lp: Arc<dyn types::LocalParticipant>,
        track_id: &livekit::TrackId,
    ) -> types::MediaResolverResult {
        match self.room.upgrade() {
            Some(room) => room.resolve_media_track_for_subscriber(lp, track_id),
            None => types::MediaResolverResult::default(),
        }
    }

    fn resolve_data_track(
        &self,
        lp: Arc<dyn types::LocalParticipant>,
        track_id: &livekit::TrackId,
    ) -> types::DataResolverResult {
        match self.room.upgrade() {
            Some(room) => room.resolve_data_track_for_subscriber(lp, track_id),
            None => types::DataResolverResult::default(),
        }
    }

    // a room that is gone has no participants
    fn should_regress_codec(&self) -> bool {
        let participant_count = self
            .room
            .upgrade()
            .map(|room| room.get_participant_count())
            .unwrap_or_default();
        self.codec_regression_threshold == 0
            || (participant_count as i64) < self.codec_regression_threshold
    }

    fn get_cached_reliable_data_message(
        &self,
        seqs: &HashMap<livekit::ParticipantId, u32>,
    ) -> Vec<Arc<types::DataMessageCache>> {
        match self.room.upgrade() {
            Some(room) => room.get_cached_reliable_data_message(seqs),
            None => Vec::new(),
        }
    }

    fn is_migrating_out(&self, _lp: Arc<dyn types::LocalParticipant>) -> bool {
        false
    }
}

// resumeCandidateProtocol uses the preference sent on resume, and the one from join when none was sent.
fn resume_candidate_protocol(
    requested: livekit::CandidateProtocol,
    joined: livekit::CandidateProtocol,
) -> livekit::CandidateProtocol {
    if requested != livekit::CandidateProtocol::Udp {
        return requested;
    }
    joined
}

#[cfg(test)]
#[path = "roommanager_test.rs"]
mod roommanager_test;

#[cfg(test)]
#[path = "roommanager_teardown_test.rs"]
mod roommanager_teardown_test;

#[cfg(test)]
#[path = "roommanager_token_test.rs"]
mod roommanager_token_test;

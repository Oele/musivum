//! LiveKit's `pkg/service`, as far as one node needs it: the outer layer that clients and
//! API callers talk to.
//!
//! Musivum is a library first: it does not own the HTTP server. What it offers here are
//! functions over the `http` crate's request types (`http::request::Parts`, its headers,
//! URI and extensions), which any server calls, and a WebSocket that comes in through the
//! small trait [`SignalWebSocket`]. Upstream this layer is middleware and handlers of Go's
//! `net/http`; here a function answers what the middleware would have done (grants put
//! into the request's extensions, or a status with a text), and the server writes the
//! response.
//!
//! - [`ApiKeyAuthMiddleware`] (`auth.rs`): the access token of a request, verified; the
//!   permission checks on the grants it carries.
//! - [`validate_connect_request`], [`parse_client_info`], [`augment_client_info`] and the
//!   other helpers of `utils.rs`.
//! - [`WsSignalConnection`] (`wsprotocol.rs`): requests and responses over the signalling
//!   WebSocket, in protobuf or in its JSON form.
//! - [`LocalStore`], [`StandardRoomAllocator`] and the traits they implement
//!   (`interfaces.rs`): the rooms and participants of the node.
//! - [`RoomManager`] (`roommanager.rs`): the rooms of the node, the sessions of their
//!   participants and the room-side operations of the room API; [`SignalServer`]
//!   (`signal.rs`): where a session started through the router reaches the room manager.
//! - [`RtcService`] (`rtcservice.rs`): the signalling endpoint a client connects to (`/rtc`,
//!   `/rtc/v1` and their `validate`), which hands a server an [`RtcUpgrade`] to run on the
//!   upgraded socket.
//! - [`RoomService`] (`roomservice.rs`): LiveKit's room API, which calls into the rooms and
//!   participants of the node through the clients of `routing`; and its Twirp server
//!   [`RoomServiceServer`] (`twirp.rs`), a function from a request's parts and body to the
//!   response, with the hooks that log and count the calls.
//!
//! - [`new_turn_server`] (`turn.rs`, with `turnrelay.rs`, `turnquota.rs` and
//!   `turnpermission.rs`): the embedded TURN server, pion/turn's (`webrtc::turn`) as LiveKit
//!   configures it, and [`TurnAuthHandler`], the credentials the room manager hands to clients
//!   for it; `proxyproto.rs` (written new) the PROXY protocol listener in front of TURN over
//!   TLS.
//!
//! [`useragent`] is written new: it stands in for the user agent parser the original uses. So
//! is `protojson.rs`: the JSON form of the room API's messages as Go's `protojson` writes them.
//!
//! Not ported, with what they test (agents, egress, ingress, SIP, WHIP and the Redis store are
//! left out): upstream's test files of LiveKit v1.14.0 agenthandler_test.go,
//! egress_stop_test.go, export_test.go (livekit/livekit#5251, the retries of egress and
//! ingress), ingress_retry_test.go, redisstore_ingress_test.go, redisstore_internal_test.go,
//! sip_test.go and whipservice_test.go.

mod apibudget;
mod auth;
mod errors;
mod interfaces;
mod localstore;
mod protojson;
pub mod proxyproto;
mod revoketokenclient;
mod roomallocator;
mod roommanager;
mod roomnamelocks;
mod roomservice;
mod rtcservice;
mod signal;
mod turn;
mod turnpermission;
mod turnquota;
mod turnrelay;
mod twirp;
pub mod useragent;
mod utils;
mod wsprotocol;

pub use apibudget::*;
pub use auth::*;
pub use errors::*;
pub use interfaces::*;
pub use localstore::*;
pub use revoketokenclient::*;
pub use roomallocator::*;
pub use roommanager::*;
pub use roomservice::*;
pub use rtcservice::*;
pub use signal::*;
pub use turn::*;
pub use twirp::*;
pub use utils::*;
pub use wsprotocol::*;

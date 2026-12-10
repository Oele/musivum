// Ported from LiveKit, pkg/limits/doc.go, which upstream added after v1.13.11.
// Copyright 2026 LiveKit, Inc. Licensed under the Apache License, Version 2.0.
// Changes: translated from Go to Rust. The package doc is this module's. Its files
// agentroutes.go and agentstreams.go, bounds for agent endpoints, are not ported: musivum has
// no agents. depguard's rule that the package imports only the standard library is kept by
// these files importing nothing.
// Has upstream's fixes after v1.13.11: 042900449 (livekit/livekit#5335), which added the file.

//! The fixed bounds that protect the server from client input.
//!
//! A bound belongs here when it caps memory, CPU, or log and metric volume that a
//! client can drive, and operators do not need to change it. Other values go elsewhere:
//!   - a limit that an operator may want to change goes in config.LimitConfig
//!   - a value that a wire format defines stays next to its codec or protocol code
//!   - a tuning value (timeouts, intervals, estimator settings) stays where it is used
//!
//! Each bound documents what it bounds and what happens to input over it. A bound
//! that derives from another is written as an expression of that bound.
//!
//! This package imports only the standard library (enforced by depguard), so that
//! any package can use it and packages that cannot import each other, such as rtc
//! and sfu, can share a bound.

mod decode;
mod request;
mod room;
mod stream;
mod telemetry;
mod track;
mod transport;

pub use decode::*;
pub use request::*;
pub use room::*;
pub use stream::*;
pub use telemetry::*;
pub use track::*;
pub use transport::*;

//! What musivum uses of `github.com/pion/interceptor`, ported: the recorder that builds
//! transport-wide congestion control feedback ([`twcc`]). The interceptors themselves are not
//! here; LiveKit does its feedback outside of pion's interceptor chain. Also here: the
//! description of a negotiated header extension ([`RtpHeaderExtension`]) and the FlexFEC-03
//! encoder (`flexfec`).

mod internal;
mod streaminfo;

// The FlexFEC-03 encoder, which `sfu::flexfec`'s encoder makes downstream repairs with, and
// the tests of `sfu::flexfec` their FEC packets.
pub mod flexfec;
pub mod twcc;

pub use streaminfo::*;

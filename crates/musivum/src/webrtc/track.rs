// Ported from pion/webrtc (as LiveKit builds it: livekit/webrtc-pion v4.2.25-warp.5),
// track_local.go, track_remote.go, rtpsender.go, rtpreceiver.go, rtptransceiver.go,
// rtpsendparameters.go, rtpencodingparameters.go and errors.go; `StreamInfo` is from
// pion/interceptor, streaminfo.go at v0.1.51 (its `RTPHeaderExtension` is in
// `webrtc::interceptor`).
// Copyright (c) The Pion community <https://pion.ly>. Licensed under the MIT License.
// Changes: translated from Go to Rust. Only the declarations are here, and of them only what
// LiveKit's `pkg/sfu` calls: pion's structs `TrackRemote`, `RTPSender`, `RTPReceiver` and
// `RTPTransceiver` are traits with those methods, so that a test can stand in for the peer
// connection (`webrtc::peerconnection` has the real ones). `RTPSender.ReplaceTrack` and
// `RTPTransceiver.Stop`, which `pkg/rtc` calls to use a transceiver again, have a body here
// that refuses, so that a stand-in need not have them. Left out because nothing calls
// them: `TrackLocalWriter.Write`, `TrackLocalContext.ID` and `.RTCPReader`, `StreamInfo.ID`
// and `.Attributes`. Of the errors only those
// that LiveKit's code names are here (one of them, `ErrStreamClosed`, is pion/sctp's, from
// stream.go at v1.12.0), and `Other` for what the library underneath says.
// RFC 9335 header encryption (Cryptex), new in v4.2.25-warp.5 (`RTPTransceiver.
// RTPHeaderEncryptionNegotiated`, its errors, and rtpheaderencryptionpolicy.go with its
// test), is not here: LiveKit neither sets the policy nor asks the transceiver.
// `PacketSink` is new: it stands where pion has its buffer factory, and is told what pion
// tells its interceptors about streams. `TrackLocal::bindable_codecs` is new too: it stands
// for LiveKit's assertion of a local track to `interface{ BindableCodecs() ... }` in
// pkg/rtc/transport.go (since 8eb162f1, livekit/livekit#5117), which Rust cannot make on a
// trait object; a track without the method answers `None`. The traits that stand for pion's types have `Any` as
// a supertrait, so that the ported code can get the layer's type back where it holds one
// behind the trait (`Arc<dyn RtpSender>` coerces to `Arc<dyn Any + Send + Sync>`, then
// `downcast`), as Go code gets a pion pointer back from an interface.

//! The seam between the ported media code and the peer connection: what `pkg/sfu` takes from
//! pion's `webrtc` package as behaviour. A down track is a [`TrackLocal`] that the connection
//! binds; what it writes goes through a [`TrackLocalWriter`]; a published stream is a
//! [`TrackRemote`] with an [`RtpReceiver`]; what a connection receives comes out at a
//! [`PacketSink`].
//!
//! Nothing here knows the WebRTC library.

use std::any::Any;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use bytes::Bytes;

use super::interceptor::RtpHeaderExtension;
use super::{
    RtcpFeedback, RtpCodecParameters, RtpCodecType, RtpCodingParameters,
    RtpHeaderExtensionParameter, RtpParameters, Ssrc,
};
use super::{rtcp, rtp};
use crate::go::time::Time;

/// The errors of pion's `webrtc` package that LiveKit's code tells apart, Go's
/// `io.ErrClosedPipe`, which a write to a connection that is gone (or not up yet) returns,
/// and pion/sctp's `ErrStreamClosed`, which a write to a data channel that was closed returns.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// ErrConnectionClosed indicates an operation executed after connection
    /// has already been closed.
    #[error("connection closed")]
    ConnectionClosed,
    /// ErrCodecNotFound is returned when a codec search to the Media Engine fails.
    #[error("codec not found")]
    CodecNotFound,
    /// ErrUnsupportedCodec indicates the remote peer doesn't support the requested codec.
    #[error("unable to start track, codec is not supported by remote")]
    UnsupportedCodec,
    /// Go's `io.ErrClosedPipe`.
    #[error("io: read/write on closed pipe")]
    ClosedPipe,
    /// ErrStreamClosed is returned when a write is attempted on a closed stream: a data
    /// channel that was closed, by either side.
    #[error("stream closed")]
    StreamClosed,
    /// What the WebRTC library said, as text.
    #[error("{0}")]
    Other(String),
}

/// TrackLocalWriter is the Writer for outbound RTP Packets.
pub trait TrackLocalWriter: Send + Sync {
    /// WriteRTP encrypts a RTP packet and writes to the connection
    ///
    /// The packet goes out with the SSRC, payload type and sequence number the header has
    /// (the track's own stream or its retransmission stream), followed by
    /// `header.padding_size` octets of padding when `header.padding` is set. What is returned
    /// is the size of the packet before encryption. [`Error::ClosedPipe`] says that the
    /// connection is not up, or that the track was unbound.
    fn write_rtp(&self, header: &rtp::Header, payload: &[u8]) -> Result<usize, Error>;
}

/// TrackLocalContext is the Context passed when a TrackLocal has been Binded/Unbinded from a PeerConnection, and used
/// in Interceptors.
pub trait TrackLocalContext: Send + Sync {
    /// CodecParameters returns the negotiated RTPCodecParameters. These are the codecs supported by both
    /// PeerConnections and the PayloadTypes
    fn codec_parameters(&self) -> Vec<RtpCodecParameters>;

    /// HeaderExtensions returns the negotiated RTPHeaderExtensionParameters. These are the header extensions supported by
    /// both PeerConnections and the URI/IDs
    fn header_extensions(&self) -> Vec<RtpHeaderExtensionParameter>;

    /// SSRC returns the negotiated SSRC of this track
    fn ssrc(&self) -> Ssrc;

    /// SSRCRetransmission returns the negotiated SSRC used to send retransmissions for this track
    ///
    /// 0 when no retransmission stream was negotiated.
    fn ssrc_retransmission(&self) -> Ssrc;

    /// SSRCForwardErrorCorrection returns the negotiated SSRC to send forward error correction for this track
    ///
    /// 0 when no forward error correction stream was negotiated.
    fn ssrc_forward_error_correction(&self) -> Ssrc;

    /// WriteStream returns the WriteStream for this TrackLocal. The implementer writes the outbound
    /// media packets to it
    fn write_stream(&self) -> Arc<dyn TrackLocalWriter>;
}

/// TrackLocal is an interface that controls how the user can send media
/// The user can provide their own TrackLocal implementations, or use
/// the implementations in pkg/media.
pub trait TrackLocal: Any + Send + Sync {
    /// Bind should implement the way how the media data flows from the Track to the PeerConnection
    /// This will be called internally after signaling is complete and the list of available
    /// codecs has been determined
    ///
    /// The context may be kept: LiveKit's down track finishes binding later, when its
    /// receiver is ready.
    fn bind(&self, t: Arc<dyn TrackLocalContext>) -> Result<RtpCodecParameters, Error>;

    /// Unbind should implement the teardown logic when the track is no longer needed. This happens
    /// because a track has been stopped.
    fn unbind(&self, t: Arc<dyn TrackLocalContext>) -> Result<(), Error>;

    /// ID is the unique identifier for this Track. This should be unique for the
    /// stream, but doesn't have to globally unique. A common example would be 'audio' or 'video'
    /// and StreamID would be 'desktop' or 'webcam'
    fn id(&self) -> String;

    /// RID is the RTP Stream ID for this track.
    fn rid(&self) -> String;

    /// StreamID is the group this track belongs too. This must be unique
    fn stream_id(&self) -> String;

    /// Kind controls if this TrackLocal is audio or video
    fn kind(&self) -> RtpCodecType;

    /// Not pion's: the codecs `bind` can pick, for a track that has LiveKit's
    /// `BindableCodecs()` (its down track), `None` for one that does not.
    fn bindable_codecs(&self) -> Option<Vec<RtpCodecParameters>> {
        None
    }
}

/// TrackRemote represents a single inbound source of media.
///
/// These are the methods of pion's struct that LiveKit's `sfu.TrackRemote` interface names.
/// `Read`, which LiveKit uses once to wait for a first packet, has no place here: the
/// connection announces a track when its first packet has come.
pub trait TrackRemote: Any + Send + Sync {
    /// ID is the unique identifier for this Track. This should be unique for the
    /// stream, but doesn't have to globally unique. A common example would be 'audio' or 'video'
    /// and StreamID would be 'desktop' or 'webcam'
    fn id(&self) -> String;

    /// RID gets the RTP Stream ID of this Track
    /// With Simulcast you will have multiple tracks with the same ID, but different RID values.
    /// In many cases a TrackRemote will not have an RID, so it is important to assert it is non-zero
    fn rid(&self) -> String;

    /// Msid gets the Msid of the track.
    fn msid(&self) -> String;

    /// SSRC gets the SSRC of the track.
    fn ssrc(&self) -> Ssrc;

    /// RtxSSRC returns the RTX SSRC for a track, or 0 if track does not have a separate RTX stream.
    fn rtx_ssrc(&self) -> Ssrc;

    /// StreamID is the group this track belongs to. This must be unique.
    fn stream_id(&self) -> String;

    /// Kind gets the Kind of the track.
    fn kind(&self) -> RtpCodecType;

    /// Codec gets the Codec of the track.
    fn codec(&self) -> RtpCodecParameters;
}

/// RTPEncodingParameters provides information relating to both encoding and decoding.
/// This is a subset of the RFC since Pion WebRTC doesn't implement encoding itself
/// http://draft.ortc.org/#dom-rtcrtpencodingparameters
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RtpEncodingParameters {
    pub rtp_coding_parameters: RtpCodingParameters,
}

impl Deref for RtpEncodingParameters {
    type Target = RtpCodingParameters;
    fn deref(&self) -> &RtpCodingParameters {
        &self.rtp_coding_parameters
    }
}

impl DerefMut for RtpEncodingParameters {
    fn deref_mut(&mut self) -> &mut RtpCodingParameters {
        &mut self.rtp_coding_parameters
    }
}

/// RTPSendParameters contains the RTP stack settings used by receivers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RtpSendParameters {
    pub rtp_parameters: RtpParameters,
    pub encodings: Vec<RtpEncodingParameters>,
}

impl Deref for RtpSendParameters {
    type Target = RtpParameters;
    fn deref(&self) -> &RtpParameters {
        &self.rtp_parameters
    }
}

impl DerefMut for RtpSendParameters {
    fn deref_mut(&mut self) -> &mut RtpParameters {
        &mut self.rtp_parameters
    }
}

/// RTPSender allows an application to control how a given Track is encoded and transmitted to a remote peer.
pub trait RtpSender: Any + Send + Sync {
    /// GetParameters describes the current configuration for the encoding and
    /// transmission of media on the sender's track.
    fn get_parameters(&self) -> RtpSendParameters;

    /// ReplaceTrack replaces the track currently being used as the sender's source with a new TrackLocal.
    /// The new track must be of the same media kind (audio, video, etc) and switching the track should not
    /// require negotiation.
    ///
    /// `None` takes the track away and leaves the sender without one. An implementation that
    /// cannot do this says so with an error, which is what this body does.
    fn replace_track(&self, _track: Option<Arc<dyn TrackLocal>>) -> Result<(), Error> {
        Err(Error::Other(
            "ReplaceTrack is not supported by this RTPSender".to_string(),
        ))
    }
}

/// An RTPReceiver allows an application to inspect the receipt of a TrackRemote.
pub trait RtpReceiver: Any + Send + Sync {
    /// GetParameters describes the current configuration for the encoding and
    /// transmission of media on the receiver's track.
    fn get_parameters(&self) -> RtpParameters;
}

/// RTPTransceiver represents a combination of an RTPSender and an RTPReceiver that share a common mid.
pub trait RtpTransceiver: Any + Send + Sync {
    /// Sender returns the RTPTransceiver's RTPSender if it has one.
    fn sender(&self) -> Option<Arc<dyn RtpSender>>;

    /// Mid gets the Transceiver's Mid value. When not already set, this value will be set in CreateOffer or CreateAnswer.
    fn mid(&self) -> String;

    /// Stop irreversibly stops the RTPTransceiver.
    ///
    /// An implementation that cannot do this says so with an error, which is what this body
    /// does.
    fn stop(&self) -> Result<(), Error> {
        Err(Error::Other(
            "Stop is not supported by this RTPTransceiver".to_string(),
        ))
    }
}

/// StreamInfo is the Context passed when a StreamLocal or StreamRemote has been Binded or Unbinded.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamInfo {
    pub ssrc: u32,
    pub ssrc_retransmission: u32,
    pub ssrc_forward_error_correction: u32,
    pub payload_type: u8,
    pub payload_type_retransmission: u8,
    pub payload_type_forward_error_correction: u8,
    pub rtp_header_extensions: Vec<RtpHeaderExtension>,
    pub mime_type: String,
    pub clock_rate: u32,
    pub channels: u16,
    pub sdp_fmtp_line: String,
    pub rtcp_feedback: Vec<RtcpFeedback>,
}

/// Where a connection hands over what it receives: the counterpart of pion's buffer factory
/// (`SettingEngine.BufferFactory`, through which LiveKit gets every packet per SSRC right
/// after decryption) and of what pion tells its interceptors about streams (`BindRemoteStream`,
/// which is how LiveKit learns what a stream is, and `BindLocalStream`).
///
/// A connection calls its sink from one place at a time and in the order things happened; it
/// holds no lock of its own while it does, so a sink may call back into the connection.
pub trait PacketSink: Send + Sync {
    /// An RTP packet as it arrived, whole, on whatever SSRC: media, retransmissions, forward
    /// error correction and padding-only packets alike. `arrival` is when the datagram was
    /// read from the socket.
    fn on_rtp(&self, ssrc: Ssrc, packet: Bytes, arrival: Time);

    /// A compound RTCP packet as it arrived: reports and feedback about what the connection
    /// receives and about what it sends. `rtcp::packet::marshal` makes the bytes of it, for
    /// code that reads RTCP as pion hands it over.
    fn on_rtcp(&self, packets: &[Box<dyn rtcp::Packet>], arrival: Time);

    /// BindRemoteStream of pion's interceptors: a stream of the remote side was identified.
    /// It comes before the first packet of that stream.
    fn bind_remote_stream(&self, _info: &StreamInfo) {}

    /// UnbindRemoteStream of pion's interceptors: the stream was removed.
    fn unbind_remote_stream(&self, _info: &StreamInfo) {}

    /// BindLocalStream of pion's interceptors: a stream the connection sends. It comes when
    /// the track of a sender was bound (after its `bind` has returned), with the codec the
    /// track chose.
    fn bind_local_stream(&self, _info: &StreamInfo) {}

    /// UnbindLocalStream of pion's interceptors: the track of that stream was unbound (after
    /// its `unbind` has returned). `info` is what the stream was bound with.
    fn unbind_local_stream(&self, _info: &StreamInfo) {}

    /// The connection has closed. It comes once, after the last packet and the last other
    /// call, and nothing comes after it: the connection lets go of its sink then.
    fn closed(&self) {}
}

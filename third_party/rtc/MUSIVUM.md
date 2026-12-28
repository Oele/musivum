# rtc, with pion's sender codecs, pion's msid for a replaced track, pion's rule for reusing a transceiver, pion's stop of a transceiver, and pion's widening of a direction at an offer

This directory is the crate `rtc` 0.21.5 of webrtc-rs (https://github.com/webrtc-rs/rtc, MIT
or Apache-2.0: the two licence files here are that repository's) as published on crates.io,
with five source changes recorded in `MUSIVUM.patch`. Of the published crate only `src`, `Cargo.toml` (unchanged),
the licences and the README are here: its examples, tests, documents and scripts are not
needed to build it as a dependency. The README links to the upstream checkout for those files.

The first change: `RTCRtpSenderInternal::get_parameters`
(`src/rtp_transceiver/rtp_sender/internal.rs`) gives the media engine's codecs of the sender's
kind until the sender has codecs of its own (from codec preferences, a track's encodings or a
negotiation), as pion's `RTPSender.GetParameters` does (`RTPTransceiver.getCodecs`). The crate
gives none until then.

Why: LiveKit, which Musivum is a port of, reads a sender's codecs before it has set any
preferences (`configureSenderCodecs`, `configureSenderAudio` in `pkg/rtc/transport.go`) and
sets preferences made from them. Tests: `test_sender_codecs_before_preferences`,
`test_codec_preferences_leave_repair_codecs_out` and `test_codec_preferences_outlive_an_answer`
(in `crates/musivum/src/webrtc/peerconnection/peerconnection_test.rs`; the last two configure a
sender as LiveKit does). Each fails on the published crate.

Up to 0.21.4 this change was one of five places where the copy gave a transceiver's codecs as
pion has them (proposed upstream as webrtc-rs/rtc#328, an issue, 2026-11-15). 0.21.5 does the
rest itself (webrtc-rs/rtc#430, which closes #328): codec preferences reach the description as
they were given (`sprop-stereo=1` in Opus's fmtp line, NACK left out), they outlive an answer
and the other side's next offer, a remote description gives a section's codecs to that
section's receiver, and preferences that leave repair codecs out have none added. So those
four places went, with `filter_unattached_rtx` (upstream resolves an RTX without its codec
itself); the tests that pinned them (`test_codec_preferences_reach_the_description`,
`test_codec_preferences_outlive_an_offer`, `test_media_after_a_renegotiation_has_its_codec`)
pass on the published crate. One difference
from pion is left: once negotiated, a sender's codecs are those of the answer (its fmtp line,
so without `sprop-stereo=1` when a browser answered), where pion's are the preference.
LiveKit's downtrack reads a codec's fmtp line only for RED, so the last assertion of
`test_codec_preferences_outlive_an_answer` now expects the negotiated codec, with a comment.

The second change: `RTCRtpSenderInternal::replace_track` (same file) makes the new track the
one the sender names in `a=msid` in the next description, as pion does (it writes the sender's
current track there) and as the crate did up to 0.21.4. 0.21.5 (webrtc-rs/rtc#425) keeps the
first track's stream and track id for good, as browsers do.

Why: LiveKit gives a sender its track with `ReplaceTrack` where the description has to name
that track: a migrating participant's senders are made from a kind and given their tracks later
(`AddTransceiverFromKind`, `SetSender(sender, nil)`), and a subscription that comes back takes
a cached transceiver with `ReplaceTrack` (`pkg/rtc/mediatracksubscriptions.go`). The client
learns which participant and track a section carries from its `a=msid`. Tests:
`test_replace_track` and `test_sender_of_a_transceiver_from_kind`. Both fail on the published
crate.

The third change: `RTCPeerConnection::add_track` (`src/peer_connection/mod.rs`) reuses a
transceiver only where pion's `AddTrack` does, `RTCRtpTransceiverInternal::is_send_allowed`
(`src/rtp_transceiver/internal.rs`, pion's `RTPTransceiver.isSendAllowed`, pion/webrtc v4 as
LiveKit builds it: livekit/webrtc-pion v4.2.25-warp.5): one of the track's kind, not stopped,
without a sender, whose current direction is not sendrecv or sendonly, and whose section the
other side's latest offer did not mark sendonly or inactive. For the last, a transceiver keeps
the direction of its section in the latest remote offer (`current_remote_direction`, pion's
`currentRemoteDirection`), set in `apply_offered_sections` (`src/peer_connection/internal.rs`;
for a transceiver the offer creates, the offered direction, not the one the transceiver is
made with) and cleared by `disassociate`. The crate takes any transceiver of the kind that is
not stopped and has no sender, and adds sending to its direction.

Why: on a single peer connection (LiveKit's `/rtc/v1`, the client offering every time)
LiveKit adds a subscribed track with `AddTrack` on the connection the client publishes on.
The transceiver that received the client's own microphone is audio and has no sender, so
the crate gave it the subscribed track; since 0.21.4 the client's sendonly offer is answered
recvonly there (webrtc-rs/rtc#377), so the subscribed track is never sent. Before that, the
answer was sendrecv, and the client rejected it ("Incompatible receive direction", LiveKit's
Swift SDK 2.21.0) and no media flowed after it. Test:
`test_add_track_takes_only_a_section_the_other_side_receives_on`: the section of the
client's microphone stays recvonly, a section the client offered to receive on is still
taken, and a track with no such section gets a transceiver of its own. It fails on the
published crate.

The fourth change, pion's stop of a transceiver, in two parts:

- `RTCPeerConnection::set_remote_description` (`src/peer_connection/mod.rs`) stops the
  transceiver of a section that a remote offer makes inactive, as pion's
  `SetRemoteDescription` does (livekit/webrtc-pion v4.2.25-warp.5) and as the crate did up to
  0.21.3. 0.21.4 (#377) stops a transceiver only for a rejected section (port 0) and takes
  `a=inactive` for a hold; 0.21.5 (#382, #422) mutes the remote track of an inactive section.
- It stops it as pion's `RTPTransceiver.Stop` does, `RTCRtpTransceiverInternal::stop_as_pion`
  (`src/rtp_transceiver/internal.rs`, with a stop state of its own, `StoppedAsPion`), which
  Musivum's own stop of a transceiver uses too (`RTCRtpTransceiver::stop_as_pion` in
  `src/rtp_transceiver/mod.rs`, called from `crates/musivum/src/webrtc/peerconnection/media.rs`).
  The sender and the receiver stop and the transceiver is stopped for good, as with the
  crate's `stop`; but its section stays in this side's offers and answers, inactive. Since
  0.21.5 (#416) the crate rejects (port 0) a stopped transceiver's section in its next offer,
  and in an answer once the stop is not pending any more, and retires the transceiver when a
  final answer rejects it; pion never rejects a section it has, and neither did the crate up to
  0.21.4. `generate_unmatched_sdp`, `generate_matched_sdp` and `check_remote_description` (in
  `src/peer_connection/internal.rs`) leave such a transceiver's section in, as one that is not
  stopped. When the other side rejects the section, the crate's own rules apply.

Why: a client of LiveKit's JavaScript SDK unpublishes a track with `removeTrack`, which leaves
its sendonly transceiver inactive, and offers the section inactive. Stopping the transceiver is
what unbinds the streams of its receiver, and so ends the track on the server for everybody
subscribed to it: with a muted track only, the browser call's subscriber does not see the camera
unpublished ("bob sees alice unpublish the camera", `tests/call/run.sh musivum`). LiveKit stops
a transceiver itself where a cached one cannot take a returning subscription
(`pkg/rtc/mediatracksubscriptions.go`), and expects its section to stay, inactive, as pion
keeps it; with the crate's stop the client would see the section rejected, and could then use
the m-line for another transceiver. Test: `test_transceiver_stop` (in
`crates/musivum/src/webrtc/peerconnection/peerconnection_test.rs`): the server stops a
transceiver, its next offer has the section inactive (port 9) and so has the client's answer,
and the client's sink is told that the stream is over. It fails on the published crate (the
section is rejected), and without the first part (the client's track is muted, nothing is
unbound). The change breaks one of upstream's tests, `test_answer_direction_follows_remote_offer`
(`tests/answer_direction_hold_unhold.rs`, not in this copy), which expects an inactive offer to
leave the transceiver as it was: Musivum follows pion there, which takes `a=inactive` for a stop.

The fifth change: when a remote offer sends in a section this side did not receive on, the
section's transceiver receives there from then on, as pion's `SetRemoteDescription` has it
(livekit/webrtc-pion v4.2.25-warp.5). `RTCRtpTransceiverInternal::receive_as_pion`
(`src/rtp_transceiver/internal.rs`), called in `apply_offered_sections`
(`src/peer_connection/internal.rs`), makes a sendonly transceiver sendrecv for a sendrecv
section, and an inactive one recvonly for a sendrecv or sendonly section, and gives the
transceiver a receiver if it has none (the crate makes one only for a transceiver made to
receive; pion always does). A stopped transceiver stays as it is.

Why: a client can offer a section to receive on first and send on it later: a browser's
`addTrack` takes a transceiver that has no sender yet. The crate makes a sendonly transceiver for
such an offer, and answers every later one with the directions both sides have, so the answer
stayed sendonly and what the client sent was never received. LiveKit's own clients publish with
`addTransceiver`, which makes a new section, so they did not meet it. Upstream's main branch
makes the transceiver of a recvonly offer recvonly instead (webrtc-rs/rtc#496, after 0.21.5); see
whether this change can go when the copy moves to a version with it. Test:
`test_a_section_first_offered_to_receive_on_is_received_on_later`, with media, its directions
printed by a Go test against pion. It fails on the published crate.

Otherwise the answer to a remote offer is still the crate's intersection of directions, not
pion's, which also narrows the transceiver's own direction (a sendrecv transceiver becomes
sendonly for a recvonly section); the answers are the same, as pion widens it again when the
other side sends.

What went with the move from 0.21.4 to 0.21.5, besides the codecs:

- pion's DTLS retransmission setting (`with_dtls_retransmission_interval`): 0.21.5 has
  `SettingEngineBuilder::with_dtls_flight_interval` (webrtc-rs/rtc#391), which Musivum's
  setting engine uses (`crates/musivum/src/webrtc/peerconnection/settings.rs`). LiveKit sets
  100 ms; the crate's default is a second.
- Data channels made during the SCTP handshake (`create_data_channel` opened a channel at once
  on an association that was still handshaking, and it stayed connecting): fixed upstream in
  #385, as the copy had it. `test_a_data_channel_made_during_the_sctp_handshake_opens`
  (`crates/musivum/src/webrtc/peerconnection/sctp_handshake_test.rs`) passes on the published
  crate, and the copy no longer adapts the crate's own test of a channel dialed at once.

Since 0.21.5 the crate also leaves a retired transceiver out of `get_transceivers` without
renumbering the others. Musivum's connection layer went by the length of that list and so did
not take a transceiver made after one was retired (`sync_transceivers` in
`crates/musivum/src/webrtc/peerconnection/mod.rs`; `tests/call/republish.js` failed 3 of 3:
nobody was subscribed to the camera published again in a recycled m-line).
`test_a_section_rejected_and_taken_again_gets_a_transceiver` checks it.

It is used through `[patch.crates-io]`. To move to a newer rtc: replace the sources with the
new version's and apply `MUSIVUM.patch` (made with `diff -ruN a/src b/src` against the
published crate). If the changes are accepted upstream, this directory goes away; the sender's
codecs, the msid, the transceiver reuse, the stop and the widening have not been proposed there.

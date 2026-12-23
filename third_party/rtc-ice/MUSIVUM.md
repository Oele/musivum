# rtc-ice, with a controlled agent that follows the nomination

This directory is the crate `rtc-ice` 0.21.5 of webrtc-rs (https://github.com/webrtc-rs/rtc,
MIT or Apache-2.0: the two licence files here are that repository's) as published on
crates.io, with three changes, `MUSIVUM.patch`. Of the published crate `src`, `examples` and
`tests` (which its unchanged `Cargo.toml` names, so that `cargo test` runs here), the licences
and the README are here.

The first change is in how a controlled agent (Musivum's side of every peer connection a client
opens, and of those it opens when the client answers as controlling) takes the controlling
agent's nominations, `ControlledSelector::handle_binding_request` and
`handle_success_response` in `src/agent/agent_selector.rs`. It now follows pion's controlled
selector, which LiveKit uses (pion/ice, as LiveKit builds it: livekit/ice v4.4.0-warp.3,
`selection.go`):

- A nomination (a check with USE-CANDIDATE) moves the selected pair of a full agent to its
  pair when another pair is selected already and the new pair's priority is higher (pion's
  `shouldSwitchSelectedPair` and `needsToCheckPriorityOnNominated`; renomination, which rtc
  does not parse, is left out). The crate keeps the first selected pair for good: since
  0.21.3 on purpose, after RFC 8445 Section 8.1.1, which lets a full controlling agent
  nominate once (`test_full_controlled_agent_keeps_the_first_nomination`, which still
  passes: its two nominations have the same priority). Browsers do nominate a better pair
  later, as described below. A lite agent follows every nomination; the crate does that
  itself since 0.21.3, in a branch of its own, which this change leaves as it is.
- A nomination of a pair whose check by this agent has not succeeded yet is remembered on the
  pair (`nominate_on_binding_success`, pion's `nominateOnBindingSuccess`) and selects the pair
  when that check succeeds, by the same rule (there a pair of equal priority too, as pion's
  `HandleSuccessResponse`). The crate dropped it.
- Every check is answered, a nomination too; the crate left a nomination of a pair it had not
  checked yet unanswered.
- A lite agent sends no checks of its own (RFC 8445, Section 7); the crate checks back on a
  check without USE-CANDIDATE. A full agent checks a pair back only while the pair is not
  valid yet or nothing is selected, as pion does (`answer_and_check_back`).

Why: a client's first check usually arrives before its candidates do, so the first pair it
nominates has a peer-reflexive remote; it may then nominate a better pair, of a candidate it
trickled (another address family, a server-reflexive address). The crate went on sending
DTLS and media to the first pair. On a network that drops what comes in on a path the client
no longer uses (a phone's hotspot was one), ICE was connected and the connection never was;
on loopback the packets still arrived, so the browser tests did not see it.

`src/agent/agent_selector_musivum_test.rs` has the tests: a nomination that moves from the
first, peer-reflexive pair to a trickled one; a full agent that keeps a pair of higher
priority; a lite agent that follows every nomination without checks of its own (also on a
check without nomination); a check without nomination that leaves the selected pair. Each
fails on the published crate.

The second change: a candidate signalled at the transport address of a peer-reflexive one takes its place (RFC
8838, Section 11.4; pion's `replaceRedundantPeerReflexiveCandidates`), in
`Agent::trigger_request_connectivity_check` (`src/agent/mod.rs`): at the same index, so its
pairs, the priorities they were made with (pion's `setPriorityOverride`) and the selection
stay, with what was last sent to and received from it (`copyCandidateActivity`). The crate
kept both, the peer-reflexive one first, so the selected pair went on having a
peer-reflexive remote where pion's has the type that was signalled (a relay, say), and a
check from that address found the peer-reflexive pair. Test:
`a_signalled_candidate_takes_the_place_of_a_peer_reflexive_one`. Since 0.21.2 the crate holds
at most `MAX_REMOTE_CANDIDATES` remote candidates; a candidate that takes a peer-reflexive
one's place adds none, so the limit applies only to one that is added (merged by hand when
the copy moved from 0.21.1 to 0.21.2).

The third change is LiveKit's nomination follower (`pkg/rtc/nominationfollower.go`, in
livekit/livekit since 05318853f, livekit/livekit#5333, after the release Musivum is ported
from), in the controlled selector: a full agent follows a nomination of a valid pair of lower
priority, which the first change's rule (pion's) ignores, once the selected pair has had no
STUN request or response for 3 s (`should_follow_nomination` in `src/agent/agent_selector.rs`).
For that a pair records when it last received a request and a success response
(`last_request_received_at`, `last_response_received_at` in `src/candidate/candidate_pair.rs`,
pion's; `on_request_received` and `on_response_received` take the time). Why: when a
client's UDP path dies, Chrome nominates its ICE-TCP pair, of lower priority; the agent kept
the dead pair and the connection failed some 16 s later. LiveKit installs the follower on
pion's agent as a binding request handler, with a map of pairs by address and a switch to
turn it off (`DisableNominationFollower`, which nothing sets); `rtc` has no such handler, and
here the agent has the pairs itself, so the follower is a rule of the selector, always on for
a full controlled agent. A lite agent follows every nomination anyway. Test:
`a_full_agent_follows_a_nomination_away_from_an_idle_selected_pair`, which fails without the
change.

From 0.21.2 to 0.21.3 the crate added its own handling of a nomination to a lite agent (it
puts the pair into the valid list and follows the latest nomination, as this change did),
so the change keeps that branch and no longer has a lite part of its own, except that a lite
agent does not check back (merged by hand). The lite agent's test checked only nominations, which
that branch answers without a check of its own, so it passed on the published crate from then
on; since the move to 0.21.4 it also sends a check without nomination, which the published crate
checks back on.

From 0.21.3 to 0.21.4 the crate added SPED (DTLS handshake packets carried in the connectivity
checks, draft-hancke-webrtc-sped, and checks that come before the answer answered at once), which is
off unless `rtc`'s setting engine turns it on (`with_ice_sped`; Musivum does not). The patch
applied as it was; its test reads what the agent sent through `poll_write`, as the crate's own
tests do since 0.21.4 (the agent's queue of writes holds more than datagrams now).

From 0.21.4 to 0.21.5 the crate answers a nomination of a valid pair before it selects the pair
(so that the other side has selected it before a ClientHello that SPED held until the
nomination arrives), in the branch of `ControlledSelector::handle_binding_request` that the
first change rewrote: merged by hand, the success response goes first there too, then the
selection by this change's rules, and the pair is not checked back (it is valid, and a pair is
selected after it). The crate's other changes in 0.21.5 are on the controlling side (a
controlling agent whose peer is lite nominates at once, webrtc-rs/rtc#414) and in how a local
candidate is used as the base of a check, and leave these changes as they were. Each of
Musivum's six tests still fails on the published crate.

It is used through `[patch.crates-io]`. To move to a newer rtc-ice: replace the sources with
the new version's and apply `MUSIVUM.patch`. If the change is accepted upstream, this
directory goes away; it has not been proposed there yet.

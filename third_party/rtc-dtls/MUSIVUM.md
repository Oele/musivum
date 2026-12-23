# rtc-dtls, with pion's retransmission interval for each new flight

This directory is the crate `rtc-dtls` 0.21.5 of webrtc-rs (https://github.com/webrtc-rs/rtc,
MIT or Apache-2.0: the two licence files here are that repository's) as published on
crates.io, with one change, `MUSIVUM.patch`. Of the published crate `src`, `examples` and
`benches` (which its unchanged `Cargo.toml` names), the licences and the README are here.

The change: the handshake waits the configured interval again for an answer to each new
flight, as pion's handshaker does (pion/dtls v4.0.2, which LiveKit's pion uses:
`internal/handshake/fsm12.go` goes back to the initial interval when the peer's next flight
arrives). `DTLSConn::prepare` in `src/handshaker.rs` sets the interval back every time. The
crate keeps the interval it backed off to into the next flight when the last one had to be
sent again, as RFC 6347 Section 4.2.4.1 suggests, until a flight goes through without a
retransmission.

Why: LiveKit sets pion's interval to 100 ms, so that a lost packet is sent again quickly; so
does Musivum (`rtc`'s `with_dtls_flight_interval`). With the crate's rule, a ClientHello that
had to be sent seven times leaves the next flight to wait 12.8 s before its first
retransmission, where pion's waits 100 ms. Test:
`the_next_flight_waits_the_configured_interval_again` in `src/endpoint.rs` (a client at 100 ms
whose ClientHello is lost twice waits 100 ms for an answer to its ClientHello with the cookie;
the published crate waits 400 ms). It fails on the published crate. The change breaks one
assertion of upstream's `configured_maximum_retransmit_number_controls_handshake_retry_budget`
(`tests/retransmission_timer.rs`, not in this copy), "the cookie-bearing ClientHello retains
the backed-off interval"; the crate's other tests pass. pion/dtls v4.0.2 does not set the
interval back for a new HelloVerifyRequest answering a ClientHello with a cookie (a new cookie
waits for the timer and doubles the interval); this change does, as the copy did up to 0.21.4.

Up to 0.21.4 the copy had the backoff itself: the wait doubled with every retransmission, to
60 s at most (`DTLSConn::retransmit_interval`), where the crate waited the configured interval
every time and so gave a handshake 0.8 s in all at 100 ms (an iPhone behind a TURN relay on a
mobile network failed with `ErrInvalidFsmTransition`, "connect timeout after ICE connected").
0.21.5 has a backoff of its own (webrtc-rs/rtc#412, with the interval and the number of
retransmissions configurable, #391): the copy's test of it,
`a_short_retransmission_interval_backs_off_until_a_slow_server_answers` (waits of 100, 200, 400,
800, 1600 ms, then the handshake completes), passes on the published crate, so the backoff and
its test went, and this change is what is left of the difference to pion.

Up to 0.21.3 the copy had two more changes, from a comparison with pion/dtls's published
security advisories (2026-12-03), both reported to webrtc-rs privately that day: the explicit
part of an AES-GCM or AES-CCM record nonce is the record's epoch and sequence number
(GHSA-9f3f-wv7r-qc8r), and a server processes the client's Certificate, ClientKeyExchange and
CertificateVerify once per handshake (GHSA-qpgj-64qg-5m4r). 0.21.4 has both as webrtc-rs's own
(upstream f14caba0 and 6a6a03c3), so the copy no longer carries them:

- `aead_explicit_nonce` in `src/crypto/mod.rs`, with tests of the same names as Musivum's
  (`test_crypto_gcm_explicit_nonce_is_epoch_and_sequence_number`,
  `test_crypto_ccm_explicit_nonce_is_epoch_and_sequence_number`, in `src/crypto/crypto_test.rs`).
- `Flight4::process_client_flight` and `State::client_flight_seq`, the code Musivum had, which
  upstream tests in `tests/client_flight_verified_once.rs` (not in this copy; it passes against
  it). Musivum's `test_flight4_processes_client_flight_once` went with the change: on 0.21.4
  the flight is still verified once, but the test ends with a made-up Finished, which the server
  now checks against the handshake (RFC 5246 Section 7.4.9, in the same upstream commit) and
  rejects.

It is used through `[patch.crates-io]`. To move to a newer rtc-dtls: replace the sources with
the new version's and apply `MUSIVUM.patch` for any change still needed. Run the regression
test above against the new version to check whether it already includes the change.

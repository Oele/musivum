# rtc-dtls, with pion's retransmission backoff

This directory is the crate `rtc-dtls` 0.21.4 of webrtc-rs (https://github.com/webrtc-rs/rtc,
MIT or Apache-2.0: the two licence files here are that repository's) as published on
crates.io, with one change, `MUSIVUM.patch`. Of the published crate `src`, `examples` and
`benches` (which its unchanged `Cargo.toml` names), the licences and the README are here.

The change: the handshake waits for an answer to a flight the configured interval the first
time and twice as long at every retransmission, to 60 seconds at most, and the configured
interval again with the next flight, as pion's handshaker does (`handshaker.go`, pion/dtls
v3.1.5): `DTLSConn::retransmit_interval` in `src/handshaker.rs`, used where `send` arms the
retransmit timer. The crate waited the configured interval every time. Since 0.21.4 the crate
also sends a flight again at once when the peer repeats its own (`trigger_retransmit`,
webrtc-rs/rtc#363), and counts that as a retransmission, so the wait doubles after it too.

Why: the crate gives up a flight after seven retransmissions (`maximum_retransmit_number`),
so with a fixed interval the interval is also the handshake's whole budget divided by eight.
LiveKit sets pion's interval to 100 ms, which pion's backoff makes safe; Musivum set the same
through `rtc` (`third_party/rtc`, `with_dtls_retransmission_interval`) to recover from a
lost packet quickly, and without the backoff a handshake had 0.8 s in all. An iPhone behind
a TURN relay on a mobile network did not answer in time, and the handshake failed with
`ErrInvalidFsmTransition` ("connect timeout after ICE connected"). With the backoff the
seven retransmissions cover 25.5 s, and a lost packet is still sent again after 100 ms.

Test: `a_short_retransmission_interval_backs_off_until_a_slow_server_answers` in
`src/endpoint.rs` (a client at 100 ms whose server answers only after two seconds; the waits
are 100, 200, 400, 800, 1600 ms and the handshake completes). It fails on the published
crate with `ErrInvalidFsmTransition`.

Upstream's main has a backoff of its own since webrtc-rs/rtc#412, after 0.21.4 (with the
interval and the number of retransmissions configurable, #391). When a release has it, run the
test against that release: if it passes, the change goes.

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

# rtc-dtls, with pion's retransmission backoff and two of pion's security fixes

This directory is the crate `rtc-dtls` 0.21.3 of webrtc-rs (https://github.com/webrtc-rs/rtc,
MIT or Apache-2.0: the two licence files here are that repository's) as published on
crates.io, with three changes, `MUSIVUM.patch`. Of the published crate `src`, `examples` and
`benches` (which its unchanged `Cargo.toml` names), the licences and the README are here.

The first change: the handshake waits for an answer to a flight the configured interval the first
time and twice as long at every retransmission, to 60 seconds at most, and the configured
interval again with the next flight, as pion's handshaker does (`handshaker.go`, pion/dtls
v3.1.5): `DTLSConn::retransmit_interval` in `src/handshaker.rs`, used where `send` arms the
retransmit timer. The crate waited the configured interval every time.

Why: the crate gives up a flight after seven retransmissions (`maximum_retransmit_number`),
so with a fixed interval the interval is also the handshake's whole budget divided by eight.
LiveKit sets pion's interval to 100 ms, which pion's backoff makes safe; musivum set the same
through `rtc` (`third_party/rtc`, `with_dtls_retransmission_interval`) to recover from a
lost packet quickly, and without the backoff a handshake had 0.8 s in all. An iPhone behind
a TURN relay on a mobile network did not answer in time, and the handshake failed with
`ErrInvalidFsmTransition` ("connect timeout after ICE connected"). With the backoff the
seven retransmissions cover 25.5 s, and a lost packet is still sent again after 100 ms.

Test: `a_short_retransmission_interval_backs_off_until_a_slow_server_answers` in
`src/endpoint.rs` (a client at 100 ms whose server answers only after two seconds; the waits
are 100, 200, 400, 800, 1600 ms and the handshake completes). It fails on the published
crate with `ErrInvalidFsmTransition`.

The second and third come from a comparison with pion/dtls's published security advisories
(2026-12-03); of the eight, these two applied to this crate:

- The explicit part of an AES-GCM or AES-CCM record nonce is the record's epoch and sequence
  number (`explicit_nonce` in `src/crypto/mod.rs`), as RFC 9325 7.2.1 recommends and pion
  does since v3.1.1 (GHSA-9f3f-wv7r-qc8r). The crate took 8 random bytes, which can repeat
  under one key, and a repeated GCM nonce gives away the authentication key. Tests:
  `test_crypto_gcm_explicit_nonce_is_epoch_and_sequence_number`,
  `test_crypto_ccm_explicit_nonce_is_epoch_and_sequence_number`.
- A server processes the client's Certificate, ClientKeyExchange and CertificateVerify once
  per handshake (`Flight4::process_client_flight`, `State::client_flight_seq`), as pion does
  since v3.1.13 (GHSA-qpgj-64qg-5m4r). The crate verified the client's signature and
  certificate again for every datagram the client sent before its Finished, so a client that
  held its Finished back could make the server repeat that work at will. Test:
  `test_flight4_processes_client_flight_once`.

All three tests fail on the published crate.

It is used through `[patch.crates-io]`. To move to a newer rtc-dtls: replace the sources with
the new version's and apply `MUSIVUM.patch` for any changes still needed. Run the
regression tests above against the new version to check which changes it already includes.

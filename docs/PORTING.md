# The port

What Musivum takes from LiveKit and how, what it stands on, and how it is checked against
LiveKit. `docs/port-map.md` is the survey of LiveKit's source made before the port, file by
file; `docs/port-status.md` says what is done and how Musivum compares with LiveKit.

## What Musivum is

A media server that LiveKit's client SDKs can hold a call through without knowing that it is
not LiveKit: join a room, publish audio, video and screen sharing with simulcast, receive the
others' tracks in a quality that fits the connection, data messages, and reconnecting. The
media stays end-to-end encrypted where the clients encrypt it; the server forwards it.

It is a library first, with a server binary around it.

## What is taken from LiveKit, and what is not

LiveKit's server at v1.13.11, the version the port began from, is about 85,000 lines of Go that people wrote, and about 48,000
lines of tests (whole files, generated fakes not counted).

| Part of LiveKit's server | Size | Tests | In Musivum |
|---|---|---|---|
| `pkg/sfu`: receiving, buffering and forwarding media; choosing layers; estimating bandwidth | 35k lines | 16.5k | **Ported**, with its tests. This is the reason for porting at all. It needs pion only for packet types and at four seams. |
| `pkg/rtc`: rooms, participants, tracks, subscriptions, the signalling messages | 26k | 7.7k | **Ported where it is logic** (who gets what, when); the parts that are wiring to the WebRTC library (`transport.go` above all) are written for the Rust one. |
| `pkg/service`: the WebSocket and HTTP endpoints, the room API, webhooks, tokens, TURN | ~12k | ~6k | **Ported for one node**: the signalling endpoint, the room API over Twirp, the room manager, the embedded TURN server, authentication. The HTTP server itself is Musivum's own (axum), and the library offers the endpoints over the `http` crate's types. |
| `pkg/routing`, `pkg/telemetry` | ~4k | ~2k | **Ported for one node**: the local router and node, the telemetry service with its webhooks and Prometheus metrics. |
| `pkg/agent`, the rest of `pkg/service` | ~9k | ~6k | **Left out**: running as a cluster, agents, analytics sent to LiveKit, egress, ingress, SIP, WHIP. Recording, ingest and telephony are separate programs upstream. |

LiveKit's protocol definitions (`livekit/protocol`, Protocol Buffers) are used as they are.
Two more repositories of LiveKit's have code that the above stands on and that is ported with
it: `livekit/mediatransportutil` (about 2,800 lines and 2,200 of tests) and parts of
`livekit/protocol` (mime types, tokens, SDP helpers).

## What it stands on

LiveKit is written against pion, the WebRTC library for Go (connection setup, DTLS, SRTP,
RTP and RTCP, data channels: far more code than LiveKit itself). That is not ported. Musivum
stands on **`rtc`**, the protocol core of webrtc-rs (MIT or Apache-2.0): no I/O of its own,
pion's vocabulary (peer connection, transceivers, interceptors), and, what decided it, it
hands over RTP and RTCP as they are and leaves retransmission, feedback, bandwidth estimation
and pacing to LiveKit's ported code. str0m, the other candidate, does those itself.
The [WebRTC library notes](webrtc-library.md) describe the experiment, the connection layer
(shared UDP sockets and ICE over TCP) and the four patched webrtc-rs crates in
[`third_party/`](../third_party/). They cover RTP padding in `rtc-rtp`, a sender's codecs,
the `a=msid` of a replaced track, transceiver reuse, stopping and direction in `rtc`, candidate
selection in `rtc-ice`, and the handshake's retransmission interval in `rtc-dtls`.

## Sources used beyond the listed ones

`CLAUDE.md` lists what may be read and ported from. Used besides, each after its licence
was checked:

- **golang-jwt/jwt v5.3.1** (MIT), the JWT library LiveKit's `auth` package is built on:
  parsing and validating a token in `protocol/auth/jwt.rs` follow its `parser.go`,
  `validator.go`, `types.go`, `token.go` and `hmac.go`. Its notice is in `NOTICE`.

- **jxskiss/base62 v1.1.0** (MIT), which LiveKit's protocol uses for hashed ids and
  secrets: its encoder is ported in `protocol/utils/base62.rs`. Its notice is in `NOTICE`.
- **elliotchance/orderedmap v3.1.1** (MIT), which LiveKit's VP8 munger keeps its caches
  in, and **counterfeiter** (MIT), which generates the fakes LiveKit's tests use: both read
  to see what they do, nothing copied (`sfu/codecmunger/orderedmap.rs` and
  `crates/musivum-fakes` are written new).
- **d5/tengo v2.17.0** (MIT), the script language LiveKit's per-client rules are written
  in: read to see what its operators do on the types the rules use; nothing copied
  (`clientconfiguration/match.rs` gives the client's fields those comparisons).
- **golang.org/x/mod** `semver` and **google.golang.org/protobuf** (both BSD-3-Clause): read
  for how versions are compared and what a merge into nothing does; nothing copied
  (`clientconfiguration/semver.rs` is written new and held against the original by a test).
- **pion/ice** as LiveKit builds it (`livekit/ice` v4.4.0-warp.3, MIT): the rules by which
  a node's advertised addresses follow from its NAT 1:1 mappings (`gather.go`,
  `external_ip_mapper.go`) are followed in `mediatransportutil/rtcconfig/webrtc_config.rs`,
  reduced to what that package configures. The changes to [`rtc-ice`](../third_party/rtc-ice/MUSIVUM.md)
  also follow pion's candidate selection and replacement rules.
- **pion/webrtc** as LiveKit builds it (`livekit/webrtc-pion` v4.2.25-warp.5, MIT): read for
  what `EnableSped` and `EnableSctpSnap` do (the DTLS handshake in the ICE checks without a
  word in the description; the SCTP INIT in the description), to map LiveKit's `enable_warp`
  onto `rtc`'s modes in `webrtc/peerconnection/settings.rs`; nothing copied.
- **pion/dtls** (MIT) is the source for the retransmission interval of each new flight
  carried by [`rtc-dtls`](../third_party/rtc-dtls/MUSIVUM.md) (v4.0.2, which LiveKit's pion
  uses), and was for the backoff it carried until `rtc` 0.21.5 had one, and the two security
  fixes it carried until `rtc` 0.21.4 had them.
- **rustls 0.23.46** (Apache-2.0, ISC or MIT) provides TLS for TURN. Its server handshake
  and ring signing code were read to classify signature scheme mismatches in
  `webrtc/turn/net.rs`. No code was copied.
- **gopkg.in/yaml.v3 v3.0.1**: its decoder (`decode.go`, `resolve.go`, Apache-2.0, Canonical)
  is followed in `config/yaml.rs`, so that a LiveKit configuration file is read as LiveKit
  reads it (which scalars are bools and numbers, decoding onto defaults, strict mode). Its
  files that derive from libyaml (MIT) were not used; the YAML syntax is read by
  `saphyr-parser`. Its notice is in `NOTICE`.
- **gorilla/websocket v1.5.3** (BSD-2-Clause), the WebSocket library LiveKit's signalling
  endpoint uses: how it answers control frames, what it does at a close and the texts of
  its close errors are followed in `service/wsprotocol.rs` and `service/errors.rs`, so that
  a client sees the same. Its notice is in `NOTICE`.
- **ua-parser/uap-go** (Apache-2.0; its `uaparser/` MIT): read for the shapes of its results
  and `ToVersionString`. Its regular expressions (uap-core) are not used: `service/useragent.rs`
  is a small recogniser written new, held against the original's answers for 41 user agents.
- **mackerelio/go-osstat v0.2.8** (Apache-2.0, Hatena), which LiveKit's `hwstats` reads the
  system's load with: its Linux readers of `/proc/loadavg`, `/proc/stat` and `/proc/meminfo`
  are ported in `protocol/utils/hwstats/osstat.rs`. Its notice is in `NOTICE`.
- **frostbyte73/core v0.1.1** (MIT), small helpers LiveKit uses: its `Throttle` is ported in
  `go/core/throttle.rs`, its `Pool` (with the part of `Fuse` it uses) in
  `go/core/pool.rs`. Its notice is in `NOTICE`.
- **hashicorp/go-retryablehttp v0.7.8** (MPL-2.0), the HTTP client LiveKit sends webhooks
  with: its source was **not** opened, nor go-cleanhttp's. `protocol/webhook/retryablehttp.rs`
  is written new from its documentation (the README and the godoc of `NewClient`,
  `DefaultRetryPolicy`, `DefaultBackoff`, `ErrorHandler`) and from a Go test that called only
  its exported API at the pin and watched what it did against test servers.
- **livekit/psrpc v0.8.2** (Apache-2.0), LiveKit's RPC between nodes: read for what its
  local bus does for a single node; `routing/bus.rs` stands in its place, written new.
- **urfave/cli v3.11.0** (MIT), the command line library of LiveKit's `cmd/server`: its source
  was not read; what `crates/musivum-server` does with flags and the environment was
  observed by running LiveKit's `getConfig` at the pin.
- **uber-go/zap v1.28.0** (MIT): `zapcore/level.go` read for the level names the server's
  logger accepts (`musivum-server/src/logger.rs`, written new), with the protocol logger's
  `InitFromConfig` and `ResolveComponentLevel`.
- **gorilla/websocket v1.5.3**, further: the read limit (`ErrReadLimit`, close 1009) and
  `handleProtocolError` (close 1002) are followed in `musivum-server/src/service/axumws.rs`.
- **Howard Hinnant's `civil_from_days`** (public domain), for the date in the health check.
- **twitchtv/twirp v8.1.3** (Apache-2.0, Twitch), the RPC protocol of LiveKit's room API:
  its specification (`PROTOCOL.md`) and `errors.go`, `server_options.go`, `context.go`,
  `interceptors.go`, with the code protoc-gen-twirp generated in LiveKit's protocol
  (`livekit_room.twirp.go` and its shared helpers), are followed in `service/twirp.rs`. Its
  notice is in `NOTICE`.
- **google.golang.org/protobuf v1.36.12** (BSD-3-Clause): `encoding/protojson` read for how
  the room API's JSON is written and read; nothing copied (`service/protojson.rs`, new).
- **google.golang.org/grpc v1.84.0** (Apache-2.0): `status.FromError` read for how LiveKit's
  `xtwirp` maps an error.
- **prometheus/client_golang v1.24.1** and **prometheus/common v0.72.0** (Apache-2.0): read
  for how metrics are served and written (`promhttp`, `expfmt`); followed in
  `telemetry/prometheus/exposition.rs` and `musivum-server/src/service/promserver.rs`, nothing
  copied. **munnerz/goautoneg** (BSD-3-Clause): the order in which it parses an `Accept`
  header, followed in `exposition.rs`.
- **pion/turn v5.0.13** (MIT), the TURN server LiveKit embeds: its server side (`server.go`,
  `lt_cred.go`, the relay address generators, `internal/server`, `internal/allocation`,
  `internal/auth`, `internal/ipnet`) is ported in `webrtc/turn/`, with **pion/stun v3.1.7**'s
  list of known attributes and `ForEach`. Not ported: its client, RFC 6062 TCP relays (LiveKit
  refuses them), its virtual network. Pion's notice is in `NOTICE`.
- **pires/go-proxyproto v0.15.0** (Apache-2.0): read for how LiveKit's TURN listener treats
  the PROXY protocol; `service/proxyproto.rs` is written new from **HAProxy's PROXY protocol
  specification** (v1 and v2).
- **libwebrtc** (BSD-3-Clause, The WebRTC project authors): its `kFecRateTable`, which LiveKit
  carries in `pkg/sfu/flexfec/fec_rate_table.go` with its attribution, is in
  `sfu/flexfec/fec_rate_table.rs`, ported from LiveKit's file; libwebrtc's source was not
  opened. Its notice is in `NOTICE`.
- **Go's standard library** (BSD-3-Clause) was read for what the originals call
  (`math/rand/v2`, `sort.Search`). Nothing of it is in the repository: a draft that had
  translated its ChaCha8 generator was removed, and identifiers take their random numbers
  from the `rand` crate.

## How it was built

In this order: a survey of LiveKit's source (`docs/port-map.md`); all of `pkg/sfu` with its
tests, leaves first, which needs no network; the choice of the WebRTC library and a
connection layer on it; `pkg/rtc` (rooms, participants, transports, subscriptions); the
signalling endpoint, the room manager and the server binary; then the first call through
Musivum with LiveKit's JavaScript SDK in a browser, and the comparisons with LiveKit below.
The room API, webhooks, metrics, ICE over TCP and the embedded TURN server followed.

## Coverage and limits

- The scripted browser comparison covers Chrome, Firefox and Playwright's Linux WebKit.
  Safari itself and dedicated mobile SDK test suites remain outside that comparison.
- Phones have made calls over LAN, mobile networks and TURN. The reproducible network
  comparisons run on loopback. ICE restarts after a real client changes networks remain
  untested. See the [browser and deployment results](port-status.md#other-browsers).
- Latency and freezes under load, and runs of hours.
- What LiveKit does for a cluster, agents, egress, ingress, SIP and WHIP: left out on purpose.

## How it is checked

- **The ported tests.** A ported file is done when its ported tests pass.
- **Real clients against both servers.** The same scripted call (`tests/call`: two
  participants with LiveKit's JavaScript SDK in headless Chrome) against LiveKit and against
  Musivum; what the clients observe has to match (20 observations, and a 21st for a variant
  through TURN only). Element Call and Element X were run behind a homeserver as well.
- **A degraded network.** `NETEM=all tests/call/run.sh <target>` runs the scripted call with
  all media through an impairment relay in user space (`tests/netem`, `netem-relay`): loss
  at random and in bursts, delay with jitter, and a bandwidth cap with a queue, per client
  and direction, from a fixed seed. The server advertises 127.0.0.2:29522, the clients point
  that candidate at the relay and keep their own candidates back, and each scenario ends by
  checking the browsers' packet counts against the relay's. Seven scenarios of 60 s: clean,
  2% loss, 5% loss in bursts, 150 ± 30 ms delay, the subscriber's downlink capped to
  500 kbit/s for 20 s, the publisher's uplink capped to 1000 kbit/s for 20 s, a 3 s
  blackout. Once a second Chrome's statistics give the layer and frame rate a subscriber
  receives, its freezes, losses, NACKs, PLIs, jitter buffer delay and round-trip time, and
  from those the time to get back to its layer and frame rate. Three runs per scenario and
  server are in `tests/netem/runs/`; `node tests/netem/compare.js 'runs/*/reference'
  'runs/*/musivum'` gives medians and ranges, and marks a difference only where the two
  servers' ranges do not overlap. A run on a busy machine is flagged and says little.
- **Load.** `tests/load/run.sh <reference|musivum> [a b c d]` runs LiveKit's own load
  generator (`lk perf load-test` of livekit-cli v2.19.4, Apache-2.0, LiveKit's release
  binary) against one server on the loopback interface (ports 29560 to 29562), 60 s per
  scenario: one room with 2 publishers of simulcast video and audio and 10 (a) or 50 (b)
  subscribers; 10 calls of 4 (c); one publisher and 100 subscribers (d). Each second it
  samples the server's CPU, RSS and threads, the machine's load and the CPU temperature;
  `lk` reports per subscriber the tracks it got, their bitrate and the packets lost. A run
  starts below 75 °C and a load of 8, and is stopped above 90 °C for 30 s (the fan takes a
  few seconds to spin up) or 97 °C for 10 s, a load of 16 or an RSS of 6 GB. Other programs'
  work raises both servers' CPU by a tenth to a half, as the clock drops when the CPU heats
  up and the caches are shared. So a run is taken again if, during it, the rest of the machine
  used 0.6 cores or more (`compare.py`'s "rest of the machine" row) or the CPU passed 82 °C;
  the load average is no guide to this. Three runs per scenario and server, the two servers
  back to back, are in `tests/load/runs/`; `python3 -I tests/load/compare.py
  'runs/*/reference' 'runs/*/musivum'` compares them the same way.

## Following upstream

`upstream.toml` pins the version of LiveKit that was ported and the modules its `go.mod`
names; the header of every ported file names its origin at that version. Ported files stay
close to their originals so that each release can be followed as a diff. Per release:

1. **The weekly check.** `.github/workflows/upstream.yml` looks up LiveKit's latest release
   every Tuesday (and by hand). When it is newer than the pin, it runs the report below and
   opens an issue "LiveKit vX.Y.Z" in this repository with its summary; the whole report is
   the run's artifact.
2. **The report.** `scripts/upstream-diff.sh vX.Y.Z` fetches LiveKit at the pin and at the
   new tag, and the Go modules that moved, into `target/upstream/`, reads the header of every
   Rust file, and writes `target/upstream/vX.Y.Z/report.md`: per Rust file the origin files
   that changed and the size of their diff (the diff is in `diffs/<Rust file>.diff`); origin
   files deleted or renamed; new upstream files in the ported packages; the copied `.proto`
   files that changed; headers it could not read; places that name the old version outside
   a header; the Rust files whose origins did not change. `--from <tag>` compares from
   another tag than the pin. `python3 -I scripts/upstream_diff_test.py` holds its reading of
   headers against every header in the tree: a new form of header goes into both.
3. **Porting the changes.** Each Rust file whose origins changed takes their diff by the
   rules of the first port (`docs/porting-guide.md`): the same names, the upstream change
   translated where it falls, the changed tests ported with it and passing, a header that
   names the new version and says in "Changes" what still differs. One commit per ported
   file (with its test file); the files are independent, so agents can share them out by
   package. A new upstream file gets a decision: ported with its tests, or left out with a
   line that says so in the Rust file nearest to it. A deleted or renamed origin is followed.
4. **The modules.** When the protocol moves, the same files of its new version are copied
   over `crates/musivum-protocol/protobufs/` (its README). Files ported from pion's modules
   and the others the report lists are ported files like LiveKit's, step 3. The four
   webrtc-rs crates under `third_party/` are versioned separately from the LiveKit pin.
   When updating one, compare its `MUSIVUM.md` and `MUSIVUM.patch` with the new release,
   reapply the changes still needed and run their regression tests. Remove the local crate
   override once upstream includes all its changes.
5. **Moving the pin.** `scripts/upstream-diff.sh --bump-unchanged vX.Y.Z` writes the new
   version into each header whose origins did not change, and into no other; the places the
   report lists as naming the old version outside a header are looked at by hand.
   `target/upstream/vX.Y.Z/upstream.toml` becomes `upstream.toml`, and `VERSION` in
   `service/roommanager.rs`, the version the server tells its clients (upstream's
   `version/version.go`, not ported), takes the new number; a test holds it to the pin.
   `scripts/fetch-reference.sh` fetches the new reference. Run against the new pin, the
   report lists no header that does not name it.
6. **Before it is committed.** `scripts/check.sh`; the browser call against both servers
   (`tests/call/run.sh musivum` and `reference`, with `livekit-server` at the new version);
   and for a release that touches `pkg/sfu`'s forwarding (`forwarder.go`, `downtrack.go`,
   `buffer/`, `sequencer.go`), bandwidth (`bwe/`, `streamallocator/`, `pacer/`) or layer
   selection (`videolayerselector/`), the degraded-network and load comparisons (`tests/netem`,
   `tests/load`, three runs per scenario and server, as above).

Of v1.14.1 (moved to on 2026-12-18), all is taken but the thread session channel of agent
dispatches (#5358; Musivum has no agents) and the parts of `test/client` and
`test/singlenode_test.go`. Dynacast for data tracks (#4656) is on with dynacast: a publisher
of a data track is told whether anybody subscribes.

Of v1.14.0, what is not taken is said in the headers of the files it falls in. In short:
`EnableDTLSPQC` (#5310) and `DisableNominationFollower`, which `rtc` cannot honour;
`RecordSessionJoinLatency`; and, as before, agents, SIP, egress, ingress, WHIP, WebTransport
and Redis, which Musivum does not have. Downstream FlexFEC (#5195) is ported and, as
upstream, off unless `rtc.flexfec.downstream_enabled` is set.

### Fixes taken from upstream's main ahead of a release

When a bug that clients meet is already fixed on LiveKit's main but not released, the fix
is taken by itself: translated where it falls, its tests ported and seen failing without
it, one commit per upstream commit ("..., as upstream since livekit/livekit#N"), and the
header of each file it changes keeps its pin and lists it: `Has upstream's fixes after
vX.Y.Z: <hash> (livekit/livekit#N), ...`. A test file that upstream added after the pin
says so in its header. When the pin moves past them, these commits are already in: the
report's diff of such a file shows them as changes to take, and they are checked off
against the list in the header, not ported twice.

From 2026-12-08 to 2026-12-10, while the pin was v1.13.11 and LiveKit had made no release
since, 52 such commits were taken: fixes of publishing, subscribing, the room, the
publisher's SDP and ICE and `pkg/sfu`, LiveKit's security review 042900449 (#5335, about 80
fixes in one squash, with its `pkg/limits`), and the parts of livekit/mediatransportutil's
newer version that #5335 calls (the list is in this file's history up to the move of the
pin). v1.14.0, released on 2026-12-10, has them all; the pin moved to it on 2026-12-11.

Since v1.14.1, taken ahead of the next release:

- fb1bd9096 (livekit/livekit#5356): a room that is created while the closed room of the same
  name is still torn down waits for that teardown. Without it the teardown could take the new
  room out of the store and out of the room manager, and whoever joined next got another room
  of the same name. Its part for several nodes (the claim of a room's node, Redis, WHIP) and
  its integration test (`test/createdelete_race_test.go`) are not here.

## Open questions

- The four patched copies under `third_party/` stay until `rtc` does the same itself. The
  [RTP padding size](https://github.com/webrtc-rs/rtc/issues/327) is on its branch for 0.22,
  not released yet; [codec preferences](https://github.com/webrtc-rs/rtc/issues/328) came
  with 0.21.5. What each copy still changes is in its `MUSIVUM.md`.
- The remaining CPU difference under load, in small rooms (against v1.14.1 level with
  LiveKit in a room of 10 and 1% more in calls of four; at v1.13.11 it was 4 to 8%; with 50
  or 100 subscribers in a room Musivum uses less): most of it is in the write of each packet
  through `rtc`'s pipeline (`docs/port-status.md`, "Under load").

# musivum

musivum is a Rust media server for voice and video calls that speaks the
[LiveKit protocol](https://livekit.io). It ports LiveKit's selective forwarding unit,
which receives each participant's audio and video and forwards it to the others.

*Opus musivum* is the Latin name for mosaic work.

## Why

MatrixRTC clients such as Element Call and Element X can use a LiveKit-compatible server
for calls. musivum provides a second implementation that those clients can use unchanged.
It can run as a standalone service or as a library inside a Rust homeserver.
[asaroton](https://asaroton.org/) ([source](https://github.com/Oele/asaroton)) embeds it for
calls; its [calls page](https://asaroton.org/calls/) says how, and what was tested.

## Where it stands

musivum ports LiveKit's server at v1.14.0 file by file, with LiveKit's own tests ported
alongside the code. The upstream revision is recorded in [upstream.toml](upstream.toml).

- A scripted call of two participants with LiveKit's JavaScript SDK in headless Chrome
  (joining, simulcast video and audio, layer switching, data messages, active speakers,
  mute, connection quality, leaving) gave the same 20 observations against musivum as
  against LiveKit. A variant that required all media to pass through TURN also passed.
- Behind a homeserver, two- and three-participant calls worked in Chrome with Element Call,
  as did calls between a browser and Element X on Android and, at v1.14.0, on a real iPhone.
  Separate browser runs tested ICE over TCP, TURN-only connections and a 30-minute call.
- At v1.14.0, calls also worked with LiveKit's Swift, Android and Rust SDKs, the Swift SDK
  on a real iPhone as well as in the simulator.
- On a degraded network, the same scenarios were run against both servers with packet loss,
  delay, bandwidth caps and a blackout. After a bandwidth cap was lifted, both servers
  returned to 720p at the full frame rate in the extended runs. Under load (up to 100
  subscribers of one track, or 10 calls of four), every subscriber received its media.
  Against LiveKit v1.14.0, musivum used 60 to 70% of its memory at the peak, and its CPU
  ranged from 28% less than LiveKit's (50 subscribers in a room) to 2% more (calls of four).

Firefox passed all 20 checks. Playwright's Linux WebKit passed the same 17 of 20 checks
against both servers. Safari itself has not been run. Production calls have also exercised
Android and iOS clients on real networks. The detailed [port status and test results](docs/port-status.md)
record the environments, known differences and limitations.

One developer worked with Claude, an AI coding assistant, on the initial port. The
repository includes the ported tests and the results of comparisons with LiveKit.

## Supported features

- **Signalling.** Clients use LiveKit tokens and the `/rtc` and `/rtc/v1` WebSocket
  endpoints, with validation at `/rtc/validate` and `/rtc/v1/validate`. Signalling
  messages support protobuf and JSON.
- **Media.** The connection layer uses [webrtc-rs's `rtc`](https://github.com/webrtc-rs/rtc)
  for ICE over UDP and TCP, IPv4 and IPv6, DTLS, SRTP and data channels.
  The port includes simulcast and SVC layer selection, dynacast, RED, FlexFEC,
  retransmission, bandwidth estimation and the stream allocator, active speakers,
  connection quality and data tracks.
- **TURN.** The embedded TURN server accepts UDP and TLS connections. For TLS terminated by musivum,
  new connections pick up renewed certificate and key files without a server restart.
- **Services.** The server implements the room API over Twirp, webhooks and Prometheus
  metrics, and reads LiveKit-format configuration files.

The port targets a single node. Clustering with Redis, agents, egress, ingress, SIP, WHIP
and LiveKit Cloud analytics are outside its scope.

## Running it

From the repository root on Linux, build the server with Cargo and a C toolchain. The
[CI workflow](.github/workflows/check.yml) specifies the Rust version tested by the project.
For a local call, use the included [test configuration](tests/call/musivum.yaml).

```sh
cargo build --locked --release -p musivum-server
target/release/musivum-server --config tests/call/musivum.yaml
```

In another terminal, check that the server answers `OK` and create a token for a local
LiveKit client. Connect the client to `ws://127.0.0.1:39500` with the printed token.

```sh
curl --fail http://127.0.0.1:39500/
target/release/musivum-server --config tests/call/musivum.yaml create-join-token --room demo --identity alice
```

The sample uses a public test key. Its HTTP listener binds to loopback. Its media sockets
bind to all IPv4 interfaces on TCP 39501 and UDP 39502, and advertise only `127.0.0.1`.
For your own deployment, generate credentials with `musivum-server generate-keys`, set
the media address and ports for your network, and pass your LiveKit-format YAML file with `--config`. Use
`musivum-server --help` for the supported flags and environment variables and
[`docs/port-status.md`](docs/port-status.md) for configuration differences.

## As a library

The `musivum` crate exposes endpoints over the `http` crate's types, with a small async
trait for the WebSocket.
`musivum-server` builds the binary from it with axum. The
[`musivum_server::embed` module](crates/musivum-server/src/embed.rs) runs it inside an
application with a multi-threaded Tokio runtime. This example starts from a parsed `Config`.

```rust
let lk = Embedded::start(config, EmbedOptions::default()).await?;
let app = axum::Router::new().nest("/livekit", lk.router());   // /rtc, /rtc/v1, the room API
lk.create_room(CreateRoomRequest { name, empty_timeout: 300, ..Default::default() }).await?;
let mut events = lk.events();                                   // the webhook events, in process
// ...
lk.shutdown(std::time::Duration::from_secs(5)).await;
```

The host application serves the routes. musivum starts its media listeners, the room manager
and any configured TURN listeners and webhooks. When embedding from a separate Cargo
workspace, include the four `[patch.crates-io]` overrides from the root [Cargo.toml](Cargo.toml)
in your own workspace manifest, with paths to the copies in this checkout. See the
[embedding integration test](tests/embed/tests/embed.rs) for a complete example.

## Working on it

- [`scripts/check.sh`](scripts/check.sh) runs `cargo fmt --all --check`,
  `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace`. CI
  runs it on pushes to `main` and on pull requests. The [browser call](.github/workflows/call.yml)
  runs weekly and on demand.
- `scripts/upstream-diff.sh <tag>` reports what a new release of LiveKit changed in the files
  musivum is ported from. The [upstream workflow](.github/workflows/upstream.yml) runs
  weekly and opens an issue when it detects a newer release.
  [Following upstream](docs/PORTING.md#following-upstream) describes the procedure.
- [`tests/call/run.sh`](tests/call/run.sh) runs the browser call against `musivum` or
  `reference` (LiveKit at the pinned version). The browser tests use Node, npm and Chrome.
  The [network impairment tests](tests/netem) extend the browser call, and the separate
  [load tests](tests/load/run.sh) use Python and LiveKit's `lk` CLI.
- The workspace tests build an [embedding application](tests/embed) that uses rustls with
  aws-lc-rs. Building its dependencies requires CMake and a C compiler.
- The [port design](docs/PORTING.md), [porting guide](docs/porting-guide.md),
  [upstream file map](docs/port-map.md) and [WebRTC library notes](docs/webrtc-library.md)
  explain the implementation. Contributors should read the [project guidelines](CLAUDE.md)
  for the rules on source licences, upstream attribution and testing.

## License

Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE). musivum is a derived work of
LiveKit, © LiveKit, Inc., and is not affiliated with or endorsed by LiveKit, Inc. It contains
code ported from pion (MIT) and patched copies of four webrtc-rs crates (MIT or Apache-2.0).

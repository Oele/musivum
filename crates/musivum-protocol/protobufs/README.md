# LiveKit protocol definitions

These files are copied verbatim from the [LiveKit protocol repository](https://github.com/livekit/protocol/tree/74479d5d92bae40496828f67c087c3257312748c/protobufs).
The version used by LiveKit is recorded under `[livekit.modules]` in
[upstream.toml](../../../upstream.toml). The definitions retain LiveKit's Apache-2.0
licence. This directory contains the messages Musivum uses and the LiveKit definitions they import.

When updating the pin, copy the corresponding upstream files, including any new imports.
Run `cargo build -p musivum-protocol` to regenerate the Rust bindings. The
[build script](../build.rs) compiles the definitions with `protox`.

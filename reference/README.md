# Reference sources

Run `scripts/fetch-reference.sh` from the repository root to fetch the LiveKit source used
for porting and comparisons. The script checks `reference/livekit` against the commit in
[upstream.toml](../upstream.toml). With Go installed it also downloads LiveKit's Go modules
to `reference/gomod`. Linked worktrees share these directories in the main checkout.

The Rust workspace builds and runs its unit tests without downloading this reference tree.
See the [porting guide](../docs/porting-guide.md) for how to use it.

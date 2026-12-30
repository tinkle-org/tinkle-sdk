# Public dependency pinning

The SDK uses prost data bindings from the public BSR Cargo index:

```toml
[registries.buf]
index = "sparse+https://buf.build/gen/cargo/public/"
```

There is no tonic dependency, local production protobuf build, or vendored
`.proto` tree. `tinkle_sdk_schema::proto` re-exports the prost artifact; canonical
method inventory and descriptor checks validate the application boundary.

## SDK pins and qualification

The coordinated pins are exact crates.io `=1.0.0-rc.12` for all three
Syntra crates. Native builds select `tcp` and `media` on `syntra-net` with
default features disabled; `media` also enables `managed` and `reconnect`.
The media dependency and the SDK cache share bundled `rusqlite` 0.43.
`syntra-net`'s media feature requires `sha2` 0.11.3; the SDK's direct
`sha2` 0.10.9 dependency is unchanged.
Read `Cargo.toml` / `Cargo.lock` for exact installed versions/checksums.

| Authority | Published reference |
| --- | --- |
| Rust core release | [syntra-core-v1.0.0-rc.12](https://github.com/tinkle-org/syntra-rs/tree/syntra-core-v1.0.0-rc.12) and [crate](https://crates.io/crates/syntra-core/1.0.0-rc.12) |
| Rust runtime release | [syntra-runtime-v1.0.0-rc.12](https://github.com/tinkle-org/syntra-rs/tree/syntra-runtime-v1.0.0-rc.12) and [runtime API](https://docs.rs/syntra-runtime/1.0.0-rc.12/syntra_runtime/) |
| Rust network release | [syntra-net-v1.0.0-rc.12](https://github.com/tinkle-org/syntra-rs/tree/syntra-net-v1.0.0-rc.12), [crate](https://crates.io/crates/syntra-net/1.0.0-rc.12), and [connection ownership](https://github.com/tinkle-org/syntra-rs/blob/syntra-net-v1.0.0-rc.12/CONNECTION.md) |

All three Rust tags point to commit `b6bde671818785e36518f3998791fe61853ce888`.
The Rust-only loopback fixture does not establish cross-implementation interoperability.

SDK mechanics remain upstream; the application budget integration contract is in
[architecture](docs/architecture.md#request-budget-integration-contract).

`Cargo.lock` records these crates.io checksums:

| Crate | SHA-256 |
| --- | --- |
| `syntra-core` | `fd3b0bb69b33ec13649073ff39bda30f1c65c322d2b0ef3575838e0628f2ab86` |
| `syntra-runtime` | `450242e8f7e16f035431a78f308d09b057731a0f7c7a1f313a0acb45a378393a` |
| `syntra-net` | `557048bb4a5d4e8493fce487445f1ab145e164dab76cdb79c68bd0984464f890` |

Use the pinned toolchain and ordinary published dependencies, without source
overrides. These are verification commands, not recorded execution results:

```sh
cargo metadata --locked --all-features --format-version 1
cargo fmt --all -- --check
cargo check --locked --workspace --all-targets --all-features
cargo test --locked --workspace --all-features --verbose
cargo clippy --locked --workspace --all-targets --all-features --no-deps -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --locked --workspace --all-features --no-deps
cargo check --locked -p tinkle-sdk-web -p tinkle-sdk-schema --target wasm32-unknown-unknown
python3 scripts/with-native-fixture.py --port 0 cargo test --locked -p tinkle-sdk --test mobile_fixture -- --ignored
```

Rust unit tests and encrypted TCP interoperability fixtures are separate from
consumer-owned ABI execution and externally orchestrated production-server acceptance
for enrollment, Logout, session review, and retained state. Changed pins or
budgets require fresh scoped qualification in each applicable lane. Keep exact
execution results with the run's evidence; do not transfer an older result to
changed source or pins.
Retain revisions/dirty baseline, toolchains, resolved
versions and checksums/features, commands/filters, timestamps, invocation IDs,
exit results, skips, and raw evidence paths.

## Current published schema pin

The public `buf` registry pin for `tinkle-org_schema_community_neoeinstein-prost`
is `=0.5.0-20261201080057-95f17503ad84.2`, with crate SHA-256
`404a0f3718ace9f020faeb4196590e4bcd1775bb793bf755d214c8d1fb107472`.
BSR module commit `95f17503ad844bec907529d9f18d295c` maps to schema Git revision
`243ee863f8b6bcc136f56a62cc891ebce5355a74` (schema PR #69).
Go consumers own their independent published coordinates in their manifests.

Ordinary registry builds with this pin and matching SDK source use
`compact-wire-reset-v2` and the [asynchronous action APIs](README.md#asynchronous-application-actions),
as well as the [Room queries](docs/architecture.md#room-queries), with default features or `--all-features`.
Before qualifying a build, verify that `Cargo.toml` and `Cargo.lock` resolve this
exact dependency for `--locked` CI. A checkout that still resolves the previous
pin does not exercise this contract. Registry builds need no extra environment
variables, schema checkout, Buf invocation, or Cargo registry patch. Do not set
`TINKLE_SCHEMA_CANDIDATE_*` for these builds.

### Wire identity and retained preparation

Relative to `4fab2d86d256`, the `Update.change` envelope loses connectivity,
renames the bot menu case at tag 49 and shifts the old tags 54–79 down by one.
For example, old tag 58 meant `call_changed`; it now means `call_signals_available`.
The call and dialog notification envelopes use exact `/v2/` application type
URLs; neither `/v1/` envelope nor the unversioned `Update` URL is decoded. This
does not negotiate the wire revision of an RPC response; use a matching server
contract for typed responses. Do not mix old peers or payloads with this pin.

`ThumbnailSource` and `Thumbnail` are singular, each with `file_id: int64` at
tag 1 and positive `width` and `height` (`uint32`) at tags 2 and 3. There is no
media variant enum or list. The descriptor tests check the full method inventory
and exact message shapes, including those in
`crates/tinkle-sdk-schema/tests/representations.rs` and
`crates/tinkle-sdk-schema/tests/auth_contract.rs`.

`crates/tinkle-sdk-storage/src/lib.rs` records `compact-wire-reset-v2` under
`meta.media_encoding`. It rejects every other marker, including the immediate
predecessor `compact-wire-reset-v1`, before retained protobuf
decoding or network use. The marker is a compatibility epoch, not a descriptor
digest.

`crates/tinkle-sdk/src/sending.rs` requires attachment manifest v5 with
`wire_identity: compact-wire-reset-v2`,
`media_contract: singular-thumbnail-compact-wire-reset-v2`, and a settings
string ending in `:singular-thumbnail-compact-wire-reset-v2`. Older manifests
and mismatched v5 manifests fail before retained paths or protobufs are used.
Old payloads are never translated or relabelled.

### Clean media cutover gate

Before switching wire epochs, coordinate clients and servers:

- Start with a fresh, isolated application cache and artifact namespace.
- If the host persists cursors separately, use the complete epoch-prefixed
  principal key passed by the SDK. Do not strip the prefix, alias the key to
  an old projection or carry forward old checkpoints.
- Have the server owner provision fresh, compatible database and media state as
  a separate step. Do not connect to peers using the previous wire epoch.

An unmarked SQLite database with retained journals, bodies, file membership,
transfer intents, queued background work, or outgoing actions is not empty.
Opening it fails without relabelling or deleting its state. The encoding check
runs again under SQLite's write lock before an empty cache is stamped.

Record the selected namespaces and the explicit cutover decision. Keep incompatible
databases and artifacts isolated so uncertain actions can be investigated in their
original environment. Do not change original keys, CAS values, or upload proofs,
or replay mutations against fresh state. Disposing of test data does not cancel
remote work. Neither the SDK nor the local generator resets server state, wipes
accounts, clears protected enrollment, or deploys anything as part of cutover.

Generate UniFFI bindings from the exact native build with the pinned UniFFI
toolchain. Do not mix bindings and libraries across the cutover; optional record
defaults do not make the builds ABI compatible.

## Optional future-schema development

For unpublished schema changes, pass `--async-actions` explicitly before any
local generation or build work. The flag is required for the local workflow,
not for registry builds.

```sh
./scripts/test-schema-candidate.sh --async-actions --output /absolute/temp/candidate
```

To select a schema checkout and run a specific command in the isolated workspace:

```sh
python3 scripts/schema-candidate.py --schema /absolute/schema --async-actions \
  --output /absolute/temp/media-candidate -- cargo test --locked --workspace --all-features
```

`scripts/schema-candidate.py` snapshots the schema and Buf configuration outside
the checkout, then builds the descriptor and generates Rust from that same
snapshot. It rejects changes during generation or verification. The general
path requires a local `protoc-gen-prost` with `bytes=.`, prost `=0.14.6` and
prost-types `=0.14.4`. There is no remote generator fallback.

The helper checks that the registry patch resolves to the generated manifest in
the copied workspace. The patch, generated prost files, and candidate lockfile
stay outside this repository. Use a dedicated output directory and one invocation
at a time per directory. A rerun discards old generation outputs and evidence
but can reuse the Cargo target cache. `candidate.json` records the source and
descriptor SHA-256 digests, wire identity, media contract, and selected opt-ins
only after generation, resolution checks, and the requested command pass.
The generated package version matches the registry pin solely to make the patch
resolve; it does not assign a release coordinate or qualify the published artifact.

Use local schema sources based on the current wire epoch, not an older pin.
Pass `--room-queries` to exercise the typed adapters for `GetRoomMembers` and
`GetRoomOnlineCount` with an isolated candidate. The registry build always includes both.

See [device enrollment](docs/device-enrollment.md#published-schema-checks) for
SDK checks and their verification boundaries.

### Offline Boosts receipt checks

Use a new, disposable directory outside both checkouts. Run this from the
SDK root with the schema checkout beside it:

```sh
set -eu
run=$(mktemp -d "${TMPDIR:?}/boost-receipt.XXXXXX")
trap 'rm -rf -- "$run"' EXIT
trap 'exit 130' INT TERM HUP
TMPDIR="$run" CARGO_BUILD_JOBS=2 python3 -B scripts/schema-candidate.py \
  --async-actions --room-queries --offline-boosts --output "$run/check"
```

This mode requires local Buf, Python protobuf, `protoc-gen-go`, Go, and cached
dependencies including the published prost archive and Go protobuf v1.36.12.
The [offline generator](scripts/offline_boosts.py) checks the archive against
`Cargo.lock`. It compares the complete application descriptor, excluding
source locations, against the published one plus exactly two reviewed additions:
the stale first-execution outcome and the channel username snapshot. It
generates the new prost fields and messages on the unchanged declarations.
Other changes fail rather than producing partial bindings. This is a narrow
descriptor-based generator, not a fresh registry build.

The local Go plugin consumes the same descriptor. The encrypted Rust tests
pass synthetic requests to the [Go codec fixture](scripts/fixtures/boost_receipt.go)
and check responses against the original journal. The fixture is not a
payment issuer or a Room decision store. The ordinary build does not compile
the rejection branch and cannot retire an intent from an unknown tag.

## Published artifact integration

### Verifying the published Room queries

Check the coordinate against BSR rather than constructing the version:

```sh
buf registry sdk version --module=buf.build/tinkle-org/schema:95f17503ad844bec907529d9f18d295c \
  --plugin=buf.build/community/neoeinstein-prost:v0.5.0
```

In the ordinary workspace, run the [locked checks above](#sdk-pins-and-qualification)
and CI's MSRV check. The focused checks below cover both Room methods, including
the full descriptor inventory, native encrypted calls, and the UniFFI/web adapters:

```sh
cargo test --locked -p tinkle-sdk-schema --test room_queries --test auth_contract
cargo test --locked -p tinkle-sdk --test messages_service_regressions --test service_review_regressions
cargo test --locked -p tinkle-sdk-ffi -p tinkle-sdk-web --lib room
python3 -m unittest discover -s tests -p 'test_schema_candidate.py'
```

Consumers must regenerate Swift/Kotlin from the matching native library. Verify
the [Room denial contract](docs/architecture.md#room-queries) against a separately
qualified server using the same published schema; the SDK fixture cannot establish it.

Keep the three Syntra dependencies aligned with the
[SDK pins](#sdk-pins-and-qualification), without source
patches. A changed manifest/lockfile requires new qualification. Mobile protected
storage, network/trust distribution, capacity, deployment, and server-side
admission, revocation, and restore safety require separate qualification. The SDK
expects authoritative [retirement evidence](docs/device-enrollment.md#permanent-retirement-observation);
its checks do not establish server-side rollback protection.
Rust host tests and consumer application execution have distinct evidence scopes;
see [integration verification](docs/platform-ios-android-wasm.md#consumer-qualification).
The pin and checks listed here do not claim live-server, backend-worker, or
simulator/device execution.

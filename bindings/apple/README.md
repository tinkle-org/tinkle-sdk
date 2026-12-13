# TinkleSDK for native Swift (unpublished candidate)

`bindings/apple/Package.swift` vends one iOS library, `TinkleSDK`. It compiles
`Sources/TinkleSDK/TinkleSDK.swift` against the local static binary target at
`Artifacts/TinkleSDKFFI.xcframework`. The Clang module is `TinkleSDKFFI`.
Use the staged package below; a bare checkout does not contain the generated
inputs. Both Swift manifests require tools version 5.10 or newer.

`bindings/apple/build-apple.sh` owns Apple compilation and UniFFI generation.
App builds must not invoke this producer or also link another copy of the SDK.
The recipe uses Rust 1.99.1, UniFFI 0.32.2 and its [pinned generator revision](https://github.com/mozilla/uniffi-rs/commit/7bc621ee9d0d15371d792612707ba5ed4111f950),
the release profile, default features, and an iOS 16.4 minimum.
Both producers run bindgen from the frozen workspace root. Cargo metadata
discovers `bindings/tinkle-sdk-ffi/uniffi.toml`; `--config` only accepts global
configuration in 0.32. Regenerate both bindings and rebuild both native packages
together: the old and new checksum tables differ even with contract version 30.

## Build handoff (only after source editing stops)

Prerequisites: macOS with full Xcode selected (`DEVELOPER_DIR` is supported),
Python 3, Git, Rustup with Rust 1.99.1 and its two Apple arm64 targets installed,
and network access to the pinned Cargo registries and UniFFI Git revision. There
is no live database, device or simulator-runtime requirement. The build runs in
an isolated Cargo home/target directory, so it downloads dependencies rather than
using user Cargo configuration. It does not install Rust targets itself.

From the `tinkle-sdk` root:

```sh
# Use a new output path, outside this checkout (or beneath ignored target/).
out=$(mktemp -d)
producer=bindings/apple/apple-artifact.py
bash bindings/apple/build-apple.sh "$out/artifacts"
python3 -B "$producer" check-source "$out/artifacts/apple-manifest.json"
python3 -B "$producer" pin "$out/artifacts" "$out/candidate.lock.json"
python3 -B "$producer" stage-package "$out/artifacts" "$out/candidate.lock.json" "$out/TinkleSDK"
```

The raw output contains `apple-manifest.json`, `TinkleSDK.swift`, and
`TinkleSDKFFI.xcframework`. The producer uses Cargo package `tinkle-sdk-ffi`
at `bindings/tinkle-sdk-ffi/Cargo.toml`. Each slice contains `libtinkle_sdk_ffi.a`,
`Headers/TinkleSDKFFI.h`, and `Headers/module.modulemap`.

The local candidate lock pins source, build, API, schema, and manifest.
`stage-package` checks the lock against the working source and the complete
artifact inventory, then verifies the copies before exposing a **new** package
directory. Keep the raw manifest and lock as evidence. Deliver `$out/TinkleSDK`
in full: its root contains `Package.swift`, `LICENSE`,
`Sources/TinkleSDK/TinkleSDK.swift`, and `Artifacts/TinkleSDKFFI.xcframework`.
It needs no Rust sources, generator, or sibling checkout. If you transport it
as an archive, pin the archive's own SHA-256 separately.

Mobile must keep verifying its approved set against its pinned manifest: crate
`tinkle-ffi`, `rust/bridge/ffi/Cargo.toml`, `swift/{build-apple.sh,apple-artifact.py,check-ffi.sh}`,
`swift/Smoke/main.swift`, and `LibTinkleFfi.xcframework`. Do not rename or re-pin
that set to match this checkout. Adopting a candidate requires the matched
manifest, lock, generated Swift, and XCFramework together, with the mobile
verifier and integration paths updated in that same handoff. This SDK producer
only accepts the new layout.

## Isolated Simulator smoke

Add the staged folder as a local Xcode package and select its `TinkleSDK`
library, or use `.package(path: "../TinkleSDK")` and a target dependency of
`.product(name: "TinkleSDK", package: "TinkleSDK")`. The isolated package in
`Tests/PackageConsumer` initializes Rust and checks a by-value push route with
an integer above 2^53. It opens empty in-memory SQLite and a disconnected Bootstrap client. Even
with the requested cache principal selected, `localDialogs` and `localHistory`
must each throw `FfiError.Auth`: a successful page, including `[]`, fails the
smoke. `getSelfProfile()` must also fail without enrollment. The test does not restore or fabricate ACTIVE enrollment, register for push, or
contact a service. This does not test an admitted owner's results.

Use an explicit **booted arm64 iOS Simulator** UDID. The script copies the
consumer beside the staged package, builds it there and runs it on the Simulator:

```sh
bash bindings/apple/run-native-consumer.sh "$out" "$SIMULATOR_UDID"
```

Success prints the Rust room-key check and both typed rejections. Plain macOS
`swift test` is not this check. A newer Simulator is not minimum-OS or device proof.

## Provenance and drift

- Snapshot all Git-tracked and non-ignored untracked regular working files,
  including dirty Rust sources, manifests, lockfile, `.cargo` configuration and
  producer scripts. Deleted tracked files are absent. Symlinks and submodules
  fail closed. An unstaged move captures the non-ignored destination and omits
  the deleted tracked path. File paths, executable bits and SHA-256 digests form
  a canonical source fingerprint; revision and dirty status are also recorded. This is
  intentionally conservative: even a documentation-only input change requires
  a new approval/build. Ignored artifacts are not source inputs.
- Recheck the tree after snapshotting and before sealing. Edits during the build
  fail instead of approving a mixture of revisions. `check-source` and `pin`
  also reject a build whose source or build scripts have since changed.
- Use the snapshot's locked dependencies and a fresh target directory for both
  `aarch64-apple-ios` and `aarch64-apple-ios-sim`. Caller Cargo config, Rust flags,
  C flags and schema-candidate environment variables are not inherited. External
  path dependencies are rejected. The manifest records Rust/Cargo/Xcode and SDK
  versions plus the build recipe; it is provenance, not a bit-for-bit build claim.
- Generate unformatted Swift, header and module map from **each actual archive**;
  diff the complete generated directories, then compile/link an initialization
  call for both platforms. This never discovers or executes on a device.
- Hash the entire Swift/header/module-map bytes as the API fingerprint. This
  covers field order, enum payloads and callback definitions—not just UniFFI's
  checksum-blind record names. It is conservative generated-code identity, not
  a parsed semantic compatibility classifier. Hash every payload file as well.
- Manifest digests detect stale/mixed inputs; they are not signatures. Approve
  output from a trusted producer and pin the distributed archive's SHA-256.
  An offline consumer cannot see later edits in another checkout: every Rust
  handoff needs its own approval; never relabel an old artifact to match new source.

## Swift FFI consumer link check

`check-ffi.sh` compiles the generated Swift wrapper and `Tests/LinkCheck/main.swift`,
which imports the generated C module and links the UniFFI initialization call
against each slice. The producer runs this check before sealing.

```sh
bash bindings/apple/check-ffi.sh "$out/artifacts"
```

The linked outputs target iOS device and iOS Simulator. This check does not
install or run them.

## Local checks without artifact builds

```sh
python3 -B -m unittest discover -s tests -p 'test_apple_artifact.py' -v
for script in bindings/apple/*.sh; do bash -n "$script" || exit 1; done
shellcheck bindings/apple/*.sh
actionlint
```

The Python fixtures exercise the producer contract without Apple tools. The
separate `swift-package.yml` workflow rebuilds both slices, stages the local
package and runs the consumer on an arm64 iPad Simulator. It does not publish
artifacts or promote a candidate.

# Android SDK AAR (unpublished candidate)

This recipe builds the `tinkle-sdk-ffi` release `cdylib` with default features
for `arm64-v8a`, `armeabi-v7a`, `x86_64`, and `x86`. It generates standard Kotlin
from each library and assembles a standalone Android library. It does not build
an app, register a bridge, publish artifacts or change consumer approvals.

## Hosted runner contract

Use a fresh Linux x86_64 CI runner (`CI=true`) with Python 3.11+, Git, Rustup,
Rust/Cargo 1.99.1 with all four Android targets already installed, and an
installed Android NDK **27.1.12297006**. Provide `JAVA_HOME` (JDK 17), Gradle
9.3.1 on `PATH` and `ANDROID_HOME` with platform 36 and Build Tools 36.0.0.
The recipe uses fresh Cargo and Gradle homes. Allow access to the locked Cargo
registries, the pinned UniFFI Git revision, Google Maven, Maven Central and the
Gradle Plugin Portal. Use the Python entry point, not Gradle in the checkout.

Example step for an already provisioned runner, from the SDK checkout:

```sh
out=$(mktemp -d)
python3 -B bindings/android/build-android.py \
  --ndk "$ANDROID_HOME/ndk/27.1.12297006" --expected-source-sha256 "$FROZEN_SOURCE_SHA256" \
  "$out/android"
```

The destination must be new and outside the SDK checkout. To require a known
snapshot (for example from the Apple producer), pass `--expected-source-sha256`
with the value of that manifest's `source.sha256`. The recipe uses the same
snapshot and fingerprint code as Apple and checks the checkout again before
exposing the outputs. The fingerprint covers tracked and non-ignored untracked
working files, including dirty edits. Build both platforms from the same frozen
checkout if their fingerprints need to match.

Every build uses `cargo rustc --locked`, an API 24 Clang driver with LLD for the
selected Rust target, and explicit linker arguments for a SHA-1 GNU build ID and LOAD
alignment. The required alignment is 16 KiB for 64-bit ABIs and 4 KiB for 32-bit
ABIs. Before writing the manifest, the recipe checks the copied libraries' ELF
type, class, machine, LOAD alignment, and build ID with the pinned NDK's
`llvm-readelf`. It does not strip the libraries.

The producer checks the locked UniFFI runtime and builds bindgen 0.32.2 at the
same revision as the Apple recipe. This includes the [ARM64 checksum fix](https://github.com/mozilla/uniffi-rs/pull/2935).
Cargo metadata discovers the frozen crate config (not a global `--config`):
`bindings/tinkle-sdk-ffi/uniffi.toml`, `--crate tinkle_sdk_ffi`, `--metadata-no-deps`
and `--no-format`. The generated Android cleaner uses the JNA fallback on API 24
and SystemCleaner only on API 34+. All four generated files must agree byte for byte. A clean
Gradle project compiles that single source with AGP 8.12.0 and Kotlin 2.1.20.
The producer verifies the packaged libraries against the inspected inputs,
checks for compiled binding classes and compares the Kotlin SHA-256 marker in
`classes.jar` (`META-INF/tinkle-sdk/kotlin.sha256`) with the generated file.

## Output contract (format 2)

- `tinkle-sdk.aar`: compiled `com.tinkle.sdk` bindings, consumer rules and
  `jni/<abi>/libtinkle_sdk_ffi.so` for all four ABIs.
- `kotlin/com/tinkle/sdk/tinkle_sdk_ffi.kt`: matching source for review and
  downstream generation, **not** another source set to compile with the AAR.
- `jniLibs/<abi>/libtinkle_sdk_ffi.so`: unstripped copies for verification
  and retention, **not** another set of libraries to package.
- `android-manifest.json`: `source.sha256` is the shared source fingerprint;
  `source.files` is the exact input inventory, with `source.revision` and
  `source.dirty` for context. `build` records the recipe and observed Rust/Cargo
  versions, hashed as `build_sha256`. `files` pins the AAR and generated Kotlin
  by relative path and SHA-256. `abis` is keyed by Android ABI and records `target`, relative
  `path`, `sha256`, `build_id`, and observed `min_load_alignment` in bytes.

Record the manifest SHA-256 and independently reviewed full Kotlin SHA-256
outside the artifact set. The marker detects accidental mismatches, not origin
or compiler correctness. Verify the trusted digests and shared source before use.

Binary consumers use just the verified AAR plus Kotlin stdlib 2.1.20,
`net.java.dev.jna:jna:5.18.1@aar` and
`org.jetbrains.kotlinx:kotlinx-coroutines-android:1.10.2`. AndroidX annotations
are compile-only. Call `com.tinkle.sdk.uniffiEnsureInitialized()` before
`com.tinkle.sdk.tinkleSdkFfiInit()` at startup. Never load the classic SDK as
well. Hosted compilation, reproducibility, shrinking, final APK alignment and
installed runtime checks remain necessary, especially ARM64 checksum validation
on this UniFFI version. Do not disable checksums.

## Offline checks (no Android tools)

```sh
python3 -B bindings/android/build-android.py --dry-run
python3 -B -m unittest discover -s tests -p 'test_android_artifact.py' -v
```

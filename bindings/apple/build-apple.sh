#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 ]]; then
  echo "Usage: bash $0 NEW_ARTIFACTS_DIRECTORY" >&2
  exit 2
fi

physical_dir() {
  # Bash's builtin pwd can preserve alternate casing on macOS.
  CDPATH='' cd -P -- "$1" && /bin/pwd -P
}
apple_dir=$(physical_dir "$(dirname "${BASH_SOURCE[0]}")")
root=$(physical_dir "$apple_dir/../..")
parent=$(physical_dir "$(dirname "$1")")
dest="$parent/$(basename "$1")"
if [[ -e "$dest" || -L "$dest" ]]; then
  echo "Refusing to replace $dest; choose a new output path." >&2
  exit 1
fi
if [[ "$parent" == "$root" || "$parent" == "$root/"* ]]; then
  echo 'Choose a new output directory outside the SDK checkout.' >&2
  exit 1
fi
stage=$(mktemp -d "${TMPDIR:-/tmp}/tinkle-producer.XXXXXX")
out=$(mktemp -d "$parent/.apple-build.XXXXXX")
trap 'rm -rf "$stage" "$out"' EXIT
python3 "$apple_dir/apple-artifact.py" snapshot "$stage/src" "$stage/source.json"
mkdir "$stage/home" "$stage/headers"
developer=$(xcode-select -p)
developer=${DEVELOPER_DIR:-$developer}

# Build only the frozen tree, without caller Cargo config, flags or schema overrides.
env -i PATH="$PATH" HOME="$stage/home" TMPDIR="$stage" \
  DEVELOPER_DIR="$developer" RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}" \
  RUSTUP_TOOLCHAIN=1.99.1 CARGO_HOME="$stage/cargo" \
  CARGO_TARGET_DIR="$stage/target" IPHONEOS_DEPLOYMENT_TARGET=16.4 ZERO_AR_DATE=1 \
  CARGO_ENCODED_RUSTFLAGS="--remap-path-prefix=$stage=/tinkle-build" \
  bash -s -- "$stage" "$out" <<'BUILD'
set -euo pipefail
stage=$1 out=$2
cd "$stage/src"
python3 -B - "$stage/build.json" <<'PY'
import json, pathlib, re, subprocess, sys
def run(*args):
    return subprocess.check_output(args, text=True).strip()
data = {key: run(*command) for key, command in {
    'rustc': ['rustc', '-Vv'], 'cargo': ['cargo', '-V'],
    'xcode': ['xcodebuild', '-version'],
    'iphoneos_sdk': ['xcrun', '--sdk', 'iphoneos', '--show-sdk-version'],
    'iphonesimulator_sdk': ['xcrun', '--sdk', 'iphonesimulator', '--show-sdk-version'],
}.items()}
declared = re.search(r'^channel\s*=\s*"([^"]+)"', pathlib.Path('rust-toolchain.toml').read_text(), re.M)
if not declared or declared[1] != '1.99.1' or not all(
    data[key].startswith(key + ' 1.99.1 ') for key in ('cargo', 'rustc')
):
    sys.exit('Apple producer requires the declared Rust/Cargo 1.99.1 toolchain')
pathlib.Path(sys.argv[1]).write_text(json.dumps(data))
PY
if [[ $(cargo tree --locked -p tinkle-sdk-ffi -i uniffi --depth 0 --prefix none) != 'uniffi v0.32.2' ]]; then
  echo 'Expected tinkle-sdk-ffi to use UniFFI 0.32.2' >&2
  exit 1
fi
# Fail on path dependencies outside the snapshot instead of reading a sibling checkout.
cargo metadata --locked --format-version 1 > "$stage/metadata.json"
python3 - "$stage/metadata.json" "$stage/src" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[2]).resolve()
packages = json.loads(pathlib.Path(sys.argv[1]).read_text())['packages']
syntra_version = '1.0.0-rc.12'
for name in ('syntra-core', 'syntra-runtime', 'syntra-net'):
    if [(p['version'], p['source']) for p in packages if p['name'] == name] != [
        (syntra_version, 'registry+https://github.com/rust-lang/crates.io-index')
    ]:
        sys.exit(f'Expected published {name} {syntra_version}')
for package in packages:
    if package['source'] is None:
        pathlib.Path(package['manifest_path']).resolve().relative_to(root)
PY
rev=$(python3 -B bindings/apple/apple-artifact.py generator-rev)
cargo install --locked --git https://github.com/mozilla/uniffi-rs \
  --rev "$rev" --bin uniffi-bindgen \
  --features cli --root "$stage/tools" uniffi
generator="$stage/tools/bin/uniffi-bindgen"
if [[ $("$generator" --version) != 'uniffi-bindgen 0.32.2' ]]; then
  echo 'Expected uniffi-bindgen 0.32.2' >&2
  exit 1
fi
args=()
for target in aarch64-apple-ios aarch64-apple-ios-sim; do
  sdk=iphoneos
  [[ $target != *-sim ]] || sdk=iphonesimulator
  SDKROOT=$(xcrun --sdk "$sdk" --show-sdk-path) cargo rustc --locked \
    -p tinkle-sdk-ffi --release --lib --target "$target" --crate-type staticlib -- --print=native-static-libs
  lib="$CARGO_TARGET_DIR/$target/release/libtinkle_sdk_ffi.a"
  "$generator" generate "$lib" --crate tinkle_sdk_ffi --language swift \
    --metadata-no-deps --no-format --out-dir "$stage/$sdk"
  args+=(-library "$lib" -headers "$stage/headers")
done
diff -ru "$stage/iphoneos" "$stage/iphonesimulator"
grep -Fq 'if (uniffi_tinkle_sdk_ffi_checksum_func_tinkle_sdk_ffi_init() !=' "$stage/iphoneos/TinkleSDK.swift"
cp "$stage/iphoneos/TinkleSDK.swift" "$out/"
cp "$stage/iphoneos/TinkleSDKFFI.h" "$stage/headers/"
cp "$stage/iphoneos/TinkleSDKFFI.modulemap" "$stage/headers/module.modulemap"
framework="$out/TinkleSDKFFI.xcframework"
xcodebuild -create-xcframework "${args[@]}" -output "$framework"
for suffix in '' '-simulator'; do
  triple=aarch64-apple-ios
  [[ -z $suffix ]] || triple+=-sim
  slice="$framework/ios-arm64$suffix"
  cmp "$slice/libtinkle_sdk_ffi.a" "$CARGO_TARGET_DIR/$triple/release/libtinkle_sdk_ffi.a"
  diff -ru "$slice/Headers" "$stage/headers"
done
bash bindings/apple/check-ffi.sh "$out"
BUILD

# A changed working tree invalidates the build, even if its API checksums stayed equal.
python3 "$apple_dir/apple-artifact.py" seal "$out" "$stage/source.json" "$stage/build.json"
python3 - "$out" "$dest" <<'PY'
import os, sys
if os.path.lexists(sys.argv[2]):
    sys.exit('Destination appeared during build; refusing to replace it')
os.rename(sys.argv[1], sys.argv[2])
PY
echo "Built $dest; see bindings/apple/README.md to stage this local candidate."

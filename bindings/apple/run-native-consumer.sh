#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 ]]; then
  echo "Usage: bash $0 STAGED_TinkleSDK_PARENT BOOTED_SIMULATOR_UDID" >&2
  exit 2
fi
apple_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
fixture="$apple_dir/Tests/PackageConsumer"
consumer="$1/PackageConsumer"
# Reserve a fresh build root: don't merge with another test or reuse its binary.
mkdir "$consumer"
cp "$fixture/Package.swift" "$consumer/"
cp -R "$fixture/Sources" "$consumer/"
sdk=$(xcrun --sdk iphonesimulator --show-sdk-path)
args=(--package-path "$consumer" --sdk "$sdk" --triple arm64-apple-ios16.4-simulator)
xcrun swift build "${args[@]}" --product NativeConsumer
bin=$(xcrun swift build "${args[@]}" --show-bin-path)
xcrun simctl spawn "$2" "$bin/NativeConsumer"

#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 || -z "$1" ]]; then
  echo "Usage: bash $0 ARTIFACTS_DIRECTORY" >&2
  exit 2
fi
apple_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
artifacts=$(cd "$1" && pwd -P)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/tinkle-sdk-ffi-link.XXXXXX")
trap 'rm -rf "$scratch"' EXIT

for sdk in iphoneos iphonesimulator; do
  suffix=''
  [[ $sdk != iphonesimulator ]] || suffix=-simulator
  slice="$artifacts/TinkleSDKFFI.xcframework/ios-arm64$suffix"
  xcrun --sdk "$sdk" swiftc -target "arm64-apple-ios16.4$suffix" \
    -sdk "$(xcrun --sdk "$sdk" --show-sdk-path)" -I "$slice/Headers" \
    "$artifacts/TinkleSDK.swift" "$apple_dir/Tests/LinkCheck/main.swift" "$slice/libtinkle_sdk_ffi.a" \
    -framework Security -framework SystemConfiguration -lc++ -liconv -lz -o "$scratch/$sdk-link"
done

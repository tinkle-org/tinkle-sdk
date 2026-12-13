// swift-tools-version: 5.10
import PackageDescription

// Use a matched local candidate (see README.md in bindings/apple).
let package = Package(
    name: "TinkleSDK",
    platforms: [.iOS("16.4")],
    products: [.library(name: "TinkleSDK", targets: ["TinkleSDK"])],
    targets: [
        .binaryTarget(
            name: "TinkleSDKFFI",
            path: "Artifacts/TinkleSDKFFI.xcframework"
        ),
        .target(
            name: "TinkleSDK",
            dependencies: ["TinkleSDKFFI"],
            path: "Sources/TinkleSDK",
            sources: ["TinkleSDK.swift"],
            linkerSettings: [
                .linkedFramework("Security"), .linkedFramework("SystemConfiguration"),
                .linkedLibrary("c++"), .linkedLibrary("iconv"), .linkedLibrary("z"),
            ]
        ),
    ]
)

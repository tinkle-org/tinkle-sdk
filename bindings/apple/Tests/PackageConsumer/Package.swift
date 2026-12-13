// swift-tools-version: 5.10
import PackageDescription

let package = Package(
    name: "NativeConsumer",
    platforms: [.iOS("16.4")],
    dependencies: [.package(path: "../TinkleSDK")],
    targets: [.executableTarget(name: "NativeConsumer", dependencies: [
        .product(name: "TinkleSDK", package: "TinkleSDK"),
    ])]
)

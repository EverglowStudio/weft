// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "WeftMediaApple",
    platforms: [.iOS(.v16), .macCatalyst(.v16)],
    products: [.library(name: "WeftMediaApple", targets: ["WeftMediaApple"])],
    targets: [
        .target(name: "WeftMediaBytes"),
        .target(name: "WeftMediaApple", dependencies: ["WeftMediaBytes"]),
        .testTarget(name: "WeftMediaAppleTests", dependencies: ["WeftMediaApple"]),
    ]
)

// swift-tools-version: 6.2
import PackageDescription

let package = Package(
  name: "WeftPeerDiscovery",
  platforms: [.macOS(.v13), .iOS(.v16), .macCatalyst(.v16)],
  products: [.library(name: "WeftPeerDiscovery", targets: ["WeftPeerDiscovery"])],
  targets: [.target(name: "WeftPeerDiscovery")]
)

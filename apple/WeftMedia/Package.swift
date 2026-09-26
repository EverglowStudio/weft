// swift-tools-version: 6.0
import PackageDescription
import Foundation

// tools/dependencies.py prepares and verifies this exact offline closure before
// SwiftPM resolution. Artifacts stay outside Git; there is no remote fallback.
struct NativeDependencyLock: Decodable {
    struct Binary: Decodable { let name: String }
    let targets: [Binary]
}
let lockURL = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
    .appendingPathComponent("tools/dependencies.lock.json")
let binaryNames = try JSONDecoder().decode(NativeDependencyLock.self,
    from: Data(contentsOf: lockURL)).targets.map(\.name)
let nativeDependencies: [Target.Dependency] = binaryNames.map { .target(name: $0) }
let package = Package(
    name: "WeftMediaApple",
    platforms: [.iOS(.v16), .macCatalyst(.v16)],
    products: [.library(name: "WeftMediaApple", targets: ["WeftMediaApple"])],
    targets: binaryNames.map { .binaryTarget(name: $0, path: "Artifacts/\($0).xcframework") } + [
        .target(name: "WeftMediaBytes"),
        .target(name: "WeftMediaMPV", dependencies: nativeDependencies,
            cSettings: [.headerSearchPath("../../Artifacts/Headers")],
            linkerSettings: [
                .linkedFramework("AVFoundation"),
                .linkedFramework("CoreAudio"),
                .linkedFramework("AudioToolbox"),
                .linkedFramework("CoreVideo"),
                .linkedFramework("CoreFoundation"),
                .linkedFramework("CoreMedia"),
                .linkedFramework("Metal"),
                .linkedFramework("VideoToolbox"),
                .linkedFramework("Foundation"),
                .linkedFramework("QuartzCore"),
                .linkedFramework("IOSurface"),
                .linkedFramework("CoreGraphics"),
                .linkedFramework("CoreText"),
                .linkedFramework("UIKit"),
                .linkedFramework("Security"),
                .linkedFramework("IOKit", .when(platforms: [.macCatalyst])),
                .linkedFramework("OpenGLES", .when(platforms: [.iOS])),
                .linkedLibrary("bz2"),
                .linkedLibrary("iconv"),
                .linkedLibrary("expat"),
                .linkedLibrary("resolv"),
                .linkedLibrary("xml2"),
                .linkedLibrary("z"),
                .linkedLibrary("c++"),
            ]),
        .target(name: "WeftMediaApple", dependencies: ["WeftMediaBytes", "WeftMediaMPV"]),
        .testTarget(name: "WeftMediaAppleTests", dependencies: ["WeftMediaApple", "WeftMediaMPV"]),
    ]
)

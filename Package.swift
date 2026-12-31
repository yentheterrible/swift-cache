// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "SwiftCache",
    platforms: [
        .macOS(.v13), .iOS(.v16), .tvOS(.v16), .watchOS(.v9)
    ],
    products: [
        .library(name: "SwiftCache", targets: ["SwiftCache"]),
        .executable(name: "SwiftCacheBenchmarks", targets: ["SwiftCacheBenchmarks"])
    ],
    targets: [
        .target(name: "SwiftCache"),
        .testTarget(name: "SwiftCacheTests", dependencies: ["SwiftCache"]),
        .executableTarget(name: "SwiftCacheBenchmarks", dependencies: ["SwiftCache"], path: "Benchmarks")
    ]
)

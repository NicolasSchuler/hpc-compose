// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "HpcComposeBar",
    platforms: [
        .macOS(.v14),
    ],
    products: [
        .library(name: "HpcComposeBarCore", targets: ["HpcComposeBarCore"]),
        .executable(name: "hpc-compose-bar-app", targets: ["HpcComposeBarApp"]),
        .executable(name: "hpc-compose-bar-selftest", targets: ["HpcComposeBarSelfTest"]),
    ],
    targets: [
        .target(
            name: "HpcComposeBarCore",
            path: "Sources/HpcComposeBarCore"
        ),
        .target(
            name: "HpcComposeBarCoreChecks",
            dependencies: ["HpcComposeBarCore"],
            path: "Sources/HpcComposeBarCoreChecks"
        ),
        .executableTarget(
            name: "HpcComposeBarApp",
            dependencies: ["HpcComposeBarCore"],
            path: "Sources/HpcComposeBarApp"
        ),
        .executableTarget(
            name: "HpcComposeBarSelfTest",
            dependencies: ["HpcComposeBarCore", "HpcComposeBarCoreChecks"],
            path: "Sources/HpcComposeBarSelfTest"
        ),
        .testTarget(
            name: "HpcComposeBarTests",
            dependencies: ["HpcComposeBarCore", "HpcComposeBarCoreChecks"],
            path: "Tests/HpcComposeBarTests"
        ),
    ]
)

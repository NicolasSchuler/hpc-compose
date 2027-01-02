import Foundation
import HpcComposeBarCore
import HpcComposeBarCoreChecks

@main
struct SelfTest {
    @MainActor
    static func main() throws {
        let args = CommandLine.arguments
        func value(of flag: String) -> String? {
            guard let at = args.firstIndex(of: flag), at + 1 < args.count else { return nil }
            return args[at + 1]
        }

        if let path = value(of: "--snapshot") {
            try CoreCheckSuite.verifySnapshotFixture(atPath: path)
            return
        }

        if let path = value(of: "--snapshot-schema") {
            try CoreCheckSuite.verifySnapshotSchema(atPath: path)
            return
        }

        if let path = value(of: "--effective-config") {
            try CoreCheckSuite.verifyEffectiveConfigJSON(atPath: path)
            return
        }

        let rendered = try CoreCheckSuite.runCoreAndPresentationChecks()
        try CoreCheckSuite.runViewModelAndTokenChecks(designTokensPath: value(of: "--design-tokens"))

        if let path = value(of: "--icon-sheet") {
            let scale = value(of: "--icon-scale").flatMap(Int.init) ?? 4
            guard (1...16).contains(scale) else {
                fputs("FAIL: --icon-scale takes 1 to 16 pixels per point\n", stderr)
                exit(1)
            }
            try writeIconSheet(
                to: URL(fileURLWithPath: path),
                scale: scale,
                dark: value(of: "--appearance") == "dark"
            )
            print("Wrote icon sheet to \(path)")
        }

        print(
            "HpcComposeBarSelfTest OK (\(rendered) base icons + \(PetPose.allCases.count) poses, pixel checks, "
                + "snapshot decoding of telemetry/services/reason kinds/job and session transitions/released alerts, "
                + "banners from released alerts or else transitions, "
                + "pattern findings, per-service GPU shares, history time scale, "
                + "formatters, failure headlines, fleet glance weighted by GPU count, service tree)"
        )
    }
}

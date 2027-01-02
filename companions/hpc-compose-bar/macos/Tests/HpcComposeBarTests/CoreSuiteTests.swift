import Foundation
import HpcComposeBarCore
import HpcComposeBarCoreChecks
import XCTest

@MainActor
final class CoreSuiteTests: XCTestCase {
    private func installXCTestHandler() {
        CoreCheckSuite.onFailure = { message, file, line in
            XCTFail(message, file: file, line: line)
        }
    }

    private func repoDesignTokensPath() -> String? {
        // Tests/HpcComposeBarTests/CoreSuiteTests.swift -> repo root/schema/design-tokens.json
        let fileURL = URL(fileURLWithPath: #filePath)
        let repoRoot = fileURL
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let tokensURL = repoRoot.appendingPathComponent("schema/design-tokens.json")
        return FileManager.default.fileExists(atPath: tokensURL.path) ? tokensURL.path : nil
    }

    func testCoreIconsSnapshotsAndPresentationChecks() throws {
        installXCTestHandler()
        defer { CoreCheckSuite.onFailure = nil }

        let rendered = try CoreCheckSuite.runCoreAndPresentationChecks()
        XCTAssertGreaterThan(rendered, 0)
    }

    func testViewModelLogicAndDesignTokenParityChecks() throws {
        installXCTestHandler()
        defer { CoreCheckSuite.onFailure = nil }

        let tokensPath = try XCTUnwrap(
            repoDesignTokensPath(),
            "expected checked-in schema/design-tokens.json relative to package"
        )
        try CoreCheckSuite.runViewModelAndTokenChecks(designTokensPath: tokensPath)
    }
}

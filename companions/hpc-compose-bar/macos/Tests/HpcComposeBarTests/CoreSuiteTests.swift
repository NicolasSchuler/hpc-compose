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

    private func repoSchemaFile(_ relativePath: String) -> String? {
        // Tests/HpcComposeBarTests/CoreSuiteTests.swift -> repo root/<relativePath>
        let fileURL = URL(fileURLWithPath: #filePath)
        let repoRoot = fileURL
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let url = repoRoot.appendingPathComponent(relativePath)
        return FileManager.default.fileExists(atPath: url.path) ? url.path : nil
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
            repoSchemaFile("schema/design-tokens.json"),
            "expected checked-in schema/design-tokens.json relative to package"
        )
        try CoreCheckSuite.runViewModelAndTokenChecks(designTokensPath: tokensPath)
    }

    func testSnapshotSchemaEnumParity() throws {
        installXCTestHandler()
        defer { CoreCheckSuite.onFailure = nil }

        let schemaPath = try XCTUnwrap(
            repoSchemaFile("schema/bar-snapshot.schema.json"),
            "expected checked-in schema/bar-snapshot.schema.json relative to package"
        )
        try CoreCheckSuite.verifySnapshotSchema(atPath: schemaPath)
    }
}

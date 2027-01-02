import Foundation
import HpcComposeBarCore
import XCTest

final class BarCliTests: XCTestCase {
    private let shURL = URL(fileURLWithPath: "/bin/sh")

    func testCliResultDiagnosticAndVersionParsing() {
        let ok = CliResult(status: 0, stdout: "hpc-compose-bar 0.5.4\n", stderr: "ignored")
        XCTAssertTrue(ok.succeeded)
        XCTAssertNil(ok.diagnostic)
        XCTAssertEqual(ok.versionText, "0.5.4")

        let failed = CliResult(status: 2, stdout: "", stderr: "line 1\n   \n  final error line  \n")
        XCTAssertFalse(failed.succeeded)
        XCTAssertEqual(failed.diagnostic, "final error line")
        XCTAssertNil(failed.versionText)

        let emptyStderr = CliResult(status: 7, stdout: "", stderr: "   \n")
        XCTAssertEqual(emptyStderr.diagnostic, "exited with status 7")

        let longErr = String(repeating: "x", count: 220)
        let truncated = CliResult(status: 1, stdout: "", stderr: longErr)
        XCTAssertEqual(truncated.diagnostic?.count, 160)
        XCTAssertTrue(truncated.diagnostic?.hasSuffix("…") == true)
    }

    func testEnvironmentAugmentsPathWithoutDuplicatesAndResolveHandlesPathAndBareNames() {
        let env = BarCli.environment(
            base: ["PATH": "/usr/bin:/opt/homebrew/bin"],
            home: "/Users/tester"
        )
        let entries = (env["PATH"] ?? "").split(separator: ":").map(String.init)
        XCTAssertEqual(entries, [
            "/usr/bin",
            "/opt/homebrew/bin",
            "/Users/tester/.local/bin",
            "/Users/tester/.cargo/bin",
            "/usr/local/bin",
        ])

        XCTAssertEqual(
            BarCli.resolve("/custom/bin/hpc-compose")?.path,
            "/custom/bin/hpc-compose"
        )
        let resolved = BarCli.resolve(
            "hpc-compose",
            path: "/first:/second",
            isExecutable: { $0 == "/second/hpc-compose" }
        )
        XCTAssertEqual(resolved?.path, "/second/hpc-compose")
        XCTAssertNil(
            BarCli.resolve("missing", path: "/first:/second", isExecutable: { _ in false })
        )
    }

    func testBoundedPipeBufferCapsRetainedBytesWithoutCrashing() {
        let buf = BoundedPipeBuffer(limit: 8)
        buf.append(Data("12345".utf8))
        buf.append(Data("67890".utf8))
        buf.append(Data("extra".utf8))
        XCTAssertEqual(String(decoding: buf.snapshot(), as: UTF8.self), "12345678")

        let zero = BoundedPipeBuffer(limit: 0)
        zero.append(Data("abc".utf8))
        XCTAssertTrue(zero.snapshot().isEmpty)
    }

    func testRunProcessCapturesStdoutStderrAndExitStatus() async {
        let ok = await BarCli.runProcess(
            shURL,
            ["-c", "printf 'hello out'; printf 'hello err' >&2; exit 0"],
            timeoutSeconds: 5
        )
        XCTAssertEqual(ok.status, 0)
        XCTAssertEqual(ok.stdout, "hello out")
        XCTAssertEqual(ok.stderr, "hello err")

        let fail = await BarCli.runProcess(
            shURL,
            ["-c", "printf 'boom\\n' >&2; exit 42"],
            timeoutSeconds: 5
        )
        XCTAssertEqual(fail.status, 42)
        XCTAssertEqual(fail.diagnostic, "boom")
    }

    func testRunProcessSpawnFailureReturnsErrorWithoutHanging() async {
        let result = await BarCli.runProcess(
            URL(fileURLWithPath: "/nonexistent/hpc-compose-bar-missing-binary"),
            [],
            timeoutSeconds: 5
        )
        XCTAssertEqual(result.status, -1)
        XCTAssertFalse(result.stderr.isEmpty)
    }

    func testRunProcessDrainsLargePipesWithoutDeadlockAndCapsRetainedOutput() async {
        // Emit >128 KiB on BOTH stdout and stderr (above the 64 KiB pipe buffer)
        // while capping retained bytes at 4 KiB to prove pipes still drain to EOF.
        let script = """
        python3 -c '
        import sys
        chunk = "A" * 1024
        err_chunk = "E" * 1024
        for _ in range(160):
            sys.stdout.write(chunk)
            sys.stderr.write(err_chunk)
        sys.stdout.flush()
        sys.stderr.flush()
        '
        """
        let result = await BarCli.runProcess(
            shURL,
            ["-c", script],
            timeoutSeconds: 10,
            maxOutputBytes: 4096
        )
        XCTAssertEqual(result.status, 0)
        XCTAssertEqual(result.stdout.utf8.count, 4096)
        XCTAssertEqual(result.stderr.utf8.count, 4096)
    }

    func testRunProcessTimeoutSendsSigtermAndReturnsStatus124() async {
        let start = Date()
        let result = await BarCli.runProcess(
            shURL,
            ["-c", "printf 'partial'; sleep 30"],
            timeoutSeconds: 0.25,
            killGraceSeconds: 0.25,
            postKillPipeGraceSeconds: 0.2
        )
        let elapsed = Date().timeIntervalSince(start)
        XCTAssertEqual(result.status, 124)
        XCTAssertEqual(result.stdout, "partial")
        XCTAssertTrue(result.stderr.contains("timed out"), "stderr: \(result.stderr)")
        XCTAssertLessThan(elapsed, 4.0)
    }

    func testRunProcessEscalatesToSigkillWhenChildIgnoresSigterm() async {
        let start = Date()
        let result = await BarCli.runProcess(
            shURL,
            ["-c", "trap '' TERM; printf 'stubborn' >&2; while true; do sleep 1; done"],
            timeoutSeconds: 0.2,
            killGraceSeconds: 0.2,
            postKillPipeGraceSeconds: 0.2
        )
        let elapsed = Date().timeIntervalSince(start)
        XCTAssertEqual(result.status, 124)
        XCTAssertTrue(result.stderr.contains("stubborn"), "stderr: \(result.stderr)")
        XCTAssertTrue(result.stderr.contains("timed out"), "stderr: \(result.stderr)")
        XCTAssertLessThan(elapsed, 4.0)
    }

    func testRunProcessDoesNotHangWhenGrandchildHoldsPipeOpen() async {
        // Parent exits cleanly after spawning a short-lived background sleep
        // that inherits stdout/stderr file descriptors.
        let start = Date()
        let result = await BarCli.runProcess(
            shURL,
            ["-c", "(sleep 2) & printf 'from-parent'; exit 0"],
            timeoutSeconds: 0.3,
            killGraceSeconds: 0.2,
            postKillPipeGraceSeconds: 0.15
        )
        let elapsed = Date().timeIntervalSince(start)
        XCTAssertEqual(result.status, 124)
        XCTAssertTrue(result.stdout.contains("from-parent"))
        XCTAssertTrue(result.stderr.contains("timed out"))
        XCTAssertLessThan(elapsed, 1.5)
    }

    func testRunProcessTaskCancellationTerminatesChildAndResumesOnce() async {
        let start = Date()
        let exe = shURL
        let task = Task<CliResult, Never> {
            await BarCli.runProcess(
                exe,
                ["-c", "sleep 30"],
                timeoutSeconds: 15,
                killGraceSeconds: 0.2,
                postKillPipeGraceSeconds: 0.2
            )
        }
        try? await Task.sleep(for: .milliseconds(120))
        task.cancel()
        let result = await task.value
        let elapsed = Date().timeIntervalSince(start)
        XCTAssertEqual(result.status, -1)
        XCTAssertTrue(result.stderr.contains("cancelled"), "stderr: \(result.stderr)")
        XCTAssertLessThan(elapsed, 4.0)
    }

    func testRunProcessPreCancelledTaskReturnsCancelledImmediately() async {
        let exe = shURL
        let task = Task<CliResult, Never> {
            try? await Task.sleep(for: .milliseconds(50))
            return await BarCli.runProcess(exe, ["-c", "echo should-not-run"], timeoutSeconds: 5)
        }
        task.cancel()
        let result = await task.value
        XCTAssertEqual(result.status, -1)
        XCTAssertEqual(result.stdout, "")
        XCTAssertEqual(result.stderr, "cancelled")
    }
}

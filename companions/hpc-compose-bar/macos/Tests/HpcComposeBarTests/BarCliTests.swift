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

    func testTypedBarCliCommandsAndHandOffActionsBuildSafeArgv() throws {
        let jobJSON = """
        {"job_id": "4242", "display_name": "train", "project_alias": "ml", "project_root": "/work/ml",
         "profile": "haicore", "remote": "u@login.example", "scheduler_state": "RUNNING",
         "terminal": false, "attention": "healthy", "freshness": "live", "headline": "ok",
         "observed_nodes": 1, "expected_nodes": 1, "supports_allocation_conclusions": true}
        """
        let job = try JSONDecoder().decode(JobCardSnapshot.self, from: Data(jobJSON.utf8))

        XCTAssertEqual(
            BarCliCommand.poll(manual: false, noDesktopNotify: true).arguments,
            ["poll", "--no-desktop-notify"]
        )
        XCTAssertEqual(
            BarCliCommand.poll(manual: true, noDesktopNotify: true).arguments,
            ["poll", "--no-desktop-notify", "--manual"]
        )
        XCTAssertEqual(
            BarCliCommand.pollDemo(stateDir: "/tmp/demo").arguments,
            ["--state-dir", "/tmp/demo", "poll", "--demo", "--json"]
        )
        XCTAssertEqual(
            BarCliCommand.config(json: true).arguments,
            ["config", "--json"]
        )
        XCTAssertEqual(
            BarCliCommand.config(printDefaults: true).arguments,
            ["config", "--print-defaults"]
        )
        XCTAssertEqual(BarCliCommand.version.arguments, ["--version"])
        XCTAssertEqual(
            BarCliCommand.ack(job: job).arguments,
            ["ack", "--job", "4242", "--profile", "haicore", "--remote", "u@login.example"]
        )
        XCTAssertEqual(
            BarCliCommand.snooze(job: job, minutes: 60).arguments,
            ["snooze", "--minutes", "60", "--job", "4242", "--profile", "haicore", "--remote", "u@login.example"]
        )
        XCTAssertEqual(
            BarCliCommand.open(
                action: .rerun,
                target: HandOffTargetArgs(job: job, composeFile: "/work/ml/train.yaml"),
                dryRun: true
            ).arguments,
            [
                "open", "--action", "rerun",
                "--compose-file", "/work/ml/train.yaml",
                "--job", "4242", "--project-root", "/work/ml",
                "--profile", "haicore", "--remote", "u@login.example",
                "--dry-run",
            ]
        )
        XCTAssertEqual(
            BarCliCommand.copy(
                action: .logs,
                target: HandOffTargetArgs(job: job, service: "trainer")
            ).arguments,
            [
                "copy", "--action", "logs",
                "--job", "4242", "--project-root", "/work/ml",
                "--profile", "haicore", "--remote", "u@login.example",
                "--service", "trainer",
            ]
        )
        XCTAssertEqual(
            BarCliCommand.open(
                action: .remoteLogin,
                target: HandOffTargetArgs(projectRoot: "/work/ml", profile: "haicore", remote: "u@login.example")
            ).arguments,
            [
                "open", "--action", "remote-login",
                "--project-root", "/work/ml", "--profile", "haicore", "--remote", "u@login.example",
            ]
        )

        // Verify HandOffAction mutation classification and absence of confirmation flags.
        XCTAssertEqual(HandOffAction.allCases.count, 11)
        for action in HandOffAction.allCases {
            let openArgs = BarCliCommand.open(action: action, target: HandOffTargetArgs(job: job)).arguments
            XCTAssertFalse(openArgs.contains("--yes") || openArgs.contains("-y"))
        }
        XCTAssertTrue(HandOffAction.rerun.isMutating)
        XCTAssertTrue(HandOffAction.cancelGraceful.isMutating)
        XCTAssertTrue(HandOffAction.cancelQueued.isMutating)
        XCTAssertFalse(HandOffAction.watch.isMutating)
        XCTAssertFalse(HandOffAction.logs.isMutating)
        XCTAssertFalse(HandOffAction.remoteLogin.isMutating)
    }
}

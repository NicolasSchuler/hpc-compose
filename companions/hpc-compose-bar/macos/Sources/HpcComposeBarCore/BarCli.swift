import Darwin
import Foundation

/// Outcome of one `hpc-compose-bar` (or helper) process run.
public struct CliResult: Equatable, Sendable {
    public let status: Int32
    public let stdout: String
    public let stderr: String

    public init(status: Int32, stdout: String, stderr: String) {
        self.status = status
        self.stdout = stdout
        self.stderr = stderr
    }

    public var succeeded: Bool { status == 0 }

    /// Last non-empty stderr line, capped, for an inline diagnostic. The CLI
    /// never prints secrets (it only ever handles argv and job metadata).
    public var diagnostic: String? {
        guard !succeeded else { return nil }
        let line = stderr
            .split(whereSeparator: \.isNewline)
            .map { $0.trimmingCharacters(in: .whitespaces) }
            .last { !$0.isEmpty }
        let text = line ?? "exited with status \(status)"
        return text.count > 160 ? String(text.prefix(159)) + "…" : text
    }

    /// `0.5.3` from the output of `--version` (`hpc-compose 0.5.3`).
    public var versionText: String? {
        guard succeeded else { return nil }
        return stdout.split(whereSeparator: \.isWhitespace).dropFirst().first.map(String.init)
    }
}

/// Typed `hpc-compose-bar open|copy --action <value>` verbs matching
/// `HandOffAction` in `companions/hpc-compose-bar/src/launcher.rs`.
public enum HandOffAction: String, CaseIterable, Codable, Sendable, Equatable {
    case watch
    case debug
    case logs
    case status
    case shell
    case remoteLogin = "remote-login"
    case restart
    case cancelGraceful = "cancel-graceful"
    case cancelQueued = "cancel-queued"
    case rerun
    case down

    /// Returns `true` for actions that mutate job state and require interactive confirmation.
    public var isMutating: Bool {
        switch self {
        case .restart, .cancelGraceful, .cancelQueued, .rerun, .down:
            return true
        case .watch, .debug, .logs, .status, .shell, .remoteLogin:
            return false
        }
    }
}

/// Validated target flags for an `open` or `copy` hand-off CLI invocation.
public struct HandOffTargetArgs: Equatable, Sendable {
    public let jobId: String?
    public let projectRoot: String?
    public let profile: String?
    public let remote: String?
    public let service: String?
    public let composeFile: String?

    public init(
        jobId: String? = nil,
        projectRoot: String? = nil,
        profile: String? = nil,
        remote: String? = nil,
        service: String? = nil,
        composeFile: String? = nil
    ) {
        self.jobId = jobId.flatMap { $0.isEmpty ? nil : $0 }
        self.projectRoot = projectRoot.flatMap { $0.isEmpty ? nil : $0 }
        self.profile = profile.flatMap { $0.isEmpty ? nil : $0 }
        self.remote = remote.flatMap { $0.isEmpty ? nil : $0 }
        self.service = service.flatMap { $0.isEmpty ? nil : $0 }
        self.composeFile = composeFile.flatMap { $0.isEmpty ? nil : $0 }
    }

    public init(
        job: JobCardSnapshot,
        service: String? = nil,
        composeFile: String? = nil
    ) {
        self.init(
            jobId: job.jobId,
            projectRoot: job.projectRoot,
            profile: job.profile,
            remote: job.remote,
            service: service,
            composeFile: composeFile
        )
    }

    public var arguments: [String] {
        var args: [String] = []
        if let composeFile { args += ["--compose-file", composeFile] }
        if let jobId { args += ["--job", jobId] }
        if let projectRoot { args += ["--project-root", projectRoot] }
        if let profile { args += ["--profile", profile] }
        if let remote { args += ["--remote", remote] }
        if let service { args += ["--service", service] }
        return args
    }
}

/// Typed `hpc-compose-bar` CLI subcommands, replacing scattered raw flag arrays.
public enum BarCliCommand: Equatable, Sendable {
    case poll(manual: Bool, noDesktopNotify: Bool = true)
    case pollDemo(stateDir: String)
    case open(
        action: HandOffAction,
        target: HandOffTargetArgs,
        dryRun: Bool = false,
        expectCommand: String? = nil
    )
    case copy(action: HandOffAction, target: HandOffTargetArgs)
    case ack(job: JobCardSnapshot)
    case snooze(job: JobCardSnapshot, minutes: Int = 60)
    case config(json: Bool = false, printDefaults: Bool = false)
    case version

    public var arguments: [String] {
        switch self {
        case .poll(let manual, let noDesktopNotify):
            var args = ["poll"]
            if noDesktopNotify { args.append("--no-desktop-notify") }
            if manual { args.append("--manual") }
            return args
        case .pollDemo(let stateDir):
            return ["--state-dir", stateDir, "poll", "--demo", "--json"]
        case .open(let action, let target, let dryRun, let expectCommand):
            var args = ["open", "--action", action.rawValue] + target.arguments
            if dryRun { args.append("--dry-run") }
            if let expectCommand { args += ["--expect-command", expectCommand] }
            return args
        case .copy(let action, let target):
            return ["copy", "--action", action.rawValue] + target.arguments
        case .ack(let job):
            var args = ["ack", "--job", job.jobId]
            if let profile = job.profile, !profile.isEmpty { args += ["--profile", profile] }
            if let remote = job.remote, !remote.isEmpty { args += ["--remote", remote] }
            return args
        case .snooze(let job, let minutes):
            var args = ["snooze", "--minutes", "\(minutes)", "--job", job.jobId]
            if let profile = job.profile, !profile.isEmpty { args += ["--profile", profile] }
            if let remote = job.remote, !remote.isEmpty { args += ["--remote", remote] }
            return args
        case .config(let json, let printDefaults):
            var args = ["config"]
            if printDefaults {
                args.append("--print-defaults")
            } else if json {
                args.append("--json")
            }
            return args
        case .version:
            return ["--version"]
        }
    }

    /// Leading subcommand name for user-facing failure diagnostics.
    public var label: String {
        arguments.first ?? "Action"
    }
}

/// Locates and runs the `hpc-compose-bar` CLI. Apps started from Finder or
/// launchd get a minimal `PATH`, so the usual install locations are appended
/// both for finding the CLI and for the `hpc-compose`/`ssh` calls it makes.
public enum BarCli {
    /// Cap retained stdout/stderr per invocation so runaway output cannot OOM,
    /// while continuing to drain the pipe to EOF to avoid deadlocking the child.
    public static let maxOutputBytes = 2 * 1024 * 1024
    public static let killGraceSeconds: TimeInterval = 2
    public static let postKillPipeGraceSeconds: TimeInterval = 0.5

    public static func environment(
        base: [String: String] = ProcessInfo.processInfo.environment,
        home: String = FileManager.default.homeDirectoryForCurrentUser.path
    ) -> [String: String] {
        var env = base
        var path = (env["PATH"] ?? "/usr/bin:/bin:/usr/sbin:/sbin")
            .split(separator: ":")
            .map(String.init)
        for extra in ["\(home)/.local/bin", "\(home)/.cargo/bin", "/opt/homebrew/bin", "/usr/local/bin"] where !path.contains(extra) {
            path.append(extra)
        }
        env["PATH"] = path.joined(separator: ":")
        return env
    }

    /// `HPC_COMPOSE_BAR_BIN` (path or name), a CLI bundled next to the app
    /// executable, then the augmented `PATH`.
    public static func executable() -> URL? {
        let fm = FileManager.default
        if let explicit = ProcessInfo.processInfo.environment["HPC_COMPOSE_BAR_BIN"], !explicit.isEmpty {
            return resolve(explicit)
        }
        if let sibling = Bundle.main.executableURL?
            .deletingLastPathComponent()
            .appendingPathComponent("hpc-compose-bar"),
            fm.isExecutableFile(atPath: sibling.path)
        {
            return sibling
        }
        return search("hpc-compose-bar", path: environment()["PATH"] ?? "") {
            fm.isExecutableFile(atPath: $0)
        }
    }

    /// A tool given as a path, or as a name to find on the augmented `PATH`.
    public static func resolve(
        _ tool: String,
        path: String? = nil,
        isExecutable: ((String) -> Bool)? = nil
    ) -> URL? {
        if tool.contains("/") {
            return URL(fileURLWithPath: tool)
        }
        let searchPath = path ?? (environment()["PATH"] ?? "")
        let check = isExecutable ?? { FileManager.default.isExecutableFile(atPath: $0) }
        return search(tool, path: searchPath, isExecutable: check)
    }

    private static func search(
        _ name: String,
        path: String,
        isExecutable: (String) -> Bool
    ) -> URL? {
        for dir in path.split(separator: ":") {
            let candidate = URL(fileURLWithPath: String(dir)).appendingPathComponent(name)
            if isExecutable(candidate.path) {
                return candidate
            }
        }
        return nil
    }

    public static func run(_ command: BarCliCommand, timeoutSeconds: TimeInterval = BarTimings.pollTimeoutSeconds) async -> CliResult {
        await run(command.arguments, timeoutSeconds: timeoutSeconds)
    }

    public static func run(_ args: [String], timeoutSeconds: TimeInterval = BarTimings.pollTimeoutSeconds) async -> CliResult {
        guard let exe = executable() else {
            return CliResult(
                status: 127,
                stdout: "",
                stderr: "hpc-compose-bar CLI not found: install it on PATH or set HPC_COMPOSE_BAR_BIN"
            )
        }
        return await runProcess(exe, args, environment: environment(), timeoutSeconds: timeoutSeconds)
    }

    public static func runProcess(
        _ exe: URL,
        _ args: [String],
        environment: [String: String]? = nil,
        timeoutSeconds: TimeInterval = BarTimings.pollTimeoutSeconds,
        maxOutputBytes: Int = BarCli.maxOutputBytes,
        killGraceSeconds: TimeInterval = BarCli.killGraceSeconds,
        postKillPipeGraceSeconds: TimeInterval = BarCli.postKillPipeGraceSeconds
    ) async -> CliResult {
        let controller = ProcessController(
            maxOutputBytes: maxOutputBytes,
            killGraceSeconds: killGraceSeconds,
            postKillPipeGraceSeconds: postKillPipeGraceSeconds
        )
        return await withTaskCancellationHandler {
            await withCheckedContinuation { (cont: CheckedContinuation<CliResult, Never>) in
                controller.start(
                    exe: exe,
                    args: args,
                    environment: environment,
                    timeoutSeconds: timeoutSeconds,
                    continuation: cont
                )
            }
        } onCancel: {
            controller.cancel(reason: .cancelled)
        }
    }
}

/// Thread-safe byte buffer capped at `limit` bytes.
public final class BoundedPipeBuffer: @unchecked Sendable {
    private let lock = NSLock()
    private var data = Data()
    private let limit: Int

    public init(limit: Int) {
        self.limit = max(0, limit)
    }

    public func append(_ chunk: Data) {
        guard !chunk.isEmpty else { return }
        lock.lock()
        defer { lock.unlock() }
        let remaining = limit - data.count
        guard remaining > 0 else { return }
        if chunk.count <= remaining {
            data.append(chunk)
        } else {
            data.append(chunk.prefix(remaining))
        }
    }

    public func snapshot() -> Data {
        lock.lock()
        defer { lock.unlock() }
        return data
    }
}

/// Transfers ownership of one pipe read handle into a single background drain task.
private struct PipeReader: @unchecked Sendable {
    let handle: FileHandle

    func drain(into buffer: BoundedPipeBuffer) {
        defer { try? handle.close() }
        let fd = handle.fileDescriptor
        var chunk = [UInt8](repeating: 0, count: 65_536)
        while true {
            let count = chunk.withUnsafeMutableBytes { raw -> Int in
                guard let base = raw.baseAddress else { return -1 }
                return Darwin.read(fd, base, raw.count)
            }
            if count > 0 {
                buffer.append(Data(chunk[0..<count]))
            } else if count == 0 {
                break
            } else if errno == EINTR {
                continue
            } else {
                break
            }
        }
    }
}

/// Runs one `Process` with concurrent stdout/stderr draining, a timeout,
/// task-cancellation termination (`SIGTERM` -> `SIGKILL`), and a strictly-once
/// continuation resume.
private final class ProcessController: @unchecked Sendable {
    enum AbortReason {
        case timedOut(TimeInterval)
        case cancelled
    }

    private let lock = NSLock()
    private let outBuffer: BoundedPipeBuffer
    private let errBuffer: BoundedPipeBuffer
    private let killGraceSeconds: TimeInterval
    private let postKillPipeGraceSeconds: TimeInterval
    private var proc: Process?
    private var continuation: CheckedContinuation<CliResult, Never>?
    private var timeoutItem: DispatchWorkItem?
    private var killEscalationItem: DispatchWorkItem?
    private var forceFinishItem: DispatchWorkItem?
    private var abortReason: AbortReason?
    private var exitStatus: Int32 = -1
    private var started = false
    private var terminated = false
    private var terminating = false
    private var resumed = false
    private var cancelledBeforeStart = false

    init(
        maxOutputBytes: Int,
        killGraceSeconds: TimeInterval,
        postKillPipeGraceSeconds: TimeInterval
    ) {
        self.outBuffer = BoundedPipeBuffer(limit: maxOutputBytes)
        self.errBuffer = BoundedPipeBuffer(limit: maxOutputBytes)
        self.killGraceSeconds = killGraceSeconds
        self.postKillPipeGraceSeconds = postKillPipeGraceSeconds
    }

    func start(
        exe: URL,
        args: [String],
        environment: [String: String]?,
        timeoutSeconds: TimeInterval,
        continuation: CheckedContinuation<CliResult, Never>
    ) {
        lock.lock()
        if cancelledBeforeStart {
            resumed = true
            lock.unlock()
            continuation.resume(returning: CliResult(status: -1, stdout: "", stderr: "cancelled"))
            return
        }
        self.continuation = continuation
        lock.unlock()

        let proc = Process()
        proc.executableURL = exe
        proc.arguments = args
        if let environment { proc.environment = environment }
        let outPipe = Pipe()
        let errPipe = Pipe()
        proc.standardOutput = outPipe
        proc.standardError = errPipe
        proc.standardInput = FileHandle.nullDevice

        let outReader = PipeReader(handle: outPipe.fileHandleForReading)
        let errReader = PipeReader(handle: errPipe.fileHandleForReading)

        let group = DispatchGroup()
        // Coordinate process termination + stdout EOF + stderr EOF.
        group.enter()
        group.enter()
        group.enter()

        proc.terminationHandler = { [self] finished in
            let status = finished.terminationStatus
            self.recordTermination(status: status)
            group.leave()
        }

        do {
            try proc.run()
        } catch {
            proc.terminationHandler = nil
            // Balance all three `group.enter()` calls so `DispatchGroup` is never
            // deallocated with a non-zero count.
            group.leave()
            group.leave()
            group.leave()
            try? outReader.handle.close()
            try? errReader.handle.close()
            finishImmediately(CliResult(status: -1, stdout: "", stderr: error.localizedDescription))
            return
        }

        // Drain stdout and stderr concurrently immediately after `proc.run()`
        // so outputs exceeding the 64 KiB pipe buffer never deadlock.
        let ioQueue = DispatchQueue.global(qos: .utility)
        let outBuf = outBuffer
        let errBuf = errBuffer
        ioQueue.async {
            outReader.drain(into: outBuf)
            group.leave()
        }
        ioQueue.async {
            errReader.drain(into: errBuf)
            group.leave()
        }

        group.notify(queue: ioQueue) { [self] in
            self.finishFromBuffers()
        }

        var shouldTerminateNow = false
        lock.lock()
        started = true
        if !resumed {
            self.proc = proc
            if abortReason != nil {
                shouldTerminateNow = !terminated && !terminating
            } else if timeoutSeconds > 0 {
                let item = DispatchWorkItem { [weak self] in
                    self?.cancel(reason: .timedOut(timeoutSeconds))
                }
                timeoutItem = item
                ioQueue.asyncAfter(deadline: .now() + timeoutSeconds, execute: item)
            }
        }
        lock.unlock()

        if shouldTerminateNow {
            terminateAndEscalate()
        }
    }

    func cancel(reason: AbortReason) {
        var shouldTerminate = false
        var shouldFinishNow = false
        lock.lock()
        if !resumed {
            if abortReason == nil {
                abortReason = reason
            }
            if !started {
                cancelledBeforeStart = true
            } else if terminated {
                // Process already exited, e.g. a grandchild kept a pipe open until timeout.
                shouldFinishNow = true
            } else if !terminating {
                shouldTerminate = true
            }
        }
        lock.unlock()

        if shouldFinishNow {
            finishFromBuffers()
        } else if shouldTerminate {
            terminateAndEscalate()
        }
    }

    private func recordTermination(status: Int32) {
        lock.lock()
        exitStatus = status
        terminated = true
        killEscalationItem?.cancel()
        killEscalationItem = nil
        if abortReason != nil && !resumed && forceFinishItem == nil {
            let forceItem = DispatchWorkItem { [weak self] in
                self?.finishFromBuffers()
            }
            forceFinishItem = forceItem
            DispatchQueue.global(qos: .utility).asyncAfter(
                deadline: .now() + postKillPipeGraceSeconds,
                execute: forceItem
            )
        }
        lock.unlock()
    }

    private func terminateAndEscalate() {
        var target: Process?
        lock.lock()
        if !resumed && !terminated && !terminating {
            terminating = true
            timeoutItem?.cancel()
            timeoutItem = nil
            target = proc
            let killItem = DispatchWorkItem { [weak self] in
                self?.escalateToSigkill()
            }
            killEscalationItem = killItem
            DispatchQueue.global(qos: .utility).asyncAfter(
                deadline: .now() + killGraceSeconds,
                execute: killItem
            )
        }
        lock.unlock()

        if let target, target.isRunning {
            target.terminate()
        }
    }

    private func escalateToSigkill() {
        var pid: pid_t = 0
        lock.lock()
        if !resumed {
            if !terminated, let proc, proc.isRunning {
                pid = proc.processIdentifier
            }
            if forceFinishItem == nil {
                let forceItem = DispatchWorkItem { [weak self] in
                    self?.finishFromBuffers()
                }
                forceFinishItem = forceItem
                DispatchQueue.global(qos: .utility).asyncAfter(
                    deadline: .now() + postKillPipeGraceSeconds,
                    execute: forceItem
                )
            }
        }
        lock.unlock()

        if pid > 0 {
            _ = Darwin.kill(pid, SIGKILL)
        }
    }

    private func finishImmediately(_ result: CliResult) {
        lock.lock()
        guard !resumed else {
            lock.unlock()
            return
        }
        resumed = true
        cancelTimersLocked()
        proc?.terminationHandler = nil
        proc = nil
        let cont = continuation
        continuation = nil
        lock.unlock()
        cont?.resume(returning: result)
    }

    private func finishFromBuffers() {
        lock.lock()
        guard !resumed else {
            lock.unlock()
            return
        }
        resumed = true
        cancelTimersLocked()
        let status = exitStatus
        let reason = abortReason
        proc?.terminationHandler = nil
        proc = nil
        let cont = continuation
        continuation = nil
        lock.unlock()

        let stdout = String(decoding: outBuffer.snapshot(), as: UTF8.self)
        let capturedStderr = String(decoding: errBuffer.snapshot(), as: UTF8.self)
        let result: CliResult
        switch reason {
        case .timedOut(let seconds):
            let note = "timed out after \(Int(seconds.rounded()))s"
            let stderr = capturedStderr.isEmpty ? note : "\(capturedStderr)\n\(note)"
            result = CliResult(status: 124, stdout: stdout, stderr: stderr)
        case .cancelled:
            let stderr = capturedStderr.isEmpty ? "cancelled" : "\(capturedStderr)\ncancelled"
            result = CliResult(status: -1, stdout: stdout, stderr: stderr)
        case nil:
            result = CliResult(status: status, stdout: stdout, stderr: capturedStderr)
        }
        cont?.resume(returning: result)
    }

    private func cancelTimersLocked() {
        timeoutItem?.cancel()
        timeoutItem = nil
        killEscalationItem?.cancel()
        killEscalationItem = nil
        forceFinishItem?.cancel()
        forceFinishItem = nil
    }
}

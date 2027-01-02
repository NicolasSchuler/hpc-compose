import Foundation

// MARK: One card per job

/// The job cards of one snapshot folded into one card per job (one per
/// `JobCardSnapshot.id`: settings profile, remote host, and job id, the key
/// the poller deduplicates by).
///
/// The poller already lists each job once; this guards against a snapshot
/// that does not (an older poller carrying a project's earlier cards
/// forward, or two tracked projects listing one job). The card kept for a
/// job is the one with the strongest evidence: a finished job over a running
/// one (a job that ended never runs again), then the freshest observation,
/// then the latest observation time, then the more urgent attention, then
/// snapshot order. A job that cards of two different projects list is
/// marked `targetAmbiguous`: which project submitted it is not known.
public struct ReconciledJobs: Sendable, Equatable {
    /// One card per job, in the order each job first appears.
    public let jobs: [JobCardSnapshot]
    /// Cards left out because another card described the same job.
    public let droppedDuplicates: Int
}

public func reconcileJobCards(_ cards: [JobCardSnapshot]) -> ReconciledJobs {
    var order: [String] = []
    var best: [String: (card: JobCardSnapshot, offset: Int)] = [:]
    var projects: [String: Set<String>] = [:]
    for (offset, card) in cards.enumerated() {
        let id = card.id
        if let kept = best[id] {
            if evidenceRank(card, offset: offset) > evidenceRank(kept.card, offset: kept.offset) {
                best[id] = (card, offset)
            }
        } else {
            order.append(id)
            best[id] = (card, offset)
        }
        projects[id, default: []].insert("\(card.projectRoot)|\(card.projectComposeFile ?? "")")
    }
    let jobs = order.compactMap { id -> JobCardSnapshot? in
        guard var card = best[id]?.card else { return nil }
        if (projects[id]?.count ?? 0) > 1 { card.targetAmbiguous = true }
        return card
    }
    return ReconciledJobs(jobs: jobs, droppedDuplicates: cards.count - order.count)
}

/// Larger is stronger evidence; see `ReconciledJobs`.
private func evidenceRank(_ card: JobCardSnapshot, offset: Int) -> (Int, Int, UInt64, Int, Int) {
    let freshness: Int = {
        switch card.freshness {
        case .live: return 3
        case .stale: return 2
        case .offline: return 1
        case .authRequired: return 0
        }
    }()
    return (card.terminal ? 1 : 0, freshness, card.observedAtUnix ?? 0, card.attention.urgency, -offset)
}

public extension VisualAttention {
    /// Higher is more urgent (`action_required` highest, `none` lowest).
    var urgency: Int {
        switch self {
        case .actionRequired: return 5
        case .degraded: return 4
        case .progressing: return 3
        case .healthy: return 2
        case .completed: return 1
        case .none: return 0
        }
    }
}

/// Mirrors `reduce_fleet` in `snapshot.rs` over already reconciled cards: a
/// finished job that was marked seen counts as nothing.
public func fleetCounts(of jobs: [JobCardSnapshot], authRequiredClusters: Int) -> (VisualAttention, FleetCounts) {
    var worst = VisualAttention.none
    var actionRequired = 0, degraded = 0, progressing = 0, healthy = 0, completed = 0
    for job in jobs {
        let attention = job.terminal && job.seen == true ? .none : job.attention
        if attention.urgency > worst.urgency { worst = attention }
        switch attention {
        case .actionRequired: actionRequired += 1
        case .degraded: degraded += 1
        case .progressing: progressing += 1
        case .healthy: healthy += 1
        case .completed: completed += 1
        case .none: break
        }
    }
    return (worst, FleetCounts(
        actionRequired: actionRequired,
        degraded: degraded,
        progressing: progressing,
        healthy: healthy,
        completedUnseen: completed,
        authRequiredClusters: authRequiredClusters
    ))
}

// MARK: Lifecycle, location, and outcome

/// Where a job is in its life, as far as the actions offered for it go.
public enum JobLifecycle: Equatable, Sendable {
    /// Waiting for an allocation; nothing of the job runs yet, so neither
    /// does its supervisor.
    case queued
    case running
    case finished
}

/// Scheduler states of a job that holds no running allocation yet
/// (`is_queued_scheduler_state` in `snapshot.rs`, aligned with core CLI
/// `JobState::is_queued()`).
let queuedSchedulerStates: Set<String> = [
    "PENDING",
    "CONFIGURING",
    "REQUEUED",
    "REQUEUE_HOLD",
    "REQUEUE_FED",
    "RESV_DEL_HOLD",
    "SPECIAL_EXIT",
]

/// Scheduler states of a finished job that ended well (`ended_in_failure`
/// in `snapshot.rs` treats every other end as a failure).
let successfulEndStates: Set<String> = ["COMPLETED", "CANCELLED"]

public extension JobCardSnapshot {
    /// `PENDING` of `PENDING (Resources)`: the scheduler state without
    /// detail (its first word, like `scheduler_state_word` in `snapshot.rs`).
    var schedulerStateName: String {
        let word = schedulerState.split(whereSeparator: \.isWhitespace).first ?? ""
        return String(word.prefix { $0.isLetter || $0 == "_" })
    }

    var lifecycle: JobLifecycle {
        if terminal { return .finished }
        return queuedSchedulerStates.contains(schedulerStateName) ? .queued : .running
    }

    /// The job runs on this machine (`hpc-compose up --local`), which has no
    /// Slurm allocation to open a shell step in. Such jobs are tracked as
    /// `local-<time>-<pid>`.
    var isLocalBackend: Bool { jobId.hasPrefix("local-") && (remote ?? "").isEmpty }

    /// Where the job runs: its settings profile, else its remote host; `nil`
    /// for a job on this machine.
    var clusterName: String? {
        if let profile, !profile.isEmpty { return profile }
        if let remote, !remote.isEmpty { return remote }
        return nil
    }

    /// `haicore · researcher@login1.example.org`: the profile and the login
    /// host the job is polled through, or `this machine`.
    var locationLine: String {
        var parts: [String] = []
        if let profile, !profile.isEmpty { parts.append(profile) }
        if let remote, !remote.isEmpty { parts.append(remote) }
        if parts.isEmpty { parts.append(isLocalBackend ? "this machine (local)" : "local") }
        return parts.joined(separator: " · ")
    }

    /// Why a queued job waits (`Resources`, `Priority`), read from the
    /// headline the poller writes (`PENDING (Resources)` or
    /// `PENDING · waiting for Resources`). `nil` unless queued.
    var queueReason: String? {
        guard lifecycle == .queued else { return nil }
        var text = headline.trimmingCharacters(in: .whitespaces)
        if text.uppercased().hasPrefix(schedulerStateName) {
            text = String(text.dropFirst(schedulerStateName.count))
        }
        text = text.trimmingCharacters(in: CharacterSet(charactersIn: " ·:-"))
        if text.hasPrefix("("), text.hasSuffix(")") { text = String(text.dropFirst().dropLast()) }
        if text.lowercased().hasPrefix("waiting for ") { text = String(text.dropFirst("waiting for ".count)) }
        text = text.trimmingCharacters(in: .whitespaces)
        return text.isEmpty || text.lowercased() == "none" ? nil : text
    }

    /// `Queued · waiting for free nodes`, or `Queued` without a known
    /// reason. A reason without plain words keeps Slurm's own name.
    var queueLine: String? {
        guard lifecycle == .queued else { return nil }
        guard let reason = queueReason else { return "Queued" }
        switch reason.lowercased() {
        case "priority": return "Queued · other jobs have priority"
        case "resources": return "Queued · waiting for free nodes"
        case "dependency": return "Queued · waiting for another job to finish"
        case "begintime": return "Queued · waiting for its start time"
        case "jobhelduser": return "Queued · held by you"
        case "jobheldadmin": return "Queued · held by an administrator"
        default: return "Queued · Slurm reason: \(reason)"
        }
    }

    /// The job finished and did not end well (`ended_in_failure` in
    /// `snapshot.rs`): it has failure evidence, or it ended other than
    /// `COMPLETED` or `CANCELLED`. Stays true after the failure was
    /// acknowledged (marked seen), so its evidence is never hidden.
    var hasFailedOutcome: Bool {
        guard terminal else { return false }
        return postMortem != nil || attention == .actionRequired || !successfulEndStates.contains(schedulerStateName)
    }

    /// A finished failure that was acknowledged: it no longer counts as an
    /// alert, but it is still drawn and explained as a failure.
    var isAcknowledgedFailure: Bool { hasFailedOutcome && attention != .actionRequired }

    /// A running job that needs action because its time limit is near, not
    /// because anything failed.
    var isNearWalltime: Bool {
        guard !terminal, firstFailure == nil, attention == .actionRequired || attention == .degraded else { return false }
        if let kind = reasonKind?.lowercased() {
            return kind.contains("walltime") || kind == "approaching_limit"
        }
        return walltimePressure == .critical
    }

    /// The few words a one-line row has room for: what ended a finished job,
    /// what a queued one is, and where a running one runs or what is wrong.
    var compactStatus: String {
        switch lifecycle {
        case .queued: return attention == .actionRequired ? "blocked" : "queued"
        case .finished:
            let state = schedulerStateName
            if state == "TIMEOUT" || state == "DEADLINE" { return "time limit" }
            return (plainEndState(state) ?? state).lowercased()
        case .running:
            if isNearWalltime {
                guard let elapsed = wallElapsedSeconds, let limit = wallLimitSeconds, limit > elapsed else {
                    return "time limit near"
                }
                return "\(shortAge(limit - elapsed)) left"
            }
            if attention == .actionRequired { return "needs action" }
            if attention == .degraded {
                return observedNodes < expectedNodes ? "\(observedNodes) of \(expectedNodes) nodes" : "degraded"
            }
            let nodes = Set(serviceRows.compactMap(\.node))
            if expectedNodes > 1 { return "\(expectedNodes) nodes" }
            if nodes.count == 1, let onlyNode = nodes.first { return onlyNode }
            return "running"
        }
    }
}

/// `Out of memory` for `OUT_OF_MEMORY`: how a finished job ended, in plain
/// words; `nil` for a state this version has no words for.
func plainEndState(_ state: String) -> String? {
    switch state {
    case "OUT_OF_MEMORY": return "Out of memory"
    case "TIMEOUT", "DEADLINE": return "Time limit reached"
    case "FAILED": return "Failed"
    case "NODE_FAIL": return "Node failed"
    case "BOOT_FAIL": return "Node did not start"
    case "PREEMPTED": return "Preempted"
    case "CANCELLED": return "Cancelled"
    case "COMPLETED": return "Completed"
    default: return nil
    }
}

// MARK: One bucket per job

/// How many jobs are in each state, every job counted once: a job that needs
/// you is not also degraded, and a degraded one is not also healthy, so the
/// five counts always add up to the number of jobs.
public struct JobTally: Equatable, Sendable {
    public enum Bucket: String, CaseIterable, Sendable {
        case needsYou = "needs-you"
        case degraded
        case healthy
        /// Queued or starting: the `◐` of the tmux and SwiftBar text.
        case waiting
        case finished

        /// Caption under the count.
        public var title: String {
            switch self {
            case .needsYou: return "Need you"
            case .degraded: return "Degraded"
            case .healthy: return "Healthy"
            case .waiting: return "Waiting"
            case .finished: return "Finished"
            }
        }

        public init(_ job: JobCardSnapshot) {
            // As in `fleetCounts`: a finished job marked seen asks for nothing.
            let settled = job.terminal && job.seen == true
            switch job.attention {
            case .actionRequired where !settled: self = .needsYou
            case .degraded where !settled: self = .degraded
            default:
                switch job.lifecycle {
                case .finished: self = .finished
                case .queued: self = .waiting
                case .running: self = job.attention == .progressing ? .waiting : .healthy
                }
            }
        }
    }

    private let counts: [Bucket: Int]
    private let lastKnown: [Bucket: Int]
    /// Finished jobs that completed and were not looked at yet.
    public let unseenCompletions: Int

    /// `isLive` tells whether a job is observed live now; every job counts
    /// as live without it.
    public init(_ jobs: [JobCardSnapshot], isLive: (JobCardSnapshot) -> Bool = { _ in true }) {
        counts = Dictionary(jobs.map { (Bucket($0), 1) }, uniquingKeysWith: +)
        lastKnown = Dictionary(
            jobs.filter { !$0.terminal && !isLive($0) }.map { (Bucket($0), 1) },
            uniquingKeysWith: +
        )
        unseenCompletions = jobs.filter { $0.terminal && $0.attention == .completed && $0.seen != true }.count
    }

    public subscript(bucket: Bucket) -> Int { counts[bucket] ?? 0 }
    /// How many jobs of `bucket` are only last known; their state may have
    /// changed since.
    public func lastKnown(_ bucket: Bucket) -> Int { lastKnown[bucket] ?? 0 }

    /// The tooltip and spoken value of a count: `3 jobs, 1 last known`.
    public func detail(_ bucket: Bucket) -> String {
        let count = self[bucket]
        let old = lastKnown(bucket)
        return (["\(count) job\(count == 1 ? "" : "s")"]
            + (old > 0 ? ["\(old) last known"] : [])
            + (bucket == .finished && unseenCompletions > 0 ? ["\(unseenCompletions) new"] : []))
            .joined(separator: ", ")
    }

    public var total: Int { counts.values.reduce(0, +) }
}

// MARK: Failure explanations

public extension JobCardSnapshot {
    /// What tripped the alert, in words, from the hpc-compose rule behind it
    /// (`a service exited with an error` for `service_failed`); `nil` for a
    /// rule without words, whose identifier would explain nothing.
    var triggerText: String? {
        switch reasonKind {
        case "service_failed": return "a service exited with an error"
        case "assertion_failed": return "a check after the run failed"
        case "service_restarting": return "a service is waiting to restart"
        case "scheduler_failed": return "Slurm reported that the job failed"
        case "walltime_imminent": return "over 90% of the time limit is used"
        case "queue_blocked": return "Slurm is holding the job in the queue"
        case "phase_overrun": return "a phase ran longer than expected"
        case "phase_too_short": return "a phase ended sooner than expected"
        case "watchdog_warning": return "the watchdog raised a warning"
        default: return nil
        }
    }

    /// The one alert line of the card: `failureHeadline`, or why a running job
    /// needs action, without the exit code, which the drawer gives. `nil`
    /// for a job that asks for nothing.
    var cardAlertLine: String? {
        let line = usesFailureLayout || isAcknowledgedFailure ? failureHeadline : liveActionLine
        guard firstFailure != nil else { return line }
        return line?.replacing(#/ \(exit \d+\)/#, with: "")
    }

    /// What to change before the next run: hpc-compose's own recommendation
    /// (or a `fix` that is advice, not a command), else guidance for how the
    /// job ended. `nil` when there is nothing useful to say.
    var suggestedRemedy: String? {
        if let recommendation = postMortem?.recommendation { return recommendation }
        if let fix = postMortem?.fix, postMortem?.resolvedNextCommand == nil, !fix.hasPrefix("hpc-compose ") { return fix }
        if isNearWalltime || ["TIMEOUT", "DEADLINE"].contains(schedulerStateName) {
            return "Raise slurm.time or enable checkpointing."
        }
        guard schedulerStateName == "OUT_OF_MEMORY" else { return nil }
        let used = postMortem?.likelyCause.flatMap(memoryPeak)
        return "Raise slurm.mem above \(used ?? "the current limit") or shrink the batch."
    }
}

/// `500 GiB` from evidence such as `MaxRSS 498/500 GiB`: the job's memory
/// limit when the evidence names it, else the peak it reached.
private func memoryPeak(_ evidence: String) -> String? {
    let pattern = #/MaxRSS[ =:]*([0-9.]+)(?: ?[KMGT]i?B?(?=/))?(?:/([0-9.]+))? ?([KMGT])(i?)B?/#.ignoresCase()
    guard let match = evidence.firstMatch(of: pattern) else { return nil }
    return "\(match.2 ?? match.1) \(match.3.uppercased())\(match.4)B"
}

public extension PostMortemSnapshot {
    /// `outcome` without the name of the accounting tool it was read from.
    var plainOutcome: String {
        let source = " · sacct"
        return outcome.hasSuffix(source) ? String(outcome.dropLast(source.count)) : outcome
    }

    /// `OK (1 warning)` for the verdict `consistent · 0 errors · 1 warning`:
    /// whether the job's records agree with each other. Clauses after the
    /// counts say what the warning is (`OK (1 warning: clock skew)`). A
    /// verdict of another shape is shown as it is.
    var recordsCheck: String? {
        guard let verdict = verifyVerdict else { return nil }
        let clauses = verdict.components(separatedBy: " · ")
        func count(_ word: String) -> Int? {
            clauses.lazy.compactMap { clause -> Int? in
                let parts = clause.split(separator: " ")
                return parts.count == 2 && parts[1].hasPrefix(word) ? Int(parts[0]) : nil
            }.first
        }
        guard clauses.first == "consistent", count("error") ?? 0 == 0 else { return verdict }
        guard let warnings = count("warning"), warnings > 0 else { return "OK" }
        let detail = clauses.dropFirst().filter { clause in
            !clause.hasSuffix("error") && !clause.hasSuffix("errors")
                && !clause.hasSuffix("warning") && !clause.hasSuffix("warnings")
        }
        return "OK (\(warnings) warning\(warnings == 1 ? "" : "s")"
            + (detail.isEmpty ? "" : ": \(detail.joined(separator: ", "))") + ")"
    }
}

public extension PatternFindingBrief {
    /// What to try about the pattern; `nil` for one that is only described.
    var suggestedRemedy: String? {
        switch id {
        case "periodic_dips", "io_starvation":
            return "Increase DataLoader workers or stage data on faster storage."
        case "gpu_never_used", "gpu_unused_devices":
            return "Request fewer GPUs, or check that the program uses every GPU it was given."
        case "gpu_imbalance":
            return "Check that work is split evenly across the GPUs."
        case "vram_growth":
            return "Look for tensors kept between steps before memory runs out."
        default: return nil
        }
    }
}

// MARK: Shell words & Next commands

/// `arg` as one shell word, like `quote_shell_arg` in `launcher.rs`.
public func quoteShellArg(_ arg: String) -> String {
    let plain = !arg.isEmpty && arg.unicodeScalars.allSatisfy { scalar in
        scalar.isASCII && (CharacterSet.alphanumerics.contains(scalar) || "/._-=:@".unicodeScalars.contains(scalar))
    }
    return plain ? arg : "'" + arg.replacingOccurrences(of: "'", with: "'\\''") + "'"
}

/// Splits a shell command line into words: single and double quotes and
/// backslash escapes are resolved; `&&` is a word of its own.
public func shellWords(_ line: String) -> [String] {
    var words: [String] = []
    var current = ""
    var inWord = false
    var quote: Character?
    var escaped = false
    for ch in line {
        if escaped {
            current.append(ch)
            escaped = false
            inWord = true
            continue
        }
        if let open = quote {
            if ch == open {
                quote = nil
            } else if ch == "\\" && open == "\"" {
                escaped = true
            } else {
                current.append(ch)
            }
            continue
        }
        switch ch {
        case "'", "\"":
            quote = ch
            inWord = true
        case "\\":
            escaped = true
        case " ", "\t", "\n":
            if inWord { words.append(current) }
            current = ""
            inWord = false
        default:
            current.append(ch)
            inWord = true
        }
    }
    if inWord { words.append(current) }
    return words
}

/// What a rerun preview (`hpc-compose-bar open --action rerun --dry-run`)
/// will run: the folder it runs in, the Compose files in order (the primary
/// file first, then the overrides), and the cluster.
public struct RerunCommandSummary: Equatable, Sendable {
    public let projectDir: String?
    public let files: [String]
    public let profile: String?
    public let remote: String?
    public let local: Bool

    public init(command: String) {
        let words = shellWords(command)
        var dir: String?
        var body = words[...]
        if words.count >= 3, words[0] == "cd", words[2] == "&&" {
            dir = words[1]
            body = words[3...]
        }
        var files: [String] = []
        var profile: String?
        var remote: String?
        var local = false
        var iterator = body.makeIterator()
        while let word = iterator.next() {
            switch word {
            case "-f", "--file": if let file = iterator.next() { files.append(file) }
            case "--profile": profile = iterator.next()
            case "--local": local = true
            case "--remote": remote = ""
            default:
                if word.hasPrefix("--remote=") { remote = String(word.dropFirst("--remote=".count)) }
                if word.hasPrefix("--profile=") { profile = String(word.dropFirst("--profile=".count)) }
            }
        }
        projectDir = dir
        self.files = files
        self.profile = profile
        self.remote = remote
        self.local = local
    }

    /// `files` relative to `projectDir` where they lie inside it.
    public var displayFiles: [String] {
        guard let projectDir, !projectDir.isEmpty else { return files }
        let prefix = projectDir.hasSuffix("/") ? projectDir : projectDir + "/"
        return files.map { $0.hasPrefix(prefix) ? String($0.dropFirst(prefix.count)) : $0 }
    }
}

/// Read-only tracked-job subcommands of `hpc-compose` allowed in a `Next`
/// command (mirrors `safe_next_subcommand_spec` in `fetch_guard.rs`).
let allowedNextSubcommands: Set<String> = [
    "status", "logs", "stats", "debug", "events", "diff", "watch",
]

/// The `Next` command of a failure as it must run for `job`: in the job's
/// project folder and against its verified profile and login host. Fails
/// closed (`nil`) for non-`hpc-compose` commands, disallowed subcommands
/// (including `pull` and `ps`), any remote-supplied `--profile` or `--remote`
/// flag, or a `projectRoot` containing control characters (mirrors
/// `safe_next_subcommand_spec` in `fetch_guard.rs` and `resolved_fix_command`
/// in `launcher.rs`).
public func qualifiedNextCommand(_ command: String, for job: JobCardSnapshot) -> String? {
    let words = shellWords(command)
    guard words.count >= 2, words[0] == "hpc-compose", allowedNextSubcommands.contains(words[1]) else {
        return nil
    }
    for word in words.dropFirst(2) {
        if word == "--profile" || word == "--remote"
            || word.hasPrefix("--profile=") || word.hasPrefix("--remote=")
        {
            return nil
        }
    }
    var out = words
    if let profile = job.profile, !profile.isEmpty {
        out += ["--profile", profile]
    }
    if let remote = job.remote, !remote.isEmpty {
        out.append("--remote=\(remote)")
    }
    let line = out.map(quoteShellArg).joined(separator: " ")
    guard !job.projectRoot.isEmpty else { return line }
    if job.projectRoot.unicodeScalars.contains(where: { CharacterSet.controlCharacters.contains($0) }) {
        return nil
    }
    return "cd \(quoteShellArg(job.projectRoot)) && \(line)"
}

public extension PostMortemSnapshot {
    /// Returns the validated, target-qualified next command for `job`: uses
    /// Rust-computed `next_command` (or backwards-compatible `fix_command`)
    /// directly when present, falling back to `qualifiedNextCommand` only for
    /// older snapshots.
    func resolvedNextCommand(for job: JobCardSnapshot) -> String? {
        if let precomputed = resolvedNextCommand { return precomputed }
        return fix.flatMap { qualifiedNextCommand($0, for: job) }
    }
}

/// The launcher action (`hpc-compose-bar copy --action`) that produces the
/// same command as a `Next` command for `job`, when there is one: the copy
/// then takes the same route as the card's own Copy button.
public func launcherAction(forNextCommand command: String, job: JobCardSnapshot) -> String? {
    let words = shellWords(command)
    guard words.count >= 2, words[0] == "hpc-compose", ["debug", "status", "watch"].contains(words[1]) else { return nil }
    // Only `<verb> --job-id <this job>` with nothing else maps exactly.
    let rest = Array(words.dropFirst(2))
    guard rest == ["--job-id", job.jobId] else { return nil }
    return words[1]
}

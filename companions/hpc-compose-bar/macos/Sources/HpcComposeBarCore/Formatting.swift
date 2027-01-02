import Foundation

/// `14:02`: 24-hour wall-clock time of `unix` in `timeZone` (the user's by default).
public func formatObservedAtTime(_ unix: UInt64, timeZone: TimeZone = .current) -> String {
    var calendar = Calendar(identifier: .gregorian)
    calendar.timeZone = timeZone
    let time = calendar.dateComponents([.hour, .minute], from: Date(timeIntervalSince1970: TimeInterval(unix)))
    return String(format: "%02d:%02d", time.hour ?? 0, time.minute ?? 0)
}

/// `as of 14:02`: when a job that is no longer observed live was last seen,
/// as a 24-hour wall-clock time in `timeZone` (the user's by default).
public func formatObservedAt(_ unix: UInt64, timeZone: TimeZone = .current) -> String {
    "as of \(formatObservedAtTime(unix, timeZone: timeZone))"
}

/// Middle-ellipsizes job names keeping the seed/tail (never call on job IDs).
public func middleEllipsis(_ raw: String, maxChars: Int) -> String {
    let chars = Array(raw)
    guard chars.count > maxChars, maxChars >= 5 else { return raw }
    let budget = maxChars - 1
    let tailLen = max(2, budget / 2)
    let headLen = max(1, budget - tailLen)
    return String(chars.prefix(headLen)) + "…" + String(chars.suffix(tailLen))
}

/// Formats remaining countdown as `2h 14m` (switching to `1:42` under 2 min).
public func formatSessionCountdown(remainingSeconds: UInt64) -> String {
    if remainingSeconds < 120 {
        let m = remainingSeconds / 60
        let s = remainingSeconds % 60
        return String(format: "%d:%02d", m, s)
    }
    let hours = remainingSeconds / 3600
    let mins = (remainingSeconds % 3600) / 60
    if hours > 0 {
        return "\(hours)h \(mins)m"
    }
    return "\(mins)m"
}

/// Mirrors `format_exit_status` in `snapshot.rs`: exit codes above 128 follow
/// the Linux `128 + signal` convention (`exit 137 (SIGKILL)`).
public func formatExitStatus(_ code: Int) -> String {
    "exit \(exitCodeWithSignal(code))"
}

/// Mirrors `exit_code_with_signal` in `snapshot.rs`: an exit code with its
/// decoded signal, if any (`137 (SIGKILL)`, `1`).
public func exitCodeWithSignal(_ code: Int) -> String {
    let signal: String?
    switch code {
    case 129: signal = "SIGHUP"
    case 130: signal = "SIGINT"
    case 131: signal = "SIGQUIT"
    case 134: signal = "SIGABRT"
    case 135: signal = "SIGBUS"
    case 136: signal = "SIGFPE"
    case 137: signal = "SIGKILL"
    case 139: signal = "SIGSEGV"
    case 141: signal = "SIGPIPE"
    case 143: signal = "SIGTERM"
    default: signal = nil
    }
    return signal.map { "\(code) (\($0))" } ?? "\(code)"
}

public extension UInt64 {
    func saturatingAdd(_ other: UInt64) -> UInt64 {
        let (result, overflow) = addingReportingOverflow(other)
        return overflow ? .max : result
    }

    func saturatingMul(_ other: UInt64) -> UInt64 {
        let (result, overflow) = multipliedReportingOverflow(by: other)
        return overflow ? .max : result
    }

    func saturatingSub(_ other: UInt64) -> UInt64 {
        self > other ? self - other : 0
    }
}

/// Non-trapping Unix timestamp in whole seconds (clamped to `0...UInt64.max`).
public func unixTimestamp(_ date: Date = Date()) -> UInt64 {
    let seconds = date.timeIntervalSince1970
    guard seconds.isFinite, seconds > 0 else { return 0 }
    if seconds >= Double(UInt64.max) { return UInt64.max }
    return UInt64(seconds)
}

/// Formats telemetry uptime as a whole percentage without rounding a sub-100%
/// reading up to `100%` (so `99.6%` displays as `99%`).
public func formatTelemetryUptimePct(_ pct: Double) -> String {
    guard pct.isFinite else { return "0%" }
    let clamped = min(max(pct, 0), 100)
    let whole = clamped < 100 ? Int(floor(clamped)) : 100
    return "\(whole)%"
}

/// Human-readable durations matching `time_util::format_duration_human`:
/// two most significant units, padding the minor unit to two digits only when
/// both units are printed (`45s`, `6m 05s`, `4h`, `1h 32m`, `2d 03h`).
public func formatDuration(_ seconds: UInt64) -> String {
    if seconds < 60 { return "\(seconds)s" }
    let secondsPerHour: UInt64 = 3600
    let secondsPerDay: UInt64 = 86_400
    let major: UInt64
    let minor: UInt64
    let majorUnit: String
    let minorUnit: String
    if seconds < secondsPerHour {
        (major, minor, majorUnit, minorUnit) = (seconds / 60, seconds % 60, "m", "s")
    } else if seconds < secondsPerDay {
        (major, minor, majorUnit, minorUnit) = (
            seconds / secondsPerHour, (seconds % secondsPerHour) / 60, "h", "m"
        )
    } else {
        (major, minor, majorUnit, minorUnit) = (
            seconds / secondsPerDay, (seconds % secondsPerDay) / secondsPerHour, "d", "h"
        )
    }
    if minor == 0 { return "\(major)\(majorUnit)" }
    return "\(major)\(majorUnit) " + String(format: "%02d", Int(minor)) + minorUnit
}

/// The span pattern findings were computed over, rounded to whole minutes
/// and never less than one: `15 min`, `1 min`, `1h`, `1h 30m` (mirrors
/// `format_insight_window` in `snapshot.rs`).
public func formatInsightWindow(_ seconds: UInt64) -> String {
    let minutes = max(1, seconds.saturatingAdd(30) / 60)
    if minutes < 60 { return "\(minutes) min" }
    let hours = minutes / 60
    let rem = minutes % 60
    if rem == 0 { return "\(hours)h" }
    return "\(hours)h " + String(format: "%02d", Int(rem)) + "m"
}

/// Slots a utilization history spans (`GPU_UTIL_HISTORY_MAX` in
/// `snapshot.rs`). Every sparkline is this many slots wide, so the time
/// scale is the same on every card.
public let utilizationHistorySlots = 30

/// `samples` placed in the last of `slots` history slots: the newest sample
/// sits in the last slot and the slots before a short history stay empty
/// (`nil`). Only the newest `slots` samples of a longer history are kept.
public func alignedToHistorySlots(_ samples: [UInt8?], slots: Int = utilizationHistorySlots) -> [UInt8?] {
    let newest = samples.suffix(slots)
    return Array(repeating: nil, count: slots - newest.count) + newest
}

/// One contiguous non-nil run inside an aligned sparkline sample buffer.
public struct SparklineRun: Equatable, Sendable {
    public struct Sample: Equatable, Sendable {
        public let index: Int
        public let value: UInt8

        public init(index: Int, value: UInt8) {
            self.index = index
            self.value = value
        }
    }

    public let first: Sample
    public let rest: [Sample]

    public var last: Sample { rest.last ?? first }
    public var count: Int { 1 + rest.count }

    public init(first: Sample, rest: [Sample] = []) {
        self.first = first
        self.rest = rest
    }
}

/// Splits an aligned utilization sample buffer into guaranteed non-empty
/// contiguous runs so sparkline rendering never force-unwraps run boundaries.
public func sparklineRuns(in samples: [UInt8?]) -> [SparklineRun] {
    var runs: [SparklineRun] = []
    var currentFirst: SparklineRun.Sample?
    var currentRest: [SparklineRun.Sample] = []
    for (index, sample) in samples.enumerated() {
        if let sample {
            let point = SparklineRun.Sample(index: index, value: sample)
            if currentFirst == nil {
                currentFirst = point
            } else {
                currentRest.append(point)
            }
        } else if let first = currentFirst {
            runs.append(SparklineRun(first: first, rest: currentRest))
            currentFirst = nil
            currentRest = []
        }
    }
    if let first = currentFirst {
        runs.append(SparklineRun(first: first, rest: currentRest))
    }
    return runs
}

/// The time every sparkline stands for, whatever the sampler's slot spacing:
/// a shorter history starts further right, a longer one is cut to it. The
/// pattern findings are computed over the same span.
public let sparklineWindowSeconds: UInt64 = 15 * 60

/// Power draw with three significant digits from one kilowatt up
/// (`1.14 kW`, `12.3 kW`, `123 kW`), else whole watts (`432 W`), so the
/// reading never outgrows a fixed-width column.
public func formatPower(watts: Double) -> String {
    if watts >= 100_000 { return String(format: "%.0f kW", watts / 1000) }
    if watts >= 10_000 { return String(format: "%.1f kW", watts / 1000) }
    if watts >= 1000 { return String(format: "%.2f kW", watts / 1000) }
    return String(format: "%.0f W", watts)
}

/// `text` with the spaces inside each ` · `-separated clause made
/// non-breaking, so a wrapped line breaks after a separator and never parts
/// a number from its unit (`… · 74% GPU ·` / `4.09 kW — click to inspect!`).
/// The separator stays attached to the clause before it, so no line starts
/// with `·`. A clause longer than `longestKeptClause` characters stays
/// breakable, since it may not fit on one line.
public func breakingBetweenClauses(_ text: String, longestKeptClause: Int = 30) -> String {
    text.components(separatedBy: " · ").map { clause in
        clause.count <= longestKeptClause
            ? clause.replacingOccurrences(of: " ", with: "\u{00A0}")
            : clause
    }.joined(separator: "\u{00A0}· ")
}

/// GPU memory for a cell whose caption names the unit: `68.4/80`,
/// `623.4/640`, `1234/1280`. Whole numbers drop the decimal, and so does
/// every number once the total has four digits, so the widest value has nine
/// characters.
public func formatGiBValue(used: Double, total: Double?) -> String {
    let wide = (total ?? used) >= 999.95
    func compact(_ v: Double) -> String {
        wide || v.rounded() == v ? String(format: "%.0f", v) : String(format: "%.1f", v)
    }
    guard let total else { return compact(used) }
    return "\(compact(used))/\(compact(total))"
}

/// GPU memory as `68.4/80 GiB` (whole numbers drop the decimal).
public func formatGiB(used: Double, total: Double?) -> String {
    func compact(_ v: Double) -> String {
        v.rounded() == v ? String(format: "%.0f", v) : String(format: "%.1f", v)
    }
    guard let total else { return "\(compact(used)) GiB" }
    return "\(compact(used))/\(compact(total)) GiB"
}

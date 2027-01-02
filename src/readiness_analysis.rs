//! Pure readiness-spec and log-phase analysis shared by planning, preflight,
//! and command presentation adapters.

use std::collections::BTreeSet;
use std::fs;
use std::io::{BufReader, Read};
use std::path::Path;

use anyhow::{Context, Result};

use crate::spec::{PhaseSpec, PhaseTriggerSpec, ReadinessSpec};

/// Hard per-line memory bound for streaming phase-log scans so a single
/// pathological multi-GB line without `\r`/`\n` cannot exhaust memory.
const MAX_PHASE_SIMULATOR_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Lifecycle transition kind emitted by [`PhaseSimulator`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SimulatedPhaseEvent {
    Entered,
    Exited,
}

impl SimulatedPhaseEvent {
    /// Returns the stable wire/display label matching the runtime phase log.
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Entered => "entered",
            Self::Exited => "exited",
        }
    }
}

/// Cause of a simulated phase transition emitted by [`PhaseSimulator`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SimulatedPhaseTrigger {
    Log,
    Implicit,
}

impl SimulatedPhaseTrigger {
    /// Returns the stable wire/display label for the transition trigger.
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Log => "log",
            Self::Implicit => "implicit",
        }
    }
}

/// One phase transition detected while streaming a service log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SimulatedPhaseTransition {
    pub(crate) phase: String,
    pub(crate) track: String,
    pub(crate) event: SimulatedPhaseEvent,
    pub(crate) trigger: SimulatedPhaseTrigger,
    pub(crate) iteration: u32,
    pub(crate) line_number: usize,
    pub(crate) byte_offset: u64,
}

/// Outcome of dry-running declared `type: log` phase triggers against a log stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PhaseSimulationReport {
    pub(crate) ok: bool,
    pub(crate) service: String,
    pub(crate) lines_scanned: usize,
    pub(crate) bytes_scanned: u64,
    pub(crate) declared_log_phases: Vec<String>,
    pub(crate) transitions: Vec<SimulatedPhaseTransition>,
    pub(crate) unmatched_phases: Vec<String>,
    pub(crate) notes: Vec<String>,
}

/// Returns the sorted set of service names referenced by any `type: log` enter
/// or exit trigger in `phases`.
#[must_use]
pub(crate) fn log_triggered_phase_services(phases: &[PhaseSpec]) -> BTreeSet<String> {
    let mut services = BTreeSet::new();
    for phase in phases {
        if let PhaseTriggerSpec::Log { service, .. } = &phase.enter {
            services.insert(service.clone());
        }
        if let Some(PhaseTriggerSpec::Log { service, .. }) = &phase.exit {
            services.insert(service.clone());
        }
    }
    services
}

struct CompiledPhaseRule<'a> {
    spec: &'a PhaseSpec,
    enter_re: Option<regex::bytes::Regex>,
    exit_re: Option<regex::bytes::Regex>,
    assumed_active: bool,
}

/// Pure, byte-streaming simulator for `slurm.phases` `type: log` triggers.
///
/// Mirrors the in-job incremental scanner: splits raw bytes on `\n`, `\r`, or
/// `\r\n`, preserves raw file byte offsets without UTF-8 lossy replacement,
/// compiles C-locale byte regexes, ignores `[hpc-compose] ` lines, and defers
/// any unterminated trailing line at EOF.
pub(crate) struct PhaseSimulator<'a> {
    target_service: String,
    rules: Vec<CompiledPhaseRule<'a>>,
    declared_log_phases: Vec<String>,
    assumed_active_phases: Vec<String>,
}

impl<'a> PhaseSimulator<'a> {
    /// Compiles all `type: log` phase triggers targeting `target_service`.
    ///
    /// # Errors
    ///
    /// Returns an error if any matching phase enter/exit regex fails to compile.
    pub(crate) fn compile(
        phases: &'a [PhaseSpec],
        target_service: impl Into<String>,
    ) -> Result<Self> {
        let target_service = target_service.into();
        let mut rules = Vec::with_capacity(phases.len());
        let mut declared_log_phases = Vec::new();
        let mut assumed_active_phases = Vec::new();

        for phase in phases {
            let enter_re = match &phase.enter {
                PhaseTriggerSpec::Log { service, pattern } if service == &target_service => Some(
                    regex::bytes::RegexBuilder::new(pattern)
                        .unicode(false)
                        .build()
                        .with_context(|| {
                            format!("failed to compile phase '{}' enter pattern", phase.name)
                        })?,
                ),
                _ => None,
            };
            let exit_re = match &phase.exit {
                Some(PhaseTriggerSpec::Log { service, pattern }) if service == &target_service => {
                    Some(
                        regex::bytes::RegexBuilder::new(pattern)
                            .unicode(false)
                            .build()
                            .with_context(|| {
                                format!("failed to compile phase '{}' exit pattern", phase.name)
                            })?,
                    )
                }
                _ => None,
            };
            let assumed_active = enter_re.is_none() && exit_re.is_some();
            if assumed_active {
                assumed_active_phases.push(phase.name.clone());
            }
            if enter_re.is_some() || exit_re.is_some() {
                declared_log_phases.push(phase.name.clone());
            }
            rules.push(CompiledPhaseRule {
                spec: phase,
                enter_re,
                exit_re,
                assumed_active,
            });
        }

        Ok(Self {
            target_service,
            rules,
            declared_log_phases,
            assumed_active_phases,
        })
    }

    /// Simulates all compiled phase triggers against `log_file`.
    ///
    /// # Errors
    ///
    /// Returns an error if `log_file` cannot be opened or read.
    pub(crate) fn simulate_file(&self, log_file: &Path) -> Result<PhaseSimulationReport> {
        let file = fs::File::open(log_file)
            .with_context(|| format!("failed to read log file {}", log_file.display()))?;
        let display = log_file.display().to_string();
        self.simulate_reader(BufReader::new(file), &display)
    }

    /// Simulates all compiled phase triggers against any byte stream.
    ///
    /// # Errors
    ///
    /// Returns an error if reading from `reader` fails.
    pub(crate) fn simulate_reader(
        &self,
        mut reader: impl Read,
        log_display: &str,
    ) -> Result<PhaseSimulationReport> {
        struct PhaseRuntimeState<'a> {
            rule: &'a CompiledPhaseRule<'a>,
            active: bool,
            count: u32,
            enter_disarmed: bool,
            exit_disarmed: bool,
        }

        let mut states: Vec<PhaseRuntimeState<'_>> = self
            .rules
            .iter()
            .map(|rule| PhaseRuntimeState {
                rule,
                active: rule.assumed_active,
                count: u32::from(rule.assumed_active),
                enter_disarmed: false,
                exit_disarmed: false,
            })
            .collect();

        let evaluate_line =
            |line: &[u8],
             offset: u64,
             line_number: usize,
             states: &mut [PhaseRuntimeState<'_>],
             transitions: &mut Vec<SimulatedPhaseTransition>| {
                if line.is_empty() || line.starts_with(b"[hpc-compose] ") {
                    return;
                }
                // Evaluate exit triggers first, then enter triggers (matching runtime).
                for phase_state in states.iter_mut() {
                    if phase_state.active
                        && !phase_state.exit_disarmed
                        && let Some(re) = &phase_state.rule.exit_re
                        && re.is_match(line)
                    {
                        phase_state.active = false;
                        if !phase_state.rule.spec.repeat {
                            phase_state.exit_disarmed = true;
                        }
                        transitions.push(SimulatedPhaseTransition {
                            phase: phase_state.rule.spec.name.clone(),
                            track: phase_state.rule.spec.effective_track().to_string(),
                            event: SimulatedPhaseEvent::Exited,
                            trigger: SimulatedPhaseTrigger::Log,
                            iteration: phase_state.count.max(1),
                            line_number,
                            byte_offset: offset,
                        });
                    }
                }
                for idx in 0..states.len() {
                    if !states[idx].enter_disarmed
                        && let Some(re) = &states[idx].rule.enter_re
                        && re.is_match(line)
                    {
                        let track = states[idx].rule.spec.effective_track().to_string();
                        if states[idx].active {
                            if states[idx].rule.spec.repeat {
                                states[idx].active = false;
                                transitions.push(SimulatedPhaseTransition {
                                    phase: states[idx].rule.spec.name.clone(),
                                    track: track.clone(),
                                    event: SimulatedPhaseEvent::Exited,
                                    trigger: SimulatedPhaseTrigger::Implicit,
                                    iteration: states[idx].count,
                                    line_number,
                                    byte_offset: offset,
                                });
                            } else {
                                states[idx].enter_disarmed = true;
                                continue;
                            }
                        }
                        for (j, other) in states.iter_mut().enumerate() {
                            if j != idx
                                && other.active
                                && other.rule.spec.effective_track() == track
                            {
                                other.active = false;
                                if !other.rule.spec.repeat {
                                    other.exit_disarmed = true;
                                }
                                transitions.push(SimulatedPhaseTransition {
                                    phase: other.rule.spec.name.clone(),
                                    track: track.clone(),
                                    event: SimulatedPhaseEvent::Exited,
                                    trigger: SimulatedPhaseTrigger::Implicit,
                                    iteration: other.count.max(1),
                                    line_number,
                                    byte_offset: offset,
                                });
                            }
                        }
                        states[idx].count += 1;
                        states[idx].active = true;
                        if !states[idx].rule.spec.repeat {
                            states[idx].enter_disarmed = true;
                        }
                        transitions.push(SimulatedPhaseTransition {
                            phase: states[idx].rule.spec.name.clone(),
                            track,
                            event: SimulatedPhaseEvent::Entered,
                            trigger: SimulatedPhaseTrigger::Log,
                            iteration: states[idx].count,
                            line_number,
                            byte_offset: offset,
                        });
                    }
                }
            };

        let mut buf = [0_u8; 64 * 1024];
        let mut transitions = Vec::new();
        let mut lines_scanned = 0usize;
        let mut bytes_scanned = 0u64;
        let mut line_buf: Vec<u8> = Vec::new();
        let mut line_start_offset = 0u64;
        let mut pending_cr = false;

        loop {
            let n = reader
                .read(&mut buf)
                .with_context(|| format!("failed to read log file {log_display}"))?;
            if n == 0 {
                break;
            }
            for &byte in &buf[..n] {
                let byte_pos = bytes_scanned;
                bytes_scanned += 1;
                if pending_cr {
                    pending_cr = false;
                    if byte == b'\n' {
                        line_start_offset = bytes_scanned;
                        continue;
                    }
                }
                if byte == b'\n' || byte == b'\r' {
                    lines_scanned += 1;
                    evaluate_line(
                        &line_buf,
                        line_start_offset,
                        lines_scanned,
                        &mut states,
                        &mut transitions,
                    );
                    line_buf.clear();
                    line_start_offset = bytes_scanned;
                    if byte == b'\r' {
                        pending_cr = true;
                    }
                } else {
                    if line_buf.is_empty() {
                        line_start_offset = byte_pos;
                    }
                    if line_buf.len() < MAX_PHASE_SIMULATOR_LINE_BYTES {
                        line_buf.push(byte);
                    }
                }
            }
        }

        let matched_names: BTreeSet<&str> = transitions
            .iter()
            .filter(|t| t.trigger == SimulatedPhaseTrigger::Log)
            .map(|t| t.phase.as_str())
            .collect();
        let unmatched_phases: Vec<String> = self
            .declared_log_phases
            .iter()
            .filter(|name| !matched_names.contains(name.as_str()))
            .cloned()
            .collect();
        let ok = !transitions.is_empty() && unmatched_phases.is_empty();
        let mut notes = Vec::new();
        if !self.assumed_active_phases.is_empty() {
            notes.push(format!(
                "phase(s) with non-log enter triggers were assumed active prior to scanning so their log exit triggers could be dry-run: {}",
                self.assumed_active_phases.join(", ")
            ));
        }
        if !line_buf.is_empty() {
            notes.push(format!(
                "skipped unterminated final line ({} bytes) without trailing \\n or \\r (matching runtime scanner deferral)",
                line_buf.len()
            ));
        }
        if transitions.is_empty() {
            notes.push(format!(
                "no declared type: log phase triggers matched in {log_display}"
            ));
        } else if !unmatched_phases.is_empty() {
            notes.push(format!(
                "{} declared log-triggered phase(s) did not match: {}",
                unmatched_phases.len(),
                unmatched_phases.join(", ")
            ));
        }

        Ok(PhaseSimulationReport {
            ok,
            service: self.target_service.clone(),
            lines_scanned,
            bytes_scanned,
            declared_log_phases: self.declared_log_phases.clone(),
            transitions,
            unmatched_phases,
            notes,
        })
    }
}

/// A statically derived TCP/HTTP endpoint.
///
/// This is a neutral internal value: it is neither serialized nor associated
/// with a service name. Presentation adapters add their own service identity
/// and output contract where needed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadinessEndpoint {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) url: Option<String>,
}

/// Readiness behavior after applying the shared host and timeout defaults.
///
/// Values borrow directly from the source spec where possible. Presentation
/// adapters remain responsible for their own labels, paths, quoting, and
/// serialization contracts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EffectiveReadiness<'a> {
    Sleep {
        configured_seconds: u64,
        effective_seconds: u64,
    },
    Tcp {
        host: &'a str,
        port: u16,
        timeout_seconds: u64,
    },
    Log {
        pattern: &'a str,
        timeout_seconds: u64,
    },
    Http {
        url: &'a str,
        status_code: u16,
        timeout_seconds: u64,
    },
}

/// Applies the established readiness defaults and an optional command-level
/// timeout override without adding presentation or execution policy.
pub(crate) fn effective_readiness(
    readiness: &ReadinessSpec,
    timeout_override: Option<u64>,
) -> EffectiveReadiness<'_> {
    match readiness {
        ReadinessSpec::Sleep { duration } => {
            let seconds = duration.as_seconds();
            EffectiveReadiness::Sleep {
                configured_seconds: seconds,
                effective_seconds: timeout_override.unwrap_or(seconds),
            }
        }
        ReadinessSpec::Tcp {
            host,
            port,
            timeout,
        } => EffectiveReadiness::Tcp {
            host: host.as_deref().unwrap_or("127.0.0.1"),
            port: *port,
            timeout_seconds: timeout_override
                .or(timeout.map(crate::spec::SpecDuration::as_seconds))
                .unwrap_or(60),
        },
        ReadinessSpec::Log { pattern, timeout } => EffectiveReadiness::Log {
            pattern,
            timeout_seconds: timeout_override
                .or(timeout.map(crate::spec::SpecDuration::as_seconds))
                .unwrap_or(60),
        },
        ReadinessSpec::Http {
            url,
            status_code,
            timeout,
        } => EffectiveReadiness::Http {
            url,
            status_code: *status_code,
            timeout_seconds: timeout_override
                .or(timeout.map(crate::spec::SpecDuration::as_seconds))
                .unwrap_or(60),
        },
    }
}

/// Returns `true` when the host string matches a localhost address.
pub(crate) fn is_localhost_host(host: &str) -> bool {
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

/// Extracts the hostname from an HTTP/HTTPS URL.
///
/// Handles IPv6 bracket notation, userinfo (`user@host`), and port suffixes.
/// Returns `None` for malformed or empty authorities.
pub(crate) fn extract_http_host(url: &str) -> Option<&str> {
    let (_, after_scheme) = url.split_once("://")?;
    let authority = after_scheme.split('/').next()?;
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    if authority.is_empty() {
        return None;
    }
    if authority.starts_with('[') {
        let end = authority.find(']')?;
        return Some(&authority[1..end]);
    }
    Some(authority.split(':').next().unwrap_or(authority))
}

/// Returns `true` when the readiness check relies on implicit localhost
/// semantics (TCP with no explicit host, or HTTP with a localhost URL).
pub(crate) fn readiness_uses_implicit_localhost(readiness: Option<&ReadinessSpec>) -> bool {
    match readiness {
        None | Some(ReadinessSpec::Sleep { .. } | ReadinessSpec::Log { .. }) => false,
        Some(ReadinessSpec::Tcp { host, .. }) => host.as_deref().is_none_or(is_localhost_host),
        Some(ReadinessSpec::Http { url, .. }) => {
            extract_http_host(url).is_none_or(is_localhost_host)
        }
    }
}

/// Derives the descriptive endpoint represented by one readiness spec.
///
/// Sleep and log readiness have no port and return `None`. An implicit-host TCP
/// readiness uses the established `<host>` placeholder. HTTP URL bytes are
/// retained exactly for presentation consumers.
pub(crate) fn readiness_endpoint(readiness: &ReadinessSpec) -> Option<ReadinessEndpoint> {
    match readiness {
        ReadinessSpec::Tcp { port, host, .. } => Some(ReadinessEndpoint {
            host: host.clone().unwrap_or_else(|| "<host>".to_string()),
            port: *port,
            url: None,
        }),
        ReadinessSpec::Http { url, .. } => {
            let (host, port) = http_host_port(url);
            Some(ReadinessEndpoint {
                host,
                port,
                url: Some(url.clone()),
            })
        }
        ReadinessSpec::Sleep { .. } | ReadinessSpec::Log { .. } => None,
    }
}

/// Best-effort host+port from an HTTP(S) URL authority. This parser is kept
/// separate from [`extract_http_host`]: endpoint presentation and locality
/// classification intentionally have different malformed-input policies.
fn http_host_port(url: &str) -> (String, u16) {
    let default_port = if url.starts_with("https://") { 443 } else { 80 };
    let placeholder = || ("<host>".to_string(), default_port);
    let Some((_, after_scheme)) = url.split_once("://") else {
        return placeholder();
    };
    let authority = after_scheme.split('/').next().unwrap_or(after_scheme);
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    if authority.is_empty() {
        return placeholder();
    }
    if let Some(rest) = authority.strip_prefix('[') {
        // IPv6 literal: [::1]:8000
        let Some(end) = rest.find(']') else {
            return placeholder();
        };
        let host = rest[..end].to_string();
        let port = rest[end + 1..]
            .strip_prefix(':')
            .and_then(|p| p.parse().ok())
            .unwrap_or(default_port);
        return (host, port);
    }
    match authority.split_once(':') {
        Some((host, port)) => (host.to_string(), port.parse().unwrap_or(default_port)),
        None => (authority.to_string(), default_port),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn http_readiness(url: &str) -> ReadinessSpec {
        ReadinessSpec::Http {
            url: url.into(),
            status_code: 200,
            timeout: None,
        }
    }

    #[test]
    fn is_localhost_host_matches_known_addresses() {
        assert!(is_localhost_host("localhost"));
        assert!(is_localhost_host("127.0.0.1"));
        assert!(is_localhost_host("::1"));
        assert!(!is_localhost_host("192.168.1.1"));
        assert!(!is_localhost_host("example.com"));
        assert!(!is_localhost_host("0.0.0.0"));
    }

    #[test]
    fn extract_http_host_handles_standard_ipv6_and_userinfo_urls() {
        let cases = [
            ("http://example.com/path", Some("example.com")),
            ("https://example.com:8080/health", Some("example.com")),
            ("http://127.0.0.1:3000/api", Some("127.0.0.1")),
            ("http://[::1]:8080/health", Some("::1")),
            ("https://[2001:db8::1]/path", Some("2001:db8::1")),
            (
                "https://user@host.example.com/path",
                Some("host.example.com"),
            ),
            (
                "https://user:pass@host.example.com/path",
                Some("host.example.com"),
            ),
        ];
        for (url, expected) in cases {
            assert_eq!(extract_http_host(url), expected, "host case {url:?}");
        }
    }

    #[test]
    fn extract_http_host_preserves_malformed_authority_classification() {
        let cases = [
            ("http:///health", None),
            ("http://user@/health", None),
            ("http://[::1", None),
            ("http://[]:8080/health", Some("")),
            ("http://:8080/health", Some("")),
            ("http://[::1]trailing:8080/health", Some("::1")),
            ("not-a-url", None),
            ("", None),
        ];
        for (url, expected) in cases {
            assert_eq!(extract_http_host(url), expected, "host case {url:?}");
        }
    }

    #[test]
    fn readiness_uses_implicit_localhost_covers_every_variant() {
        assert!(!readiness_uses_implicit_localhost(None));
        assert!(!readiness_uses_implicit_localhost(Some(
            &ReadinessSpec::Sleep {
                duration: crate::spec::SpecDuration(5)
            }
        )));
        assert!(!readiness_uses_implicit_localhost(Some(
            &ReadinessSpec::Log {
                pattern: "ready".into(),
                timeout: None,
            }
        )));

        for (host, expected) in [
            (None, true),
            (Some("localhost"), true),
            (Some("127.0.0.1"), true),
            (Some("::1"), true),
            (Some("10.0.0.1"), false),
        ] {
            assert_eq!(
                readiness_uses_implicit_localhost(Some(&ReadinessSpec::Tcp {
                    host: host.map(str::to_string),
                    port: 8080,
                    timeout: None,
                })),
                expected,
                "TCP host {host:?}"
            );
        }

        let cases = [
            ("http://127.0.0.1:8080/health", true),
            ("http://10.0.0.1:8080/health", false),
            ("http://[::1]:8080/health", true),
            ("http://[2001:db8::1]:8080/health", false),
            ("http:///health", true),
            ("http://user@/health", true),
            ("http://[::1", true),
            ("http://[]:8080/health", false),
            ("http://:8080/health", false),
            ("http://[::1]trailing:8080/health", true),
            ("HTTPS://localhost/health", true),
            ("https://user:pass@localhost/health", true),
        ];
        for (url, expected) in cases {
            assert_eq!(
                readiness_uses_implicit_localhost(Some(&http_readiness(url))),
                expected,
                "HTTP locality case {url:?}"
            );
        }
    }

    #[test]
    fn endpoint_authority_parser_preserves_exact_policy() {
        let cases = [
            ("http://node02:9000/health", ("node02".to_string(), 9000)),
            ("https://x/", ("x".to_string(), 443)),
            ("http://y/", ("y".to_string(), 80)),
            (
                "https://user:pass@host.example:8443/p",
                ("host.example".to_string(), 8443),
            ),
            (
                "http://[2001:db8::7]:8080/",
                ("2001:db8::7".to_string(), 8080),
            ),
            ("https://[2001:db8::7]/", ("2001:db8::7".to_string(), 443)),
            ("http:///health", ("<host>".to_string(), 80)),
            ("http://user@/health", ("<host>".to_string(), 80)),
            ("http://:8080/health", (String::new(), 8080)),
            ("http://[]:8081/health", (String::new(), 8081)),
            ("http://[::1]trailing:8083/", ("::1".to_string(), 80)),
            (
                "https://node.invalid:nope/",
                ("node.invalid".to_string(), 443),
            ),
            (
                "HTTPS://secure.example/",
                ("secure.example".to_string(), 80),
            ),
            ("garbage", ("<host>".to_string(), 80)),
            ("https://[2001:db8::7", ("<host>".to_string(), 443)),
        ];
        for (url, expected) in cases {
            assert_eq!(http_host_port(url), expected, "authority case {url:?}");
        }
    }

    #[test]
    fn readiness_endpoint_preserves_variants_placeholder_and_url_bytes() {
        assert_eq!(
            readiness_endpoint(&ReadinessSpec::Sleep {
                duration: crate::spec::SpecDuration(1)
            }),
            None
        );
        assert_eq!(
            readiness_endpoint(&ReadinessSpec::Log {
                pattern: "ready".into(),
                timeout: None,
            }),
            None
        );
        assert_eq!(
            readiness_endpoint(&ReadinessSpec::Tcp {
                host: None,
                port: 7001,
                timeout: Some(crate::spec::SpecDuration(2)),
            }),
            Some(ReadinessEndpoint {
                host: "<host>".into(),
                port: 7001,
                url: None,
            })
        );
        assert_eq!(
            readiness_endpoint(&ReadinessSpec::Tcp {
                host: Some("node02".into()),
                port: 7002,
                timeout: None,
            }),
            Some(ReadinessEndpoint {
                host: "node02".into(),
                port: 7002,
                url: None,
            })
        );

        let original_url = "HTTPS://user:pass@[2001:db8::7]:nope/health?x=%2F";
        assert_eq!(
            readiness_endpoint(&http_readiness(original_url)),
            Some(ReadinessEndpoint {
                host: "2001:db8::7".into(),
                port: 80,
                url: Some(original_url.into()),
            })
        );
    }

    #[test]
    fn phase_simulator_handles_non_log_enter_raw_offsets_byte_regex_and_unterminated_eof() {
        let phases_non_log_enter: Vec<PhaseSpec> = serde_json::from_value(serde_json::json!([
            {
                "name": "warmup",
                "enter": { "type": "marker" },
                "exit": { "type": "log", "service": "trainer", "pattern": "^warmup done$" }
            }
        ]))
        .expect("phase spec");
        assert_eq!(
            log_triggered_phase_services(&phases_non_log_enter),
            BTreeSet::from(["trainer".to_string()])
        );
        let sim1 = PhaseSimulator::compile(&phases_non_log_enter, "trainer").expect("compile");
        let out1 = sim1
            .simulate_reader(&b"starting...\nwarmup done\n"[..], "warmup.log")
            .expect("sim1");
        assert!(out1.ok, "{out1:?}");
        assert_eq!(out1.transitions.len(), 1);
        assert_eq!(out1.transitions[0].phase, "warmup");
        assert_eq!(out1.transitions[0].event, SimulatedPhaseEvent::Exited);
        assert_eq!(out1.transitions[0].trigger, SimulatedPhaseTrigger::Log);
        assert!(
            out1.notes
                .iter()
                .any(|n| n.contains("assumed active prior to scanning")),
            "{:?}",
            out1.notes
        );

        let phases_byte: Vec<PhaseSpec> = serde_json::from_value(serde_json::json!([
            {
                "name": "single_byte",
                "enter": { "type": "log", "service": "trainer", "pattern": "^.$" }
            },
            {
                "name": "epoch",
                "enter": { "type": "log", "service": "trainer", "pattern": "^epoch 1$" }
            }
        ]))
        .expect("byte phase spec");
        let mut raw = Vec::new();
        raw.extend_from_slice(&[0xff, 0xfe, b'\n']);
        raw.extend_from_slice("é\n".as_bytes());
        raw.extend_from_slice(b"epoch 1\n");
        raw.extend_from_slice(b"x");
        let sim2 = PhaseSimulator::compile(&phases_byte, "trainer").expect("compile2");
        let out2 = sim2
            .simulate_reader(raw.as_slice(), "raw.log")
            .expect("sim2");
        assert!(!out2.ok, "single_byte must not match é or unterminated 'x'");
        assert_eq!(out2.unmatched_phases, vec!["single_byte".to_string()]);
        assert_eq!(out2.transitions.len(), 1);
        assert_eq!(out2.transitions[0].phase, "epoch");
        assert_eq!(out2.transitions[0].event, SimulatedPhaseEvent::Entered);
        assert_eq!(out2.transitions[0].byte_offset, 6);
        assert!(
            out2.notes
                .iter()
                .any(|n| n.contains("skipped unterminated final line")),
            "{:?}",
            out2.notes
        );
    }

    #[test]
    fn phase_simulator_tracks_repeats_crlf_and_implicit_track_exits() {
        let phases: Vec<PhaseSpec> = serde_json::from_value(serde_json::json!([
            {
                "name": "train",
                "repeat": true,
                "enter": { "type": "log", "service": "trainer", "pattern": "^step " }
            },
            {
                "name": "eval",
                "enter": { "type": "log", "service": "trainer", "pattern": "^eval$" }
            }
        ]))
        .expect("phases");
        let sim = PhaseSimulator::compile(&phases, "trainer").expect("compile");
        let log = b"[hpc-compose] step ignored\r\nstep 1\rstep 2\r\neval\n";
        let report = sim
            .simulate_reader(&log[..], "train.log")
            .expect("simulate");
        assert!(report.ok, "{report:?}");
        assert_eq!(report.lines_scanned, 4);
        assert_eq!(report.transitions.len(), 5, "{:?}", report.transitions);
        assert_eq!(report.transitions[0].phase, "train");
        assert_eq!(report.transitions[0].event, SimulatedPhaseEvent::Entered);
        assert_eq!(report.transitions[0].iteration, 1);
        assert_eq!(report.transitions[1].phase, "train");
        assert_eq!(report.transitions[1].event, SimulatedPhaseEvent::Exited);
        assert_eq!(
            report.transitions[1].trigger,
            SimulatedPhaseTrigger::Implicit
        );
        assert_eq!(report.transitions[2].phase, "train");
        assert_eq!(report.transitions[2].event, SimulatedPhaseEvent::Entered);
        assert_eq!(report.transitions[2].iteration, 2);
        assert_eq!(report.transitions[3].phase, "train");
        assert_eq!(report.transitions[3].event, SimulatedPhaseEvent::Exited);
        assert_eq!(
            report.transitions[3].trigger,
            SimulatedPhaseTrigger::Implicit
        );
        assert_eq!(report.transitions[4].phase, "eval");
        assert_eq!(report.transitions[4].event, SimulatedPhaseEvent::Entered);
    }
}

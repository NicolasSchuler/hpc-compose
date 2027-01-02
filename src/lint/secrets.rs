//! Static lint check for hardcoded plaintext credentials in pre-interpolation specs (`HPC017`).

use std::sync::OnceLock;

use regex::Regex;

use crate::domain::is_sensitive_name;
use crate::findings::{LintFinding, RULE_HPC017};
use crate::spec::{
    CommandSpec, ComposeSpec, EnvironmentSpec, ReadinessSpec, contains_interpolation_reference,
};

const HPC017_RECOMMENDATION: &str = "Move credentials out of the compose file into a top-level `secrets:` declaration (`file:` or `env:`) or an ignored `.env` file and reference them via `${VAR}` interpolation.";

/// HPC017: detects hardcoded plaintext credentials written literally into the
/// pre-interpolation compose spec. Never echoes the matched secret value.
pub(super) fn lint_plaintext_secrets(raw_spec: &ComposeSpec, findings: &mut Vec<LintFinding>) {
    for (key, value) in iter_raw_environment(&raw_spec.environment) {
        check_raw_env_entry(None, &format!("environment.{key}"), key, value, findings);
    }
    for (key, value) in &raw_spec.slurm.env {
        check_raw_env_entry(None, &format!("slurm.env.{key}"), key, value, findings);
    }
    for (service_name, service) in &raw_spec.services {
        for (key, value) in iter_raw_environment(&service.environment) {
            check_raw_env_entry(
                Some(service_name),
                &format!("services.{service_name}.environment.{key}"),
                key,
                value,
                findings,
            );
        }
        for (key, value) in &service.slurm.env {
            check_raw_env_entry(
                Some(service_name),
                &format!("services.{service_name}.slurm.env.{key}"),
                key,
                value,
                findings,
            );
        }
        if let Some(prepare) = service.prepare.as_ref() {
            for (key, value) in iter_raw_environment(&prepare.env) {
                check_raw_env_entry(
                    Some(service_name),
                    &format!("services.{service_name}.prepare.env.{key}"),
                    key,
                    value,
                    findings,
                );
            }
            for (index, cmd) in prepare.commands.iter().enumerate() {
                check_raw_text_secret(
                    Some(service_name),
                    &format!("services.{service_name}.prepare.commands[{index}]"),
                    cmd,
                    findings,
                );
            }
        }
        if let Some(script) = service.script.as_deref() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.script"),
                script,
                findings,
            );
        }
        if let Some(command) = service.command.as_ref() {
            check_raw_command_spec(
                service_name,
                &format!("services.{service_name}.command"),
                command,
                findings,
            );
        }
        if let Some(entrypoint) = service.entrypoint.as_ref() {
            check_raw_command_spec(
                service_name,
                &format!("services.{service_name}.entrypoint"),
                entrypoint,
                findings,
            );
        }
        if let Some(ReadinessSpec::Http { url, .. }) = service.readiness.as_ref() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.readiness.url"),
                url,
                findings,
            );
        }
        if let Some(prologue) = service.slurm.prologue.as_ref() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.slurm.prologue"),
                &prologue.script,
                findings,
            );
        }
        if let Some(epilogue) = service.slurm.epilogue.as_ref() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.slurm.epilogue"),
                &epilogue.script,
                findings,
            );
        }
        for (index, hook) in service.slurm.hooks.iter().enumerate() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.slurm.hooks[{index}].script"),
                &hook.script,
                findings,
            );
        }
    }
}

fn check_raw_command_spec(
    service_name: &str,
    field: &str,
    command: &CommandSpec,
    findings: &mut Vec<LintFinding>,
) {
    match command {
        CommandSpec::String(text) => {
            check_raw_text_secret(Some(service_name), field, text, findings);
        }
        CommandSpec::Vec(argv) => {
            for arg in argv {
                if check_raw_text_secret(Some(service_name), field, arg, findings) {
                    break;
                }
            }
        }
    }
}

fn iter_raw_environment(env: &EnvironmentSpec) -> Vec<(&str, &str)> {
    match env {
        EnvironmentSpec::None => Vec::new(),
        EnvironmentSpec::Map(map) => map.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect(),
        EnvironmentSpec::List(items) => items
            .iter()
            .filter_map(|item| item.split_once('='))
            .collect(),
    }
}

fn check_raw_env_entry(
    service: Option<&str>,
    field: &str,
    key: &str,
    raw_value: &str,
    findings: &mut Vec<LintFinding>,
) {
    if let Some(kind) = detect_high_confidence_secret_text(raw_value) {
        findings.push(LintFinding::from_rule(
            RULE_HPC017,
            format!("{field} appears to contain {kind} written directly in the compose spec"),
            service.map(str::to_string),
            Some(field.to_string()),
            Some(HPC017_RECOMMENDATION.to_string()),
        ));
        return;
    }
    if is_credential_env_key(key) && is_literal_secret_value(raw_value) {
        findings.push(LintFinding::from_rule(
            RULE_HPC017,
            format!(
                "{field} sets a literal value for sensitive environment variable '{key}' in the compose spec"
            ),
            service.map(str::to_string),
            Some(field.to_string()),
            Some(HPC017_RECOMMENDATION.to_string()),
        ));
    }
}

fn check_raw_text_secret(
    service: Option<&str>,
    field: &str,
    raw_text: &str,
    findings: &mut Vec<LintFinding>,
) -> bool {
    let Some(kind) = detect_high_confidence_secret_text(raw_text) else {
        return false;
    };
    findings.push(LintFinding::from_rule(
        RULE_HPC017,
        format!("{field} appears to contain {kind} written directly in the compose spec"),
        service.map(str::to_string),
        Some(field.to_string()),
        Some(HPC017_RECOMMENDATION.to_string()),
    ));
    true
}

fn is_credential_env_key(key: &str) -> bool {
    if !is_sensitive_name(key) {
        return false;
    }
    let upper = key.to_ascii_uppercase();
    // Common ML/tokenizer knobs contain the substring "TOKEN" without holding credentials.
    !(upper.contains("TOKENIZER")
        || upper.ends_with("_TOKENS")
        || upper.ends_with("_TOKEN_COUNT")
        || upper.ends_with("_TOKEN_LIMIT")
        || upper.ends_with("_TOKEN_BUDGET"))
}

fn is_literal_secret_value(raw_value: &str) -> bool {
    let trimmed = raw_value.trim();
    if trimmed.is_empty() || contains_interpolation_reference(trimmed) {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "true" | "false" | "yes" | "no" | "on" | "off" | "none" | "null" | "unused"
    ) {
        return false;
    }
    // Purely numeric toggles/limits (e.g. `0`, `1`, `3600`) are not credentials.
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    // Obvious angle-bracket or ALL_CAPS_PLACEHOLDER templates are not real secrets.
    if (trimmed.starts_with('<') && trimmed.ends_with('>'))
        || lower.starts_with("replace_with_")
        || lower.starts_with("your_")
    {
        return false;
    }
    true
}

fn detect_high_confidence_secret_text(text: &str) -> Option<&'static str> {
    static PATTERNS: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();
    let patterns = PATTERNS.get_or_init(|| {
        vec![
            (
                Regex::new(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----").expect("valid pem regex"),
                "an embedded private key",
            ),
            (
                Regex::new(r"\bhf_[A-Za-z0-9]{16,}\b").expect("valid hf regex"),
                "a hardcoded HuggingFace token",
            ),
            (
                Regex::new(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b")
                    .expect("valid github regex"),
                "a hardcoded GitHub token",
            ),
            (
                Regex::new(r"\bsk-[A-Za-z0-9_-]{20,}\b").expect("valid api key regex"),
                "a hardcoded API secret key",
            ),
            (
                Regex::new(r"\bAKIA[0-9A-Z]{16}\b").expect("valid aws regex"),
                "a hardcoded AWS access key",
            ),
        ]
    });
    for (regex, label) in patterns {
        if regex.is_match(text) {
            return Some(label);
        }
    }
    static URL_CREDS: OnceLock<Regex> = OnceLock::new();
    let url_creds = URL_CREDS.get_or_init(|| {
        Regex::new(r#"[A-Za-z][A-Za-z0-9+.-]*://[^\s/@:$'"]+:([^\s/@$'"]+)@[^\s'"]+"#)
            .expect("valid url credential regex")
    });
    for captures in url_creds.captures_iter(text) {
        if let Some(pass) = captures.get(1) {
            let password = pass.as_str();
            if !(password.starts_with('<') && password.ends_with('>')) {
                return Some("inline URL credentials");
            }
        }
    }
    None
}

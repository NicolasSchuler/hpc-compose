//! Static lint check for Docker Compose-style sibling service hostnames (`HPC022`).

use std::collections::BTreeSet;
use std::net::IpAddr;

use crate::findings::{LintFinding, RULE_HPC022};
use crate::planner::{ExecutionSpec, Plan};
use crate::spec::ComposeSpec;

const HPC022_RECOMMENDATION: &str = "Use `127.0.0.1` for services sharing a node, or `${HPC_COMPOSE_PRIMARY_NODE}` in multi-node allocations targeting the primary node.";

/// URL schemes whose authority segment is a container image, bucket, or local
/// path rather than a network service hostname.
const NON_NETWORK_HOST_SCHEMES: &[&str] = &[
    "file",
    "docker",
    "dockerd",
    "docker-daemon",
    "podman",
    "oci",
    "oci-archive",
    "docker-archive",
    "oras",
    "shub",
    "library",
    "s3",
    "gs",
    "hf",
];

/// HPC022: warns when a service's environment, command, or script uses a
/// sibling service name as a Docker Compose-style network hostname.
#[cfg(test)]
pub(super) fn check_service_name_as_hostname(plan: &Plan, findings: &mut Vec<LintFinding>) {
    check_service_name_as_hostname_with_raw(plan, None, findings);
}

/// HPC022: scans service environments, commands, and scripts for sibling
/// service names used as network hostnames, using `raw_spec` when available to
/// attribute `script:` fields accurately.
pub(super) fn check_service_name_as_hostname_with_raw(
    plan: &Plan,
    raw_spec: Option<&ComposeSpec>,
    findings: &mut Vec<LintFinding>,
) {
    if plan.ordered_services.len() < 2 {
        return;
    }

    let candidate_names: BTreeSet<&str> = plan
        .ordered_services
        .iter()
        .map(|svc| svc.name.as_str())
        .filter(|name| {
            !name.is_empty()
                && !name.eq_ignore_ascii_case("localhost")
                && name.parse::<IpAddr>().is_err()
        })
        .collect();
    if candidate_names.is_empty() {
        return;
    }

    for service in &plan.ordered_services {
        let emit = |findings: &mut Vec<LintFinding>, field: String, target: &str| {
            findings.push(LintFinding::from_rule(
                RULE_HPC022,
                format!(
                    "service '{}' references sibling service '{}' as a network hostname in {field}; services in one Slurm allocation share the node network rather than Docker Compose DNS",
                    service.name, target
                ),
                Some(service.name.clone()),
                Some(field),
                Some(HPC022_RECOMMENDATION.to_string()),
            ));
        };

        for (key, value) in &service.environment {
            let mut matched = BTreeSet::new();
            find_service_hostname_refs(value, &service.name, &candidate_names, &mut matched);
            for target in matched {
                emit(
                    findings,
                    format!("services.{}.environment.{key}", service.name),
                    target,
                );
            }
        }

        let exec_is_script = raw_spec
            .and_then(|raw| raw.services.get(&service.name))
            .is_some_and(|raw_svc| raw_svc.script.is_some())
            || matches!(
                &service.execution,
                ExecutionSpec::Exec(argv)
                    if argv.len() == 3
                        && argv[0] == "/bin/sh"
                        && argv[1] == "-lc"
                        && argv[2].contains('\n')
            );
        let exec_field = if exec_is_script {
            format!("services.{}.script", service.name)
        } else {
            format!("services.{}.command", service.name)
        };

        let mut exec_matched = BTreeSet::new();
        match &service.execution {
            ExecutionSpec::ImageDefault => {}
            ExecutionSpec::Shell(cmd) => {
                find_service_hostname_refs(cmd, &service.name, &candidate_names, &mut exec_matched);
            }
            ExecutionSpec::Exec(argv) => {
                for arg in argv {
                    find_service_hostname_refs(
                        arg,
                        &service.name,
                        &candidate_names,
                        &mut exec_matched,
                    );
                }
            }
        }
        for target in exec_matched {
            emit(findings, exec_field.clone(), target);
        }
    }
}

/// Scans `text` for Docker Compose-style hostname references to any sibling
/// service name in `candidate_names` (excluding `current_service`).
fn find_service_hostname_refs<'a>(
    text: &str,
    current_service: &str,
    candidate_names: &BTreeSet<&'a str>,
    matched: &mut BTreeSet<&'a str>,
) {
    // Pass 1: URL authority form (`scheme://[userinfo@]<other>[:port][/|?|#|end]`).
    let bytes = text.as_bytes();
    let mut search_from = 0;
    while let Some(rel) = text[search_from..].find("://") {
        let sep = search_from + rel;
        search_from = sep + 3;

        // Extract valid RFC 3986 scheme immediately preceding `://`.
        let mut scheme_start = sep;
        while scheme_start > 0 {
            let b = bytes[scheme_start - 1];
            if b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.') {
                scheme_start -= 1;
            } else {
                break;
            }
        }
        let scheme = &text[scheme_start..sep];
        if scheme.is_empty()
            || !scheme.as_bytes()[0].is_ascii_alphabetic()
            || NON_NETWORK_HOST_SCHEMES
                .iter()
                .any(|skip| scheme.eq_ignore_ascii_case(skip))
        {
            continue;
        }

        let after_sep = &text[sep + 3..];
        let token_end = after_sep
            .find(|ch: char| {
                ch.is_whitespace()
                    || matches!(
                        ch,
                        '\'' | '"' | '`' | ',' | ';' | ')' | ']' | '}' | '>' | '<' | '\\'
                    )
            })
            .unwrap_or(after_sep.len());
        let after_scheme = &after_sep[..token_end];
        let authority_end = after_scheme
            .find(['/', '?', '#'])
            .unwrap_or(after_scheme.len());
        let authority = &after_scheme[..authority_end];
        let hostport = authority
            .rsplit_once('@')
            .map_or(authority, |(_, host)| host);
        if hostport.is_empty() || hostport.starts_with('[') {
            continue;
        }
        let (host, port_valid) = match hostport.split_once(':') {
            Some((h, port)) => (
                h,
                port.is_empty() || is_valid_port_digits(port) || port.starts_with('$'),
            ),
            None => (hostport, true),
        };
        if port_valid
            && host != current_service
            && let Some(&canonical) = candidate_names.get(host)
        {
            matched.insert(canonical);
        }
    }

    // Pass 2: bare `<other>:<port>` (or `user@<other>:<port>`) at token boundaries.
    for &candidate in candidate_names {
        if candidate == current_service {
            continue;
        }
        let needle_len = candidate.len();
        let mut offset = 0;
        while let Some(rel) = text[offset..].find(candidate) {
            let start = offset + rel;
            let after_name = start + needle_len;
            offset = after_name;

            if bytes.get(after_name) != Some(&b':') {
                continue;
            }
            if !has_hostport_left_boundary(bytes, start) {
                continue;
            }
            let port_start = after_name + 1;
            let mut port_end = port_start;
            while port_end < bytes.len() && bytes[port_end].is_ascii_digit() {
                port_end += 1;
            }
            let port_str = &text[port_start..port_end];
            if !is_valid_port_digits(port_str) {
                continue;
            }
            if !has_hostport_right_boundary(bytes, port_end) {
                continue;
            }
            matched.insert(candidate);
            break;
        }
    }
}

fn is_valid_port_digits(port: &str) -> bool {
    (1..=5).contains(&port.len())
        && port.bytes().all(|b| b.is_ascii_digit())
        && port.parse::<u16>().is_ok_and(|num| num > 0)
}

fn has_hostport_left_boundary(bytes: &[u8], start: usize) -> bool {
    if start == 0 {
        return true;
    }
    let prev = bytes[start - 1];
    // Reject shell parameter expansion `${name:offset:len}`.
    if prev == b'{' && start >= 2 && bytes[start - 2] == b'$' {
        return false;
    }
    prev.is_ascii_whitespace()
        || matches!(
            prev,
            b'=' | b'"' | b'\'' | b'`' | b'(' | b'[' | b'{' | b',' | b';' | b'@'
        )
}

fn has_hostport_right_boundary(bytes: &[u8], end: usize) -> bool {
    let Some(&next) = bytes.get(end) else {
        return true;
    };
    next.is_ascii_whitespace()
        || matches!(
            next,
            b'"' | b'\''
                | b'`'
                | b')'
                | b']'
                | b'}'
                | b','
                | b';'
                | b'/'
                | b'?'
                | b'#'
                | b'&'
                | b'|'
        )
}

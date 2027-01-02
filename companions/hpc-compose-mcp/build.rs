//! Compile-time mechanical policy compiler for `hpc-compose-mcp`.
//!
//! Watches both `agent-command-policy.toml` (authoritative policy source) and
//! `docs/src/agent-command-policy.json` (generated JSON representation), fails
//! compilation if the JSON drifts from the TOML on `global_overrides` or any
//! wrapped command, verifies that every wrapped `hpc-compose` CLI command path
//! has `authorization_tier == "automatic-read-only"` and read-only base
//! effects, compiles every escalating or non-read-only flag override into
//! `COMPILED_OUT_FLAGS`, and emits `MAPPED_CLI_PATHS`, `TOOL_CLI_MAPPINGS`,
//! and `COMPILED_OUT_FLAGS` into `OUT_DIR`.

use std::collections::BTreeSet;
use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

const POLICY_TOML_REL: &str = "../../agent-command-policy.toml";
const POLICY_JSON_REL: &str = "../../docs/src/agent-command-policy.json";

/// Exact MCP tool -> `hpc-compose` CLI command path mappings (`log_window`
/// and `extract` read local bounded files directly).
const TOOL_CLI_MAPPINGS: &[(&str, &str)] = &[
    ("fleet", "jobs list"),
    ("status", "status"),
    ("stats", "stats"),
    ("compare", "diff"),
    ("drift", "diff"),
    ("events", "events"),
];

/// Additional read-only CLI command paths invoked internally (for example
/// local phase-trigger dry-runs in `drafter`).
const EXTRA_VERIFIED_CLI_PATHS: &[&str] = &["doctor phases"];

/// Base effects permitted on wrapped read-only CLI commands.
const ALLOWED_READ_ONLY_EFFECTS: &[&str] = &["local-read", "scheduler-read"];

/// Defense-in-depth flags compiled out unconditionally alongside every
/// escalating or non-read-only override collected from the command policy
/// (short aliases, internal flags, and mutating/sensitive flags from other
/// commands).
const DEFENSE_IN_DEPTH_FLAGS: &[&str] = &[
    "-v",
    "-y",
    "--show-values",
    "--show-script",
    "--include-annotations",
    "--yes",
    "--submit",
    "--out",
    "--output",
    "--script-out",
    "--run",
    "--fix",
    "--for-spec-diff",
];

#[derive(Debug, Default, PartialEq, Eq)]
struct PolicyOverride {
    flags: Vec<String>,
    authorization_tier: Option<String>,
    add_effects: Vec<String>,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct CommandPolicySummary {
    path: String,
    authorization_tier: String,
    effects: Vec<String>,
    overrides: Vec<PolicyOverride>,
}

fn is_allowed_read_only_effect(effect: &str) -> bool {
    ALLOWED_READ_ONLY_EFFECTS.contains(&effect)
}

fn collect_string_array(value: &Value, context: &str) -> Vec<String> {
    let Some(items) = value.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .map(|item| {
            item.as_str()
                .unwrap_or_else(|| panic!("policy compiler: non-string entry in {context}"))
                .to_string()
        })
        .collect()
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_string = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
        } else if ch == '"' {
            in_string = true;
        } else if ch == '#' {
            return &line[..idx];
        }
    }
    line
}

fn array_bracket_balance(text: &str) -> i32 {
    let mut in_string = false;
    let mut escaped = false;
    let mut depth = 0i32;
    for ch in text.chars() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
        } else {
            match ch {
                '"' => in_string = true,
                '[' => depth += 1,
                ']' => depth -= 1,
                _ => {}
            }
        }
    }
    depth
}

fn parse_toml_policy_summaries(raw: &str) -> (Vec<PolicyOverride>, Vec<CommandPolicySummary>) {
    enum Section {
        Other,
        GlobalOverride,
        Command,
        CommandOverride,
    }

    let mut section = Section::Other;
    let mut global_overrides: Vec<PolicyOverride> = Vec::new();
    let mut commands: Vec<CommandPolicySummary> = Vec::new();

    let mut lines = raw.lines().enumerate().peekable();
    while let Some((idx, raw_line)) = lines.next() {
        let line_no = idx + 1;
        let trimmed = strip_toml_comment(raw_line).trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('[') {
            section = match trimmed {
                "[[global_overrides]]" => {
                    global_overrides.push(PolicyOverride::default());
                    Section::GlobalOverride
                }
                "[[commands]]" => {
                    commands.push(CommandPolicySummary::default());
                    Section::Command
                }
                "[[commands.overrides]]" => {
                    let cmd = commands.last_mut().unwrap_or_else(|| {
                        panic!("policy compiler: [[commands.overrides]] before [[commands]] at line {line_no}")
                    });
                    cmd.overrides.push(PolicyOverride::default());
                    Section::CommandOverride
                }
                _ => Section::Other,
            };
            continue;
        }

        if matches!(section, Section::Other) {
            continue;
        }
        let Some((key, rhs)) = trimmed.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if !matches!(
            key,
            "flag" | "path" | "authorization_tier" | "effects" | "flags" | "add_effects"
        ) {
            continue;
        }

        let mut value_buf = rhs.trim().to_string();
        if value_buf.starts_with('[') {
            while array_bracket_balance(&value_buf) > 0 {
                let Some((_, next_raw)) = lines.next() else {
                    panic!(
                        "policy compiler: unterminated array for '{key}' in {POLICY_TOML_REL}:{line_no}"
                    );
                };
                let next_trimmed = strip_toml_comment(next_raw).trim();
                if !next_trimmed.is_empty() {
                    value_buf.push(' ');
                    value_buf.push_str(next_trimmed);
                }
            }
        }

        let parse_string = |buf: &str| -> String {
            serde_json::from_str::<String>(buf).unwrap_or_else(|err| {
                panic!("policy compiler: failed to parse string '{key}' in {POLICY_TOML_REL}:{line_no}: {err}")
            })
        };
        let parse_array = |buf: &str| -> Vec<String> {
            // Strip optional trailing comma before closing bracket allowed by TOML arrays.
            let normalized = buf.replace(", ]", "]").replace(",]", "]");
            serde_json::from_str::<Vec<String>>(&normalized).unwrap_or_else(|err| {
                panic!("policy compiler: failed to parse array '{key}' in {POLICY_TOML_REL}:{line_no}: {err}")
            })
        };

        match section {
            Section::GlobalOverride => {
                let entry = global_overrides
                    .last_mut()
                    .expect("policy compiler: GlobalOverride section missing entry");
                match key {
                    "flag" => entry.flags = vec![parse_string(&value_buf)],
                    "authorization_tier" => {
                        entry.authorization_tier = Some(parse_string(&value_buf))
                    }
                    "add_effects" => entry.add_effects = parse_array(&value_buf),
                    _ => {}
                }
            }
            Section::Command => {
                let cmd = commands
                    .last_mut()
                    .expect("policy compiler: Command section missing entry");
                match key {
                    "path" => cmd.path = parse_string(&value_buf),
                    "authorization_tier" => cmd.authorization_tier = parse_string(&value_buf),
                    "effects" => cmd.effects = parse_array(&value_buf),
                    _ => {}
                }
            }
            Section::CommandOverride => {
                let ov = commands
                    .last_mut()
                    .and_then(|c| c.overrides.last_mut())
                    .expect("policy compiler: CommandOverride section missing entry");
                match key {
                    "flags" => ov.flags = parse_array(&value_buf),
                    "authorization_tier" => ov.authorization_tier = Some(parse_string(&value_buf)),
                    "add_effects" => ov.add_effects = parse_array(&value_buf),
                    _ => {}
                }
            }
            Section::Other => {}
        }
    }

    (global_overrides, commands)
}

fn forbidden_flags_for_override(
    command_label: &str,
    flags: &[String],
    tier: Option<&str>,
    add_effects: &[String],
) -> Vec<String> {
    let tier_escalates = tier.is_some_and(|t| t != "automatic-read-only");
    let adds_non_network_disallowed = add_effects
        .iter()
        .any(|effect| !is_allowed_read_only_effect(effect) && effect != "network-or-ssh");
    let adds_network = add_effects.iter().any(|effect| effect == "network-or-ssh");

    if !tier_escalates && !adds_non_network_disallowed && !adds_network {
        return Vec::new();
    }

    // `--remote` is allowed ONLY as a single-flag read-only SSH transport
    // override (wrapped with fail-closed `--mux-only` + `ProxyCommand=false`
    // in `mcp_stdio`). If `--remote` alone ever escalates tier or adds
    // mutation/polling/sensitive effects, fail compilation immediately.
    if flags.len() == 1 && flags[0] == "--remote" {
        if tier_escalates || adds_non_network_disallowed {
            panic!(
                "policy compiler violation: '{command_label} --remote' escalated tier ({tier:?}) or added forbidden effects ({add_effects:?})"
            );
        }
        return Vec::new();
    }

    // For multi-flag overrides combining `--remote` with an escalating flag,
    // compile out the companion flag(s) while keeping single-flag `--remote`
    // usable. For all other overrides (including `--all-profiles`), compile out
    // every flag in the override.
    let filtered: Vec<String> = flags
        .iter()
        .filter(|flag| !(flags.len() > 1 && flag.as_str() == "--remote"))
        .cloned()
        .collect();
    if filtered.is_empty() {
        flags.to_vec()
    } else {
        filtered
    }
}

fn main() {
    println!("cargo:rerun-if-changed={POLICY_TOML_REL}");
    println!("cargo:rerun-if-changed={POLICY_JSON_REL}");

    let toml_raw = fs::read_to_string(Path::new(POLICY_TOML_REL))
        .expect("failed to read ../../agent-command-policy.toml");
    let (toml_global_overrides, toml_commands) = parse_toml_policy_summaries(&toml_raw);

    let raw = fs::read_to_string(Path::new(POLICY_JSON_REL))
        .expect("failed to read ../../docs/src/agent-command-policy.json");
    let doc: Value = serde_json::from_str(&raw).expect("parse agent-command-policy.json");
    let commands = doc["commands"]
        .as_array()
        .expect("agent-command-policy.json missing commands array");

    let mut mapped_cli_paths: Vec<&str> = Vec::new();
    for &(_, path) in TOOL_CLI_MAPPINGS {
        if !mapped_cli_paths.contains(&path) {
            mapped_cli_paths.push(path);
        }
    }
    for &path in EXTRA_VERIFIED_CLI_PATHS {
        if !mapped_cli_paths.contains(&path) {
            mapped_cli_paths.push(path);
        }
    }

    let mut compiled_out_flags: BTreeSet<String> = DEFENSE_IN_DEPTH_FLAGS
        .iter()
        .map(|flag| (*flag).to_string())
        .collect();

    let mut json_global_overrides: Vec<PolicyOverride> = Vec::new();
    if let Some(global_overrides) = doc["global_overrides"].as_array() {
        for override_entry in global_overrides {
            let flag = override_entry["flag"]
                .as_str()
                .expect("policy compiler: global_overrides entry missing string 'flag'")
                .to_string();
            let tier = override_entry
                .get("authorization_tier")
                .and_then(Value::as_str)
                .map(str::to_string);
            let add_effects = collect_string_array(
                &override_entry["add_effects"],
                "global_overrides[].add_effects",
            );
            for forbidden in forbidden_flags_for_override(
                "global",
                std::slice::from_ref(&flag),
                tier.as_deref(),
                &add_effects,
            ) {
                compiled_out_flags.insert(forbidden);
            }
            json_global_overrides.push(PolicyOverride {
                flags: vec![flag],
                authorization_tier: tier,
                add_effects,
            });
        }
    }
    assert_eq!(
        toml_global_overrides, json_global_overrides,
        "policy compiler: docs/src/agent-command-policy.json global_overrides drifted from agent-command-policy.toml; run 'python3 scripts/generate_agent_assets.py'"
    );

    for &path in &mapped_cli_paths {
        let entry = commands
            .iter()
            .find(|c| c["path"].as_str() == Some(path))
            .unwrap_or_else(|| {
                panic!(
                    "policy compiler: mapped command path '{path}' missing from agent-command-policy.json"
                )
            });
        let tier = entry["authorization_tier"].as_str().unwrap_or("");
        assert_eq!(
            tier, "automatic-read-only",
            "policy compiler violation: '{path}' has authorization_tier '{tier}', expected 'automatic-read-only'"
        );
        let base_effects =
            collect_string_array(&entry["effects"], &format!("commands['{path}'].effects"));
        for effect in &base_effects {
            assert!(
                is_allowed_read_only_effect(effect),
                "policy compiler violation: '{path}' has non-read-only base effect '{effect}'"
            );
        }
        let mut json_overrides: Vec<PolicyOverride> = Vec::new();
        if let Some(overrides) = entry.get("overrides").and_then(Value::as_array) {
            for override_entry in overrides {
                let flags = collect_string_array(
                    &override_entry["flags"],
                    &format!("commands['{path}'].overrides[].flags"),
                );
                assert!(
                    !flags.is_empty(),
                    "policy compiler: '{path}' override missing non-empty 'flags'"
                );
                let override_tier = override_entry
                    .get("authorization_tier")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let add_effects = collect_string_array(
                    &override_entry["add_effects"],
                    &format!("commands['{path}'].overrides[].add_effects"),
                );
                for forbidden in forbidden_flags_for_override(
                    path,
                    &flags,
                    override_tier.as_deref(),
                    &add_effects,
                ) {
                    compiled_out_flags.insert(forbidden);
                }
                json_overrides.push(PolicyOverride {
                    flags,
                    authorization_tier: override_tier,
                    add_effects,
                });
            }
        }

        let json_summary = CommandPolicySummary {
            path: path.to_string(),
            authorization_tier: tier.to_string(),
            effects: base_effects,
            overrides: json_overrides,
        };
        let toml_summary = toml_commands
            .iter()
            .find(|c| c.path == path)
            .unwrap_or_else(|| {
                panic!(
                    "policy compiler: mapped command path '{path}' missing from agent-command-policy.toml"
                )
            });
        assert_eq!(
            toml_summary, &json_summary,
            "policy compiler: docs/src/agent-command-policy.json drifted from agent-command-policy.toml for '{path}'; run 'python3 scripts/generate_agent_assets.py'"
        );
    }

    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR not set"));
    let dest = out_dir.join("compiled_policy.rs");

    let mut generated = String::new();
    writeln!(
        generated,
        "// Generated by build.rs from agent-command-policy.toml and docs/src/agent-command-policy.json."
    )
    .expect("write generated policy header");
    writeln!(
        generated,
        "/// Exact `hpc-compose` CLI command paths verified as `automatic-read-only` at compile time."
    )
    .expect("write MAPPED_CLI_PATHS doc");
    writeln!(generated, "const MAPPED_CLI_PATHS: &[&str] = &[")
        .expect("write MAPPED_CLI_PATHS opening");
    for path in &mapped_cli_paths {
        writeln!(generated, "    {path:?},").expect("write MAPPED_CLI_PATHS entry");
    }
    writeln!(generated, "];\n").expect("write MAPPED_CLI_PATHS closing");

    writeln!(
        generated,
        "/// Exact MCP tool -> `hpc-compose` CLI command path mappings compiled at build time."
    )
    .expect("write TOOL_CLI_MAPPINGS doc");
    writeln!(generated, "const TOOL_CLI_MAPPINGS: &[(&str, &str)] = &[")
        .expect("write TOOL_CLI_MAPPINGS opening");
    for &(tool, path) in TOOL_CLI_MAPPINGS {
        writeln!(generated, "    ({tool:?}, {path:?}),").expect("write TOOL_CLI_MAPPINGS entry");
    }
    writeln!(generated, "];\n").expect("write TOOL_CLI_MAPPINGS closing");

    writeln!(
        generated,
        "/// CLI flags compiled out from policy overrides and defense-in-depth guards."
    )
    .expect("write COMPILED_OUT_FLAGS doc");
    writeln!(generated, "const COMPILED_OUT_FLAGS: &[&str] = &[")
        .expect("write COMPILED_OUT_FLAGS opening");
    for flag in &compiled_out_flags {
        writeln!(generated, "    {flag:?},").expect("write COMPILED_OUT_FLAGS entry");
    }
    writeln!(generated, "];").expect("write COMPILED_OUT_FLAGS closing");

    fs::write(&dest, generated).expect("failed to write compiled_policy.rs into OUT_DIR");
}

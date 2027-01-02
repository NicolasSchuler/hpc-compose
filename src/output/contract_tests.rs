// The generate/check machinery is exercised only by the drift and bless tests
// (and, transitively, `cargo test`); it has no runtime caller, so it is gated to
// test builds to stay clear of `clippy -D warnings`.
mod contract_gen {
    use std::collections::BTreeSet;
    use std::ffi::OsStr;
    use std::fs;
    use std::path::Path;

    use anyhow::{Context, Result, bail};

    use super::super::{output_schema_commands, output_schema_json};

    /// Repo-relative directory holding the checked-in output schemas.
    pub(super) const DEFAULT_OUTPUT_SCHEMA_DIR: &str = "schema/outputs";

    /// One command's checked-in output schema.
    pub(super) struct RenderedOutputSchema {
        pub(super) file_name: String,
        pub(super) contents: String,
    }

    /// Renders the checked-in JSON Schema for every registered output.
    pub(super) fn render_output_schemas() -> Vec<RenderedOutputSchema> {
        output_schema_commands()
            .into_iter()
            .map(|command| RenderedOutputSchema {
                file_name: format!("{command}.schema.json"),
                contents: output_schema_json(command).expect("registered command has a schema"),
            })
            .collect()
    }

    fn is_schema_file(path: &Path) -> bool {
        path.file_name()
            .and_then(OsStr::to_str)
            .is_some_and(|name| name.ends_with(".schema.json"))
    }

    /// Writes every registered output schema into `dir`, creating it if needed
    /// and removing stale `*.schema.json` files. Mirrors
    /// `manpages::write_manpages`.
    pub(super) fn write_output_schemas(dir: &Path) -> Result<()> {
        fs::create_dir_all(dir).with_context(|| format!("failed to create {}", dir.display()))?;

        let schemas = render_output_schemas();
        let expected: BTreeSet<_> = schemas.iter().map(|s| s.file_name.as_str()).collect();
        for entry in
            fs::read_dir(dir).with_context(|| format!("failed to read {}", dir.display()))?
        {
            let entry =
                entry.with_context(|| format!("failed to read entry under {}", dir.display()))?;
            let path = entry.path();
            if is_schema_file(&path)
                && let Some(name) = path.file_name().and_then(OsStr::to_str)
                && !expected.contains(name)
            {
                fs::remove_file(&path)
                    .with_context(|| format!("failed to remove stale schema {}", path.display()))?;
            }
        }

        for schema in schemas {
            let path = dir.join(&schema.file_name);
            fs::write(&path, schema.contents)
                .with_context(|| format!("failed to write {}", path.display()))?;
        }
        Ok(())
    }

    /// Fails when the checked-in schemas under `dir` do not match freshly
    /// generated output. Mirrors `manpages::check_manpages`.
    pub(super) fn check_output_schemas(dir: &Path) -> Result<()> {
        let schemas = render_output_schemas();
        let mut stale = Vec::new();
        let mut missing = Vec::new();

        for schema in &schemas {
            let path = dir.join(&schema.file_name);
            match fs::read_to_string(&path) {
                Ok(existing) if existing == schema.contents => {}
                Ok(_) => stale.push(schema.file_name.clone()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    missing.push(schema.file_name.clone())
                }
                Err(err) => {
                    return Err(err).with_context(|| format!("failed to read {}", path.display()));
                }
            }
        }

        let expected: BTreeSet<_> = schemas.iter().map(|s| s.file_name.as_str()).collect();
        let mut unexpected = Vec::new();
        if dir.exists() {
            for entry in
                fs::read_dir(dir).with_context(|| format!("failed to read {}", dir.display()))?
            {
                let entry = entry
                    .with_context(|| format!("failed to read entry under {}", dir.display()))?;
                let path = entry.path();
                if is_schema_file(&path)
                    && let Some(name) = path.file_name().and_then(OsStr::to_str)
                    && !expected.contains(name)
                {
                    unexpected.push(name.to_string());
                }
            }
        }

        if stale.is_empty() && missing.is_empty() && unexpected.is_empty() {
            return Ok(());
        }

        let mut message = String::from(
            "output schemas are out of date; run `cargo test bless_output_schemas -- --ignored`",
        );
        if !missing.is_empty() {
            message.push_str(&format!("\nmissing: {}", missing.join(", ")));
        }
        if !stale.is_empty() {
            message.push_str(&format!("\nstale: {}", stale.join(", ")));
        }
        if !unexpected.is_empty() {
            message.push_str(&format!("\nunexpected: {}", unexpected.join(", ")));
        }
        bail!("{message}");
    }
}

use std::path::{Path, PathBuf};

use super::*;
use contract_gen::{DEFAULT_OUTPUT_SCHEMA_DIR, check_output_schemas, write_output_schemas};

fn repo_schema_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(DEFAULT_OUTPUT_SCHEMA_DIR)
}

fn sample_cleanup_report() -> CleanupReport {
    CleanupReport {
        compose_file: PathBuf::from("compose.yaml"),
        mode: "age".to_string(),
        dry_run: true,
        removed_job_ids: vec!["12345".to_string()],
        kept_job_ids: vec!["67890".to_string()],
        latest_pointer_job_id_before: Some("12345".to_string()),
        latest_job_id_before: Some("12345".to_string()),
        latest_job_id_after: Some("67890".to_string()),
        total_bytes_reclaimed: Some(2_048),
        jobs: Vec::new(),
        deep: None,
    }
}

/// Representative guard for the flatten-envelope mechanism (every envelope
/// uses the identical macro): the wrapper must be byte-identical to the bare
/// report except for a single inserted `schema_version` line. If serde ever
/// reorders flattened fields this fails loudly.
#[test]
fn clean_output_only_prepends_schema_version() {
    let report = sample_cleanup_report();
    let raw = serde_json::to_string_pretty(&report).expect("raw");
    let wrapped = serde_json::to_string_pretty(&CleanOutput::new(report)).expect("wrapped");
    let expected = raw.replacen("{\n", "{\n  \"schema_version\": 1,\n", 1);
    assert_eq!(wrapped, expected);
}

#[test]
fn checked_in_output_schemas_are_current() {
    check_output_schemas(&repo_schema_dir()).expect("checked-in output schemas match generated");
}

#[test]
fn preflight_schema_accepts_omitted_empty_analysis_sections() {
    let output = serde_json::to_value(super::PreflightOutput::new(
        crate::diagnostics::Report::default().grouped(),
    ))
    .expect("empty preflight output");
    let schema: serde_json::Value =
        serde_json::from_str(&output_schema_json("preflight").expect("preflight schema"))
            .expect("schema JSON");
    for name in ["static_findings", "limitations", "limitation_details"] {
        assert!(output.get(name).is_none());
        assert!(schema["properties"].get(name).is_some());
    }
    for field in schema["required"].as_array().expect("required fields") {
        assert!(
            output.get(field.as_str().expect("field name")).is_some(),
            "schema requires a field omitted from empty preflight output: {field}"
        );
    }
}

#[test]
fn effective_config_schema_accepts_omitted_empty_software_environments() {
    let spec = crate::spec::ComposeSpec::load_with_interpolation_vars_from_str(
        Path::new("compose.yaml"),
        "services:\n  app:\n    image: alpine:3.20\n",
        &std::collections::BTreeMap::new(),
    )
    .expect("load spec");
    let effective = spec
        .effective_config(
            Path::new("/shared/cache"),
            &std::collections::BTreeMap::new(),
        )
        .expect("effective config");
    let output = serde_json::to_value(effective).expect("serialize config");
    let schema: serde_json::Value =
        serde_json::from_str(&output_schema_json("spec-config").expect("config schema"))
            .expect("schema JSON");

    for (instance, definition) in [
        (&output, &schema),
        (
            &output["services"]["app"],
            &schema["$defs"]["EffectiveServiceConfig"],
        ),
    ] {
        assert!(instance.get("modules").is_none());
        assert!(instance.get("spack").is_none());
        for required in definition["required"].as_array().expect("required fields") {
            let field = required.as_str().expect("field name");
            assert!(
                instance.get(field).is_some(),
                "schema requires {field}, but config omits it: {instance}"
            );
        }
    }
}

/// Regenerates the checked-in schemas into the source tree. Ignored by
/// default; run explicitly to re-bless after an intended contract change.
#[test]
#[ignore = "writes generated schemas into the source tree"]
fn bless_output_schemas() {
    write_output_schemas(&repo_schema_dir()).expect("write output schemas");
}

/// Discover every command accepting JSON directly from Clap. Keep only
/// aliases and secondary outputs explicit, so new commands cannot bypass
/// schema registration by being absent from a second hard-coded list.
#[test]
fn registry_covers_known_commands() {
    use std::collections::BTreeSet;

    fn discover(cmd: &clap::Command, parent: &str, names: &mut BTreeSet<String>) {
        for sub in cmd.get_subcommands() {
            let name = format!("{parent}{}", sub.get_name());
            let flags: BTreeSet<_> = sub
                .get_arguments()
                .filter_map(clap::Arg::get_long)
                .collect();
            if sub.get_arguments().any(|arg| {
                arg.get_long() == Some("format")
                    && arg
                        .get_possible_values()
                        .iter()
                        .any(|v| v.get_name() == "json")
            }) {
                // `down` and `cancel` both produce CancelOutput.
                let stem = match name.as_str() {
                    "down" => "cancel",
                    "config" => "spec-config",
                    "inspect" => "spec-inspect",
                    other => other,
                };
                names.insert(stem.to_string());
                if sub.get_arguments().any(|arg| {
                    arg.get_long() == Some("format")
                        && arg
                            .get_possible_values()
                            .iter()
                            .any(|v| v.get_name() == "jsonl")
                }) {
                    names.insert(format!("{stem}-jsonl"));
                }
                for (command, flag, extra) in [
                    ("config", "variables", "vars"),
                    ("inspect", "dependencies", "dependencies"),
                    ("notebook", "dry-run", "notebook-dry-run"),
                    ("diff", "jobs", "diff-matrix"),
                    ("diff", "against-spec", "diff-spec"),
                ] {
                    if name == command && flags.contains(flag) {
                        names.insert(extra.to_string());
                    }
                }
            }
            discover(sub, &format!("{name}-"), names);
        }
    }

    // NDJSON diagnostics are shared across commands.
    let mut expected = BTreeSet::from(["diagnostic-notice".to_string()]);
    discover(&crate::cli::build_cli_command(), "", &mut expected);
    let commands = output_schema_commands();
    let actual: BTreeSet<_> = commands.iter().map(|name| name.to_string()).collect();
    assert_eq!(
        commands.len(),
        actual.len(),
        "duplicate schema registration"
    );
    assert_eq!(actual, expected);
    for command in commands {
        assert!(
            output_schema_json(command).is_some(),
            "no schema registered for {command}"
        );
    }
    assert!(output_schema_json("definitely-not-a-command").is_none());
}

/// Mechanical privacy guard between persisted `SubmissionRecord` and every
/// published CLI output schema: no generated output schema may embed
/// `SubmissionRecord` in `$defs` or expose private persisted fields
/// (`config_snapshot_yaml`, `command_override`, `cached_artifacts`, or
/// `artifact_export_dir` outside `context`'s `ContextRuntimePaths`).
#[test]
fn output_schemas_never_leak_private_submission_record_fields() {
    const ALWAYS_FORBIDDEN: &[&str] = &[
        "config_snapshot_yaml",
        "command_override",
        "cached_artifacts",
    ];

    fn walk_schema(
        command: &str,
        node: &serde_json::Value,
        path: &str,
        violations: &mut Vec<String>,
    ) {
        match node {
            serde_json::Value::Object(map) => {
                if let Some(ref_val) = map.get("$ref").and_then(serde_json::Value::as_str)
                    && (ref_val == "#/$defs/SubmissionRecord"
                        || ref_val.ends_with("/SubmissionRecord"))
                {
                    violations.push(format!(
                        "{command}: {path} references private SubmissionRecord via $ref '{ref_val}'"
                    ));
                }
                if let Some(props) = map.get("properties").and_then(serde_json::Value::as_object) {
                    for (prop_name, prop_schema) in props {
                        if ALWAYS_FORBIDDEN.contains(&prop_name.as_str()) {
                            violations.push(format!(
                                "{command}: {path}.properties exposes private SubmissionRecord field '{prop_name}'"
                            ));
                        }
                        if prop_name == "artifact_export_dir"
                            && !(command == "context" && path == "$.$defs.ContextRuntimePaths")
                        {
                            violations.push(format!(
                                "{command}: {path}.properties exposes private SubmissionRecord field 'artifact_export_dir'"
                            ));
                        }
                        walk_schema(
                            command,
                            prop_schema,
                            &format!("{path}.properties.{prop_name}"),
                            violations,
                        );
                    }
                }
                for (key, value) in map {
                    if key == "properties" {
                        continue;
                    }
                    walk_schema(command, value, &format!("{path}.{key}"), violations);
                }
            }
            serde_json::Value::Array(items) => {
                for (idx, item) in items.iter().enumerate() {
                    walk_schema(command, item, &format!("{path}[{idx}]"), violations);
                }
            }
            _ => {}
        }
    }

    let mut violations = Vec::new();
    for command in output_schema_commands() {
        let raw = output_schema_json(command).expect("registered command has schema");
        let schema: serde_json::Value = serde_json::from_str(&raw).expect("valid schema JSON");
        if let Some(defs) = schema.get("$defs").and_then(serde_json::Value::as_object) {
            if defs.contains_key("SubmissionRecord") {
                violations.push(format!("{command}: $defs defines private SubmissionRecord"));
            }
            if let Some(public_sub) = defs
                .get("PublicSubmission")
                .and_then(|v| v.get("properties"))
                .and_then(serde_json::Value::as_object)
            {
                for private_field in [
                    "config_snapshot_yaml",
                    "command_override",
                    "artifact_export_dir",
                    "cached_artifacts",
                ] {
                    if public_sub.contains_key(private_field) {
                        violations.push(format!(
                            "{command}: PublicSubmission exposes private field '{private_field}'"
                        ));
                    }
                }
            }
        }
        walk_schema(command, &schema, "$", &mut violations);
    }

    assert!(
        violations.is_empty(),
        "output schemas leaked private SubmissionRecord types or fields:\n{}",
        violations.join("\n")
    );
}

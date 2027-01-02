//! Promotion of interactive notebook sessions into reusable Compose specs
//! (`notebook promote`).

use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use crate::cli::NotebookCommands;
use crate::domain::is_ascii_identifier;
use crate::job::repository::{SubmissionKind, SubmissionRecord};
use anyhow::{Context, Result, bail};
use serde_norway::{Mapping, Value};

const NOTEBOOK_CONTAINER_DIR: &str = "/hpc-compose/notebook-promote";
const REQUIREMENTS_CONTAINER_PATH: &str = "/hpc-compose/prepare/requirements.txt";

#[derive(Debug, Clone)]
struct PromoteArgs {
    pub(crate) notebook: PathBuf,
    pub(crate) record: Option<PathBuf>,
    pub(crate) output: Option<PathBuf>,
    pub(crate) force: bool,
    pub(crate) image: Option<String>,
    pub(crate) volumes: Vec<String>,
    pub(crate) working_dir: Option<String>,
    pub(crate) requirements: Option<PathBuf>,
    pub(crate) prepare_commands: Vec<String>,
    pub(crate) params: Vec<String>,
}

pub(crate) fn run(command: NotebookCommands, quiet: bool) -> Result<()> {
    match command {
        NotebookCommands::Promote {
            notebook,
            record,
            output,
            force,
            image,
            volumes,
            working_dir,
            requirements,
            prepare_commands,
            params,
        } => promote(
            PromoteArgs {
                notebook,
                record,
                output,
                force,
                image,
                volumes,
                working_dir,
                requirements,
                prepare_commands,
                params,
            },
            quiet,
        ),
    }
}

fn promote(args: PromoteArgs, quiet: bool) -> Result<()> {
    let notebook = crate::path_util::absolute_path_cwd(&args.notebook)
        .with_context(|| format!("failed to resolve {}", args.notebook.display()))?;
    if !notebook.is_file() {
        bail!(
            "notebook {} does not exist or is not a file",
            notebook.display()
        );
    }
    let output = args
        .output
        .clone()
        .unwrap_or_else(|| default_output_path(&args.notebook));
    let record_path = args
        .record
        .clone()
        .unwrap_or_else(default_latest_record_path);
    let record_path = crate::path_util::absolute_path_cwd(&record_path)
        .with_context(|| format!("failed to resolve {}", record_path.display()))?;
    let record = read_notebook_record(&record_path)?;
    let params = parse_params(&args.params)?;
    let notebook_scan = scan_notebook_installs(&notebook)?;

    let build = build_promoted_yaml(&record, &args, &notebook, &params)?;
    let written = write_promoted_yaml(&output, &build.yaml, args.force)?;

    if !quiet {
        for warning in notebook_scan.iter().chain(build.warnings.iter()) {
            crate::diagnostics::warn(warning);
        }
        println!("promoted notebook batch spec: {}", written.display());
        println!("record: {}", record_path.display());
        println!("next: hpc-compose plan -f {}", written.display());
    }
    Ok(())
}

struct PromoteBuild {
    yaml: String,
    warnings: Vec<String>,
}

fn write_promoted_yaml(output: &Path, rendered: &str, force: bool) -> Result<PathBuf> {
    let output = crate::path_util::absolute_path_cwd(output)?;
    if output.exists() && !force {
        bail!(
            "refusing to overwrite {}; choose another --output path, or pass --force only if you intend to replace the existing file",
            output.display()
        );
    }
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    crate::secure_io::write_atomic_preserving_mode(&output, rendered.as_bytes(), false)
        .with_context(|| format!("failed to write {}", output.display()))?;
    Ok(output)
}

fn build_promoted_yaml(
    record: &SubmissionRecord,
    args: &PromoteArgs,
    notebook: &Path,
    params: &[(String, String)],
) -> Result<PromoteBuild> {
    let mut warnings = Vec::new();
    let mut root = if let Some(snapshot) = record.config_snapshot_yaml.as_deref() {
        crate::spec::parse_upgraded_snapshot_yaml(snapshot)
            .context("failed to parse config_snapshot_yaml from notebook record")?
    } else {
        warnings.push(
            "notebook record has no config_snapshot_yaml; generated spec uses persisted record fields and explicit promote overrides only".to_string(),
        );
        minimal_root(record, args, notebook)?
    };
    let root_map = root
        .as_mapping_mut()
        .context("notebook record config_snapshot_yaml must be a YAML mapping")?;

    let service_name = select_or_create_service(root_map, record)?;
    let service = service_mapping_mut(root_map, &service_name)?;

    if let Some(image) = nonempty_opt(args.image.as_deref()) {
        service.insert(key("image"), Value::String(image.to_string()));
    } else if !service.contains_key(key("image")) {
        if let Some(image) = inferred_image(record, &service_name) {
            service.insert(key("image"), Value::String(image));
        } else {
            bail!(
                "record {} lacks config_snapshot_yaml with a service image and provenance does not include image_refs.{service_name}; pass --image",
                record.job_id
            );
        }
    }

    let command = papermill_command(notebook, params)?;
    service.insert(key("command"), string_sequence(command));
    service.remove(key("readiness"));
    service.remove(key("healthcheck"));

    let notebook_mount = notebook_mount(notebook)?;
    append_string_sequence(service, "volumes", [notebook_mount]);
    append_string_sequence(service, "volumes", args.volumes.iter().cloned());
    if let Some(working_dir) = nonempty_opt(args.working_dir.as_deref()) {
        service.insert(key("working_dir"), Value::String(working_dir.to_string()));
    } else if !service.contains_key(key("working_dir")) {
        service.insert(
            key("working_dir"),
            Value::String(NOTEBOOK_CONTAINER_DIR.to_string()),
        );
    }

    let existing_prepare_commands = existing_prepare_commands(service);
    let (prepare_commands, prepare_mounts) =
        promoted_prepare(args, &existing_prepare_commands, &mut warnings)?;
    append_prepare(service, prepare_commands, prepare_mounts)?;

    let yaml =
        serde_norway::to_string(&root).context("failed to serialize promoted compose YAML")?;
    Ok(PromoteBuild { yaml, warnings })
}

fn read_notebook_record(path: &Path) -> Result<SubmissionRecord> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read notebook record {}", path.display()))?;
    let record: SubmissionRecord = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse notebook record {}", path.display()))?;
    if record.kind != SubmissionKind::Notebook {
        bail!(
            "record {} has kind {:?}, expected notebook",
            path.display(),
            record.kind
        );
    }
    Ok(record)
}

fn minimal_root(record: &SubmissionRecord, args: &PromoteArgs, notebook: &Path) -> Result<Value> {
    let name = promoted_name(notebook);
    let service_name = record
        .service_name
        .clone()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| "notebook".to_string());
    let image = nonempty_opt(args.image.as_deref())
        .map(str::to_string)
        .or_else(|| inferred_image(record, &service_name))
        .with_context(|| {
            format!(
                "notebook record {} has no config_snapshot_yaml and no recoverable image; pass --image",
                record.job_id
            )
        })?;

    let mut slurm = Mapping::new();
    slurm.insert(key("job_name"), Value::String(name.clone()));
    if let Some(walltime) = &record.requested_walltime {
        slurm.insert(key("time"), Value::String(walltime.original.clone()));
    }

    let mut service = Mapping::new();
    service.insert(key("image"), Value::String(image));
    service.insert(
        key("working_dir"),
        Value::String(NOTEBOOK_CONTAINER_DIR.to_string()),
    );

    let mut services = Mapping::new();
    services.insert(Value::String(service_name), Value::Mapping(service));

    let mut root = Mapping::new();
    root.insert(key("name"), Value::String(name));
    root.insert(key("slurm"), Value::Mapping(slurm));
    root.insert(key("services"), Value::Mapping(services));
    Ok(Value::Mapping(root))
}

fn select_or_create_service(root: &mut Mapping, record: &SubmissionRecord) -> Result<String> {
    let services = root
        .entry(key("services"))
        .or_insert_with(|| Value::Mapping(Mapping::new()))
        .as_mapping_mut()
        .context("promoted compose services must be a mapping")?;
    let recorded = record
        .service_name
        .as_deref()
        .filter(|name| !name.trim().is_empty());
    if let Some(name) = recorded
        && services.contains_key(key(name))
    {
        return Ok(name.to_string());
    }
    if services.contains_key(key("notebook")) {
        return Ok("notebook".to_string());
    }
    if let Some(name) = services.keys().find_map(Value::as_str) {
        return Ok(name.to_string());
    }
    let name = recorded.unwrap_or("notebook").to_string();
    services.insert(Value::String(name.clone()), Value::Mapping(Mapping::new()));
    Ok(name)
}

fn service_mapping_mut<'a>(root: &'a mut Mapping, service_name: &str) -> Result<&'a mut Mapping> {
    let services = root
        .get_mut(key("services"))
        .and_then(Value::as_mapping_mut)
        .context("promoted compose services must be a mapping")?;
    let service = services
        .entry(Value::String(service_name.to_string()))
        .or_insert_with(|| Value::Mapping(Mapping::new()));
    if !service.is_mapping() {
        *service = Value::Mapping(Mapping::new());
    }
    service
        .as_mapping_mut()
        .context("promoted compose service must be a mapping")
}

fn papermill_command(notebook: &Path, params: &[(String, String)]) -> Result<Vec<String>> {
    let input_name = notebook
        .file_name()
        .and_then(|name| name.to_str())
        .context("notebook path must have a UTF-8 file name")?;
    let stem = notebook
        .file_stem()
        .and_then(|name| name.to_str())
        .context("notebook path must have a UTF-8 stem")?;
    let mut command = vec![
        "python".to_string(),
        "-m".to_string(),
        "papermill".to_string(),
        format!("{NOTEBOOK_CONTAINER_DIR}/{input_name}"),
        format!("{NOTEBOOK_CONTAINER_DIR}/{stem}.promoted.ipynb"),
    ];
    for (name, default) in params {
        command.push("-p".to_string());
        command.push(name.clone());
        command.push(format!("${{{name}:-{default}}}"));
    }
    Ok(command)
}

fn parse_params(params: &[String]) -> Result<Vec<(String, String)>> {
    let mut parsed = Vec::new();
    let mut seen = BTreeSet::new();
    for raw in params {
        let Some((name, default)) = raw.split_once('=') else {
            bail!("--param entries must use NAME=DEFAULT syntax, got '{raw}'");
        };
        validate_param_name(name)?;
        if !seen.insert(name.to_string()) {
            bail!("duplicate --param name '{name}'");
        }
        parsed.push((name.to_string(), default.to_string()));
    }
    Ok(parsed)
}

fn validate_param_name(name: &str) -> Result<()> {
    if name.is_empty() {
        bail!("--param name must not be empty");
    }
    if !is_ascii_identifier(name) {
        bail!("--param name '{name}' must match [A-Za-z_][A-Za-z0-9_]*");
    }
    Ok(())
}

fn promoted_prepare(
    args: &PromoteArgs,
    existing_commands: &[String],
    warnings: &mut Vec<String>,
) -> Result<(Vec<String>, Vec<String>)> {
    let mut commands = Vec::new();
    let mut mounts = Vec::new();
    let mut papermill_handled = existing_commands
        .iter()
        .chain(args.prepare_commands.iter())
        .any(|command| command.to_ascii_lowercase().contains("papermill"));

    if let Some(requirements) = &args.requirements {
        let requirements = crate::path_util::absolute_path_cwd(requirements)
            .with_context(|| format!("failed to resolve {}", requirements.display()))?;
        if !requirements.is_file() {
            bail!(
                "requirements file {} does not exist or is not a file",
                requirements.display()
            );
        }
        let raw = fs::read_to_string(&requirements)
            .with_context(|| format!("failed to read {}", requirements.display()))?;
        papermill_handled |= requirements_mentions_papermill(&raw);
        mounts.push(format!(
            "{}:{REQUIREMENTS_CONTAINER_PATH}:ro",
            requirements.display()
        ));
        commands.push(format!(
            "pip install --no-cache-dir -r {REQUIREMENTS_CONTAINER_PATH}"
        ));
    }
    commands.extend(args.prepare_commands.iter().cloned());
    if !papermill_handled {
        commands.push("pip install --no-cache-dir papermill".to_string());
    } else if args.requirements.is_none()
        && args
            .prepare_commands
            .iter()
            .any(|command| command.to_ascii_lowercase().contains("papermill"))
    {
        warnings.push("papermill install is assumed from --prepare-command".to_string());
    }
    Ok((commands, mounts))
}

fn append_prepare(service: &mut Mapping, commands: Vec<String>, mounts: Vec<String>) -> Result<()> {
    let prepare = service
        .entry(key("prepare"))
        .or_insert_with(|| Value::Mapping(Mapping::new()))
        .as_mapping_mut()
        .context("service prepare must be a mapping")?;
    append_string_sequence(prepare, "commands", commands);
    append_string_sequence(prepare, "mounts", mounts);
    Ok(())
}

fn existing_prepare_commands(service: &Mapping) -> Vec<String> {
    service
        .get(key("prepare"))
        .and_then(Value::as_mapping)
        .and_then(|prepare| prepare.get(key("commands")))
        .and_then(Value::as_sequence)
        .map(|commands| {
            commands
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn append_string_sequence<I>(mapping: &mut Mapping, field: &str, values: I)
where
    I: IntoIterator<Item = String>,
{
    let values = values.into_iter().collect::<Vec<_>>();
    if values.is_empty() {
        return;
    }
    let entry = mapping
        .entry(key(field))
        .or_insert_with(|| Value::Sequence(Vec::new()));
    if !entry.is_sequence() {
        *entry = Value::Sequence(Vec::new());
    }
    if let Some(sequence) = entry.as_sequence_mut() {
        sequence.extend(values.into_iter().map(Value::String));
    }
}

fn string_sequence(values: Vec<String>) -> Value {
    Value::Sequence(values.into_iter().map(Value::String).collect())
}

fn notebook_mount(notebook: &Path) -> Result<String> {
    let parent = notebook
        .parent()
        .context("notebook path must have a parent directory")?;
    Ok(format!("{}:{NOTEBOOK_CONTAINER_DIR}", parent.display()))
}

fn inferred_image(record: &SubmissionRecord, service_name: &str) -> Option<String> {
    let provenance = record.provenance.as_ref()?;
    provenance
        .image_refs
        .get(service_name)
        .cloned()
        .or_else(|| {
            (provenance.image_refs.len() == 1)
                .then(|| provenance.image_refs.values().next().cloned())
                .flatten()
        })
}

fn scan_notebook_installs(notebook: &Path) -> Result<Vec<String>> {
    let raw = fs::read_to_string(notebook)
        .with_context(|| format!("failed to read notebook {}", notebook.display()))?;
    let lower = raw.to_ascii_lowercase();
    let patterns = [
        "%pip install",
        "!pip install",
        "conda install",
        "mamba install",
    ];
    let matches = patterns
        .iter()
        .filter(|pattern| lower.contains(**pattern))
        .copied()
        .collect::<Vec<_>>();
    if matches.is_empty() {
        Ok(Vec::new())
    } else {
        Ok(vec![format!(
            "notebook contains ad-hoc install cell(s): {}; promote dependencies with --requirements or --prepare-command",
            matches.join(", ")
        )])
    }
}

fn requirements_mentions_papermill(raw: &str) -> bool {
    raw.lines().any(|line| {
        let trimmed = line.trim();
        !trimmed.starts_with('#')
            && trimmed
                .to_ascii_lowercase()
                .split(['=', '<', '>', '~', '!', '[', ';', ' '])
                .next()
                == Some("papermill")
    })
}

fn default_latest_record_path() -> PathBuf {
    env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join(crate::tracked_paths::METADATA_DIR_NAME)
        .join(crate::tracked_paths::NOTEBOOK_LATEST_RECORD_FILE_NAME)
}

fn default_output_path(notebook: &Path) -> PathBuf {
    let stem = notebook
        .file_stem()
        .and_then(|name| name.to_str())
        .filter(|stem| !stem.is_empty())
        .unwrap_or("notebook");
    PathBuf::from(format!("{stem}.promoted.yaml"))
}

fn promoted_name(notebook: &Path) -> String {
    let stem = notebook
        .file_stem()
        .and_then(|name| name.to_str())
        .filter(|stem| !stem.is_empty())
        .unwrap_or("notebook");
    format!("{stem}-promoted")
}

fn nonempty_opt(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn key(name: &str) -> Value {
    Value::String(name.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ascii_identifier_policy_preserves_notebook_param_diagnostics() {
        for &(name, expected_valid) in crate::domain::ASCII_IDENTIFIER_NAME_CASES {
            let result = validate_param_name(name);
            if expected_valid {
                result.unwrap_or_else(|error| panic!("name {name:?} should be valid: {error}"));
            } else {
                let expected = if name.is_empty() {
                    "--param name must not be empty".to_string()
                } else {
                    format!("--param name '{name}' must match [A-Za-z_][A-Za-z0-9_]*")
                };
                assert_eq!(
                    result
                        .expect_err("invalid notebook parameter name")
                        .to_string(),
                    expected,
                    "name {name:?}"
                );
            }
        }
    }

    #[test]
    fn requirements_mentions_papermill_accepts_common_pins() {
        assert!(requirements_mentions_papermill("papermill==2.5\n"));
        assert!(requirements_mentions_papermill("papermill[all]>=2\n"));
        assert!(!requirements_mentions_papermill("# papermill\n"));
        assert!(!requirements_mentions_papermill("some-papermill-helper\n"));
    }

    fn sample_notebook_record(kind: SubmissionKind) -> SubmissionRecord {
        SubmissionRecord {
            schema_version: 3,
            backend: crate::job::repository::SubmissionBackend::Slurm,
            kind,
            job_id: "7001".to_string(),
            submitted_at: 1,
            compose_file: PathBuf::from("notebook.yaml"),
            overlay_files: Vec::new(),
            submit_dir: PathBuf::from("/work"),
            script_path: PathBuf::from("notebook.sbatch"),
            cache_dir: PathBuf::from("/work/cache"),
            runtime_root: None,
            batch_log: PathBuf::from("slurm-7001.out"),
            batch_log_managed: false,
            service_logs: std::collections::BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: Some("notebook".to_string()),
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        }
    }

    fn base_promote_args(notebook: PathBuf) -> PromoteArgs {
        PromoteArgs {
            notebook,
            record: None,
            output: None,
            force: false,
            image: None,
            volumes: Vec::new(),
            working_dir: None,
            requirements: None,
            prepare_commands: Vec::new(),
            params: Vec::new(),
        }
    }

    #[test]
    fn read_notebook_record_rejects_missing_corrupt_and_non_notebook_records() {
        let temp = tempfile::tempdir().unwrap();
        let missing = temp.path().join("missing.json");
        assert!(
            read_notebook_record(&missing)
                .expect_err("missing record")
                .to_string()
                .contains("failed to read notebook record")
        );

        let corrupt = temp.path().join("corrupt.json");
        fs::write(&corrupt, "{not json").unwrap();
        assert!(
            read_notebook_record(&corrupt)
                .expect_err("corrupt record")
                .to_string()
                .contains("failed to parse notebook record")
        );

        let main_rec = temp.path().join("main.json");
        let rec = sample_notebook_record(SubmissionKind::Main);
        fs::write(&main_rec, serde_json::to_string(&rec).unwrap()).unwrap();
        let err = read_notebook_record(&main_rec).expect_err("wrong kind");
        assert!(err.to_string().contains("expected notebook"), "{err:#}");
    }

    #[test]
    fn select_or_create_service_and_mapping_helpers_cover_fallbacks() {
        let mut record = sample_notebook_record(SubmissionKind::Notebook);
        record.service_name = Some("custom".to_string());

        // Fallback to existing "notebook" when recorded service is absent.
        let mut root = Mapping::new();
        let mut services = Mapping::new();
        services.insert(key("notebook"), Value::Mapping(Mapping::new()));
        root.insert(key("services"), Value::Mapping(services));
        assert_eq!(
            select_or_create_service(&mut root, &record).unwrap(),
            "notebook"
        );

        // Fallback to first existing service when neither recorded nor "notebook" exists.
        let mut root_other = Mapping::new();
        let mut services_other = Mapping::new();
        services_other.insert(key("trainer"), Value::Mapping(Mapping::new()));
        root_other.insert(key("services"), Value::Mapping(services_other));
        assert_eq!(
            select_or_create_service(&mut root_other, &record).unwrap(),
            "trainer"
        );

        // Creates services mapping and entry when empty.
        let mut empty_root = Mapping::new();
        assert_eq!(
            select_or_create_service(&mut empty_root, &record).unwrap(),
            "custom"
        );

        // service_mapping_mut replaces non-mapping service entries and creates missing ones.
        let services_map = empty_root
            .get_mut(key("services"))
            .and_then(Value::as_mapping_mut)
            .unwrap();
        services_map.insert(key("broken"), Value::String("not-a-map".to_string()));
        let svc = service_mapping_mut(&mut empty_root, "broken").unwrap();
        assert!(svc.is_empty());
        let created = service_mapping_mut(&mut empty_root, "fresh").unwrap();
        assert!(created.is_empty());

        // append_string_sequence replaces non-sequence field and existing_prepare_commands reads them.
        created.insert(key("volumes"), Value::String("scalar".to_string()));
        append_string_sequence(created, "volumes", ["a:b".to_string()]);
        assert_eq!(
            created
                .get(key("volumes"))
                .and_then(Value::as_sequence)
                .map(Vec::len),
            Some(1)
        );
        append_prepare(created, vec!["pip install scipy".to_string()], Vec::new()).unwrap();
        assert_eq!(
            existing_prepare_commands(created),
            vec!["pip install scipy".to_string()]
        );
    }

    #[test]
    fn build_promoted_yaml_handles_image_working_dir_provenance_and_errors() {
        let temp = tempfile::tempdir().unwrap();
        let notebook = temp.path().join("analysis.ipynb");
        fs::write(&notebook, "{}").unwrap();

        // Snapshot without image and no provenance -> clear error.
        let mut record = sample_notebook_record(SubmissionKind::Notebook);
        record.config_snapshot_yaml = Some("services:\n  notebook: {}\n".to_string());
        let args = base_promote_args(notebook.clone());
        let err = build_promoted_yaml(&record, &args, &notebook, &[])
            .err()
            .expect("missing image");
        assert!(err.to_string().contains("pass --image"), "{err:#}");

        // Snapshot without image, recovered from single provenance.image_refs entry under another key.
        let mut image_refs = std::collections::BTreeMap::new();
        image_refs.insert("other".to_string(), "python:3.12".to_string());
        record.provenance = Some(crate::job::repository::JobProvenance {
            tool_version: "0.5.4".to_string(),
            git: None,
            image_refs,
            image_digests: std::collections::BTreeMap::new(),
            staged_inputs: std::collections::BTreeMap::new(),
            source_content_hash: None,
            service_wraps: std::collections::BTreeMap::new(),
        });
        let built = build_promoted_yaml(&record, &args, &notebook, &[]).unwrap();
        assert!(built.yaml.contains("python:3.12"));

        // Explicit --image and --working-dir override snapshot values.
        let mut override_args = base_promote_args(notebook.clone());
        override_args.image = Some("pytorch/pytorch:2.4".to_string());
        override_args.working_dir = Some("/workspace".to_string());
        let built = build_promoted_yaml(&record, &override_args, &notebook, &[]).unwrap();
        assert!(built.yaml.contains("pytorch/pytorch:2.4"));
        assert!(built.yaml.contains("/workspace"));

        // No snapshot and no image -> minimal_root fails cleanly; with no service_name defaults to "notebook".
        let mut bare_record = sample_notebook_record(SubmissionKind::Notebook);
        bare_record.service_name = None;
        let err = build_promoted_yaml(&bare_record, &args, &notebook, &[])
            .err()
            .expect("bare record without image");
        assert!(err.to_string().contains("no recoverable image"), "{err:#}");

        // With image and no snapshot, minimal_root succeeds and warns.
        let built = build_promoted_yaml(&bare_record, &override_args, &notebook, &[]).unwrap();
        assert!(!built.warnings.is_empty());
        assert!(built.yaml.contains("notebook:"));
    }

    #[test]
    fn promoted_prepare_params_promote_and_write_cover_edge_errors() {
        let temp = tempfile::tempdir().unwrap();
        let notebook = temp.path().join("exp.ipynb");
        fs::write(&notebook, "{}").unwrap();

        // parse_params validation errors
        assert!(
            parse_params(&["NO_EQUALS".to_string()])
                .expect_err("missing =")
                .to_string()
                .contains("NAME=DEFAULT")
        );
        assert!(
            parse_params(&["LR=0.1".to_string(), "LR=0.2".to_string()])
                .expect_err("duplicate")
                .to_string()
                .contains("duplicate --param")
        );

        // promoted_prepare: missing requirements file
        let mut args = base_promote_args(notebook.clone());
        args.requirements = Some(temp.path().join("missing-req.txt"));
        let mut warnings = Vec::new();
        assert!(
            promoted_prepare(&args, &[], &mut warnings)
                .expect_err("missing requirements")
                .to_string()
                .contains("does not exist")
        );

        // promoted_prepare: papermill installed via --prepare-command warns and skips auto-install
        args.requirements = None;
        args.prepare_commands = vec!["pip install papermill==2.6".to_string()];
        let (cmds, mounts) = promoted_prepare(&args, &[], &mut warnings).unwrap();
        assert_eq!(cmds, vec!["pip install papermill==2.6".to_string()]);
        assert!(mounts.is_empty());
        assert!(
            warnings
                .iter()
                .any(|w| w.contains("papermill install is assumed"))
        );

        // write_promoted_yaml refuses overwrite without force
        let out_file = temp.path().join("existing.yaml");
        fs::write(&out_file, "old").unwrap();
        assert!(
            write_promoted_yaml(&out_file, "new", false)
                .expect_err("refuse overwrite")
                .to_string()
                .contains("refusing to overwrite")
        );
        write_promoted_yaml(&out_file, "new", true).expect("force overwrite");
        assert_eq!(fs::read_to_string(&out_file).unwrap(), "new");

        // promote rejects missing notebook; scan_notebook_installs rejects missing file
        let missing_nb = temp.path().join("nope.ipynb");
        assert!(
            promote(base_promote_args(missing_nb.clone()), true)
                .expect_err("missing notebook")
                .to_string()
                .contains("does not exist")
        );
        assert!(
            scan_notebook_installs(&missing_nb)
                .expect_err("missing notebook read")
                .to_string()
                .contains("failed to read notebook")
        );
    }
}

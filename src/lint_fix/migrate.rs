//! v1 (`v0.4.x`) to v2 (`v0.5.0+`) compose spec migration, atomic writes, and `.sbatch` equivalence verification.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::planner::{PlanOptions, build_plan_with_options};
use crate::render::{RenderOptions, render_script_with_options};
use crate::runtime_plan::build_runtime_plan;
use crate::spec::{
    ComposeSpec, DurationPathSegment, DurationSiblingGuard, ResourceProfile, V1_DURATION_RENAMES,
    contains_interpolation_reference, upgrade_v1_authoring_yaml_value, visit_duration_mappings_mut,
};

use super::yaml_scan::{
    block_has_sibling_value, count_non_header_comments_and_anchors, extract_leading_comments,
    indent_of, is_blank_or_comment, line_opens_block_scalar, mapping_key_parts,
    quote_sexagesimal_time_lines, split_trailing_comment,
};

/// Summary of one file examined by `hpc-compose lint --migrate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub(crate) struct MigratedFileSummary {
    /// Path to the compose file.
    pub path: PathBuf,
    /// `true` when the file required v1 -> v2 changes.
    pub changed: bool,
    /// Unified diff (populated under `--dry-run` or when changed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<String>,
    /// Advisory migration notes (for example skipped `command -> script` rewrites).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// Collects all files in an ordered `-f` stack plus any referenced relative or
/// absolute `extends:` targets in deterministic order without cycles.
///
/// # Errors
///
/// Returns an error if any root file cannot be read.
pub(crate) fn collect_migration_files(root_files: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut ordered = Vec::new();
    let mut visited = BTreeSet::new();

    fn visit(
        path: &Path,
        ordered: &mut Vec<PathBuf>,
        visited: &mut BTreeSet<PathBuf>,
    ) -> Result<()> {
        let key = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        if !visited.insert(key) {
            return Ok(());
        }
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read compose file {}", path.display()))?;
        if let Ok(doc) = serde_norway::from_str::<serde_norway::Value>(&raw)
            && let Some(root) = doc.as_mapping()
        {
            if let Some(ext) = root.get("extends").and_then(serde_norway::Value::as_str) {
                let target = resolve_relative_extends(path, ext);
                if target.exists() {
                    visit(&target, ordered, visited)?;
                }
            }
            for collection in ["services", "steps"] {
                if let Some(svcs) = root
                    .get(collection)
                    .and_then(serde_norway::Value::as_mapping)
                {
                    for svc in svcs.values() {
                        if let Some(ext) = svc.get("extends") {
                            let file_opt = if let Some(s) = ext.as_str() {
                                (s.ends_with(".yaml")
                                    || s.ends_with(".yml")
                                    || s.contains('/')
                                    || s.contains('\\'))
                                .then_some(s)
                            } else {
                                ext.get("file").and_then(serde_norway::Value::as_str)
                            };
                            if let Some(file) = file_opt {
                                let target = resolve_relative_extends(path, file);
                                if target.exists() {
                                    visit(&target, ordered, visited)?;
                                }
                            }
                        }
                    }
                }
            }
        }
        ordered.push(path.to_path_buf());
        Ok(())
    }

    for file in root_files {
        visit(file, &mut ordered, &mut visited)?;
    }
    Ok(ordered)
}

pub(super) fn resolve_relative_extends(current: &Path, raw: &str) -> PathBuf {
    let p = Path::new(raw);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        current.parent().unwrap_or_else(|| Path::new(".")).join(p)
    }
}

/// Detailed result of migrating a v1 (`v0.4.x`) compose YAML document to v2.
#[derive(Debug, Clone)]
pub(crate) struct MigrationOutcome {
    /// Migrated YAML text (or original when unchanged).
    pub(crate) text: String,
    /// `true` when the file required v1 -> v2 changes.
    pub(crate) changed: bool,
    /// Advisory migration notes (skipped `command -> script`, lost comments/anchors, etc.).
    pub(crate) notes: Vec<String>,
    /// `true` when the AST fallback dropped non-header comments or YAML anchors.
    pub(crate) lost_comments_or_anchors: bool,
}

/// One planned v1 -> v2 file migration ready to be written atomically.
#[derive(Debug, Clone)]
pub(crate) struct PlannedMigrationWrite {
    /// Destination compose YAML path.
    pub(crate) path: PathBuf,
    /// Exact file contents observed when the migration was planned.
    pub(crate) original: String,
    /// Computed v1 -> v2 migration result.
    pub(crate) outcome: MigrationOutcome,
}

/// Planning context required to verify byte-identical rendered `.sbatch`
/// scripts across a v1 -> v2 migration.
pub(crate) struct MigrationEquivalenceContext<'a> {
    /// Resolved default cache directory for planning.
    pub(crate) cache_dir: &'a Path,
    /// Active interpolation variables for loading specs.
    pub(crate) interpolation_vars: &'a BTreeMap<String, String>,
    /// Active resource profiles from settings.
    pub(crate) resource_profiles: &'a BTreeMap<String, ResourceProfile>,
}

/// Returns the sibling `.v1.bak` backup path used before a lossy v1 -> v2 write.
#[must_use]
pub(crate) fn backup_path_for_v1_migration(path: &Path) -> PathBuf {
    let mut bak_os = path.as_os_str().to_os_string();
    bak_os.push(".v1.bak");
    PathBuf::from(bak_os)
}

fn rollback_migration_writes(written_files: &[(&Path, &str)], created_backups: &[PathBuf]) {
    for &(path, original) in written_files.iter().rev() {
        let _ = crate::secure_io::write_atomic_preserving_mode(path, original.as_bytes(), false);
    }
    for backup in created_backups.iter().rev() {
        let _ = fs::remove_file(backup);
    }
}

/// Applies planned v1 -> v2 migration writes atomically across all changed
/// files, re-verifying original bytes before writing, creating `.v1.bak`
/// backups exclusively matching the source file's mode, and rolling back all
/// prior writes if any file fails.
///
/// # Errors
///
/// Returns an error if any changed file was modified on disk since planning, if
/// a `.v1.bak` backup already exists for a lossy migration, or if writing fails.
pub(crate) fn apply_migration_writes(
    planned_writes: &[PlannedMigrationWrite],
) -> Result<Vec<Option<PathBuf>>> {
    // Re-verify every changed file on disk matches the bytes we planned from.
    for entry in planned_writes {
        if !entry.outcome.changed {
            continue;
        }
        let current = fs::read(&entry.path).with_context(|| {
            format!(
                "failed to re-read {} before applying lint --migrate",
                entry.path.display()
            )
        })?;
        if current != entry.original.as_bytes() {
            bail!(
                "{} changed on disk while planning lint --migrate; aborting without modifying files",
                entry.path.display()
            );
        }
    }

    let mut written_files: Vec<(&Path, &str)> = Vec::new();
    let mut created_backups: Vec<PathBuf> = Vec::new();
    let mut backups_by_file: Vec<Option<PathBuf>> = Vec::with_capacity(planned_writes.len());

    for entry in planned_writes {
        if !entry.outcome.changed {
            backups_by_file.push(None);
            continue;
        }
        let backup_path = if entry.outcome.lost_comments_or_anchors {
            let backup_path = backup_path_for_v1_migration(&entry.path);
            if let Err(err) = crate::secure_io::write_new_file_matching_source_mode(
                entry.path.as_path(),
                backup_path.as_path(),
                entry.original.as_bytes(),
            ) {
                rollback_migration_writes(&written_files, &created_backups);
                if err.kind() == std::io::ErrorKind::AlreadyExists {
                    bail!(
                        "refusing to overwrite existing v1 backup {} before lossy migration; move or remove it and retry",
                        backup_path.display()
                    );
                }
                return Err(err).with_context(|| {
                    format!(
                        "failed to write v1 backup before lossy migration to {}",
                        backup_path.display()
                    )
                });
            }
            created_backups.push(backup_path.clone());
            Some(backup_path)
        } else {
            None
        };

        if let Err(err) = crate::secure_io::write_atomic_preserving_mode(
            &entry.path,
            entry.outcome.text.as_bytes(),
            false,
        ) {
            rollback_migration_writes(&written_files, &created_backups);
            return Err(err).with_context(|| {
                format!("failed to write migrated spec to {}", entry.path.display())
            });
        }
        written_files.push((entry.path.as_path(), entry.original.as_str()));
        backups_by_file.push(backup_path);
    }

    Ok(backups_by_file)
}

/// Mandatory byte-equality safety gate for `lint --migrate`: for any
/// standalone complete spec (not an overlay fragment or unresolved `extends`
/// file), renders the `.sbatch` script from both the pre-migration v1 AST and
/// the migrated v2 YAML text and refuses to proceed if a single byte differs.
///
/// # Errors
///
/// Returns an error if the pre-migration YAML fails to parse, if the migrated
/// v2 YAML fails validation/rendering, or if the rendered `.sbatch` scripts differ.
pub(crate) fn verify_migrated_sbatch_equivalence(
    path: &Path,
    original_v1: &str,
    migrated_v2: &str,
    ctx: &MigrationEquivalenceContext<'_>,
) -> Result<()> {
    let mut pre_value: serde_norway::Value =
        serde_norway::from_str(original_v1).context("parse pre-migration YAML")?;
    let Some(root) = pre_value.as_mapping() else {
        return Ok(());
    };
    // Skip partial overlay fragments (no services/steps) or files referencing
    // external `extends:` that may still be v1 on disk before the full stack
    // is written.
    let has_services = root.contains_key("services") || root.contains_key("steps");
    let has_extends = root.contains_key("extends")
        || root
            .get("services")
            .or_else(|| root.get("steps"))
            .and_then(serde_norway::Value::as_mapping)
            .is_some_and(|svcs| {
                svcs.values()
                    .any(|s| s.as_mapping().is_some_and(|m| m.contains_key("extends")))
            });
    if !has_services || has_extends {
        return Ok(());
    }

    let _ = upgrade_v1_authoring_yaml_value(&mut pre_value)?;
    let pre_yaml = serde_norway::to_string(&pre_value)?;

    let render_from_str = |yaml: &str| -> Result<String> {
        let spec =
            ComposeSpec::load_with_interpolation_vars_from_str(path, yaml, ctx.interpolation_vars)?;
        let plan = build_plan_with_options(
            path,
            spec,
            PlanOptions {
                cache_dir_default: Some(ctx.cache_dir.to_path_buf()),
                resource_profiles: ctx.resource_profiles.clone(),
                allow_missing_spec_path: true,
                ..PlanOptions::default()
            },
        )?;
        let runtime_plan = build_runtime_plan(&plan);
        render_script_with_options(&runtime_plan, &RenderOptions::default())
    };

    // Only enforce byte equality when the pre-migration spec itself is complete
    // enough to plan & render (e.g., no unset required `${VAR}` in this shell).
    let Ok(pre_sbatch) = render_from_str(&pre_yaml) else {
        return Ok(());
    };
    let post_sbatch = render_from_str(migrated_v2).with_context(|| {
        format!(
            "lint --migrate safety gate: migrated v2 YAML for {} failed validation/rendering",
            path.display()
        )
    })?;
    if pre_sbatch != post_sbatch {
        bail!(
            "lint --migrate safety gate refused to overwrite {}: rendered .sbatch script changed after v1 -> v2 migration",
            path.display()
        );
    }
    Ok(())
}

/// Migrates a v1 (`v0.4.x`) compose YAML document string to v2 (`v0.5.0+`),
/// preserving comments and author formatting wherever possible.
///
/// When the AST fallback must run and non-header comments or YAML anchors exist,
/// records an explicit warning in `notes` and sets `lost_comments_or_anchors`.
///
/// # Errors
///
/// Returns an error if the source YAML is malformed or contains a v1
/// `healthcheck:` that cannot be converted automatically.
pub(crate) fn migrate_v1_yaml_text_detailed(original: &str) -> Result<MigrationOutcome> {
    let mut parsed: serde_norway::Value =
        serde_norway::from_str(original).context("failed to parse YAML for lint --migrate")?;
    let mut notes = Vec::new();

    // Check if the AST has any v1 constructs or eligible `command -> script` rewrites.
    let mut ast_upgraded = parsed.clone();
    let has_v1_ast = upgrade_v1_authoring_yaml_value(&mut ast_upgraded)?;
    let has_script_candidate = upgrade_sh_lc_commands_to_script(&mut ast_upgraded, &mut notes);

    if !has_v1_ast && !has_script_candidate {
        return Ok(MigrationOutcome {
            text: original.to_string(),
            changed: false,
            notes: Vec::new(),
            lost_comments_or_anchors: false,
        });
    }

    // Attempt surgical, comment-preserving line-level rewrite first when the
    // document does not contain complex structural conversions (x-env.env
    // merging into existing slurm, healthcheck translation, or flow-style
    // legacy keys) that are cleaner via AST upgrade.
    if let Some(surgical) = try_surgical_v1_migration(original)
        && let Ok(mut check_doc) = serde_norway::from_str::<serde_norway::Value>(&surgical)
    {
        let still_v1 = upgrade_v1_authoring_yaml_value(&mut check_doc).unwrap_or(true);
        let mut check_notes = Vec::new();
        let still_script = upgrade_sh_lc_commands_to_script(&mut check_doc, &mut check_notes);
        if !still_v1 && !still_script && check_doc == ast_upgraded {
            let changed = surgical != original;
            return Ok(MigrationOutcome {
                text: surgical,
                changed,
                notes,
                lost_comments_or_anchors: false,
            });
        }
    }

    // Fallback: preserve leading file header comments verbatim, then serialize
    // the upgraded v2 AST with readable durations and quoted HH:MM:SS times.
    let leading_comments = extract_leading_comments(original);
    let body_after_header = &original[leading_comments.len()..];
    let (lost_comments, lost_anchors) = count_non_header_comments_and_anchors(body_after_header);
    let lost_comments_or_anchors = lost_comments > 0 || lost_anchors > 0;
    if lost_comments_or_anchors {
        let lost_desc = match (lost_comments, lost_anchors) {
            (c, a) if c > 0 && a > 0 => format!(
                "{c} comment{} and {a} anchor{}",
                if c == 1 { "" } else { "s" },
                if a == 1 { "" } else { "s" },
            ),
            (c, 0) => format!("{c} comment{}", if c == 1 { "" } else { "s" }),
            (0, a) => format!("{a} anchor{}", if a == 1 { "" } else { "s" }),
            _ => unreachable!(),
        };
        notes.push(format!(
            "{lost_desc} outside the file header were not preserved during AST migration; review the diff or use --dry-run"
        ));
    }

    let _ = upgrade_v1_authoring_yaml_value(&mut parsed)?;
    let _ = upgrade_sh_lc_commands_to_script(&mut parsed, &mut Vec::new());
    format_durations_in_migrated_ast(&mut parsed);
    let body = serde_norway::to_string(&parsed).context("failed to serialize migrated v2 YAML")?;
    let body = quote_sexagesimal_time_lines(&body);
    let mut migrated = String::with_capacity(leading_comments.len() + body.len());
    migrated.push_str(&leading_comments);
    migrated.push_str(&body);
    let changed = migrated != original;
    Ok(MigrationOutcome {
        text: migrated,
        changed,
        notes,
        lost_comments_or_anchors,
    })
}

/// Converts `command: ["/bin/sh", "-lc", body]` to `script: |` ONLY when
/// `entrypoint` is unset and `body` has zero single-`$` submit-host variable
/// references (unescaping `$$` -> `$`).
pub(super) fn upgrade_sh_lc_commands_to_script(
    doc: &mut serde_norway::Value,
    notes: &mut Vec<String>,
) -> bool {
    let Some(services) = doc
        .as_mapping_mut()
        .and_then(|root| root.get_mut("services"))
        .and_then(serde_norway::Value::as_mapping_mut)
    else {
        return false;
    };
    let mut changed = false;
    for (name_val, svc_val) in services.iter_mut() {
        let svc_name = name_val.as_str().unwrap_or("<service>");
        let Some(svc) = svc_val.as_mapping_mut() else {
            continue;
        };
        if svc.contains_key("entrypoint") || svc.contains_key("script") {
            continue;
        }
        let body_opt = svc
            .get("command")
            .and_then(serde_norway::Value::as_sequence)
            .and_then(|seq| {
                if seq.len() == 3
                    && seq[0].as_str() == Some("/bin/sh")
                    && seq[1].as_str() == Some("-lc")
                {
                    seq[2].as_str().map(ToString::to_string)
                } else {
                    None
                }
            });
        let Some(body) = body_opt else {
            continue;
        };
        if !body.contains('\n') && !body.contains("$$") {
            continue;
        }
        if contains_interpolation_reference(&body) {
            notes.push(format!(
                "service '{svc_name}': kept command: [\"/bin/sh\", \"-lc\", ...] because body contains submit-host ${{VAR}} interpolation"
            ));
            continue;
        }
        let unescaped = body.replace("$$", "$");
        svc.remove("command");
        svc.insert(
            serde_norway::Value::String("script".into()),
            serde_norway::Value::String(unescaped),
        );
        changed = true;
    }
    changed
}

/// Formats integer duration values in a migrated v2 AST into readable
/// `<n>h`/`<n>m`/`<n>s` strings using [`V1_DURATION_RENAMES`].
fn format_durations_in_migrated_ast(doc: &mut serde_norway::Value) {
    fn format_secs(secs: u64) -> serde_norway::Value {
        if secs == 0 {
            return serde_norway::Value::Number(0_u64.into());
        }
        if secs.is_multiple_of(3_600) {
            serde_norway::Value::String(format!("{}h", secs / 3_600))
        } else if secs.is_multiple_of(60) {
            serde_norway::Value::String(format!("{}m", secs / 60))
        } else {
            serde_norway::Value::String(format!("{secs}s"))
        }
    }

    for entry in V1_DURATION_RENAMES {
        visit_duration_mappings_mut(doc, entry.parent_path, &mut |map| {
            let guard_ok = entry.guard.is_none_or(|guard| {
                map.get(guard.key).and_then(serde_norway::Value::as_str) == Some(guard.value)
            });
            if guard_ok
                && let Some(v) = map.get_mut(entry.v2_key)
                && let Some(secs) = v.as_u64()
            {
                *v = format_secs(secs);
            }
        });
    }
}

fn matches_duration_sibling_guard(
    lines: &[&str],
    parent_idx: usize,
    parent_indent: usize,
    child_indent: usize,
    guard: DurationSiblingGuard,
) -> bool {
    block_has_sibling_value(
        lines,
        parent_idx,
        parent_indent,
        child_indent,
        guard.key,
        guard.value,
    )
}

fn match_surgical_duration_rename(
    lines: &[&str],
    indent: usize,
    without_nl: &str,
    key_stack: &[(usize, usize, String)],
) -> Option<(&'static str, &'static str)> {
    let (spelling, _) = mapping_key_parts(without_nl)?;
    for entry in V1_DURATION_RENAMES {
        if spelling != entry.v1_key {
            continue;
        }
        if let Some(guard) = entry.guard {
            let Some(DurationPathSegment::Key(expected_parent)) = entry.parent_path.last() else {
                continue;
            };
            let Some(&(parent_indent, parent_idx, ref parent_key)) = key_stack.last() else {
                continue;
            };
            if parent_key != expected_parent
                || !matches_duration_sibling_guard(lines, parent_idx, parent_indent, indent, guard)
            {
                continue;
            }
        }
        return Some((entry.v1_key, entry.v2_key));
    }
    None
}

/// Fast comment-preserving surgical line rewriter for common block-style v1
/// YAML files. Returns `None` if the file contains structural forms that need
/// AST fallback (`x-env`, `healthcheck`, `after_job`, `notify.email`, etc.).
pub(super) fn try_surgical_v1_migration(original: &str) -> Option<String> {
    let lines: Vec<&str> = original.split_inclusive('\n').collect();
    let mut out = String::with_capacity(original.len());
    let mut block_scalar_indent: Option<usize> = None;
    let mut key_stack: Vec<(usize, usize, String)> = Vec::new();
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();
        let indent = indent_of(line);

        if let Some(parent_indent) = block_scalar_indent {
            if trimmed.is_empty() || indent > parent_indent {
                out.push_str(line);
                i += 1;
                continue;
            }
            block_scalar_indent = None;
        }

        if is_blank_or_comment(line) {
            out.push_str(line);
            i += 1;
            continue;
        }

        while key_stack
            .last()
            .is_some_and(|(top_indent, _, _)| *top_indent >= indent)
        {
            key_stack.pop();
        }

        // Complex structural forms fall back to AST serialization so we never
        // risk corrupting indentation or semantics.
        if trimmed.starts_with("x-env:")
            || trimmed.starts_with("healthcheck:")
            || trimmed.starts_with("after_job:")
            || trimmed.starts_with("dependency: singleton")
            || trimmed.starts_with("dependency: \"singleton\"")
            || trimmed.starts_with("dependency: 'singleton'")
        {
            return None;
        }

        // Flatten `email:` under `notify:` by dedenting its children.
        if trimmed == "email:" {
            let mut j = i + 1;
            let mut child_indent: Option<usize> = None;
            while j < lines.len() {
                let next_trimmed = lines[j].trim();
                if next_trimmed.is_empty() || next_trimmed.starts_with('#') {
                    j += 1;
                    continue;
                }
                let next_indent = indent_of(lines[j]);
                if next_indent <= indent {
                    break;
                }
                if child_indent.is_none() {
                    child_indent = Some(next_indent);
                }
                j += 1;
            }
            let dedent = child_indent? - indent;
            for child_line in &lines[(i + 1)..j] {
                if child_line.trim().is_empty() {
                    out.push_str(child_line);
                } else if child_line.len() >= dedent
                    && child_line.as_bytes()[..dedent].iter().all(|b| *b == b' ')
                {
                    out.push_str(&child_line[dedent..]);
                } else {
                    out.push_str(child_line);
                }
            }
            i = j;
            continue;
        }

        // Drop `version: "1"` / `version: '1'` / `version: 1` at root.
        if indent == 0
            && (trimmed == "version: \"1\"" || trimmed == "version: '1'" || trimmed == "version: 1")
        {
            i += 1;
            continue;
        }

        // Drop `launcher: srun` under `mpi:`.
        if trimmed == "launcher: srun"
            || trimmed == "launcher: \"srun\""
            || trimmed == "launcher: 'srun'"
        {
            i += 1;
            continue;
        }

        // Flatten `x-runtime:` / `x-enroot:` blocks that only wrap `prepare:`.
        if trimmed == "x-runtime:" || trimmed == "x-enroot:" {
            let mut j = i + 1;
            let mut child_indent: Option<usize> = None;
            let mut first_key_is_prepare = false;
            while j < lines.len() {
                let next_trimmed = lines[j].trim();
                if next_trimmed.is_empty() || next_trimmed.starts_with('#') {
                    j += 1;
                    continue;
                }
                let next_indent = indent_of(lines[j]);
                if next_indent <= indent {
                    break;
                }
                if let Some(expected_child) = child_indent {
                    if next_indent == expected_child {
                        // Sibling key under x-runtime/x-enroot -> fall back to AST.
                        return None;
                    }
                } else {
                    child_indent = Some(next_indent);
                    first_key_is_prepare = next_trimmed.starts_with("prepare:");
                }
                j += 1;
            }
            if !first_key_is_prepare {
                return None;
            }
            let dedent = child_indent? - indent;
            for child_line in &lines[(i + 1)..j] {
                if child_line.trim().is_empty() {
                    out.push_str(child_line);
                } else if child_line.len() >= dedent
                    && child_line.as_bytes()[..dedent].iter().all(|b| *b == b' ')
                {
                    out.push_str(&child_line[dedent..]);
                } else {
                    out.push_str(child_line);
                }
            }
            i = j;
            continue;
        }

        // Top-level `steps:` -> `services:`.
        if indent == 0 && trimmed.starts_with("steps:") {
            key_stack.push((indent, i, "services".to_string()));
            out.push_str(&line.replacen("steps:", "services:", 1));
            i += 1;
            continue;
        }

        // `x-slurm:` -> `slurm:`
        if trimmed.starts_with("x-slurm:") {
            key_stack.push((indent, i, "slurm".to_string()));
            out.push_str(&line.replacen("x-slurm:", "slurm:", 1));
            i += 1;
            continue;
        }

        let without_nl = line.trim_end_matches(['\r', '\n']);

        // Duration key renames driven by `V1_DURATION_RENAMES` (preserving value and comments).
        if let Some((old_key, new_key)) =
            match_surgical_duration_rename(&lines, indent, without_nl, &key_stack)
            && let Some(rest) = line[indent..].strip_prefix(old_key)
        {
            out.push_str(&line[..indent]);
            out.push_str(new_key);
            out.push_str(rest);
            i += 1;
            continue;
        }

        if line_opens_block_scalar(split_trailing_comment(without_nl).0) {
            block_scalar_indent = Some(indent);
        } else if let Some((spelling, _)) = mapping_key_parts(without_nl) {
            let key_name = if spelling.starts_with(['\'', '"']) {
                serde_norway::from_str::<String>(spelling).unwrap_or_else(|_| spelling.to_string())
            } else {
                spelling.to_string()
            };
            key_stack.push((indent, i, key_name));
        }

        out.push_str(line);
        i += 1;
    }

    Some(out)
}

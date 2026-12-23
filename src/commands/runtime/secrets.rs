//! Leaf helper for resolving tracked-compose contexts and collecting
//! publish-safe redaction secrets.
//!
//! Hosting these helpers in a leaf submodule breaks the former
//! `run_receipt -> lifecycle -> remote -> run_receipt` cycle inside
//! `commands::runtime`.

use std::collections::BTreeSet;
use std::path::PathBuf;

use anyhow::Result;
use hpc_compose::context::{
    BinaryOverrides, ResolveRequest, ResolvedContext, ResolvedValue, ValueSource,
    resolve_with_compose_files,
};
use hpc_compose::job::repository::SubmissionRecord;

/// Resolves a [`ResolvedContext`] targeting the compose file stack recorded on
/// a tracked submission while preserving the active binary overrides, profile,
/// and settings path.
pub(super) fn resolve_context_for_tracked_compose(
    context: &ResolvedContext,
    compose_files: Vec<PathBuf>,
) -> Result<ResolvedContext> {
    if context.compose_input.is_some() && context.effective_compose_files() == compose_files {
        return Ok(context.clone());
    }
    resolve_with_compose_files(
        &ResolveRequest {
            cwd: context.cwd.clone(),
            profile: context.selected_profile.clone(),
            settings_file: context.settings_path.clone(),
            compose_file_override: None,
            binary_overrides: resolved_binary_overrides(context),
            huggingface_cli_bin: Some(context.huggingface_cli_bin.clone()),
        },
        &compose_files,
    )
}

fn resolved_binary_overrides(context: &ResolvedContext) -> BinaryOverrides {
    let cli_override = |binary: &ResolvedValue<String>| {
        (binary.source == ValueSource::Cli).then(|| binary.value.clone())
    };
    BinaryOverrides {
        enroot: cli_override(&context.binaries.enroot),
        apptainer: cli_override(&context.binaries.apptainer),
        singularity: cli_override(&context.binaries.singularity),
        salloc: cli_override(&context.binaries.salloc),
        sbatch: cli_override(&context.binaries.sbatch),
        srun: cli_override(&context.binaries.srun),
        scontrol: cli_override(&context.binaries.scontrol),
        sinfo: cli_override(&context.binaries.sinfo),
        squeue: cli_override(&context.binaries.squeue),
        sacct: cli_override(&context.binaries.sacct),
        sstat: cli_override(&context.binaries.sstat),
        scancel: cli_override(&context.binaries.scancel),
        ssh: cli_override(&context.binaries.ssh),
        rsync: cli_override(&context.binaries.rsync),
        ssh_keygen: cli_override(&context.binaries.ssh_keygen),
        cosign: cli_override(&context.binaries.cosign),
    }
}

/// Collects all known secret values that publish-safe bundle and HTML/SVG
/// report exports must scrub: explicitly declared `secrets:`, name-matched
/// sensitive interpolation/environment values of credential length, and any
/// secrets resolved from the tracked compose files of each exported record.
pub(super) fn collect_publish_secrets(
    context: Option<&ResolvedContext>,
    records: &[SubmissionRecord],
    archive_mode: bool,
) -> BTreeSet<String> {
    collect_publish_secrets_with_warn(context, records, archive_mode, crate::diagnostics::warn)
}

fn collect_publish_secrets_with_warn(
    context: Option<&ResolvedContext>,
    records: &[SubmissionRecord],
    archive_mode: bool,
    mut on_warn: impl FnMut(String),
) -> BTreeSet<String> {
    let collect_context_secrets = |ctx: &ResolvedContext, out: &mut BTreeSet<String>| {
        out.extend(crate::redaction::diagnostic_secret_values(ctx));
    };
    let mut known_secrets = BTreeSet::new();
    if let Some(ctx) = context {
        collect_context_secrets(ctx, &mut known_secrets);
        if !archive_mode {
            for record in records {
                let tracked_files = record.compose_files();
                if tracked_files != ctx.effective_compose_files() {
                    match resolve_context_for_tracked_compose(ctx, tracked_files) {
                        Ok(tracked_ctx) => {
                            collect_context_secrets(&tracked_ctx, &mut known_secrets);
                            if tracked_ctx
                                .compose_input
                                .as_ref()
                                .is_some_and(|input| input.secrets().is_none())
                            {
                                on_warn(format!(
                                    "could not read tracked compose file {} for job {} while collecting publish redaction secrets; secrets declared only in that compose file may not be redacted",
                                    record.compose_file.display(),
                                    record.job_id,
                                ));
                            }
                        }
                        Err(err) => {
                            on_warn(format!(
                                "could not resolve tracked compose file {} for job {} while collecting publish redaction secrets ({err}); secrets declared only in that compose file may not be redacted",
                                record.compose_file.display(),
                                record.job_id,
                            ));
                        }
                    }
                }
            }
        }
    }
    known_secrets
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn resolved_binary_overrides_forwards_only_cli_overrides_and_preserves_builtin_sources() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose_a = tmp.path().join("a.yaml");
        let compose_b = tmp.path().join("b.yaml");
        let body = format!(
            "name: sec-test\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
            tmp.path().join("cache").display()
        );
        fs::write(&compose_a, &body).expect("write a");
        fs::write(&compose_b, &body).expect("write b");

        let ctx = resolve_with_compose_files(
            &ResolveRequest {
                cwd: tmp.path().to_path_buf(),
                profile: None,
                settings_file: None,
                compose_file_override: None,
                binary_overrides: BinaryOverrides {
                    squeue: Some("/custom/bin/squeue".to_string()),
                    ..BinaryOverrides::default()
                },
                huggingface_cli_bin: None,
            },
            std::slice::from_ref(&compose_a),
        )
        .expect("resolve a");

        assert_eq!(ctx.binaries.enroot.source, ValueSource::Builtin);
        assert_eq!(ctx.binaries.sbatch.source, ValueSource::Builtin);
        assert_eq!(ctx.binaries.squeue.source, ValueSource::Cli);

        let overrides = resolved_binary_overrides(&ctx);
        assert_eq!(overrides.squeue.as_deref(), Some("/custom/bin/squeue"));
        assert!(overrides.enroot.is_none());
        assert!(overrides.sbatch.is_none());
        assert!(overrides.srun.is_none());

        let tracked = resolve_context_for_tracked_compose(&ctx, vec![compose_b.clone()])
            .expect("resolve tracked b");
        assert_eq!(
            tracked.binaries.enroot.source,
            ValueSource::Builtin,
            "builtin binaries must stay ValueSource::Builtin so authoring-only preflight downgrades keep working"
        );
        assert_eq!(
            tracked.binaries.sbatch.source,
            ValueSource::Builtin,
            "builtin sbatch must stay ValueSource::Builtin"
        );
        assert_eq!(tracked.binaries.squeue.source, ValueSource::Cli);
        assert_eq!(tracked.binaries.squeue.value, "/custom/bin/squeue");
    }

    #[test]
    fn collect_publish_secrets_warns_when_tracked_compose_file_cannot_be_resolved() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let active = tmp.path().join("active.yaml");
        let missing = tmp.path().join("deleted-compose.yaml");
        let body = format!(
            "name: sec-warn\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
            tmp.path().join("cache").display()
        );
        fs::write(&active, &body).expect("write active");

        let ctx = resolve_with_compose_files(
            &ResolveRequest {
                cwd: tmp.path().to_path_buf(),
                profile: None,
                settings_file: None,
                compose_file_override: None,
                binary_overrides: BinaryOverrides::default(),
                huggingface_cli_bin: None,
            },
            std::slice::from_ref(&active),
        )
        .expect("resolve active");

        let plan = crate::commands::load::load_runtime_plan_from_path(&active).expect("plan");
        let mut record = hpc_compose::job::repository::build_submission_record(
            &active,
            tmp.path(),
            &tmp.path().join("job.sbatch"),
            &plan,
            "44001",
        )
        .expect("record");
        record.compose_file = missing.clone();

        let mut warnings = Vec::new();
        let _ = collect_publish_secrets_with_warn(
            Some(&ctx),
            std::slice::from_ref(&record),
            false,
            |msg| warnings.push(msg),
        );
        assert_eq!(warnings.len(), 1, "expected one warning: {warnings:?}");
        assert!(
            warnings[0].contains("deleted-compose.yaml"),
            "warning must name the unresolved compose file: {}",
            warnings[0]
        );
        assert!(
            warnings[0].contains("44001"),
            "warning must name the job id: {}",
            warnings[0]
        );

        // Also verify the Err(...) path when a tracked compose file declares a
        // secret whose backing file is missing.
        let broken_secret_compose = tmp.path().join("broken-secret.yaml");
        fs::write(
            &broken_secret_compose,
            format!(
                "name: sec-broken\nsecrets:\n  api_token:\n    file: ./no-such-secret.txt\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                tmp.path().join("cache").display()
            ),
        )
        .expect("write broken secret compose");
        record.compose_file = broken_secret_compose;
        let mut err_warnings = Vec::new();
        let _ = collect_publish_secrets_with_warn(
            Some(&ctx),
            std::slice::from_ref(&record),
            false,
            |msg| err_warnings.push(msg),
        );
        assert_eq!(err_warnings.len(), 1, "{err_warnings:?}");
        assert!(
            err_warnings[0].contains("broken-secret.yaml"),
            "warning must name the unresolved compose file: {}",
            err_warnings[0]
        );
    }
}

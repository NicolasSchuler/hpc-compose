//! Dispatch handlers for lifecycle and storage commands (`down`, `cancel`,
//! `restart`, `clean`, `cache`, and `workspace`).

use super::{
    BinaryOverrides, CacheCommands, Context, GlobalCommandOptions, LifecycleCommand, PathBuf,
    ResolvedContext, Result, cache, confirm, explicit_file_flag, resolve_command_context, runtime,
    usage_error, workspace,
};

pub(super) fn run(command: LifecycleCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        LifecycleCommand::Artifacts(args) => {
            let args = *args;
            if let Some(verify_dir) = args.verify {
                if args.remote.remote.is_some() {
                    return usage_error("artifacts --verify cannot be combined with --remote");
                }
                let maybe_ctx =
                    resolve_command_context(options, file, BinaryOverrides::default(), None).ok();
                return runtime::artifacts_verify(
                    maybe_ctx.as_ref(),
                    verify_dir,
                    args.bundles,
                    args.signing.verify_key,
                    args.signing.allowed_signers,
                    args.format,
                );
            }
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                args.remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::artifacts(
                    context,
                    runtime::ArtifactsOptions {
                        job_id: args.job_id,
                        format: args.format,
                        bundles: args.bundles,
                        tarball: args.tarball,
                        sign: args.signing.sign,
                        sign_key: args.signing.sign_key,
                        quiet: options.quiet,
                    },
                )
            }
        }
        LifecycleCommand::Restart(args) => {
            let args = *args;
            let context = resolve_command_context(
                options,
                file,
                args.query_bins.into_binary_overrides(),
                None,
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                args.remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::restart(
                    context,
                    runtime::RestartCliOptions {
                        services: args.services,
                        all: args.all,
                        job_id: args.job_id,
                        wait: args.wait,
                        timeout: args.timeout,
                        format: args.format,
                    },
                )
            }
        }
        command @ (LifecycleCommand::Cancel(_) | LifecycleCommand::Down(_)) => {
            let (mode, job_id, scancel_bin, remote, teardown, yes, format) = match command {
                LifecycleCommand::Cancel(args) => {
                    let args = *args;
                    let graceful_timeout = args
                        .timeout
                        .as_deref()
                        .map(|raw| {
                            crate::job::observations::parse_compact_duration_for_flag(
                                raw,
                                "--timeout",
                            )
                            .map(std::time::Duration::from_secs)
                        })
                        .transpose()?;
                    (
                        runtime::CancelMode::StopOnly,
                        args.job_id,
                        args.scancel_bin,
                        args.remote,
                        runtime::TeardownOptions {
                            graceful: args.graceful,
                            graceful_timeout,
                            ..runtime::TeardownOptions::default()
                        },
                        args.yes,
                        args.format,
                    )
                }
                LifecycleCommand::Down(args) => {
                    let args = *args;
                    let graceful_timeout = args
                        .timeout
                        .as_deref()
                        .map(|raw| {
                            crate::job::observations::parse_compact_duration_for_flag(
                                raw,
                                "--timeout",
                            )
                            .map(std::time::Duration::from_secs)
                        })
                        .transpose()?;
                    (
                        runtime::CancelMode::Teardown,
                        args.job_id,
                        args.scancel_bin,
                        args.remote,
                        runtime::TeardownOptions {
                            purge_cache: args.purge_cache,
                            no_export: args.no_export,
                            graceful: args.graceful,
                            graceful_timeout,
                        },
                        args.yes,
                        args.format,
                    )
                }
                _ => unreachable!(),
            };
            let binary_overrides = BinaryOverrides {
                scancel: scancel_bin,
                ..BinaryOverrides::default()
            };
            let context = resolve_command_context(options, file, binary_overrides, None)?;
            if let Some(remote_flag) = remote.remote.as_deref() {
                // Tracking lives on the login node, so the laptop cannot tell
                // whether an explicit --job-id is tracked: always confirm here
                // (the SSH session has no terminal to prompt on), then forward
                // --yes so the remote run does not prompt again. The destination
                // is resolved and validated first so the prompt names the exact
                // login node and stage the approval applies to.
                let destination = runtime::RemoteFollowupTarget::resolve(&context, remote_flag)?;
                let target = match job_id.as_deref() {
                    Some(id) => format!("job {id}"),
                    None => "the latest tracked job".to_string(),
                };
                let action = match mode {
                    runtime::CancelMode::StopOnly => format!("cancel {target} on the login node"),
                    runtime::CancelMode::Teardown if teardown.purge_cache => format!(
                        "tear down {target} on the login node and purge tracked cache artifacts"
                    ),
                    runtime::CancelMode::Teardown => {
                        format!("tear down {target} on the login node")
                    }
                };
                confirm::confirm_destructive_action_with_details(
                    &action,
                    &destination.confirmation_details(),
                    yes,
                )?;
                return runtime::remote_followup_to(
                    &options.invocation,
                    &context,
                    &destination,
                    runtime::FollowupAdjustments {
                        assume_yes: true,
                        ..runtime::FollowupAdjustments::default()
                    },
                    options.quiet,
                );
            }
            // Resolve the target once and hand that exact record to `cancel`:
            // a submission that becomes the newest tracked job while the prompt
            // is open must never redirect an approved cancel/down.
            let mut target = runtime::CancelTarget::resolve(&context, job_id.as_deref())?;
            if teardown.purge_cache {
                target.plan_purge()?;
            }
            let tracked = target.record.is_some();
            if teardown_or_cancel_requires_confirmation(
                mode,
                job_id.as_deref(),
                tracked,
                teardown.purge_cache,
            ) {
                let details = runtime::cancel_confirmation_details(&target, mode, teardown);
                confirm::confirm_destructive_action_with_details(
                    &runtime::cancel_confirmation_action(
                        mode,
                        job_id.as_deref(),
                        tracked,
                        teardown.purge_cache,
                    ),
                    &details,
                    yes,
                )?;
            }
            runtime::cancel(context, target, mode, teardown, format, options.quiet)
        }
        LifecycleCommand::Cache { command } => match command {
            CacheCommands::List { cache_dir, format } => {
                let cache_dir = match cache_dir {
                    Some(path) => Some(path),
                    None => {
                        let explicit_file = explicit_file_flag(options);
                        let context = resolve_command_context(
                            options,
                            file,
                            BinaryOverrides::default(),
                            None,
                        )?;
                        Some(resolve_cache_list_dir(&context, explicit_file)?)
                    }
                };
                cache::list(cache_dir, format)
            }
            CacheCommands::Inspect { service, format } => {
                let context =
                    resolve_command_context(options, file, BinaryOverrides::default(), None)?;
                cache::inspect(context, service, format)
            }
            CacheCommands::Prune {
                cache_dir,
                age,
                all_unused,
                dry_run,
                yes,
                format,
            } => {
                if age.is_none() && !all_unused {
                    return usage_error("cache prune requires either --age DAYS or --all-unused");
                }
                if age.is_some() && all_unused {
                    return usage_error("cache prune accepts only one strategy at a time");
                }
                // Resolve the context and plan the exact artifact set first so
                // both --dry-run and the confirmation prompt show what would be
                // deleted (cache dir, count, size, sample paths).
                // Execution later deletes only this previewed candidate set.
                let preview = if all_unused {
                    if file.is_empty() {
                        return Err(crate::exit::UsageError::new(
                            "--all-unused requires -f/--file so the current plan can define which artifacts are still referenced",
                        )
                        .into());
                    }
                    let context =
                        resolve_command_context(options, file, BinaryOverrides::default(), None)?;
                    cache::plan_all_unused(&context, cache_dir)?
                } else {
                    let days = age.context("cache prune --age requires a day value")?;
                    let target = match cache_dir {
                        Some(path) => path,
                        None => {
                            let context = resolve_command_context(
                                options,
                                file,
                                BinaryOverrides::default(),
                                None,
                            )?;
                            cache::active_cache_dir(&context)?
                        }
                    };
                    cache::plan_by_age(target, days)?
                };
                if dry_run {
                    return cache::print_prune_preview(&preview.report, format);
                }
                let action = if all_unused {
                    "prune cached artifacts that the current compose plan no longer references"
                } else {
                    "prune cached artifacts by age"
                };
                confirm::confirm_destructive_action_with_details(
                    action,
                    &cache::prune_confirmation_details(&preview.report),
                    yes,
                )?;
                cache::execute_prune(preview, format)
            }
            CacheCommands::Sign {
                image,
                sign_key,
                format,
            } => {
                let context =
                    resolve_command_context(options, file, BinaryOverrides::default(), None)?;
                cache::sign(&context, image, sign_key, format)
            }
        },
        LifecycleCommand::Clean(args) => {
            let args = *args;
            let mode = match (args.age, args.all) {
                (Some(age_days), _) => crate::job::lifecycle::CleanupMode::Age { age_days },
                (None, true) => crate::job::lifecycle::CleanupMode::AllExceptLatest,
                (None, false) => {
                    return usage_error(
                        "clean requires either --age DAYS or --all (for example: `hpc-compose clean --age 30 --dry-run` or `hpc-compose clean --all --dry-run`)",
                    );
                }
            };
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            let prompt_disk_usage = args.disk_usage || !args.dry_run;
            let report = runtime::build_clean_report(
                &context,
                runtime::CleanOptions {
                    mode,
                    deep: args.deep,
                    disk_usage: prompt_disk_usage,
                    dry_run: args.dry_run,
                },
            )?;
            if !args.dry_run {
                let action = match (args.deep, mode) {
                    (true, crate::job::lifecycle::CleanupMode::AllExceptLatest) => {
                        "remove tracked job residue except the latest run and orphaned per-job runtime cache dirs"
                    }
                    (true, crate::job::lifecycle::CleanupMode::Age { .. }) => {
                        "remove tracked job residue by age and orphaned per-job runtime cache dirs"
                    }
                    (false, crate::job::lifecycle::CleanupMode::AllExceptLatest) => {
                        "remove tracked job directories except the latest one"
                    }
                    (false, crate::job::lifecycle::CleanupMode::Age { .. }) => {
                        "remove tracked job directories by age"
                    }
                };
                let details =
                    runtime::clean_confirmation_details(&report, args.deep, prompt_disk_usage);
                confirm::confirm_destructive_action_with_details(action, &details, args.yes)?;
            }
            runtime::finish_clean(
                report,
                args.dry_run,
                args.deep,
                args.disk_usage,
                args.format,
            )
        }
        LifecycleCommand::Workspace { command } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            workspace::run(context, command)
        }
    }
}

/// `cancel` prompts when the target is implicit (the latest tracked job),
/// when an explicit `--job-id` has no tracked metadata (a typo would otherwise
/// silently `scancel` someone else's job), or when `--purge-cache` deletes
/// shared cache artifacts. An explicit, tracked `--job-id` on `cancel` does
/// not delete logs or metadata and therefore skips the prompt.
pub(super) fn cancel_requires_confirmation(
    job_id: Option<&str>,
    tracked: bool,
    purge_cache: bool,
) -> bool {
    job_id.is_none() || !tracked || purge_cache
}

/// `down` (`CancelMode::Teardown`) deletes tracked logs, runtime state, and
/// metadata, so it always shows its deletion preview and requires confirmation
/// (TTY prompt or `--yes`), even when `--job-id` is passed explicitly.
pub(super) fn teardown_or_cancel_requires_confirmation(
    mode: runtime::CancelMode,
    job_id: Option<&str>,
    tracked: bool,
    purge_cache: bool,
) -> bool {
    mode == runtime::CancelMode::Teardown
        || cancel_requires_confirmation(job_id, tracked, purge_cache)
}

fn resolve_cache_list_dir(context: &ResolvedContext, explicit_file: bool) -> Result<PathBuf> {
    match cache::active_cache_dir(context) {
        Ok(dir) => Ok(dir),
        Err(_) if !explicit_file => Ok(context.cache_dir.value.clone()),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    use crate::context::{ResolveRequest, resolve};

    #[test]
    fn resolve_cache_list_dir_uses_spec_cache_dir_and_falls_back_only_when_implicit() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("lifecycle-cache-list-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmpdir.path();
        let spec_cache = root.join("custom-shared-cache");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                concat!(
                    "name: cache-list-demo\n",
                    "slurm:\n",
                    "  cache_dir: {}\n",
                    "services:\n",
                    "  app:\n",
                    "    image: alpine:3.20\n",
                    "    command: [echo, ok]\n",
                ),
                spec_cache.display()
            ),
        )
        .expect("compose");

        let context = resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: None,
            binary_overrides: BinaryOverrides::default(),
            huggingface_cli_bin: None,
        })
        .expect("resolve");
        assert_eq!(
            resolve_cache_list_dir(&context, false).expect("implicit spec cache"),
            spec_cache
        );
        assert_eq!(
            resolve_cache_list_dir(&context, true).expect("explicit spec cache"),
            spec_cache
        );

        // When the default compose file cannot be parsed, an implicit `cache list`
        // falls back to `context.cache_dir.value`, while an explicit `-f` surfaces the error.
        fs::write(&compose, "not: [valid: yaml").expect("broken compose");
        let broken_context = resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: None,
            binary_overrides: BinaryOverrides::default(),
            huggingface_cli_bin: None,
        })
        .expect("resolve with broken compose");
        assert_eq!(
            resolve_cache_list_dir(&broken_context, false).expect("implicit fallback"),
            broken_context.cache_dir.value
        );
        assert!(
            resolve_cache_list_dir(&broken_context, true).is_err(),
            "explicit -f must surface compose parse errors"
        );
    }
}

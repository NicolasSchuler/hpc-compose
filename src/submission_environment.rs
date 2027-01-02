//! Bounded inspection of documented sbatch input variables for resources and
//! job placement (account, partition, QOS, time limit, reservation).
//!
//! sbatch environment options override batch-script directives. This module
//! deliberately does not enumerate the process environment or read secrets.

use crate::findings::{LintFinding, RULE_HPC014};
use crate::spec::SlurmConfig;

struct SbatchResourceVar {
    env: &'static str,
    binding: SlurmBinding,
}

enum SlurmBinding {
    /// First-class `SlurmConfig` field.
    Field {
        name: &'static str,
        read: fn(&SlurmConfig) -> Option<String>,
        equivalent: fn(&str, &str) -> bool,
    },
    /// `sbatch` flag without a dedicated `SlurmConfig` field (mapped to `slurm.submit_args`).
    SubmitArg { flag: &'static str },
}

fn exact_match(configured: &str, value: &str) -> bool {
    configured == value
}

fn time_limit_match(configured: &str, value: &str) -> bool {
    configured == value || same_time_limit(configured, value)
}

impl SbatchResourceVar {
    const fn field(
        env: &'static str,
        name: &'static str,
        read: fn(&SlurmConfig) -> Option<String>,
    ) -> Self {
        Self {
            env,
            binding: SlurmBinding::Field {
                name,
                read,
                equivalent: exact_match,
            },
        }
    }

    const fn time_field(
        env: &'static str,
        name: &'static str,
        read: fn(&SlurmConfig) -> Option<String>,
    ) -> Self {
        Self {
            env,
            binding: SlurmBinding::Field {
                name,
                read,
                equivalent: time_limit_match,
            },
        }
    }

    const fn submit_arg(env: &'static str, flag: &'static str) -> Self {
        Self {
            env,
            binding: SlurmBinding::SubmitArg { flag },
        }
    }
}

// Documented input names: https://slurm.schedmd.com/sbatch.html#SECTION_INPUT-ENVIRONMENT-VARIABLES
// In particular, SBATCH_NTASKS and SBATCH_CPUS_PER_TASK are not documented inputs.
const RESOURCE_VARIABLES: &[SbatchResourceVar] = &[
    SbatchResourceVar::field("SBATCH_GPUS", "gpus", |s| s.gpus.map(|v| v.to_string())),
    SbatchResourceVar::field("SBATCH_GPUS_PER_NODE", "gpus_per_node", |s| {
        s.gpus_per_node.map(|v| v.to_string())
    }),
    SbatchResourceVar::field("SBATCH_GPUS_PER_TASK", "gpus_per_task", |s| {
        s.gpus_per_task.map(|v| v.to_string())
    }),
    SbatchResourceVar::field("SBATCH_GRES", "gres", |s| s.gres.clone()),
    SbatchResourceVar::field("SBATCH_CPUS_PER_GPU", "cpus_per_gpu", |s| {
        s.cpus_per_gpu.map(|v| v.to_string())
    }),
    SbatchResourceVar::field("SBATCH_MEM_PER_NODE", "mem", |s| s.mem.clone()),
    SbatchResourceVar::field("SBATCH_MEM_PER_GPU", "mem_per_gpu", |s| {
        s.mem_per_gpu.clone()
    }),
    SbatchResourceVar::submit_arg("SBATCH_MEM_PER_CPU", "mem-per-cpu"),
    SbatchResourceVar::field("SBATCH_DISTRIBUTION", "distribution", |s| {
        s.distribution.clone()
    }),
    SbatchResourceVar::field("SBATCH_HINT", "hint", |s| s.hint.clone()),
    SbatchResourceVar::field("SBATCH_GPU_BIND", "gpu_bind", |s| s.gpu_bind.clone()),
    SbatchResourceVar::field("SBATCH_MEM_BIND", "mem_bind", |s| s.mem_bind.clone()),
    SbatchResourceVar::field("SBATCH_CONSTRAINT", "constraint", |s| s.constraint.clone()),
    SbatchResourceVar::submit_arg("SBATCH_THREADS_PER_CORE", "threads-per-core"),
    SbatchResourceVar::submit_arg("SBATCH_CORE_SPEC", "core-spec"),
    SbatchResourceVar::submit_arg("SBATCH_THREAD_SPEC", "thread-spec"),
    SbatchResourceVar::submit_arg("SBATCH_TRES_PER_TASK", "tres-per-task"),
    SbatchResourceVar::submit_arg("SBATCH_GRES_FLAGS", "gres-flags"),
    SbatchResourceVar::submit_arg("SBATCH_OVERCOMMIT", "overcommit"),
    SbatchResourceVar::submit_arg("SBATCH_EXCLUSIVE", "exclusive"),
    SbatchResourceVar::submit_arg("SBATCH_USE_MIN_NODES", "use-min-nodes"),
    SbatchResourceVar::submit_arg("SBATCH_SPREAD_JOB", "spread-job"),
    // Regression: a SBATCH_ACCOUNT exported in ~/.bashrc silently replaced
    // slurm.account.
    SbatchResourceVar::field("SBATCH_ACCOUNT", "account", |s| s.account.clone()),
    SbatchResourceVar::field("SBATCH_PARTITION", "partition", |s| s.partition.clone()),
    SbatchResourceVar::field("SBATCH_QOS", "qos", |s| s.qos.clone()),
    SbatchResourceVar::time_field("SBATCH_TIMELIMIT", "time", |s| s.time.clone()),
    SbatchResourceVar::field("SBATCH_RESERVATION", "reservation", |s| {
        s.reservation.clone()
    }),
];

/// Reads only the allowlisted submission inputs. Offline static lint never calls this.
pub(crate) fn current_findings(slurm: &SlurmConfig) -> Vec<LintFinding> {
    findings(slurm, |name| {
        std::env::var_os(name).map(|value| value.to_string_lossy().into_owned())
    })
}

fn findings(slurm: &SlurmConfig, mut read: impl FnMut(&str) -> Option<String>) -> Vec<LintFinding> {
    RESOURCE_VARIABLES
        .iter()
        .filter_map(|var| {
            let value = read(var.env)?;
            let (effect, field_path) = match var.binding {
                SlurmBinding::Field {
                    name,
                    read: read_field,
                    equivalent,
                } => {
                    let configured = read_field(slurm);
                    if configured
                        .as_deref()
                        .is_some_and(|configured| equivalent(configured, &value))
                    {
                        return None;
                    }
                    let effect = configured.map_or_else(
                        || {
                            format!(
                                "supplies --{} outside the declared resource budget",
                                name.replace('_', "-")
                            )
                        },
                        |configured| {
                            format!("overrides slurm.{name}={}", display_value(&configured))
                        },
                    );
                    (effect, format!("slurm.{name}"))
                }
                SlurmBinding::SubmitArg { flag } => (
                    format!("supplies --{flag} outside the declared resource budget"),
                    "slurm.submit_args".to_string(),
                ),
            };
            Some(LintFinding::from_rule(
                RULE_HPC014,
                format!(
                    "Submission resource override: {}={} {effect}. Static resource comparisons describe the configured requests; the submitted allocation can differ.",
                    var.env,
                    display_value(&value)
                ),
                None,
                Some(field_path),
                Some(format!(
                    "Keep {} if this override is intentional; otherwise unset it before submission and use the supported slurm fields. sbatch environment options take precedence over script directives.",
                    var.env
                )),
            ))
        })
        .collect()
}

/// `01:00:00` and `60` are the same limit; only a different duration overrides.
fn same_time_limit(configured: &str, value: &str) -> bool {
    matches!(
        (
            crate::spec::parse_slurm_time_limit(configured),
            crate::spec::parse_slurm_time_limit(value)
        ),
        (Ok(left), Ok(right)) if left == right
    )
}

fn display_value(value: &str) -> String {
    let mut bounded = value.chars().take(96).collect::<String>();
    if value.chars().count() > 96 {
        bounded.push('…');
    }
    format!("{bounded:?}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changed_and_unconfigured_resources_are_advisory_but_equal_values_are_benign() {
        let slurm = SlurmConfig {
            gpus: Some(2),
            ..SlurmConfig::default()
        };
        let report = findings(&slurm, |name| match name {
            "SBATCH_GPUS" => Some("4".into()),
            "SBATCH_MEM_PER_NODE" => Some("8G".into()),
            _ => None,
        });
        assert_eq!(report.len(), 2);
        assert!(report[0].message.contains("overrides slurm.gpus=\"2\""));
        assert!(report[1].message.contains("supplies --mem"));
        assert!(
            report
                .iter()
                .all(|finding| finding.code == "HPC014" && finding.fix.is_none())
        );
        assert!(findings(&slurm, |name| (name == "SBATCH_GPUS").then(|| "2".into())).is_empty());
    }

    #[test]
    fn account_partition_qos_time_and_reservation_overrides_are_reported() {
        let slurm = SlurmConfig {
            account: Some("proj-a".into()),
            time: Some("01:00:00".into()),
            ..SlurmConfig::default()
        };
        let report = findings(&slurm, |name| match name {
            "SBATCH_ACCOUNT" => Some("proj-b".into()),
            "SBATCH_PARTITION" => Some("gpu".into()),
            "SBATCH_QOS" => Some("long".into()),
            "SBATCH_RESERVATION" => Some("maint".into()),
            // The same duration in another notation is not an override.
            "SBATCH_TIMELIMIT" => Some("60".into()),
            _ => None,
        });
        let messages = report
            .iter()
            .map(|finding| finding.message.as_str())
            .collect::<Vec<_>>();
        assert_eq!(report.len(), 4, "{messages:?}");
        assert!(
            messages[0].contains("SBATCH_ACCOUNT=\"proj-b\" overrides slurm.account=\"proj-a\"")
        );
        assert!(messages[1].contains("SBATCH_PARTITION=\"gpu\" supplies --partition"));
        assert!(
            findings(&slurm, |name| (name == "SBATCH_TIMELIMIT")
                .then(|| "2:00:00".into()))[0]
                .message
                .contains("overrides slurm.time=\"01:00:00\"")
        );
    }

    #[test]
    fn unrelated_environment_is_never_read_and_control_characters_are_escaped() {
        let report = findings(&SlurmConfig::default(), |name| {
            assert_ne!(name, "SECRET_TOKEN");
            assert_ne!(name, "SBATCH_JOB_NAME");
            assert_ne!(name, "SBATCH_CPUS_PER_TASK");
            (name == "SBATCH_GRES").then(|| "gpu:2\nsecret".into())
        });
        assert_eq!(report.len(), 1);
        assert!(!report[0].message.contains('\n'));
        assert!(display_value(&"a".repeat(200)).len() < 110);
    }

    #[test]
    fn all_remaining_slurm_override_keys_and_unknown_key_are_handled() {
        let slurm = SlurmConfig {
            gpus_per_node: Some(2),
            gpus_per_task: Some(1),
            cpus_per_gpu: Some(4),
            mem_per_gpu: Some("16G".into()),
            distribution: Some("block".into()),
            hint: Some("nomultithread".into()),
            gpu_bind: Some("closest".into()),
            mem_bind: Some("local".into()),
            constraint: Some("a100".into()),
            ..SlurmConfig::default()
        };
        let report = findings(&slurm, |name| match name {
            "SBATCH_GPUS_PER_NODE" => Some("4".into()),
            "SBATCH_GPUS_PER_TASK" => Some("2".into()),
            "SBATCH_CPUS_PER_GPU" => Some("8".into()),
            "SBATCH_MEM_PER_GPU" => Some("32G".into()),
            "SBATCH_DISTRIBUTION" => Some("cyclic".into()),
            "SBATCH_HINT" => Some("compute_bound".into()),
            "SBATCH_GPU_BIND" => Some("none".into()),
            "SBATCH_MEM_BIND" => Some("rank".into()),
            "SBATCH_CONSTRAINT" => Some("h100".into()),
            _ => None,
        });
        assert_eq!(report.len(), 9);
        assert!(
            report
                .iter()
                .all(|f| f.message.contains("overrides slurm."))
        );
    }

    #[test]
    fn submit_arg_only_variables_including_hyphenless_flags_map_to_submit_args() {
        let report = findings(&SlurmConfig::default(), |name| match name {
            "SBATCH_OVERCOMMIT" => Some("1".into()),
            "SBATCH_EXCLUSIVE" => Some("1".into()),
            "SBATCH_MEM_PER_CPU" => Some("4G".into()),
            "SBATCH_SPREAD_JOB" => Some("1".into()),
            _ => None,
        });
        assert_eq!(report.len(), 4);
        for finding in &report {
            assert_eq!(finding.code, RULE_HPC014.code);
            assert_eq!(finding.field.as_deref(), Some("slurm.submit_args"));
        }
        assert!(
            report
                .iter()
                .any(|f| f.message.contains("supplies --overcommit"))
        );
        assert!(
            report
                .iter()
                .any(|f| f.message.contains("supplies --exclusive"))
        );
    }
}

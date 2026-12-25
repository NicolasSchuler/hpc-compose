//! Bounded inspection of documented sbatch input variables for resources and
//! job placement (account, partition, QOS, time limit, reservation).
//!
//! sbatch environment options override batch-script directives. This module
//! deliberately does not enumerate the process environment or read secrets.

use crate::findings::LintFinding;
use crate::spec::SlurmConfig;

// Documented input names: https://slurm.schedmd.com/sbatch.html#SECTION_INPUT-ENVIRONMENT-VARIABLES
// In particular, SBATCH_NTASKS and SBATCH_CPUS_PER_TASK are not documented inputs.
const RESOURCE_VARIABLES: &[(&str, &str)] = &[
    ("SBATCH_GPUS", "gpus"),
    ("SBATCH_GPUS_PER_NODE", "gpus_per_node"),
    ("SBATCH_GPUS_PER_TASK", "gpus_per_task"),
    ("SBATCH_GRES", "gres"),
    ("SBATCH_CPUS_PER_GPU", "cpus_per_gpu"),
    ("SBATCH_MEM_PER_NODE", "mem"),
    ("SBATCH_MEM_PER_GPU", "mem_per_gpu"),
    ("SBATCH_MEM_PER_CPU", "mem-per-cpu"),
    ("SBATCH_DISTRIBUTION", "distribution"),
    ("SBATCH_HINT", "hint"),
    ("SBATCH_GPU_BIND", "gpu_bind"),
    ("SBATCH_MEM_BIND", "mem_bind"),
    ("SBATCH_CONSTRAINT", "constraint"),
    ("SBATCH_THREADS_PER_CORE", "threads-per-core"),
    ("SBATCH_CORE_SPEC", "core-spec"),
    ("SBATCH_THREAD_SPEC", "thread-spec"),
    ("SBATCH_TRES_PER_TASK", "tres-per-task"),
    ("SBATCH_GRES_FLAGS", "gres-flags"),
    ("SBATCH_OVERCOMMIT", "overcommit"),
    ("SBATCH_EXCLUSIVE", "exclusive"),
    ("SBATCH_USE_MIN_NODES", "use-min-nodes"),
    ("SBATCH_SPREAD_JOB", "spread-job"),
    // Regression: a SBATCH_ACCOUNT exported in ~/.bashrc silently replaced
    // slurm.account.
    ("SBATCH_ACCOUNT", "account"),
    ("SBATCH_PARTITION", "partition"),
    ("SBATCH_QOS", "qos"),
    ("SBATCH_TIMELIMIT", "time"),
    ("SBATCH_RESERVATION", "reservation"),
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
        .filter_map(|(name, field)| {
            let value = read(name)?;
            let configured = match *field {
                "gpus" => slurm.gpus.map(|value| value.to_string()),
                "gpus_per_node" => slurm.gpus_per_node.map(|value| value.to_string()),
                "gpus_per_task" => slurm.gpus_per_task.map(|value| value.to_string()),
                "cpus_per_gpu" => slurm.cpus_per_gpu.map(|value| value.to_string()),
                "gres" => slurm.gres.clone(),
                "mem" => slurm.mem.clone(),
                "mem_per_gpu" => slurm.mem_per_gpu.clone(),
                "distribution" => slurm.distribution.clone(),
                "hint" => slurm.hint.clone(),
                "gpu_bind" => slurm.gpu_bind.clone(),
                "mem_bind" => slurm.mem_bind.clone(),
                "constraint" => slurm.constraint.clone(),
                "account" => slurm.account.clone(),
                "partition" => slurm.partition.clone(),
                "qos" => slurm.qos.clone(),
                "time" => slurm.time.clone(),
                "reservation" => slurm.reservation.clone(),
                _ => None,
            };
            if configured.as_deref() == Some(value.as_str())
                || (*field == "time" && configured.as_deref().is_some_and(|time| same_time_limit(time, &value)))
            {
                return None;
            }
            let effect = configured.map_or_else(
                || format!("supplies --{} outside the declared resource budget", field.replace('_', "-")),
                |configured| format!("overrides slurm.{field}={}", display_value(&configured)),
            );
            Some(LintFinding::warning(
                "HPC014",
                format!(
                    "Submission resource override: {name}={} {effect}. Static resource comparisons describe the configured requests; the submitted allocation can differ.",
                    display_value(&value)
                ),
                None,
                Some(if field.contains('-') { "slurm.submit_args".to_string() } else { format!("slurm.{field}") }),
                format!("Keep {name} if this override is intentional; otherwise unset it before submission and use the supported slurm fields. sbatch environment options take precedence over script directives."),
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
}

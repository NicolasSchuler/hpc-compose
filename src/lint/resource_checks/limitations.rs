//! Scoped reasons for abstaining, kept separate from advisory findings.

use std::collections::BTreeSet;

use crate::findings::{AnalysisLimitation, LimitationScope};

const INCOMPLETE_RESOURCES: &str = "Resource request analysis: some CPU/GPU comparisons are unavailable because explicit resource bounds or task counts are missing, inherited, or ambiguous; omitted requests are not treated as zero.";
const INCOMPLETE_PLACEMENT: &str = "Per-node request analysis: some comparisons are unavailable because node selection or tasks per node are not explicit; total requests are not divided equally across nodes.";
const OPAQUE_OPTIONS: &str = "Resource request analysis: opaque raw Slurm options make the affected resource comparisons unknown.";
const ARITHMETIC_OVERFLOW: &str = "Resource request analysis: arithmetic exceeding the u64 range makes the affected comparison unknown.";
const UNKNOWN_OPENMP: &str = "OpenMP thread analysis: a supplied OMP_NUM_THREADS value is not a positive scalar integer (for example a nested list or unresolved expression); its thread count is unknown.";
const UNKNOWN_OPENMP_OVERRIDES: &str = "OpenMP thread analysis: raw Slurm options or CPUs-per-GPU settings leave environment forwarding or CPU semantics unresolved.";

#[derive(Default)]
pub(super) struct Limitations {
    pub summaries: BTreeSet<&'static str>,
    pub details: BTreeSet<AnalysisLimitation>,
}

impl Limitations {
    pub(super) fn context<'a>(
        &'a mut self,
        rule: &'static str,
        service: Option<&'a str>,
    ) -> LimitationContext<'a> {
        LimitationContext {
            rule,
            service,
            limitations: self,
        }
    }
}

pub(super) struct LimitationContext<'a> {
    rule: &'static str,
    service: Option<&'a str>,
    limitations: &'a mut Limitations,
}

#[derive(Clone, Copy)]
pub(super) enum Reason {
    MissingCpuRequest,
    CpuPerGpu,
    InheritedTaskCount,
    NodeDistribution,
    NodeSelection,
    MissingNodeCount,
    MissingGpuRequest,
    MixedGpuRequests,
    UnsupportedGpuRequest,
    OpaqueOptions,
    Overflow,
    OpenmpValue,
    OpenmpOverride,
}

impl LimitationContext<'_> {
    pub(super) fn record(&mut self, reason: Reason, field: &str, scope: LimitationScope) {
        let path = match self.service {
            Some(service) => format!("services.{service}.x-slurm.{field}"),
            None => format!("x-slurm.{field}"),
        };
        self.record_at(reason, path, scope);
    }

    pub(super) fn record_at(&mut self, reason: Reason, field: String, scope: LimitationScope) {
        let (code, summary, message, recommendation) = match reason {
            Reason::MissingCpuRequest => (
                "missing_cpu_request",
                INCOMPLETE_RESOURCES,
                "CPU comparison is unavailable because cpus_per_task is not explicit.",
                "Declare cpus_per_task if a static CPU comparison is wanted; an omitted request is not zero.",
            ),
            Reason::CpuPerGpu => (
                "unsupported_cpus_per_gpu",
                INCOMPLETE_RESOURCES,
                "CPU comparison is unavailable because CPUs per GPU are outside the supported CPU model.",
                "Review the CPUs-per-GPU request against the effective Slurm allocation; keep this intentional setting if appropriate.",
            ),
            Reason::InheritedTaskCount => (
                "inherited_task_count",
                INCOMPLETE_RESOURCES,
                "The total task count is missing or inherited from Slurm, so total demand cannot be established.",
                "Declare ntasks if the workflow has a fixed task count; otherwise inspect the effective launch on the cluster.",
            ),
            Reason::NodeDistribution => (
                "unresolved_node_distribution",
                INCOMPLETE_PLACEMENT,
                "The request does not establish an unambiguous per-node resource distribution.",
                "Review the node and task distribution. A total request or maximum tasks per node does not establish equal placement.",
            ),
            Reason::NodeSelection => (
                "unresolved_node_selection",
                INCOMPLETE_PLACEMENT,
                "The service's allocation-node indices are unresolved, so node-local comparisons are unavailable.",
                "Use explicit placement only if fixed allocation-node indices match the workflow; otherwise verify the chosen nodes at runtime.",
            ),
            Reason::MissingNodeCount => (
                "missing_node_count",
                INCOMPLETE_RESOURCES,
                "The node count is missing, so a per-node GPU request cannot establish a total request.",
                "Declare nodes if the allocation has a fixed size; otherwise inspect the effective allocation on the cluster.",
            ),
            Reason::MissingGpuRequest => (
                "missing_gpu_request",
                INCOMPLETE_RESOURCES,
                "GPU comparison is unavailable because no explicit GPU request is present.",
                "Declare a GPU request only if the workload needs GPUs; omission remains unknown rather than zero.",
            ),
            Reason::MixedGpuRequests => (
                "mixed_gpu_requests",
                INCOMPLETE_RESOURCES,
                "Multiple GPU request forms are present and their combined meaning is outside the supported model.",
                "Review gpus, gpus_per_node, gpus_per_task and gres together; retain intentional combinations and verify them with Slurm.",
            ),
            Reason::UnsupportedGpuRequest => (
                "unsupported_gpu_request",
                INCOMPLETE_RESOURCES,
                "The GPU request cannot be resolved to a supported positive numeric count.",
                "Supported comparisons use one numeric GPU request or gpu[:type]:count GRES; other forms require site-specific verification.",
            ),
            Reason::OpaqueOptions => (
                "opaque_slurm_options",
                OPAQUE_OPTIONS,
                "Raw Slurm options have unmodelled effects on this resource comparison.",
                "Use typed resource fields where available; verify required site options against the effective allocation and launch.",
            ),
            Reason::Overflow => (
                "arithmetic_overflow",
                ARITHMETIC_OVERFLOW,
                "Resource arithmetic exceeds the u64 range, so this comparison cannot be evaluated.",
                "Review the declared counts and units; the analyzer does not wrap or truncate resource arithmetic.",
            ),
            Reason::OpenmpValue => (
                "non_scalar_openmp_threads",
                UNKNOWN_OPENMP,
                "OMP_NUM_THREADS is not a resolved positive scalar integer; nested thread lists are outside this check.",
                "Use a positive scalar only if that matches the application's threading model; otherwise verify its effective thread settings at startup.",
            ),
            Reason::OpenmpOverride => (
                "unresolved_openmp_launch",
                UNKNOWN_OPENMP_OVERRIDES,
                "Raw Slurm options or CPUs-per-GPU semantics leave the injected OpenMP comparison unresolved.",
                "Verify environment forwarding and the effective CPU request at application startup; retain intentional launch options.",
            ),
        };
        self.limitations.summaries.insert(summary);
        let owner = self.service.map_or_else(
            || "Allocation".to_string(),
            |service| format!("Service '{service}'"),
        );
        self.limitations.details.insert(AnalysisLimitation {
            code: code.into(),
            rule: self.rule.into(),
            service: self.service.map(str::to_string),
            field,
            scope,
            message: format!("{owner}: {message}"),
            recommendation: recommendation.into(),
        });
    }
}

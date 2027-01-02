//! Concurrent allocation-wide and per-node CPU/GPU oversubscription tracking (`HPC010`, `HPC011`).

use std::collections::{BTreeMap, BTreeSet};

use crate::findings::{LimitationScope, LintFinding, StaticAnalysis};
use crate::runtime_plan::RuntimePlan;

use super::estimates::{Amount, Estimate, Requests, Resource};
use super::limitations::{Limitations, Reason};

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ConflictKey {
    code: &'static str,
    contributors: Vec<(String, u64)>,
    capacity: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ConflictScope {
    Allocation,
    SingleNode(u64),
    NodeRange { start: u64, end: u64 },
}

impl ConflictScope {
    fn is_allocation(self) -> bool {
        matches!(self, Self::Allocation)
    }

    pub(super) fn limitation_scope(self) -> LimitationScope {
        if self.is_allocation() {
            LimitationScope::Total
        } else {
            LimitationScope::PerNode
        }
    }

    pub(super) fn describe(self) -> String {
        match self {
            Self::Allocation => "across the allocation".to_string(),
            Self::SingleNode(node) => format!("on allocation node index {node}"),
            Self::NodeRange { start, end } => {
                format!("on each allocation node index {start}-{end}")
            }
        }
    }
}

struct ReportedConflict {
    finding_index: usize,
    scopes: BTreeSet<ConflictScope>,
}

pub(super) struct ConflictAnalyzer<'a> {
    runtime: &'a RuntimePlan,
    requests: Vec<Requests>,
    pub(super) findings: Vec<LintFinding>,
    pub(super) limitations: Limitations,
    reported: BTreeMap<ConflictKey, ReportedConflict>,
}

impl<'a> ConflictAnalyzer<'a> {
    pub(super) fn new(
        runtime: &'a RuntimePlan,
        requests: Vec<Requests>,
        findings: Vec<LintFinding>,
        limitations: Limitations,
    ) -> Self {
        Self {
            runtime,
            requests,
            findings,
            limitations,
            reported: BTreeMap::new(),
        }
    }

    pub(super) fn into_static_analysis(self) -> StaticAnalysis {
        StaticAnalysis {
            findings: self.findings,
            limitations: self
                .limitations
                .summaries
                .into_iter()
                .map(str::to_string)
                .collect(),
            limitation_details: self.limitations.details.into_iter().collect(),
        }
    }

    pub(super) fn compare_total(
        &mut self,
        launching_index: usize,
        active: &[usize],
        capacity: &Estimate,
        resource: Resource,
    ) {
        let Some(capacity) = &capacity.total else {
            return;
        };
        if active
            .iter()
            .any(|&index| self.requests[index].get(resource).total.is_none())
        {
            return;
        }
        self.report_excess(
            launching_index,
            active,
            capacity,
            ConflictScope::Allocation,
            resource,
        );
    }

    pub(super) fn compare_nodes(
        &mut self,
        launching_index: usize,
        active: &[usize],
        capacity: &Estimate,
        resource: Resource,
    ) {
        let Some(capacity) = &capacity.per_node else {
            return;
        };
        // Analyze intervals with identical membership; never enumerate every node
        // of a potentially huge allocation.
        let mut boundaries = BTreeSet::new();
        for &index in active {
            self.requests[index].nodes.add_boundaries(&mut boundaries);
        }
        let boundaries = boundaries.into_iter().collect::<Vec<_>>();
        for interval in boundaries.windows(2) {
            let node = interval[0];
            let mut contributors = Vec::new();
            let mut known = true;
            for &index in active {
                match self.requests[index].nodes.contains(node) {
                    Some(false) => {}
                    Some(true) if self.requests[index].get(resource).per_node.is_some() => {
                        contributors.push(index);
                    }
                    Some(true) | None => {
                        known = false;
                        break;
                    }
                }
            }
            if !known || contributors.is_empty() {
                continue;
            }
            let scope = if interval[1] == node + 1 {
                ConflictScope::SingleNode(node)
            } else {
                ConflictScope::NodeRange {
                    start: node,
                    end: interval[1] - 1,
                }
            };
            self.report_excess(launching_index, &contributors, capacity, scope, resource);
        }
    }

    fn report_excess(
        &mut self,
        launching_index: usize,
        contributor_indices: &[usize],
        capacity: &Amount,
        scope: ConflictScope,
        resource: Resource,
    ) {
        let launching = &self.runtime.ordered_services[launching_index];
        let field = self.requests[launching_index].get(resource).field;
        let amount_for = |index: usize| -> Option<&Amount> {
            let estimate = self.requests[index].get(resource);
            if scope.is_allocation() {
                estimate.total.as_ref()
            } else {
                estimate.per_node.as_ref()
            }
        };
        let Some(total) = contributor_indices.iter().try_fold(0_u64, |sum, &index| {
            let amount = amount_for(index)?;
            sum.checked_add(amount.count)
        }) else {
            self.limitations
                .context(resource.code(), Some(&launching.name))
                .record(Reason::Overflow, field, scope.limitation_scope());
            return;
        };
        if total <= capacity.count {
            return;
        }
        let key = ConflictKey {
            code: resource.code(),
            contributors: contributor_indices
                .iter()
                .filter_map(|&index| {
                    let amount = amount_for(index)?;
                    Some((
                        self.runtime.ordered_services[index].name.clone(),
                        amount.count,
                    ))
                })
                .collect(),
            capacity: capacity.count,
        };
        let previous = self
            .reported
            .entry(key)
            .or_insert_with(|| ReportedConflict {
                finding_index: self.findings.len(),
                scopes: BTreeSet::new(),
            });
        // Keep all affected node scopes with the same arithmetic, while avoiding
        // redundant total evidence and repeated warnings at unrelated launches.
        if scope.is_allocation() && !previous.scopes.is_empty() {
            return;
        }
        if !scope.is_allocation() {
            previous.scopes.remove(&ConflictScope::Allocation);
        }
        if !previous.scopes.insert(scope) {
            return;
        }
        let scope_text = previous
            .scopes
            .iter()
            .map(|item| item.describe())
            .collect::<Vec<_>>()
            .join(" and ");
        let contributions = contributor_indices
            .iter()
            .filter_map(|&index| {
                let amount = amount_for(index)?;
                let name = &self.runtime.ordered_services[index].name;
                Some(format!("'{name}' ({})", amount.calculation))
            })
            .collect::<Vec<_>>()
            .join(" + ");
        let launch_name = self
            .findings
            .get(previous.finding_index)
            .and_then(|finding| finding.service.as_deref())
            .unwrap_or(&launching.name);
        let message = format!(
            "Concurrent {} requests: at launch of '{launch_name}', potentially active services {contributions} request {total} {}s {scope_text}, exceeding the explicit allocation request of {} ({}). This compares declared requests; {}; actual utilization is unknown.",
            resource.label(),
            resource.label(),
            capacity.count,
            capacity.calculation,
            resource.sharing_note()
        );
        if let Some(existing) = self.findings.get_mut(previous.finding_index) {
            existing.message = message;
            return;
        }
        self.findings.push(LintFinding::from_rule(
            resource.rule(),
            message,
            Some(launching.name.clone()),
            Some(format!("services.{}.slurm.{field}", launching.name)),
            Some(
                "Reduce simultaneous step requests, select disjoint node placements where appropriate, or increase the explicit allocation request. Use service_completed_successfully for one-shot services only when sequential execution fits the intended workflow."
                    .to_string(),
            ),
        ));
    }
}

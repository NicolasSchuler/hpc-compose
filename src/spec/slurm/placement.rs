//! Intra-allocation service node-placement selector specifications.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::domain::parse_node_index_ranges;
use crate::spec::interpolate::{InterpolationVars, interpolate_optional_string};

/// First-class service placement selector inside one Slurm allocation.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServicePlacementSpec {
    /// Explicit 0-based allocation node index or range expression (for example `"0"` or `"1-3"`).
    #[serde(default)]
    pub node_range: Option<String>,
    /// Number of allocation nodes assigned to this service.
    #[serde(default)]
    pub node_count: Option<u32>,
    /// Percentage (`1..=100`) of allocation nodes assigned to this service.
    #[serde(default)]
    pub node_percent: Option<u32>,
    /// Name of another service whose resolved node set this service shares.
    #[serde(default)]
    pub share_with: Option<String>,
    /// Optional 0-based starting node index used with `node_count` or `node_percent`.
    #[serde(default)]
    pub start_index: Option<u32>,
    /// Optional 0-based node index/range expression excluded from selection.
    #[serde(default)]
    pub exclude: Option<String>,
    /// Whether this service may overlap nodes assigned to other services.
    #[serde(default)]
    pub allow_overlap: bool,
}

impl ServicePlacementSpec {
    pub(super) fn validate(&self, service_name: &str) -> Result<()> {
        let selector_count = usize::from(self.node_range.is_some())
            + usize::from(self.node_count.is_some())
            + usize::from(self.node_percent.is_some())
            + usize::from(self.share_with.is_some());
        if selector_count != 1 {
            bail!(
                "service '{service_name}' slurm.placement must set exactly one of node_range, node_count, node_percent, or share_with"
            );
        }

        validate_node_index_expr(
            self.node_range.as_deref(),
            &format!("service '{service_name}' slurm.placement.node_range"),
        )?;
        validate_node_index_expr(
            self.exclude.as_deref(),
            &format!("service '{service_name}' slurm.placement.exclude"),
        )?;

        if let Some(count) = self.node_count
            && count == 0
        {
            bail!("service '{service_name}' slurm.placement.node_count must be at least 1");
        }
        if let Some(percent) = self.node_percent
            && !(1..=100).contains(&percent)
        {
            bail!(
                "service '{service_name}' slurm.placement.node_percent must be between 1 and 100"
            );
        }
        if let Some(target) = self.share_with.as_deref() {
            if target.trim().is_empty() {
                bail!("service '{service_name}' slurm.placement.share_with must not be empty");
            }
            if self.start_index.is_some() || self.exclude.is_some() {
                bail!(
                    "service '{service_name}' slurm.placement.share_with cannot be combined with start_index or exclude"
                );
            }
        } else if self.start_index.is_some()
            && self.node_count.is_none()
            && self.node_percent.is_none()
        {
            bail!(
                "service '{service_name}' slurm.placement.start_index is only valid with node_count or node_percent"
            );
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_optional_string(&mut self.node_range, vars)?;
        interpolate_optional_string(&mut self.share_with, vars)?;
        interpolate_optional_string(&mut self.exclude, vars)?;
        Ok(())
    }
}

fn validate_node_index_expr(value: Option<&str>, label: &str) -> Result<()> {
    let Some(value) = value else {
        return Ok(());
    };
    parse_node_index_ranges(value, label)?;
    Ok(())
}

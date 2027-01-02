//! Per-service prologue, epilogue, and failure-policy event hook specs.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::spec::validation::validate_shell_hook_script;

/// Where a per-service hook runs.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ServiceHookContext {
    /// Run the hook in the generated batch-script supervisor on the host.
    #[default]
    Host,
    /// Run the hook inside the service container.
    Container,
}

/// Per-service prologue or epilogue hook.
///
/// YAML accepts either a string shorthand, which defaults to host execution, or
/// an object with explicit `context` and `script` fields.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ServiceHookSpec {
    /// Execution context for this hook.
    pub context: ServiceHookContext,
    /// Shell script body to run for this hook.
    pub script: String,
}

/// Event emitted by the service failure-policy supervisor.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ServiceHookEvent {
    /// A failed service is about to be relaunched by `restart_on_failure`.
    Restart,
    /// A failed service exceeded the rolling restart-window guard.
    WindowExhausted,
}

/// Per-service failure-policy event hook.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceEventHookSpec {
    /// Failure-policy lifecycle event that triggers this hook.
    pub on: ServiceHookEvent,
    /// Execution context (`host` only for event-driven hooks).
    #[serde(default)]
    pub context: ServiceHookContext,
    /// Shell script body executed when the event fires.
    pub script: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawServiceHookSpec {
    Script(String),
    Object(RawServiceHookObject),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawServiceHookObject {
    #[serde(default)]
    context: ServiceHookContext,
    script: String,
}

impl<'de> Deserialize<'de> for ServiceHookSpec {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match RawServiceHookSpec::deserialize(deserializer)? {
            RawServiceHookSpec::Script(script) => Ok(Self {
                context: ServiceHookContext::Host,
                script,
            }),
            RawServiceHookSpec::Object(raw) => Ok(Self {
                context: raw.context,
                script: raw.script,
            }),
        }
    }
}

impl ServiceHookSpec {
    pub(super) fn validate(&self, field: &str) -> Result<()> {
        validate_shell_hook_script(&self.script, field)
    }

    /// Returns true when this hook runs inside the service container.
    #[must_use]
    pub fn is_container(&self) -> bool {
        self.context == ServiceHookContext::Container
    }
}

impl ServiceEventHookSpec {
    pub(super) fn validate(&self, field: &str) -> Result<()> {
        validate_shell_hook_script(&self.script, field)?;
        if self.context != ServiceHookContext::Host {
            bail!(
                "{field}.context must be host; event-driven hooks do not support container context"
            );
        }
        Ok(())
    }
}

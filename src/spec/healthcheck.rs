use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::interpolate::{InterpolationVars, interpolate_string, interpolate_vec_strings};
use super::validation::{
    parse_duration_seconds, parse_healthcheck_argv, parse_http_probe, parse_nc_probe,
};
use crate::spec_error::SpecError;

/// Readiness checks supported by `hpc-compose`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReadinessSpec {
    /// Wait for a fixed amount of time.
    Sleep {
        /// Number of seconds to sleep.
        seconds: u64,
    },
    /// Poll a TCP port.
    Tcp {
        /// Port to connect to.
        port: u16,
        /// Optional host; defaults to localhost inside the job.
        #[serde(default)]
        host: Option<String>,
        /// Optional readiness timeout.
        #[serde(default)]
        timeout_seconds: Option<u64>,
    },
    /// Wait until a pattern appears in the service log.
    Log {
        /// Extended regular expression (POSIX ERE, matched with `grep -E`) to look for in the log.
        pattern: String,
        /// Optional readiness timeout.
        #[serde(default)]
        timeout_seconds: Option<u64>,
    },
    /// Poll an HTTP endpoint.
    Http {
        /// URL to request.
        url: String,
        /// Expected success status code.
        #[serde(default = "default_http_status_code")]
        status_code: u16,
        /// Optional readiness timeout.
        #[serde(default)]
        timeout_seconds: Option<u64>,
    },
}

impl ReadinessSpec {
    pub(super) fn validate(&self, service_name: &str) -> Result<()> {
        let field = format!("service '{service_name}' readiness");
        match self {
            ReadinessSpec::Sleep { .. } => Ok(()),
            ReadinessSpec::Tcp {
                port,
                host,
                timeout_seconds,
            } => {
                if *port == 0 {
                    bail!("{field}.port must be at least 1");
                }
                if host.as_deref().is_some_and(|host| host.trim().is_empty()) {
                    bail!("{field}.host must not be empty");
                }
                if host.as_deref().is_some_and(|host| host.contains('\0')) {
                    bail!("{field}.host must not contain null bytes");
                }
                validate_readiness_timeout(*timeout_seconds, &field)
            }
            ReadinessSpec::Log {
                pattern,
                timeout_seconds,
            } => {
                if pattern.trim().is_empty() {
                    bail!("{field}.pattern must not be empty");
                }
                if pattern.contains('\0') {
                    bail!("{field}.pattern must not contain null bytes");
                }
                validate_readiness_timeout(*timeout_seconds, &field)
            }
            ReadinessSpec::Http {
                url,
                status_code,
                timeout_seconds,
            } => {
                if url.trim().is_empty() {
                    bail!("{field}.url must not be empty");
                }
                if url.contains('\0') {
                    bail!("{field}.url must not contain null bytes");
                }
                if !(100..=599).contains(status_code) {
                    bail!("{field}.status_code must be between 100 and 599");
                }
                validate_readiness_timeout(*timeout_seconds, &field)
            }
        }
    }
}

fn validate_readiness_timeout(timeout_seconds: Option<u64>, field: &str) -> Result<()> {
    if matches!(timeout_seconds, Some(0)) {
        bail!("{field}.timeout_seconds must be at least 1");
    }
    Ok(())
}

/// Compose-compatible healthcheck block accepted as sugar for `readiness`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HealthcheckSpec {
    /// Probe command (`CMD` or `CMD-SHELL`) executed to check readiness.
    #[serde(default)]
    pub test: Option<HealthcheckTest>,
    /// Probe timeout translated into readiness probe timeout.
    #[serde(default)]
    pub timeout: Option<HealthcheckDuration>,
    /// Explicitly disables health checking when set to `true`.
    #[serde(default)]
    pub disable: Option<bool>,
    /// Unsupported Compose `interval` field caught by semantic validation.
    #[serde(default)]
    pub interval: Option<HealthcheckDuration>,
    /// Unsupported Compose `retries` field caught by semantic validation.
    #[serde(default)]
    pub retries: Option<u32>,
    /// Unsupported Compose `start_period` field caught by semantic validation.
    #[serde(default)]
    pub start_period: Option<HealthcheckDuration>,
}

/// Supported healthcheck `test` syntaxes.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum HealthcheckTest {
    /// Compose exec-array form.
    Vec(Vec<String>),
    /// String form, treated like a shell probe.
    String(String),
}

/// Supported healthcheck duration syntaxes.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum HealthcheckDuration {
    /// Numeric seconds.
    Seconds(u64),
    /// Compose duration string such as `30s` or `1m30s`.
    String(String),
}

fn default_http_status_code() -> u16 {
    200
}

impl HealthcheckSpec {
    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        if let Some(test) = &mut self.test {
            test.interpolate(vars)?;
        }
        Ok(())
    }

    pub(super) fn into_readiness(self, service_name: &str) -> Result<Option<ReadinessSpec>> {
        if self.disable.unwrap_or(false) {
            return Ok(None);
        }
        if self.interval.is_some() {
            return Err(SpecError::HealthcheckUnsupportedField {
                service: service_name.to_string(),
                field: "interval".into(),
            }
            .into());
        }
        if self.retries.is_some() {
            return Err(SpecError::HealthcheckUnsupportedField {
                service: service_name.to_string(),
                field: "retries".into(),
            }
            .into());
        }
        if self.start_period.is_some() {
            return Err(SpecError::HealthcheckUnsupportedField {
                service: service_name.to_string(),
                field: "start_period".into(),
            }
            .into());
        }
        let timeout_seconds = self
            .timeout
            .as_ref()
            .map(HealthcheckDuration::to_seconds)
            .transpose()?;
        let test = self
            .test
            .context("healthcheck.test is required unless healthcheck.disable is true")?;
        Ok(Some(test.to_readiness(timeout_seconds)?))
    }
}

impl HealthcheckTest {
    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        match self {
            HealthcheckTest::Vec(items) => interpolate_vec_strings(items, vars),
            HealthcheckTest::String(command) => {
                *command = interpolate_string(command, vars)?;
                Ok(())
            }
        }
    }

    pub(super) fn to_readiness(&self, timeout_seconds: Option<u64>) -> Result<ReadinessSpec> {
        let argv = match self {
            HealthcheckTest::Vec(items) => parse_healthcheck_argv(items)?,
            HealthcheckTest::String(command) => command
                .split_whitespace()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
        };
        if let Some((host, port)) = parse_nc_probe(&argv)? {
            return Ok(ReadinessSpec::Tcp {
                host: Some(host),
                port,
                timeout_seconds,
            });
        }
        if let Some(url) = parse_http_probe(&argv) {
            return Ok(ReadinessSpec::Http {
                url,
                status_code: 200,
                timeout_seconds,
            });
        }
        bail!(
            "healthcheck.test must use a recognized nc, curl, or wget --spider probe; use explicit readiness for other checks"
        )
    }
}

impl HealthcheckDuration {
    pub(super) fn to_seconds(&self) -> Result<u64> {
        match self {
            HealthcheckDuration::Seconds(seconds) => Ok(*seconds),
            HealthcheckDuration::String(raw) => parse_duration_seconds(raw),
        }
    }
}

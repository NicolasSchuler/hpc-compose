//! Service readiness probe specifications and validation.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::interpolate::{InterpolationVars, interpolate_optional_string, interpolate_string};
use super::validation::SpecDuration;

/// Readiness checks supported by `hpc-compose`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReadinessSpec {
    /// Wait for a fixed amount of time.
    Sleep {
        /// Duration to sleep (seconds or duration string such as `5s`).
        duration: SpecDuration,
    },
    /// Poll a TCP port.
    Tcp {
        /// Port to connect to.
        port: u16,
        /// Optional host; defaults to localhost inside the job.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        host: Option<String>,
        /// Optional readiness timeout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<SpecDuration>,
    },
    /// Wait until a pattern appears in the service log.
    Log {
        /// Extended regular expression (POSIX ERE, matched with `grep -E`) to look for in the log.
        pattern: String,
        /// Optional readiness timeout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<SpecDuration>,
    },
    /// Poll an HTTP endpoint.
    Http {
        /// URL to request.
        url: String,
        /// Expected success status code.
        #[serde(default = "default_http_status_code")]
        status_code: u16,
        /// Optional readiness timeout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<SpecDuration>,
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
                timeout,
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
                validate_readiness_timeout(*timeout, &field)
            }
            ReadinessSpec::Log { pattern, timeout } => {
                if pattern.trim().is_empty() {
                    bail!("{field}.pattern must not be empty");
                }
                if pattern.contains('\0') {
                    bail!("{field}.pattern must not contain null bytes");
                }
                validate_readiness_timeout(*timeout, &field)
            }
            ReadinessSpec::Http {
                url,
                status_code,
                timeout,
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
                validate_readiness_timeout(*timeout, &field)
            }
        }
    }

    /// Interpolates `${VAR}` references in `readiness.http.url` and
    /// `readiness.tcp.host`. Regex `readiness.log.pattern` is strictly literal
    /// and never interpolated.
    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        match self {
            ReadinessSpec::Sleep { .. } | ReadinessSpec::Log { .. } => Ok(()),
            ReadinessSpec::Tcp { host, .. } => interpolate_optional_string(host, vars),
            ReadinessSpec::Http { url, .. } => {
                *url = interpolate_string(url, vars)?;
                Ok(())
            }
        }
    }
}

fn validate_readiness_timeout(timeout: Option<SpecDuration>, field: &str) -> Result<()> {
    if matches!(timeout.map(SpecDuration::as_seconds), Some(0)) {
        bail!("{field}.timeout must be at least 1 second");
    }
    Ok(())
}

fn default_http_status_code() -> u16 {
    200
}

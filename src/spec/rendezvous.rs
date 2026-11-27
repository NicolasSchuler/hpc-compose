use std::collections::BTreeMap;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize, de};

use super::interpolate::{
    InterpolationVars, interpolate_optional_string, interpolate_string, interpolate_vec_strings,
};
use crate::domain::{RendezvousNameIssue, rendezvous_env_token_collision, rendezvous_name_issue};

/// Top-level client-side cross-job rendezvous discovery config.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct RendezvousClientConfig {
    pub discover: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub require: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawRendezvousClientConfig {
    Name(String),
    Names(Vec<String>),
    Mapping(RawRendezvousClientMapping),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRendezvousClientMapping {
    #[serde(default)]
    discover: Option<RawRendezvousDiscover>,
    #[serde(default)]
    timeout_seconds: Option<u64>,
    #[serde(default)]
    require: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawRendezvousDiscover {
    Name(String),
    Names(Vec<String>),
}

impl<'de> Deserialize<'de> for RendezvousClientConfig {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        let raw = RawRendezvousClientConfig::deserialize(deserializer)?;
        let config = match raw {
            RawRendezvousClientConfig::Name(name) => Self {
                discover: vec![name],
                timeout_seconds: None,
                require: None,
            },
            RawRendezvousClientConfig::Names(discover) => Self {
                discover,
                timeout_seconds: None,
                require: None,
            },
            RawRendezvousClientConfig::Mapping(mapping) => {
                let discover = match mapping.discover {
                    Some(RawRendezvousDiscover::Name(name)) => vec![name],
                    Some(RawRendezvousDiscover::Names(names)) => names,
                    None => Vec::new(),
                };
                Self {
                    discover,
                    timeout_seconds: mapping.timeout_seconds,
                    require: mapping.require,
                }
            }
        };
        Ok(config)
    }
}

/// Per-service provider-side rendezvous config.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceRendezvousConfig {
    #[serde(default)]
    pub register: Option<RendezvousRegisterConfig>,
}

/// Service registration written under `<cache_dir>/rendezvous/<name>/`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RendezvousRegisterConfig {
    pub name: String,
    pub port: u16,
    #[serde(default)]
    pub protocol: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub ttl_seconds: Option<u64>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

pub(super) fn validate_rendezvous_name(value: &str, field: &str) -> Result<()> {
    match rendezvous_name_issue(value) {
        Some(RendezvousNameIssue::Empty) => bail!("{field} must not be empty"),
        Some(RendezvousNameIssue::ReservedPathComponent) => {
            bail!("{field} must not be '.' or '..'")
        }
        Some(RendezvousNameIssue::UnsupportedCharacter) => {
            bail!("{field} must contain only ASCII letters, digits, '.', '_', or '-'")
        }
        None => Ok(()),
    }
}

pub(super) fn validate_rendezvous_metadata_key(value: &str, field: &str) -> Result<()> {
    match rendezvous_name_issue(value) {
        Some(RendezvousNameIssue::Empty) => bail!("{field} must not be empty"),
        Some(RendezvousNameIssue::UnsupportedCharacter) => {
            bail!("{field} must contain only ASCII letters, digits, '.', '_', or '-'")
        }
        Some(RendezvousNameIssue::ReservedPathComponent) | None => Ok(()),
    }
}

fn validate_rendezvous_protocol(value: Option<&str>, field: &str) -> Result<()> {
    let Some(value) = value else {
        return Ok(());
    };
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
    {
        bail!("{field} must contain only ASCII letters, digits, '+', '-', or '.'");
    }
    Ok(())
}

fn validate_rendezvous_path(value: Option<&str>, field: &str) -> Result<()> {
    let Some(value) = value else {
        return Ok(());
    };
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    if !value.is_empty() && !value.starts_with('/') {
        bail!("{field} must be empty or start with '/'");
    }
    Ok(())
}

impl RendezvousClientConfig {
    pub(super) fn validate(&self) -> Result<()> {
        if self.discover.is_empty() {
            bail!("x-slurm.rendezvous.discover must contain at least one name");
        }
        for (index, name) in self.discover.iter().enumerate() {
            validate_rendezvous_name(name, &format!("x-slurm.rendezvous.discover[{index}]"))?;
        }
        if let Some(collision) =
            rendezvous_env_token_collision(self.discover.iter().map(String::as_str))
        {
            bail!(
                "x-slurm.rendezvous.discover names '{}' and '{}' both map to environment token '{}'; choose names that map to distinct environment tokens",
                collision.first_name,
                collision.second_name,
                collision.token
            );
        }
        if matches!(self.timeout_seconds, Some(0)) {
            bail!("x-slurm.rendezvous.timeout_seconds must be at least 1");
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_vec_strings(&mut self.discover, vars)
    }
}

impl ServiceRendezvousConfig {
    pub(super) fn validate(&self, service_name: &str) -> Result<()> {
        let Some(register) = &self.register else {
            return Ok(());
        };
        register.validate(service_name)
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        if let Some(register) = &mut self.register {
            register.interpolate(vars)?;
        }
        Ok(())
    }
}

impl RendezvousRegisterConfig {
    fn validate(&self, service_name: &str) -> Result<()> {
        validate_rendezvous_name(
            &self.name,
            &format!("service '{service_name}' x-slurm.rendezvous.register.name"),
        )?;
        if self.port == 0 {
            bail!("service '{service_name}' x-slurm.rendezvous.register.port must be at least 1");
        }
        validate_rendezvous_protocol(
            self.protocol.as_deref(),
            &format!("service '{service_name}' x-slurm.rendezvous.register.protocol"),
        )?;
        validate_rendezvous_path(
            self.path.as_deref(),
            &format!("service '{service_name}' x-slurm.rendezvous.register.path"),
        )?;
        if matches!(self.ttl_seconds, Some(0)) {
            bail!(
                "service '{service_name}' x-slurm.rendezvous.register.ttl_seconds must be at least 1"
            );
        }
        for (key, value) in &self.metadata {
            validate_rendezvous_metadata_key(
                key,
                &format!("service '{service_name}' x-slurm.rendezvous.register.metadata key"),
            )?;
            if value.contains('\0') {
                bail!(
                    "service '{service_name}' x-slurm.rendezvous.register.metadata.{key} must not contain null bytes"
                );
            }
        }
        Ok(())
    }

    fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        self.name = interpolate_string(&self.name, vars)?;
        interpolate_optional_string(&mut self.protocol, vars)?;
        interpolate_optional_string(&mut self.path, vars)?;
        for value in self.metadata.values_mut() {
            *value = interpolate_string(value, vars)?;
        }
        Ok(())
    }
}

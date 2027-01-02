//! Centralized redaction of sensitive interpolation and environment values.
//!
//! A value is treated as sensitive if it was resolved through the top-level
//! `secrets:` block ([`ValueOrigin::DeclaredSecret`]) — structural,
//! name-independent redaction — or if its name matches a conservative
//! sensitive-name heuristic. Keeping this in one place ensures `config`,
//! `context`, and inspect output all agree on what is hidden.

mod hostlist;
mod patterns;
mod publish;
mod secrets;

#[cfg(test)]
mod tests;

pub(crate) use hostlist::expand_slurm_hostlist;
pub(crate) use patterns::{RedactKind, extract_command_secret_values, is_sensitive_cli_flag};
pub(crate) use publish::PublishRedactor;
pub use publish::RedactionSummary;
pub(crate) use secrets::{
    REDACTED_CACHE_DIR_PLACEHOLDER, REDACTED_PATH_PLACEHOLDER, REDACTED_PLACEHOLDER, ValueOrigin,
    is_public_image_ref, is_sensitive_name, name_matched_secret_values, redact_env_map,
    redact_freeform_string, redact_value, redact_yaml_value, redacted_image_placeholder,
    redacted_json_value, redacted_yaml_value,
};

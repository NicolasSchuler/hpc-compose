//! JSON Schema surface for hpc-compose compose and settings files.

/// YAML Language Server modeline header associating a compose file with the
/// published hpc-compose JSON Schema in editors (VS Code, JetBrains, Neovim).
#[allow(dead_code)]
pub(crate) const SCHEMA_MODELINE: &str = "# yaml-language-server: $schema=https://nicolasschuler.github.io/hpc-compose/schema/hpc-compose.schema.json";

/// Checked-in JSON Schema for the supported hpc-compose spec surface.
pub(crate) const HPC_COMPOSE_SCHEMA_JSON: &str = include_str!("../schema/hpc-compose.schema.json");

/// Checked-in JSON Schema for the hpc-compose settings.toml file.
pub(crate) const HPC_COMPOSE_SETTINGS_SCHEMA_JSON: &str =
    include_str!("../schema/hpc-compose-settings.schema.json");

/// Returns the checked-in JSON Schema for compose authoring tools.
#[must_use]
pub(crate) fn schema_json() -> &'static str {
    HPC_COMPOSE_SCHEMA_JSON
}

/// Returns the checked-in JSON Schema for settings.toml authoring tools.
#[must_use]
pub(crate) fn settings_schema_json() -> &'static str {
    HPC_COMPOSE_SETTINGS_SCHEMA_JSON
}

/// Returns the YAML Language Server `$schema` modeline comment for compose files.
#[must_use]
#[allow(dead_code)]
pub(crate) fn schema_modeline() -> &'static str {
    SCHEMA_MODELINE
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_modeline_matches_published_schema_id() {
        let parsed: serde_json::Value =
            serde_json::from_str(schema_json()).expect("valid compose schema json");
        let schema_id = parsed["$id"].as_str().expect("schema $id");
        assert_eq!(
            schema_modeline(),
            format!("# yaml-language-server: $schema={schema_id}")
        );
    }
}

//! Layer-0 render leaf emitting an always-on allowlisted `host.json` writer.
//!
//! Captures strictly redaction-safe hardware and runtime facts (never GPU
//! UUIDs/serials, user environment variables, or credentials) regardless of
//! whether `slurm.metrics` is enabled.

const HOST_FACTS_TEMPLATE: &str = include_str!("shell/host_facts.bash");
const AMD_SMI_ROWS_PY: &str = include_str!("shell/amd_smi_rows.py");

pub(super) fn render_host_facts_helpers(out: &mut String) {
    let amd_py = AMD_SMI_ROWS_PY.trim_end_matches('\n');
    let body = HOST_FACTS_TEMPLATE.replace("@AMD_SMI_ROWS_PY@", amd_py);
    out.push_str(&body);
    out.push('\n');
}

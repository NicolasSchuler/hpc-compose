//! Best-effort provenance pinned into each tracked submission record so a run
//! self-describes what produced it: the tool version, the git state of the
//! working tree, and the per-service image reference.
//!
//! Capturing provenance is read-only and laptop-side (static-safe): it never
//! contacts a scheduler and never fabricates a git SHA — git state is `None`
//! outside a working tree or when git is unavailable.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::process_probe::{self, ProbeOptions};

const GIT_PROVENANCE_TIMEOUT: Duration = Duration::from_secs(10);
const GIT_PROVENANCE_MAX_OUTPUT_BYTES: usize = 4 * 1024 * 1024;

/// Redaction-safe profiler/command wrapper provenance recorded per service.
///
/// Stores only the wrapper executable basename (`label`, never full host paths)
/// and a SHA-256 digest over the full wrapper argv (`argv_sha256`) so `diff`
/// and `diff --jobs` can flag profiled vs. unprofiled runs as confounders
/// without leaking host paths or secrets.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ServiceWrapProvenance {
    /// Basename of `wrap[0]` (e.g. `nsys`, `perf`, `likwid-perfctr`).
    pub label: String,
    /// Lowercase hex SHA-256 digest of the full length-prefixed wrapper argv.
    pub argv_sha256: String,
}

/// Derives a redaction-safe tool label (basename only, never full paths) from
/// a wrapper executable token.
#[must_use]
pub fn wrap_tool_label(program: &str) -> String {
    let trimmed = program.trim();
    Path::new(trimmed)
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or(trimmed)
        .to_string()
}

/// Computes redaction-safe wrapper provenance from a resolved wrapper `argv`.
#[must_use]
pub fn service_wrap_provenance(argv: &[String]) -> ServiceWrapProvenance {
    let label = argv
        .first()
        .map(|program| wrap_tool_label(program))
        .unwrap_or_default();
    let mut hasher = Sha256::new();
    for token in argv {
        hasher.update((token.len() as u64).to_le_bytes());
        hasher.update(token.as_bytes());
        hasher.update([0u8]);
    }
    let digest = hasher.finalize();
    let mut argv_sha256 = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(argv_sha256, "{byte:02x}");
    }
    ServiceWrapProvenance { label, argv_sha256 }
}

/// Git state captured at submit time; only populated inside a working tree.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct GitProvenance {
    /// Full lowercase hexadecimal `HEAD` commit SHA at submit time.
    pub sha: String,
    /// `true` when the working tree had uncommitted changes at submit time.
    pub dirty: bool,
    /// Active local branch name at submit time, when attached to a branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

/// Content-addressed digests captured for one service's container image at
/// prepare/submit time.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ResolvedImageDigest {
    /// Lowercase hex SHA-256 of the materialized runtime image artifact
    /// (`.sqsh` or `.sif`) on disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_sha256: Option<String>,
    /// Upstream OCI registry manifest digest (`sha256:...`) when pinned in the
    /// spec reference or reported by the container backend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_digest: Option<String>,
    /// Lowercase hex SHA-256 of the base image artifact (`.sqsh` or `.sif`)
    /// from which a `prepare`-built runtime image was derived, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_artifact_sha256: Option<String>,
    /// Lowercase hex SHA-256 of the canonical `services.<svc>.prepare` recipe when
    /// the runtime image was customized during `prepare`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepare_recipe_sha256: Option<String>,
    /// Verification receipt recorded for the base image under `runtime.verify`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_verification: Option<crate::trust::ContainerVerificationReceipt>,
    /// Verification receipt recorded for the final runtime image under
    /// `runtime.verify`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_verification: Option<crate::trust::ContainerVerificationReceipt>,
}

/// Provenance pinned into a tracked submission record. Descriptive only.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobProvenance {
    /// `hpc-compose` crate version that built and submitted the job.
    pub tool_version: String,
    /// Git working-tree metadata when submitted from inside a git repository.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<GitProvenance>,
    /// Per-service container image references recorded at submit time.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub image_refs: BTreeMap<String, String>,
    /// Per-service resolved container image digests captured during `prepare`
    /// or loaded from committed cache sidecar manifests.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub image_digests: BTreeMap<String, ResolvedImageDigest>,
    /// Staged dataset/model input provenance keyed by URI (`hf://...` or path)
    /// mapping to cache key or content digest when known.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub staged_inputs: BTreeMap<String, String>,
    /// Content hash of the working-tree source snapshot captured at submit (the
    /// CAS key from [`crate::cache::source::stage_source`]). Populated only on
    /// the approval-gated submit path; `None` when source was not snapshotted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_content_hash: Option<String>,
    /// Per-service redaction-safe profiler/command wrapper provenance (`label`
    /// basename + full `argv_sha256`) when `services.<svc>.wrap` or `--wrap`
    /// was active at submit time.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub service_wraps: BTreeMap<String, ServiceWrapProvenance>,
}

/// Collects provenance for a submission: the tool version, the git state of
/// `repo_root` (when it is a working tree), and the per-service image refs.
#[must_use]
pub fn collect_provenance(
    repo_root: &Path,
    tool_version: &str,
    image_refs: BTreeMap<String, String>,
) -> JobProvenance {
    JobProvenance {
        tool_version: tool_version.to_string(),
        git: read_git_provenance(repo_root),
        image_refs,
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: BTreeMap::new(),
    }
}

/// Reads the git HEAD SHA, dirty flag, and branch for `repo_root`. Returns
/// `None` on ANY failure (not a git repo, git missing, no commit, command
/// error) so a fabricated SHA is never written.
#[must_use]
fn read_git_provenance(repo_root: &Path) -> Option<GitProvenance> {
    let sha = git_output(repo_root, &["rev-parse", "HEAD"])?;
    if sha.trim().is_empty() {
        return None;
    }
    let porcelain = git_output(repo_root, &["status", "--porcelain"])?;
    let branch = git_output(repo_root, &["rev-parse", "--abbrev-ref", "HEAD"])
        .map(|branch| branch.trim().to_string())
        .filter(|branch| !branch.is_empty() && branch != "HEAD");
    Some(parse_git_provenance(&sha, &porcelain, branch))
}

/// Pure assembly of a [`GitProvenance`] from raw git outputs, split out so the
/// dirty/branch logic is unit-testable without invoking git.
fn parse_git_provenance(sha: &str, porcelain: &str, branch: Option<String>) -> GitProvenance {
    GitProvenance {
        sha: sha.trim().to_string(),
        dirty: !porcelain.trim().is_empty(),
        branch,
    }
}

fn git_output(repo_root: &Path, args: &[&str]) -> Option<String> {
    git_output_with(
        "git",
        repo_root,
        args,
        ProbeOptions {
            timeout: GIT_PROVENANCE_TIMEOUT,
            max_output_bytes: GIT_PROVENANCE_MAX_OUTPUT_BYTES,
        },
    )
}

fn git_output_with(
    git_bin: &str,
    repo_root: &Path,
    args: &[&str],
    options: ProbeOptions,
) -> Option<String> {
    let mut command = Command::new(git_bin);
    command.arg("-C").arg(repo_root).args(args);
    let output = process_probe::run(&mut command, "git", options).ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_git_provenance_is_none_outside_a_repo() {
        let tmp = tempfile::tempdir().expect("tmp");
        assert!(read_git_provenance(tmp.path()).is_none());
    }

    #[test]
    fn parse_git_provenance_sets_dirty_from_porcelain() {
        let clean = parse_git_provenance("abc123\n", "", Some("main".into()));
        assert_eq!(clean.sha, "abc123");
        assert!(!clean.dirty);
        assert_eq!(clean.branch.as_deref(), Some("main"));

        let dirty = parse_git_provenance("abc123", " M src/x.rs\n", None);
        assert_eq!(dirty.sha, "abc123");
        assert!(dirty.dirty);
        assert!(dirty.branch.is_none());
    }

    #[test]
    fn collect_provenance_always_sets_tool_version_and_image_refs() {
        let tmp = tempfile::tempdir().expect("tmp");
        let mut refs = BTreeMap::new();
        refs.insert("app".to_string(), "docker://x:1".to_string());
        let prov = collect_provenance(tmp.path(), "9.9.9", refs);
        assert_eq!(prov.tool_version, "9.9.9");
        assert_eq!(
            prov.image_refs.get("app").map(String::as_str),
            Some("docker://x:1")
        );
        assert!(prov.git.is_none());
        assert!(prov.source_content_hash.is_none());
    }

    #[test]
    fn with_source_content_hash_sets_field_and_serde_omits_when_none() {
        let prov = collect_provenance(
            std::path::Path::new("/nonexistent"),
            "1.2.3",
            BTreeMap::new(),
        );
        // Omitted from JSON when None (byte-compatible with pre-source records).
        let json = serde_json::to_string(&prov).expect("serialize none");
        assert!(
            !json.contains("source_content_hash"),
            "None source hash must be omitted: {json}"
        );

        // Setting source_content_hash serializes it and round-trips cleanly.
        let mut pinned = prov;
        pinned.source_content_hash = Some("abc123".into());
        assert_eq!(pinned.source_content_hash.as_deref(), Some("abc123"));
        let json = serde_json::to_string(&pinned).expect("serialize some");
        assert!(json.contains("source_content_hash"));
        let parsed: JobProvenance = serde_json::from_str(&json).expect("round trip");
        assert_eq!(parsed, pinned);
    }

    #[test]
    fn old_record_without_source_hash_field_deserializes() {
        // A provenance record written before the field existed must still load.
        let raw = r#"{"tool_version":"0.1.0"}"#;
        let prov: JobProvenance = serde_json::from_str(raw).expect("parse legacy");
        assert_eq!(prov.tool_version, "0.1.0");
        assert!(prov.source_content_hash.is_none());
        assert!(prov.git.is_none());
        assert!(prov.image_refs.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn git_output_enforces_timeout_and_output_limit() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let slow_git = tmp.path().join("slow-git");
        crate::platform::write_test_script(&slow_git, "#!/bin/sh\nsleep 10\n");
        let started = std::time::Instant::now();
        assert!(
            git_output_with(
                slow_git.to_str().expect("utf8 path"),
                tmp.path(),
                &["rev-parse", "HEAD"],
                ProbeOptions {
                    timeout: Duration::from_millis(100),
                    max_output_bytes: 1024,
                },
            )
            .is_none()
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "hanging git provenance command must be terminated at the probe timeout"
        );

        let verbose_git = tmp.path().join("verbose-git");
        crate::platform::write_test_script(
            &verbose_git,
            "#!/bin/sh\nprintf '0123456789abcdef\\n'\n",
        );
        assert!(
            git_output_with(
                verbose_git.to_str().expect("utf8 path"),
                tmp.path(),
                &["status", "--porcelain"],
                ProbeOptions {
                    timeout: Duration::from_secs(5),
                    max_output_bytes: 8,
                },
            )
            .is_none()
        );
        assert_eq!(
            git_output_with(
                verbose_git.to_str().expect("utf8 path"),
                tmp.path(),
                &["rev-parse", "HEAD"],
                ProbeOptions {
                    timeout: Duration::from_secs(5),
                    max_output_bytes: 64,
                },
            )
            .as_deref(),
            Some("0123456789abcdef\n")
        );
    }
}

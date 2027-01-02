//! Content-addressed store (CAS) for staged inputs (datasets and models).
//!
//! This module is the *bare* on-laptop/login-node store: it derives a
//! deterministic on-disk key from a spec, lays staged inputs out under
//! `cache_dir/{datasets,models}/<key>`, and provides a write-through
//! [`ensure_staged_input`] that materializes once and reuses thereafter.
//!
//! It performs **zero network I/O**: materialization is an injected closure, so
//! the actual fetch (e.g. an `hf://` download) lives entirely in the caller.
//! Tracking metadata is recorded through the private sidecar implementation so
//! `cache list`/`cache prune` transparently see staged inputs alongside image
//! artifacts.
//!
//! Atomicity: a fresh build writes its in-directory completion record while
//! materializing in a temporary sibling, then atomically renames that complete
//! generation into place. The sibling tracking sidecar is a rebuildable
//! projection written after publication. A valid completion record heals a
//! missing sidecar; an existing final directory without valid completion
//! metadata is never replaced.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use super::manifest::CacheEntryKind;
use crate::domain::{artifact_cache_key, short_digest_prefix};

mod manifest;
mod store;

pub(super) use manifest::{
    artifact_path_from_sidecar, has_sidecar, is_sidecar_path, sidecar_path_for_cache_kind,
};
#[cfg(test)]
pub(super) use manifest::{
    sidecar_manifest_path_for_suffix, touch as touch_manifest, upsert as upsert_manifest,
};
pub(super) use store::StagedInputCompletion;

pub use crate::domain::{HF_URI_SCHEME, StagedInputKind, validate_hf_repo, validate_hf_revision};

pub(super) fn staged_input_manifest_kind(kind: StagedInputKind) -> CacheEntryKind {
    match kind {
        StagedInputKind::Dataset => CacheEntryKind::Dataset,
        StagedInputKind::Model => CacheEntryKind::Model,
        StagedInputKind::Source => CacheEntryKind::Source,
    }
}

/// The keyable description of a staged input. The *spec* (uri + revision +
/// kind), not the file content, is the primary key — for immutable pinned
/// refs this is sufficient and avoids re-reading large trees. `content_digest`
/// is recorded opportunistically after materialization, when known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedInputSpec {
    /// Source URI of the staged input (e.g. `hf://org/model`).
    pub uri: String,
    /// Pinned revision (e.g. a git tag or commit), when the source provides one.
    pub revision: Option<String>,
    /// Whether this is a dataset or a model.
    pub kind: StagedInputKind,
}

impl StagedInputSpec {
    /// Convenience constructor.
    #[must_use]
    pub fn new(kind: StagedInputKind, uri: impl Into<String>, revision: Option<String>) -> Self {
        StagedInputSpec {
            uri: uri.into(),
            revision,
            kind,
        }
    }
}

/// The sentinel file written by the rendered cluster-side download step once a
/// HuggingFace artifact has been fully fetched into its content-addressed
/// directory. A subsequent job that finds this marker skips the download.
pub const HF_COMPLETE_MARKER: &str = ".hpc-compose-hf-complete";

/// In-directory publication record for login-node staged inputs.
///
/// The record is written into the temporary directory before that directory is
/// atomically renamed into the CAS. Unlike the sibling tracking manifest, its
/// presence therefore proves that the payload and its identifying metadata were
/// published as one generation.
pub const STAGED_COMPLETE_MARKER: &str = ".hpc-compose-staged-complete.json";

/// A parsed, validated `hf://org/name@rev` reference.
///
/// Produced by [`parse_hf_uri`]. The `revision` is mandatory and must be an
/// immutable pin (a commit-SHA-shaped hex string or an explicit tag); floating
/// refs such as `@main` or a bare branch name are rejected at parse time so a
/// rendered job is reproducible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HfArtifactRef {
    /// The HuggingFace repo id (`org/name`), e.g. `meta-llama/Llama-3.1-8B`.
    pub repo: String,
    /// The immutable pinned revision (commit SHA or explicit tag).
    pub revision: String,
    /// Whether this resolves a model or a dataset.
    pub kind: StagedInputKind,
}

impl HfArtifactRef {
    /// Builds the [`StagedInputSpec`] used to derive this ref's cache key/dir.
    #[must_use]
    pub fn staged_input_spec(&self) -> StagedInputSpec {
        StagedInputSpec::new(
            self.kind,
            format!("{HF_URI_SCHEME}{}", self.repo),
            Some(self.revision.clone()),
        )
    }
}

/// Parses and validates an `hf://org/name@rev` URI for the given artifact kind.
///
/// Performs **no** network I/O — this is pure validation/derivation, so it is
/// safe to call at validate/plan/render time on the laptop. The actual download
/// happens cluster-side in the rendered batch script.
///
/// # Errors
///
/// Returns an error when:
/// * the URI does not use the `hf://` scheme,
/// * the repo id is not exactly `org/name` (missing/extra path segments),
/// * the `@rev` pin is missing, or
/// * the revision is a floating ref (`main`, `master`, `HEAD`, or any
///   non-immutable-looking token) rather than an immutable commit SHA / tag.
pub fn parse_hf_uri(raw: &str, kind: StagedInputKind) -> Result<HfArtifactRef> {
    let trimmed = raw.trim();
    let Some(rest) = trimmed.strip_prefix(HF_URI_SCHEME) else {
        anyhow::bail!(
            "must be a HuggingFace URI of the form '{HF_URI_SCHEME}org/name@<immutable-rev>', got '{raw}'"
        );
    };
    if rest.contains("://") {
        anyhow::bail!("'{raw}' is not a valid {HF_URI_SCHEME} URI");
    }

    let Some((repo, revision)) = rest.split_once('@') else {
        anyhow::bail!(
            "{HF_URI_SCHEME} reference '{raw}' must pin an immutable revision with '@<rev>' (e.g. '{HF_URI_SCHEME}org/name@<commit-sha>'); floating refs are not allowed"
        );
    };

    let repo = repo.trim();
    let revision = revision.trim();
    validate_hf_repo(repo).with_context(|| format!("invalid {HF_URI_SCHEME} reference '{raw}'"))?;
    validate_hf_revision(revision)
        .with_context(|| format!("invalid {HF_URI_SCHEME} reference '{raw}'"))?;

    Ok(HfArtifactRef {
        repo: repo.to_string(),
        revision: revision.to_string(),
        kind,
    })
}

/// Target directory expression emitted into a cluster-side HuggingFace
/// staging script.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StageTarget<'a> {
    /// A literal host filesystem path that will be shell-single-quoted.
    LiteralPath(&'a str),
    /// An already-quoted Bash expression (for example `"$CACHE_ROOT/models/<key>"`)
    /// embedded directly without additional single-quoting.
    ShellExpr(&'a str),
}

/// Renders the guarded, cluster-side `huggingface-cli download` shell step for a
/// parsed reference, fetching into `dest` (the content-addressed directory on
/// the shared filesystem).
///
/// The emitted step is idempotent: it only downloads when the
/// [`HF_COMPLETE_MARKER`] sentinel is absent, and writes the marker on success
/// so a repeated job reuses the staged artifact. Datasets pass
/// `--repo-type dataset`; models omit it.
///
/// `HF_HOME`/`HF_HUB_CACHE` are referenced only via `${VAR:-default}` guards and
/// `HF_TOKEN` is **never** written into the returned string — it is imported
/// from the job's runtime environment by `huggingface-cli` itself.
#[must_use]
pub fn render_hf_stage_command(reference: &HfArtifactRef, dest: &str, cli_bin: &str) -> String {
    render_hf_stage_command_for_target(reference, StageTarget::LiteralPath(dest), cli_bin)
}

/// Renders the guarded, cluster-side `huggingface-cli download` shell step for a
/// parsed reference targeting either a literal path or a pre-quoted shell
/// expression.
#[must_use]
pub(crate) fn render_hf_stage_command_for_target(
    reference: &HfArtifactRef,
    target: StageTarget<'_>,
    cli_bin: &str,
) -> String {
    let repo_type_flag = match reference.kind {
        StagedInputKind::Dataset => " --repo-type dataset",
        // hf:// staging only ever produces Model/Dataset; Source never reaches
        // here, but the match must stay total over the shared kind enum.
        StagedInputKind::Model | StagedInputKind::Source => "",
    };
    let bin = shell_single_quote(cli_bin);
    let repo = shell_single_quote(&reference.repo);
    let revision = shell_single_quote(&reference.revision);
    let target = match target {
        StageTarget::LiteralPath(dest) => shell_single_quote(dest),
        StageTarget::ShellExpr(expr) => expr.to_string(),
    };
    let marker = shell_single_quote(HF_COMPLETE_MARKER);

    let kind_word = match reference.kind {
        StagedInputKind::Dataset => "dataset",
        StagedInputKind::Model => "model",
        StagedInputKind::Source => "source",
    };
    let mut out = String::new();
    // Build the progress line from shell-quoted tokens (and a quoted "->" so it
    // is not a redirection). Never interpolate the raw repo/revision/dest: they
    // are attacker-controlled compose input. Validation also confines repo and
    // revision to a shell-safe allowlist, but quote here too (defense in depth).
    out.push_str(&format!(
        "echo {} {repo}@{revision} {} {target}\n",
        shell_single_quote(&format!("Staging in HuggingFace {kind_word}")),
        shell_single_quote("->"),
    ));
    out.push_str(&format!("HF_STAGE_TARGET={target}\n"));
    out.push_str(&format!("HF_STAGE_MARKER=\"$HF_STAGE_TARGET/\"{marker}\n"));
    out.push_str("if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n");
    out.push_str("  mkdir -p \"$(dirname \"$HF_STAGE_TARGET\")\"\n");
    // flock-serialized (best effort), double-checked, download into a temp dir
    // and atomically rename into place — so concurrent array tasks sharing
    // the filesystem never corrupt the CAS dir and a partial tree is never
    // observable as complete (the marker is written strictly last).
    out.push_str("  (\n");
    out.push_str("    if command -v flock >/dev/null 2>&1; then flock 9; fi\n");
    out.push_str("    if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n");
    out.push_str(
        "      hf_tmp=\"$(mktemp -d \"$(dirname \"$HF_STAGE_TARGET\")/.hf-stage.XXXXXX\")\"\n",
    );
    out.push_str(&format!(
        "      {bin} download {repo}{repo_type_flag} --revision {revision} --local-dir \"$hf_tmp\"\n"
    ));
    out.push_str("      rm -rf \"$HF_STAGE_TARGET\"\n");
    out.push_str("      mv \"$hf_tmp\" \"$HF_STAGE_TARGET\"\n");
    out.push_str("      touch \"$HF_STAGE_MARKER\"\n");
    out.push_str("    fi\n");
    out.push_str("  ) 9>\"$HF_STAGE_TARGET.lock\"\n");
    out.push_str("fi\n");
    out
}

/// Single-quotes a value for safe embedding in the rendered shell step.
fn shell_single_quote(value: &str) -> String {
    crate::shell_quote::quote_always_with_backslash_apostrophe(value)
}

/// Whether [`ensure_staged_input`] reused an existing entry or built a new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedInputAction {
    /// A complete entry already existed and was reused (no materialization).
    Reused,
    /// The entry was materialized fresh by the injected closure.
    Built,
}

/// Returned by the injected materialize closure to populate the manifest. Kept
/// as a struct (not a bare `Option<String>`) so future provenance fields can be
/// added without reshaping the closure signature.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StagedInputProof {
    /// A content digest the materializer computed, when available.
    pub content_digest: Option<String>,
}

/// Derives the deterministic 16-hex on-disk key for a staged input.
///
/// Reuses `crate::domain::artifact_cache_key` + `short_digest_prefix` (the
/// same machinery the image cache uses), keyed on the spec — identical
/// (uri, revision, kind) yield the same key; any difference yields a different
/// one. The tool version is intentionally *not* mixed in: a staged input is the
/// upstream content, independent of which tool version fetched it.
#[must_use]
pub fn dataset_cache_key(spec: &StagedInputSpec) -> String {
    let revision = spec.revision.as_deref().unwrap_or("");
    let full = artifact_cache_key(&[
        "staged-input",
        spec.kind.as_dir_segment(),
        &spec.uri,
        revision,
    ]);
    short_digest_prefix(&full).to_string()
}

/// The on-disk directory for a staged input: `cache_dir/{datasets,models}/<key>`.
#[must_use]
pub fn staged_input_dir(cache_dir: &Path, kind: StagedInputKind, key: &str) -> PathBuf {
    cache_dir.join(kind.as_dir_segment()).join(key)
}

pub(super) fn read_staged_completion(staged_dir: &Path) -> Result<Option<StagedInputCompletion>> {
    store::read_staged_completion(staged_dir)
}

/// Returns the recorded content digest from a completed staged-input directory,
/// if present and readable.
pub(crate) fn read_staged_content_digest(staged_dir: &Path) -> Option<String> {
    store::read_staged_completion(staged_dir)
        .ok()
        .flatten()
        .and_then(|record| record.content_digest)
}

/// Write-through staged-input store.
///
/// Returns the staged directory and whether it was [`StagedInputAction::Reused`]
/// or [`StagedInputAction::Built`]:
///
/// * If a complete entry exists, the closure is **not** invoked; its rebuildable
///   sibling tracking manifest is refreshed and `Reused` is returned.
/// * Otherwise the closure materializes into a fresh temp dir, a completion
///   record is written inside it, and the whole generation is atomically renamed
///   into place. A concurrent winner is reused without replacing its payload.
///
/// The closure receives the destination directory (already created and empty)
/// and returns a [`StagedInputProof`]. It must perform **all** I/O for the
/// payload itself; this function never touches the network.
///
/// # Errors
///
/// Returns an error when the store directories cannot be provisioned, the
/// closure fails, the atomic rename fails, or the sidecar manifest cannot be
/// written.
pub fn ensure_staged_input(
    cache_dir: &Path,
    spec: &StagedInputSpec,
    materialize: impl FnOnce(&Path) -> Result<StagedInputProof>,
) -> Result<(PathBuf, StagedInputAction)> {
    store::ensure_staged_input(cache_dir, spec, materialize)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn dataset_spec() -> StagedInputSpec {
        StagedInputSpec::new(
            StagedInputKind::Dataset,
            "hf://org/cifar10",
            Some("v1".into()),
        )
    }

    #[test]
    fn dataset_cache_key_is_deterministic_and_spec_sensitive() {
        let key = dataset_cache_key(&dataset_spec());
        assert_eq!(key, "b54f97fdbdbf08d0");
        assert_eq!(key.len(), 16, "on-disk key must be the 16-hex prefix");
        assert!(key.chars().all(|c| c.is_ascii_hexdigit()));
        // Deterministic for identical specs.
        assert_eq!(key, dataset_cache_key(&dataset_spec()));

        // Differing revision => different key.
        let other_rev = StagedInputSpec::new(
            StagedInputKind::Dataset,
            "hf://org/cifar10",
            Some("v2".into()),
        );
        assert_ne!(key, dataset_cache_key(&other_rev));

        // Differing kind (same uri/revision) => different key.
        let as_model = StagedInputSpec::new(
            StagedInputKind::Model,
            "hf://org/cifar10",
            Some("v1".into()),
        );
        assert_ne!(key, dataset_cache_key(&as_model));

        // Differing uri => different key.
        let other_uri = StagedInputSpec::new(
            StagedInputKind::Dataset,
            "hf://org/mnist",
            Some("v1".into()),
        );
        assert_ne!(key, dataset_cache_key(&other_uri));
    }

    #[test]
    fn staged_input_dir_layout_is_under_kind_segment() {
        let cache = Path::new("/shared/cache");
        let ds = staged_input_dir(cache, StagedInputKind::Dataset, "abc");
        let md = staged_input_dir(cache, StagedInputKind::Model, "abc");
        assert_eq!(ds, Path::new("/shared/cache/datasets/abc"));
        assert_eq!(md, Path::new("/shared/cache/models/abc"));
        assert_eq!(StagedInputKind::Dataset.as_dir_segment(), "datasets");
        assert_eq!(StagedInputKind::Model.as_dir_segment(), "models");
    }

    #[test]
    fn ensure_staged_input_materializes_then_reuses() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let cache = tmp.path();
        let spec = dataset_spec();

        let mut calls = 0;
        let (dir, build_action) = ensure_staged_input(cache, &spec, |dest| {
            calls += 1;
            fs::write(dest.join("data.bin"), b"payload").expect("write payload");
            Ok(StagedInputProof {
                content_digest: Some("sha256:deadbeef".into()),
            })
        })
        .expect("first ensure");
        assert_eq!(build_action, StagedInputAction::Built);
        assert_eq!(calls, 1, "first call materializes");
        assert!(dir.join("data.bin").exists());
        assert!(
            dir.join(STAGED_COMPLETE_MARKER).is_file(),
            "completion record is published with the payload"
        );
        let sidecar = sidecar_manifest_path_for_suffix(&dir, "dataset");
        assert!(sidecar.is_file(), "COMPLETE sidecar written");

        // Sidecar records the spec + proof.
        let manifest = crate::cache::manifest::read_staged_manifest_for_test(&sidecar);
        assert_eq!(manifest.kind, CacheEntryKind::Dataset);
        assert_eq!(manifest.uri.as_deref(), Some("hf://org/cifar10"));
        assert_eq!(manifest.revision.as_deref(), Some("v1"));
        assert_eq!(manifest.content_digest.as_deref(), Some("sha256:deadbeef"));
        let first_used = manifest.last_used_at;

        // Second call with the same spec reuses without invoking the closure.
        std::thread::sleep(std::time::Duration::from_millis(5));
        let (reused_dir, reuse_action) = ensure_staged_input(cache, &spec, |_dest| {
            panic!("must not materialize on reuse");
        })
        .expect("second ensure");
        assert_eq!(reuse_action, StagedInputAction::Reused);
        assert_eq!(reused_dir, dir);
        let manifest_after_reuse = crate::cache::manifest::read_staged_manifest_for_test(&sidecar);
        assert!(
            manifest_after_reuse.last_used_at >= first_used,
            "reuse bumps last_used_at"
        );
    }

    #[test]
    fn parse_hf_uri_accepts_org_name_at_rev() {
        let parsed = parse_hf_uri(
            "hf://meta-llama/Llama-3.1-8B@abc1234def5678",
            StagedInputKind::Model,
        )
        .expect("valid hf uri");
        assert_eq!(parsed.repo, "meta-llama/Llama-3.1-8B");
        assert_eq!(parsed.revision, "abc1234def5678");
        assert_eq!(parsed.kind, StagedInputKind::Model);

        // The derived staged-input spec keys the CAS dir deterministically.
        let spec = parsed.staged_input_spec();
        assert_eq!(spec.uri, "hf://meta-llama/Llama-3.1-8B");
        assert_eq!(spec.revision.as_deref(), Some("abc1234def5678"));
        assert_eq!(spec.kind, StagedInputKind::Model);
    }

    #[test]
    fn parse_hf_uri_rejects_non_hf_scheme() {
        for raw in [
            "s3://bucket/model@abc1234",
            "https://example.com/x@abc1234",
            "/local/path/to/model",
            "meta-llama/Llama-3.1-8B@abc1234",
        ] {
            assert!(
                parse_hf_uri(raw, StagedInputKind::Model).is_err(),
                "expected non-hf scheme to be rejected: {raw}"
            );
        }
    }

    #[test]
    fn parse_hf_uri_requires_immutable_revision() {
        // Missing @rev entirely.
        let err = parse_hf_uri("hf://org/name", StagedInputKind::Model)
            .expect_err("missing rev must error");
        assert!(err.to_string().contains("immutable revision"));

        // Floating / branch refs are hard-rejected: the allowlist accepts only
        // immutable pins, so arbitrary branch names no longer slip through.
        for floating in [
            "main",
            "master",
            "HEAD",
            "latest",
            "dev",
            "release",
            "production",
            "my-feature",
        ] {
            let raw = format!("hf://org/name@{floating}");
            let err = parse_hf_uri(&raw, StagedInputKind::Dataset)
                .expect_err("floating/branch ref must error");
            assert!(
                format!("{err:#}").contains("immutable pin"),
                "branch ref '{floating}' should be rejected: {err:#}"
            );
        }

        // Immutable pins are accepted: short and full commit SHAs, version tags.
        for ok in [
            "abc1234",
            "0123456789abcdef0123456789abcdef01234567",
            "v1.2.0",
            "1.0",
            "v2",
            "v1.0.0-rc.1",
        ] {
            let raw = format!("hf://org/name@{ok}");
            assert!(
                parse_hf_uri(&raw, StagedInputKind::Model).is_ok(),
                "immutable revision '{ok}' should be accepted"
            );
        }

        // A bad repo shape is rejected.
        assert!(parse_hf_uri("hf://only-one-segment@abc1234", StagedInputKind::Model).is_err());
        assert!(parse_hf_uri("hf://a/b/c@abc1234", StagedInputKind::Model).is_err());
        // Shell metacharacters in the repo or revision are rejected (the
        // allowlist closes the injection path before render).
        assert!(parse_hf_uri("hf://org/n$(id)@abc1234", StagedInputKind::Model).is_err());
        assert!(parse_hf_uri("hf://org/name@abc1234$(id)", StagedInputKind::Model).is_err());
    }

    #[test]
    fn render_hf_stage_command_models_vs_datasets() {
        let model = HfArtifactRef {
            repo: "org/model".into(),
            revision: "abc1234".into(),
            kind: StagedInputKind::Model,
        };
        let model_cmd = render_hf_stage_command(&model, "/shared/cache/models/key", "hf-cli");
        assert!(model_cmd.contains("'hf-cli' download 'org/model' --revision 'abc1234'"));
        // Downloads into a temp dir, then atomically renames into place under a
        // best-effort flock so concurrent jobs cannot corrupt the CAS dir.
        assert!(model_cmd.contains("--local-dir \"$hf_tmp\""));
        assert!(model_cmd.contains("mktemp -d"));
        assert!(model_cmd.contains("flock 9"));
        assert!(model_cmd.contains("mv \"$hf_tmp\" \"$HF_STAGE_TARGET\""));
        assert!(!model_cmd.contains("--repo-type"));
        // Guarded by the completion marker, idempotent.
        assert!(model_cmd.contains(HF_COMPLETE_MARKER));
        assert!(model_cmd.contains("if [ ! -e \"$HF_STAGE_MARKER\" ]; then"));
        // Never embeds a secret.
        assert!(!model_cmd.contains("HF_TOKEN"));

        let dataset = HfArtifactRef {
            repo: "org/data".into(),
            revision: "deadbeef".into(),
            kind: StagedInputKind::Dataset,
        };
        let dataset_cmd = render_hf_stage_command(&dataset, "/shared/cache/datasets/key", "hf-cli");
        assert!(dataset_cmd.contains("--repo-type dataset"));
        assert!(dataset_cmd.contains("--revision 'deadbeef'"));
    }

    #[test]
    fn render_hf_stage_commands_preserve_exact_shell_bytes_and_apostrophe_quoting() {
        let cli_bin = "/opt/hf tools/user's huggingface-cli";

        let model = HfArtifactRef {
            repo: "org/model".into(),
            revision: "abc1234".into(),
            kind: StagedInputKind::Model,
        };
        let model_cmd = render_hf_stage_command(&model, "/shared/cache/user's models/key", cli_bin);
        assert_eq!(
            model_cmd,
            concat!(
                "echo 'Staging in HuggingFace model' 'org/model'@'abc1234' '->' '/shared/cache/user'\\''s models/key'\n",
                "HF_STAGE_TARGET='/shared/cache/user'\\''s models/key'\n",
                "HF_STAGE_MARKER=\"$HF_STAGE_TARGET/\"'.hpc-compose-hf-complete'\n",
                "if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n",
                "  mkdir -p \"$(dirname \"$HF_STAGE_TARGET\")\"\n",
                "  (\n",
                "    if command -v flock >/dev/null 2>&1; then flock 9; fi\n",
                "    if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n",
                "      hf_tmp=\"$(mktemp -d \"$(dirname \"$HF_STAGE_TARGET\")/.hf-stage.XXXXXX\")\"\n",
                "      '/opt/hf tools/user'\\''s huggingface-cli' download 'org/model' --revision 'abc1234' --local-dir \"$hf_tmp\"\n",
                "      rm -rf \"$HF_STAGE_TARGET\"\n",
                "      mv \"$hf_tmp\" \"$HF_STAGE_TARGET\"\n",
                "      touch \"$HF_STAGE_MARKER\"\n",
                "    fi\n",
                "  ) 9>\"$HF_STAGE_TARGET.lock\"\n",
                "fi\n",
            )
        );

        let dataset = HfArtifactRef {
            repo: "org/data".into(),
            revision: "deadbeef".into(),
            kind: StagedInputKind::Dataset,
        };
        let dataset_cmd =
            render_hf_stage_command(&dataset, "/shared/cache/user's datasets/key", cli_bin);
        assert_eq!(
            dataset_cmd,
            concat!(
                "echo 'Staging in HuggingFace dataset' 'org/data'@'deadbeef' '->' '/shared/cache/user'\\''s datasets/key'\n",
                "HF_STAGE_TARGET='/shared/cache/user'\\''s datasets/key'\n",
                "HF_STAGE_MARKER=\"$HF_STAGE_TARGET/\"'.hpc-compose-hf-complete'\n",
                "if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n",
                "  mkdir -p \"$(dirname \"$HF_STAGE_TARGET\")\"\n",
                "  (\n",
                "    if command -v flock >/dev/null 2>&1; then flock 9; fi\n",
                "    if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n",
                "      hf_tmp=\"$(mktemp -d \"$(dirname \"$HF_STAGE_TARGET\")/.hf-stage.XXXXXX\")\"\n",
                "      '/opt/hf tools/user'\\''s huggingface-cli' download 'org/data' --repo-type dataset --revision 'deadbeef' --local-dir \"$hf_tmp\"\n",
                "      rm -rf \"$HF_STAGE_TARGET\"\n",
                "      mv \"$hf_tmp\" \"$HF_STAGE_TARGET\"\n",
                "      touch \"$HF_STAGE_MARKER\"\n",
                "    fi\n",
                "  ) 9>\"$HF_STAGE_TARGET.lock\"\n",
                "fi\n",
            )
        );
    }

    #[test]
    fn model_kind_uses_models_segment_and_sidecar() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let cache = tmp.path();
        let spec = StagedInputSpec::new(StagedInputKind::Model, "hf://org/llm", Some("rev".into()));
        let (dir, action) = ensure_staged_input(cache, &spec, |dest| {
            fs::write(dest.join("config.json"), b"{}").expect("write config");
            Ok(StagedInputProof::default())
        })
        .expect("ensure model");
        assert_eq!(action, StagedInputAction::Built);
        assert!(
            dir.starts_with(cache.join("models")),
            "model staged under models/ segment"
        );
        assert!(sidecar_manifest_path_for_suffix(&dir, "model").is_file());
    }

    #[test]
    fn render_hf_stage_command_for_target_supports_shell_expressions_without_extra_quoting() {
        let model = HfArtifactRef {
            repo: "org/model".into(),
            revision: "abc1234".into(),
            kind: StagedInputKind::Model,
        };
        let rendered = render_hf_stage_command_for_target(
            &model,
            StageTarget::ShellExpr("\"$CACHE_ROOT/models/0123456789abcdef\""),
            "hf-cli",
        );
        assert!(rendered.starts_with(
            "echo 'Staging in HuggingFace model' 'org/model'@'abc1234' '->' \"$CACHE_ROOT/models/0123456789abcdef\"\n"
        ));
        assert!(rendered.contains("HF_STAGE_TARGET=\"$CACHE_ROOT/models/0123456789abcdef\"\n"));
        assert!(!rendered.contains("'$CACHE_ROOT"));
    }
}

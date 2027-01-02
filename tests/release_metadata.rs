use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::de::DeserializeOwned;
use serde_json::Value as JsonValue;
use toml::{Table, Value};

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn cargo_manifest() -> Table {
    fs::read_to_string(repo_root().join("Cargo.toml"))
        .expect("read Cargo.toml")
        .parse::<Table>()
        .expect("parse Cargo.toml")
}

fn cargo_package_table() -> toml::value::Table {
    cargo_manifest()["package"]
        .as_table()
        .expect("[package] table")
        .clone()
}

fn cargo_package_string(key: &str) -> String {
    cargo_package_table()[key]
        .as_str()
        .unwrap_or_else(|| panic!("Cargo package {key} should be a string"))
        .to_string()
}

fn homebrew_formula_version() -> String {
    let formula =
        fs::read_to_string(repo_root().join("Formula/hpc-compose.rb")).expect("read formula");
    // The formula has no `version` line: Homebrew reads the version from the URL.
    formula
        .split_once("/releases/download/v")
        .and_then(|(_, rest)| rest.split_once('/'))
        .map(|(version, _)| version.to_string())
        .unwrap_or_else(|| {
            panic!("Formula/hpc-compose.rb should have a /releases/download/v<version>/ URL")
        })
}

fn parse_published_release_marker(raw: &str) -> Option<&str> {
    let marker = raw.strip_suffix('\n').unwrap_or(raw);
    if marker.is_empty() || marker.trim() != marker || marker.contains(['\n', '\r']) {
        return None;
    }
    let version = marker.strip_prefix('v')?;
    let mut parts = version.split('.');
    let valid = (0..3).all(|_| {
        parts
            .next()
            .is_some_and(|part| !part.is_empty() && part.chars().all(|ch| ch.is_ascii_digit()))
    });
    (valid && parts.next().is_none()).then_some(version)
}

fn rust_string_array_const(source: &str, name: &str) -> BTreeSet<String> {
    let marker = format!("const {name}: &[&str] = &[");
    let start = source
        .find(&marker)
        .unwrap_or_else(|| panic!("missing {name} allow-list"))
        + marker.len();
    let rest = &source[start..];
    let end = rest
        .find("];")
        .unwrap_or_else(|| panic!("{name} allow-list should end with ];"));
    rest[..end]
        .split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect()
}

fn json_object_keys(schema: &JsonValue, pointer: &str) -> BTreeSet<String> {
    schema
        .pointer(pointer)
        .unwrap_or_else(|| panic!("schema missing {pointer}"))
        .as_object()
        .unwrap_or_else(|| panic!("schema {pointer} should be an object"))
        .keys()
        .cloned()
        .collect()
}

fn git_tracks_path(path: &str) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(repo_root())
        .args(["ls-files", "--error-unmatch", path])
        .status()
        .is_ok_and(|status| status.success())
}

fn workflow_files() -> Vec<PathBuf> {
    let mut files = fs::read_dir(repo_root().join(".github/workflows"))
        .expect("read workflows directory")
        .map(|entry| entry.expect("workflow entry").path())
        .filter(|path| {
            matches!(
                path.extension().and_then(|ext| ext.to_str()),
                Some("yml" | "yaml")
            )
        })
        .collect::<Vec<_>>();
    files.sort();
    files
}

fn top_level_integration_test_sources() -> Vec<String> {
    let mut files = fs::read_dir(repo_root().join("tests"))
        .expect("read tests directory")
        .map(|entry| entry.expect("test entry").path())
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("rs"))
        .map(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .expect("UTF-8 test source name")
                .to_string()
        })
        .collect::<Vec<_>>();
    files.sort();
    files
}

fn is_sha_pinned_action_reference(reference: &str) -> bool {
    let reference = reference.split('#').next().unwrap_or(reference).trim();
    // A reusable workflow in this repository runs at the calling commit.
    if reference.starts_with("./.github/workflows/") {
        return true;
    }
    let Some((_, revision)) = reference.rsplit_once('@') else {
        return false;
    };
    revision.len() == 40 && revision.chars().all(|ch| ch.is_ascii_hexdigit())
}

#[test]
fn integration_test_sources_are_registered_once_within_binary_budget() {
    let manifest = cargo_manifest();
    assert_eq!(
        manifest["package"]
            .get("autotests")
            .and_then(Value::as_bool),
        Some(false),
        "automatic integration-test discovery must stay disabled"
    );

    let sources = top_level_integration_test_sources();
    let targets = manifest["test"].as_array().expect("[[test]] targets");
    assert!(
        targets.len() <= 3,
        "integration-test binary budget exceeded: found {} explicit targets; group new suites in one of the three existing harnesses",
        targets.len()
    );

    let mut owners = sources
        .iter()
        .cloned()
        .map(|source| (source, Vec::<String>::new()))
        .collect::<BTreeMap<_, _>>();

    for target in targets {
        let target = target.as_table().expect("[[test]] target table");
        let name = target["name"].as_str().expect("test target name");
        let relative_path = Path::new(target["path"].as_str().expect("test target path"));
        let absolute_path = repo_root().join(relative_path);
        assert!(
            absolute_path.is_file(),
            "test target {name} points to missing path {}",
            relative_path.display()
        );

        if relative_path.parent() == Some(Path::new("tests")) {
            let source = relative_path
                .file_name()
                .and_then(|file_name| file_name.to_str())
                .expect("UTF-8 direct test source");
            owners
                .get_mut(source)
                .unwrap_or_else(|| panic!("test target {name} uses unexpected source {source}"))
                .push(name.to_string());
            continue;
        }

        assert_eq!(
            relative_path.parent(),
            Some(Path::new("tests/harnesses")),
            "test target {name} should use a top-level source or a shared harness"
        );
        let harness = fs::read_to_string(&absolute_path).expect("read test harness");
        for source in &sources {
            let marker = format!("#[path = \"../{source}\"]");
            for _ in harness.match_indices(&marker) {
                owners
                    .get_mut(source)
                    .expect("known integration source")
                    .push(name.to_string());
            }
        }
    }

    for (source, source_owners) in owners {
        assert_eq!(
            source_owners.len(),
            1,
            "tests/{source} must be referenced exactly once, found owners {source_owners:?}"
        );
    }
}

fn has_deb_asset(assets: &[Value], source: &str, dest: &str, mode: &str) -> bool {
    assets.iter().any(|asset| {
        asset.as_array().is_some_and(|entries| {
            entries.len() == 3
                && entries[0].as_str() == Some(source)
                && entries[1].as_str() == Some(dest)
                && entries[2].as_str() == Some(mode)
        })
    })
}

fn has_rpm_asset(assets: &[Value], source: &str, dest: &str, mode: &str) -> bool {
    assets.iter().any(|asset| {
        asset.as_table().is_some_and(|entry| {
            entry.get("source").and_then(Value::as_str) == Some(source)
                && entry.get("dest").and_then(Value::as_str) == Some(dest)
                && entry.get("mode").and_then(Value::as_str) == Some(mode)
        })
    })
}

#[test]
fn minimum_rust_version_matches_companions_ci_and_installation_guide() {
    let minimum = cargo_package_string("rust-version");
    for companion in ["hpc-compose-bar", "hpc-compose-mcp"] {
        let manifest = repo_root()
            .join("companions")
            .join(companion)
            .join("Cargo.toml");
        let package = fs::read_to_string(&manifest)
            .expect("read companion manifest")
            .parse::<Table>()
            .expect("parse companion manifest");
        assert_eq!(
            package["package"]["rust-version"].as_str(),
            Some(minimum.as_str()),
            "{} should match the CLI minimum Rust version",
            manifest.display()
        );
    }

    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let ci: serde_norway::Value = serde_norway::from_str(&workflow).expect("parse CI workflow");
    let steps = ci["jobs"]["msrv"]["steps"]
        .as_sequence()
        .expect("MSRV steps");
    assert!(
        steps
            .iter()
            .any(|step| step["with"]["toolchain"].as_str() == Some(minimum.as_str())),
        "CI should build with the minimum Rust version {minimum}"
    );
    let guide = fs::read_to_string(repo_root().join("docs/src/installation.md"))
        .expect("read installation guide");
    assert!(
        guide.contains(&format!("Rust {minimum}")),
        "document the minimum Rust version {minimum} for source builds"
    );
}

#[test]
fn cargo_clippy_lints_dev_profiles_and_deny_policy_stay_in_sync_across_workspaces() {
    let root_manifest = cargo_manifest();
    let root_rust_version = cargo_package_string("rust-version");
    let root_clippy = root_manifest["lints"]["clippy"]
        .as_table()
        .expect("root [lints.clippy]");
    assert_eq!(
        root_clippy.get("unwrap_used").and_then(Value::as_str),
        Some("warn"),
        "root Cargo.toml must enable clippy::unwrap_used = \"warn\""
    );

    let root_dev_profile = root_manifest["profile"]["dev"]
        .as_table()
        .expect("root [profile.dev]");
    assert_eq!(
        root_dev_profile
            .get("build-override")
            .and_then(Value::as_table)
            .and_then(|t| t.get("debug"))
            .and_then(Value::as_bool),
        Some(false),
        "root Cargo.toml must set [profile.dev.build-override] debug = false"
    );

    for rel in [
        "clippy.toml",
        "companions/hpc-compose-bar/clippy.toml",
        "companions/hpc-compose-mcp/clippy.toml",
    ] {
        let clippy_cfg = fs::read_to_string(repo_root().join(rel))
            .unwrap_or_else(|e| panic!("read {rel}: {e}"))
            .parse::<Table>()
            .unwrap_or_else(|e| panic!("parse {rel}: {e}"));
        assert_eq!(
            clippy_cfg
                .get("allow-unwrap-in-tests")
                .and_then(Value::as_bool),
            Some(true),
            "{rel} must set allow-unwrap-in-tests = true"
        );
    }

    for companion in ["hpc-compose-bar", "hpc-compose-mcp"] {
        let manifest_path = repo_root()
            .join("companions")
            .join(companion)
            .join("Cargo.toml");
        let manifest = fs::read_to_string(&manifest_path)
            .expect("read companion manifest")
            .parse::<Table>()
            .expect("parse companion manifest");
        assert_eq!(
            manifest["lints"]["clippy"].as_table(),
            Some(root_clippy),
            "{} [lints.clippy] drifted from root Cargo.toml",
            manifest_path.display()
        );
        assert_eq!(
            manifest["profile"]["dev"].as_table(),
            Some(root_dev_profile),
            "{} [profile.dev*] drifted from root Cargo.toml",
            manifest_path.display()
        );
    }

    let fuzz_manifest = fs::read_to_string(repo_root().join("fuzz/Cargo.toml"))
        .expect("read fuzz/Cargo.toml")
        .parse::<Table>()
        .expect("parse fuzz/Cargo.toml");
    assert_eq!(
        fuzz_manifest["package"]
            .get("rust-version")
            .and_then(Value::as_str),
        Some(root_rust_version.as_str()),
        "fuzz/Cargo.toml rust-version should match root Cargo.toml"
    );
    assert_eq!(
        fuzz_manifest["lints"]["clippy"].as_table(),
        Some(root_clippy),
        "fuzz/Cargo.toml [lints.clippy] should match root Cargo.toml"
    );

    let deny_cfg = fs::read_to_string(repo_root().join("deny.toml"))
        .expect("read deny.toml")
        .parse::<Table>()
        .expect("parse deny.toml");
    assert_eq!(
        deny_cfg["bans"]
            .get("multiple-versions")
            .and_then(Value::as_str),
        Some("warn"),
        "deny.toml must warn on duplicate crate versions"
    );
}

#[test]
fn release_metadata_matches_cargo_package_version() {
    let version = cargo_package_string("version");

    let citation = fs::read_to_string(repo_root().join("CITATION.cff")).expect("read CITATION.cff");
    assert!(
        citation.contains(&format!("version: \"{version}\"")),
        "CITATION.cff version should match Cargo.toml version {version}"
    );
    let unquoted_date_re =
        regex::Regex::new(r"(?m)^date-released: \d{4}-\d{2}-\d{2}$").expect("compile date regex");
    assert!(
        unquoted_date_re.is_match(&citation),
        "CITATION.cff date-released should be an unquoted ISO-8601 YYYY-MM-DD date"
    );

    for json_file in ["codemeta.json", ".zenodo.json"] {
        let doc: JsonValue = serde_json::from_str(
            &fs::read_to_string(repo_root().join(json_file))
                .unwrap_or_else(|e| panic!("read {json_file}: {e}")),
        )
        .unwrap_or_else(|e| panic!("parse {json_file}: {e}"));
        assert_eq!(
            doc["version"].as_str(),
            Some(version.as_str()),
            "{json_file} version should match Cargo.toml version {version}"
        );
    }

    let skill_version = fs::read_to_string(repo_root().join("skills/hpc-compose/VERSION"))
        .expect("read skills/hpc-compose/VERSION");
    assert_eq!(
        skill_version.trim(),
        version,
        "skills/hpc-compose/VERSION should match Cargo.toml version {version}"
    );

    for companion in ["hpc-compose-bar", "hpc-compose-mcp"] {
        let manifest_path = repo_root()
            .join("companions")
            .join(companion)
            .join("Cargo.toml");
        let manifest = fs::read_to_string(&manifest_path)
            .expect("read companion Cargo.toml")
            .parse::<Table>()
            .expect("parse companion Cargo.toml");
        assert_eq!(
            manifest["package"]["version"].as_str(),
            Some(version.as_str()),
            "{} version should match Cargo.toml version {version}",
            manifest_path.display()
        );
    }

    let readme = fs::read_to_string(repo_root().join("README.md")).expect("read README.md");
    assert!(
        readme.contains(&format!("version = {{{version}}}")),
        "README citation snippet should match Cargo.toml version {version}"
    );
    let expected_quickstart_url = format!(
        "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/v{version}/examples/app-redis-worker.yaml"
    );
    assert!(
        readme.contains(&expected_quickstart_url),
        "README quickstart example URL should pin v{version}"
    );
    let raw_url_re = regex::Regex::new(
        r"https://raw\.githubusercontent\.com/NicolasSchuler/hpc-compose/v(\d+\.\d+\.\d+)/",
    )
    .expect("compile raw URL regex");
    for caps in raw_url_re.captures_iter(&readme) {
        assert_eq!(
            &caps[1], version,
            "README.md raw GitHub example URL should not lag behind Cargo.toml version {version}"
        );
    }

    let install_guide = fs::read_to_string(repo_root().join("docs/src/installation.md"))
        .expect("read docs/src/installation.md");
    assert!(
        install_guide.contains(&format!("substitute your chosen tag for `v{version}`")),
        "docs/src/installation.md pinned-release prose should reference v{version}"
    );
    let release_tag_re =
        regex::Regex::new(r"(?m)^RELEASE_TAG=v(\d+\.\d+\.\d+)$").expect("compile tag regex");
    let install_tags: Vec<String> = release_tag_re
        .captures_iter(&install_guide)
        .map(|caps| caps[1].to_string())
        .collect();
    assert!(
        !install_tags.is_empty(),
        "docs/src/installation.md should include RELEASE_TAG=v{version} examples"
    );
    for tag in install_tags {
        assert_eq!(
            tag, version,
            "docs/src/installation.md RELEASE_TAG should match Cargo.toml version {version}"
        );
    }

    let manual =
        fs::read_to_string(repo_root().join("docs/theme/index.hbs")).expect("read manual template");
    assert!(
        manual.contains(&format!("{version} dev")),
        "the development manual should identify the source version {version}"
    );
    assert!(
        manual.contains(&format!("<span>latest · </span>{version}")),
        "the development manual badge should display version {version}"
    );

    let manpage = fs::read_to_string(repo_root().join("man/man1/hpc-compose.1"))
        .expect("read hpc-compose manpage");
    assert!(
        manpage.contains(&format!("hpc\\-compose {version}")),
        "checked-in manpage should match Cargo.toml version {version}"
    );
}

#[test]
fn homebrew_formula_tracks_latest_published_release() {
    let marker = fs::read_to_string(repo_root().join(".github/latest-published-release"))
        .expect("read latest-published release marker");
    let version = parse_published_release_marker(&marker).unwrap_or_else(|| {
        panic!("latest-published release marker must be one vMAJOR.MINOR.PATCH line")
    });
    let formula_version = homebrew_formula_version();
    let formula =
        fs::read_to_string(repo_root().join("Formula/hpc-compose.rb")).expect("read formula");

    assert_eq!(
        formula_version, version,
        "Homebrew formula must match .github/latest-published-release; Cargo.toml may be ahead while main contains unreleased work"
    );
    assert!(
        formula.contains(&format!("/releases/download/v{formula_version}/")),
        "Homebrew formula URLs should point at v{formula_version} release assets"
    );
    assert!(
        formula.contains(&format!(
            "hpc-compose-v{formula_version}-aarch64-apple-darwin.tar.gz"
        )),
        "Homebrew formula should reference the arm64 macOS tarball for its declared version"
    );
    assert!(
        formula.contains(&format!(
            "hpc-compose-v{formula_version}-x86_64-apple-darwin.tar.gz"
        )),
        "Homebrew formula should reference the x86_64 macOS tarball for its declared version"
    );
    assert!(
        formula.contains(&format!(
            "hpc-compose-v{formula_version}-aarch64-unknown-linux-musl.tar.gz"
        )),
        "Homebrew formula should reference the arm64 Linux musl tarball for its declared version"
    );
    assert!(
        formula.contains(&format!(
            "hpc-compose-v{formula_version}-x86_64-unknown-linux-musl.tar.gz"
        )),
        "Homebrew formula should reference the x86_64 Linux musl tarball for its declared version"
    );
}

#[test]
fn latest_published_release_marker_rejects_ambiguous_versions() {
    for invalid in [
        "0.1.52\n",
        "v0.1\n",
        "v0.1.52.0\n",
        "v0.1.x\n",
        " v0.1.52\n",
        "v0.1.52 \n",
        "v0.1.52\nextra\n",
    ] {
        assert!(
            parse_published_release_marker(invalid).is_none(),
            "marker {invalid:?} must be rejected"
        );
    }
    assert_eq!(parse_published_release_marker("v0.1.52\n"), Some("0.1.52"));
}

#[test]
fn changelog_documents_current_release_and_submit_to_up_rename() {
    let version = cargo_package_string("version");
    let changelog =
        fs::read_to_string(repo_root().join("CHANGELOG.md")).expect("read CHANGELOG.md");
    assert!(
        changelog.contains(&format!("## [{version}]")),
        "CHANGELOG.md should contain a release entry for v{version}"
    );
    assert!(
        changelog.contains("submit` -> `up") || changelog.contains("submit -> up"),
        "CHANGELOG.md should document the submit-to-up breaking rename"
    );
}

#[test]
fn schema_allowed_keys_match_spec_validation_allowlists() {
    let validation =
        fs::read_to_string(repo_root().join("src/spec/validation.rs")).expect("read validation.rs");
    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    assert_eq!(
        json_object_keys(&schema, "/properties"),
        rust_string_array_const(&validation, "ROOT_ALLOWED_KEYS"),
        "root schema properties should match ROOT_ALLOWED_KEYS"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/service/properties"),
        rust_string_array_const(&validation, "SERVICE_ALLOWED_KEYS"),
        "service schema properties should match SERVICE_ALLOWED_KEYS"
    );
}

/// Returns the serde field names of a `#[serde(deny_unknown_fields)]` struct,
/// discovered at runtime rather than hand-listed.
///
/// The trick: feed the struct a map whose only key is a sentinel that can never
/// be a real field. `deny_unknown_fields` rejects it on the first key visited,
/// and serde's derived error enumerates every accepted field
/// (`unknown field \`X\`, expected one of \`a\`, \`b\``). We parse that list.
///
/// This stays truthful with zero hand-syncing: `#[serde(rename = "type")]`
/// surfaces as `type`, `#[serde(skip)]` fields (e.g. the injected
/// `software_env` on `SlurmConfig`) are absent from the enum and so never leak
/// into the comparison, and adding/removing a field on the struct moves this
/// set automatically. The struct value is never fully deserialized, so field
/// value types are irrelevant.
///
/// Panics if `T` is not `#[serde(deny_unknown_fields)]` (no rejection) or the
/// error is not the expected "expected one of" shape.
fn serde_deny_unknown_fields<T: DeserializeOwned>() -> BTreeSet<String> {
    const SENTINEL: &str = "__hpc_compose_schema_gate_sentinel__";
    let probe = serde_json::json!({ SENTINEL: JsonValue::Null });
    let message = match serde_json::from_value::<T>(probe) {
        Ok(_) => panic!(
            "struct under test must be #[serde(deny_unknown_fields)] so an unknown \
             field is rejected and the accepted-field list can be recovered"
        ),
        Err(error) => error.to_string(),
    };
    // Everything after "expected" holds the backtick-quoted field list; the
    // sentinel appears before it (`unknown field \`SENTINEL\`, expected ...`)
    // so slicing past "expected" drops it. The trailing " at line/column"
    // suffix carries no backticks and is ignored by the step-by(2) walk.
    let tail = message
        .split_once("expected")
        .map(|(_, rest)| rest)
        .unwrap_or_else(|| panic!("serde error is not an 'expected one of' list: {message}"));
    let fields: BTreeSet<String> = tail
        .split('`')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect();
    assert!(
        !fields.is_empty(),
        "recovered an empty field set from serde error: {message}"
    );
    fields
}

/// Gate every significant nested schema *definition* against the serde field
/// names of the Rust struct it mirrors, so a field added on one side without
/// the other is caught. The existing
/// `schema_allowed_keys_match_spec_validation_allowlists` only polices the root
/// and `service` levels; this covers the hand-synced interior.
///
/// Rust field lists come from [`serde_deny_unknown_fields`] (runtime serde
/// introspection) rather than a second hand-maintained list, so the only
/// hand-synced artifact here is the explicit definition->struct mapping below.
///
/// Covered (schema definition -> struct): runtime/RuntimeConfig,
/// slurm/SlurmConfig, serviceSlurm/ServiceSlurmConfig,
/// secretSource/SecretSpec, scratch/ScratchConfig,
/// cleanup/CleanupConfig, stageIn/StageInConfig, hfStageSource/HfStageSource,
/// stageOut/StageOutConfig, burstBuffer/BurstBufferConfig, metrics/MetricsConfig,
/// watchdog/WatchdogConfig, watchdogResource/WatchdogResourceConfig,
/// artifacts/ArtifactsConfig, artifactBundle/ArtifactBundleSpec,
/// resume/ResumeConfig, notify/NotifyConfig, emailNotify/EmailNotifyConfig,
/// serviceScratch/ServiceScratchConfig, serviceEventHook/ServiceEventHookSpec,
/// servicePlacement/ServicePlacementSpec, mpi/MpiConfig,
/// parallelism/ParallelismConfig, signal/SignalConfig, hostMpi/HostMpiConfig,
/// failurePolicy/ServiceFailurePolicySpec, serviceEnroot/ServiceEnrootConfig,
/// serviceRuntime/ServiceRuntimeConfig, prepare/PrepareSpec,
/// softwareEnv/SoftwareEnvConfig,
/// serviceAssert/ServiceAssertSpec, healthcheck/HealthcheckSpec,
/// dependencyCondition/DependsOnConditionSpec.
///
/// Skipped, with reason:
/// - root `properties` and `service`: their structs (`ComposeSpec`,
///   `ServiceSpec`) do not derive `deny_unknown_fields` (extra `extends`
///   preprocessing) and are already gated by
///   `schema_allowed_keys_match_spec_validation_allowlists`.
/// - Scalar / array / enum / `oneOf` definitions with no single `properties`
///   object: rootExtends, serviceExtends, stringList, nonNegativeInteger,
///   positiveInteger, lineSafeString, arraySpec, jobDependency, command,
///   envFile, environment, duration, secrets,
///   stageMode, signalName, dependsOn,
///   readiness, serviceHook. Their Rust mirrors are custom untagged/tagged
///   enums or newtypes with no derived `deny_unknown_fields` field list to
///   compare.
#[test]
fn schema_nested_definitions_match_spec_struct_fields() {
    use hpc_compose::spec::{
        ArtifactBundleSpec, ArtifactsConfig, BurstBufferConfig, CleanupConfig,
        DependsOnConditionSpec, HfStageSource, HostMpiConfig, JobDependencySpec, MetricsConfig,
        MpiConfig, NotifyConfig, ParallelismConfig, PhaseSpec, PhaseWatchdogOverride, PrepareSpec,
        ResumeConfig, RuntimeConfig, RuntimeIsolationConfig, RuntimeVerifyConfig, ScratchConfig,
        SecretSpec, ServiceAssertSpec, ServiceEventHookSpec, ServiceFailurePolicySpec,
        ServicePlacementSpec, ServiceScratchConfig, ServiceSlurmConfig, SignalConfig, SlurmConfig,
        StageInConfig, StageOutConfig, WatchdogConfig, WatchdogResourceConfig,
    };

    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    macro_rules! assert_definition_matches_struct {
        ($definition_pointer:expr, $struct:ty) => {{
            let schema_keys =
                json_object_keys(&schema, concat!($definition_pointer, "/properties"));
            let struct_keys = serde_deny_unknown_fields::<$struct>();
            assert_eq!(
                schema_keys,
                struct_keys,
                "schema {} properties should match {} serde fields",
                $definition_pointer,
                stringify!($struct),
            );
        }};
    }

    assert_definition_matches_struct!("/definitions/runtime", RuntimeConfig);
    assert_definition_matches_struct!("/definitions/runtimeVerify", RuntimeVerifyConfig);
    assert_definition_matches_struct!("/definitions/runtimeIsolation", RuntimeIsolationConfig);
    assert_definition_matches_struct!("/definitions/slurm", SlurmConfig);
    assert_definition_matches_struct!("/definitions/serviceSlurm", ServiceSlurmConfig);
    assert_definition_matches_struct!("/definitions/secretSource", SecretSpec);
    assert_definition_matches_struct!("/definitions/scratch", ScratchConfig);
    assert_definition_matches_struct!("/definitions/cleanup", CleanupConfig);
    assert_definition_matches_struct!("/definitions/stageIn", StageInConfig);
    assert_definition_matches_struct!("/definitions/hfStageSource", HfStageSource);
    assert_definition_matches_struct!("/definitions/stageOut", StageOutConfig);
    assert_definition_matches_struct!("/definitions/burstBuffer", BurstBufferConfig);
    assert_definition_matches_struct!("/definitions/metrics", MetricsConfig);
    assert_definition_matches_struct!("/definitions/watchdog", WatchdogConfig);
    assert_definition_matches_struct!("/definitions/watchdogResource", WatchdogResourceConfig);
    assert_definition_matches_struct!("/definitions/phase", PhaseSpec);
    assert_definition_matches_struct!("/definitions/phaseWatchdog", PhaseWatchdogOverride);
    assert_definition_matches_struct!("/definitions/artifacts", ArtifactsConfig);
    assert_definition_matches_struct!("/definitions/artifactBundle", ArtifactBundleSpec);
    assert_definition_matches_struct!("/definitions/resume", ResumeConfig);
    assert_definition_matches_struct!("/definitions/notify", NotifyConfig);
    assert_definition_matches_struct!("/definitions/jobDependency", JobDependencySpec);
    assert_definition_matches_struct!("/definitions/serviceScratch", ServiceScratchConfig);
    assert_definition_matches_struct!("/definitions/serviceEventHook", ServiceEventHookSpec);
    assert_definition_matches_struct!("/definitions/servicePlacement", ServicePlacementSpec);
    assert_definition_matches_struct!("/definitions/mpi", MpiConfig);
    assert_definition_matches_struct!("/definitions/parallelism", ParallelismConfig);
    assert_definition_matches_struct!("/definitions/signal", SignalConfig);
    assert_definition_matches_struct!("/definitions/hostMpi", HostMpiConfig);
    assert_definition_matches_struct!("/definitions/failurePolicy", ServiceFailurePolicySpec);
    assert_definition_matches_struct!("/definitions/prepare", PrepareSpec);
    assert_definition_matches_struct!("/definitions/serviceAssert", ServiceAssertSpec);
    assert_definition_matches_struct!("/definitions/dependencyCondition", DependsOnConditionSpec);
}

/// Discovers the exact serde variant spellings of a unit/string Rust enum by
/// feeding a sentinel string and parsing serde's `unknown variant` error.
fn serde_enum_variants<E: DeserializeOwned>() -> BTreeSet<String> {
    const SENTINEL: &str = "__hpc_compose_enum_gate_sentinel__";
    let message = match serde_json::from_value::<E>(JsonValue::String(SENTINEL.into())) {
        Ok(_) => panic!("enum under test must reject unknown sentinel variant"),
        Err(error) => error.to_string(),
    };
    let tail = message
        .split_once("expected")
        .map(|(_, rest)| rest)
        .unwrap_or_else(|| panic!("serde error is not an 'expected one of' list: {message}"));
    let variants: BTreeSet<String> = tail
        .split('`')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect();
    assert!(
        !variants.is_empty(),
        "recovered an empty variant set from serde error: {message}"
    );
    variants
}

/// Discovers the exact serde tag values of an internally tagged Rust enum
/// (`#[serde(tag = "...")]`) by feeding an object with a sentinel tag value.
fn serde_tagged_enum_variants<E: DeserializeOwned>(tag: &str) -> BTreeSet<String> {
    const SENTINEL: &str = "__hpc_compose_tagged_enum_sentinel__";
    let probe = serde_json::json!({ tag: SENTINEL });
    let message = match serde_json::from_value::<E>(probe) {
        Ok(_) => panic!("tagged enum under test must reject unknown sentinel tag"),
        Err(error) => error.to_string(),
    };
    let tail = message
        .split_once("expected")
        .map(|(_, rest)| rest)
        .unwrap_or_else(|| panic!("serde error is not an 'expected one of' list: {message}"));
    let variants: BTreeSet<String> = tail
        .split('`')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect();
    assert!(
        !variants.is_empty(),
        "recovered an empty tagged variant set from serde error: {message}"
    );
    variants
}

fn json_string_enum_set(schema: &JsonValue, pointer: &str) -> BTreeSet<String> {
    schema
        .pointer(pointer)
        .unwrap_or_else(|| panic!("missing schema enum pointer {pointer}"))
        .as_array()
        .unwrap_or_else(|| panic!("schema pointer {pointer} is not an array"))
        .iter()
        .map(|item| {
            item.as_str()
                .unwrap_or_else(|| panic!("schema pointer {pointer} contains non-string {item}"))
                .to_string()
        })
        .collect()
}

fn collect_all_enum_pointers(value: &JsonValue, current: &str, out: &mut BTreeSet<String>) {
    match value {
        JsonValue::Object(map) => {
            for (k, v) in map {
                let next = format!("{current}/{k}");
                if k == "enum" {
                    out.insert(next);
                } else {
                    collect_all_enum_pointers(v, &next, out);
                }
            }
        }
        JsonValue::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                let next = format!("{current}/{idx}");
                collect_all_enum_pointers(item, &next, out);
            }
        }
        _ => {}
    }
}

/// Pins EVERY `"enum"` list and tagged variant union in
/// `schema/hpc-compose.schema.json` against the exact serde variants of the
/// corresponding Rust enums using runtime sentinel introspection (`ARCH-15`),
/// and fails if any new `"enum"` is added to the schema without pinning it.
#[test]
fn schema_enum_lists_match_rust_enums_exhaustively() {
    use hpc_compose::spec::{
        ArtifactCollectPolicy, DependencyCondition, HfStageKind, JobDependencyCondition,
        MetricDirection, MetricsCollector, MpiImplementation, MpiProfile, NotifyEvent,
        PhaseIdleResource, PhaseServiceEvent, PhaseTriggerSpec, ReadinessSpec, RuntimeBackend,
        RuntimeCacheCleanupPolicy, RuntimeGpuPolicy, RuntimeVerifyMethod, ScratchCleanupPolicy,
        ScratchScope, ServiceFailureMode, ServiceHookContext, ServiceHookEvent, SignalName,
        SignalShellTarget, StageMode, StageOutWhen, WatchdogAction,
    };
    use hpc_compose::trust::ContainerTrustPolicy;

    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    let mut pinned_pointers = BTreeSet::new();

    macro_rules! assert_enum_matches {
        ($pointer:expr, $enum_ty:ty) => {{
            assert!(
                pinned_pointers.insert($pointer.to_string()),
                "duplicate enum pointer {}",
                $pointer
            );
            let schema_set = json_string_enum_set(&schema, $pointer);
            let rust_set = serde_enum_variants::<$enum_ty>();
            assert_eq!(
                schema_set,
                rust_set,
                "schema enum {} drifted from Rust enum {}",
                $pointer,
                stringify!($enum_ty),
            );
        }};
    }

    assert_enum_matches!(
        "/definitions/jobDependency/properties/condition/enum",
        JobDependencyCondition
    );
    assert_enum_matches!(
        "/definitions/runtime/properties/backend/enum",
        RuntimeBackend
    );
    assert_enum_matches!("/definitions/runtime/properties/gpu/enum", RuntimeGpuPolicy);
    assert_enum_matches!(
        "/definitions/runtime/properties/verify/oneOf/0/enum",
        ContainerTrustPolicy
    );
    assert_enum_matches!(
        "/definitions/runtimeVerify/properties/policy/enum",
        ContainerTrustPolicy
    );
    assert_enum_matches!(
        "/definitions/runtimeVerify/properties/method/enum",
        RuntimeVerifyMethod
    );
    assert_enum_matches!("/definitions/scratch/properties/scope/enum", ScratchScope);
    assert_enum_matches!(
        "/definitions/scratch/properties/cleanup/enum",
        ScratchCleanupPolicy
    );
    assert_enum_matches!(
        "/definitions/cleanup/properties/runtime_cache/enum",
        RuntimeCacheCleanupPolicy
    );
    assert_enum_matches!("/definitions/stageMode/enum", StageMode);
    assert_enum_matches!(
        "/definitions/hfStageSource/properties/kind/enum",
        HfStageKind
    );
    assert_enum_matches!("/definitions/stageOut/properties/when/enum", StageOutWhen);
    assert_enum_matches!(
        "/definitions/metrics/properties/collectors/items/enum",
        MetricsCollector
    );
    assert_enum_matches!(
        "/definitions/watchdog/properties/action/enum",
        WatchdogAction
    );
    assert_enum_matches!("/definitions/watchdogSpec/oneOf/1/enum", WatchdogAction);
    assert_enum_matches!(
        "/definitions/phase/properties/expect_idle/items/enum",
        PhaseIdleResource
    );
    assert_enum_matches!(
        "/definitions/phaseTrigger/oneOf/1/properties/on/enum",
        PhaseServiceEvent
    );
    assert_enum_matches!(
        "/definitions/artifacts/properties/collect/enum",
        ArtifactCollectPolicy
    );
    assert_enum_matches!("/definitions/notify/properties/on/items/enum", NotifyEvent);
    assert_enum_matches!(
        "/definitions/dependencyCondition/properties/condition/enum",
        DependencyCondition
    );
    assert_enum_matches!(
        "/definitions/serviceHook/oneOf/1/properties/context/enum",
        ServiceHookContext
    );
    assert_enum_matches!(
        "/definitions/serviceEventHook/properties/on/enum",
        ServiceHookEvent
    );
    assert_enum_matches!("/definitions/mpi/properties/profile/enum", MpiProfile);
    assert_enum_matches!(
        "/definitions/mpi/properties/implementation/enum",
        MpiImplementation
    );
    assert_enum_matches!(
        "/definitions/signal/properties/shell/enum",
        SignalShellTarget
    );
    assert_enum_matches!(
        "/definitions/failurePolicy/properties/mode/enum",
        ServiceFailureMode
    );
    assert_enum_matches!(
        "/definitions/extractRule/properties/direction/enum",
        MetricDirection
    );

    // Special-case enums with shorthands, intentional subsets, or numeric aliases:
    // 1. `dependsOn` string shorthand = canonical DependencyCondition + v2 short aliases.
    let depends_on_shorthand_ptr =
        "/definitions/dependsOn/oneOf/1/additionalProperties/oneOf/0/enum";
    pinned_pointers.insert(depends_on_shorthand_ptr.to_string());
    let mut expected_dep_shorthands = serde_enum_variants::<DependencyCondition>();
    for short in ["started", "healthy", "completed_successfully"] {
        expected_dep_shorthands.insert(short.to_string());
    }
    assert_eq!(
        json_string_enum_set(&schema, depends_on_shorthand_ptr),
        expected_dep_shorthands,
        "dependsOn string shorthand enum drifted from DependencyCondition"
    );

    // 2. `serviceEventHook.context` is intentionally restricted to `host` subset of ServiceHookContext.
    let event_hook_ctx_ptr = "/definitions/serviceEventHook/properties/context/enum";
    pinned_pointers.insert(event_hook_ctx_ptr.to_string());
    let event_hook_ctx_set = json_string_enum_set(&schema, event_hook_ctx_ptr);
    let hook_ctx_variants = serde_enum_variants::<ServiceHookContext>();
    assert_eq!(event_hook_ctx_set, BTreeSet::from(["host".to_string()]));
    assert!(event_hook_ctx_set.is_subset(&hook_ctx_variants));

    // 3. `signalName` uses custom untagged deserialization for uppercase names + numeric aliases.
    let signal_str_ptr = "/definitions/signalName/oneOf/0/enum";
    let signal_num_ptr = "/definitions/signalName/oneOf/1/enum";
    pinned_pointers.insert(signal_str_ptr.to_string());
    pinned_pointers.insert(signal_num_ptr.to_string());
    let expected_signal_names: BTreeSet<String> = [
        SignalName::Hup,
        SignalName::Int,
        SignalName::Quit,
        SignalName::Usr1,
        SignalName::Usr2,
        SignalName::Term,
    ]
    .into_iter()
    .map(|sig| sig.as_str().to_string())
    .collect();
    assert_eq!(
        json_string_enum_set(&schema, signal_str_ptr),
        expected_signal_names,
        "signalName string enum drifted from SignalName"
    );
    let num_entries = schema
        .pointer(signal_num_ptr)
        .expect("signalName numeric enum")
        .as_array()
        .expect("numeric array");
    assert_eq!(num_entries.len(), expected_signal_names.len());
    let mut parsed_from_nums = BTreeSet::new();
    for entry in num_entries {
        let parsed: SignalName = serde_json::from_value(entry.clone())
            .unwrap_or_else(|e| panic!("signalName numeric entry {entry} failed to parse: {e}"));
        parsed_from_nums.insert(parsed.as_str().to_string());
    }
    assert_eq!(
        parsed_from_nums, expected_signal_names,
        "signalName numeric aliases must map 1:1 to SignalName variants"
    );

    // 4. Internally tagged enums (`readiness` and `phaseTrigger` `type: const`).
    let readiness_tags: BTreeSet<String> = schema
        .pointer("/definitions/readiness/oneOf")
        .expect("readiness oneOf")
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|v| {
            v.pointer("/properties/type/const")
                .and_then(JsonValue::as_str)
        })
        .map(str::to_string)
        .collect();
    assert_eq!(
        readiness_tags,
        serde_tagged_enum_variants::<ReadinessSpec>("type"),
        "readiness object variants drifted from ReadinessSpec"
    );

    let phase_trigger_tags: BTreeSet<String> = schema
        .pointer("/definitions/phaseTrigger/oneOf")
        .expect("phaseTrigger oneOf")
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|v| {
            v.pointer("/properties/type/const")
                .and_then(JsonValue::as_str)
        })
        .map(str::to_string)
        .collect();
    assert_eq!(
        phase_trigger_tags,
        serde_tagged_enum_variants::<PhaseTriggerSpec>("type"),
        "phaseTrigger object variants drifted from PhaseTriggerSpec"
    );

    // Exhaustiveness guard: EVERY `"enum"` array anywhere in the schema must be pinned above.
    let mut all_schema_enums = BTreeSet::new();
    collect_all_enum_pointers(&schema, "", &mut all_schema_enums);
    assert_eq!(
        all_schema_enums, pinned_pointers,
        "every enum array in schema/hpc-compose.schema.json must be pinned in schema_enum_lists_match_rust_enums_exhaustively"
    );
}

#[test]
fn compose_schema_documents_slurm_and_service_fields_and_validates_memory_and_integer_time() {
    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    for pointer in [
        "/definitions/slurm/properties",
        "/definitions/service/properties",
        "/definitions/serviceSlurm/properties",
    ] {
        let props = schema
            .pointer(pointer)
            .unwrap_or_else(|| panic!("missing {pointer}"))
            .as_object()
            .expect("properties object");
        let missing: Vec<&str> = props
            .iter()
            .filter(|(_, def)| {
                def.get("description")
                    .and_then(JsonValue::as_str)
                    .is_none_or(|d| d.trim().is_empty())
            })
            .map(|(k, _)| k.as_str())
            .collect();
        assert!(
            missing.is_empty(),
            "schema properties under {pointer} missing descriptions: {missing:?}"
        );
    }

    // `slurm.mem`, `slurm.mem_per_gpu`, and `serviceSlurm.mem_per_gpu` must reference
    // `slurmMemory`, whose regex rejects `"4 G"` and `"1.5G"` and accepts `"4G"`/`"512M"`/`"4000"`.
    for ptr in [
        "/definitions/slurm/properties/mem/$ref",
        "/definitions/slurm/properties/mem_per_gpu/$ref",
        "/definitions/serviceSlurm/properties/mem_per_gpu/$ref",
    ] {
        assert_eq!(
            schema.pointer(ptr).and_then(JsonValue::as_str),
            Some("#/definitions/slurmMemory"),
            "{ptr} must reference #/definitions/slurmMemory"
        );
    }
    let mem_pattern = schema
        .pointer("/definitions/slurmMemory/allOf/1/pattern")
        .and_then(JsonValue::as_str)
        .expect("slurmMemory regex pattern");
    let mem_re = regex::Regex::new(mem_pattern).expect("valid slurmMemory regex");
    for valid in ["0", "4000", "512M", "4G", "32GB", "2t", "1024K"] {
        assert!(
            mem_re.is_match(valid),
            "expected slurmMemory to accept {valid:?}"
        );
    }
    for invalid in ["4 G", "1.5G", "4GiB", "G", "", "-4G", "4G "] {
        assert!(
            !mem_re.is_match(invalid),
            "expected slurmMemory to reject {invalid:?}"
        );
    }

    // `walltime` must allow non-negative integer minutes as well as string formats.
    let walltime_branches = schema
        .pointer("/definitions/walltime/oneOf")
        .and_then(JsonValue::as_array)
        .expect("walltime oneOf");
    assert!(
        walltime_branches
            .iter()
            .any(
                |branch| branch.get("type").and_then(JsonValue::as_str) == Some("integer")
                    && branch.get("minimum").and_then(JsonValue::as_i64) == Some(0)
            ),
        "walltime must accept non-negative integer minutes"
    );
    assert!(
        walltime_branches
            .iter()
            .any(|branch| branch.get("type").and_then(JsonValue::as_str) == Some("string")),
        "walltime must continue accepting Slurm time strings"
    );
}

#[test]
fn all_shipped_examples_conform_to_draft07_compose_schema() {
    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    fn validate_node(
        root: &JsonValue,
        schema: &JsonValue,
        instance: &JsonValue,
        path: &str,
    ) -> Vec<String> {
        let mut errors = Vec::new();
        let Some(obj) = schema.as_object() else {
            return errors;
        };
        if let Some(ref_str) = obj.get("$ref").and_then(JsonValue::as_str) {
            let pointer = ref_str.strip_prefix('#').unwrap_or(ref_str);
            let target = root
                .pointer(pointer)
                .unwrap_or_else(|| panic!("unresolved $ref {ref_str}"));
            errors.extend(validate_node(root, target, instance, path));
        }
        if let Some(expected_const) = obj.get("const")
            && instance != expected_const
        {
            errors.push(format!(
                "{path}: expected const {expected_const}, got {instance}"
            ));
        }
        if let Some(enum_vals) = obj.get("enum").and_then(JsonValue::as_array)
            && !enum_vals.contains(instance)
        {
            errors.push(format!(
                "{path}: value {instance} not in enum {enum_vals:?}"
            ));
        }
        if let Some(ty) = obj.get("type").and_then(JsonValue::as_str) {
            let matches_type = match ty {
                "object" => instance.is_object(),
                "array" => instance.is_array(),
                "string" => instance.is_string(),
                "boolean" => instance.is_boolean(),
                "integer" => instance.as_i64().is_some() || instance.as_u64().is_some(),
                "number" => instance.is_number(),
                "null" => instance.is_null(),
                _ => true,
            };
            if !matches_type {
                errors.push(format!("{path}: expected type {ty}, got {instance}"));
                return errors;
            }
        }
        if let Some(s) = instance.as_str() {
            if let Some(min_len) = obj.get("minLength").and_then(JsonValue::as_u64)
                && (s.chars().count() as u64) < min_len
            {
                errors.push(format!("{path}: string shorter than minLength {min_len}"));
            }
            if let Some(max_len) = obj.get("maxLength").and_then(JsonValue::as_u64)
                && (s.chars().count() as u64) > max_len
            {
                errors.push(format!("{path}: string longer than maxLength {max_len}"));
            }
            if let Some(pat) = obj.get("pattern").and_then(JsonValue::as_str) {
                // Allow `${...}` submit-host interpolation expressions in raw examples.
                if !s.contains("${") {
                    let re = regex::Regex::new(pat)
                        .unwrap_or_else(|e| panic!("invalid schema regex {pat}: {e}"));
                    if !re.is_match(s) {
                        errors.push(format!(
                            "{path}: string '{s}' did not match pattern '{pat}'"
                        ));
                    }
                }
            }
        }
        if let Some(n) = instance.as_i64() {
            if let Some(min) = obj.get("minimum").and_then(JsonValue::as_i64)
                && n < min
            {
                errors.push(format!("{path}: {n} < minimum {min}"));
            }
            if let Some(max) = obj.get("maximum").and_then(JsonValue::as_i64)
                && n > max
            {
                errors.push(format!("{path}: {n} > maximum {max}"));
            }
        }
        if let Some(arr) = instance.as_array() {
            if let Some(min_items) = obj.get("minItems").and_then(JsonValue::as_u64)
                && (arr.len() as u64) < min_items
            {
                errors.push(format!("{path}: array shorter than minItems {min_items}"));
            }
            if let Some(max_items) = obj.get("maxItems").and_then(JsonValue::as_u64)
                && (arr.len() as u64) > max_items
            {
                errors.push(format!("{path}: array longer than maxItems {max_items}"));
            }
            if let Some(item_schema) = obj.get("items") {
                for (i, item) in arr.iter().enumerate() {
                    errors.extend(validate_node(
                        root,
                        item_schema,
                        item,
                        &format!("{path}[{i}]"),
                    ));
                }
            }
        }
        if let Some(map) = instance.as_object() {
            if let Some(min_props) = obj.get("minProperties").and_then(JsonValue::as_u64)
                && (map.len() as u64) < min_props
            {
                errors.push(format!(
                    "{path}: object has fewer than {min_props} properties"
                ));
            }
            if let Some(required) = obj.get("required").and_then(JsonValue::as_array) {
                for req in required.iter().filter_map(JsonValue::as_str) {
                    if !map.contains_key(req) {
                        errors.push(format!("{path}: missing required key '{req}'"));
                    }
                }
            }
            if let Some(prop_names) = obj.get("propertyNames") {
                for k in map.keys() {
                    errors.extend(validate_node(
                        root,
                        prop_names,
                        &JsonValue::String(k.clone()),
                        &format!("{path}.{k} (key)"),
                    ));
                }
            }
            let props = obj.get("properties").and_then(JsonValue::as_object);
            let addl = obj.get("additionalProperties");
            for (k, v) in map {
                let child_path = format!("{path}.{k}");
                if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                    errors.extend(validate_node(root, prop_schema, v, &child_path));
                } else if let Some(addl_schema) = addl {
                    if addl_schema == &JsonValue::Bool(false) {
                        errors.push(format!(
                            "{child_path}: additional property '{k}' is forbidden"
                        ));
                    } else if addl_schema.is_object() {
                        errors.extend(validate_node(root, addl_schema, v, &child_path));
                    }
                }
            }
        }
        if let Some(all_of) = obj.get("allOf").and_then(JsonValue::as_array) {
            for sub in all_of {
                errors.extend(validate_node(root, sub, instance, path));
            }
        }
        if let Some(any_of) = obj.get("anyOf").and_then(JsonValue::as_array)
            && !any_of
                .iter()
                .any(|sub| validate_node(root, sub, instance, path).is_empty())
        {
            errors.push(format!("{path}: value did not match anyOf branches"));
        }
        if let Some(one_of) = obj.get("oneOf").and_then(JsonValue::as_array) {
            let matches = one_of
                .iter()
                .filter(|sub| validate_node(root, sub, instance, path).is_empty())
                .count();
            if matches != 1 {
                errors.push(format!(
                    "{path}: value matched {matches} oneOf branches (expected 1): {instance}"
                ));
            }
        }
        if let Some(not_schema) = obj.get("not")
            && validate_node(root, not_schema, instance, path).is_empty()
        {
            errors.push(format!("{path}: value matched forbidden `not` schema"));
        }
        errors
    }

    let examples_dir = repo_root().join("examples");
    let mut entries: Vec<_> = fs::read_dir(&examples_dir)
        .expect("read examples/")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("yaml"))
        .collect();
    entries.sort();
    assert!(!entries.is_empty(), "expected shipped examples/*.yaml");

    for example_path in entries {
        let raw = fs::read_to_string(&example_path).expect("read example");
        let yaml: serde_norway::Value = serde_norway::from_str(&raw).expect("parse example YAML");
        let json: JsonValue = serde_json::to_value(&yaml).expect("YAML -> JSON");
        let errs = validate_node(&schema, &schema, &json, "$");
        assert!(
            errs.is_empty(),
            "example {} failed Draft-07 JSON Schema validation:\n{}",
            example_path.display(),
            errs.join("\n")
        );
    }
}

#[test]
fn settings_schema_matches_context_struct_fields() {
    use hpc_compose::context::{
        BinaryOverrides, CacheSettings, ResourceProfile, Settings, SettingsDefaults,
        SettingsProfile, WatchSettings, WorkspaceSettings,
    };

    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose-settings.schema.json"))
            .expect("read settings schema"),
    )
    .expect("parse settings schema");

    assert_eq!(
        json_object_keys(&schema, "/properties"),
        serde_deny_unknown_fields::<Settings>(),
        "settings schema root properties should match Settings serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/profileDefaults/properties"),
        serde_deny_unknown_fields::<SettingsDefaults>(),
        "settings schema profileDefaults should match SettingsDefaults serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/profileDefaults/properties"),
        serde_deny_unknown_fields::<SettingsProfile>(),
        "settings schema profileDefaults should match SettingsProfile serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/binaryOverrides/properties"),
        serde_deny_unknown_fields::<BinaryOverrides>(),
        "settings schema binaryOverrides should match BinaryOverrides serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/cacheSettings/properties"),
        serde_deny_unknown_fields::<CacheSettings>(),
        "settings schema cacheSettings should match CacheSettings serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/workspaceSettings/properties"),
        serde_deny_unknown_fields::<WorkspaceSettings>(),
        "settings schema workspaceSettings should match WorkspaceSettings serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/resourceProfile/properties"),
        serde_deny_unknown_fields::<ResourceProfile>(),
        "settings schema resourceProfile should match ResourceProfile serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/watchSettings/properties"),
        serde_deny_unknown_fields::<WatchSettings>(),
        "settings schema watchSettings should match WatchSettings serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/trustSettings/properties"),
        serde_deny_unknown_fields::<hpc_compose::context::TrustSettings>(),
        "settings schema trustSettings should match TrustSettings serde fields"
    );
    // Schema must mirror runtime validation forbidding both compose_file and non-empty compose_files.
    let profile_not = schema
        .pointer("/definitions/profileDefaults/not")
        .expect("profileDefaults must forbid combining compose_file and non-empty compose_files");
    assert_eq!(
        profile_not["required"],
        serde_json::json!(["compose_file", "compose_files"])
    );
    assert_eq!(
        profile_not["properties"]["compose_files"]["minItems"],
        serde_json::json!(1)
    );
}

#[test]
fn root_generated_sbatch_artifacts_stay_out_of_the_repo() {
    let artifact = repo_root().join("hpc-compose-run.sbatch");
    assert!(
        !(artifact.exists() && git_tracks_path("hpc-compose-run.sbatch")),
        "generated root hpc-compose-run.sbatch artifact should not exist as a tracked file"
    );
    let gitignore = fs::read_to_string(repo_root().join(".gitignore")).expect("read .gitignore");
    assert!(
        gitignore.lines().any(|line| line.trim() == "/*.sbatch"),
        ".gitignore should ignore generated root-level sbatch scripts"
    );
}

const PINNED_BROAD_COVERAGE_REGEX: &str = "(^|/)commands/runtime/|(^|/)output/mod\\.rs$|(^|/)term\\.rs$|(^|/)progress\\.rs$|(^|/)manpages\\.rs$|(^|/)main\\.rs$|(^|/)cli/";
const PINNED_STRICT_COVERAGE_REGEX: &str = "(^|/)cli/commands/|(^|/)main\\.rs$";

#[test]
fn coverage_gate_strict_and_broad_run_in_both_justfile_and_ci() {
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let ci_workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml");

    let strict_floor = format!("--ignore-filename-regex '{PINNED_STRICT_COVERAGE_REGEX}'");
    let broad_core_gate = format!("--ignore-filename-regex '{PINNED_BROAD_COVERAGE_REGEX}'");

    // Both gates must run in CI AND be mirrored by `just release-check`, so a green
    // `just ci` cannot hide a core-logic coverage regression that only the broad
    // 95/94/93 gate (CI Coverage job) would catch. CONTRIBUTING promises "the just
    // recipes mirror the main CI gates"; this keeps that promise honest.
    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(&strict_floor),
            "{label} should enforce the strict whole-crate coverage floor (94/93/92)"
        );
        assert!(
            content.contains(&broad_core_gate),
            "{label} should enforce the anchored broad core-logic coverage gate (95/94/93)"
        );
    }
}

/// Collapse a shell snippet to a single canonical line so the same pinned
/// literal matches both the one-line `justfile` recipe and the backslash-
/// continued multi-line `ci.yml` step. Line-continuation `\` + newline pairs
/// are dropped first (the coverage regexes themselves only ever use `\.`/`\$`,
/// never `\` immediately before a newline), then all remaining whitespace runs
/// collapse to single spaces.
fn normalize_shell_command(content: &str) -> String {
    content
        .replace("\\\r\n", " ")
        .replace("\\\n", " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn coverage_gate_exclusion_lists_are_pinned_verbatim() {
    // The exclusion list is the load-bearing part of each gate: every file added
    // to it silently shrinks the coverage denominator. These literals are pinned
    // on purpose. Any addition/removal is a DELIBERATE, REVIEWED decision --
    // update this test in the SAME PR that changes the gate and justify the
    // exclusion in the commit message. Do not "just make the test pass".
    let broad_exclusion = format!("--ignore-filename-regex '{PINNED_BROAD_COVERAGE_REGEX}'");
    let strict_exclusion = format!("--ignore-filename-regex '{PINNED_STRICT_COVERAGE_REGEX}'");

    let justfile = normalize_shell_command(
        &fs::read_to_string(repo_root().join("justfile")).expect("read justfile"),
    );
    let ci_workflow = normalize_shell_command(
        &fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml"),
    );

    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(&broad_exclusion),
            "{label} broad-gate exclusion list drifted from the pinned value. If this \
             was intentional, update coverage_gate_exclusion_lists_are_pinned_verbatim \
             in this PR and justify the exclusion change in the commit message."
        );
        assert!(
            content.contains(&strict_exclusion),
            "{label} strict-gate exclusion list drifted from the pinned value. If this \
             was intentional, update coverage_gate_exclusion_lists_are_pinned_verbatim \
             in this PR and justify the exclusion change in the commit message."
        );
    }
}

#[test]
fn coverage_gate_thresholds_are_pinned_against_silent_lowering() {
    // Pin each gate's exclusion regex TOGETHER WITH its numeric floors as one
    // contiguous command, so silently lowering a `--fail-under-*` threshold (or
    // attaching the wrong regex to a set of floors) breaks the build. To
    // deliberately RAISE a floor (ratcheting is future work), update only the
    // pinned numbers below -- that is the sole intended edit to this test.
    let broad_gate = format!(
        "--ignore-filename-regex '{PINNED_BROAD_COVERAGE_REGEX}' --fail-under-lines 95 --fail-under-regions 94 --fail-under-functions 93"
    );
    let strict_gate = format!(
        "--ignore-filename-regex '{PINNED_STRICT_COVERAGE_REGEX}' --fail-under-lines 94 --fail-under-regions 93 --fail-under-functions 92"
    );
    let prod_only_gate = format!(
        "python3 scripts/check_coverage.py lcov.info --ignore-filename-regex '{PINNED_STRICT_COVERAGE_REGEX}' --fail-under-lines 94 --fail-under-functions 92 --write-filtered lcov.prod.info --by-module"
    );

    let bar_prod_gate =
        "--repo-root companions/hpc-compose-bar --fail-under-lines 94 --fail-under-functions 90";
    let mcp_prod_gate =
        "--repo-root companions/hpc-compose-mcp --fail-under-lines 94 --fail-under-functions 88";

    let justfile_raw = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let ci_raw =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml");
    let justfile = normalize_shell_command(&justfile_raw);
    let ci_workflow = normalize_shell_command(&ci_raw);

    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(&broad_gate),
            "{label} broad gate must keep floors lines>=95/regions>=94/functions>=93 on \
             its pinned exclusion regex; a threshold was lowered or the regex changed. \
             Raising a floor is fine -- update the pinned numbers here in the same PR."
        );
        assert!(
            content.contains(&strict_gate),
            "{label} strict gate must keep floors lines>=94/regions>=93/functions>=92 on \
             its pinned exclusion regex; a threshold was lowered or the regex changed. \
             Raising a floor is fine -- update the pinned numbers here in the same PR."
        );
        assert!(
            content.contains(&prod_only_gate),
            "{label} production-only coverage gate must keep lines>=94, functions>=92, \
             and --write-filtered lcov.prod.info on its pinned exclusion regex; \
             a threshold was lowered or the flags changed."
        );
        assert!(
            content.contains(bar_prod_gate),
            "{label} must enforce hpc-compose-bar production-only coverage floors lines>=94/functions>=90"
        );
        assert!(
            content.contains(mcp_prod_gate),
            "{label} must enforce hpc-compose-mcp production-only coverage floors lines>=94/functions>=88"
        );
    }

    for artifact_path in [
        "lcov.prod.info",
        "target/lcov-bar.prod.info",
        "target/lcov-mcp.prod.info",
    ] {
        assert!(
            ci_raw.contains(artifact_path),
            "CI coverage job should upload the filtered production-only {artifact_path} artifact"
        );
    }
}

#[test]
fn companion_rustdoc_swift_warnings_and_ruff_gates_stay_in_sync() {
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let ci_raw =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml");

    for companion in ["companions/hpc-compose-bar", "companions/hpc-compose-mcp"] {
        assert!(
            justfile.contains(&format!(
                "(cd {companion} && RUSTDOCFLAGS=\"-D warnings\" cargo doc --locked --no-deps)"
            )),
            "justfile docs-check should enforce rustdoc -D warnings on {companion}"
        );
        assert!(
            ci_raw.contains(&format!("(cd {companion} && cargo doc --locked --no-deps)")),
            "ci.yml docs job should enforce rustdoc -D warnings on {companion}"
        );
    }
    assert!(
        justfile
            .matches("RUSTDOCFLAGS=\"-D warnings\" cargo doc --locked --no-deps")
            .count()
            >= 4,
        "justfile should run companion rustdoc -D warnings in both companions-check and docs-check"
    );
    assert!(
        ci_raw
            .matches("RUSTDOCFLAGS=\"-D warnings\" cargo doc --locked --no-deps")
            .count()
            >= 2,
        "ci.yml companions job should run rustdoc -D warnings for both companions"
    );

    let swift_cmd = "swift build -Xswiftc -warnings-as-errors && swift test -Xswiftc -warnings-as-errors && swift run hpc-compose-bar-selftest";
    assert!(
        justfile.contains(swift_cmd),
        "justfile companions-check must run Swift build/test with -warnings-as-errors plus selftest"
    );
    assert!(
        ci_raw.contains(swift_cmd),
        "ci.yml macos-authoring must run Swift build/test with -warnings-as-errors plus selftest"
    );

    assert!(
        justfile.contains("ruff check ."),
        "justfile lint must run ruff check ."
    );
    assert!(
        ci_raw.contains("python-lint:")
            && ci_raw.contains("RUFF_SHA256:")
            && ci_raw.contains("ruff check ."),
        "ci.yml must run SHA-256 verified ruff check . in python-lint"
    );
    let ci: serde_norway::Value = serde_norway::from_str(&ci_raw).expect("parse ci.yml");
    let filter_yaml = ci["jobs"]["changes"]["steps"]
        .as_sequence()
        .expect("changes steps")
        .iter()
        .find_map(|step| step.get("with").and_then(|w| w.get("filters")))
        .and_then(serde_norway::Value::as_str)
        .expect("dorny/paths-filter filters string");
    let filters: serde_norway::Value =
        serde_norway::from_str(filter_yaml).expect("parse paths-filter YAML");
    let python_filter: Vec<&str> = filters["python"]
        .as_sequence()
        .expect("python filter list")
        .iter()
        .filter_map(serde_norway::Value::as_str)
        .collect();
    for expected in ["**/*.py", "pyproject.toml"] {
        assert!(
            python_filter.contains(&expected),
            "ci.yml python path filter should watch {expected}; got {python_filter:?}"
        );
    }
}

fn collect_rs_files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    if !dir.is_dir() {
        return;
    }
    for entry in fs::read_dir(dir).expect("read Rust source directory") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_rs_files_under(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn parse_architecture_layers() -> Vec<(String, u8)> {
    let source = fs::read_to_string(repo_root().join("tests/architecture_contracts.rs"))
        .expect("read tests/architecture_contracts.rs");
    let marker = "const LAYERS: &[(&str, u8)] = &[";
    let start = source
        .find(marker)
        .expect("LAYERS table in tests/architecture_contracts.rs")
        + marker.len();
    let end = source[start..]
        .find("];")
        .expect("closing ]; of LAYERS table");
    let entry_re =
        regex::Regex::new(r#"\("([a-z0-9_]+)",\s*(\d+)\)"#).expect("compile layer regex");
    let layers: Vec<(String, u8)> = entry_re
        .captures_iter(&source[start..start + end])
        .map(|caps| {
            (
                caps[1].to_string(),
                caps[2].parse::<u8>().expect("u8 layer"),
            )
        })
        .collect();
    assert!(!layers.is_empty(), "expected non-empty LAYERS table");
    layers
}

#[test]
fn broad_coverage_exclusion_regex_excludes_zero_layer_0_to_2_core_files() {
    let broad_re =
        regex::Regex::new(PINNED_BROAD_COVERAGE_REGEX).expect("compile pinned broad regex");

    // Verify anchored branches do not silently swallow suffix-matching files.
    for must_be_covered in [
        "src/domain.rs",
        "/repo/src/domain.rs",
        "src/bin/gen-manpages.rs",
        "/repo/src/bin/gen-manpages.rs",
        "src/custom_term.rs",
        "src/custom_progress.rs",
        "src/my_cli/mod.rs",
    ] {
        assert!(
            !broad_re.is_match(must_be_covered),
            "broad coverage regex must not exclude {must_be_covered}"
        );
    }
    for must_be_excluded in [
        "src/main.rs",
        "/repo/src/main.rs",
        "src/cli/commands/mod.rs",
        "src/cli/commands/authoring.rs",
        "src/commands/runtime/mod.rs",
        "src/output/mod.rs",
        "src/term.rs",
        "src/progress.rs",
        "src/manpages.rs",
    ] {
        assert!(
            broad_re.is_match(must_be_excluded),
            "broad coverage regex should still exclude {must_be_excluded}"
        );
    }

    let strict_re =
        regex::Regex::new(PINNED_STRICT_COVERAGE_REGEX).expect("compile pinned strict regex");
    for must_match in [
        "src/main.rs",
        "/repo/src/main.rs",
        "src/cli/commands/mod.rs",
        "src/cli/commands/authoring.rs",
    ] {
        assert!(
            strict_re.is_match(must_match),
            "strict coverage regex should exclude {must_match}"
        );
    }
    for must_stay_covered in ["src/domain.rs", "src/cli/mod.rs", "src/commands/mod.rs"] {
        assert!(
            !strict_re.is_match(must_stay_covered),
            "strict coverage regex must not exclude {must_stay_covered}"
        );
    }

    let layers = parse_architecture_layers();
    let src_root = repo_root().join("src");
    let mut violations = Vec::new();
    let mut checked_files = 0usize;

    for (module, layer_idx) in layers {
        // Layer indices in tests/architecture_contracts.rs:
        //   0 = Layer 0 (pure leaves: domain, findings)
        //   1 = Layer 0b (shared primitives; `term` is explicitly excluded by `(^|/)term\.rs$`)
        //   2 = Layer 1 (authoring core: spec, planner, diagnostics, ...)
        //   3 = Layer 2 (runtime/cluster/checks: render, job, cache, ...)
        if layer_idx > 3 || (layer_idx == 1 && module == "term") {
            continue;
        }
        let mut files = Vec::new();
        let file_path = src_root.join(format!("{module}.rs"));
        if file_path.is_file() {
            files.push(file_path);
        }
        collect_rs_files_under(&src_root.join(&module), &mut files);
        assert!(
            !files.is_empty(),
            "Layer 0-2 module `{module}` should have at least one source file under src/"
        );
        for abs_path in files {
            checked_files += 1;
            let rel = abs_path
                .strip_prefix(repo_root())
                .expect("relative to repo root")
                .to_string_lossy()
                .replace('\\', "/");
            let abs_str = abs_path.to_string_lossy().replace('\\', "/");
            if broad_re.is_match(&rel) || broad_re.is_match(&abs_str) {
                violations.push(format!("{rel} (module `{module}`, layer_idx {layer_idx})"));
            }
        }
    }

    assert!(
        checked_files > 50,
        "expected to inspect Layer 0-2 core Rust files, only saw {checked_files}"
    );
    assert!(
        violations.is_empty(),
        "Layer 0-2 core files matched the broad coverage exclusion regex:\n{}",
        violations.join("\n")
    );
}

#[test]
fn linux_package_metadata_matches_release_layout() {
    let manifest = cargo_manifest();
    let package = manifest["package"].as_table().expect("[package] table");
    let package_name = package["name"].as_str().expect("package.name");
    let package_license = package["license"].as_str().expect("package.license");
    let package_repository = package["repository"].as_str().expect("package.repository");
    assert_eq!(
        package.get("homepage"),
        None,
        "package.homepage should stay omitted when identical to package.repository"
    );
    let package_description = package["description"]
        .as_str()
        .expect("package.description");

    let deb = manifest["package"]["metadata"]["deb"]
        .as_table()
        .expect("[package.metadata.deb] table");
    assert_eq!(deb.get("depends").and_then(Value::as_str), Some("$auto"));
    let deb_assets = deb["assets"].as_array().expect("deb assets array");
    assert!(
        has_deb_asset(deb_assets, "target/release/hpc-compose", "usr/bin/", "755"),
        "deb metadata should package the release binary into usr/bin"
    );
    assert!(
        has_deb_asset(
            deb_assets,
            "README.md",
            "usr/share/doc/hpc-compose/README.md",
            "644"
        ),
        "deb metadata should package README into the doc directory"
    );
    assert!(
        has_deb_asset(deb_assets, "man/man1/*.1", "usr/share/man/man1/", "644"),
        "deb metadata should package manpages into usr/share/man/man1"
    );

    let rpm = manifest["package"]["metadata"]["generate-rpm"]
        .as_table()
        .expect("[package.metadata.generate-rpm] table");
    assert_eq!(
        rpm.get("name"),
        None,
        "rpm metadata should reuse package.name"
    );
    assert_eq!(
        rpm.get("version"),
        None,
        "rpm metadata should reuse package.version"
    );
    assert_eq!(
        rpm.get("license"),
        None,
        "rpm metadata should reuse package.license"
    );
    assert_eq!(
        rpm.get("url"),
        None,
        "rpm metadata should reuse package.repository"
    );
    assert_eq!(
        rpm.get("summary").and_then(Value::as_str),
        Some(package_description)
    );
    assert_eq!(rpm.get("require-sh").and_then(Value::as_bool), Some(false));
    let rpm_assets = rpm["assets"].as_array().expect("rpm assets array");
    assert!(
        has_rpm_asset(
            rpm_assets,
            "target/release/hpc-compose",
            "/usr/bin/hpc-compose",
            "755"
        ),
        "rpm metadata should package the release binary into /usr/bin"
    );
    assert!(
        has_rpm_asset(
            rpm_assets,
            "README.md",
            "/usr/share/doc/hpc-compose/README.md",
            "644"
        ),
        "rpm metadata should package README into the doc directory"
    );
    assert!(
        has_rpm_asset(rpm_assets, "man/man1/*.1", "/usr/share/man/man1/", "644"),
        "rpm metadata should package manpages into /usr/share/man/man1"
    );

    assert_eq!(package_name, "hpc-compose");
    assert_eq!(package_license, "MIT");
    assert_eq!(
        package_repository,
        "https://github.com/NicolasSchuler/hpc-compose"
    );
}

#[test]
fn release_workflow_publishes_checksum_manifest_and_rendered_notes() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    let checksums_script =
        fs::read_to_string(repo_root().join("scripts/release/generate_checksums.sh"))
            .expect("read generate_checksums.sh");
    let update_formula_script =
        fs::read_to_string(repo_root().join("scripts/release/update_homebrew_formula.sh"))
            .expect("read update_homebrew_formula.sh");
    let open_pr_script =
        fs::read_to_string(repo_root().join("scripts/release/open_formula_refresh_pr.sh"))
            .expect("read open_formula_refresh_pr.sh");
    let package_linux_script =
        fs::read_to_string(repo_root().join("scripts/release/package_linux_native_assets.sh"))
            .expect("read package_linux_native_assets.sh");
    let smoke_unix_script =
        fs::read_to_string(repo_root().join("scripts/release/smoke_unix_assets.sh"))
            .expect("read smoke_unix_assets.sh");
    let smoke_linux_script =
        fs::read_to_string(repo_root().join("scripts/release/smoke_linux_native_assets.sh"))
            .expect("read smoke_linux_native_assets.sh");

    assert_eq!(
        workflow
            .matches("scripts/release/generate_checksums.sh")
            .count(),
        2,
        "release workflow should generate the aggregate checksum manifest via the shared helper in both publish and homebrew-formula-refresh"
    );
    assert!(
        checksums_script.contains("SHA256SUMS"),
        "generate_checksums.sh should publish an aggregate SHA256SUMS manifest"
    );
    assert!(
        workflow.contains("scripts/render_release_notes.py"),
        "release workflow should render release notes from the checked-in template"
    );
    assert!(
        workflow.contains("homebrew-formula-refresh"),
        "release workflow should refresh the Homebrew formula after publishing assets"
    );
    assert!(
        workflow.contains("scripts/release/update_homebrew_formula.sh")
            && update_formula_script.contains(".github/latest-published-release")
            && update_formula_script.contains("printf '%s\\n' \"${RELEASE_TAG}\""),
        "formula refresh should advance the canonical published-release marker only after assets exist"
    );
    assert!(
        workflow.contains("scripts/release/open_formula_refresh_pr.sh")
            && !workflow.contains("::warning::Unable to")
            && !workflow.contains("/pull/new/${branch}")
            && !open_pr_script.contains("::warning::Unable to")
            && !open_pr_script.contains("/pull/new/${branch}"),
        "Homebrew formula refresh must fail visibly when it cannot establish or update its PR"
    );
    assert!(
        workflow.contains("scripts/release/smoke_unix_assets.sh")
            && workflow.contains("scripts/release/smoke_linux_native_assets.sh")
            && smoke_unix_script.contains("hpc-compose-up.1")
            && smoke_linux_script.contains("hpc-compose-up.1"),
        "release workflow should smoke-test a current subcommand manpage"
    );
    assert!(
        smoke_linux_script.contains("require_manpage"),
        "Linux native smoke test should validate native package manpages through the helper"
    );
    assert!(
        smoke_linux_script.contains("\".gz\"") && smoke_linux_script.contains("\".zst\""),
        "native package manpage checks should allow common package-manager compression"
    );
    assert!(
        workflow.contains("scripts/release/package_linux_native_assets.sh")
            && package_linux_script.contains("cargo generate-rpm --target"),
        "release workflow should pass the matrix target to cargo-generate-rpm"
    );
    assert!(
        package_linux_script.contains("--payload-compress gzip"),
        "release workflow should build rpm payloads readable by the smoke-test tooling"
    );
    assert!(
        smoke_linux_script.contains("require_rpm_entry"),
        "Linux native smoke test should validate rpm contents through rpm query output"
    );
    assert!(
        !workflow.contains("rpm2cpio") && !smoke_linux_script.contains("rpm2cpio"),
        "release workflow should not depend on rpm2cpio extraction for rpm smoke checks"
    );
    assert!(
        !workflow.contains("hpc-compose-submit.1")
            && !smoke_unix_script.contains("hpc-compose-submit.1")
            && !smoke_linux_script.contains("hpc-compose-submit.1"),
        "release workflow should not reference removed submit manpages"
    );
}

#[test]
fn release_formula_refresh_rejects_stale_or_rollback_tags() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    let freshness_script =
        fs::read_to_string(repo_root().join("scripts/release/check_formula_freshness.sh"))
            .expect("read check_formula_freshness.sh");
    let open_pr_script =
        fs::read_to_string(repo_root().join("scripts/release/open_formula_refresh_pr.sh"))
            .expect("read open_formula_refresh_pr.sh");

    assert!(
        workflow.contains("scripts/release/check_formula_freshness.sh"),
        "release workflow must run scripts/release/check_formula_freshness.sh before formula refresh"
    );
    assert!(
        workflow.contains("scripts/release/open_formula_refresh_pr.sh"),
        "release workflow must run scripts/release/open_formula_refresh_pr.sh to open the formula PR"
    );

    for expected in [
        "repos/${GITHUB_REPOSITORY}/releases/latest",
        ".github/latest-published-release",
        "sort -V",
        "refusing to roll back published release metadata",
    ] {
        assert!(
            freshness_script.contains(expected),
            "check_formula_freshness.sh must guard its canonical latest-release state with {expected:?}"
        );
    }
    for expected in ["headRefName", "gh pr close"] {
        assert!(
            open_pr_script.contains(expected),
            "open_formula_refresh_pr.sh must close superseded formula refresh PRs with {expected:?}"
        );
    }

    let parsed: serde_norway::Value =
        serde_norway::from_str(&workflow).expect("parse release workflow");
    assert_eq!(
        parsed["concurrency"]["group"].as_str(),
        Some("release-pipeline"),
        "the complete publish-and-formula pipeline must serialize across tags so a newer publish cannot race an older formula refresh"
    );
    assert_eq!(
        parsed["concurrency"]["cancel-in-progress"].as_bool(),
        Some(false),
        "a newer tag must wait for the active release pipeline instead of canceling it"
    );
    let formula_job = &parsed["jobs"]["homebrew-formula-refresh"];
    assert_eq!(
        formula_job["concurrency"]["group"].as_str(),
        Some("release-homebrew-formula-refresh"),
        "every release tag must serialize formula/marker updates through one shared job group"
    );
    assert_eq!(
        formula_job["concurrency"]["cancel-in-progress"].as_bool(),
        Some(false),
        "a newer tag must wait rather than cancel a formula refresh during its critical section"
    );

    let latest_recheck = open_pr_script
        .find("repos/${GITHUB_REPOSITORY}/releases/latest")
        .expect("formula PR script must recheck GitHub latest immediately before mutation");
    let stale_pr_close = open_pr_script
        .find("stale_pr_numbers=")
        .expect("stale PR closure seam");
    let push = open_pr_script
        .find("git push")
        .expect("formula branch push");
    assert!(
        latest_recheck < stale_pr_close && latest_recheck < push,
        "latest-release recheck must precede stale-PR closure and branch push"
    );
}

#[test]
fn release_workflow_toolchains_match_rust_toolchain_toml_and_use_dist_profile() {
    let toolchain_toml = fs::read_to_string(repo_root().join("rust-toolchain.toml"))
        .expect("read rust-toolchain.toml")
        .parse::<Table>()
        .expect("parse rust-toolchain.toml");
    let pinned_channel = toolchain_toml["toolchain"]["channel"]
        .as_str()
        .expect("rust-toolchain.toml [toolchain].channel");

    let manifest = cargo_manifest();
    assert!(
        manifest
            .get("profile")
            .and_then(Value::as_table)
            .and_then(|profiles| profiles.get("dist"))
            .is_some(),
        "Cargo.toml should define [profile.dist]"
    );

    let env_rustup_toolchain = |table: &serde_norway::Value| -> Option<String> {
        table
            .get("env")
            .and_then(|env| env.get("RUSTUP_TOOLCHAIN"))
            .and_then(serde_norway::Value::as_str)
            .map(str::to_string)
    };

    let mut release_toolchain_steps = 0usize;
    for path in workflow_files() {
        let raw = fs::read_to_string(&path).expect("read workflow");
        let parsed: serde_norway::Value =
            serde_norway::from_str(&raw).expect("parse workflow YAML");
        let workflow_override = env_rustup_toolchain(&parsed);
        let Some(jobs) = parsed.get("jobs").and_then(serde_norway::Value::as_mapping) else {
            continue;
        };
        let is_release = path.file_name().and_then(|n| n.to_str()) == Some("release.yml");
        for (job_key, job) in jobs {
            let job_name = job_key.as_str().unwrap_or("<unnamed>");
            let job_override = env_rustup_toolchain(job);
            let Some(steps) = job.get("steps").and_then(serde_norway::Value::as_sequence) else {
                continue;
            };
            for step in steps {
                let Some(uses) = step.get("uses").and_then(serde_norway::Value::as_str) else {
                    continue;
                };
                if !uses.starts_with("dtolnay/rust-toolchain@") {
                    continue;
                }
                if is_release {
                    release_toolchain_steps += 1;
                }
                let step_override = env_rustup_toolchain(step);
                let expected = step_override
                    .as_deref()
                    .or(job_override.as_deref())
                    .or(workflow_override.as_deref())
                    .unwrap_or(pinned_channel);
                let actual = step
                    .get("with")
                    .and_then(|with| with.get("toolchain"))
                    .and_then(serde_norway::Value::as_str);
                assert_eq!(
                    actual,
                    Some(expected),
                    "{} job `{job_name}` must configure dtolnay/rust-toolchain with toolchain `{expected}` \
                     (matching rust-toolchain.toml unless RUSTUP_TOOLCHAIN is explicitly set in env)",
                    path.display()
                );
            }
        }
    }

    assert!(
        release_toolchain_steps >= 2,
        "expected dtolnay/rust-toolchain in both verify and build jobs of release.yml, found {release_toolchain_steps}"
    );

    let release_workflow = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    let package_unix_script =
        fs::read_to_string(repo_root().join("scripts/release/package_unix_assets.sh"))
            .expect("read package_unix_assets.sh");
    let package_linux_script =
        fs::read_to_string(repo_root().join("scripts/release/package_linux_native_assets.sh"))
            .expect("read package_linux_native_assets.sh");
    assert!(
        release_workflow.contains("cargo build --locked --profile dist --target"),
        "release.yml should build published artifacts with Cargo [profile.dist]"
    );
    assert!(
        release_workflow.contains("scripts/release/package_unix_assets.sh")
            && package_unix_script.contains("target/${MATRIX_TARGET}/dist/")
            && package_linux_script.contains("target/${MATRIX_TARGET}/dist")
            && release_workflow.contains("target/$env:MATRIX_TARGET/dist/"),
        "release.yml packaging steps should collect binaries from the dist profile target directory"
    );
}

#[test]
fn release_formula_refresh_uses_an_explicit_remote_branch_lease() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    let open_pr_script =
        fs::read_to_string(repo_root().join("scripts/release/open_formula_refresh_pr.sh"))
            .expect("read open_formula_refresh_pr.sh");

    assert!(
        workflow.contains("scripts/release/open_formula_refresh_pr.sh")
            && open_pr_script.contains("git ls-remote --heads origin")
            && open_pr_script.contains("refs/remotes/origin/${branch}")
            && open_pr_script
                .contains("--force-with-lease=refs/heads/${branch}:${remote_branch_oid}")
            && open_pr_script.contains("HEAD:refs/heads/${branch}"),
        "formula refresh reruns must fetch the existing PR branch and push with an explicit lease"
    );
}

#[test]
fn release_workflow_packages_a_version_matched_skill_and_checksum() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    let skill_script =
        fs::read_to_string(repo_root().join("scripts/release/package_skill_assets.sh"))
            .expect("read package_skill_assets.sh");
    for expected in [
        "scripts/release/package_skill_assets.sh",
        "name: release-skill",
        "needs: [build, skill]",
    ] {
        assert!(
            workflow.contains(expected),
            "release workflow should wire version-matched skill packaging `{expected}`"
        );
    }
    for expected in [
        "scripts/generate_agent_assets.py --check",
        "scripts/package_skill.py --version \"${RELEASE_TAG}\"",
        "hpc-compose-skill-${RELEASE_TAG}.tar.gz",
        "hpc-compose/SKILL.md",
        "hpc-compose/VERSION",
    ] {
        assert!(
            skill_script.contains(expected),
            "package_skill_assets.sh should package version-matched skill evidence `{expected}`"
        );
    }
}

#[test]
fn release_template_mentions_verification_commands() {
    let template = fs::read_to_string(repo_root().join(".github/RELEASE_TEMPLATE.md"))
        .expect("read release template");
    assert!(
        template.contains("gh release verify {{TAG}} -R {{REPO}}"),
        "release template should include release verification guidance"
    );
    assert!(
        template.contains("gh release verify-asset {{TAG}} ./<downloaded-asset> -R {{REPO}}"),
        "release template should include asset verification guidance"
    );
    assert!(
        template.contains("gh attestation verify ./<downloaded-asset>"),
        "release template should include attestation verification guidance"
    );
    assert!(
        template.contains("SHA256SUMS"),
        "release template should mention the aggregate checksum manifest"
    );
}

#[test]
fn workflow_action_references_are_sha_pinned() {
    assert!(is_sha_pinned_action_reference(
        "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1"
    ));
    assert!(is_sha_pinned_action_reference(
        "./.github/workflows/dev-cluster.yml # zizmor: ignore[self-repository]"
    ));
    assert!(!is_sha_pinned_action_reference(
        "actions/checkout@v7 # 3d3c42e5aac5ba805825da76410c181273ba90b1"
    ));

    for path in workflow_files() {
        let workflow = fs::read_to_string(&path).expect("read workflow");
        for (line_index, line) in workflow.lines().enumerate() {
            let trimmed = line.trim();
            if let Some(reference) = trimmed.strip_prefix("uses: ") {
                assert!(
                    is_sha_pinned_action_reference(reference),
                    "{}:{} should pin GitHub Actions by full commit SHA, found '{}'",
                    path.display(),
                    line_index + 1,
                    reference
                );
            }
        }
    }
}

fn parse_justfile_version_pins(justfile: &str) -> BTreeMap<String, String> {
    let re = regex::Regex::new(r#"(?m)^([A-Z0-9_]+_VERSION)\s*:=\s*"([^"]+)"$"#)
        .expect("compile justfile version pin regex");
    let mut pins = BTreeMap::new();
    for caps in re.captures_iter(justfile) {
        let key = caps[1].to_string();
        let val = caps[2].to_string();
        let prev = pins.insert(key.clone(), val);
        assert!(prev.is_none(), "duplicate {key} pin in justfile");
    }
    pins
}

fn collect_workflow_version_env_pins(
    workflow: &serde_norway::Value,
    label: &str,
) -> BTreeMap<String, String> {
    fn visit_env(
        mapping: &serde_norway::Mapping,
        out: &mut BTreeMap<String, String>,
        label: &str,
        scope: &str,
    ) {
        for (k, v) in mapping {
            let Some(key) = k.as_str() else {
                continue;
            };
            if !key.ends_with("_VERSION") {
                continue;
            }
            let Some(val) = v.as_str() else {
                continue;
            };
            if val.contains("${{") {
                continue;
            }
            if let Some(existing) = out.get(key) {
                assert_eq!(
                    existing, val,
                    "{label} defines conflicting values for {key} ({existing} vs {val} in {scope})"
                );
            } else {
                out.insert(key.to_string(), val.to_string());
            }
        }
    }

    let mut pins = BTreeMap::new();
    if let Some(env) = workflow
        .get("env")
        .and_then(serde_norway::Value::as_mapping)
    {
        visit_env(env, &mut pins, label, "workflow.env");
    }
    if let Some(jobs) = workflow
        .get("jobs")
        .and_then(serde_norway::Value::as_mapping)
    {
        for (job_name, job) in jobs {
            let jname = job_name.as_str().unwrap_or("<job>");
            if let Some(env) = job.get("env").and_then(serde_norway::Value::as_mapping) {
                visit_env(env, &mut pins, label, &format!("jobs.{jname}.env"));
            }
            if let Some(steps) = job.get("steps").and_then(serde_norway::Value::as_sequence) {
                for (idx, step) in steps.iter().enumerate() {
                    if let Some(env) = step.get("env").and_then(serde_norway::Value::as_mapping) {
                        visit_env(
                            env,
                            &mut pins,
                            label,
                            &format!("jobs.{jname}.steps[{idx}].env"),
                        );
                    }
                }
            }
        }
    }
    pins
}

#[test]
fn tool_and_toolchain_version_pins_stay_in_sync_across_repo() {
    let toolchain_toml = fs::read_to_string(repo_root().join("rust-toolchain.toml"))
        .expect("read rust-toolchain.toml")
        .parse::<Table>()
        .expect("parse rust-toolchain.toml");
    let rust_channel = toolchain_toml["toolchain"]["channel"]
        .as_str()
        .expect("rust-toolchain.toml [toolchain].channel")
        .to_string();
    assert_eq!(
        rust_channel,
        cargo_package_string("rust-version"),
        "rust-toolchain.toml channel should match Cargo.toml rust-version"
    );

    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let just_pins = parse_justfile_version_pins(&justfile);
    assert_eq!(
        just_pins.get("RUST_TOOLCHAIN_VERSION").map(String::as_str),
        Some(rust_channel.as_str()),
        "justfile RUST_TOOLCHAIN_VERSION should match rust-toolchain.toml"
    );

    let ci_raw =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml");
    let release_raw = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release.yml");
    let ci: serde_norway::Value = serde_norway::from_str(&ci_raw).expect("parse ci.yml");
    let release: serde_norway::Value =
        serde_norway::from_str(&release_raw).expect("parse release.yml");

    let ci_pins = collect_workflow_version_env_pins(&ci, "ci.yml");
    let release_pins = collect_workflow_version_env_pins(&release, "release.yml");

    let docs_qa_pkg: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("tools/docs-qa/package.json"))
            .expect("read tools/docs-qa/package.json"),
    )
    .expect("parse tools/docs-qa/package.json");
    let docs_qa_lock: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("tools/docs-qa/package-lock.json"))
            .expect("read tools/docs-qa/package-lock.json"),
    )
    .expect("parse tools/docs-qa/package-lock.json");

    // Every tool pin in justfile (other than RUST_TOOLCHAIN_VERSION, verified
    // against `with.toolchain` below, and Node docs QA tools, pinned via
    // tools/docs-qa/package.json + package-lock.json) must match ci.yml verbatim.
    for (key, just_val) in &just_pins {
        if key == "RUST_TOOLCHAIN_VERSION" {
            continue;
        }
        if let Some(npm_pkg) = match key.as_str() {
            "PA11Y_CI_VERSION" => Some("pa11y-ci"),
            "MARKDOWNLINT_CLI2_VERSION" => Some("markdownlint-cli2"),
            _ => None,
        } {
            assert_eq!(
                docs_qa_pkg["devDependencies"][npm_pkg].as_str(),
                Some(just_val.as_str()),
                "justfile {key}={just_val} drifted from tools/docs-qa/package.json"
            );
            let lock_key = format!("node_modules/{npm_pkg}");
            assert_eq!(
                docs_qa_lock["packages"][&lock_key]["version"].as_str(),
                Some(just_val.as_str()),
                "justfile {key}={just_val} drifted from tools/docs-qa/package-lock.json"
            );
            continue;
        }
        assert_eq!(
            ci_pins.get(key),
            Some(just_val),
            "justfile {key}={just_val} drifted from ci.yml ({:?})",
            ci_pins.get(key)
        );
    }

    // Any *_VERSION pin shared across ci.yml and release.yml must agree.
    for (key, rel_val) in &release_pins {
        if let Some(ci_val) = ci_pins.get(key) {
            assert_eq!(
                ci_val, rel_val,
                "{key} drifted between ci.yml ({ci_val}) and release.yml ({rel_val})"
            );
        }
        if let Some(just_val) = just_pins.get(key) {
            assert_eq!(
                just_val, rel_val,
                "{key} drifted between justfile ({just_val}) and release.yml ({rel_val})"
            );
        }
    }
    assert!(
        release_pins.contains_key("CARGO_NEXTEST_VERSION"),
        "release.yml should pin CARGO_NEXTEST_VERSION"
    );

    // Every dtolnay/rust-toolchain step across ci.yml and release.yml must use
    // rust-toolchain.toml's channel (except ci.yml's scheduled latest-stable job).
    for (label, doc) in [("ci.yml", &ci), ("release.yml", &release)] {
        let jobs = doc["jobs"]
            .as_mapping()
            .unwrap_or_else(|| panic!("{label} missing jobs"));
        let mut checked_steps = 0usize;
        for (job_name, job) in jobs {
            let jname = job_name.as_str().unwrap_or("<job>");
            let Some(steps) = job.get("steps").and_then(serde_norway::Value::as_sequence) else {
                continue;
            };
            for step in steps {
                let uses = step
                    .get("uses")
                    .and_then(serde_norway::Value::as_str)
                    .unwrap_or("");
                if !uses.starts_with("dtolnay/rust-toolchain@") {
                    continue;
                }
                checked_steps += 1;
                let toolchain = step
                    .get("with")
                    .and_then(|w| w.get("toolchain"))
                    .and_then(serde_norway::Value::as_str)
                    .unwrap_or_else(|| panic!("{label} jobs.{jname} missing with.toolchain"));
                let expected = if label == "ci.yml" && jname == "latest-stable" {
                    "stable"
                } else {
                    rust_channel.as_str()
                };
                assert_eq!(
                    toolchain, expected,
                    "{label} jobs.{jname} toolchain pin drifted from {expected}"
                );
            }
        }
        assert!(
            checked_steps > 0,
            "{label} should configure at least one dtolnay/rust-toolchain step"
        );
    }
}

#[test]
fn ci_docs_qa_tools_are_version_pinned() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let just_pins = parse_justfile_version_pins(&justfile);

    for (env_var, usage) in [
        ("LYCHEE_VERSION", "lychee@${{ env.LYCHEE_VERSION }}"),
        ("TYPOS_VERSION", "typos-cli@${{ env.TYPOS_VERSION }}"),
    ] {
        let pinned = just_pins
            .get(env_var)
            .unwrap_or_else(|| panic!("justfile should pin {env_var}"));
        assert!(
            workflow.contains(&format!("{env_var}: \"{pinned}\"")) && workflow.contains(usage),
            "CI should pin {env_var}={pinned} and install via {usage}"
        );
    }

    assert!(
        workflow.contains("npm ci --prefix tools/docs-qa"),
        "CI must install Node docs QA tools from the lockfile via `npm ci --prefix tools/docs-qa`"
    );
    assert!(
        !workflow.contains("npm install --global"),
        "CI must not run unpinned ad-hoc `npm install --global` installs"
    );
    assert!(
        !workflow.contains("zizmor: ignore[adhoc-packages]"),
        "CI must not need a zizmor adhoc-packages suppression once lockfile-pinned"
    );

    let docs_qa_pkg: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("tools/docs-qa/package.json"))
            .expect("read tools/docs-qa/package.json"),
    )
    .expect("parse tools/docs-qa/package.json");
    let docs_qa_lock: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("tools/docs-qa/package-lock.json"))
            .expect("read tools/docs-qa/package-lock.json"),
    )
    .expect("parse tools/docs-qa/package-lock.json");
    for (env_var, npm_pkg) in [
        ("PA11Y_CI_VERSION", "pa11y-ci"),
        ("MARKDOWNLINT_CLI2_VERSION", "markdownlint-cli2"),
    ] {
        let pinned = just_pins
            .get(env_var)
            .unwrap_or_else(|| panic!("justfile should pin {env_var}"));
        assert_eq!(
            docs_qa_pkg["devDependencies"][npm_pkg].as_str(),
            Some(pinned.as_str()),
            "tools/docs-qa/package.json should pin {npm_pkg} to {pinned}"
        );
        let lock_key = format!("node_modules/{npm_pkg}");
        assert_eq!(
            docs_qa_lock["packages"][&lock_key]["version"].as_str(),
            Some(pinned.as_str()),
            "tools/docs-qa/package-lock.json should lock {npm_pkg} to {pinned}"
        );
        assert!(
            docs_qa_lock["packages"][&lock_key]["integrity"]
                .as_str()
                .is_some_and(|s| s.starts_with("sha512-")),
            "tools/docs-qa/package-lock.json should record an integrity hash for {npm_pkg}"
        );
    }
}

#[test]
fn ci_docs_qa_covers_agent_guidance() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    for (step, next_step, script_path) in [
        (
            "Spell check docs",
            "Lint markdown",
            "scripts/ci/check_docs_spelling.sh",
        ),
        (
            "Check docs links",
            "Check docs accessibility",
            "scripts/ci/check_docs_links.sh",
        ),
    ] {
        let marker = format!("- name: {step}");
        let next_marker = format!("- name: {next_step}");
        let block = workflow
            .split_once(&marker)
            .unwrap_or_else(|| panic!("CI should define the {step} step"))
            .1
            .split_once(&next_marker)
            .unwrap_or_else(|| panic!("CI should define {next_step} after {step}"))
            .0;
        assert!(
            block.contains(script_path),
            "CI {step} should delegate to {script_path}"
        );
        assert!(
            justfile.contains(script_path),
            "justfile docs-check should delegate to {script_path}"
        );
        let script = fs::read_to_string(repo_root().join(script_path))
            .unwrap_or_else(|e| panic!("read {script_path}: {e}"));
        for required_path in [
            "AGENTS.md",
            "artifact/*.md",
            "companions/README.md",
            ".github/copilot-instructions.md",
        ] {
            assert!(
                script.contains(required_path),
                "{script_path} must include {required_path} so PR checks match the local docs gate"
            );
        }
    }
}

#[test]
fn ci_and_justfile_cover_shellcheck_js_syntax_and_companion_policy_filters() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let shellcheck_script =
        fs::read_to_string(repo_root().join("scripts/ci/check_shell_scripts.sh"))
            .expect("read scripts/ci/check_shell_scripts.sh");

    assert!(
        justfile.contains("scripts/ci/check_shell_scripts.sh"),
        "justfile examples-check should run scripts/ci/check_shell_scripts.sh"
    );
    assert!(
        workflow.contains("scripts/ci/check_shell_scripts.sh"),
        "ci.yml shellcheck should run scripts/ci/check_shell_scripts.sh"
    );
    for script in [
        ".githooks/pre-commit",
        "scripts/benchmark/pilot_preflight.sh",
        "scripts/ci/*.sh",
        "scripts/release/*.sh",
        "src/render/shell/*.bash",
        "src/render/shell/rstudio_launch.sh",
        "src/render/shell/amd_smi_rows.py",
        "src/commands/completions/bash_dynamic.bash",
        "src/commands/doctor/smoke/*.bash",
    ] {
        assert!(
            shellcheck_script.contains(script),
            "scripts/ci/check_shell_scripts.sh should include {script}"
        );
    }

    let ci: serde_norway::Value = serde_norway::from_str(&workflow).expect("parse ci.yml");
    let filter_yaml = ci["jobs"]["changes"]["steps"]
        .as_sequence()
        .expect("changes steps")
        .iter()
        .find_map(|step| step.get("with").and_then(|w| w.get("filters")))
        .and_then(serde_norway::Value::as_str)
        .expect("dorny/paths-filter filters string");
    let filters: serde_norway::Value =
        serde_norway::from_str(filter_yaml).expect("parse paths-filter YAML");
    let companions_filter: Vec<&str> = filters["companions"]
        .as_sequence()
        .expect("companions filter list")
        .iter()
        .filter_map(serde_norway::Value::as_str)
        .collect();
    for expected in [
        "agent-command-policy.toml",
        "docs/src/agent-command-policy.json",
    ] {
        assert!(
            companions_filter.contains(&expected),
            "ci.yml companions path filter should watch {expected}; got {companions_filter:?}"
        );
    }
    let shell_filter: Vec<&str> = filters["shell"]
        .as_sequence()
        .expect("shell filter list")
        .iter()
        .filter_map(serde_norway::Value::as_str)
        .collect();
    for expected in [
        "**/*.bash",
        "src/render/shell/amd_smi_rows.py",
        ".githooks/pre-commit",
    ] {
        assert!(
            shell_filter.contains(&expected),
            "ci.yml shell path filter should watch {expected}; got {shell_filter:?}"
        );
    }

    for js_file in [
        "src/report/assets/ports.js",
        "src/report/assets/app.js",
        "docs/theme/custom.js",
    ] {
        let cmd = format!("node --check {js_file}");
        assert!(
            workflow.contains(&cmd),
            "ci.yml should run `{cmd}` in fast lint"
        );
        assert!(
            justfile.matches(&cmd).count() >= 2,
            "justfile should run `{cmd}` in both pre-commit and lint recipes"
        );
    }
}

#[test]
fn linux_arm64_support_claim_keeps_ci_evidence_and_limit_together() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let support = fs::read_to_string(repo_root().join("docs/src/support-matrix.md"))
        .expect("read support matrix");

    for expected in ["linux-arm64-authoring:", "runs-on: ubuntu-24.04-arm"] {
        assert!(
            workflow.contains(expected),
            "Linux arm64 support requires CI evidence `{expected}`"
        );
    }
    for expected in [
        "native `linux-arm64-authoring` CI job",
        "release workflow builds a Linux arm64 archive",
        "portable fake-tool suites",
        "no real arm64 Slurm/backend end-to-end CI lane",
    ] {
        assert!(
            support.contains(expected),
            "support matrix should keep the Linux arm64 evidence limitation `{expected}`"
        );
    }
}

#[test]
fn ci_gating_cargo_subcommands_are_version_pinned() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    assert!(
        workflow.contains("CARGO_DENY_VERSION:")
            && workflow.contains("cargo-deny@${{ env.CARGO_DENY_VERSION }}"),
        "CI should pin cargo-deny so the advisory/license gate stays reproducible"
    );
    assert!(
        workflow.contains("CARGO_LLVM_COV_VERSION:")
            && workflow.contains("cargo-llvm-cov@${{ env.CARGO_LLVM_COV_VERSION }}"),
        "CI should pin cargo-llvm-cov so coverage region/function counts stay reproducible"
    );
    assert!(
        workflow.contains("CARGO_NEXTEST_VERSION:")
            && workflow.contains("nextest@${{ env.CARGO_NEXTEST_VERSION }}"),
        "CI should pin cargo-nextest so test runner behavior stays reproducible"
    );
}

#[test]
fn ci_runs_actionlint_and_uses_explicit_rust_cache_keys() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let install_actionlint =
        fs::read_to_string(repo_root().join("scripts/ci/install_actionlint.sh"))
            .expect("read scripts/ci/install_actionlint.sh");
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let just_pins = parse_justfile_version_pins(&justfile);
    let actionlint_version = just_pins
        .get("ACTIONLINT_VERSION")
        .expect("justfile ACTIONLINT_VERSION");
    let sha256_re =
        regex::Regex::new(r#"(?m)^\s*ACTIONLINT_SHA256:\s*"([0-9a-f]{64})"$"#).expect("sha regex");
    assert!(
        workflow.contains(&format!("ACTIONLINT_VERSION: \"{actionlint_version}\""))
            && sha256_re.is_match(&workflow)
            && workflow.contains("workflow-lint:")
            && workflow.contains("scripts/ci/install_actionlint.sh")
            && install_actionlint.contains("sha256sum -c -")
            && workflow.contains("actionlint -color"),
        "CI should install digest-pinned actionlint and lint GitHub workflows"
    );
    assert!(
        !workflow.contains("_checksums.txt") && !install_actionlint.contains("_checksums.txt"),
        "CI must pin ACTIONLINT_SHA256 directly instead of fetching upstream checksums alongside the tarball"
    );

    assert!(
        !workflow.contains("actions-rust-lang/setup-rust-toolchain@"),
        "CI should use dtolnay/rust-toolchain + Swatinem/rust-cache (avoiding setup-rust-toolchain's brew install bash on Intel macOS)"
    );
    let toolchain_count = workflow.matches("dtolnay/rust-toolchain@").count();
    let cache_count = workflow.matches("Swatinem/rust-cache@").count();
    let shared_key_count = workflow.matches("shared-key: ${{ github.job }}").count();
    assert!(
        toolchain_count > 0,
        "CI should use dtolnay/rust-toolchain to install Rust toolchains"
    );
    assert!(
        cache_count > 0,
        "CI should use Swatinem/rust-cache for compiling Rust jobs"
    );
    assert_eq!(
        shared_key_count, cache_count,
        "every Swatinem/rust-cache step in CI should define an explicit job-scoped shared-key"
    );
    assert!(
        !workflow.contains("hashFiles('Cargo.lock')"),
        "CI must not bake hashFiles('Cargo.lock') into rust-cache prefixes, which breaks restore-key fallback on lockfile updates"
    );
}

#[test]
fn justfile_exposes_bootstrap_and_workflow_lint_recipes() {
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let release = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    assert!(
        !release.contains("lookup-only: true"),
        "release.yml must not keep no-op lookup-only rust-cache steps"
    );
    for expected in [
        "bootstrap-docs-tools:",
        "cargo install mdbook --locked --version",
        "cargo install lychee --locked --version",
        "npm ci --prefix tools/docs-qa",
        "workflow-check:",
        "actionlint -color",
        "check: workflow-check",
        "python3 scripts/bump_version.py",
    ] {
        assert!(
            justfile.contains(expected),
            "justfile should contain local QA tooling detail '{expected}'"
        );
    }
}

#[test]
fn just_clean_preserves_local_runtime_state() {
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let mut lines = justfile.lines().skip_while(|line| line.trim() != "clean:");
    assert_eq!(lines.next().map(str::trim), Some("clean:"));
    let clean_recipe = lines
        .take_while(|line| line.trim().is_empty() || line.starts_with(char::is_whitespace))
        .collect::<Vec<_>>()
        .join("\n");

    assert!(
        !clean_recipe.contains(".hpc-compose"),
        "just clean must not delete .hpc-compose runtime/config state"
    );
}

#[test]
fn devcluster_e2e_cleanup_preserves_repo_runtime_state() {
    let script = fs::read_to_string(repo_root().join("scripts/devcluster_e2e.sh"))
        .expect("read devcluster e2e script");

    assert!(
        !script.contains("$repo_root/.hpc-compose") && !script.contains("/workspace/.hpc-compose"),
        "dev-cluster e2e cleanup must not delete repo-level .hpc-compose runtime/config state"
    );
    assert!(
        script.contains(".tmp/devcluster-e2e"),
        "dev-cluster e2e should use an owned gitignored work dir for generated state"
    );
}

/// The unit suite fakes Slurm, so only the dev-cluster suites exercise a real
/// scheduler. CI must run them, and a release must not build or publish
/// anything from a commit they fail on.
#[test]
fn devcluster_suites_run_in_ci_and_gate_release_builds() {
    let reusable = "uses: ./.github/workflows/dev-cluster.yml";
    let ci =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    assert!(
        ci.contains(reusable),
        "CI should run the dev-cluster suites through the reusable workflow"
    );

    let release = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    assert!(
        release.contains(reusable),
        "the release workflow should run the dev-cluster suites on the tagged commit"
    );
    assert_eq!(
        release.matches("needs: [verify, dev-cluster]").count(),
        2,
        "the release build and skill jobs must both wait for the dev-cluster suites"
    );
    assert!(
        !release.contains("needs: verify\n"),
        "no release job may depend on the faked-Slurm test suite alone"
    );

    let suites = fs::read_to_string(repo_root().join(".github/workflows/dev-cluster.yml"))
        .expect("read dev-cluster workflow");
    for suite in [
        "scripts/devcluster_e2e.sh",
        "scripts/devcluster_remote_e2e.sh",
        "scripts/devcluster_otp_e2e.sh",
    ] {
        assert!(
            suites.contains(suite),
            "the dev-cluster workflow should run {suite}"
        );
    }
    assert_eq!(
        suites.matches("if: ${{ !cancelled() }}").count(),
        2,
        "the SSH suites should report on their own after an in-container suite failure"
    );
}

#[test]
fn devcluster_ci_collects_redacted_failure_evidence_before_teardown() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/dev-cluster.yml"))
        .expect("read dev-cluster workflow");
    let collector_name = "Collect redacted dev-cluster failure evidence";
    let upload_name = "Upload dev-cluster failure evidence";
    let teardown_name = "Tear down the dev cluster";
    let collector_index = workflow
        .find(collector_name)
        .unwrap_or_else(|| panic!("CI should contain '{collector_name}'"));
    let upload_index = workflow
        .find(upload_name)
        .unwrap_or_else(|| panic!("CI should contain '{upload_name}'"));
    let teardown_index = workflow
        .find(teardown_name)
        .unwrap_or_else(|| panic!("CI should contain '{teardown_name}'"));
    assert!(
        collector_index < upload_index && upload_index < teardown_index,
        "failure evidence must be collected and uploaded before cluster teardown"
    );

    let collector_step = &workflow[collector_index..upload_index];
    assert!(
        collector_step.contains("if: failure()")
            && collector_step.contains("scripts/devcluster_collect_evidence.sh"),
        "collector step must run only on failure through the redacting helper"
    );
    let upload_step = &workflow[upload_index..teardown_index];
    assert!(
        upload_step.contains("if: failure()")
            && upload_step.contains("actions/upload-artifact@")
            && upload_step.contains(".tmp/devcluster-failure-evidence"),
        "failure evidence must be uploaded before teardown"
    );

    let helper = fs::read_to_string(repo_root().join("scripts/devcluster_collect_evidence.sh"))
        .expect("read dev-cluster evidence collector");
    for required in [
        "umask 077",
        "--tail",
        "HPC_COMPOSE_REDACTED",
        "Bearer",
        "sk-",
        "gh[pousr]_",
    ] {
        assert!(
            helper.contains(required),
            "evidence collector should contain redaction/scope guard {required:?}"
        );
    }
    for forbidden in ["docker inspect", "printenv", " env ", ".hpc-compose/jobs"] {
        assert!(
            !helper.contains(forbidden),
            "evidence collector must not capture broad or secret-bearing source {forbidden:?}"
        );
    }
    assert!(
        helper.contains("mktemp \"${TMPDIR:-/tmp}/hpc-compose-devcluster-evidence.")
            && !helper.contains("$output_dir/.unredacted-capture"),
        "raw pre-redaction bytes must live outside the uploaded artifact directory even if the collector is interrupted"
    );
}

#[test]
fn devcluster_evidence_redactor_scrubs_common_credential_shapes() {
    let mut child = Command::new("bash")
        .arg(repo_root().join("scripts/devcluster_collect_evidence.sh"))
        .arg("--redact-stdin")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn dev-cluster evidence redactor");
    let input = b"Authorization: Bearer abc.def_123\n\
GH_TOKEN=ghp_abcdefghijklmnopqrstuvwxyz\n\
OPENAI_API_KEY=sk-abcdefghijklmnopqrstuvwxyz\n\
remote=https://user:password@example.test/path\n\
safe scheduler diagnostic\n";
    std::io::Write::write_all(child.stdin.as_mut().expect("redactor stdin"), input)
        .expect("write redactor input");
    let output = child.wait_with_output().expect("wait for redactor");
    assert!(output.status.success(), "redactor should succeed");
    let redacted = String::from_utf8(output.stdout).expect("redactor UTF-8 output");
    for secret in [
        "abc.def_123",
        "ghp_abcdefghijklmnopqrstuvwxyz",
        "sk-abcdefghijklmnopqrstuvwxyz",
        "user:password",
    ] {
        assert!(
            !redacted.contains(secret),
            "redacted evidence must not retain {secret:?}: {redacted}"
        );
    }
    assert!(redacted.contains("HPC_COMPOSE_REDACTED"));
    assert!(redacted.contains("safe scheduler diagnostic"));
}

#[test]
fn devcluster_help_does_not_require_a_container_engine() {
    let output = Command::new("bash")
        .arg(repo_root().join("scripts/devcluster.sh"))
        .arg("--help")
        .output()
        .expect("run devcluster help");

    assert!(
        output.status.success(),
        "devcluster --help failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("scripts/devcluster.sh up [--project DIR]"));
    assert!(!stdout.contains("set -euo pipefail"));
    assert!(
        String::from_utf8_lossy(&output.stderr).is_empty(),
        "--help should not probe Docker/Podman before printing usage"
    );
}

#[cfg(unix)]
#[test]
fn devcluster_exec_omits_tty_flags_when_not_attached_to_tty() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let log = tmp.path().join("docker.log");
    let docker = tmp.path().join("docker");
    fs::write(
        &docker,
        r#"#!/usr/bin/env bash
set -euo pipefail
: "${FAKE_DOCKER_LOG:?}"
printf '%s' "${1:-}" >> "$FAKE_DOCKER_LOG"
for arg in "${@:2}"; do
  printf ' <%s>' "$arg" >> "$FAKE_DOCKER_LOG"
done
printf '\n' >> "$FAKE_DOCKER_LOG"
if [[ "${1:-}" == "compose" && "${2:-}" == "version" ]]; then
  exit 0
fi
if [[ "${1:-}" == "exec" ]]; then
  exit 0
fi
exit 1
"#,
    )
    .expect("write fake docker");
    let mut perms = fs::metadata(&docker)
        .expect("fake docker metadata")
        .permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&docker, perms).expect("chmod fake docker");
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());

    let output = Command::new("bash")
        .arg(repo_root().join("scripts/devcluster.sh"))
        .arg("exec")
        .arg("hpc-compose")
        .arg("--version")
        .env("PATH", path)
        .env("FAKE_DOCKER_LOG", &log)
        .output()
        .expect("run devcluster exec");

    assert!(
        output.status.success(),
        "devcluster exec failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let log = fs::read_to_string(log).expect("docker log");
    assert!(
        log.contains(
            "exec <--user> <researcher> <--env> <USER=researcher> <--env> <LOGNAME=researcher> \
             <hpc-compose-devcluster> <hpc-compose> <--version>"
        ),
        "devcluster exec should run the command as the cluster user, without tty flags in non-TTY mode:\n{log}"
    );
    assert!(
        !log.contains("<-it>"),
        "devcluster exec must not force an interactive TTY when stdout/stdin are not TTYs:\n{log}"
    );
}

/// Writes a fake container tool that appends each invocation to `log` and
/// exits 0 only when its arguments start with one of `accepted_prefixes`.
#[cfg(unix)]
fn write_fake_container_tool(dir: &Path, name: &str, log: &Path, accepted_prefixes: &[&str]) {
    use std::os::unix::fs::PermissionsExt;

    let accepted = accepted_prefixes
        .iter()
        .map(|prefix| format!("  \"{prefix}\"*) exit 0 ;;\n"))
        .collect::<String>();
    let script = format!(
        "#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> '{}'\ncase \"$*\" in\n{accepted}esac\nexit 1\n",
        log.display()
    );
    let path = dir.join(name);
    fs::write(&path, script).expect("write fake container tool");
    let mut perms = fs::metadata(&path)
        .expect("fake tool metadata")
        .permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&path, perms).expect("chmod fake tool");
}

/// A docker CLI without the compose plugin but with a standalone
/// `docker-compose` next to it (Colima and Homebrew setups) must work.
#[cfg(unix)]
#[test]
fn devcluster_uses_standalone_docker_compose_without_the_compose_plugin() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let docker_log = tmp.path().join("docker.log");
    let compose_log = tmp.path().join("docker-compose.log");
    // `docker compose version` fails: this docker has no compose plugin.
    write_fake_container_tool(tmp.path(), "docker", &docker_log, &[]);
    write_fake_container_tool(
        tmp.path(),
        "docker-compose",
        &compose_log,
        &["version", "-f "],
    );
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());

    let output = Command::new("bash")
        .arg(repo_root().join("scripts/devcluster.sh"))
        .arg("down")
        .env("PATH", path)
        .env_remove("DEVCLUSTER_ENGINE")
        .output()
        .expect("run devcluster down");

    assert!(
        output.status.success(),
        "devcluster down failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let docker_calls = fs::read_to_string(&docker_log).expect("docker log");
    assert!(
        docker_calls.contains("compose version"),
        "the compose plugin should be probed first:\n{docker_calls}"
    );
    let compose_calls = fs::read_to_string(&compose_log).expect("docker-compose log");
    assert!(
        compose_calls.lines().any(|call| call.starts_with("-f ")
            && call.ends_with("dev-cluster/compose.yaml down --volumes --remove-orphans")),
        "the cluster should be driven through standalone docker-compose, and `down` should remove its volumes:\n{compose_calls}"
    );
}

/// `exec` reaches the login node as the cluster user by default, and a compute
/// node or the root account on request. Run with /bin/bash on purpose: on macOS
/// that is bash 3.2, which aborts under `set -u` on constructs newer versions
/// accept, such as expanding an empty array.
#[cfg(unix)]
#[test]
fn devcluster_exec_targets_the_selected_cluster_node() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let docker_log = tmp.path().join("docker.log");
    write_fake_container_tool(
        tmp.path(),
        "docker",
        &docker_log,
        &["compose version", "exec "],
    );
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());
    let run = |args: &[&str]| {
        Command::new("/bin/bash")
            .arg(repo_root().join("scripts/devcluster.sh"))
            .arg("exec")
            .args(args)
            .env("PATH", &path)
            .env_remove("DEVCLUSTER_ENGINE")
            .stdin(std::process::Stdio::null())
            .output()
            .expect("run devcluster exec")
    };

    // Commands run as the cluster user unless --root asks for the administrator.
    let as_user = "exec --user researcher --env USER=researcher --env LOGNAME=researcher";
    for (args, expected_call) in [
        (
            &["hostname"][..],
            format!("{as_user} hpc-compose-devcluster hostname"),
        ),
        (
            &["--node", "login", "hostname"][..],
            format!("{as_user} hpc-compose-devcluster hostname"),
        ),
        (
            &["--node", "node2", "hostname"][..],
            format!("{as_user} hpc-compose-devcluster-node2 hostname"),
        ),
        (
            &["--root", "--node", "node1", "hostname"][..],
            "exec --user root hpc-compose-devcluster-node1 hostname".to_string(),
        ),
        (
            &["--node", "node1", "--root", "hostname"][..],
            "exec --user root hpc-compose-devcluster-node1 hostname".to_string(),
        ),
    ] {
        let output = run(args);
        assert!(
            output.status.success(),
            "devcluster exec {args:?} failed\nstderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let calls = fs::read_to_string(&docker_log).expect("docker log");
        assert_eq!(
            calls.lines().last(),
            Some(expected_call.as_str()),
            "devcluster exec {args:?} reached the wrong container or user:\n{calls}"
        );
    }

    let output = run(&["--node", "node9", "hostname"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unknown node 'node9'"),
        "an unknown node should be rejected with a clear message"
    );

    let output = run(&["--user", "root", "hostname"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unknown exec option '--user'"),
        "an unknown option should be rejected, not passed to the engine"
    );
}

#[cfg(unix)]
#[test]
fn devcluster_engine_override_selects_podman_and_rejects_unknown_engines() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let docker_log = tmp.path().join("docker.log");
    let podman_log = tmp.path().join("podman.log");
    // A working docker is present, so only the override can select podman.
    write_fake_container_tool(
        tmp.path(),
        "docker",
        &docker_log,
        &["compose version", "exec "],
    );
    write_fake_container_tool(
        tmp.path(),
        "podman",
        &podman_log,
        &["compose version", "exec "],
    );
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());
    let run = |engine: &str| {
        Command::new("bash")
            .arg(repo_root().join("scripts/devcluster.sh"))
            .args(["exec", "hpc-compose", "--version"])
            .env("PATH", &path)
            .env("DEVCLUSTER_ENGINE", engine)
            .output()
            .expect("run devcluster exec")
    };

    let output = run("podman");
    assert!(
        output.status.success(),
        "devcluster exec through podman failed\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let podman_calls = fs::read_to_string(&podman_log).expect("podman log");
    assert!(
        podman_calls.contains("hpc-compose-devcluster hpc-compose --version"),
        "exec should go through podman:\n{podman_calls}"
    );
    assert!(
        !docker_log.exists(),
        "docker must not be probed when podman is requested"
    );

    let output = run("containerd");
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("DEVCLUSTER_ENGINE must be"),
        "an unknown engine should be rejected with a clear message"
    );
}

#[test]
fn pre_commit_hooks_file_advertises_validate_and_lint() {
    let hooks = fs::read_to_string(repo_root().join(".pre-commit-hooks.yaml"))
        .expect("read .pre-commit-hooks.yaml");
    let parsed: Vec<BTreeMap<String, serde_norway::Value>> =
        serde_norway::from_str(&hooks).expect("parse .pre-commit-hooks.yaml");
    let ids = parsed
        .iter()
        .filter_map(|hook| hook.get("id").and_then(serde_norway::Value::as_str))
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        vec!["hpc-compose-validate", "hpc-compose-lint"],
        ".pre-commit-hooks.yaml must be a list of the shipped hook entries"
    );
    for expected in [
        "id: hpc-compose-validate",
        "id: hpc-compose-lint",
        "language: system",
        "pass_filenames: false",
        "hpc-compose validate -f compose.yaml",
        "hpc-compose lint -f compose.yaml",
        "files: ^compose\\.yaml$",
    ] {
        assert!(
            hooks.contains(expected),
            ".pre-commit-hooks.yaml should declare '{expected}'"
        );
    }
}

#[test]
fn reusable_lint_workflow_exists_and_is_sha_pinned() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/hpc-compose-lint.yml"))
        .expect("read reusable lint workflow");
    assert!(
        workflow.contains("on:") && workflow.contains("workflow_call:"),
        "reusable workflow must be callable"
    );
    assert!(
        workflow.contains("hpc-compose validate") && workflow.contains("hpc-compose lint"),
        "reusable workflow must run validate and lint"
    );
    let parsed: serde_norway::Value =
        serde_norway::from_str(&workflow).expect("parse reusable lint workflow");
    let version_input = parsed
        .get("on")
        .and_then(|on| on.get("workflow_call"))
        .and_then(|call| call.get("inputs"))
        .and_then(|inputs| inputs.get("version"))
        .unwrap_or_else(|| panic!("reusable workflow should declare a version input"));
    assert_eq!(
        version_input
            .get("required")
            .and_then(serde_norway::Value::as_bool),
        Some(true),
        "reusable workflow must require callers to choose the release version"
    );
    assert!(
        version_input.get("default").is_none(),
        "reusable workflow must not silently install a stale default release"
    );
    // Reuse the same SHA-pinning rule as every other workflow.
    for (line_index, line) in workflow.lines().enumerate() {
        let trimmed = line.trim();
        if let Some(reference) = trimmed.strip_prefix("uses: ") {
            assert!(
                is_sha_pinned_action_reference(reference),
                "hpc-compose-lint.yml:{} must pin actions by SHA, found '{}'",
                line_index + 1,
                reference
            );
        }
    }
}

#[test]
fn reusable_lint_workflow_verifies_release_tarball_and_preserves_spaces_in_compose_files() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/hpc-compose-lint.yml"))
        .expect("read reusable lint workflow");

    let install_step = workflow
        .split("- name: Install hpc-compose")
        .nth(1)
        .and_then(|rest| rest.split("- name: Validate and lint").next())
        .expect("Install hpc-compose step");
    let version_regex = "^v[0-9]+\\.[0-9]+\\.[0-9]+(-[A-Za-z0-9._-]+)?$";
    let validate_pos = install_step
        .find(version_regex)
        .expect("Install hpc-compose must validate HPC_COMPOSE_VERSION against a semver tag regex");
    let curl_pos = install_step
        .find("curl --proto '=https' --tlsv1.2")
        .expect("Install hpc-compose must pass --proto '=https' --tlsv1.2 to curl");
    assert!(
        validate_pos < curl_pos,
        "HPC_COMPOSE_VERSION validation must run before invoking curl"
    );
    assert!(
        install_step.contains("sha256sum --check --strict")
            && install_step.contains("/releases/download/${HPC_COMPOSE_VERSION}/"),
        "Install hpc-compose must download and checksum-verify the release tarball directly"
    );
    assert!(
        !install_step.contains("install.sh") && !install_step.contains("| env "),
        "Install hpc-compose must not pipe a remote install script into sh"
    );

    let validate_step = workflow
        .split("- name: Validate and lint")
        .nth(1)
        .expect("Validate and lint step");
    assert!(
        !validate_step.contains("for file in $line"),
        "Validate and lint must parse COMPOSE_FILES line-by-line instead of word-splitting $line"
    );
    assert!(
        validate_step.contains("common_args+=(-f \"$line\")"),
        "Validate and lint must quote each COMPOSE_FILES entry to preserve spaces"
    );

    #[cfg(unix)]
    {
        // Execute the exact COMPOSE_FILES parsing logic from the Validate and lint step
        // against paths containing spaces, leading/trailing padding, globs, and blank lines.
        let parsed: serde_norway::Value =
            serde_norway::from_str(&workflow).expect("parse reusable lint workflow");
        let run_script = parsed["jobs"]["hpc-compose"]["steps"]
            .as_sequence()
            .expect("steps")
            .iter()
            .find(|s| s["name"].as_str() == Some("Validate and lint"))
            .and_then(|s| s["run"].as_str())
            .expect("Validate and lint run script");

        let tmp = tempfile::tempdir().expect("tmpdir");
        let log_path = tmp.path().join("args.log");
        let fake_bin = tmp.path().join("hpc-compose");
        fs::write(
            &fake_bin,
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" >> \"$FAKE_LOG\"\n",
        )
        .expect("write fake hpc-compose");
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755))
            .expect("chmod fake hpc-compose");
        let old_path = std::env::var_os("PATH").unwrap_or_default();
        let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());

        let output = Command::new("bash")
            .arg("-c")
            .arg(run_script)
            .env("PATH", path)
            .env("FAKE_LOG", &log_path)
            .env("COMPOSE_FILE", "fallback.yaml")
            .env(
                "COMPOSE_FILES",
                "my stack/compose.yaml\n  dir with spaces/overlay *.yaml  \n\nbase.yaml",
            )
            .env("SETTINGS_FILE", "")
            .env("PROFILE", "")
            .env("STRICT", "true")
            .output()
            .expect("execute Validate and lint bash step");
        assert!(
            output.status.success(),
            "Validate and lint step failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let recorded: Vec<String> = fs::read_to_string(&log_path)
            .expect("read recorded args")
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(
            recorded,
            vec![
                "validate",
                "-f",
                "my stack/compose.yaml",
                "-f",
                "dir with spaces/overlay *.yaml",
                "-f",
                "base.yaml",
                "lint",
                "-f",
                "my stack/compose.yaml",
                "-f",
                "dir with spaces/overlay *.yaml",
                "-f",
                "base.yaml",
            ]
        );
    }
}

#[test]
fn container_toolchains_buildkit_and_dependabot_pins_stay_in_sync() {
    let toolchain_toml = fs::read_to_string(repo_root().join("rust-toolchain.toml"))
        .expect("read rust-toolchain.toml")
        .parse::<Table>()
        .expect("parse rust-toolchain.toml");
    let rust_channel = toolchain_toml["toolchain"]["channel"]
        .as_str()
        .expect("rust-toolchain.toml [toolchain].channel");

    let rust_image_re = regex::Regex::new(&format!(
        r"rust:{}-slim-bookworm@sha256:([0-9a-f]{{64}})",
        regex::escape(rust_channel)
    ))
    .expect("compile rust image regex");

    let dockerfile = fs::read_to_string(repo_root().join("dev-cluster/Dockerfile"))
        .expect("read dev-cluster/Dockerfile");
    let docker_match = rust_image_re
        .find(&dockerfile)
        .unwrap_or_else(|| {
            panic!(
                "dev-cluster/Dockerfile must pin rust:{rust_channel}-slim-bookworm@sha256:<digest>"
            )
        })
        .as_str();

    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let just_pins = parse_justfile_version_pins(&justfile);
    let shellcheck_version = just_pins
        .get("SHELLCHECK_VERSION")
        .expect("justfile SHELLCHECK_VERSION");
    let actionlint_version = just_pins
        .get("ACTIONLINT_VERSION")
        .expect("justfile ACTIONLINT_VERSION");

    let devcontainer_raw =
        fs::read_to_string(repo_root().join(".devcontainer/contributor/devcontainer.json"))
            .expect("read .devcontainer/contributor/devcontainer.json");
    let devcontainer: JsonValue =
        serde_json::from_str(&devcontainer_raw).expect("parse contributor devcontainer.json");
    assert_eq!(
        devcontainer["image"].as_str(),
        Some(docker_match),
        ".devcontainer/contributor/devcontainer.json image must match dev-cluster/Dockerfile ({docker_match})"
    );
    let post_create = devcontainer["postCreateCommand"]
        .as_str()
        .expect("contributor devcontainer postCreateCommand");
    assert!(
        post_create.contains("cargo install just --locked --version ")
            && post_create.contains(&format!("sc_ver={shellcheck_version}"))
            && post_create.contains("sha256sum --check --strict"),
        "contributor devcontainer must pin just and checksum-verify shellcheck {shellcheck_version}"
    );

    let sandbox_raw = fs::read_to_string(repo_root().join(".devcontainer/sandbox.json"))
        .expect("read .devcontainer/sandbox.json");
    let sandbox: JsonValue = serde_json::from_str(&sandbox_raw).expect("parse sandbox.json");
    let dockerfile_extra = sandbox["dockerfileExtra"]
        .as_str()
        .expect("sandbox dockerfileExtra");
    assert!(
        dockerfile_extra.contains("cargo install just --locked --version ")
            && dockerfile_extra.contains(&format!("sc_ver={shellcheck_version}"))
            && dockerfile_extra.contains(&format!("version={actionlint_version}"))
            && !dockerfile_extra.contains("_checksums.txt")
            && dockerfile_extra
                .contains("8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8"),
        ".devcontainer/sandbox.json must pin just, shellcheck {shellcheck_version}, and actionlint {actionlint_version} SHA-256 directly"
    );

    let devcluster_workflow =
        fs::read_to_string(repo_root().join(".github/workflows/dev-cluster.yml"))
            .expect("read dev-cluster.yml");
    let buildkit_re = regex::Regex::new(
        r"image=mirror\.gcr\.io/moby/buildkit:v[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}",
    )
    .expect("compile buildkit digest regex");
    assert!(
        buildkit_re.is_match(&devcluster_workflow),
        ".github/workflows/dev-cluster.yml must digest-pin the BuildKit image with @sha256:"
    );

    let dependabot_raw = fs::read_to_string(repo_root().join(".github/dependabot.yml"))
        .expect("read dependabot.yml");
    let dependabot: serde_norway::Value =
        serde_norway::from_str(&dependabot_raw).expect("parse dependabot.yml");
    let updates: BTreeSet<(&str, &str)> = dependabot["updates"]
        .as_sequence()
        .expect("dependabot updates")
        .iter()
        .filter_map(|entry| {
            Some((
                entry["package-ecosystem"].as_str()?,
                entry["directory"].as_str()?,
            ))
        })
        .collect();
    for expected in [
        ("cargo", "/"),
        ("cargo", "/companions/hpc-compose-bar"),
        ("cargo", "/companions/hpc-compose-mcp"),
        ("cargo", "/fuzz"),
        ("docker", "/dev-cluster"),
        ("docker", "/.devcontainer/contributor"),
        ("npm", "/tools/docs-qa"),
    ] {
        assert!(
            updates.contains(&expected),
            ".github/dependabot.yml must monitor {expected:?}; got {updates:?}"
        );
    }
}

/// Extracts an explicitly pinned integer schema version from an output schema
/// (`x-schema-version`, `properties.schema_version.const`, single-element `enum`,
/// or `default`), returning `None` for unversioned bare-payload schemas.
///
/// Generated versioned output schemas stamp both `x-schema-version` and
/// `properties.schema_version.const` (`1`), while legacy released baseline files
/// prior to version stamping omit both (`None`, defaulting to `1`). Compatibility
/// against `schema/outputs/released/` is therefore strictly enforced whenever
/// `current_ver <= released_ver`.
fn declared_output_schema_version(doc: &JsonValue) -> Option<u64> {
    if let Some(v) = doc.get("x-schema-version").and_then(JsonValue::as_u64) {
        return Some(v);
    }
    let prop = doc.pointer("/properties/schema_version")?;
    if let Some(v) = prop.get("const").and_then(JsonValue::as_u64) {
        return Some(v);
    }
    if let Some(v) = prop.get("default").and_then(JsonValue::as_u64) {
        return Some(v);
    }
    if let Some(arr) = prop.get("enum").and_then(JsonValue::as_array)
        && arr.len() == 1
        && let Some(v) = arr[0].as_u64()
    {
        return Some(v);
    }
    None
}

fn resolve_schema_node<'a>(
    root: &'a JsonValue,
    node: &'a JsonValue,
) -> (&'a JsonValue, Option<&'a str>) {
    if let Some(ref_str) = node.get("$ref").and_then(JsonValue::as_str)
        && let Some(pointer) = ref_str.strip_prefix('#')
        && let Some(target) = root.pointer(pointer)
    {
        return (target, Some(ref_str));
    }
    (node, None)
}

fn collect_schema_types(root: &JsonValue, node: &JsonValue) -> BTreeSet<String> {
    fn inner(
        root: &JsonValue,
        node: &JsonValue,
        seen_refs: &mut BTreeSet<String>,
        out: &mut BTreeSet<String>,
    ) {
        let (resolved, ref_opt) = resolve_schema_node(root, node);
        if let Some(r) = ref_opt
            && !seen_refs.insert(r.to_string())
        {
            return;
        }
        let Some(obj) = resolved.as_object() else {
            return;
        };
        if let Some(ty) = obj.get("type") {
            match ty {
                JsonValue::String(s) => {
                    out.insert(s.clone());
                }
                JsonValue::Array(items) => {
                    for item in items {
                        if let Some(s) = item.as_str() {
                            out.insert(s.to_string());
                        }
                    }
                }
                _ => {}
            }
        }
        for combinator in ["anyOf", "oneOf", "allOf"] {
            if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
                for branch in branches {
                    inner(root, branch, seen_refs, out);
                }
            }
        }
        if out.is_empty()
            && let Some(c) = obj.get("const")
        {
            let inferred = match c {
                JsonValue::Null => "null",
                JsonValue::Bool(_) => "boolean",
                JsonValue::Number(n) if n.is_i64() || n.is_u64() => "integer",
                JsonValue::Number(_) => "number",
                JsonValue::String(_) => "string",
                JsonValue::Array(_) => "array",
                JsonValue::Object(_) => "object",
            };
            out.insert(inferred.to_string());
        }
    }
    let mut seen = BTreeSet::new();
    let mut out = BTreeSet::new();
    inner(root, node, &mut seen, &mut out);
    out
}

fn collect_string_enum_variants(root: &JsonValue, node: &JsonValue) -> Option<BTreeSet<String>> {
    let (resolved, _) = resolve_schema_node(root, node);
    let obj = resolved.as_object()?;
    if obj.contains_key("properties") {
        return None;
    }
    if let Some(arr) = obj.get("enum").and_then(JsonValue::as_array) {
        let strings: Option<BTreeSet<String>> = arr
            .iter()
            .filter(|v| !v.is_null())
            .map(|v| v.as_str().map(str::to_string))
            .collect();
        return strings.filter(|s| !s.is_empty());
    }
    for combinator in ["oneOf", "anyOf"] {
        if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
            let mut variants = BTreeSet::new();
            let mut all_string_enum_branches = true;
            for branch in branches {
                let (b, _) = resolve_schema_node(root, branch);
                if b.get("type").and_then(JsonValue::as_str) == Some("null") {
                    continue;
                }
                if b.get("properties").is_some() {
                    all_string_enum_branches = false;
                    break;
                }
                if let Some(s) = b.get("const").and_then(JsonValue::as_str) {
                    variants.insert(s.to_string());
                } else if let Some(arr) = b.get("enum").and_then(JsonValue::as_array) {
                    let mut branch_ok = !arr.is_empty();
                    for item in arr {
                        if let Some(s) = item.as_str() {
                            variants.insert(s.to_string());
                        } else if !item.is_null() {
                            branch_ok = false;
                            break;
                        }
                    }
                    if !branch_ok {
                        all_string_enum_branches = false;
                        break;
                    }
                } else {
                    all_string_enum_branches = false;
                    break;
                }
            }
            if all_string_enum_branches && !variants.is_empty() {
                return Some(variants);
            }
        }
    }
    None
}

fn is_null_branch(root: &JsonValue, branch: &JsonValue) -> bool {
    let (resolved, _) = resolve_schema_node(root, branch);
    resolved.get("type").and_then(JsonValue::as_str) == Some("null")
}

/// Extracts the non-null branches of a `oneOf`/`anyOf` combinator, if present.
fn non_null_union_branches<'a>(
    root: &'a JsonValue,
    node: &'a JsonValue,
) -> Option<(&'static str, Vec<&'a JsonValue>)> {
    let (resolved, _) = resolve_schema_node(root, node);
    let obj = resolved.as_object()?;
    for combinator in ["oneOf", "anyOf"] {
        if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
            let non_null: Vec<&JsonValue> = branches
                .iter()
                .filter(|b| !is_null_branch(root, b))
                .collect();
            return Some((combinator, non_null));
        }
    }
    None
}

/// Unwraps `anyOf`/`oneOf` wrappers of the form `[<non-null branch>, {"type": "null"}]`
/// and single-element `allOf` wrappers generated by `schemars`.
fn unwrap_single_branch<'a>(root: &'a JsonValue, node: &'a JsonValue) -> &'a JsonValue {
    fn inner<'a>(root: &'a JsonValue, node: &'a JsonValue, depth: usize) -> &'a JsonValue {
        if depth >= 32 {
            return node;
        }
        let (resolved, _) = resolve_schema_node(root, node);
        let Some(obj) = resolved.as_object() else {
            return resolved;
        };
        if let Some(all_of) = obj.get("allOf").and_then(JsonValue::as_array)
            && all_of.len() == 1
            && !obj.contains_key("properties")
            && !obj.contains_key("items")
        {
            return inner(root, &all_of[0], depth + 1);
        }
        for combinator in ["anyOf", "oneOf"] {
            if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
                let non_null: Vec<&JsonValue> = branches
                    .iter()
                    .filter(|b| !is_null_branch(root, b))
                    .collect();
                if non_null.len() == 1 && non_null.len() < branches.len() {
                    return inner(root, non_null[0], depth + 1);
                }
            }
        }
        resolved
    }
    inner(root, node, 0)
}

/// Unwraps one layer of a nullable `Option<T>` (`[non_null, {"type": "null"}]`)
/// or single-element `allOf` wrapper without resolving the inner `$ref`, so
/// callers can recurse while preserving `$ref` cycle tracking.
fn unwrap_single_step<'a>(root: &'a JsonValue, resolved: &'a JsonValue) -> Option<&'a JsonValue> {
    let obj = resolved.as_object()?;
    if obj.contains_key("properties") || obj.contains_key("items") {
        return None;
    }
    if let Some(all_of) = obj.get("allOf").and_then(JsonValue::as_array)
        && all_of.len() == 1
    {
        return Some(&all_of[0]);
    }
    for combinator in ["anyOf", "oneOf"] {
        if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
            let non_null: Vec<&JsonValue> = branches
                .iter()
                .filter(|b| !is_null_branch(root, b))
                .collect();
            if non_null.len() == 1 && non_null.len() < branches.len() {
                return Some(non_null[0]);
            }
        }
    }
    None
}

/// Extracts the discriminator property name from an internally tagged branch
/// key (`tag:<field>=<value>`).
fn discriminator_field(key: &str) -> Option<&str> {
    let rest = key.strip_prefix("tag:")?;
    let (field, value) = rest.split_once('=')?;
    (!field.is_empty() && !value.is_empty()).then_some(field)
}

/// Derives a structural key identifying one branch of a multi-branch
/// `oneOf`/`anyOf`/`allOf` combinator so branches can be matched across
/// released and current schemas independent of ordering.
fn branch_identity(root: &JsonValue, raw_branch: &JsonValue) -> Option<String> {
    let (resolved, ref_opt) = resolve_schema_node(root, raw_branch);
    if let Some(obj) = resolved.as_object() {
        // 1. Internally tagged object (`properties.type.const`, or any property with `const`).
        if let Some(props) = obj.get("properties").and_then(JsonValue::as_object) {
            if let Some(tag) = props
                .get("type")
                .and_then(|p| p.get("const"))
                .and_then(JsonValue::as_str)
            {
                return Some(format!("tag:type={tag}"));
            }
            let mut const_tags: Vec<(String, String)> = props
                .iter()
                .filter_map(|(k, v)| {
                    v.get("const")
                        .and_then(JsonValue::as_str)
                        .map(|c| (k.clone(), c.to_string()))
                })
                .collect();
            const_tags.sort();
            if const_tags.len() == 1 {
                let (k, c) = &const_tags[0];
                return Some(format!("tag:{k}={c}"));
            }
        }
        // 2. Top-level `const` literal branch.
        if let Some(c) = obj.get("const") {
            return Some(format!("const:{c}"));
        }
    }
    // 3. `$ref` target name (e.g. `ArtifactExportReport` / `ArtifactVerifyReport`).
    if let Some(r) = ref_opt {
        return Some(format!("ref:{r}"));
    }
    // 4. Externally tagged single-key object (`required: [k]`, `properties: {k: ...}`).
    if let Some(obj) = resolved.as_object()
        && let Some(props) = obj.get("properties").and_then(JsonValue::as_object)
        && props.len() == 1
        && let Some(only_key) = props.keys().next()
        && obj
            .get("required")
            .and_then(JsonValue::as_array)
            .is_some_and(|req| req.len() == 1 && req[0].as_str() == Some(only_key.as_str()))
    {
        return Some(format!("variant:{only_key}"));
    }
    // 5. Distinct JSON primitive/container type (e.g. `SpecDuration`: integer vs string).
    let non_null_types: Vec<String> = collect_schema_types(root, resolved)
        .into_iter()
        .filter(|t| t != "null")
        .collect();
    if non_null_types.len() == 1 {
        return Some(format!("type:{}", non_null_types[0]));
    }
    None
}

/// Checks backward compatibility of a JSON **output** schema (producer -> consumer)
/// under **covariant** rules:
/// - Properties in the released schema must remain present (adding properties is allowed).
/// - Every `required` field in the released schema must remain `required` (making
///   additional fields `required` strengthens the producer guarantee and is allowed).
/// - Output types must not widen (every type the current schema can emit must be
///   covered by the released schema, allowing narrowings such as `["string", "null"] -> "string"`
///   and `"number" -> "integer"`, while forbidding `"string" -> ["string", "null"]`
///   and `"integer" -> "number"`).
/// - Output string enums forbid removing existing variants while allowing additive
///   variants (e.g. `PromptStateKind::NeedsAction` in `prompt.schema.json`) as
///   forward-compatible extensions.
/// - Discriminator-tagged `oneOf` unions (where every released branch carries a
///   unique `tag:<field>=<value>` key on the same discriminator field) allow
///   additive variants carrying a distinct tag on that same discriminator field
///   when every released branch remains matched, while forbidding removed
///   branches, modified existing branches, or anonymous/unkeyed widening.
fn check_schema_backward_compatible(
    released_root: &JsonValue,
    current_root: &JsonValue,
) -> Vec<String> {
    let released_ver_opt = declared_output_schema_version(released_root);
    let current_ver_opt = declared_output_schema_version(current_root);
    if let (Some(old_ver), Some(new_ver)) = (released_ver_opt, current_ver_opt)
        && new_ver < old_ver
    {
        return vec![format!(
            "$: schema_version regressed from {old_ver} to {new_ver}"
        )];
    }
    let released_ver = released_ver_opt.unwrap_or(1);
    if let Some(current_ver) = current_ver_opt
        && current_ver > released_ver
    {
        return Vec::new();
    }

    struct SchemaWalkCtx<'a> {
        old_root: &'a JsonValue,
        new_root: &'a JsonValue,
        visited: BTreeSet<(String, String)>,
        errors: Vec<String>,
    }

    impl<'a> SchemaWalkCtx<'a> {
        fn compare_branch_lists(
            &mut self,
            old_branches: &[&'a JsonValue],
            new_branches: &[&'a JsonValue],
            combinator: &str,
            forbid_new_unmatched: bool,
            path: &str,
        ) {
            let mut old_key_counts: BTreeMap<String, usize> = BTreeMap::new();
            let old_keys: Vec<Option<String>> = old_branches
                .iter()
                .map(|b| {
                    let k = branch_identity(self.old_root, b);
                    if let Some(ref key) = k {
                        *old_key_counts.entry(key.clone()).or_insert(0) += 1;
                    }
                    k
                })
                .collect();
            let mut old_by_unique_key: BTreeMap<String, &'a JsonValue> = BTreeMap::new();
            let mut old_unkeyed: Vec<&'a JsonValue> = Vec::new();
            for (branch, key_opt) in old_branches.iter().zip(old_keys.iter()) {
                if let Some(key) = key_opt
                    && old_key_counts.get(key) == Some(&1)
                {
                    old_by_unique_key.insert(key.clone(), *branch);
                } else {
                    old_unkeyed.push(*branch);
                }
            }

            let mut new_key_counts: BTreeMap<String, usize> = BTreeMap::new();
            let new_keys: Vec<Option<String>> = new_branches
                .iter()
                .map(|b| {
                    let k = branch_identity(self.new_root, b);
                    if let Some(ref key) = k {
                        *new_key_counts.entry(key.clone()).or_insert(0) += 1;
                    }
                    k
                })
                .collect();

            let mut matched_old_keys: BTreeSet<String> = BTreeSet::new();
            let mut new_unmatched: Vec<(&'a JsonValue, Option<String>)> = Vec::new();
            for (&branch, key_opt) in new_branches.iter().zip(new_keys.iter()) {
                if let Some(key) = key_opt
                    && new_key_counts.get(key) == Some(&1)
                    && let Some(&old_branch) = old_by_unique_key.get(key)
                {
                    matched_old_keys.insert(key.clone());
                    self.walk(old_branch, branch, &format!("{path}[{combinator}:{key}]"));
                } else {
                    new_unmatched.push((branch, key_opt.clone()));
                }
            }

            let mut missing_old_keys = Vec::new();
            if forbid_new_unmatched {
                for old_key in old_by_unique_key.keys() {
                    if !matched_old_keys.contains(old_key) {
                        missing_old_keys.push(old_key.as_str());
                        self.errors.push(format!(
                            "{path}: {combinator} branch '{old_key}' was removed"
                        ));
                    }
                }
            }

            // Discriminator-tagged `oneOf` unions (every old branch uniquely tagged
            // on the same discriminator field, and every old branch matched) allow
            // additive variants carrying a distinct tag on that same discriminator.
            let old_discriminator_field = if combinator == "oneOf"
                && old_unkeyed.is_empty()
                && !old_by_unique_key.is_empty()
                && missing_old_keys.is_empty()
            {
                let mut fields = old_by_unique_key.keys().map(|k| discriminator_field(k));
                let first = fields.next().flatten();
                first.filter(|f| fields.all(|other| other == Some(*f)))
            } else {
                None
            };

            if !new_unmatched.is_empty() {
                if new_unmatched.len() == old_unkeyed.len() {
                    for (idx, (&old_branch, (new_branch, _))) in
                        old_unkeyed.iter().zip(new_unmatched.iter()).enumerate()
                    {
                        self.walk(
                            old_branch,
                            new_branch,
                            &format!("{path}[{combinator}:{idx}]"),
                        );
                    }
                } else if forbid_new_unmatched {
                    for (_, key_opt) in new_unmatched {
                        let is_additive_tagged = old_discriminator_field.is_some()
                            && key_opt.as_deref().is_some_and(|key| {
                                discriminator_field(key) == old_discriminator_field
                                    && new_key_counts.get(key) == Some(&1)
                            });
                        if !is_additive_tagged {
                            let label = key_opt.as_deref().unwrap_or("anonymous");
                            self.errors.push(format!(
                                "{path}: {combinator} widened with unmatched branch '{label}'"
                            ));
                        }
                    }
                }
            } else if forbid_new_unmatched && !old_unkeyed.is_empty() {
                self.errors.push(format!(
                    "{path}: {combinator} removed {} unkeyed branch(es)",
                    old_unkeyed.len()
                ));
            }
        }

        fn walk(&mut self, old_node: &'a JsonValue, new_node: &'a JsonValue, path: &str) {
            let (old_res, old_ref) = resolve_schema_node(self.old_root, old_node);
            let (new_res, new_ref) = resolve_schema_node(self.new_root, new_node);
            if let (Some(r1), Some(r2)) = (old_ref, new_ref)
                && !self.visited.insert((r1.to_string(), r2.to_string()))
            {
                return;
            }

            // 0. Boolean schemas: `true` is the unconstrained top type (accepts any
            //    JSON value) and `false` is the bottom type (accepts no JSON value).
            //    Narrowing a released `true` schema to a typed object, nullable
            //    reference, or tagged union is covariant and backward compatible;
            //    widening a constrained schema to `true` (or widening `false`) is
            //    breaking.
            if old_res.as_bool() == Some(true) {
                return;
            }
            if new_res.as_bool() == Some(true) {
                let old_unconstrained = old_res.as_object().is_some_and(|obj| obj.is_empty());
                if !old_unconstrained {
                    self.errors
                        .push(format!("{path}: schema widened to unconstrained true"));
                }
                return;
            }
            if old_res.as_bool() == Some(false) {
                if new_res.as_bool() != Some(false) {
                    self.errors
                        .push(format!("{path}: bottom schema `false` was widened"));
                }
                return;
            }

            // 1. Covariant output type check: widening such as `string -> [string, null]`
            //    or `integer -> number` breaks existing consumers; narrowing
            //    (`[string, null] -> string`, `number -> integer`) is safe.
            let old_types = collect_schema_types(self.old_root, old_res);
            let new_types = collect_schema_types(self.new_root, new_res);
            if !old_types.is_empty() && !new_types.is_empty() {
                for ty in &new_types {
                    let covered =
                        old_types.contains(ty) || (ty == "integer" && old_types.contains("number"));
                    if !covered {
                        self.errors.push(format!(
                            "{path}: type widened (released allowed {old_types:?}, current allows {new_types:?})"
                        ));
                    }
                }
            }

            // 1b. Peel nullable `Option<T>` (`anyOf`/`oneOf: [T, null]`) and
            //     single-element `allOf` wrappers after the covariant type check
            //     above so unions or enums nested inside `Option<T>` (such as
            //     `Option<SuggestedFix>`) are inspected with full `$ref` tracking.
            let old_step = unwrap_single_step(self.old_root, old_res);
            let new_step = unwrap_single_step(self.new_root, new_res);
            if old_step.is_some() || new_step.is_some() {
                self.walk(
                    old_step.unwrap_or(old_res),
                    new_step.unwrap_or(new_res),
                    path,
                );
                return;
            }

            // 2. Output string enum / const-union check: removing released variants is
            //    breaking; additive string enum variants are allowed as forward-compatible.
            let old_enum = collect_string_enum_variants(self.old_root, old_res);
            let new_enum = collect_string_enum_variants(self.new_root, new_res);
            match (&old_enum, &new_enum) {
                (Some(old_variants), Some(new_variants)) => {
                    for removed in old_variants.difference(new_variants) {
                        self.errors
                            .push(format!("{path}: enum variant '{removed}' was removed"));
                    }
                    return;
                }
                (Some(_), None) => {
                    self.errors.push(format!(
                        "{path}: string enum constraint was removed (widened to arbitrary string)"
                    ));
                    return;
                }
                _ => {}
            }

            // 3. Multi-branch `allOf` combinators.
            if let (Some(old_all), Some(new_all)) = (
                old_res.get("allOf").and_then(JsonValue::as_array),
                new_res.get("allOf").and_then(JsonValue::as_array),
            ) && (old_all.len() > 1 || new_all.len() > 1)
            {
                let old_refs: Vec<&JsonValue> = old_all.iter().collect();
                let new_refs: Vec<&JsonValue> = new_all.iter().collect();
                self.compare_branch_lists(&old_refs, &new_refs, "allOf", false, path);
            }

            // 4. Structural `oneOf`/`anyOf` unions (not pure string enums above
            //    and not nullable wrappers already peeled in step 1b). Includes
            //    single-branch tagged `oneOf` enums so both mutations to the
            //    existing variant and additive variants are checked.
            let old_union = non_null_union_branches(self.old_root, old_res);
            let new_union = non_null_union_branches(self.new_root, new_res);
            let has_union = old_union.as_ref().is_some_and(|(_, b)| !b.is_empty())
                || new_union.as_ref().is_some_and(|(_, b)| !b.is_empty());
            if has_union {
                let combinator = new_union
                    .as_ref()
                    .or(old_union.as_ref())
                    .map(|(c, _)| *c)
                    .unwrap_or("oneOf");
                let old_branches: Vec<&JsonValue> = old_union
                    .map(|(_, b)| b)
                    .unwrap_or_else(|| vec![unwrap_single_branch(self.old_root, old_res)]);
                let new_branches: Vec<&JsonValue> = new_union
                    .map(|(_, b)| b)
                    .unwrap_or_else(|| vec![unwrap_single_branch(self.new_root, new_res)]);
                self.compare_branch_lists(&old_branches, &new_branches, combinator, true, path);
            }

            // Unwrap nullable `Option<T>` / single-element `allOf` wrappers to compare
            // any object or array constraints on this node.
            let old_inner = unwrap_single_branch(self.old_root, old_res);
            let new_inner = unwrap_single_branch(self.new_root, new_res);
            let (Some(old_obj), Some(new_obj)) = (old_inner.as_object(), new_inner.as_object())
            else {
                return;
            };

            // 5. Object properties: every released property must still exist and stay compatible.
            if let Some(old_props) = old_obj.get("properties").and_then(JsonValue::as_object) {
                let new_props = new_obj.get("properties").and_then(JsonValue::as_object);
                for (prop_name, old_prop_schema) in old_props {
                    let child_path = format!("{path}.{prop_name}");
                    match new_props.and_then(|props| props.get(prop_name)) {
                        Some(new_prop_schema) => {
                            self.walk(old_prop_schema, new_prop_schema, &child_path)
                        }
                        None => self
                            .errors
                            .push(format!("{child_path}: property was removed")),
                    }
                }
            }

            // 6. Required fields (covariant): dropping a previously guaranteed `required`
            //    field from an existing object breaks consumers; adding new `required`
            //    fields strengthens the producer guarantee and is backward compatible.
            let new_is_object = new_obj.contains_key("properties")
                || new_types.contains("object")
                || new_obj.contains_key("required");
            if new_is_object
                && let Some(old_req) = old_obj.get("required").and_then(JsonValue::as_array)
            {
                let new_req: BTreeSet<&str> = new_obj
                    .get("required")
                    .and_then(JsonValue::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(JsonValue::as_str)
                    .collect();
                for field in old_req.iter().filter_map(JsonValue::as_str) {
                    if !new_req.contains(field) {
                        self.errors.push(format!(
                            "{path}: required field '{field}' was dropped from existing object"
                        ));
                    }
                }
            }

            // 7. Map value schemas (`additionalProperties`).
            if let (Some(old_addl), Some(new_addl)) = (
                old_obj.get("additionalProperties"),
                new_obj.get("additionalProperties"),
            ) && old_addl.is_object()
                && new_addl.is_object()
            {
                self.walk(old_addl, new_addl, &format!("{path}.*"));
            }

            // 8. Array element schemas (`items`).
            if let (Some(old_items), Some(new_items)) = (old_obj.get("items"), new_obj.get("items"))
                && old_items.is_object()
                && new_items.is_object()
            {
                self.walk(old_items, new_items, &format!("{path}[]"));
            }
        }
    }

    let mut ctx = SchemaWalkCtx {
        old_root: released_root,
        new_root: current_root,
        visited: BTreeSet::new(),
        errors: Vec::new(),
    };
    ctx.walk(released_root, current_root, "$");
    ctx.errors
}

/// Ensures every current JSON output schema under `schema/outputs/` remains
/// backward compatible with the released contract baseline under
/// `schema/outputs/released/` under covariant output-schema rules: removing a
/// property, dropping a `required` field, widening a field's type, removing an
/// enum variant, or breaking/widening a `oneOf`/`anyOf`/`allOf` branch fails
/// unless `schema_version` was bumped.
#[test]
fn output_schemas_are_backward_compatible_with_released_baseline() {
    let outputs_dir = repo_root().join("schema/outputs");
    let released_dir = outputs_dir.join("released");
    assert!(
        released_dir.is_dir(),
        "missing released output schema baseline directory {}",
        released_dir.display()
    );

    let mut released_files: Vec<PathBuf> = fs::read_dir(&released_dir)
        .expect("read schema/outputs/released")
        .map(|entry| entry.expect("released schema entry").path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".schema.json"))
        })
        .collect();
    released_files.sort();
    assert!(
        !released_files.is_empty(),
        "schema/outputs/released must contain the released *.schema.json baseline"
    );

    let mut all_violations = Vec::new();
    for released_path in released_files {
        let name = released_path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("UTF-8 schema name");
        let current_path = outputs_dir.join(name);
        if !current_path.is_file() {
            all_violations.push(format!("{name}: released output schema was removed"));
            continue;
        }
        let released_doc: JsonValue = serde_json::from_str(
            &fs::read_to_string(&released_path).expect("read released schema"),
        )
        .unwrap_or_else(|e| panic!("invalid JSON in {}: {e}", released_path.display()));
        let current_doc: JsonValue =
            serde_json::from_str(&fs::read_to_string(&current_path).expect("read current schema"))
                .unwrap_or_else(|e| panic!("invalid JSON in {}: {e}", current_path.display()));
        for err in check_schema_backward_compatible(&released_doc, &current_doc) {
            all_violations.push(format!("{name}: {err}"));
        }
    }

    assert!(
        all_violations.is_empty(),
        "breaking JSON output schema changes detected against schema/outputs/released/ \
         (keep changes additive/covariant or bump schema_version):\n{}",
        all_violations.join("\n")
    );
}

#[test]
fn output_schema_compatibility_checker_enforces_covariance_and_branch_recursion() {
    let baseline = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": "string" },
            "count": { "type": "integer" },
            "note": { "type": ["string", "null"] },
            "ratio": { "type": "number" },
            "status": { "enum": ["ok", "warn"] },
            "check": {
                "oneOf": [
                    {
                        "type": "object",
                        "required": ["type", "port"],
                        "properties": {
                            "type": { "const": "tcp", "type": "string" },
                            "port": { "type": "integer" }
                        }
                    },
                    {
                        "type": "object",
                        "required": ["type", "url"],
                        "properties": {
                            "type": { "const": "http", "type": "string" },
                            "url": { "type": "string" }
                        }
                    }
                ]
            }
        }
    });

    // Covariant / additive changes pass: new optional field, newly required field,
    // additive enum variant, and type narrowings (`[string, null] -> string`,
    // `number -> integer`).
    let compatible = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count", "note"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": "string" },
            "count": { "type": "integer" },
            "note": { "type": "string" },
            "ratio": { "type": "integer" },
            "status": { "enum": ["ok", "warn", "needs_action"] },
            "check": baseline["properties"]["check"].clone(),
            "extra_optional": { "type": "boolean" }
        }
    });
    assert!(
        check_schema_backward_compatible(&baseline, &compatible).is_empty(),
        "additive fields, newly required fields, additive enum variants, and type narrowings must be accepted"
    );

    // Removing a property fails.
    let removed_prop = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": "string" },
            "count": { "type": "integer" },
            "ratio": { "type": "number" },
            "status": { "enum": ["ok", "warn"] },
            "check": baseline["properties"]["check"].clone()
        }
    });
    let errs = check_schema_backward_compatible(&baseline, &removed_prop);
    assert!(
        errs.iter()
            .any(|e| e.contains("$.note: property was removed")),
        "expected removed property error, got {errs:?}"
    );

    // Dropping a `required` field fails.
    let dropped_required = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "count"],
        "properties": baseline["properties"].clone()
    });
    let errs = check_schema_backward_compatible(&baseline, &dropped_required);
    assert!(
        errs.iter()
            .any(|e| e.contains("required field 'job_id' was dropped")),
        "expected dropped required field error, got {errs:?}"
    );

    // Widening types (`string -> [string, null]`, `integer -> number`) and
    // removing enum variants fail.
    let widened = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": ["string", "null"] },
            "count": { "type": "number" },
            "note": { "type": ["string", "null"] },
            "ratio": { "type": "number" },
            "status": { "enum": ["ok"] },
            "check": baseline["properties"]["check"].clone()
        }
    });
    let errs = check_schema_backward_compatible(&baseline, &widened);
    assert!(
        errs.iter().any(|e| e.contains("$.job_id: type widened")),
        "expected nullability widening error, got {errs:?}"
    );
    assert!(
        errs.iter().any(|e| e.contains("$.count: type widened")),
        "expected numeric widening error, got {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|e| e.contains("enum variant 'warn' was removed")),
        "expected removed enum variant error, got {errs:?}"
    );

    // Breaking a multi-branch `oneOf` (dropping a property inside a branch,
    // widening a field type, or widening the union with an untagged branch) fails.
    let broken_one_of = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": "string" },
            "count": { "type": "integer" },
            "note": { "type": ["string", "null"] },
            "ratio": { "type": "number" },
            "status": { "enum": ["ok", "warn"] },
            "check": {
                "oneOf": [
                    {
                        "type": "object",
                        "required": ["type"],
                        "properties": {
                            "type": { "const": "tcp", "type": "string" }
                        }
                    },
                    {
                        "type": "object",
                        "required": ["type", "url"],
                        "properties": {
                            "type": { "const": "http", "type": "string" },
                            "url": { "type": ["string", "null"] }
                        }
                    },
                    {
                        "type": "object",
                        "properties": {
                            "untagged": { "type": "string" }
                        }
                    }
                ]
            }
        }
    });
    let errs = check_schema_backward_compatible(&baseline, &broken_one_of);
    assert!(
        errs.iter()
            .any(|e| e.contains("$.check[oneOf:tag:type=tcp].port: property was removed")),
        "expected removed property inside oneOf branch error, got {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|e| e.contains("$.check[oneOf:tag:type=http].url: type widened")),
        "expected widened property inside oneOf branch error, got {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|e| e.contains("$.check: oneOf widened with unmatched branch 'type:object'")),
        "expected untagged oneOf union widening error, got {errs:?}"
    );

    // Bumping `schema_version` permits breaking changes, while regressing it fails.
    let bumped = serde_json::json!({
        "type": "object",
        "required": ["schema_version"],
        "properties": {
            "schema_version": { "type": "integer", "const": 2 }
        }
    });
    assert!(
        check_schema_backward_compatible(&baseline, &bumped).is_empty(),
        "bumping schema_version must allow breaking changes"
    );
    let regressed = serde_json::json!({
        "type": "object",
        "required": ["schema_version"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 }
        }
    });
    let errs = check_schema_backward_compatible(&bumped, &regressed);
    assert!(
        errs.iter().any(|e| e.contains("schema_version regressed")),
        "expected schema_version regression error, got {errs:?}"
    );
}

#[test]
fn output_schema_compatibility_allows_additive_discriminator_tagged_one_of_variants() {
    let make_schema = |variants: JsonValue| {
        serde_json::json!({
            "$defs": {
                "SuggestedFix": {
                    "oneOf": variants
                }
            },
            "type": "object",
            "required": ["schema_version"],
            "properties": {
                "schema_version": { "type": "integer", "const": 1 },
                "fix": {
                    "anyOf": [
                        { "$ref": "#/$defs/SuggestedFix" },
                        { "type": "null" }
                    ]
                }
            }
        })
    };

    let depends_on_variant = serde_json::json!({
        "type": "object",
        "required": ["kind", "service", "dependency", "condition"],
        "properties": {
            "kind": { "const": "depends_on_condition", "type": "string" },
            "service": { "type": "string" },
            "dependency": { "type": "string" },
            "condition": { "type": "string" }
        }
    });
    let second_variant = serde_json::json!({
        "type": "object",
        "required": ["kind", "service", "field", "value"],
        "properties": {
            "kind": { "const": "set_field", "type": "string" },
            "service": { "type": "string" },
            "field": { "type": "string" },
            "value": { "type": "string" }
        }
    });

    let baseline = make_schema(serde_json::json!([depends_on_variant]));

    // Adding a second distinct `kind`-tagged variant is forward-compatible.
    let additive = make_schema(serde_json::json!([depends_on_variant, second_variant]));
    let errs = check_schema_backward_compatible(&baseline, &additive);
    assert!(
        errs.is_empty(),
        "adding a second kind-tagged oneOf variant must pass under schema_version = 1, got {errs:?}"
    );

    // Removing an existing `kind`-tagged variant fails.
    let removed = make_schema(serde_json::json!([second_variant]));
    let errs = check_schema_backward_compatible(&baseline, &removed);
    assert!(
        errs.iter()
            .any(|e| e.contains("oneOf branch 'tag:kind=depends_on_condition' was removed")),
        "removing an existing tagged variant must fail, got {errs:?}"
    );

    // Breaking an existing `kind`-tagged variant while adding a second variant fails.
    let broken_existing = make_schema(serde_json::json!([
        {
            "type": "object",
            "required": ["kind", "service", "dependency"],
            "properties": {
                "kind": { "const": "depends_on_condition", "type": "string" },
                "service": { "type": "string" },
                "dependency": { "type": "string" }
            }
        },
        second_variant
    ]));
    let errs = check_schema_backward_compatible(&baseline, &broken_existing);
    assert!(
        errs.iter().any(|e| e.contains(
            "$.fix[oneOf:tag:kind=depends_on_condition].condition: property was removed"
        )),
        "breaking an existing tagged variant must fail, got {errs:?}"
    );

    // Widening with an anonymous/unkeyed branch or a different discriminator key fails.
    let untagged_widening = make_schema(serde_json::json!([
        depends_on_variant,
        {
            "type": "object",
            "properties": {
                "freeform": { "type": "string" }
            }
        },
        {
            "type": "object",
            "required": ["type"],
            "properties": {
                "type": { "const": "wrong_discriminator", "type": "string" }
            }
        }
    ]));
    let errs = check_schema_backward_compatible(&baseline, &untagged_widening);
    assert!(
        errs.iter()
            .any(|e| e.contains("$.fix: oneOf widened with unmatched branch 'type:object'")),
        "anonymous/untagged oneOf widening must fail, got {errs:?}"
    );
    assert!(
        errs.iter().any(|e| e
            .contains("$.fix: oneOf widened with unmatched branch 'tag:type=wrong_discriminator'")),
        "mismatched discriminator key widening must fail, got {errs:?}"
    );
}

#[test]
fn output_schema_compatibility_handles_unconstrained_boolean_true_narrowing() {
    let released = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "target", "preflight"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "target": true,
            "preflight": true,
            "payload": true
        }
    });

    // Covariant narrowing from released boolean `true` (top type) to a typed
    // object, nullable `$ref`, or discriminated `oneOf` union must pass.
    let narrowed = serde_json::json!({
        "$defs": {
            "GroupedReport": {
                "type": "object",
                "required": ["ok"],
                "properties": { "ok": { "type": "boolean" } }
            },
            "ProbeTarget": {
                "oneOf": [
                    {
                        "type": "object",
                        "required": ["kind", "seconds"],
                        "properties": {
                            "kind": { "const": "sleep", "type": "string" },
                            "seconds": { "type": "integer" }
                        }
                    },
                    {
                        "type": "object",
                        "required": ["kind", "host", "port"],
                        "properties": {
                            "kind": { "const": "tcp", "type": "string" },
                            "host": { "type": "string" },
                            "port": { "type": "integer" }
                        }
                    }
                ]
            }
        },
        "type": "object",
        "required": ["schema_version", "target", "preflight"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "target": { "$ref": "#/$defs/ProbeTarget" },
            "preflight": {
                "anyOf": [
                    { "$ref": "#/$defs/GroupedReport" },
                    { "type": "null" }
                ]
            },
            "payload": {
                "type": "object",
                "required": ["id"],
                "properties": { "id": { "type": "string" } }
            }
        }
    });
    let errs = check_schema_backward_compatible(&released, &narrowed);
    assert!(
        errs.is_empty(),
        "narrowing released `true` schemas to typed objects/unions must pass, got {errs:?}"
    );

    // Widening from a typed schema back to unconstrained `true` must fail.
    let widened_errs = check_schema_backward_compatible(&narrowed, &released);
    assert!(
        widened_errs
            .iter()
            .any(|e| e.contains("$.target: schema widened to unconstrained true")),
        "expected target widening error, got {widened_errs:?}"
    );
    assert!(
        widened_errs
            .iter()
            .any(|e| e.contains("$.preflight: schema widened to unconstrained true")),
        "expected preflight widening error, got {widened_errs:?}"
    );
    assert!(
        widened_errs
            .iter()
            .any(|e| e.contains("$.payload: schema widened to unconstrained true")),
        "expected payload widening error, got {widened_errs:?}"
    );
}

/// Ensures every versioned output schema under `schema/outputs/` pins its
/// declared contract version (`x-schema-version` and
/// `properties.schema_version.const`) so `declared_output_schema_version`
/// never silently returns `None` for a versioned command output.
#[test]
fn every_versioned_output_schema_declares_schema_version() {
    let outputs_dir = repo_root().join("schema/outputs");
    let mut files: Vec<PathBuf> = fs::read_dir(&outputs_dir)
        .expect("read schema/outputs")
        .map(|entry| entry.expect("output schema entry").path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".schema.json"))
        })
        .collect();
    files.sort();
    assert!(!files.is_empty(), "schema/outputs must not be empty");

    let mut versioned_count = 0usize;
    let mut unversioned = Vec::new();
    let mut missing_version = Vec::new();

    for path in files {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("UTF-8 schema name")
            .to_string();
        let doc: JsonValue = serde_json::from_str(&fs::read_to_string(&path).expect("read schema"))
            .unwrap_or_else(|e| panic!("invalid JSON in {}: {e}", path.display()));

        let root_has_sv = doc.pointer("/properties/schema_version").is_some();
        let one_of_sv_props: Vec<&JsonValue> = doc
            .get("oneOf")
            .and_then(JsonValue::as_array)
            .into_iter()
            .flatten()
            .filter_map(|variant| variant.pointer("/properties/schema_version"))
            .collect();
        let is_versioned = root_has_sv || !one_of_sv_props.is_empty();

        if is_versioned {
            versioned_count += 1;
            if declared_output_schema_version(&doc) != Some(1) {
                missing_version.push(format!(
                    "{name}: declared_output_schema_version returned {:?}, expected Some(1)",
                    declared_output_schema_version(&doc)
                ));
            }
            if doc.get("x-schema-version").and_then(JsonValue::as_u64) != Some(1) {
                missing_version.push(format!("{name}: missing or mismatched x-schema-version"));
            }
            if root_has_sv
                && doc
                    .pointer("/properties/schema_version/const")
                    .and_then(JsonValue::as_u64)
                    != Some(1)
            {
                missing_version.push(format!(
                    "{name}: properties.schema_version missing const == 1"
                ));
            }
            for prop in one_of_sv_props {
                if prop.get("const").and_then(JsonValue::as_u64) != Some(1) {
                    missing_version.push(format!(
                        "{name}: oneOf summary schema_version missing const == 1"
                    ));
                }
            }
        } else {
            unversioned.push(name);
        }
    }

    assert!(
        missing_version.is_empty(),
        "versioned output schemas missing pinned version metadata:\n{}",
        missing_version.join("\n")
    );
    assert!(
        versioned_count >= 51,
        "expected at least 51 versioned output schemas, found {versioned_count}"
    );
    assert_eq!(
        unversioned,
        vec![
            "cache-list.schema.json",
            "spec-config.schema.json",
            "spec-inspect.schema.json",
        ],
        "unexpected unversioned output schema set"
    );
}

/// Validates `schema/bar-prompt.schema.json` exhaustively against the
/// `hpc-compose-bar` writer structs/enums (`BarPromptDigest`,
/// `PromptJobDigest`, `PromptSessionDigest`, `FleetCounts`,
/// `VisualAttention`, `Freshness`, constants) and core `hpc-compose prompt
/// --source bar` reader structs (`CachedBarSnapshot`, `CachedBarJob`,
/// `CachedBarSession`).
#[test]
fn bar_prompt_schema_matches_bar_writer_and_core_prompt_reader() {
    fn camel_to_snake(name: &str) -> String {
        let mut out = String::with_capacity(name.len() + 4);
        for (idx, ch) in name.chars().enumerate() {
            if ch.is_ascii_uppercase() {
                if idx > 0 {
                    out.push('_');
                }
                out.push(ch.to_ascii_lowercase());
            } else {
                out.push(ch);
            }
        }
        out
    }

    fn extract_brace_body<'a>(source: &'a str, marker: &str) -> &'a str {
        let start = source
            .find(marker)
            .unwrap_or_else(|| panic!("missing `{marker}` in source"));
        let rest = &source[start..];
        let open = rest
            .find('{')
            .unwrap_or_else(|| panic!("missing opening brace for `{marker}`"));
        let bytes = rest.as_bytes();
        let mut depth = 0usize;
        for (idx, &b) in bytes[open..].iter().enumerate() {
            match b {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &rest[open + 1..open + idx];
                    }
                }
                _ => {}
            }
        }
        panic!("unclosed brace for `{marker}`");
    }

    fn parse_struct_fields(source: &str, marker: &str) -> (BTreeSet<String>, BTreeSet<String>) {
        let body = extract_brace_body(source, marker);
        let mut all_fields = BTreeSet::new();
        let mut required_fields = BTreeSet::new();
        let mut skip_serializing_if = false;

        for raw_line in body.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with("//") {
                continue;
            }
            if line.starts_with("#[") {
                if line.contains("skip_serializing_if") {
                    skip_serializing_if = true;
                }
                continue;
            }
            let without_vis = line
                .strip_prefix("pub(crate) ")
                .or_else(|| line.strip_prefix("pub "))
                .unwrap_or(line);
            if let Some((field_name, _ty)) = without_vis.split_once(':') {
                let name = field_name.trim();
                if !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    all_fields.insert(name.to_string());
                    if !skip_serializing_if {
                        required_fields.insert(name.to_string());
                    }
                    skip_serializing_if = false;
                }
            }
        }
        (all_fields, required_fields)
    }

    fn parse_enum_variants_snake(source: &str, marker: &str) -> BTreeSet<String> {
        let body = extract_brace_body(source, marker);
        let mut variants = BTreeSet::new();
        for raw_line in body.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with("//") || line.starts_with("#[") {
                continue;
            }
            let ident = line.trim_end_matches(',').trim();
            if !ident.is_empty() && ident.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                variants.insert(camel_to_snake(ident));
            }
        }
        variants
    }

    fn parse_usize_const(source: &str, const_name: &str) -> u64 {
        let needle = format!("pub const {const_name}:");
        let line = source
            .lines()
            .find(|l| l.trim_start().starts_with(&needle))
            .unwrap_or_else(|| panic!("missing `{needle}`"));
        let rhs = line
            .split_once('=')
            .expect("const assignment")
            .1
            .trim()
            .trim_end_matches(';')
            .replace('_', "");
        rhs.parse::<u64>()
            .unwrap_or_else(|e| panic!("invalid integer for {const_name} ({rhs}): {e}"))
    }

    fn json_required_set(schema: &JsonValue, pointer: &str) -> BTreeSet<String> {
        schema
            .pointer(pointer)
            .and_then(JsonValue::as_array)
            .unwrap_or_else(|| panic!("missing array at {pointer}"))
            .iter()
            .map(|v| v.as_str().expect("required field name").to_string())
            .collect()
    }

    fn json_enum_set(schema: &JsonValue, pointer: &str) -> BTreeSet<String> {
        schema
            .pointer(pointer)
            .and_then(JsonValue::as_array)
            .unwrap_or_else(|| panic!("missing enum array at {pointer}"))
            .iter()
            .map(|v| v.as_str().expect("enum string").to_string())
            .collect()
    }

    fn collect_refs(node: &JsonValue, out: &mut BTreeSet<String>) {
        match node {
            JsonValue::Object(map) => {
                if let Some(r) = map.get("$ref").and_then(JsonValue::as_str) {
                    out.insert(r.to_string());
                }
                for v in map.values() {
                    collect_refs(v, out);
                }
            }
            JsonValue::Array(items) => {
                for item in items {
                    collect_refs(item, out);
                }
            }
            _ => {}
        }
    }

    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/bar-prompt.schema.json"))
            .expect("read schema/bar-prompt.schema.json"),
    )
    .expect("parse schema/bar-prompt.schema.json");
    let bar_snapshot_src =
        fs::read_to_string(repo_root().join("companions/hpc-compose-bar/src/snapshot.rs"))
            .expect("read companions/hpc-compose-bar/src/snapshot.rs");
    let core_prompt_src = fs::read_to_string(repo_root().join("src/commands/runtime/prompt.rs"))
        .expect("read src/commands/runtime/prompt.rs");

    assert_eq!(
        schema["$id"],
        "https://nicolasschuler.github.io/hpc-compose/schema/bar-prompt.schema.json"
    );
    assert_eq!(
        schema["$schema"],
        "https://json-schema.org/draft/2020-12/schema"
    );
    assert_eq!(schema["title"], "BarPromptDigest");
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], true);

    let rust_schema_ver = parse_usize_const(&bar_snapshot_src, "PROMPT_DIGEST_SCHEMA_VERSION");
    assert_eq!(
        declared_output_schema_version(&schema),
        Some(rust_schema_ver),
        "bar-prompt.schema.json schema_version.const must match PROMPT_DIGEST_SCHEMA_VERSION"
    );
    let rust_max_jobs = parse_usize_const(&bar_snapshot_src, "MAX_PROMPT_DIGEST_JOBS");
    assert_eq!(
        schema.pointer("/properties/jobs/maxItems"),
        Some(&JsonValue::from(rust_max_jobs)),
        "bar-prompt.schema.json jobs.maxItems must match MAX_PROMPT_DIGEST_JOBS"
    );

    // Every $ref resolves into $defs and every $defs entry is used.
    let defs: BTreeSet<String> = json_object_keys(&schema, "/$defs");
    let mut refs = BTreeSet::new();
    collect_refs(&schema, &mut refs);
    let mut referenced_defs = BTreeSet::new();
    for r in &refs {
        let target = r
            .strip_prefix("#/$defs/")
            .unwrap_or_else(|| panic!("unexpected $ref '{r}' in bar-prompt.schema.json"));
        assert!(
            defs.contains(target),
            "dangling $ref '{r}' in bar-prompt.schema.json"
        );
        referenced_defs.insert(target.to_string());
    }
    assert_eq!(
        referenced_defs, defs,
        "unused $defs entry in bar-prompt.schema.json"
    );

    // Writer struct property and required-key parity against hpc-compose-bar.
    for (marker, props_ptr, req_ptr) in [
        ("pub struct BarPromptDigest", "/properties", "/required"),
        (
            "pub struct PromptJobDigest",
            "/$defs/PromptJobDigest/properties",
            "/$defs/PromptJobDigest/required",
        ),
        (
            "pub struct PromptSessionDigest",
            "/$defs/PromptSessionDigest/properties",
            "/$defs/PromptSessionDigest/required",
        ),
        (
            "pub struct FleetCounts",
            "/$defs/FleetCounts/properties",
            "/$defs/FleetCounts/required",
        ),
    ] {
        let (rust_fields, rust_required) = parse_struct_fields(&bar_snapshot_src, marker);
        assert_eq!(
            json_object_keys(&schema, props_ptr),
            rust_fields,
            "bar-prompt.schema.json {props_ptr} drifted from `{marker}`"
        );
        assert_eq!(
            json_required_set(&schema, req_ptr),
            rust_required,
            "bar-prompt.schema.json {req_ptr} drifted from always-serialized fields of `{marker}`"
        );
    }

    // Writer enum parity against hpc-compose-bar.
    assert_eq!(
        json_enum_set(&schema, "/$defs/VisualAttention/enum"),
        parse_enum_variants_snake(&bar_snapshot_src, "pub enum VisualAttention"),
        "bar-prompt.schema.json VisualAttention enum drifted"
    );
    assert_eq!(
        json_enum_set(&schema, "/$defs/Freshness/enum"),
        parse_enum_variants_snake(&bar_snapshot_src, "pub enum Freshness"),
        "bar-prompt.schema.json Freshness enum drifted"
    );

    // Core `hpc-compose prompt --source bar` reader field subset parity.
    let (reader_root_fields, _) = parse_struct_fields(&core_prompt_src, "struct CachedBarSnapshot");
    let schema_root_props = json_object_keys(&schema, "/properties");
    for field in &reader_root_fields {
        assert!(
            schema_root_props.contains(field),
            "CachedBarSnapshot reads `{field}` which is absent from bar-prompt.schema.json /properties"
        );
    }
    let (mut reader_job_fields, _) = parse_struct_fields(&core_prompt_src, "struct CachedBarJob");
    // `telemetry` is only populated by the legacy full `snapshot.json` fallback.
    reader_job_fields.remove("telemetry");
    let schema_job_props = json_object_keys(&schema, "/$defs/PromptJobDigest/properties");
    for field in &reader_job_fields {
        assert!(
            schema_job_props.contains(field),
            "CachedBarJob reads `{field}` which is absent from bar-prompt.schema.json PromptJobDigest"
        );
    }
    let (reader_session_fields, _) =
        parse_struct_fields(&core_prompt_src, "struct CachedBarSession");
    let schema_session_props = json_object_keys(&schema, "/$defs/PromptSessionDigest/properties");
    for field in &reader_session_fields {
        assert!(
            schema_session_props.contains(field),
            "CachedBarSession reads `{field}` which is absent from bar-prompt.schema.json PromptSessionDigest"
        );
    }
}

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
fn release_metadata_matches_cargo_package_version() {
    let version = cargo_package_string("version");

    let citation = fs::read_to_string(repo_root().join("CITATION.cff")).expect("read CITATION.cff");
    assert!(
        citation.contains(&format!("version: \"{version}\"")),
        "CITATION.cff version should match Cargo.toml version {version}"
    );

    let readme = fs::read_to_string(repo_root().join("README.md")).expect("read README.md");
    assert!(
        readme.contains(&format!("version = {{{version}}}")),
        "README citation snippet should match Cargo.toml version {version}"
    );

    let manual =
        fs::read_to_string(repo_root().join("docs/theme/index.hbs")).expect("read manual template");
    assert!(
        manual.contains(&format!("{version} dev")),
        "the development manual should identify the source version {version}"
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

#[test]
fn coverage_gate_strict_and_broad_run_in_both_justfile_and_ci() {
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let ci_workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml");

    let strict_floor = "--ignore-filename-regex '(^|/)cli/commands\\.rs$|(^|/)main\\.rs$'";
    let broad_core_gate = "--ignore-filename-regex 'commands/runtime/|output/mod\\.rs|term\\.rs|progress\\.rs|manpages\\.rs|main\\.rs|cli/'";

    // Both gates must run in CI AND be mirrored by `just release-check`, so a green
    // `just ci` cannot hide a core-logic coverage regression that only the broad
    // 92/91/88 gate (CI Coverage job) would catch. CONTRIBUTING promises "the just
    // recipes mirror the main CI gates"; this keeps that promise honest.
    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(strict_floor),
            "{label} should enforce the strict whole-crate coverage floor (87/87/85)"
        );
        assert!(
            content.contains(broad_core_gate),
            "{label} should enforce the broad core-logic coverage gate (92/91/88)"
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
    let broad_exclusion = "--ignore-filename-regex 'commands/runtime/|output/mod\\.rs|term\\.rs|progress\\.rs|manpages\\.rs|main\\.rs|cli/'";
    let strict_exclusion = "--ignore-filename-regex '(^|/)cli/commands\\.rs$|(^|/)main\\.rs$'";

    let justfile = normalize_shell_command(
        &fs::read_to_string(repo_root().join("justfile")).expect("read justfile"),
    );
    let ci_workflow = normalize_shell_command(
        &fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml"),
    );

    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(broad_exclusion),
            "{label} broad-gate exclusion list drifted from the pinned value. If this \
             was intentional, update coverage_gate_exclusion_lists_are_pinned_verbatim \
             in this PR and justify the exclusion change in the commit message."
        );
        assert!(
            content.contains(strict_exclusion),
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
    let broad_gate = "--ignore-filename-regex 'commands/runtime/|output/mod\\.rs|term\\.rs|progress\\.rs|manpages\\.rs|main\\.rs|cli/' --fail-under-lines 92 --fail-under-regions 91 --fail-under-functions 88";
    let strict_gate = "--ignore-filename-regex '(^|/)cli/commands\\.rs$|(^|/)main\\.rs$' --fail-under-lines 87 --fail-under-regions 87 --fail-under-functions 85";

    let justfile = normalize_shell_command(
        &fs::read_to_string(repo_root().join("justfile")).expect("read justfile"),
    );
    let ci_workflow = normalize_shell_command(
        &fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml"),
    );

    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(broad_gate),
            "{label} broad gate must keep floors lines>=92/regions>=91/functions>=88 on \
             its pinned exclusion regex; a threshold was lowered or the regex changed. \
             Raising a floor is fine -- update the pinned numbers here in the same PR."
        );
        assert!(
            content.contains(strict_gate),
            "{label} strict gate must keep floors lines>=87/regions>=87/functions>=85 on \
             its pinned exclusion regex; a threshold was lowered or the regex changed. \
             Raising a floor is fine -- update the pinned numbers here in the same PR."
        );
    }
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
    assert!(
        workflow.contains("dist/SHA256SUMS"),
        "release workflow should publish an aggregate checksum manifest"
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
        workflow.contains(".github/latest-published-release")
            && workflow.contains("printf '%s\\n' \"${RELEASE_TAG}\""),
        "formula refresh should advance the canonical published-release marker only after assets exist"
    );
    assert!(
        !workflow.contains("::warning::Unable to") && !workflow.contains("/pull/new/${branch}"),
        "Homebrew formula refresh must fail visibly when it cannot establish or update its PR"
    );
    assert!(
        workflow.contains("hpc-compose-up.1"),
        "release workflow should smoke-test a current subcommand manpage"
    );
    assert!(
        workflow.contains("require_manpage"),
        "release workflow should validate native package manpages through the helper"
    );
    assert!(
        workflow.contains("\".gz\"") && workflow.contains("\".zst\""),
        "native package manpage checks should allow common package-manager compression"
    );
    assert!(
        workflow.contains("cargo generate-rpm --target"),
        "release workflow should pass the matrix target to cargo-generate-rpm"
    );
    assert!(
        workflow.contains("--payload-compress gzip"),
        "release workflow should build rpm payloads readable by the smoke-test tooling"
    );
    assert!(
        workflow.contains("require_rpm_entry"),
        "release workflow should validate rpm contents through rpm query output"
    );
    assert!(
        !workflow.contains("rpm2cpio"),
        "release workflow should not depend on rpm2cpio extraction for rpm smoke checks"
    );
    assert!(
        !workflow.contains("hpc-compose-submit.1"),
        "release workflow should not reference removed submit manpages"
    );
}

#[test]
fn release_formula_refresh_rejects_stale_or_rollback_tags() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");

    for expected in [
        "repos/${GITHUB_REPOSITORY}/releases/latest",
        ".github/latest-published-release",
        "sort -V",
        "refusing to roll back published release metadata",
        "headRefName",
        "gh pr close",
    ] {
        assert!(
            workflow.contains(expected),
            "formula refresh must guard its canonical latest-release state with {expected:?}"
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

    let open_step = workflow
        .split("- name: Open formula refresh pull request")
        .nth(1)
        .expect("formula PR step");
    let latest_recheck = open_step
        .find("repos/${GITHUB_REPOSITORY}/releases/latest")
        .expect("formula PR step must recheck GitHub latest immediately before mutation");
    let stale_pr_close = open_step
        .find("stale_pr_numbers=")
        .expect("stale PR closure seam");
    let push = open_step.find("git push").expect("formula branch push");
    assert!(
        latest_recheck < stale_pr_close && latest_recheck < push,
        "latest-release recheck must precede stale-PR closure and branch push"
    );
}

#[test]
fn release_formula_refresh_uses_an_explicit_remote_branch_lease() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");

    assert!(
        workflow.contains("git ls-remote --heads origin")
            && workflow.contains("refs/remotes/origin/${branch}")
            && workflow.contains("--force-with-lease=refs/heads/${branch}:${remote_branch_oid}")
            && workflow.contains("HEAD:refs/heads/${branch}"),
        "formula refresh reruns must fetch the existing PR branch and push with an explicit lease"
    );
}

#[test]
fn release_workflow_packages_a_version_matched_skill_and_checksum() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    for expected in [
        "scripts/generate_agent_assets.py --check",
        "scripts/package_skill.py --version \"${RELEASE_TAG}\"",
        "hpc-compose-skill-${RELEASE_TAG}.tar.gz",
        "hpc-compose/SKILL.md",
        "hpc-compose/VERSION",
        "name: release-skill",
        "needs: [build, skill]",
    ] {
        assert!(
            workflow.contains(expected),
            "release workflow should package version-matched skill evidence `{expected}`"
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

#[test]
fn ci_docs_qa_tools_are_version_pinned() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    assert!(
        workflow.contains("LYCHEE_VERSION: \"0.23.0\"")
            && workflow.contains("lychee@${{ env.LYCHEE_VERSION }}"),
        "CI should pin lychee so docs link checks remain reproducible"
    );
    assert!(
        workflow.contains("PA11Y_CI_VERSION: \"4.0.1\"")
            && workflow.contains("pa11y-ci@${PA11Y_CI_VERSION}"),
        "CI should pin pa11y-ci so accessibility checks remain reproducible"
    );
    assert!(
        workflow.contains("TYPOS_VERSION: \"1.28.4\"")
            && workflow.contains("typos-cli@${{ env.TYPOS_VERSION }}"),
        "CI should pin typos so spell checks remain reproducible"
    );
    assert!(
        workflow.contains("MARKDOWNLINT_CLI2_VERSION: \"0.14.0\"")
            && workflow.contains("markdownlint-cli2@${MARKDOWNLINT_CLI2_VERSION}"),
        "CI should pin markdownlint-cli2 so markdown lint remains reproducible"
    );
}

#[test]
fn ci_docs_qa_covers_agent_guidance() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    for (step, next_step) in [
        ("Spell check docs", "Lint markdown"),
        ("Check docs links", "Check docs accessibility"),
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
            block.contains("AGENTS.md"),
            "CI {step} must include AGENTS.md so PR checks match the local docs gate"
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
    assert!(
        workflow.contains("ACTIONLINT_VERSION: \"1.7.12\"")
            && workflow.contains("workflow-lint:")
            && workflow.contains("sha256sum -c -")
            && workflow.contains("actionlint -color"),
        "CI should install verified actionlint and lint GitHub workflows"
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
    let ci =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let release = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    assert!(
        ci.contains("MDBOOK_VERSION: \"0.5.4\""),
        "CI and justfile should stay aligned on MDBOOK_VERSION"
    );
    assert!(
        !release.contains("lookup-only: true"),
        "release.yml must not keep no-op lookup-only rust-cache steps"
    );
    for expected in [
        "MDBOOK_VERSION := \"0.5.4\"",
        "LYCHEE_VERSION := \"0.23.0\"",
        "PA11Y_CI_VERSION := \"4.0.1\"",
        "ACTIONLINT_VERSION := \"1.7.12\"",
        "bootstrap-docs-tools:",
        "cargo install mdbook --locked --version",
        "cargo install lychee --locked --version",
        "pa11y-ci@{{PA11Y_CI_VERSION}}",
        "workflow-check:",
        "actionlint -color",
        "check: workflow-check",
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

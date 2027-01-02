use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde_json::Value as JsonValue;
use toml::{Table, Value};

use super::{cargo_manifest, cargo_package_string, git_tracks_path};
use crate::support::repo_root;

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

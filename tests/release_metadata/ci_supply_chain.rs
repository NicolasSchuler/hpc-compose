use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use serde_json::Value as JsonValue;
use toml::{Table, Value};

use super::{cargo_manifest, cargo_package_string, is_sha_pinned_action_reference, workflow_files};
use crate::support::{repo_root, write_script};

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

    let js_loop = "for js in src/report/assets/ports/*.js src/report/assets/app/*.js docs/theme/custom.js; do";
    let js_check = r#"node --check "$js""#;
    assert!(
        workflow.contains(js_loop) && workflow.contains(js_check),
        "ci.yml should run `node --check` over split report JS assets and docs/theme/custom.js in fast lint"
    );
    assert!(
        justfile.matches(js_loop).count() >= 2 && justfile.matches(js_check).count() >= 2,
        "justfile should run `node --check` over split report JS assets and docs/theme/custom.js in both pre-commit and lint recipes"
    );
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
        write_script(
            &fake_bin,
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" >> \"$FAKE_LOG\"\n",
        );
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

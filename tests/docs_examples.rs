use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use hpc_compose::cli::build_cli_command;
use regex::Regex;
use serde_json::Value;

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn build_cli_command_for_test() -> clap::Command {
    build_cli_command()
}

fn example_yaml_files() -> Vec<String> {
    let mut files = fs::read_dir(repo_root().join("examples"))
        .expect("read examples directory")
        .filter_map(|entry| {
            let path: PathBuf = entry.expect("read examples entry").path();
            let is_yaml = path.extension().and_then(|ext| ext.to_str()) == Some("yaml");
            is_yaml.then(|| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .expect("example filename should be UTF-8")
                    .to_string()
            })
        })
        .collect::<Vec<_>>();
    files.sort();
    files
}

#[test]
fn examples_guide_mentions_every_repository_yaml_example() {
    let examples_guide =
        fs::read_to_string(repo_root().join("docs/src/examples.md")).expect("read examples guide");
    let example_source = fs::read_to_string(repo_root().join("docs/src/example-source.md"))
        .expect("read example source appendix");

    for file in example_yaml_files() {
        assert!(
            examples_guide.contains(&file),
            "docs/src/examples.md should mention examples/{file}"
        );
        assert!(
            example_source.contains(&format!("../../examples/{file}")),
            "docs/src/example-source.md should include examples/{file}"
        );
    }
}

#[test]
fn examples_readme_links_every_repository_yaml_example() {
    let readme = fs::read_to_string(repo_root().join("examples/README.md"))
        .expect("read examples/README.md");
    for file in example_yaml_files() {
        assert!(
            readme.contains(&format!("({file})")),
            "examples/README.md should link examples/{file} (the hand-maintained list drifted from the on-disk specs)"
        );
    }
}

fn collect_public_command_paths(
    command: &clap::Command,
    prefix: Vec<String>,
    paths: &mut Vec<String>,
) {
    for subcommand in command.get_subcommands() {
        if subcommand.is_hide_set() {
            continue;
        }
        let mut path = prefix.clone();
        path.push(subcommand.get_name().to_string());
        paths.push(path.join(" "));
        collect_public_command_paths(subcommand, path, paths);
    }
}

fn collect_rendered_help(
    command: &mut clap::Command,
    path: String,
    out: &mut Vec<(String, String)>,
) {
    out.push((path.clone(), command.render_help().to_string()));
    out.push((path.clone(), command.render_long_help().to_string()));
    for subcommand in command.get_subcommands_mut() {
        let child = format!("{path} {}", subcommand.get_name());
        collect_rendered_help(subcommand, child, out);
    }
}

#[test]
fn cli_help_uses_only_current_spec_key_names() {
    let mut command = build_cli_command_for_test();
    command.build();
    let mut rendered = Vec::new();
    collect_rendered_help(&mut command, "hpc-compose".to_string(), &mut rendered);
    assert!(rendered.len() > 40, "expected help for every command");
    let legacy_keys = [
        "x-slurm",
        "x-env",
        "x-runtime",
        "x-enroot",
        "after_job",
        "notify.email",
        "metrics.interval_seconds",
    ];
    let offenders = rendered
        .iter()
        .flat_map(|(path, help)| {
            legacy_keys
                .iter()
                .filter(|key| help.contains(*key))
                .map(move |key| format!("`{path} --help` mentions legacy spec key `{key}`"))
        })
        .collect::<BTreeSet<_>>();
    assert!(
        offenders.is_empty(),
        "CLI help must use spec v2 key names (slurm, modules/spack, prepare):\n{}",
        offenders.into_iter().collect::<Vec<_>>().join("\n")
    );
}

fn collect_global_long_flags(command: &clap::Command) -> Vec<String> {
    let mut flags = command
        .get_arguments()
        .filter(|arg| arg.is_global_set() && !arg.is_hide_set())
        .filter_map(|arg| arg.get_long().map(|long| format!("--{long}")))
        .collect::<Vec<_>>();
    flags.sort();
    flags.dedup();
    flags
}

#[test]
fn cli_reference_mentions_every_public_command_path() {
    let cli_reference =
        fs::read_to_string(repo_root().join("docs/src/cli-reference.md")).expect("cli reference");
    let mut command_paths = Vec::new();
    collect_public_command_paths(
        &build_cli_command_for_test(),
        Vec::new(),
        &mut command_paths,
    );
    command_paths.sort();
    command_paths.dedup();

    for path in command_paths {
        let command_name = path.split_whitespace().next().expect("command name");
        let exact = cli_reference.contains(&format!("`{path}`"))
            || cli_reference.contains(&format!("hpc-compose {path}"));
        let top_level_fallback = !path.contains(' ')
            && (cli_reference.contains(&format!("`{command_name} "))
                || cli_reference.contains(&format!("hpc-compose {command_name} ")));
        assert!(
            exact || top_level_fallback,
            "docs/src/cli-reference.md should mention public command path '{path}'"
        );
    }
}

#[test]
fn cli_reference_mentions_every_public_global_flag() {
    let cli_reference =
        fs::read_to_string(repo_root().join("docs/src/cli-reference.md")).expect("cli reference");
    for flag in collect_global_long_flags(&build_cli_command_for_test()) {
        assert!(
            cli_reference.contains(&format!("`{flag}"))
                || cli_reference.contains(&format!("`{flag} ")),
            "docs/src/cli-reference.md should mention public global flag '{flag}'"
        );
    }
}

#[test]
fn cli_reference_documents_accessibility_and_automation_flags() {
    let cli_reference =
        fs::read_to_string(repo_root().join("docs/src/cli-reference.md")).expect("cli reference");
    for expected in [
        "`--color auto|always|never`",
        "`--color never`",
        "`--quiet`",
        "`--watch-mode auto|tui|line`",
        "Accessible and Automation-Friendly Output",
        "hpc-compose logs -f compose.yaml --service app --follow",
        "hpc-compose status -f compose.yaml --format json",
        "hpc-compose doctor readiness -f compose.yaml --service api",
    ] {
        assert!(
            cli_reference.contains(expected),
            "docs/src/cli-reference.md should mention CLI accessibility/automation detail '{expected}'"
        );
    }
}

#[test]
fn contributing_documents_local_quality_gates_and_bootstrap() {
    let contributing =
        fs::read_to_string(repo_root().join("CONTRIBUTING.md")).expect("contributing docs");
    for expected in [
        "just bootstrap-docs-tools",
        "`actionlint`",
        "| Fast Rust and workflow check | `just check` |",
        "| Documentation | `just docs-check` |",
        "| Examples and shell output | `just examples-check` |",
        "| Release metadata and coverage | `just release-check` |",
        "| Full local CI mirror | `just ci` |",
    ] {
        assert!(
            contributing.contains(expected),
            "CONTRIBUTING.md should mention local quality gate detail '{expected}'"
        );
    }
}

#[test]
fn spec_reference_mentions_top_level_schema_properties() {
    let spec_reference =
        fs::read_to_string(repo_root().join("docs/src/spec-reference.md")).expect("spec reference");
    let schema: Value = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("schema json"),
    )
    .expect("parse schema");
    let properties = schema["properties"]
        .as_object()
        .expect("top-level schema properties");

    for property in properties.keys() {
        assert!(
            spec_reference.contains(&format!("`{property}`")),
            "docs/src/spec-reference.md should mention top-level schema property '{property}'"
        );
    }
}

#[test]
fn support_matrix_reflects_ci_tested_platforms() {
    let support_matrix =
        fs::read_to_string(repo_root().join("docs/src/support-matrix.md")).expect("support matrix");
    for expected in [
        "Ubuntu 24.04 `x86_64`",
        "macOS `x86_64`",
        "macOS `arm64`",
        "authoring",
        "installer smoke",
        "Homebrew smoke",
    ] {
        assert!(
            support_matrix.contains(expected),
            "docs/src/support-matrix.md should mention CI-tested support detail '{expected}'"
        );
    }
}

#[test]
fn docs_link_checks_exclude_generated_edit_urls() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let link_script = fs::read_to_string(repo_root().join("scripts/ci/check_docs_links.sh"))
        .expect("read check_docs_links.sh");
    for (surface, content) in [
        ("CI", workflow.as_str()),
        ("local docs-check", justfile.as_str()),
    ] {
        assert!(
            content.contains("scripts/ci/check_docs_links.sh"),
            "{surface} must invoke scripts/ci/check_docs_links.sh for link checks"
        );
    }
    let exclude = "--exclude '^https://github\\.com/NicolasSchuler/hpc-compose/edit/main/'";
    assert!(
        link_script.contains(exclude),
        "scripts/ci/check_docs_links.sh should ignore mdBook edit links because GitHub can transiently reject them"
    );
    assert!(
        link_script.contains("--include-fragments"),
        "scripts/ci/check_docs_links.sh must validate local and published heading anchors"
    );
    // The pinned lychee 0.23.0 takes the flag without a value and exits
    // with a usage error on `--include-fragments=<mode>`.
    assert!(
        !link_script.contains("--include-fragments="),
        "scripts/ci/check_docs_links.sh must pass --include-fragments without a value"
    );
}

#[test]
fn onboarding_previews_services_offline_and_submits_only_the_minimal_job() {
    let landing =
        fs::read_to_string(repo_root().join("docs/src/README.md")).expect("read docs landing");
    let quickstart =
        fs::read_to_string(repo_root().join("docs/src/quickstart.md")).expect("read quickstart");
    let preview = fs::read_to_string(repo_root().join("docs/src/offline-preview.md"))
        .expect("read offline preview");
    let faq = fs::read_to_string(repo_root().join("docs/src/faq.md")).expect("read FAQ");
    let root_readme = fs::read_to_string(repo_root().join("README.md")).expect("read root README");
    let task_guide =
        fs::read_to_string(repo_root().join("docs/src/task-guide.md")).expect("read task guide");

    for (guide, file) in [
        (&quickstart, "minimal-batch.yaml"),
        (&preview, "app-redis-worker.yaml"),
    ] {
        let example =
            fs::read_to_string(repo_root().join("examples").join(file)).expect("read example");
        assert!(
            guide.contains(&format!("```yaml\n{example}```")),
            "readers on GitHub should be able to copy the complete {file}"
        );
    }
    // An inherited HPC_COMPOSE_FILE could otherwise submit a different job.
    let mut in_bash = false;
    let mut commands = Vec::new();
    for line in quickstart.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("```bash") {
            in_bash = true;
            continue;
        }
        if in_bash && trimmed.starts_with("```") {
            in_bash = false;
            continue;
        }
        if in_bash && line.starts_with("hpc-compose ") {
            commands.push(line);
        }
    }
    assert_eq!(
        commands,
        [
            "hpc-compose --version",
            "hpc-compose --offline validate -f compose.yaml --strict-env --quiet",
            "hpc-compose --offline lint -f compose.yaml --allow-warnings --quiet",
            "hpc-compose --offline plan -f compose.yaml --quiet",
            "hpc-compose preflight -f compose.yaml --strict",
            "hpc-compose up --dry-run -f compose.yaml",
            "hpc-compose up -f compose.yaml",
            "hpc-compose up --detach -f compose.yaml",
            "hpc-compose status -f compose.yaml",
            "hpc-compose ps -f compose.yaml",
            "hpc-compose logs -f compose.yaml --service app --lines 100",
            "hpc-compose cancel -f compose.yaml",
            "hpc-compose down -f compose.yaml",
        ],
        "first-job commands should select the saved file and submit explicitly"
    );
    for expected in [
        "`pyxis`",
        "compute quota",
        "COMPLETED",
        "[app] Hello from Slurm!",
        "(examples.md)",
    ] {
        assert!(
            quickstart.contains(expected),
            "missing first-job guidance: {expected}"
        );
    }
    check_offline_preview(&root_readme, &landing, &preview);
    assert!(
        landing.contains("examples.md#app-redis-workeryaml"),
        "the multi-service landing path should route through the annotated example guide"
    );
    assert!(
        !landing.contains("example-source.md#app-redis-worker"),
        "the landing page should not bypass example selection for the raw source appendix"
    );
    assert!(
        [&faq, &root_readme, &landing, &preview, &quickstart]
            .iter()
            .all(|page| !page.contains("plan --show-script")),
        "onboarding should route to the canonical redacted/offline authoring flow instead of a sensitive script preview"
    );
    assert!(
        task_guide.contains("runtime-backends.md#host-runtime-notes"),
        "host-backend selection should link a shipped guide instead of a phantom example"
    );
}

fn check_offline_preview(readme: &str, landing: &str, preview: &str) {
    // The UTF-8 locale selects the line drawing used in all three excerpts.
    let project = tempfile::tempdir().expect("create preview project");
    fs::copy(
        repo_root().join("examples/app-redis-worker.yaml"),
        project.path().join("compose.yaml"),
    )
    .expect("copy Redis example");
    let run_offline = |args: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_hpc-compose"))
            .current_dir(project.path())
            .env_clear()
            .env("HOME", project.path())
            .env("CACHE_DIR", project.path().join("cache"))
            .env("LANG", "en_US.UTF-8")
            .arg("--offline")
            .args(args.split_whitespace())
            .output()
            .expect("run offline walkthrough");
        assert!(
            output.status.success(),
            "{args}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).expect("UTF-8 preview")
    };
    let plan = "plan -f compose.yaml --tree --quiet";
    let tree = run_offline(plan);
    let normalize = |page: &str| page.replace("\n> ", "\n").replace("\\\n  ", "");
    for page in [readme, landing, preview] {
        let page = normalize(page);
        assert!(page.contains("app-redis-worker.yaml"));
        assert!(page.contains(&format!("```bash\nhpc-compose --offline {plan}\n```")));
        assert!(
            page.contains(&format!("```text\n{tree}```")),
            "expected {tree}"
        );
        assert!(!page.contains("hpc-compose up "));
    }
    let explain = "explain -f compose.yaml --field slurm.time";
    assert!(normalize(preview).contains(&format!("hpc-compose --offline {explain}")));
    let directive = "#SBATCH --time=00:15:00";
    assert!(run_offline(explain).contains(directive) && preview.contains(directive));
}

#[test]
fn copying_an_operational_example_does_not_run_another_cli_action() {
    // GitHub and mdBook copy the entire fence, including any alternatives.
    let fence = Regex::new(r"(?ms)^```(?:bash|sh|shell|zsh|console)\n(.*?)^```").unwrap();
    let action = Regex::new(
        r"(?x)\bhpc-compose\s+(?:
            (?:up|run|alloc|dev|notebook|shell|test|prepare|preflight|cancel|down|restart|clean)\b
            | (?:cache\s+prune|jobs\s+export|workspace\s+(?:allocate|extend|release))\b
            | .*?--(?:submit|run|fs-probes|preflight|preemption|remote|show-values|show-script)\b
        )",
    )
    .unwrap();
    for (name, content) in docs_src_markdown_files() {
        let content = content.replace("\n> ", "\n").replace("\\\n", " ");
        for block in fence.captures_iter(&content) {
            let commands = &block[1];
            // A single `alloc` command can run another CLI inside the allocation.
            let invocations = commands
                .lines()
                .filter(|line| !line.trim_start().starts_with('#'))
                .flat_map(|line| line.split([';', '&', '|']))
                .filter(|line| line.contains("hpc-compose "));
            if invocations.clone().count() < 2 {
                continue;
            }
            for line in invocations {
                assert!(
                    !action.is_match(line) || line.contains("--dry-run"),
                    "docs/src/{name}: give the action its own copy target\n{commands}"
                );
            }
        }
    }
}

#[test]
fn pages_publishes_only_the_checked_docs_artifact_from_main() {
    let read_workflow = |name: &str| {
        let source = fs::read_to_string(repo_root().join(".github/workflows").join(name))
            .expect("read workflow");
        serde_norway::from_str::<serde_norway::Value>(&source).expect("parse workflow")
    };
    let ci = read_workflow("ci.yml");
    let docs = &ci["jobs"]["docs"];
    let publish = &ci["jobs"]["publish-docs"];
    let main_push = "github.event_name == 'push' && github.ref == 'refs/heads/main'";
    assert_eq!(publish["needs"], "docs");
    assert_eq!(publish["if"], main_push);
    assert_eq!(publish["uses"], "./.github/workflows/docs-pages.yml");
    assert_eq!(
        publish["with"]["index_sha256"],
        "${{ needs.docs.outputs.index_sha256 }}"
    );

    let steps = docs["steps"].as_sequence().expect("Docs steps");
    let (upload, checks) = steps.split_last().expect("Docs has steps");
    assert!(
        upload["uses"]
            .as_str()
            .unwrap()
            .starts_with("actions/upload-pages-artifact@")
    );
    assert_eq!(upload["if"], main_push);
    assert_eq!(upload["with"]["path"], "target/mdbook");
    for command in [
        "scripts/ci/build_docs.sh",
        "docs_examples::",
        "scripts/ci/check_examples.sh",
        "scripts/ci/check_docs_links.sh",
        "scripts/ci/check_docs_a11y.sh",
    ] {
        assert!(
            checks.iter().any(|step| step["run"]
                .as_str()
                .is_some_and(|run| run.contains(command))
                && step["if"].is_null()
                && step["continue-on-error"].is_null()),
            "Docs must run {command} before uploading the manual"
        );
    }
    for (script_path, required_commands) in [
        (
            "scripts/ci/build_docs.sh",
            &["mdbook build docs", "sha256sum target/mdbook/index.html"][..],
        ),
        (
            "scripts/ci/check_examples.sh",
            &["validate -f", "render -f", "shellcheck -e SC2034"][..],
        ),
        (
            "scripts/ci/check_docs_links.sh",
            &["lychee", "--no-progress"][..],
        ),
        ("scripts/ci/check_docs_a11y.sh", &["pa11y-ci --config"][..]),
    ] {
        let content = fs::read_to_string(repo_root().join(script_path))
            .unwrap_or_else(|err| panic!("read {script_path}: {err}"));
        for required in required_commands {
            assert!(
                content.contains(required),
                "{script_path} must run {required} before uploading the manual"
            );
        }
    }

    let pages = read_workflow("docs-pages.yml");
    let triggers = pages["on"].as_mapping().expect("Pages triggers");
    assert_eq!(triggers.len(), 1);
    assert!(triggers.contains_key("workflow_call"));
    let deploy = &pages["jobs"]["deploy"];
    assert_eq!(deploy["environment"]["name"], "github-pages");
    assert_eq!(deploy["permissions"]["pages"], "write");
    let verify = &pages["jobs"]["verify"];
    assert_eq!(verify["needs"], "deploy");
    let steps = verify["steps"].as_sequence().expect("verification steps");
    assert_eq!(steps[0]["with"]["ref"], "${{ github.sha }}");
    let check = steps.last().expect("verify published site");
    assert_eq!(check["env"]["INDEX_SHA256"], "${{ inputs.index_sha256 }}");
    assert_eq!(
        check["env"]["PAGES_URL"],
        "${{ needs.deploy.outputs.page_url }}"
    );
    let step_run = check["run"].as_str().expect("verification script");
    assert!(
        step_run.contains("scripts/ci/verify_docs_pages.sh"),
        "docs-pages.yml must invoke scripts/ci/verify_docs_pages.sh"
    );
    let verify_script = fs::read_to_string(repo_root().join("scripts/ci/verify_docs_pages.sh"))
        .expect("read verify_docs_pages.sh");
    assert!(
        verify_script.contains("sha256sum --check") && verify_script.contains("brand/batch.svg")
    );
    assert!(verify_script.contains("--check --base-url \"${PAGES_URL}\""));
}

#[test]
fn agent_setup_explains_version_skew_and_matching_assets() {
    let ai_setup = fs::read_to_string(repo_root().join("docs/src/ai-agent-setup.md"))
        .expect("read AI setup docs");
    for expected in [
        "documentation checks on `main`",
        "newer than the latest GitHub release",
        "Older releases may",
        "VERSION=\"$(hpc-compose --version | awk",
    ] {
        assert!(
            ai_setup.contains(expected),
            "AI setup docs should explain version skew and matching assets: '{expected}'"
        );
    }
    assert!(
        !ai_setup.contains("VERSION=0.2.0"),
        "AI setup docs must not hard-code an unreleased or stale skill version"
    );
}

#[test]
fn rustdoc_gate_denies_documentation_warnings() {
    let workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");

    assert!(
        workflow.contains("RUSTDOCFLAGS: -D warnings"),
        "CI must deny rustdoc warnings with RUSTDOCFLAGS"
    );
    assert!(
        justfile.contains("RUSTDOCFLAGS=\"-D warnings\" cargo doc --workspace --locked --no-deps"),
        "local docs-check must deny rustdoc warnings with RUSTDOCFLAGS"
    );
}

#[test]
fn runtime_observability_documents_watch_ui_controls_and_line_mode() {
    let runtime_observability =
        fs::read_to_string(repo_root().join("docs/src/runtime-observability.md"))
            .expect("runtime observability docs");
    for expected in [
        "### Keyboard shortcuts",
        "`Tab`",
        "`j` / `Down`",
        "`n` / `N`",
        "`e` / `E`",
        "`Ctrl-L`",
        "`Home` / `End`",
        "`/`",
        "`Space`",
        "`PgUp` / `PgDn`",
        "`a`",
        "`q`",
        "--hold-on-exit never|failure|always",
        "--watch-mode line",
        "metrics",
        "screen reader",
    ] {
        assert!(
            runtime_observability.contains(expected),
            "runtime observability docs should mention watch UI detail '{expected}'"
        );
    }
}

fn docs_src_markdown_files() -> Vec<(String, String)> {
    let mut files = Vec::new();
    for entry in fs::read_dir(repo_root().join("docs/src")).expect("read docs/src") {
        let path = entry.expect("read docs/src entry").path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("md") {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("doc filename should be UTF-8")
            .to_string();
        let content = fs::read_to_string(&path).expect("read doc file");
        files.push((name, content));
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    files
}

fn markdown_heading_anchors(content: &str) -> BTreeSet<String> {
    content
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim_start();
            if let Some(anchor) = trimmed
                .strip_prefix(r#"<a name=""#)
                .and_then(|value| value.strip_suffix(r#""></a>"#))
            {
                return Some(anchor.to_string());
            }
            let level = trimmed.chars().take_while(|ch| *ch == '#').count();
            if level == 0
                || level > 6
                || !trimmed
                    .as_bytes()
                    .get(level)
                    .is_some_and(u8::is_ascii_whitespace)
            {
                return None;
            }
            let heading = trimmed[level..].trim().trim_end_matches('#').trim();

            let mut anchor = String::new();
            let mut previous_dash = false;
            for ch in heading.chars().flat_map(char::to_lowercase) {
                if ch.is_ascii_alphanumeric() {
                    anchor.push(ch);
                    previous_dash = false;
                } else if (ch.is_whitespace() || matches!(ch, '-' | '_' | '/' | ':'))
                    && !anchor.is_empty()
                    && !previous_dash
                {
                    anchor.push('-');
                    previous_dash = true;
                }
            }
            while anchor.ends_with('-') {
                anchor.pop();
            }
            (!anchor.is_empty()).then_some(anchor)
        })
        .collect()
}

#[test]
fn published_manual_fragment_links_match_local_headings() {
    let source = fs::read_to_string(repo_root().join("docs/plans/2026-07-feature-brainstorm.md"))
        .expect("read living backlog");
    let links = Regex::new(
        r"https://nicolasschuler\.github\.io/hpc-compose/([a-z0-9-]+)\.html#([a-z0-9_-]+)",
    )
    .expect("same-site docs link regex");
    let mut checked = 0;

    for captures in links.captures_iter(&source) {
        let page = captures.get(1).expect("page capture").as_str();
        let fragment = captures.get(2).expect("fragment capture").as_str();
        let content = fs::read_to_string(repo_root().join(format!("docs/src/{page}.md")))
            .unwrap_or_else(|error| panic!("read docs page {page}: {error}"));
        assert!(
            markdown_heading_anchors(&content).contains(fragment),
            "published link {page}.html#{fragment} does not match a local heading"
        );
        checked += 1;
    }
    assert!(
        checked >= 10,
        "expected to verify the backlog's evidence links"
    );
}

#[test]
fn docs_do_not_reference_removed_migration_v2_page() {
    for (name, content) in docs_src_markdown_files() {
        assert!(
            !content.contains("migration-v2"),
            "{name} references the removed spec-v2 placeholder page (migration-v2.md)"
        );
    }
}

#[test]
fn docs_avoid_phantom_spec_v2_phrasing() {
    // Design boundaries are intentional, not temporary "v1" limits awaiting a "v2".
    // Describe them in the present tense instead (see the CONTRIBUTING docs conventions).
    for (name, content) in docs_src_markdown_files() {
        for phrase in ["in v1", "rejected in v1", "V1 "] {
            assert!(
                !content.contains(phrase),
                "{name} uses version-coupled phrasing '{phrase}'; \
                 describe deliberate boundaries in the present tense"
            );
        }
    }
}

#[test]
fn content_pages_have_navigation_footer() {
    const SKIP: [&str; 4] = [
        "README.md",
        "SUMMARY.md",
        "brand-assets.md",
        "example-source.md",
    ];
    for (name, content) in docs_src_markdown_files() {
        if SKIP.contains(&name.as_str()) {
            continue;
        }
        assert!(
            content.contains("## Related Docs") || content.contains("## Read Next"),
            "{name} should end with a '## Related Docs' (or '## Read Next') navigation footer"
        );
    }
}

#[test]
fn generated_site_guides_are_current() {
    let status = Command::new("python3")
        .arg(repo_root().join("scripts/generate_site_guides.py"))
        .arg("--check")
        .current_dir(repo_root())
        .status()
        .expect("run site-guide generator check");
    assert!(
        status.success(),
        "generated site guides should match their validated JSON facts and template"
    );
}

#[test]
fn generated_site_guide_facts_keep_verification_and_primary_sources() {
    let facts_path = repo_root().join("docs/site-guides/sites/haicore.json");
    let facts: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&facts_path).expect("read HAICORE site facts"))
            .expect("parse HAICORE site facts");

    let verified_on = facts["verification"]["verified_on"]
        .as_str()
        .expect("verification date");
    assert_eq!(
        verified_on.split('-').map(str::len).collect::<Vec<_>>(),
        vec![4, 2, 2],
        "site verification date should use ISO YYYY-MM-DD"
    );

    let sources = facts["sources"].as_array().expect("primary sources");
    assert!(
        !sources.is_empty(),
        "site facts should cite primary sources"
    );
    assert!(
        sources
            .iter()
            .all(|source| source["url"].as_str().is_some_and(|url| {
                url.starts_with("https://www.nhr.kit.edu/")
                    || url.starts_with("https://docs.nhr.kit.edu/")
            })),
        "HAICORE facts should cite the official NHR@KIT documentation"
    );
}

#[test]
fn living_backlog_has_one_source_and_auditable_rows() {
    let source = fs::read_to_string(repo_root().join("docs/plans/2026-07-feature-brainstorm.md"))
        .expect("read living backlog");
    let published =
        fs::read_to_string(repo_root().join("docs/src/backlog.md")).expect("read backlog summary");

    assert!(
        published.contains("docs/plans/2026-07-feature-brainstorm.md"),
        "public backlog summary should point maintainers to the internal living planning log"
    );
    for opaque_id in ["RW-01", "DX-08", "MOON-01", "post-ICPE"] {
        assert!(
            !published.contains(opaque_id),
            "public backlog summary should not expose internal planning ID '{opaque_id}'"
        );
    }
    for required in ["**Last reviewed:**", "**Current release baseline:**"] {
        assert!(
            source.contains(required),
            "backlog should declare {required}"
        );
    }
    for removed in ["Top Five", "Runners-up", "Agreed roadmap"] {
        assert!(
            !source.contains(removed),
            "backlog should not retain duplicated section '{removed}'"
        );
    }

    let allowed = ["shipped", "candidate", "rejected", "superseded"];
    let mut ids = std::collections::BTreeSet::new();
    let mut rows = 0;
    for line in source.lines().filter(|line| line.starts_with("| ")) {
        let cells = line.split('|').map(str::trim).collect::<Vec<_>>();
        if cells.len() < 7 || !cells[1].contains('-') || !cells[3].starts_with('`') {
            continue;
        }
        let id = cells[1];
        let status = cells[3].trim_matches('`');
        assert!(
            allowed.contains(&status),
            "{id} has unsupported status {status}"
        );
        assert!(ids.insert(id), "backlog ID {id} appears more than once");
        assert!(
            !cells[4].is_empty(),
            "{id} should have evidence or a decision link"
        );
        assert!(!cells[5].is_empty(), "{id} should have a next condition");
        if status == "shipped" {
            assert!(
                cells[4].contains("nicolasschuler.github.io/hpc-compose")
                    || cells[4].contains("/docs/src/"),
                "shipped row {id} should link user docs"
            );
            assert!(
                cells[4].contains("test"),
                "shipped row {id} should link tests"
            );
            assert!(
                cells[4].contains("manpage"),
                "shipped row {id} should link a manpage"
            );
        }
        rows += 1;
    }
    assert!(
        rows >= 40,
        "expected the complete living backlog, found {rows} rows"
    );
}

#[test]
fn docs_use_canonical_job_id_placeholder() {
    for (name, content) in docs_src_markdown_files() {
        for placeholder in [".hpc-compose/12345/", "{job_id}", "{JOB_ID}", "<JOB_ID>"] {
            assert!(
                !content.contains(placeholder),
                "{name} uses a non-canonical job-id placeholder '{placeholder}'; use <job-id>"
            );
        }
    }
}

#[test]
fn ai_agent_setup_links_canonical_generated_contracts() {
    let ai_setup = fs::read_to_string(repo_root().join("docs/src/ai-agent-setup.md"))
        .expect("read AI agent setup docs");
    let llms = fs::read_to_string(repo_root().join("llms.txt")).expect("read root llms.txt");

    for expected in [
        "llms.txt",
        "agent-command-safety.md",
        "agent-command-policy.json",
        "hpc-compose-skill-v${VERSION}.tar.gz",
    ] {
        assert!(
            ai_setup.contains(expected),
            "docs/src/ai-agent-setup.md should reference canonical agent artifact {expected}"
        );
    }
    for expected in [
        "/raw/ai-agent-setup.md",
        "/raw/agent-command-safety.md",
        "/agent-command-policy.json",
    ] {
        assert!(
            llms.contains(expected),
            "root llms.txt should publish canonical agent artifact {expected}"
        );
    }
}

#[test]
fn openai_agent_manifest_has_required_interface_fields() {
    let manifest = repo_root().join("skills/hpc-compose/agents/openai.yaml");
    assert!(manifest.exists(), "OpenAI agent manifest should exist");
    let manifest = fs::read_to_string(manifest).expect("read OpenAI agent manifest");
    for expected in [
        "interface:",
        "display_name:",
        "short_description:",
        "default_prompt:",
        "$hpc-compose",
    ] {
        assert!(
            manifest.contains(expected),
            "OpenAI agent manifest should contain {expected}"
        );
    }
}

#[test]
fn vscode_yaml_schema_settings_match_schemastore_entry() {
    let settings: Value = serde_json::from_str(
        &fs::read_to_string(repo_root().join(".vscode/settings.json"))
            .expect("read VS Code settings"),
    )
    .expect("parse VS Code settings");
    let catalog: Value = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/schemastore-catalog-entry.json"))
            .expect("read SchemaStore catalog entry"),
    )
    .expect("parse SchemaStore catalog entry");

    let url = catalog["url"].as_str().expect("catalog url");
    let expected_matches = catalog["fileMatch"]
        .as_array()
        .expect("catalog fileMatch")
        .iter()
        .map(|value| value.as_str().expect("fileMatch string"))
        .collect::<BTreeSet<_>>();
    let configured_matches = settings["yaml.schemas"][url]
        .as_array()
        .expect("yaml.schemas entry for published schema")
        .iter()
        .map(|value| value.as_str().expect("yaml schema glob"))
        .collect::<BTreeSet<_>>();

    assert_eq!(
        configured_matches, expected_matches,
        ".vscode/settings.json should mirror the SchemaStore hpc-compose globs"
    );
    assert!(
        !configured_matches.contains("compose.yaml"),
        "generic compose.yaml should not be claimed by the hpc-compose schema"
    );
}

fn collect_bin_flag_commands(
    command: &clap::Command,
    prefix: Vec<String>,
    out: &mut BTreeMap<String, BTreeSet<String>>,
) {
    for subcommand in command.get_subcommands() {
        if subcommand.is_hide_set() {
            continue;
        }
        let mut path = prefix.clone();
        path.push(subcommand.get_name().to_string());
        let path_str = path.join(" ");
        for arg in subcommand.get_arguments() {
            if arg.is_hide_set() {
                continue;
            }
            if let Some(long) = arg.get_long().filter(|long| long.ends_with("-bin")) {
                out.entry(format!("--{long}"))
                    .or_default()
                    .insert(path_str.clone());
            }
        }
        collect_bin_flag_commands(subcommand, path, out);
    }
}

fn parse_tool_override_matrix(cli_reference: &str) -> BTreeMap<String, BTreeSet<String>> {
    let mut matrix = BTreeMap::new();
    for line in cli_reference.lines() {
        let line = line.trim();
        if !line.starts_with("| `--") || !line.contains("-bin` |") {
            continue;
        }
        let cols = line
            .trim_matches('|')
            .split('|')
            .map(|col| col.trim())
            .collect::<Vec<_>>();
        if cols.len() != 3 {
            continue;
        }
        let flag = cols[0].trim_matches('`').to_string();
        let commands = cols[2]
            .split(',')
            .map(|command| command.trim().trim_matches('`').to_string())
            .filter(|command| !command.is_empty())
            .collect::<BTreeSet<_>>();
        matrix.insert(flag, commands);
    }
    matrix
}

#[test]
fn tool_override_matrix_matches_cli_reference() {
    let cli_reference =
        fs::read_to_string(repo_root().join("docs/src/cli-reference.md")).expect("cli reference");
    let mut clap_matrix = BTreeMap::new();
    collect_bin_flag_commands(&build_cli_command_for_test(), Vec::new(), &mut clap_matrix);
    assert!(
        !clap_matrix.is_empty(),
        "expected at least one --*-bin tool override flag in the CLI"
    );
    let documented = parse_tool_override_matrix(&cli_reference);
    for (flag, commands) in &clap_matrix {
        let doc_commands = documented.get(flag).cloned().unwrap_or_default();
        for command in commands {
            assert!(
                doc_commands.contains(command),
                "docs/src/cli-reference.md tool-override matrix should list `{command}` under `{flag}`"
            );
        }
    }
}

#[test]
fn documented_cli_subcommands_exist_in_clap() {
    let cli = build_cli_command_for_test();
    let mut top_level_names = BTreeSet::new();
    let mut nested_by_parent: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut subcommand_required_parents = BTreeSet::new();

    for subcommand in cli.get_subcommands() {
        if subcommand.is_hide_set() {
            continue;
        }
        let name = subcommand.get_name().to_string();
        top_level_names.insert(name.clone());
        if subcommand.is_subcommand_required_set() {
            subcommand_required_parents.insert(name.clone());
        }
        let children = subcommand
            .get_subcommands()
            .filter(|child| !child.is_hide_set())
            .map(|child| child.get_name().to_string())
            .collect::<BTreeSet<_>>();
        if !children.is_empty() {
            nested_by_parent.insert(name, children);
        }
    }
    top_level_names.insert("help".to_string());

    let inline_code = Regex::new(
        r"`(?:\./target/(?:debug|release)/|\./)?hpc-compose\s+([a-z][a-z0-9_-]*)(?:\s+([a-z][a-z0-9_-]*))?[^`]*`",
    )
    .expect("inline code regex");
    let shell_invocation = Regex::new(
        r"(?:^|[\s;|&(])(?:\./target/(?:debug|release)/|\./)?hpc-compose\s+([a-z][a-z0-9_-]*)(?:\s+([a-z][a-z0-9_-]*))?",
    )
    .expect("shell invocation regex");

    let mut checked = 0usize;
    for (file_name, content) in docs_src_markdown_files() {
        let mut in_fence = false;
        let mut fence_is_shell = false;
        for (line_idx, line) in content.lines().enumerate() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("```") {
                if !in_fence {
                    in_fence = true;
                    let lang = rest
                        .split_whitespace()
                        .next()
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    fence_is_shell =
                        matches!(lang.as_str(), "bash" | "sh" | "shell" | "console" | "zsh");
                } else {
                    in_fence = false;
                    fence_is_shell = false;
                }
                continue;
            }

            let captures_iter: Vec<(String, Option<String>)> = if in_fence {
                if !fence_is_shell || trimmed.starts_with('#') {
                    continue;
                }
                shell_invocation
                    .captures_iter(line)
                    .map(|cap| {
                        (
                            cap[1].to_string(),
                            cap.get(2).map(|m| m.as_str().to_string()),
                        )
                    })
                    .collect()
            } else {
                inline_code
                    .captures_iter(line)
                    .map(|cap| {
                        (
                            cap[1].to_string(),
                            cap.get(2).map(|m| m.as_str().to_string()),
                        )
                    })
                    .collect()
            };

            for (cmd, maybe_sub) in captures_iter {
                checked += 1;
                assert!(
                    top_level_names.contains(&cmd),
                    "docs/src/{file_name}:{} references unknown top-level CLI subcommand `hpc-compose {cmd}`",
                    line_idx + 1
                );
                if subcommand_required_parents.contains(&cmd)
                    && let Some(sub) = maybe_sub
                    && let Some(children) = nested_by_parent.get(&cmd)
                {
                    assert!(
                        children.contains(&sub),
                        "docs/src/{file_name}:{} references unknown nested CLI subcommand `hpc-compose {cmd} {sub}` (valid: {children:?})",
                        line_idx + 1
                    );
                }
            }
        }
    }

    assert!(
        checked >= 50,
        "expected documented_cli_subcommands_exist_in_clap to verify at least 50 references, checked {checked}"
    );
}

#[test]
fn documented_toml_snippets_parse_against_settings_and_cluster_profile() {
    let mut settings_checked = 0usize;
    let mut profile_checked = 0usize;

    for (file_name, content) in docs_src_markdown_files() {
        let mut in_toml = false;
        let mut snippet = String::new();
        let mut start_line = 0usize;

        for (idx, line) in content.lines().enumerate() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("```") {
                if !in_toml {
                    let lang = rest
                        .split_whitespace()
                        .next()
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    if lang == "toml" {
                        in_toml = true;
                        snippet.clear();
                        start_line = idx + 1;
                    }
                } else {
                    in_toml = false;
                    // Skip placeholder-only ellipses blocks.
                    if snippet.contains("...") || snippet.contains('…') {
                        continue;
                    }
                    let is_cluster_profile = snippet.contains("[[filesystems]]")
                        || snippet.contains("[[software.modules]]")
                        || snippet.contains("[[mpi_installations]]")
                        || snippet.contains("[slurm.defaults]")
                        || snippet.contains("[slurm.required]")
                        || snippet.contains("[distributed]")
                        || snippet.contains("[containers]");
                    let is_workspace_state = snippet.contains("expiry_epoch")
                        || snippet.contains("extensions_remaining");
                    let is_settings = !is_cluster_profile
                        && !is_workspace_state
                        && (snippet.contains("default_profile")
                            || snippet.contains("[profiles.")
                            || snippet.contains("[defaults]")
                            || snippet.contains("[resource_profiles.")
                            || snippet.contains("[watch]"));

                    if is_settings {
                        settings_checked += 1;
                        let parsed: Result<hpc_compose::context::Settings, _> =
                            toml::from_str(&snippet);
                        assert!(
                            parsed.is_ok(),
                            "docs/src/{file_name}:{start_line} has invalid settings.toml snippet: {}\n---\n{snippet}",
                            parsed.unwrap_err()
                        );
                    } else if is_cluster_profile || is_workspace_state {
                        if is_cluster_profile {
                            profile_checked += 1;
                        }
                        let parsed: Result<toml::Table, _> = toml::from_str(&snippet);
                        assert!(
                            parsed.is_ok(),
                            "docs/src/{file_name}:{start_line} has invalid TOML snippet: {}\n---\n{snippet}",
                            parsed.unwrap_err()
                        );
                    }
                }
                continue;
            }
            if in_toml {
                snippet.push_str(line);
                snippet.push('\n');
            }
        }
    }

    assert!(
        settings_checked >= 5,
        "expected to validate at least 5 settings.toml snippets, checked {settings_checked}"
    );
    assert!(
        profile_checked >= 1,
        "expected to validate at least 1 cluster.toml snippet, checked {profile_checked}"
    );
}

#[test]
fn documented_shorthand_commands_do_not_reference_removed_commands_or_flags() {
    let cli = build_cli_command_for_test();
    let global_flags: BTreeSet<String> = collect_global_long_flags(&cli).into_iter().collect();

    let mut flags_by_cmd: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for sub in cli.get_subcommands() {
        if sub.is_hide_set() {
            continue;
        }
        let mut set = global_flags.clone();
        for arg in sub.get_arguments() {
            if !arg.is_hide_set()
                && let Some(long) = arg.get_long()
            {
                set.insert(format!("--{long}"));
            }
        }
        for child in sub.get_subcommands() {
            if child.is_hide_set() {
                continue;
            }
            for arg in child.get_arguments() {
                if !arg.is_hide_set()
                    && let Some(long) = arg.get_long()
                {
                    set.insert(format!("--{long}"));
                }
            }
        }
        flags_by_cmd.insert(sub.get_name().to_string(), set);
    }

    // Commands removed in v0.3.0 must not reappear as shorthand invocations
    // (`setup --cache-dir`, `new --template`, etc.).
    let removed_cmds = [
        "setup",
        "germinate",
        "sweep",
        "evolve",
        "rendezvous",
        "weather",
        "lsp",
    ];
    let backtick_cmd =
        Regex::new(r"`([a-z][a-z0-9_-]*)\s+(--[a-z][a-z0-9-]*)").expect("backtick cmd regex");

    let mut files = docs_src_markdown_files();
    for entry in fs::read_dir(repo_root().join("examples")).expect("read examples") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            let readme = path.join("README.md");
            if readme.is_file() {
                let rel = readme
                    .strip_prefix(repo_root())
                    .expect("rel")
                    .display()
                    .to_string();
                files.push((
                    rel,
                    fs::read_to_string(&readme).expect("read example readme"),
                ));
            }
        }
    }

    let mut checked = 0usize;
    for (file_name, content) in files {
        let mut in_fence = false;
        for (line_idx, line) in content.lines().enumerate() {
            if line.trim().starts_with("```") {
                in_fence = !in_fence;
                continue;
            }
            if in_fence {
                continue;
            }
            for cap in backtick_cmd.captures_iter(line) {
                let cmd = &cap[1];
                let flag = &cap[2];
                assert!(
                    !removed_cmds.contains(&cmd),
                    "{file_name}:{} references removed CLI command shorthand `{cmd} {flag}`",
                    line_idx + 1
                );
                if let Some(valid_flags) = flags_by_cmd.get(cmd) {
                    checked += 1;
                    assert!(
                        valid_flags.contains(flag),
                        "{file_name}:{} references unknown flag `{flag}` on shorthand command `{cmd}`",
                        line_idx + 1
                    );
                }
            }
        }
    }

    assert!(
        checked >= 30,
        "expected shorthand command check to verify at least 30 references, checked {checked}"
    );
}

#[test]
fn migration_alternatives_are_valid_service_fragments_when_copied_individually() {
    let migration = include_str!("../docs/src/docker-compose-migration.md");
    let mut readiness = 0;
    let mut preparation = 0;
    for block in migration.split("```yaml\n").skip(1) {
        let (fragment, _) = block.split_once("```").expect("end of YAML block");
        let mut yaml = String::from("services:\n  app:\n    command: echo ready\n");
        if fragment.starts_with("readiness:") {
            readiness += 1;
            yaml.push_str("    image: redis:7\n");
        } else if fragment.starts_with("image:") && fragment.contains("prepare:") {
            preparation += 1;
        } else {
            continue;
        }
        for line in fragment.lines() {
            yaml.push_str(&format!("    {line}\n"));
        }
        hpc_compose::spec::ComposeSpec::load_with_interpolation_vars_from_str(
            &repo_root().join("compose.yaml"),
            &yaml,
            &BTreeMap::new(),
        )
        .unwrap_or_else(|err| panic!("unusable migration fragment: {err:#}\n{yaml}"));
    }
    assert_eq!(readiness, 4, "separate TCP, HTTP, log and sleep checks");
    assert_eq!(
        preparation, 1,
        "separate Docker build and hpc-compose preparation"
    );
}

#[test]
fn documented_full_yaml_worked_specs_parse_cleanly() {
    // Worked full-spec examples in operational guides (such as failure-recovery.md)
    // must parse cleanly under ComposeSpec so broken readiness/schema blocks are caught.
    let target_files = [
        "docker-compose-migration.md",
        "failure-recovery.md",
        "offline-preview.md",
        "quickstart.md",
        "secrets.md",
        "spec-reference.md",
    ];
    let mut vars = BTreeMap::new();
    vars.insert("CACHE_DIR".to_string(), "/cluster/shared/cache".to_string());
    vars.insert("USER".to_string(), "alice".to_string());
    vars.insert("HOME".to_string(), "/home/alice".to_string());
    vars.insert("RUN_ID".to_string(), "run-1".to_string());
    vars.insert("STAGE".to_string(), "prod".to_string());
    vars.insert("MODEL".to_string(), "llama".to_string());
    vars.insert("DB_PASSWORD".to_string(), "secret".to_string());

    let mut validated = 0usize;
    for file_name in target_files {
        let path = repo_root().join("docs/src").join(file_name);
        let content = fs::read_to_string(&path).expect("read doc");
        let mut in_yaml = false;
        let mut snippet = String::new();
        let mut start_line = 0usize;

        for (idx, line) in content.lines().enumerate() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("```") {
                if !in_yaml {
                    let lang = rest
                        .split_whitespace()
                        .next()
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    if lang == "yaml" {
                        in_yaml = true;
                        snippet.clear();
                        start_line = idx + 1;
                    }
                } else {
                    in_yaml = false;
                    // Validate self-contained worked specs (skip fragments, ellipses,
                    // extends/secrets-file snippets, and intentionally invalid demos).
                    let is_full_worked = snippet.contains("services:")
                        && snippet.contains("slurm:")
                        && snippet.contains("image:")
                        && !snippet.contains("...")
                        && !snippet.contains("extends:")
                        && !snippet.contains("secrets:")
                        && !snippet.contains("env_file:")
                        && !snippet.contains("<")
                        && !snippet.contains("ports:")
                        && !snippet.contains("/tmp/hpc-compose-cache");
                    if is_full_worked {
                        validated += 1;
                        let fake_path = repo_root().join("docs/src/compose.yaml");
                        let res =
                            hpc_compose::spec::ComposeSpec::load_with_interpolation_vars_from_str(
                                &fake_path, &snippet, &vars,
                            );
                        assert!(
                            res.is_ok(),
                            "docs/src/{file_name}:{start_line} worked YAML spec failed to parse: {:#}\n---\n{snippet}",
                            res.unwrap_err()
                        );
                    }
                }
                continue;
            }
            if in_yaml {
                snippet.push_str(line);
                snippet.push('\n');
            }
        }
    }

    assert!(
        validated >= 3,
        "expected to validate at least 3 worked YAML specs in docs, validated {validated}"
    );
}

#[test]
fn dark_diagrams_are_the_light_diagrams_with_the_documented_palette_swap() {
    let images = repo_root().join("docs/src/images");
    let swaps: Vec<(String, String)> =
        fs::read_to_string(repo_root().join("docs/brand/diagram-dark.sed"))
            .expect("read the diagram palette swap")
            .lines()
            .filter_map(|line| {
                let mut parts = line.strip_prefix("s/")?.split('/');
                Some((parts.next()?.to_string(), parts.next()?.to_string()))
            })
            .collect();
    assert!(!swaps.is_empty(), "the palette swap should list colors");

    let mut checked = 0;
    for entry in fs::read_dir(&images).expect("list docs images") {
        let path = entry.expect("read docs image entry").path();
        let Some(stem) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix("-light.svg"))
        else {
            continue;
        };
        let light = fs::read_to_string(&path).expect("read light diagram");
        let expected = swaps
            .iter()
            .fold(light, |svg, (from, to)| svg.replace(from, to));
        let dark = fs::read_to_string(images.join(format!("{stem}-dark.svg")))
            .unwrap_or_else(|err| panic!("{stem}-dark.svg should exist: {err}"));
        assert_eq!(
            dark, expected,
            "{stem}-dark.svg is stale; regenerate it with docs/brand/render.sh"
        );
        checked += 1;
    }
    assert!(checked > 0, "expected at least one light and dark diagram");
}

/// The documentation receipts and the gap chart are the tool's own output for
/// the tracked two-run archive, so a layout change shows up as a stale image.
#[test]
fn documentation_receipts_are_the_current_output_for_the_tracked_runs() {
    let version_in_image =
        Regex::new(r"(?:hpc-compose v|tool_version&quot;:&quot;)(\d+\.\d+\.\d+[0-9A-Za-z.+-]*)")
            .expect("compile the image version pattern");
    let out = tempfile::tempdir().expect("create image output directory");
    for (file, args) in [
        (
            "receipt-clean.svg",
            "--job-id 205 --receipt-layout summary --receipt-svg",
        ),
        (
            "receipt-gap.svg",
            "--job-id 194 --receipt-layout summary --receipt-svg",
        ),
        ("receipt-full.svg", "--job-id 205 --receipt-svg"),
        (
            "receipt-on-navy.svg",
            "--job-id 205 --receipt-layout summary --receipt-backdrop transparent --receipt-svg",
        ),
        ("run-gap.svg", "--job-id 194 --svg"),
    ] {
        let generated_path = out.path().join(file);
        let output = Command::new(env!("CARGO_BIN_EXE_hpc-compose"))
            .current_dir(repo_root())
            .env_clear()
            .env("HOME", out.path())
            .env("LANG", "en_US.UTF-8")
            .args(["--offline", "stats", "--archive-root"])
            .arg("tests/fixtures/run-receipts")
            .args(args.split_whitespace())
            .arg(&generated_path)
            .output()
            .expect("render a documentation image");
        assert!(
            output.status.success(),
            "{file}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let generated = fs::read_to_string(&generated_path).expect("read generated image");
        let tracked = fs::read_to_string(repo_root().join("docs/src/images").join(file))
            .unwrap_or_else(|err| panic!("docs/src/images/{file} should exist: {err}"));
        // A release bumps the version printed on the image without changing it otherwise.
        let tracked_version = version_in_image
            .captures(&tracked)
            .and_then(|captures| captures.get(1))
            .unwrap_or_else(|| panic!("{file} should state the tool version"))
            .as_str();
        assert_eq!(
            tracked.replace(tracked_version, env!("CARGO_PKG_VERSION")),
            generated,
            "docs/src/images/{file} is stale; regenerate it with docs/brand/render.sh"
        );
    }
}

/// The hero pictures are drawn by hand around the receipt, so their YAML has to
/// stay the valid spec that the manual's home page shows as text.
#[test]
fn hero_pictures_show_the_valid_spec_from_the_manual_home_page() {
    let landing =
        fs::read_to_string(repo_root().join("docs/src/README.md")).expect("read docs landing");
    let spec = landing
        .split_once("<div class=\"receipt-hero\">")
        .and_then(|(_, hero)| hero.split_once("```yaml\n"))
        .and_then(|(_, yaml)| yaml.split_once("```"))
        .map(|(yaml, _)| yaml)
        .expect("the home page hero should show a YAML spec");
    let loaded = hpc_compose::spec::ComposeSpec::load_with_interpolation_vars_from_str(
        &repo_root().join("docs/src/compose.yaml"),
        spec,
        &BTreeMap::new(),
    );
    assert!(
        loaded.is_ok(),
        "the hero spec should load: {:#}",
        loaded.unwrap_err()
    );

    let tags = Regex::new(r"<[^>]+>").expect("compile the tag pattern");
    for picture in ["hero.svg", "hero-narrow.svg"] {
        let svg =
            fs::read_to_string(repo_root().join("docs/brand").join(picture)).expect("read hero");
        let drawn: Vec<String> = svg
            .lines()
            .filter(|line| line.contains("<tspan fill=\"#"))
            .map(|line| tags.replace_all(line.trim_start(), "").into_owned())
            .collect();
        assert_eq!(
            drawn,
            spec.lines().collect::<Vec<_>>(),
            "docs/brand/{picture} should draw the home page spec line by line"
        );
    }
}

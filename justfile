set shell := ["bash", "-euo", "pipefail", "-c"]
export PYTHONDONTWRITEBYTECODE := "1"
export CARGO_TARGET_DIR := env("CARGO_TARGET_DIR", justfile_directory() / "target")
export PATH := justfile_directory() / "tools/docs-qa/node_modules/.bin:" + env("PATH")

RUST_TOOLCHAIN_VERSION := "1.100.1"
MDBOOK_VERSION := "0.5.4"
LYCHEE_VERSION := "0.23.0"
PA11Y_CI_VERSION := "4.0.1"
ACTIONLINT_VERSION := "1.7.12"
TYPOS_VERSION := "1.28.4"
MARKDOWNLINT_CLI2_VERSION := "0.14.0"
SHELLCHECK_VERSION := "0.12.0"
RUFF_VERSION := "0.17.8"
CARGO_DENY_VERSION := "0.19.9"
CARGO_LLVM_COV_VERSION := "0.8.7"
CARGO_NEXTEST_VERSION := "0.9.152"

[private]
default:
    @just --list --unsorted

_require-tools *tools:
    @missing=0; \
    for tool in {{tools}}; do \
      if ! command -v "$tool" >/dev/null 2>&1; then \
        echo "missing required tool: $tool" >&2; \
        missing=1; \
        continue; \
      fi; \
      pinned=""; \
      case "$tool" in \
        mdbook) pinned="{{MDBOOK_VERSION}}" ;; \
        lychee) pinned="{{LYCHEE_VERSION}}" ;; \
        pa11y-ci) pinned="{{PA11Y_CI_VERSION}}" ;; \
        actionlint) pinned="{{ACTIONLINT_VERSION}}" ;; \
        typos) pinned="{{TYPOS_VERSION}}" ;; \
        markdownlint-cli2) pinned="{{MARKDOWNLINT_CLI2_VERSION}}" ;; \
        shellcheck) pinned="{{SHELLCHECK_VERSION}}" ;; \
        ruff) pinned="{{RUFF_VERSION}}" ;; \
      esac; \
      if [ -n "$pinned" ]; then \
        if [ "$tool" = "markdownlint-cli2" ]; then \
          ver_out="$("$tool" --help 2>&1 | head -n 1 || true)"; \
        else \
          ver_out="$("$tool" --version 2>&1 || true)"; \
        fi; \
        installed="$(printf '%s\n' "$ver_out" | grep -Eo '[0-9]+\.[0-9]+\.[0-9]+' | head -n 1 || true)"; \
        if [ -n "$installed" ] && [ "$installed" != "$pinned" ]; then \
          echo "note: $tool version drift (installed $installed, CI pin $pinned; run \`just doctor-dev\`)" >&2; \
        fi; \
      fi; \
    done; \
    exit "$missing"

_require-cargo-subcommands:
    @cargo deny --version >/dev/null 2>&1 || { echo "missing required cargo subcommand: cargo-deny" >&2; exit 1; }
    @cargo llvm-cov --version >/dev/null 2>&1 || { echo "missing required cargo subcommand: cargo-llvm-cov" >&2; exit 1; }

_cache-sweep mode days max_size:
    python3 scripts/cache_sweep.py --mode "{{mode}}" --days "{{days}}" --max-size "{{max_size}}"

[group('gates')]
[doc('Fast loop: actionlint, fmt, clippy, tests, and doc tests')]
check: workflow-check lint test

[group('gates')]
[doc('Fast pre-commit loop: fmt, library clippy, and JS syntax checks')]
pre-commit:
    cargo fmt --all -- --check
    cargo clippy -p hpc-compose --lib --locked -- -D warnings
    if command -v node >/dev/null 2>&1; then node --check src/report/assets/ports.js && node --check src/report/assets/app.js && node --check docs/theme/custom.js; elif [[ "${HPC_COMPOSE_SKIP_NODE_TESTS:-0}" == "1" ]]; then echo "skip: node not installed and HPC_COMPOSE_SKIP_NODE_TESTS=1" >&2; else echo "missing required tool: node (install Node.js or set HPC_COMPOSE_SKIP_NODE_TESTS=1)" >&2; exit 1; fi

[group('gates')]
[doc('Run workflow-check, cargo fmt --check, workspace clippy, JS syntax, and ruff checks')]
lint: workflow-check (_require-tools "ruff")
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --locked -- -D warnings
    if command -v node >/dev/null 2>&1; then node --check src/report/assets/ports.js && node --check src/report/assets/app.js && node --check docs/theme/custom.js; elif [[ "${HPC_COMPOSE_SKIP_NODE_TESTS:-0}" == "1" ]]; then echo "skip: node not installed and HPC_COMPOSE_SKIP_NODE_TESTS=1" >&2; else echo "missing required tool: node (install Node.js or set HPC_COMPOSE_SKIP_NODE_TESTS=1)" >&2; exit 1; fi
    ruff check .

[group('gates')]
[doc('Run workspace tests (nextest when installed) and doc tests')]
test:
    if cargo nextest --version >/dev/null 2>&1; then PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo nextest run --workspace --locked && cargo test --workspace --doc --locked; else PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo test --workspace --locked; fi

[group('gates')]
[doc('Lint GitHub Actions workflows with actionlint')]
workflow-check: (_require-tools "actionlint")
    actionlint -color

[group('gates')]
[doc('Verify hpc-compose-bar, hpc-compose-mcp, companion rustdocs, Swift tests, and CLI contracts')]
companions-check:
    cargo build --locked
    (cd companions/hpc-compose-bar && cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps && cargo build --locked && if cargo nextest --version >/dev/null 2>&1; then cargo nextest run --locked && cargo test --doc --locked; else cargo test --locked; fi)
    (cd companions/hpc-compose-mcp && cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps && cargo build --locked && if cargo nextest --version >/dev/null 2>&1; then cargo nextest run --locked && cargo test --doc --locked; else cargo test --locked; fi && cargo run --locked -- benchmark)
    if cargo deny --version >/dev/null 2>&1; then cargo deny --manifest-path companions/hpc-compose-bar/Cargo.toml check && cargo deny --manifest-path companions/hpc-compose-mcp/Cargo.toml check; fi
    if [[ "$(uname -s)" == "Darwin" ]] && command -v swift >/dev/null 2>&1; then (cd companions/hpc-compose-bar/macos && swift build -Xswiftc -warnings-as-errors && swift test -Xswiftc -warnings-as-errors && swift run hpc-compose-bar-selftest); fi
    python3 companions/tests/verify_cli_contracts.py

[group('gates')]
[doc('Build mdBook/rustdoc and check manpages, agent assets, spelling, links, and a11y')]
docs-check: (_require-tools "mdbook" "lychee" "pa11y-ci" "typos" "markdownlint-cli2" "curl" "python3")
    python3 scripts/generate_site_guides.py --check
    python3 scripts/generate_agent_assets.py --check
    python3 scripts/package_skill.py --check
    python3 -m unittest discover -s scripts/tests -v
    python3 -m unittest discover -s skills/hpc-compose/tests -v
    mdbook build docs
    python3 scripts/generate_agent_assets.py --site-dir target/mdbook
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --locked --no-deps
    (cd companions/hpc-compose-bar && RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps)
    (cd companions/hpc-compose-mcp && RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps)
    cargo run --locked --features manpage-bin --bin gen-manpages -- --check
    typos docs/src docs/brand docs/plans/2026-07-feature-brainstorm.md examples dev-cluster/README.md artifact/*.md companions/README.md .github/copilot-instructions.md skills/hpc-compose .agents/reviews llms.txt README.md AGENTS.md ARCHITECTURE.md CHANGELOG.md CONTRIBUTING.md GOVERNANCE.md SECURITY.md CODE_OF_CONDUCT.md
    markdownlint-cli2
    shopt -s globstar nullglob; lychee --no-progress --include-fragments --fallback-extensions md --exclude '^https://github\.com/NicolasSchuler/hpc-compose/edit/main/' --exclude '^https://nicolasschuler\.github\.io/hpc-compose/(raw/|llms-ctx(-full)?\.txt$|agent-command-policy(-v[0-9.]+)?\.json$|schema/)' --exclude '^https://nicolasschuler\.github\.io/hpc-compose/[^#]+\.html#' --exclude-path 'target/mdbook/404\.html$' README.md AGENTS.md ARCHITECTURE.md CHANGELOG.md CONTRIBUTING.md GOVERNANCE.md SECURITY.md CODE_OF_CONDUCT.md llms.txt dev-cluster/README.md artifact/*.md companions/README.md .github/copilot-instructions.md docs/brand/README.md docs/plans/2026-07-feature-brainstorm.md .agents/reviews/**/*.md docs/src/**/*.md examples/**/*.md skills/hpc-compose/**/*.md target/mdbook/**/*.html
    python3 scripts/gen_pa11y_urls.py --output target/pa11y-ci.json
    # Browser asset bursts can overflow Python's default five-connection queue.
    python3 -c 'import functools, http.server; http.server.ThreadingHTTPServer.request_queue_size = 128; handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory="target/mdbook"); http.server.ThreadingHTTPServer(("127.0.0.1", 3000), handler).serve_forever()' >/tmp/hpc-compose-docs-http.log 2>&1 & server_pid=$!; trap 'kill "$server_pid"' EXIT; for _ in $(seq 1 30); do if curl -fsS http://127.0.0.1:3000/ >/dev/null; then break; fi; sleep 1; done; python3 scripts/generate_agent_assets.py --check --site-dir target/mdbook --base-url http://127.0.0.1:3000; pa11y-ci --config target/pa11y-ci.json

[group('gates')]
[doc('Validate shipped examples and artifact specs and shellcheck helper scripts plus rendered sbatch files')]
examples-check: (_require-tools "shellcheck")
    cargo build --locked --bin hpc-compose
    hpc_bin="${CARGO_TARGET_DIR}/debug/hpc-compose"; printf '%s\0' examples/*.yaml artifact/specs/*.yaml | xargs -0 -n 1 -P 8 bash -euo pipefail -c 'echo "Validating $2"; env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$1" validate -f "$2"' _ "$hpc_bin"
    hpc_bin="${CARGO_TARGET_DIR}/debug/hpc-compose"; printf '%s\0' artifact/specs/*.yaml | xargs -0 -n 1 -P 4 bash -euo pipefail -c 'echo "Linting $2"; env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$1" lint -f "$2"' _ "$hpc_bin"
    shellcheck .githooks/pre-commit install.sh docs/brand/render.sh artifact/check.sh scripts/benchmark/pilot_preflight.sh scripts/cluster_smoke.sh scripts/devcluster.sh scripts/devcluster_engine.sh scripts/devcluster_collect_evidence.sh scripts/devcluster_case.sh scripts/devcluster_local_case.sh scripts/devcluster_eval_drills.sh scripts/devcluster_e2e.sh scripts/devcluster_remote_e2e.sh scripts/devcluster_otp_e2e.sh scripts/remote_gpu_e2e.sh scripts/test_linux.sh dev-cluster/otp-sim.sh dev-cluster/entrypoint.sh dev-cluster/simgpu/nvidia-smi companions/hpc-compose-bar/macos/scripts/bundle-app.sh
    hpc_bin="${CARGO_TARGET_DIR}/debug/hpc-compose"; tmpdir="$(mktemp -d)"; trap 'rm -rf "$tmpdir"' EXIT; printf '%s\0' examples/*.yaml artifact/specs/*.yaml | xargs -0 -n 1 -P 8 bash -euo pipefail -c 'stem="${3%.yaml}"; out="$2/${stem//\//_}.sbatch"; echo "Rendering $3"; env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$1" render -f "$3" --output "$out"' _ "$hpc_bin" "$tmpdir"; printf '%s\0' "$tmpdir"/*.sbatch | xargs -0 -n 4 -P 8 shellcheck -e SC2034 -x -s bash

[group('gates')]
[doc('Verify the ICPE 2027 offline artifact bundle end-to-end')]
artifact-check:
    cargo build --locked --bin hpc-compose
    HPC_COMPOSE_BIN="${CARGO_TARGET_DIR}/debug/hpc-compose" ./artifact/check.sh offline

[group('gates')]
[doc('Run cargo-deny and llvm-cov coverage floors across root and companions')]
release-check: _require-cargo-subcommands
    cargo deny check
    cargo deny --manifest-path companions/hpc-compose-bar/Cargo.toml check
    cargo deny --manifest-path companions/hpc-compose-mcp/Cargo.toml check
    if cargo nextest --version >/dev/null 2>&1; then PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo llvm-cov nextest --workspace --locked --no-report && cargo test --workspace --doc --locked; else PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo llvm-cov --workspace --locked --no-report; fi
    # Core-library coverage gate (mirrors the CI Coverage job): excludes the
    # runtime command orchestration layer (`commands/runtime/`), CLI entrypoints,
    # and terminal/output glue so regressions in core planner/render/job logic
    # trip here first. Complemented by the strict whole-crate floor below.
    cargo llvm-cov report --json --summary-only --locked --ignore-filename-regex '(^|/)commands/runtime/|(^|/)output/mod\.rs$|(^|/)term\.rs$|(^|/)progress\.rs$|(^|/)manpages\.rs$|(^|/)main\.rs$|(^|/)cli/' --fail-under-lines 95 --fail-under-regions 94 --fail-under-functions 93
    # Strict whole-crate floor (only the two thin declarative shells excluded).
    cargo llvm-cov report --json --summary-only --locked --ignore-filename-regex '(^|/)cli/commands\.rs$|(^|/)main\.rs$' --fail-under-lines 94 --fail-under-regions 93 --fail-under-functions 92
    # Production-only coverage gate excluding inline #[cfg(test)] modules.
    cargo llvm-cov report --lcov --locked --output-path lcov.info
    python3 scripts/check_coverage.py lcov.info --ignore-filename-regex '(^|/)cli/commands\.rs$|(^|/)main\.rs$' --fail-under-lines 94 --fail-under-functions 92 --write-filtered lcov.prod.info --by-module
    cargo llvm-cov clean --workspace
    # Companion production-only coverage gates (hpc-compose-bar and hpc-compose-mcp).
    mkdir -p "${CARGO_TARGET_DIR}"
    (cd companions/hpc-compose-bar && cargo llvm-cov clean --workspace && if cargo nextest --version >/dev/null 2>&1; then cargo llvm-cov nextest --locked --no-report; else cargo llvm-cov --locked --no-report; fi && cargo llvm-cov report --lcov --locked --output-path "${CARGO_TARGET_DIR}/lcov-bar.info" && cargo llvm-cov clean --workspace)
    python3 scripts/check_coverage.py "${CARGO_TARGET_DIR}/lcov-bar.info" --repo-root companions/hpc-compose-bar --fail-under-lines 94 --fail-under-functions 90 --write-filtered "${CARGO_TARGET_DIR}/lcov-bar.prod.info" --by-module
    (cd companions/hpc-compose-mcp && cargo llvm-cov clean --workspace && if cargo nextest --version >/dev/null 2>&1; then cargo llvm-cov nextest --locked --no-report; else cargo llvm-cov --locked --no-report; fi && cargo llvm-cov report --lcov --locked --output-path "${CARGO_TARGET_DIR}/lcov-mcp.info" && cargo llvm-cov clean --workspace)
    python3 scripts/check_coverage.py "${CARGO_TARGET_DIR}/lcov-mcp.info" --repo-root companions/hpc-compose-mcp --fail-under-lines 94 --fail-under-functions 88 --write-filtered "${CARGO_TARGET_DIR}/lcov-mcp.prod.info" --by-module

# `release-check` runs the full workspace test suite under `cargo llvm-cov`, so
# `ci` pairs static `lint` with `release-check` instead of running every test
# twice, then sweeps stale workspace artifacts while keeping compiled deps warm.
[group('gates')]
[doc('Run all local CI gates (lint, companions, docs, examples, artifact, release) then cache-sweep')]
ci: workflow-check lint companions-check docs-check examples-check artifact-check release-check cache-sweep

# Boot the local Slurm dev cluster (a login node and two compute nodes) and run
# the real up -> sbatch -> slurmd -> sacct path end to end against every spec
# under dev-cluster/specs (see dev-cluster/README.md). Needs a container engine
# with compose, so it is NOT part of `ci`; CI runs it as the separate
# `dev-cluster-e2e` job with a cached image build.
[group('dev-cluster')]
[doc('Run real-Slurm end-to-end suite in the 3-node dev-cluster container')]
dev-cluster-e2e:
    scripts/devcluster_e2e.sh

# Boot the dev cluster as an SSH login-node stand-in and exercise the thin
# remote-submit path (`up --remote`) from this host: rsync the project over,
# submit on the node via real sbatch, and track to COMPLETED. Same
# requirements as dev-cluster-e2e; CI runs it in the same job.
[group('dev-cluster')]
[doc('Test thin remote-submit (up --remote) over SSH against the dev-cluster')]
dev-cluster-remote-e2e:
    scripts/devcluster_remote_e2e.sh

# Flip the login-node stand-in into an OTP/2FA-requiring mode and prove the
# laptop thin client's SSH ControlMaster multiplexing authenticates a whole
# multi-command session exactly ONCE (the one-OTP-per-session property). Same
# requirements as dev-cluster-e2e; CI runs it in the same job.
[group('dev-cluster')]
[doc('Verify one-OTP ControlMaster multiplexing against the OTP dev-cluster')]
dev-cluster-otp-e2e:
    scripts/devcluster_otp_e2e.sh

# List the opt-in local-only real-scheduler cases. These are intentionally not
# wired into CI; use them while changing preemption, node-failure handling,
# active probes, or remote follow-up behavior.
[group('dev-cluster')]
[doc('List opt-in local-only real-scheduler dev-cluster cases')]
dev-cluster-cases:
    @scripts/devcluster_case.sh --list

# Run one opt-in local-only dev-cluster case while reusing the running cluster.
# Example: `just dev-cluster-case preemption`.
[group('dev-cluster')]
[doc('Run one opt-in dev-cluster case while reusing the running cluster')]
dev-cluster-case case:
    scripts/devcluster_case.sh "{{case}}"

# Regenerate dev-cluster/cluster-profile.toml, the committed hpc-compose
# cluster profile of the dev cluster, from the running cluster. Run it after
# changing dev-cluster/slurm.conf or gres.conf; the end-to-end suite fails when
# the cluster and the profile differ.
[group('dev-cluster')]
[doc('Regenerate dev-cluster/cluster-profile.toml from the running dev-cluster')]
dev-cluster-profile:
    scripts/devcluster.sh up
    scripts/devcluster.sh exec hpc-compose doctor cluster-report --out dev-cluster/cluster-profile.toml

# Run the Rust test suite on Linux inside the dev-cluster toolchain image. A
# macOS run compiles out the Linux-only tests (`--local` launches, the perf
# probe) and cannot see filesystem-dependent behaviour, so run this before
# tagging. Needs docker or podman. Extra arguments go to `cargo test`, e.g.
# `just test-linux --test cli_runtime submit_local`.
[group('dev-cluster')]
[doc('Run the Rust test suite on Linux inside the dev-cluster toolchain image')]
[positional-arguments]
test-linux *args:
    scripts/test_linux.sh "$@"

# Opt-in REAL-GPU end-to-end check for the metrics pipeline against a real
# cluster. Drives the thin laptop client (`up --remote`) to submit a tiny 1-GPU
# cuda-probe job, watches it to COMPLETED, then asserts the collected GPU/CPU
# sampler output (gpu.jsonl, cpu.jsonl, `stats --format json`).
# Needs a live login node, a real GPU allocation, and ONE interactive OTP, so it
# is deliberately NOT part of `ci` and never runs in CI — run it by hand.
# Override the host/account/partition via env (see the script header):
#   HPC_REMOTE_HOST=<host> HPC_SLURM_ACCOUNT=<account> just remote-gpu-e2e
[group('dev-cluster')]
[doc('Opt-in real-GPU end-to-end metrics check against a live remote cluster')]
remote-gpu-e2e:
    scripts/remote_gpu_e2e.sh

# Install every cargo/npm-installable tool `just ci` needs: the docs tools plus
# the merge-gating cargo subcommands (cargo-deny, cargo-llvm-cov, cargo-nextest).
# Prints hints for the two system tools you install via your package manager.
[group('maintenance')]
[doc('Install pinned cargo/npm QA tools and print system package hints')]
bootstrap: bootstrap-docs-tools
    cargo install cargo-deny --locked --version "{{CARGO_DENY_VERSION}}"
    cargo install cargo-llvm-cov --locked --version "{{CARGO_LLVM_COV_VERSION}}"
    cargo install cargo-nextest --locked --version "{{CARGO_NEXTEST_VERSION}}"
    @echo "Next, install actionlint, ruff, and shellcheck via your package manager:"
    @echo "  macOS:  brew install actionlint ruff shellcheck"
    @echo "  Linux:  see https://github.com/rhysd/actionlint, https://docs.astral.sh/ruff/, and https://www.shellcheck.net"

[group('maintenance')]
[doc('Install pinned docs QA tools (mdbook, lychee, typos, pa11y-ci, markdownlint)')]
bootstrap-docs-tools: (_require-tools "cargo" "npm")
    cargo install mdbook --locked --version "{{MDBOOK_VERSION}}"
    cargo install lychee --locked --version "{{LYCHEE_VERSION}}"
    cargo install typos-cli --locked --version "{{TYPOS_VERSION}}"
    npm ci --prefix tools/docs-qa

# Bump the project version atomically across Cargo manifests, citation/metadata
# files, skill metadata, and docs, refresh lockfiles, and regenerate man pages
# and agent assets. Finish by hand: add a CHANGELOG section for the new version
# (Formula/hpc-compose.rb and .github/latest-published-release update after the
# GitHub release publishes).
# Usage: just bump-version 0.5.5
[group('maintenance')]
[doc('Bump version across manifests, citation/metadata, and docs; refresh lockfiles and assets')]
bump-version VERSION:
    python3 scripts/bump_version.py "{{VERSION}}"
    cargo update --workspace --offline
    cargo update --manifest-path companions/hpc-compose-bar/Cargo.toml --workspace --offline
    cargo update --manifest-path companions/hpc-compose-mcp/Cargo.toml --workspace --offline
    cargo update --manifest-path fuzz/Cargo.toml --workspace --offline
    cargo run --locked --features manpage-bin --bin gen-manpages
    python3 scripts/generate_agent_assets.py
    @echo "Bumped manifests, citation/metadata, docs, and lockfiles to {{VERSION}}, and regenerated man pages + agent assets."
    @echo "Now add a CHANGELOG entry for {{VERSION}}."

[group('maintenance')]
[doc('Remove Cargo/Swift build targets and coverage files (keeps .tmp/ and .hpc-compose/)')]
clean:
    rm -rf target companions/hpc-compose-bar/target companions/hpc-compose-mcp/target companions/hpc-compose-bar/macos/.build coverage htmlcov tarpaulin-report.html lcov.info lcov.prod.info *.profraw *.profdata

[group('maintenance')]
[doc('Remove .tmp/ scratch files plus Python __pycache__ and .ruff_cache directories')]
clean-scratch:
    rm -rf .tmp
    find . \( -path './.git' -o -path './target' -o -path './.venv' -o -path './venv' \) -prune -o -type d \( -name '__pycache__' -o -name '.ruff_cache' \) -prune -exec rm -rf {} +

# Preview stale Cargo 1.100 build artifacts that `just cache-sweep` would
# reclaim across root and companion targets without deleting anything.
[group('maintenance')]
[doc('Preview stale own-crate/incremental/superseded Cargo 1.100 artifacts to reclaim')]
cache-sweep-preview days="3" max_size="3GB": (_cache-sweep "preview" days max_size)

# Trim stale build artifacts without a full `cargo clean` (keeps a bounded warm
# debug cache and preserves compiled third-party crates across target/ and
# companions/*/target). Run after comprehensive gates, not focused builds.
[group('maintenance')]
[doc('Reclaim stale workspace/companion build artifacts while preserving warm deps')]
cache-sweep days="3" max_size="3GB": (_cache-sweep "apply" days max_size)

# Drop artifacts not built by the active rustc toolchain. Run after
# `rustup update`, which orphans the previous toolchain's build units.
[group('maintenance')]
[doc('Remove Cargo build units orphaned by older rustc toolchains')]
cache-sweep-installed: (_cache-sweep "installed" "0" "0")

# On-demand dependency hygiene audit (advisories/licenses via cargo-deny, plus
# unused-dependency and outdated-crate reports when those subcommands exist).
[group('maintenance')]
[doc('Audit dependencies with cargo-deny plus optional cargo-machete/outdated')]
deps-check:
    cargo deny check
    cargo deny --manifest-path companions/hpc-compose-bar/Cargo.toml check
    cargo deny --manifest-path companions/hpc-compose-mcp/Cargo.toml check
    @if cargo machete --version >/dev/null 2>&1; then cargo machete . companions/hpc-compose-bar companions/hpc-compose-mcp || echo "note: cargo-machete reported unused dependencies above" >&2; else echo "skip: cargo-machete not installed" >&2; fi
    @if cargo outdated --version >/dev/null 2>&1; then cargo outdated --root-deps-only; else echo "skip: cargo-outdated not installed" >&2; fi

[group('maintenance')]
[doc('Report installed dev/QA tool versions against pinned CI versions')]
doctor-dev:
    python3 scripts/doctor_dev.py

[group('maintenance')]
[doc('Compile-check the fuzzing feature and all cargo-fuzz targets')]
fuzz-check:
    cargo check --lib --locked --features fuzzing
    cargo check --manifest-path fuzz/Cargo.toml --bins --locked
    if cargo fuzz --version >/dev/null 2>&1; then cargo fuzz check spec_parser && cargo fuzz check sampler_jsonl && cargo fuzz check scheduler_parser; else echo "note: cargo-fuzz not installed (install with \`cargo install cargo-fuzz\`); verified --features fuzzing and fuzz target binary compilation" >&2; fi

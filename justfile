set shell := ["bash", "-euo", "pipefail", "-c"]
export PYTHONDONTWRITEBYTECODE := "1"

MDBOOK_VERSION := "0.5.2"
LYCHEE_VERSION := "0.23.0"
PA11Y_CI_VERSION := "4.0.1"
ACTIONLINT_VERSION := "1.7.12"
TYPOS_VERSION := "1.28.4"
MARKDOWNLINT_CLI2_VERSION := "0.14.0"
CARGO_DENY_VERSION := "0.19.9"
CARGO_LLVM_COV_VERSION := "0.8.7"
CARGO_SWEEP_VERSION := "0.8.0"
CARGO_NEXTEST_VERSION := "0.9.152"

_require-tools *tools:
    @missing=0; for tool in {{tools}}; do if ! command -v "$tool" >/dev/null 2>&1; then echo "missing required tool: $tool" >&2; missing=1; fi; done; exit "$missing"

_require-cargo-subcommands:
    @cargo deny --version >/dev/null 2>&1 || { echo "missing required cargo subcommand: cargo-deny" >&2; exit 1; }
    @cargo llvm-cov --version >/dev/null 2>&1 || { echo "missing required cargo subcommand: cargo-llvm-cov" >&2; exit 1; }

_require-cargo-sweep:
    @cargo sweep --version >/dev/null 2>&1 || { echo "missing required cargo subcommand: cargo-sweep" >&2; exit 1; }

bootstrap-docs-tools: (_require-tools "cargo" "npm")
    cargo install mdbook --locked --version "{{MDBOOK_VERSION}}"
    cargo install lychee --locked --version "{{LYCHEE_VERSION}}"
    cargo install typos-cli --locked --version "{{TYPOS_VERSION}}"
    npm install --global "pa11y-ci@{{PA11Y_CI_VERSION}}" "markdownlint-cli2@{{MARKDOWNLINT_CLI2_VERSION}}"

# Install every cargo/npm-installable tool `just ci` needs: the docs tools plus
# the merge-gating cargo subcommands (cargo-deny, cargo-llvm-cov, cargo-nextest)
# and the local artifact-budget tool (cargo-sweep). Prints hints
# for the two system tools you install via your package manager.
bootstrap: bootstrap-docs-tools
    cargo install cargo-deny --locked --version "{{CARGO_DENY_VERSION}}"
    cargo install cargo-llvm-cov --locked --version "{{CARGO_LLVM_COV_VERSION}}"
    cargo install cargo-sweep --locked --version "{{CARGO_SWEEP_VERSION}}"
    cargo install cargo-nextest --locked --version "{{CARGO_NEXTEST_VERSION}}"
    @echo "Next, install actionlint and shellcheck via your package manager:"
    @echo "  macOS:  brew install actionlint shellcheck"
    @echo "  Linux:  see https://github.com/rhysd/actionlint and https://www.shellcheck.net"

# Bump the project version in Cargo.toml, companion Cargo.toml manifests, and
# CITATION.cff (including date-released), refresh lockfiles, and regenerate man
# pages and agent assets.
# Finish by hand (release-metadata guards check these too): update the README
# citation version field, .zenodo.json, codemeta.json, and add a CHANGELOG
# section for the new version.
# Usage: just bump-version 0.4.0
bump-version VERSION:
    sed -i.bak -E 's/^version = "[0-9]+\.[0-9]+\.[0-9]+"$/version = "{{VERSION}}"/' Cargo.toml && rm -f Cargo.toml.bak
    sed -i.bak -E 's/^version = "[0-9]+\.[0-9]+\.[0-9]+"$/version = "{{VERSION}}"/' companions/hpc-compose-bar/Cargo.toml && rm -f companions/hpc-compose-bar/Cargo.toml.bak
    sed -i.bak -E 's/^version = "[0-9]+\.[0-9]+\.[0-9]+"$/version = "{{VERSION}}"/' companions/hpc-compose-mcp/Cargo.toml && rm -f companions/hpc-compose-mcp/Cargo.toml.bak
    sed -i.bak -E 's/^version: "[0-9]+\.[0-9]+\.[0-9]+"$/version: "{{VERSION}}"/' CITATION.cff && rm -f CITATION.cff.bak
    sed -i.bak -E "s/^date-released: \"[0-9]{4}-[0-9]{2}-[0-9]{2}\"$/date-released: \"$(date +%Y-%m-%d)\"/" CITATION.cff && rm -f CITATION.cff.bak
    cargo update --workspace --offline
    cargo update --manifest-path companions/hpc-compose-bar/Cargo.toml --workspace --offline
    cargo update --manifest-path companions/hpc-compose-mcp/Cargo.toml --workspace --offline
    cargo run --locked --features manpage-bin --bin gen-manpages
    python3 scripts/generate_agent_assets.py
    @echo "Bumped Cargo.toml, companion manifests, and CITATION.cff to {{VERSION}}, refreshed lockfiles, and regenerated man pages + agent assets."
    @echo "Now update the README citation version field, .zenodo.json, codemeta.json, and add a CHANGELOG entry for {{VERSION}}."

clean:
    rm -rf target .tmp coverage htmlcov tarpaulin-report.html lcov.info *.profraw *.profdata

# Preview the size-budget policy before changing its default or applying a new budget.
cache-sweep-preview max_size="3GB": _require-cargo-sweep
    cargo sweep --dry-run --maxsize {{max_size}}

# Trim stale build artifacts without a full `cargo clean` (keeps a bounded warm
# debug cache and preserves compiled third-party crates in target/ and
# target/llvm-cov-target). Run after comprehensive gates, not focused builds.
cache-sweep days="3" max_size="3GB": _require-cargo-sweep
    rm -rf target/mutants
    if cargo llvm-cov --version >/dev/null 2>&1; then cargo llvm-cov clean --workspace; fi
    if [ -d target ]; then find target -mindepth 3 -maxdepth 4 \( -path 'target/*/build/hpc-compose/*' -o -path 'target/*/build/hpc-compose-*' -o -path 'target/*/incremental/*' \) -mtime +{{days}} -exec rm -rf {} +; fi
    cargo sweep --time {{days}}
    cargo sweep --maxsize {{max_size}}
    if [ -d target ]; then python3 -c 'import re, subprocess, sys; raw = sys.argv[1].strip().upper(); m = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*([KMGT]?I?B?)", raw); mult = {"": 1, "B": 1, "K": 1000, "KB": 1000, "KIB": 1024, "M": 1000**2, "MB": 1000**2, "MIB": 1024**2, "G": 1000**3, "GB": 1000**3, "GIB": 1024**3, "T": 1000**4, "TB": 1000**4, "TIB": 1024**4}.get(m.group(2), 0) if m else 0; budget = int(float(m.group(1)) * mult) if m else 0; used = int(subprocess.check_output(["du", "-sk", "target"]).split()[0]) * 1024; budget and used > budget and subprocess.run(["cargo", "clean", "--doc"], check=True)' "{{max_size}}"; fi

# Drop artifacts not built by a currently-installed toolchain. Run after `rustup update`,
# which orphans the entire previous toolchain's artifacts that `--time` alone won't catch.
cache-sweep-installed: _require-cargo-sweep
    cargo sweep --installed

workflow-check: (_require-tools "actionlint")
    actionlint -color

lint: workflow-check
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --locked -- -D warnings

test:
    if cargo nextest --version >/dev/null 2>&1; then PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo nextest run --workspace --locked && cargo test --workspace --doc --locked; else PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo test --workspace --locked; fi

check: workflow-check lint test

companions-check:
    cargo build --locked
    (cd companions/hpc-compose-bar && cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && cargo build --locked && cargo test --locked)
    (cd companions/hpc-compose-mcp && cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && cargo build --locked && cargo test --locked && cargo run --locked -- benchmark)
    if cargo deny --version >/dev/null 2>&1; then cargo deny --config deny.toml --manifest-path companions/hpc-compose-bar/Cargo.toml check && cargo deny --config deny.toml --manifest-path companions/hpc-compose-mcp/Cargo.toml check; fi
    if [[ "$(uname -s)" == "Darwin" ]] && command -v swift >/dev/null 2>&1; then (cd companions/hpc-compose-bar/macos && swift build && swift run hpc-compose-bar-selftest); fi
    python3 companions/tests/verify_cli_contracts.py

# On-demand dependency hygiene audit (advisories/licenses via cargo-deny, plus
# unused-dependency and outdated-crate reports when those subcommands exist).
deps-check:
    cargo deny check
    cargo deny --config deny.toml --manifest-path companions/hpc-compose-bar/Cargo.toml check
    cargo deny --config deny.toml --manifest-path companions/hpc-compose-mcp/Cargo.toml check
    @if cargo machete --version >/dev/null 2>&1; then cargo machete . companions/hpc-compose-bar companions/hpc-compose-mcp || echo "note: cargo-machete reported unused dependencies above" >&2; else echo "skip: cargo-machete not installed" >&2; fi
    @if cargo outdated --version >/dev/null 2>&1; then cargo outdated --root-deps-only; else echo "skip: cargo-outdated not installed" >&2; fi

docs-check: (_require-tools "mdbook" "lychee" "pa11y-ci" "typos" "markdownlint-cli2" "curl" "python3")
    python3 scripts/generate_site_guides.py --check
    python3 scripts/generate_agent_assets.py --check
    python3 scripts/package_skill.py --check
    python3 -m unittest discover -s scripts/tests -v
    python3 -m unittest discover -s skills/hpc-compose/tests -v
    mdbook build docs
    python3 scripts/generate_agent_assets.py --site-dir target/mdbook
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --locked --no-deps
    cargo run --locked --features manpage-bin --bin gen-manpages -- --check
    typos docs/src docs/brand docs/plans/2026-07-feature-brainstorm.md examples dev-cluster/README.md skills/hpc-compose .agents/reviews llms.txt README.md AGENTS.md ARCHITECTURE.md CHANGELOG.md CONTRIBUTING.md GOVERNANCE.md SECURITY.md CODE_OF_CONDUCT.md
    markdownlint-cli2
    shopt -s globstar nullglob; lychee --no-progress --include-fragments --fallback-extensions md --exclude '^https://github\.com/NicolasSchuler/hpc-compose/edit/main/' --exclude '^https://nicolasschuler\.github\.io/hpc-compose/(raw/|llms-ctx(-full)?\.txt$|agent-command-policy(-v[0-9.]+)?\.json$|schema/)' --exclude '^https://nicolasschuler\.github\.io/hpc-compose/[^#]+\.html#' --exclude-path 'target/mdbook/404\.html$' README.md AGENTS.md ARCHITECTURE.md CHANGELOG.md CONTRIBUTING.md GOVERNANCE.md SECURITY.md CODE_OF_CONDUCT.md llms.txt dev-cluster/README.md docs/brand/README.md docs/plans/2026-07-feature-brainstorm.md .agents/reviews/**/*.md docs/src/**/*.md examples/**/*.md skills/hpc-compose/**/*.md target/mdbook/**/*.html
    python3 scripts/gen_pa11y_urls.py --output target/pa11y-ci.json
    # Browser asset bursts can overflow Python's default five-connection queue.
    python3 -c 'import functools, http.server; http.server.ThreadingHTTPServer.request_queue_size = 128; handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory="target/mdbook"); http.server.ThreadingHTTPServer(("127.0.0.1", 3000), handler).serve_forever()' >/tmp/hpc-compose-docs-http.log 2>&1 & server_pid=$!; trap 'kill "$server_pid"' EXIT; for _ in $(seq 1 30); do if curl -fsS http://127.0.0.1:3000/ >/dev/null; then break; fi; sleep 1; done; python3 scripts/generate_agent_assets.py --check --site-dir target/mdbook --base-url http://127.0.0.1:3000; pa11y-ci --config target/pa11y-ci.json

examples-check: (_require-tools "shellcheck")
    cargo build --locked --bin hpc-compose
    printf '%s\0' examples/*.yaml | xargs -0 -n 1 -P 8 bash -euo pipefail -c 'echo "Validating $1"; env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" ./target/debug/hpc-compose validate -f "$1"' _
    shellcheck install.sh docs/brand/render.sh scripts/cluster_smoke.sh scripts/devcluster.sh scripts/devcluster_engine.sh scripts/devcluster_collect_evidence.sh scripts/devcluster_case.sh scripts/devcluster_local_case.sh scripts/devcluster_eval_drills.sh scripts/devcluster_e2e.sh scripts/devcluster_remote_e2e.sh scripts/devcluster_otp_e2e.sh scripts/remote_gpu_e2e.sh scripts/test_linux.sh dev-cluster/otp-sim.sh dev-cluster/entrypoint.sh dev-cluster/simgpu/nvidia-smi companions/hpc-compose-bar/macos/scripts/bundle-app.sh
    tmpdir="$(mktemp -d)"; trap 'rm -rf "$tmpdir"' EXIT; printf '%s\0' examples/*.yaml | xargs -0 -n 1 -P 8 bash -euo pipefail -c 'out="$1/$(basename "$2" .yaml).sbatch"; echo "Rendering $2"; env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" ./target/debug/hpc-compose render -f "$2" --output "$out"' _ "$tmpdir"; printf '%s\0' "$tmpdir"/*.sbatch | xargs -0 -n 4 -P 8 shellcheck -e SC2034 -x -s bash

# Boot the local Slurm dev cluster (a login node and two compute nodes) and run
# the real up -> sbatch -> slurmd -> sacct path end to end against every spec
# under dev-cluster/specs (see dev-cluster/README.md). Needs a container engine
# with compose, so it is NOT part of `ci`; CI runs it as the separate
# `dev-cluster-e2e` job with a cached image build.
dev-cluster-e2e:
    scripts/devcluster_e2e.sh

# Regenerate dev-cluster/cluster-profile.toml, the committed hpc-compose
# cluster profile of the dev cluster, from the running cluster. Run it after
# changing dev-cluster/slurm.conf or gres.conf; the end-to-end suite fails when
# the cluster and the profile differ.
dev-cluster-profile:
    scripts/devcluster.sh up
    scripts/devcluster.sh exec hpc-compose doctor cluster-report --out dev-cluster/cluster-profile.toml

# List the opt-in local-only real-scheduler cases. These are intentionally not
# wired into CI; use them while changing preemption, node-failure handling,
# active probes, or remote follow-up behavior.
dev-cluster-cases:
    @scripts/devcluster_case.sh --list

# Run one opt-in local-only dev-cluster case while reusing the running cluster.
# Example: `just dev-cluster-case preemption`.
dev-cluster-case case:
    scripts/devcluster_case.sh "{{case}}"

# Boot the dev cluster as an SSH login-node stand-in and exercise the thin
# remote-submit path (`up --remote`) from this host: rsync the project over,
# submit on the node via real sbatch, and track to COMPLETED. Same
# requirements as dev-cluster-e2e; CI runs it in the same job.
dev-cluster-remote-e2e:
    scripts/devcluster_remote_e2e.sh

# Opt-in REAL-GPU end-to-end check for the metrics pipeline against a real
# cluster (HAICORE by default). Drives the thin laptop client (`up --remote`) to
# submit a tiny 1-GPU cuda-probe job, watches it to COMPLETED, then asserts the
# collected GPU/CPU sampler output (gpu.jsonl, cpu.jsonl, `stats --format json`).
# Needs a live login node, a real GPU allocation, and ONE interactive OTP, so it
# is deliberately NOT part of `ci` and never runs in CI — run it by hand.
# Override the host/account/partition via env (see the script header):
#   HPC_REMOTE_HOST=haicore HPC_SLURM_ACCOUNT=kastel just remote-gpu-e2e
remote-gpu-e2e:
    scripts/remote_gpu_e2e.sh

# Flip the login-node stand-in into an OTP/2FA-requiring mode and prove the
# laptop thin client's SSH ControlMaster multiplexing authenticates a whole
# multi-command session exactly ONCE (the one-OTP-per-session property). Same
# requirements as dev-cluster-e2e; CI runs it in the same job.
dev-cluster-otp-e2e:
    scripts/devcluster_otp_e2e.sh

# Run the Rust test suite on Linux inside the dev-cluster toolchain image. A
# macOS run compiles out the Linux-only tests (`--local` launches, the perf
# probe) and cannot see filesystem-dependent behaviour, so run this before
# tagging. Needs docker or podman. Extra arguments go to `cargo test`, e.g.
# `just test-linux --test cli_runtime submit_local`.
[positional-arguments]
test-linux *args:
    scripts/test_linux.sh "$@"

fuzz-check:
    cargo fuzz check spec_parser

release-check: _require-cargo-subcommands
    cargo deny check
    cargo deny --config deny.toml --manifest-path companions/hpc-compose-bar/Cargo.toml check
    cargo deny --config deny.toml --manifest-path companions/hpc-compose-mcp/Cargo.toml check
    if cargo nextest --version >/dev/null 2>&1; then cargo llvm-cov nextest --workspace --locked --no-report && cargo test --workspace --doc --locked; else cargo llvm-cov --workspace --locked --no-report; fi
    # Broad core-logic gate (mirrors the CI Coverage job): excludes presentation
    # surfaces so a regression in core planner/runtime/job logic trips here first.
    cargo llvm-cov report --json --summary-only --locked --ignore-filename-regex 'commands/runtime/|output/mod\.rs|term\.rs|progress\.rs|manpages\.rs|main\.rs|cli/' --fail-under-lines 92 --fail-under-regions 91 --fail-under-functions 88
    # Strict whole-crate floor (only the two thin declarative shells excluded).
    cargo llvm-cov report --json --summary-only --locked --ignore-filename-regex '(^|/)cli/commands\.rs$|(^|/)main\.rs$' --fail-under-lines 87 --fail-under-regions 87 --fail-under-functions 85
    cargo llvm-cov clean --workspace

# `release-check` runs the full workspace test suite under `cargo llvm-cov`, so
# `ci` pairs static `lint` with `release-check` instead of running every test
# twice, then sweeps stale workspace artifacts while keeping compiled deps warm.
ci: workflow-check lint companions-check docs-check examples-check release-check cache-sweep

# Contributing

Thanks for contributing to `hpc-compose`.

## Local setup

The CLI and both companions require Rust 1.100.1 or newer. Check your
compiler with `rustc --version`. If you use rustup, `rustup update stable`
updates the stable toolchain.

```bash
git clone https://github.com/NicolasSchuler/hpc-compose.git
cd hpc-compose
cargo build --locked
```

Useful local commands:

```bash
just bootstrap
just check
just docs-check
just examples-check
just release-check
just ci
```

The `just` recipes mirror the main CI gates (except the container-backed `dev-cluster` suites). They require **Python 3.11+** (needed for `tomllib` in `cargo test` and `just docs-check`), **Node.js** (the browser-parity tests of the HTML reports run in it; `HPC_COMPOSE_SKIP_NODE_TESTS=1` skips them with one line per test), plus the same external QA tools used in CI (`actionlint`, `mdbook`, `lychee`, `pa11y-ci`, `typos`, `markdownlint-cli2`, `shellcheck`, `cargo-deny`, `cargo-llvm-cov`, and `cargo-nextest`) to be installed locally. `just bootstrap` installs everything cargo/npm-installable — the pinned docs tools (via `just bootstrap-docs-tools`: `mdbook`, `lychee`, `typos`, `pa11y-ci`, `markdownlint-cli2`) plus the pinned Cargo subcommands — and prints package-manager hints for `actionlint` and `shellcheck`, the only tools you install through your platform package manager.

For the 1-page module DAG, extension seams, and invariants, see [`ARCHITECTURE.md`](ARCHITECTURE.md); for the full module walkthrough, see [Architecture](docs/src/architecture.md).

Quality gates:

| Gate | Command | Use it for |
| --- | --- | --- |
| Fast Rust and workflow check | `just check` | GitHub workflow linting, formatting, Clippy, and Rust tests. |
| Companions | `just companions-check` | `hpc-compose-bar`, `hpc-compose-mcp`, macOS Swift app self-test, and CLI interface contracts. |
| Documentation | `just docs-check` | mdBook, rustdoc warnings, manpage drift, spell check, markdown lint, links, and accessibility. |
| Examples and shell output | `just examples-check` | Shipped spec validation and shellcheck for rendered batch scripts. |
| Dependency hygiene | `just deps-check` | `cargo deny` advisories/licenses plus optional unused/outdated checks. |
| Release metadata and coverage | `just release-check` | Release metadata, dependency policy, and coverage thresholds. |
| Full local CI mirror | `just ci` | All local gates above. |

Equivalent raw commands:

```bash
actionlint -color
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
mdbook build docs
cargo run --locked --features manpage-bin --bin gen-manpages -- --check
```

Local `just` recipes keep Cargo's default incremental compilation so iterative `cargo check`, `cargo test`, and `just check` runs share one warm artifact set instead of duplicating `target/debug` fingerprints. Ephemeral CI jobs set `CARGO_INCREMENTAL=0` because one-shot runners do not reuse incremental state.

## Preview the manual

Run these commands from the repository root with the documentation tools
installed. The last command starts a loopback-only server. Open
`http://127.0.0.1:8000/` and stop the server with Ctrl+C.

```bash
mdbook build docs
python3 scripts/generate_agent_assets.py --site-dir target/mdbook
python3 -m http.server 8000 --bind 127.0.0.1 --directory target/mdbook
```

Rebuild after editing. A plain mdBook build covers the HTML. The generator
also publishes the Markdown alternatives, schemas, command policy, both
`llms.txt` and `llm.txt`, and the two context files. Edit the index in
`llms.txt` and run `python3 scripts/generate_agent_assets.py` to refresh
the tracked `llm.txt` copy. Link essential guides in the main sections.
Use `## Optional` for chapters needed only in the extended context and
`## Browse on demand` for files people can fetch separately, such as a
site guide or the full example collection. All three groups get link checks.

When renaming a heading, keep existing bookmarks working in the book and on
GitHub. Put `<a name="previous-heading"></a>` on its own line above the
new heading, with a blank line on each side.

Run `just docs-check` and `just examples-check` before submitting changes.
Pull requests run the checks without publishing. On a push to `main`, the
Docs job checks the manual and examples, then uploads that build for GitHub
Pages. Deployment waits only for Docs. A separate job compares the live
homepage, icons and generated files with the checked commit. The remaining
CI jobs still run, and release requirements are unchanged.

## Build artifact budget

The development profile keeps line tables for useful panic source locations without forcing a cross-platform split-debug format and optimizes third-party crates without debuginfo. To inspect the main artifact categories before changing the policy:

```bash
du -sh target/debug/build target/debug/incremental
cargo tree -d
```

After CI or another comprehensive local gate, preview and apply the layout-aware cache sweep (default 3-day staleness window and 3 GB per-target budget across `target/` and `companions/*/target`) with:

```bash
just cache-sweep-preview
just cache-sweep
```

The sweep understands Cargo 1.100's `target/<profile>/build/<pkg>/<hash>` layout: it reclaims `target/mutants`, workspace `cargo llvm-cov` outputs, stale own-crate build units, stale `incremental/` sessions, and superseded third-party hashes (plus `target/doc` and older duplicate sessions when over budget) while preserving the newest compiled unit per third-party crate slot. After `rustup update`, run `just cache-sweep-installed` to drop build units orphaned by older toolchains.

`just ci` applies `just cache-sweep` only after all gates pass. Before adopting a different window or budget, preview it explicitly, for example `just cache-sweep-preview 3 5GB`; then apply it with `just cache-sweep 3 5GB`. Do not sweep after focused builds where the artifacts are likely to be reused. For a full clean of build targets (preserving `.tmp/` and `.hpc-compose/`), run `just clean` when no other terminal or agent shares the checkout; run `just clean-scratch` separately to remove `.tmp/`.

Integration-test source files under `tests/` are registered through the three shared harnesses under `tests/harnesses/` (`cli_authoring`, `cli_runtime`, and binary-free `project_contracts`); `release_metadata` enforces one-to-one ownership and the three-binary budget. Run a grouped source with its module filter, for example:

```bash
cargo test --locked --test cli_authoring cli_spec::
cargo test --locked --test project_contracts docs_examples::
```

Release/distribution helpers:

```bash
python3 scripts/update_homebrew_formula.py \
  --version X.Y.Z \
  --arm64-sha256 <aarch64-apple-darwin tarball sha256> \
  --x86-64-sha256 <x86_64-apple-darwin tarball sha256> \
  --linux-arm64-sha256 <aarch64-unknown-linux-musl tarball sha256> \
  --linux-x86-64-sha256 <x86_64-unknown-linux-musl tarball sha256>
```

## Expectations for changes

- Keep the project scope aligned with one Slurm allocation per application.
- Prefer small, coherent changes over broad refactors.
- Add or update tests when parser, planner, prepare, render, cache, or tracked-job behavior changes.
- If a user-facing workflow changes, update the relevant docs in `README.md`, `docs/src/`, and `examples/` together.
- In docs, describe deliberate limits as present-tense design choices, not version-coupled "v1" limitations. Give every `docs/src/` page a `## Related Docs` (or `## Read Next`) footer, and use `<job-id>` for tracked-job placeholders. `cargo test --test project_contracts docs_examples::` enforces these conventions.
- When release-facing docs or CLI help change, regenerate checked-in manpages with `cargo run --features manpage-bin --bin gen-manpages` and keep `tests/release_metadata.rs` passing.

## Examples

- Validate every shipped example and shellcheck all rendered `.sbatch` scripts after changes affecting parsing, planning, or rendering:

```bash
just examples-check
```

- When adding a new example, document when to use it in `docs/src/examples.md`, `docs/src/example-source.md`, and `examples/README.md`.

## Pull requests

- Use a short, imperative commit subject.
- Describe the user-visible change in the PR body.
- List the verification commands you ran.
- Call out any coordinated documentation or example updates.

## Releases

- When bumping the crate version, update the citation in `README.md` and
  the development version in `docs/theme/index.hbs`. The release metadata
  tests check both against `Cargo.toml`.
- Before tagging, run what a macOS checkout cannot cover on its own: `just test-linux` (the Rust suite on Linux, including the Linux-only `--local` tests) and the real-Slurm suites `just dev-cluster-e2e`, `just dev-cluster-remote-e2e`, and `just dev-cluster-otp-e2e`. The release workflow reruns the three dev-cluster suites on the tagged commit and builds nothing if one fails.
- Create an annotated `vX.Y.Z` tag. The tag body becomes the curated summary block in the published release notes.
- Tagging `vX.Y.Z` publishes GitHub release tarballs plus Linux `.deb` and `.rpm` assets.
- Published releases include `SHA256SUMS`, per-asset `.sha256` sidecars, and GitHub artifact attestations for the release assets.
- After the release assets are live, verify the published release and at least one downloaded asset:

```bash
gh release verify vX.Y.Z -R NicolasSchuler/hpc-compose
gh release verify-asset vX.Y.Z ./hpc-compose-vX.Y.Z-x86_64-unknown-linux-musl.tar.gz -R NicolasSchuler/hpc-compose
gh attestation verify ./hpc-compose-vX.Y.Z-x86_64-unknown-linux-musl.tar.gz \
  --repo NicolasSchuler/hpc-compose \
  --signer-workflow NicolasSchuler/hpc-compose/.github/workflows/release.yml
```

- The release workflow pushes the updated formula to [`NicolasSchuler/homebrew-tap`](https://github.com/NicolasSchuler/homebrew-tap) (when the `HOMEBREW_TAP_TOKEN` repository secret is configured) and opens a follow-up PR to refresh `Formula/hpc-compose.rb` on `main`; merge that PR after verifying the generated checksums.
- Keep the version-pinned installer docs aligned with the published tag and keep the release notes links accurate.
- Treat package availability as a distribution convenience only. Do not widen the supported runtime matrix unless `docs/src/support-matrix.md` changes too.

## Reporting bugs

- Open a GitHub issue with the compose file shape, command used, observed output, and cluster-specific constraints when relevant.
- For sensitive security issues, use the process in `SECURITY.md` instead of a public issue.

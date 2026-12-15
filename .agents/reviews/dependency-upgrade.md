# Dependency Upgrade & Hygiene Checklist

On-demand review before updating dependencies or cutting a release.

## Step 1: Collect Deterministic Evidence

Run the repository dependency audit command:

```bash
just deps-check
```

This runs `cargo deny check` across the root crate and both companions (`companions/hpc-compose-bar`, `companions/hpc-compose-mcp`), plus `cargo machete` (unused direct dependencies) and `cargo outdated --root-deps-only` when installed.

## Step 2: Inspect Candidates & Changelogs

For every outdated, unused, or newly proposed dependency:

1. **Unused or replaceable crates:** Check `cargo machete` output and verify whether a direct dependency can be dropped or replaced by `std` or an existing crate.
2. **Major or core crate upgrades** (`clap`, `serde`, `serde_json`, `serde_norway`, `schemars`, `miette`, `crossterm`, `toml`, `thiserror`, `sha2`, `tar`, `flate2`, `regex`):
   - Read the upstream changelog/release notes between the pinned and target versions.
   - Check MSRV compatibility against `rust-version = "1.100.1"` in [`Cargo.toml`](../../Cargo.toml) and both companion manifests.
   - Note breaking changes, deprecations, and **newly available idioms or performance improvements** worth adopting.
3. **Policy & lockfile parity:**
   - Verify licenses, advisories, and source rules pass [`deny.toml`](../../deny.toml) without weakening bans.
   - Check whether shared crates across root and `companions/*` should bump in lockstep.
   - Confirm CI-pinned QA tools (`justfile` and `.github/workflows/ci.yml`) remain aligned if bumped.

## Step 3: Verification After Any Bump

Run `just check`, `just companions-check`, `just release-check`, and (if MSRV risk exists) `cargo +1.100.1 build --workspace --locked`.

## Output Format

Summarize: (1) unused/removable deps, (2) safe patch/minor updates, (3) major/core updates with changelog highlights & adoption opportunities, and (4) MSRV or license blockers.

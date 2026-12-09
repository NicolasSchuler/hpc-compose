# Installation

For normal use, install from a published GitHub Release. Build from source when you are developing the project or need to inspect a local checkout before using it on a cluster.

## Install From A Published Release

### Latest release (zero edits)

The quickest path needs no version substitution. When `HPC_COMPOSE_VERSION` is unset, the installer resolves the latest published GitHub Release tag automatically and downloads the matching asset:

```bash
curl -fsSL https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh | sh
```

This runs the moving `install.sh` from `main`, but it always installs from a published `releases/download/<tag>/...` asset (never unreleased `main`).

### Pinned release (reproducible / recommended for clusters)

For reproducible installs across a shared cluster, pin the exact release tag from the [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases) page so every machine lands on the same build:

```bash
RELEASE_TAG=vX.Y.Z
curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | env HPC_COMPOSE_VERSION="${RELEASE_TAG}" sh
```

The installer downloads the matching archive for the current Linux or macOS machine, verifies the published `.sha256` sidecar, installs `hpc-compose` into `~/.local/bin` by default, and installs shipped Unix manpages when present.

After installation, make sure the install directory is on your shell `PATH` and verify the binary:

```bash
export PATH="$HOME/.local/bin:$PATH"
command -v hpc-compose
hpc-compose --version
```

Useful overrides (use `sudo` when targeting a system directory such as `/usr/local/bin`):

```bash
RELEASE_TAG=vX.Y.Z

curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | sudo env HPC_COMPOSE_INSTALL_DIR=/usr/local/bin HPC_COMPOSE_VERSION="$RELEASE_TAG" sh
```

Supported installer environment overrides:

- `HPC_COMPOSE_INSTALL_DIR`: binary destination directory (default `~/.local/bin`).
- `HPC_COMPOSE_MAN_DIR`: manpage root (default `<prefix>/share/man` when `HPC_COMPOSE_INSTALL_DIR` ends in `/bin`, otherwise `~/.local/share/man`).
- `HPC_COMPOSE_VERSION`: exact release tag to install (for example `v0.4.0`).
- `HPC_COMPOSE_REPO`: alternate GitHub repository in `owner/name` form (default `NicolasSchuler/hpc-compose`).
- `HPC_COMPOSE_BASE_URL`: alternate base URL serving release assets directly (requires `HPC_COMPOSE_VERSION`).

Installer availability does not imply full runtime support. Check the [Support Matrix](support-matrix.md) before assuming a platform can run submission, prepare, or watch workflows end to end.

## About The `main` Installer Script

Fetching `install.sh` from `main` without `HPC_COMPOSE_VERSION` does **not** install unreleased `main`:

```bash
curl -fsSL https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh | sh
```

That command runs the moving script from `main`, but the script resolves the latest published GitHub Release and downloads from `releases/download/<tag>/...`. Use the version-pinned command above for reproducible installs. Use a source checkout when you want unreleased code.

## Manual Release Download

Prebuilt archives are published on the release page. Pick the archive that matches your platform.

Example for Linux `x86_64`:

```bash
RELEASE_TAG=vX.Y.Z

curl -L "https://github.com/NicolasSchuler/hpc-compose/releases/download/${RELEASE_TAG}/hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.tar.gz" -o hpc-compose.tar.gz
tar -xzf hpc-compose.tar.gz
./hpc-compose --help
```

Linux `x86_64` releases use a musl target to avoid common cluster glibc mismatches. Unix release archives also contain `share/man/man1/`. See [CLI Reference](cli-reference.md#manual-pages) for browsing the installed man pages.

Windows release archives are zip-only for inspection and checksum parity. The installer script and end-to-end Slurm runtime workflows target Unix-like systems; use Windows primarily through WSL or a remote Linux/macOS authoring environment.

## Native Packages

Published Linux releases may include `.deb` and `.rpm` assets:

```bash
RELEASE_TAG=vX.Y.Z

sudo apt install "./hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.deb"
sudo dnf install "./hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.rpm"
```

Package availability does not change runtime support policy. Linux cluster workflows still need Slurm client tools, the selected runtime backend, and shared storage for the resolved cache directory.

## Homebrew On macOS

The repository exposes a same-repo Homebrew formula. Tap the repository URL explicitly first, then install:

```bash
brew tap NicolasSchuler/hpc-compose https://github.com/NicolasSchuler/hpc-compose
brew install NicolasSchuler/hpc-compose/hpc-compose
```

Release automation opens a formula-update pull request when a Homebrew-published release is cut; the formula updates on `main` once that PR is merged. Check `brew info NicolasSchuler/hpc-compose/hpc-compose` when you need to confirm the formula version before installing.

macOS support is for authoring and local non-runtime commands such as `context`, `plan`, `validate`, `lint`, `inspect`, `render`, and `completions` (plus `--remote` thin-client delegation to a Linux Slurm login node); it is not a supported local Slurm runtime target.

## Verify A Release

Use GitHub-native verification as the primary trust path for published binaries.

1. Verify the release:

```bash
RELEASE_TAG=vX.Y.Z
gh release verify "$RELEASE_TAG" -R NicolasSchuler/hpc-compose
```

2. Verify a downloaded asset:

```bash
RELEASE_TAG=vX.Y.Z
ASSET="hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.tar.gz"

gh release download "$RELEASE_TAG" -R NicolasSchuler/hpc-compose -p "$ASSET"
gh release verify-asset "$RELEASE_TAG" "./$ASSET" -R NicolasSchuler/hpc-compose
```

3. Verify the artifact attestation directly:

```bash
gh attestation verify "./$ASSET" \
  --repo NicolasSchuler/hpc-compose \
  --signer-workflow NicolasSchuler/hpc-compose/.github/workflows/release.yml
```

Published releases also ship `SHA256SUMS` and per-asset `.sha256` files. Those checksums are primarily for installer compatibility, mirroring, and corruption checks; attestations are the stronger authenticity signal.

## Internal Mirrors And Cluster-Admin Installs

For internal mirrors, preserve release filenames exactly, including:

- platform archives or native packages
- `SHA256SUMS`
- each per-asset `.sha256` sidecar

Then point the installer at the mirrored base URL and pin the matching version:

```bash
RELEASE_TAG=vX.Y.Z
curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | env HPC_COMPOSE_BASE_URL="https://mirror.example.org/hpc-compose/${RELEASE_TAG}" \
        HPC_COMPOSE_VERSION="$RELEASE_TAG" sh
```

`HPC_COMPOSE_VERSION` is required when `HPC_COMPOSE_BASE_URL` is set so the installer, mirrored assets, and checksum files stay aligned.

## Build From Source

Use this path for development, unreleased testing, or local inspection. Building from source requires a Rust 1.88 or newer toolchain (the crate uses edition 2024):

```bash
git clone https://github.com/NicolasSchuler/hpc-compose.git
cd hpc-compose
cargo build --release --locked
./target/release/hpc-compose --help
```

Before using a local build on a cluster workflow, validate the binary and one example spec. `validate` and `plan` are static and need no cache directory:

```bash
target/release/hpc-compose validate -f examples/minimal-batch.yaml
target/release/hpc-compose plan --verbose -f examples/minimal-batch.yaml
```

To point the binary at a shared cache when you run a job, set `x-slurm.cache_dir` in the spec or configure `[profiles.<name>.cache]` (`dir = "..."`) in `.hpc-compose/settings.toml`. (`--cache-dir` is only accepted by `cache list` and `cache prune`.)

## Local Docs Commands

The repo ships two documentation layers:

- `mdbook` for the user manual
- `cargo doc` for contributor-facing crate internals

Useful commands:

```bash
mdbook build docs
mdbook serve docs
cargo doc --no-deps
```

Regenerate checked-in manpages from a checkout with:

```bash
cargo run --locked --features manpage-bin --bin gen-manpages
cargo test --locked --test project_contracts release_metadata::
man -l man/man1/hpc-compose.1
```

## Related Docs

- [Support Matrix](support-matrix.md)
- [Quickstart](quickstart.md)
- [Why hpc-compose](why-hpc-compose.md)
- [Runtime Backends](runtime-backends.md)

# Install the CLI

Install hpc-compose on Linux or macOS to write and preview jobs. To submit
a job, you’ll also need the CLI on a [supported Linux Slurm host](support-matrix.md).

## Install the latest release

The [installer](https://github.com/NicolasSchuler/hpc-compose/blob/main/install.sh)
downloads the latest published release for your machine, checks its SHA-256
checksum and installs the binary in `~/.local/bin`. It also installs the
manual pages when the archive includes them.

```bash
curl -fsSL https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh | sh
```

Check which executable your shell finds.

```bash
export PATH="$HOME/.local/bin:$PATH"
command -v hpc-compose
hpc-compose --version
```

If the first line fixes a missing command, add it to your shell startup file.
You can now [preview a job offline](offline-preview.md) or
[run your first cluster job](quickstart.md).

## Match the manual to your version

This manual describes the development branch (`main`). The installer above
runs a script from that branch and installs a released binary. The two
versions can differ.

- Check `hpc-compose --version` on each machine. Use `hpc-compose --help` and
  `hpc-compose plan --help` for the flags your binary accepts.
- For the matching manual source, find the corresponding
  [release](https://github.com/NicolasSchuler/hpc-compose/releases), open
  its tag and browse `docs/src/SUMMARY.md`.
- The offline walkthroughs require 0.2.1 or later. If an older binary appears
  first on your `PATH`, check the output of `command -v hpc-compose`.

## Pin a release for a cluster

To use the same build across a shared cluster, replace `vX.Y.Z` with the
exact tag from [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases).
This pins both the installer and the downloaded binary.

```bash
RELEASE_TAG=vX.Y.Z
curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | env HPC_COMPOSE_VERSION="${RELEASE_TAG}" sh
```

### Change the install location

For a system-wide install, an administrator can choose a shared binary directory.

```bash
RELEASE_TAG=vX.Y.Z

curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | sudo env HPC_COMPOSE_INSTALL_DIR=/usr/local/bin HPC_COMPOSE_VERSION="$RELEASE_TAG" sh
```

The installer accepts these environment variables.

- `HPC_COMPOSE_INSTALL_DIR`: binary destination directory (default `~/.local/bin`).
- `HPC_COMPOSE_MAN_DIR`: manpage root (default `<prefix>/share/man` when `HPC_COMPOSE_INSTALL_DIR` ends in `/bin`, otherwise `~/.local/share/man`).
- `HPC_COMPOSE_VERSION`: exact release tag to install.
- `HPC_COMPOSE_REPO`: alternate GitHub repository in `owner/name` form (default `NicolasSchuler/hpc-compose`).
- `HPC_COMPOSE_BASE_URL`: alternate base URL serving release assets directly (requires `HPC_COMPOSE_VERSION`).

## Download an archive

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

## Linux packages

If your release includes a native package, download it first. On Debian or Ubuntu, use the matching `.deb` file.

```bash
RELEASE_TAG=vX.Y.Z

sudo apt install "./hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.deb"
```

On an RPM-based system, use the matching `.rpm` file.

```bash
RELEASE_TAG=vX.Y.Z
sudo dnf install "./hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.rpm"
```

Package availability does not change runtime support policy. Linux cluster workflows still need Slurm client tools, the selected runtime backend, and shared storage for the resolved cache directory.

## Homebrew on macOS

The repository exposes a same-repo Homebrew formula. Tap the repository URL explicitly first, then install:

```bash
brew tap NicolasSchuler/hpc-compose https://github.com/NicolasSchuler/hpc-compose
brew install NicolasSchuler/hpc-compose/hpc-compose
```

Release automation opens a formula-update pull request when a Homebrew-published release is cut; the formula updates on `main` once that PR is merged. Check `brew info NicolasSchuler/hpc-compose/hpc-compose` when you need to confirm the formula version before installing.

macOS support is for authoring and local non-runtime commands such as `context`, `plan`, `validate`, `lint`, `inspect`, `render`, and `completions` (plus `--remote` thin-client delegation to a Linux Slurm login node); it is not a supported local Slurm runtime target.

## Verify a release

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

## Install from an internal mirror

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

## Build from source

Use this path for development, unreleased testing, or local inspection. Building from source requires a Rust 1.88 or newer toolchain (the crate uses edition 2024):

```bash
git clone https://github.com/NicolasSchuler/hpc-compose.git
cd hpc-compose
cargo build --release --locked
./target/release/hpc-compose --help
```

Before using a local build on a cluster workflow, validate the binary and one example spec. `validate` and `plan` are static and need no cache directory:

```bash
target/release/hpc-compose --offline validate -f examples/minimal-batch.yaml
target/release/hpc-compose --offline plan -f examples/minimal-batch.yaml
```

To point the binary at a shared cache when you run a job, set `x-slurm.cache_dir` in the spec or configure `[profiles.<name>.cache]` (`dir = "..."`) in `.hpc-compose/settings.toml`. (`--cache-dir` is only accepted by `cache list` and `cache prune`.)

## Build the manual locally

See **Preview the manual** in the [contributor guide](https://github.com/NicolasSchuler/hpc-compose/blob/main/CONTRIBUTING.md)
to build the manual and agent files from a checkout. For the Rust API
reference, run `cargo doc --no-deps`.

Regenerate checked-in manpages from a checkout with:

```bash
cargo run --locked --features manpage-bin --bin gen-manpages
cargo test --locked --test project_contracts release_metadata::
man -l man/man1/hpc-compose.1
```

## Related Docs

- [Support Matrix](support-matrix.md)
- [Preview a job offline](offline-preview.md)
- [Your first cluster job](quickstart.md)
- [Why hpc-compose](why-hpc-compose.md)
- [Runtime Backends](runtime-backends.md)

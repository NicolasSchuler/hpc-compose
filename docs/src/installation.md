# Install the CLI

Install hpc-compose on Linux or macOS to write and preview jobs. To submit
a job, you’ll also need the CLI on a [supported Linux Slurm host](support-matrix.md).

Use the installer below for a personal installation. You can also use
[Homebrew](#homebrew), [Linux packages](#linux-packages)
or [build from source](#build-from-source) for development features.

## Install the latest release

The [installer](https://github.com/NicolasSchuler/hpc-compose/blob/main/install.sh)
downloads the latest published release for your machine, checks its SHA-256
checksum and installs the binary in `~/.local/bin`. It also installs the
manual pages when the archive includes them.

```bash
curl -fsSL https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh | sh
```

Put the installation directory first for this shell and check which
executable runs.

```bash
export PATH="$HOME/.local/bin:$PATH"
command -v hpc-compose
hpc-compose --version
```

Look for the path to `.local/bin/hpc-compose` under your home directory,
followed by `hpc-compose` and a version number. If the first line fixes a
missing command, add that line to your shell startup file.

With **0.2.1 or later**, [preview a job offline](offline-preview.md).
If you’re already on a login node, try [your first cluster job](quickstart.md).

## Match the manual to your version

This manual describes the development branch (`main`). The installer above
runs a script from that branch and installs a released binary. The two
versions can differ.

- Check `hpc-compose --version` on each machine. If a guide mentions an
  unfamiliar flag, check the command’s help. For example, 0.2.4 supports
  comparing two jobs, while the HTML report in [Compare runs](compare-runs.md)
  needs a build that lists `--html` in `hpc-compose diff --help`.
- For the matching manual source, find the corresponding
  [release](https://github.com/NicolasSchuler/hpc-compose/releases), open
  its tag and browse `docs/src/SUMMARY.md`.
- If you see `unexpected argument '--offline'`, check `command -v hpc-compose`.
  An older copy may appear first on your `PATH`. Check this separately on
  your laptop and login node.

## Pin a release for a cluster

Choose an exact tag from [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases).
The following examples use `v0.2.4`. Substitute your chosen tag in each one.
This command pins both the installer and the downloaded binary.

```bash
RELEASE_TAG=v0.2.4
curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | env HPC_COMPOSE_VERSION="${RELEASE_TAG}" sh
```

### Change the install location

For a system-wide installation, an administrator can review the installer
from the chosen tag and select a shared binary directory. Run this from
the directory containing that reviewed `install.sh`.

```bash
RELEASE_TAG=v0.2.4
sudo env HPC_COMPOSE_INSTALL_DIR=/usr/local/bin \
  HPC_COMPOSE_VERSION="$RELEASE_TAG" sh ./install.sh
```

The installer accepts these environment variables.

- `HPC_COMPOSE_INSTALL_DIR`: binary destination directory (default `~/.local/bin`).
- `HPC_COMPOSE_MAN_DIR`: manpage root (default `<prefix>/share/man` when `HPC_COMPOSE_INSTALL_DIR` ends in `/bin`, otherwise `~/.local/share/man`).
- `HPC_COMPOSE_VERSION`: exact release tag to install.
- `HPC_COMPOSE_REPO`: alternate GitHub repository in `owner/name` form (default `NicolasSchuler/hpc-compose`).
- `HPC_COMPOSE_BASE_URL`: alternate base URL serving release assets directly (requires `HPC_COMPOSE_VERSION`).

## Download an archive

Pick the archive for your platform on the release page. For Linux
`x86_64`, open an empty directory, adjust the tag and download the archive
with its checksum. Extract it only after the checksum passes.

```bash
RELEASE_TAG=v0.2.4
ASSET="hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.tar.gz"
BASE="https://github.com/NicolasSchuler/hpc-compose/releases/download/${RELEASE_TAG}"
curl -fLO "${BASE}/${ASSET}" &&
  curl -fLO "${BASE}/${ASSET}.sha256" &&
  sha256sum -c "${ASSET}.sha256" &&
  tar -xzf "$ASSET" &&
  ./hpc-compose --version
```

Linux `x86_64` releases use a musl target to avoid common cluster glibc mismatches. Unix release archives also contain `share/man/man1/`. See [CLI Reference](cli-reference.md#manual-pages) for browsing the installed man pages.

On Windows, use WSL or a remote Linux environment to follow this guide.
The Windows ZIP is provided for inspection. See the [support matrix](support-matrix.md).

## Linux packages

If your release includes a native package, download it first. On Debian or Ubuntu, use the matching `.deb` file.

```bash
RELEASE_TAG=v0.2.4

sudo apt install "./hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.deb"
```

On an RPM-based system, use the matching `.rpm` file.

```bash
RELEASE_TAG=v0.2.4
sudo dnf install "./hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.rpm"
```

Package availability does not change runtime support policy. Linux cluster workflows still need Slurm client tools, the selected runtime backend, and shared storage for the resolved cache directory.

<a name="homebrew-on-macos"></a>

## Homebrew

Install `hpc-compose` on macOS or Linux (`arm64` and `x86_64`) from the
[`NicolasSchuler/homebrew-tap`](https://github.com/NicolasSchuler/homebrew-tap)
tap:

```bash
brew install NicolasSchuler/tap/hpc-compose
hpc-compose --version
```

You can also add the tap first to inspect the formula version before installing.
The tap can lag briefly behind a GitHub release until its formula update lands.

```bash
brew tap NicolasSchuler/tap
brew info NicolasSchuler/tap/hpc-compose
```

For the walkthroughs, choose version 0.2.1 or later. If the tap is older,
use the [release installer](#install-the-latest-release).

On macOS you can write, check and [preview a job](offline-preview.md).
For Slurm execution, use a Linux login node or
[submit remotely](remote-submission.md).

## Verify a release

Use GitHub-native verification as the primary trust path for published binaries.

1. Verify the release tag you chose.

```bash
RELEASE_TAG=v0.2.4
gh release verify "$RELEASE_TAG" -R NicolasSchuler/hpc-compose
```

2. Verify a downloaded asset.

```bash
RELEASE_TAG=v0.2.4
ASSET="hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.tar.gz"

gh release download "$RELEASE_TAG" -R NicolasSchuler/hpc-compose -p "$ASSET"
gh release verify-asset "$RELEASE_TAG" "./$ASSET" -R NicolasSchuler/hpc-compose
```

3. Use the same shell and asset to verify the attestation.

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
RELEASE_TAG=v0.2.4
curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | env HPC_COMPOSE_BASE_URL="https://mirror.example.org/hpc-compose/${RELEASE_TAG}" \
        HPC_COMPOSE_VERSION="$RELEASE_TAG" sh
```

`HPC_COMPOSE_VERSION` is required when `HPC_COMPOSE_BASE_URL` is set so the installer, mirrored assets, and checksum files stay aligned.

## Build from source

Building the CLI or either companion from source requires Rust 1.100.1 or newer.
If you install a prebuilt binary, you can skip installing Rust.

```bash
git clone https://github.com/NicolasSchuler/hpc-compose.git
cd hpc-compose
cargo build --release --locked
./target/release/hpc-compose --version
```

From the checkout, use the path to the new binary to avoid running a
different version already on your `PATH`. The two checks work offline.

```bash
target/release/hpc-compose --offline validate -f examples/minimal-batch.yaml --quiet
target/release/hpc-compose --offline plan -f examples/minimal-batch.yaml --quiet
```

To point the binary at a shared cache when you run a job, set `slurm.cache_dir` in the spec or configure `[profiles.<name>.cache]` (`dir = "..."`) in `.hpc-compose/settings.toml`. (`--cache-dir` is only accepted by `cache list` and `cache prune`.)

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

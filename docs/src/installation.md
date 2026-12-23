# Install the CLI

Install `hpc-compose` on your **Linux cluster login node** to submit jobs, and optionally on your **laptop** (macOS or Linux) to preview jobs offline or submit remotely. You do not need root (`sudo`) access or an installation on compute nodes.

## Choose your install method

| Environment | Recommended method |
| --- | --- |
| **Linux cluster login node** (no `sudo` needed) | [One-line installer](#install-on-linux-or-macos-recommended) into `~/.local/bin` |
| **macOS or Linux with Homebrew** | [Homebrew](#homebrew) (`brew install NicolasSchuler/tap/hpc-compose`) |
| **Windows laptop** | Use [WSL2](https://learn.microsoft.com/en-us/windows/wsl/) (then follow the Linux steps) or SSH into a Linux login node. See [Supported platforms](support-matrix.md). |
| **Cluster admin / pinned release / offline mirror** | [Pin a release](#pin-a-release-for-a-cluster), [Linux packages](#linux-packages), or [Install from an internal mirror](#install-from-an-internal-mirror) |

## Install on Linux or macOS (recommended)

<a name="install-the-latest-release"></a>

The [installer](https://github.com/NicolasSchuler/hpc-compose/blob/main/install.sh) downloads the latest published release for your machine, verifies its SHA-256 checksum, and installs the binary into `~/.local/bin` (along with Unix manual pages when included).

```bash
curl -fsSL https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh | sh
```

Add `~/.local/bin` to your `PATH` for the current terminal and confirm which binary runs:

```bash
export PATH="$HOME/.local/bin:$PATH"
command -v hpc-compose
hpc-compose --version
```

You should see a path ending in `.local/bin/hpc-compose` and a version number (`0.5.0` or later). To make that `PATH` setting permanent for future terminals, append the export line to your shell startup file:

- **Bash** (default on most Linux login nodes): `echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc`
- **Zsh** (default on macOS): `echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.zshrc`

Next: [preview a job offline](offline-preview.md) on any machine, or run [your first cluster job](quickstart.md) on a login node.

> **Upgrading from an older 0.4.x spec?** Files that use `x-slurm` keys can be upgraded automatically with `hpc-compose lint --migrate --dry-run`.

<a name="homebrew-on-macos"></a>

## Homebrew

On macOS or Linux (`arm64` and `x86_64`), install from the [`NicolasSchuler/homebrew-tap`](https://github.com/NicolasSchuler/homebrew-tap) tap:

```bash
brew install NicolasSchuler/tap/hpc-compose
hpc-compose --version
```

You can inspect the formula version before installing (the tap can lag briefly behind a new GitHub release):

```bash
brew tap NicolasSchuler/tap
brew trust --formula NicolasSchuler/tap/hpc-compose
brew info NicolasSchuler/tap/hpc-compose
```

For the walkthroughs in this manual, make sure you have version `0.5.0` or later. If the tap is older, use the [one-line installer](#install-on-linux-or-macos-recommended).

On macOS you can write, validate, and [preview jobs offline](offline-preview.md), or [submit remotely](remote-submission.md) to a Linux Slurm login node.

## Upgrade

Use the same method you installed with.

- **One-line installer:** run it again. It replaces the binary and manual pages with the latest release.

  ```bash
  curl -fsSL https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh | sh
  ```

- **Homebrew:** refresh the tap, then upgrade.

  ```bash
  brew update
  brew upgrade NicolasSchuler/tap/hpc-compose
  ```

- **Linux packages, archives and pinned releases:** repeat the install steps with the new tag.

Check the result on every machine you use, including the login node:

```bash
hpc-compose --version
```

Cached images are rebuilt on your next `prepare` or `up`, because cache keys include the version. Once your updated jobs succeed, you can [remove the old cache entries](cache-management.md#after-upgrading-hpc-compose) with `hpc-compose cache prune`.

## Uninstall

Cancel or finish running jobs first, and export any results you want to keep. Then remove the program.

For the one-line installer (adjust the paths if you set `HPC_COMPOSE_INSTALL_DIR` or `HPC_COMPOSE_MAN_DIR`):

```bash
rm -f ~/.local/bin/hpc-compose ~/.local/share/man/man1/hpc-compose*.1
```

For Homebrew:

```bash
brew uninstall hpc-compose
```

For a native Linux package, use `sudo apt remove hpc-compose` or `sudo dnf remove hpc-compose`.

Uninstalling leaves your data in place:

- **Project folders:** each project keeps a `.hpc-compose/` directory with settings, job records, logs and metrics.
- **Image cache:** the directory set in `slurm.cache_dir`, or `~/.cache/hpc-compose` by default. It can be large.

Check what these contain before you delete them. A cache directory may be shared with colleagues. See [Files and directories](files-and-directories.md) for the full layout.

## Match the manual to your version

This manual describes `hpc-compose` `0.5.0` and later.

- Check `hpc-compose --version` on both your laptop and your login node. If a guide mentions an unfamiliar flag, check `hpc-compose <command> --help` (for example `hpc-compose diff --help`).
- To read the manual for an older release, open its tag on [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases) and browse `docs/src/SUMMARY.md`.
- If you see `unexpected argument '--offline'`, run `command -v hpc-compose` — an older binary may appear earlier on your `PATH`.

---

## Cluster administrators, pinning & verification

The options below are optional. Most individual users can skip straight to [Preview a job offline](offline-preview.md) or [Your first cluster job](quickstart.md).

### Pin a release for a cluster

Choose an exact tag from [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases) (substitute your chosen tag for `v0.5.3`). This pins both the installer script and the downloaded binary:

```bash
RELEASE_TAG=v0.5.3
curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | env HPC_COMPOSE_VERSION="${RELEASE_TAG}" sh
```

#### Change the install location

For a system-wide installation, review `install.sh` from the chosen tag first, then install into a shared directory:

```bash
RELEASE_TAG=v0.5.3
sudo env HPC_COMPOSE_INSTALL_DIR=/usr/local/bin \
  HPC_COMPOSE_VERSION="$RELEASE_TAG" sh ./install.sh
```

Supported installer environment variables:

- `HPC_COMPOSE_INSTALL_DIR`: binary destination directory (default `~/.local/bin`).
- `HPC_COMPOSE_MAN_DIR`: manpage root (default `<prefix>/share/man` when `HPC_COMPOSE_INSTALL_DIR` ends in `/bin`, otherwise `~/.local/share/man`).
- `HPC_COMPOSE_VERSION`: exact release tag to install.
- `HPC_COMPOSE_REPO`: alternate GitHub repository in `owner/name` form (default `NicolasSchuler/hpc-compose`).
- `HPC_COMPOSE_BASE_URL`: alternate base URL serving release assets directly (requires `HPC_COMPOSE_VERSION`).

### Download an archive manually

Pick the archive for your platform on the release page. For Linux `x86_64`, download the archive and its checksum into an empty directory, verify the checksum, and extract:

```bash
RELEASE_TAG=v0.5.3
ASSET="hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.tar.gz"
BASE="https://github.com/NicolasSchuler/hpc-compose/releases/download/${RELEASE_TAG}"
curl -fLO "${BASE}/${ASSET}" &&
  curl -fLO "${BASE}/${ASSET}.sha256" &&
  sha256sum -c "${ASSET}.sha256" &&
  tar -xzf "$ASSET" &&
  ./hpc-compose --version
```

Linux `x86_64` releases are statically linked (musl) so they run across clusters with older system C libraries (`glibc`). Unix release archives also contain `share/man/man1/` (see [Manual pages](cli-reference.md#manual-pages)).

### Linux packages

Where a release includes native packages, download the matching `.deb` (Debian/Ubuntu) or `.rpm` (RHEL/Fedora/AlmaLinux) file first:

```bash
RELEASE_TAG=v0.5.3
sudo apt install "./hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.deb"
```

```bash
RELEASE_TAG=v0.5.3
sudo dnf install "./hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.rpm"
```

Linux cluster runs still require Slurm client tools, a supported runtime backend, and shared storage for the cache directory.

### Verify a release

Use the GitHub CLI (`gh`) for cryptographic build attestation verification:

```bash
RELEASE_TAG=v0.5.3
ASSET="hpc-compose-${RELEASE_TAG}-x86_64-unknown-linux-musl.tar.gz"

gh release verify "$RELEASE_TAG" -R NicolasSchuler/hpc-compose
gh release download "$RELEASE_TAG" -R NicolasSchuler/hpc-compose -p "$ASSET"
gh release verify-asset "$RELEASE_TAG" "./$ASSET" -R NicolasSchuler/hpc-compose
gh attestation verify "./$ASSET" \
  --repo NicolasSchuler/hpc-compose \
  --signer-workflow NicolasSchuler/hpc-compose/.github/workflows/release.yml
```

Published releases also ship `SHA256SUMS` and per-asset `.sha256` files for checksum verification and internal mirrors; attestations provide the stronger authenticity check.

### Install from an internal mirror

Preserve release filenames exactly on your mirror — platform archives or native packages, `SHA256SUMS`, and each per-asset `.sha256` sidecar — then pass both `HPC_COMPOSE_BASE_URL` and `HPC_COMPOSE_VERSION`:

```bash
RELEASE_TAG=v0.5.3
curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${RELEASE_TAG}/install.sh" \
  | env HPC_COMPOSE_BASE_URL="https://mirror.example.org/hpc-compose/${RELEASE_TAG}" \
        HPC_COMPOSE_VERSION="$RELEASE_TAG" sh
```

### Build from source

Building the CLI or either companion from source requires Rust 1.100.1 or newer. If you install a prebuilt binary above, you do not need Rust.

```bash
git clone https://github.com/NicolasSchuler/hpc-compose.git
cd hpc-compose
cargo build --release --locked
./target/release/hpc-compose --version
```

Run an offline check against the newly built binary:

```bash
target/release/hpc-compose --offline validate -f examples/minimal-batch.yaml --quiet
target/release/hpc-compose --offline plan -f examples/minimal-batch.yaml --quiet
```

To build this manual locally or regenerate checked-in man pages from a source checkout, see [CONTRIBUTING.md](https://github.com/NicolasSchuler/hpc-compose/blob/main/CONTRIBUTING.md).

## Related Docs

- [Supported platforms](support-matrix.md)
- [Preview a job offline](offline-preview.md)
- [Your first cluster job](quickstart.md)
- [Why hpc-compose](why-hpc-compose.md)
- [Choose a runtime](runtime-backends.md)

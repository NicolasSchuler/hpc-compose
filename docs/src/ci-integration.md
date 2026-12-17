# Continuous integration

Because CI runners (GitHub Actions, GitLab CI) do not have Slurm or cluster access, running `hpc-compose validate` and `hpc-compose lint` in CI catches YAML typos, unsupported Compose keys, hardcoded secrets, and resource mismatches automatically on every pull request — offline and in seconds.

This page covers three drop-in setups: a [pre-commit](https://pre-commit.com) hook, a reusable GitHub Actions workflow, and a GitLab CI job.

All integrations require the `hpc-compose` binary to be installed first. The latest installer is:

```bash
curl -fsSL https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/install.sh | sh
```

For pinned tags, checksum verification, and other install variants, see [Installation](installation.md). The CI snippets below pin a release tag for reproducible runs.

## Pre-commit

The repository ships a `.pre-commit-hooks.yaml` defining two local hooks that run `hpc-compose validate` and `hpc-compose lint` against `compose.yaml`. Because `hpc-compose` is a standalone binary (not a Python `pip` package), pre-commit runs it using your already-installed `hpc-compose` on `PATH` (`language: system`).

Add this repo to your `.pre-commit-config.yaml`:

Replace `vX.Y.Z` below with the latest release tag from the [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases) page.

```yaml
repos:
  - repo: https://github.com/NicolasSchuler/hpc-compose
    rev: vX.Y.Z  # pin to a release tag
    hooks:
      - id: hpc-compose-validate
      - id: hpc-compose-lint
```

By default the hooks run when a top-level `compose.yaml` is staged. If your project uses `compose.yml` or a nested spec, override both `entry` and `files` so the hook checks the file that triggered it:

```yaml
      - id: hpc-compose-validate
        entry: hpc-compose validate -f compose.yml
        files: ^compose\.yml$
      - id: hpc-compose-lint
        entry: hpc-compose lint -f compose.yml --allow-warnings
        files: ^compose\.yml$
```

- `hpc-compose-validate` fails on any spec error.
- `hpc-compose-lint` passes with `--allow-warnings` (warnings are advisory). Use `hpc-compose-validate` plus a strict CI lint (below) to enforce both.

## GitHub Actions

### Reusable workflow

The simplest integration calls the maintained reusable workflow, which installs a pinned release and runs validate + lint. Replace `vX.Y.Z` with the latest release tag from the [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases) page:

```yaml
jobs:
  hpc-compose:
    uses: NicolasSchuler/hpc-compose/.github/workflows/hpc-compose-lint.yml@vX.Y.Z
    with:
      compose-file: compose.yaml
      version: vX.Y.Z
      strict: true
```

Set `strict: true` to fail on lint warnings, or `strict: false` (default) to allow warnings. Pin both the `uses:` ref and `version` to the same release tag.

### Inline snippet

For repos that prefer an inline step. Replace `vX.Y.Z` with the latest release tag from the [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases) page:

```yaml
jobs:
  lint:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v4
      - name: Install hpc-compose
        run: |
          set -euo pipefail
          curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/vX.Y.Z/install.sh" \
            | env HPC_COMPOSE_VERSION="vX.Y.Z" sh
          echo "$HOME/.local/bin" >> "$GITHUB_PATH"
      - run: hpc-compose validate -f compose.yaml
      - run: hpc-compose lint -f compose.yaml --allow-warnings
```

## GitLab CI

GitLab runners typically do not provide `hpc-compose`, so install it inside the job first. Replace `vX.Y.Z` with the latest release tag from the [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases) page:

```yaml
hpc-compose-lint:
  image: alpine:3.20
  rules:
    - changes: [compose.yaml]
  variables:
    HPC_COMPOSE_VERSION: vX.Y.Z
  before_script:
    - apk add --no-cache curl ca-certificates
    - |
      curl -fsSL "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/${HPC_COMPOSE_VERSION}/install.sh" \
        | env HPC_COMPOSE_VERSION="${HPC_COMPOSE_VERSION}" sh
    - export PATH="${HOME}/.local/bin:${PATH}"
  script:
    - hpc-compose validate -f compose.yaml
    - hpc-compose lint -f compose.yaml --allow-warnings
```

## Strict vs. warnings

`validate` always fails on structural spec errors. `lint` emits advisory findings (see [Lint rules](lint-rules.md)); by default these fail the command, so add `--allow-warnings` for advisory-only runs. A common setup is:

- **pre-commit / local:** `lint --allow-warnings` (fast feedback, advisory).
- **CI (merge gate):** `lint` without `--allow-warnings`, or `strict: true` (enforce).

`hpc-compose -v lint -f compose.yaml` also lists any **limitations** — checks that could not run because a resource field was omitted from the spec (limitations are informational and do not fail CI). Because CI runs away from your cluster, login-node environment checks such as `SBATCH_*` overrides ([`HPC014`](lint-rules.md)) only run later during `preflight` or `up`.

To branch on *why* a command failed in CI, inspect its exit code: `validate` exits `2` on an invalid spec, `lint` exits `4` on findings, and environment checks exit `3` when a cluster is unreachable. See [Exit codes](exit-codes.md) and [Lint rules](lint-rules.md).

## Related Docs

- [Lint rules](lint-rules.md)
- [Exit codes](exit-codes.md)
- [Use secrets](secrets.md)
- [Install the CLI](installation.md)
- [YAML fields](spec-reference.md)

# Use secrets

Keep tokens, passwords, and API keys out of `compose.yaml` and Git. Declare them under `secrets:` so `hpc-compose` reads them from a private file or environment variable and hides them in diagnostic commands.

> **Important:** Diagnostic output (`config`, `context`, `inspect`) redacts secrets by default, **but rendered batch scripts and tracked job files contain the real values** so your job can run. Keep project directories and rendered scripts private.

## Safe 4-step setup

1. **Store the secret in a private file and ignore it in Git:**

   ```bash
   mkdir -p secrets
   printf '%s\n' "hf_your_real_token" > secrets/hf-token.txt
   chmod 600 secrets/hf-token.txt
   echo "secrets/" >> .gitignore
   ```

2. **Declare the secret at the top level of `compose.yaml`:**

   ```yaml
   secrets:
     hf_token:
       file: ./secrets/hf-token.txt   # reads file contents, trimming outer whitespace
     db_password:
       env: DB_PASSWORD               # reads from shell env, .env, or settings env_files
   ```

   Each secret must specify **exactly one** of `file:` (relative to `compose.yaml`) or `env:`.

3. **Pass it to a service via `environment:`** (add `:?message` to fail fast if the file or variable is empty):

   ```yaml
   services:
     trainer:
       image: pytorch/pytorch:2.12.1-cuda13.2-cudnn9-runtime
       environment:
         HF_TOKEN: ${hf_token:?put a token in ./secrets/hf-token.txt}
         DB_PASSWORD: ${db_password}
       command: python -m train
   ```

4. **Check offline that the secret is loaded and redacted:**

   ```bash
   hpc-compose --offline config -f compose.yaml
   ```

   You should see `<redacted>` instead of your real values:

   ```text
       environment:
         DB_PASSWORD: <redacted>
         HF_TOKEN: <redacted>
   ```

## Referencing secret env vars inside commands

How you reference `$HF_TOKEN` inside a service depends on how you write the command:

- **`script:` or single-line string `command:` (easiest):** Use `$HF_TOKEN` directly — these run inside the container shell and are not expanded on the login node (see `examples/secrets-hf-token.yaml`).
- **List (exec-form) `command:` or `entrypoint:`:** Items are expanded on the login node *before* submission. Double the dollar sign (`$$HF_TOKEN`) so the container expands the variable at runtime instead of baking a login-node value into the script:

```yaml
# Wrong (expands on login node before the job starts):
command: ["/bin/sh", "-lc", "test -n \"$HF_TOKEN\""]

# Right (passes $HF_TOKEN through to the container):
command: ["/bin/sh", "-lc", "test -n \"$$HF_TOKEN\""]
```

## Redaction

Values declared under `secrets:` are always redacted in `config`, `context`, and `inspect`, regardless of their variable name. Any other variable whose name (case-insensitively) contains one of these substrings is also redacted automatically:

```text
SECRET   TOKEN     PASSWORD   PASSWD
API_KEY  ACCESS_KEY  PRIVATE_KEY  CREDENTIAL
AUTH     COOKIE    SESSION    BEARER
```

Check where each variable came from without printing its value:

```bash
hpc-compose config -f compose.yaml --variables
hpc-compose context
```

Look for `secret` in the source column. If you genuinely need to inspect resolved values in a private terminal (never in CI logs or screen shares), pass `--show-values` to `config` or `context`. `inspect` never prints unredacted values.

<a name="secrets-at-rest"></a>

## Keeping secrets safe on disk

- **Keep scripts and job folders private:** `hpc-compose` writes generated scripts and tracked job records with owner-only permissions (`0600` — readable only by your Unix user). Still, keep projects that use secrets out of world-readable shared folders and Git repositories. See [Files and directories](files-and-directories.md) for where these files live.
- **Treat notebook URLs as passwords:** The URL printed by `hpc-compose notebook` (including `--format json`) contains a live login token. Keep it private.
- **Don't hardcode tokens in YAML:** `hpc-compose lint` flags literal secrets in `compose.yaml` with rule [`HPC017`](lint-rules.md).

## Resolution order

Secrets are resolved after process environment variables and take precedence over lower-priority defaults for their declared name. For `env:` secrets, `hpc-compose` reads the named variable from the resolved environment (process environment, `.env`, and settings `env_files`).

## Advanced: redaction, exports, and scope

### Comparing and sharing runs

- **[Comparing runs](compare-runs.md) (`diff`):** Compares the real values internally so you can see *whether* a field changed, then hides secret values in the output. In multi-run tables, labels like `<redacted 1>` group identical hidden values within that row only. Resource requests, ordinary image names, and four performance environment variables (`TP_SIZE`, `BATCH_SIZE`, `OMP_NUM_THREADS`, `LEARNING_RATE`) remain visible for comparison — use those names only for numeric performance settings.
- **[Exporting publish-safe bundles](export-results.md) (`jobs export`):** Redacts secrets both by variable name and by secret value (4+ characters for declared `secrets:`, 8+ characters for credential-named environment variables, so short login-node values like `XDG_SESSION_ID=3` or `tty` are not blanked across the bundle). Exported bundles always omit submitted launcher scripts and notebook logs (even with `--include-logs`), keeping only replay metadata and the script SHA-256 digest.
- **Inspect opt-in outputs before sharing:** Application logs, exported artifacts, and run annotations can contain arbitrary text your code printed. Review them before publishing, especially after rotating a credential.
- **Public job observations:** New tracked records omit notebook and one-off commands, and public status/stats views omit launch arguments, full config snapshots, image references, staged input URIs, and Git branch names.

### External secret managers and `/run/secrets`

`hpc-compose` currently supports local `file:` and `env:` sources only. If your organization uses HashiCorp Vault, AWS Secrets Manager, or Google Cloud Secret Manager, fetch the secret into a `chmod 600` file or shell environment variable before running `hpc-compose`, then reference it under `secrets:`. Docker Compose-style `/run/secrets/<name>` file mounts are not implemented; pass secrets through `environment:` instead.

## Related Docs

- [Files and directories](files-and-directories.md)
- [Compare runs](compare-runs.md)
- [Export results](export-results.md)
- [Start a notebook or IDE](notebook.md)
- [YAML fields](spec-reference.md#secrets)
- [Troubleshoot a run](troubleshooting.md)

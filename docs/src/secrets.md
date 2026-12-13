# Use Secrets

Reference credentials by name in your YAML. `hpc-compose` resolves their
values from files or environment variables. Diagnostic commands redact
secrets by default, but **rendered scripts and tracked files can contain
the actual values**. Keep those files private.

## Declaring secrets

Add a top-level `secrets:` block mapping a secret name to exactly one source:

```yaml
secrets:
  hf_token:
    file: ./secrets/hf.txt       # value = file contents (trimmed)
  db_password:
    env: DB_PASSWORD             # value = named environment variable
```

- `file:` reads the value from a file relative to the compose file directory.
- `env:` reads the value from the named variable in the resolved environment (process env, `.env`, or settings `env_files`).
- Each secret must set **exactly one** of `file` or `env`.

## Using secrets

Reference a secret anywhere interpolation works — most commonly in a service `environment:` block:

```yaml
services:
  trainer:
    image: pytorch/pytorch:2.12.1-cuda13.2-cudnn9-runtime
    environment:
      HF_TOKEN: ${hf_token}
      DB_PASSWORD: ${db_password}
    command: python -m train
```

The resolved value flows through the normal `environment:` render path (`--container-env=` + the launcher env array) into the container. No new mount machinery is required.

> **Important (exec-form commands and `$$` escaping):** Exec-form `command:` and `entrypoint:` list items are interpolated on the **submit host** before the script is rendered (unlike string-form `command:`, which is passed literally to `/bin/sh -lc`). If an exec-form shell snippet references an environment variable injected at runtime — such as `HF_TOKEN` — double the dollar sign (`$$HF_TOKEN`) so the submit host does not try to expand `$HF_TOKEN` from your local shell or bake a host value into the script and `config` output. See `examples/secrets-hf-token.yaml`.

## Redaction

A value resolved through `secrets:` is tagged as a secret source. By
default `config` redacts it regardless of its name.

In the output from `hpc-compose config -f compose.yaml`, the example
above shows both values hidden.

```text
    environment:
      DB_PASSWORD: <redacted>
      HF_TOKEN: <redacted>
```

Name-based redaction also still applies to any sensitive-named value, even when it was not declared as a secret. A name triggers redaction when (after upper-casing) it **contains** any of these substrings:

```text
SECRET   TOKEN     PASSWORD   PASSWD
API_KEY  ACCESS_KEY  PRIVATE_KEY  CREDENTIAL
AUTH     COOKIE    SESSION    BEARER
```

Matching is case-insensitive, so `SESSION_DIR`, `AUTH_MODE` and
`MY_API_KEY_PATH` also match. From the project directory with
`compose.yaml` selected, check the source of each variable and the
settings in use with redaction enabled.

```bash
hpc-compose config -f compose.yaml --variables
hpc-compose context
```

Look for `secret` in the source column. If you need the resolved value,
`config --show-values` or `context --show-values` reveals it. Use these
options only in a private terminal, away from logs, screen sharing and CI.
`inspect` has no `--show-values` option.

A bundle written by `hpc-compose jobs export` hides secrets by name and by value. The value of a credential-named key (the list above) is always replaced with `<redacted>`. A value is also hidden under any key, as a whole value and, from 4 characters on, inside longer text, when it was declared through `secrets:` (at any length) or when it belongs to a credential-named variable from `.env`, settings, profiles, or the process environment and is at least 8 characters long. Shorter values of credential-named variables are not hidden by value: login-node variables such as `XDG_SESSION_ID=3` or `XDG_SESSION_TYPE=tty` match the name list without holding credentials, and hiding their values would blank every `"3"` or `"tty"` in the exported spec and records.

## Secrets at rest

Redaction only governs *diagnostic* output. The rendered Slurm script and the persisted job state can carry **resolved** secret values, because the environment is materialized so the job can run. These files are written owner-only (mode `0600`); even so, keep secret-bearing compose specs, rendered scripts, and tracked state under a non-group-readable directory (for example a private cache or scratch path), and avoid committing them to shared or version-controlled locations.

Treat the URL printed by `notebook`, including its JSON output, as a
credential. Tokens can appear in the private launcher, connection
instructions, logs and older records, including those from 0.2.4.
On `main`, new tracking records omit notebook and one-off commands.
Public job observations on `main` omit launch arguments, the configuration
snapshot, image references, staged input URIs and Git branch names even
for old records. This leaves existing records and cache sidecars unchanged.
Keep the original files private.

## Comparing and sharing runs

`diff` compares the original configuration before hiding private values. You can still see which field changed. In a multi-run comparison, labels such as `<redacted 1>` group matching values **within that row only**. Resource requests, ordinary image names and selected numeric environment values remain available for comparisons. The numeric settings are positive integer `TP_SIZE`, `BATCH_SIZE` and `OMP_NUM_THREADS`, and finite nonnegative `LEARNING_RATE`. Use these names only for performance settings. Other environment values and the contents of execution commands are private.

`jobs export` omits all submitted launchers and notebook logs, even with `--include-logs`. The receipt gives the reason and retains the original script digest when recorded. A main job's exported configuration contains replay metadata, including resources, phases, dependencies and the selected numeric settings. It omits commands, other environment values, hooks and preparation instructions. This allows offline analysis after a credential has rotated. Keep your original private specification to rerun the workload.

Logs, artifacts and annotations can contain arbitrary application output. Scrubbing can only recognize known values and patterns. Inspect opt-in payloads and reports before sharing, particularly after credential rotation.

## Resolution order

Secrets are resolved after process environment variables and declared with the `secret` source. Declaring a secret is authoritative for its name; an explicit declaration overrides a same-named variable from a lower-precedence source. For `env:` sources, the named variable is read from the full resolved environment (including `.env` and settings `env_files`).

## What is not included

hpc-compose ships local `file:` and `env:` sources only. Backend integrations (HashiCorp Vault, AWS Secrets Manager, GCP Secret Manager) are intentionally deferred — they would require either shelling out to the `vault`/`gcloud` CLIs or adding a client crate, which conflicts with the project's minimal-dependency stance. You can bridge to them today by writing the fetched value into a file or exporting it as an environment variable, then referencing it through `secrets:`.

File-mount injection to `/run/secrets/<name>` (Docker Compose semantics) is also deferred; env-var injection through `environment:` covers the common case.

## Related Docs

- [Run a Notebook or IDE Session](notebook.md)
- [Wire Up CI](ci-integration.md)
- [Spec Reference](spec-reference.md)
- [Troubleshooting](troubleshooting.md)

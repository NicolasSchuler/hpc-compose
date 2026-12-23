<a name="set-up-with-an-ai-agent"></a>

# Use an AI assistant

Turn a description of your workload into a draft `compose.yaml`. You can start
in a chat without installing a skill or connecting to your cluster.

## Start in a chat

Share [llms.txt](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/llms.txt)
or its identical copy, [llm.txt](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/llm.txt).
Describe the commands you run. If your assistant can’t open links, attach a
[matching example](examples.md) or the [offline walkthrough](offline-preview.md).

> Remove credentials and private paths before sharing. If you have the CLI installed,
> include the output of `hpc-compose --version`.

Paste this prompt with your workload description.

```text
Help me plan one Slurm job with hpc-compose.
Ask which services need to be ready first.
Match your suggestions to my CLI version.
List assumptions about resources and shared storage.

Draft the YAML here. Show me how to preview it offline.
Do not run commands, edit files or connect to a cluster.
```

## Check the draft

Look for your own commands, realistic resource requests and clear startup
conditions. Check the [supported YAML fields](spec-reference.md) and
[preview the plan offline](offline-preview.md) before considering a submission.

For example, a worker that needs Redis must wait for Redis to accept
connections. Copy the [complete Redis example](example-source.md#app-redis-worker)
or [download its YAML](https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/main/examples/app-redis-worker.yaml)
to see how `readiness` and `depends_on` work together. You can use these files
without cloning the repository.

Save your reviewed draft as `compose.yaml` in a new folder. From that folder,
run this check with [hpc-compose 0.5.0 or later](installation.md).

```bash
hpc-compose --offline plan \
  -f compose.yaml --tree --quiet
```

Check the service order and readiness conditions. For the Redis example,
look for `redis [service_healthy]` under the worker. If the CLI rejects a
field, share the field name, your version and the redacted error with the
assistant. A successful plan leaves cluster access, runtime availability
and shared storage unverified.

## Use an installed agent skill

An [Agent Skills](https://agentskills.io/specification) client can inspect
a project and run local checks with your permission. If the skill is already
installed and matches your CLI, use the [agent prompt](#copy-paste-prompt).

### Match the binary and guidance

Check which CLI will run on each machine.

```bash
command -v hpc-compose
hpc-compose --version
uname -sm
```

Compare the CLI version with the skill’s `VERSION` file and `cli_version`
in the [JSON policy](agent-command-policy.json). The published manual follows
the latest build that passed the documentation checks on `main`. It can be
newer than the latest GitHub release. Check command syntax, YAML fields
and settings with your installed CLI.

```bash
hpc-compose --offline help
hpc-compose --offline schema
hpc-compose --offline schema --kind settings
```

### Install a matching release skill when available

Find your CLI version in [GitHub Releases](https://github.com/NicolasSchuler/hpc-compose/releases).
Look for the skill archive and its SHA-256 checksum. Older releases may
have shipped without the skill. If either file is missing,
use the [chat prompt](#start-in-a-chat) or `skills/hpc-compose/` from the
exact release tag.

If both files are available, open a new empty directory. These commands
download the archive and checksum, then extract the skill only if verification
succeeds.

```bash
VERSION="$(hpc-compose --version | awk '{print $2}')" &&
ARCHIVE="hpc-compose-skill-v${VERSION}.tar.gz" &&
BASE="https://github.com/NicolasSchuler/hpc-compose/releases/download/v${VERSION}" &&
curl -fLO "${BASE}/${ARCHIVE}" &&
curl -fLO "${BASE}/${ARCHIVE}.sha256" &&
shasum -a 256 -c "${ARCHIVE}.sha256" &&
tar -xzf "${ARCHIVE}"
```

Install the extracted `hpc-compose` directory in the skills folder your client
uses, then start a fresh session. Common destinations include
`$CODEX_HOME/skills/hpc-compose` or `~/.codex/skills/hpc-compose` for Codex and
`~/.claude/skills/hpc-compose` or `.claude/skills/hpc-compose` for Claude Code.

### Copy-paste prompt

The skill includes a script that looks for workload clues in your project.
The example files are available separately. If the agent cannot open the
manual, give it a [matching example](examples.md).

```text
Use $hpc-compose to review my project for one Slurm job.
Check my CLI version, execution host and matching command policy.
Use the skill’s local probe to find the commands my project runs.
Choose an hpc-compose example that fits those commands and dependencies.

Propose a separate compose.hpc.yaml and wait for my approval to write it.
Check supported fields with the installed CLI. Use offline, redacted
JSON for validation, lint, planning, inspection and script provenance.

Stop before connecting to a cluster, executing my code or submitting work.
Report what you verified, what remains unknown and the next command,
including where it runs, what it changes and what permission it needs.
```

### Authorization model

Check [command safety](agent-command-safety.md) for the exact command and
flags. A previous run, saved credentials and `--yes` grant no permission.

- `preflight` and `debug --preflight` may query Slurm, create the selected
  cache directory and write a temporary file. Authorize that write first.
- Even a read-only query with `--remote` opens SSH and may prompt for a
  one-time password. `debug --preflight --remote` requires explicit approval
  for a write on the login host. Review [remote staging](remote-submission.md)
  before a submission because syncing can delete files.
- `preflight --fs-probes` submits work and requires explicit quota approval.
  Running workload code locally, submitting a job and deleting data each
  need their own authorization.

Keep unredacted logs, debug reports, scripts, verbose plans and
`--show-values` output out of the conversation. If you request a script
file, specify a private destination and keep the contents out of the chat.

### Expected workflow

The agent should explain why it chose the example, name the files it changed
and distinguish offline checks from confirmed cluster facts. For a reviewed
`compose.hpc.yaml`, it can inspect the plan and trace generated script lines
back to the YAML without printing the script.

```bash
hpc-compose --offline plan -f compose.hpc.yaml --format json
hpc-compose --offline explain -f compose.hpc.yaml --format json
```

Ask for the next command, its effects and its required permissions before
moving beyond these checks.

### Optional read-only MCP server (`hpc-compose-mcp`)

If your editor or coding agent supports the Model Context Protocol (MCP) over
`stdio` (Claude Code, Codex, VS Code, or Antigravity), you can install the
read-only companion server. It isn’t part of the release installers, so
build it with Rust’s `cargo`. You don’t need to clone the repository;
`cargo` downloads the source itself.

```bash
cargo install --locked \
  --git https://github.com/NicolasSchuler/hpc-compose hpc-compose-mcp
```

From a source checkout, `cargo install --locked --path companions/hpc-compose-mcp`
does the same. Use the same version as your `hpc-compose` CLI. To pin the
`--git` command to the version you have installed, add
`--tag "v$(hpc-compose --version | awk '{print $2}')"`.

It offers six read-only tools: `fleet`, `status`, `stats`, `compare`, `drift`
and `events`. Two more, `log_window` and `extract`, read logs. They stay out of
`tools/list` until you enable them.

- **Read-only:** the server enforces `agent-command-policy.json` at compile and
  run time. No tool changes a job or passes `--show-values` or `--show-script`,
  and every tool is annotated with `readOnlyHint: true`.
- **Bounded:** without `remote`, `fleet` lists only jobs under `--project-root`.
  It returns 20 jobs by default and at most 50 (`limit`), with `total` and
  `truncated`. To get the next page, pass the returned `next_cursor` as `cursor`.
- **Structured:** the server speaks MCP protocol `2025-06-18` and still accepts
  `2024-11-05`. Every tool declares an `outputSchema`. A failed query returns
  `isError: true` with the reason, and invalid arguments return a JSON-RPC error.
- **No surprise logins:** `remote` queries only reuse an open SSH session
  (`--mux-only`, `ProxyCommand=false`), so they never trigger a 2FA prompt.

Example `stdio` MCP client configuration (telemetry-only default; pass
`--compose-file` if your spec is not named `compose.yaml`, or
`--archive-root <DIR>` for offline inspection of an exported bundle):

```json
{
  "mcpServers": {
    "hpc-compose": {
      "command": "hpc-compose-mcp",
      "args": [
        "serve",
        "--project-root",
        "/path/to/your/project",
        "--compose-file",
        "compose.yaml"
      ]
    }
  }
}
```

Pass `--allow-log-windows` (or `HPC_COMPOSE_MCP_ALLOW_LOGS=1`) only when you
explicitly want secret-scrubbed local/archive log windows and regex series
extraction (`log_window` and `extract` operate on local or `--archive-root`
files, not over SSH). The companion also ships an offline
`hpc-compose-mcp benchmark` subcommand that tests its **Numbers-by-Reference**
verifier (checking that every numeric claim in an AI summary traces back to a
real tool receipt without any live API key).

### Find the right documentation

Use the [published index](https://nicolasschuler.github.io/hpc-compose/llms.txt)
to pick a guide. In the manual’s **More options** menu, **View Markdown**
opens the current chapter as plain text. The index follows the
[llms.txt proposal](https://github.com/AnswerDotAI/llms-txt).

For a single download, [essential guides](https://nicolasschuler.github.io/hpc-compose/llms-ctx.txt)
cover setup, authoring and operations. The
[extended selection](https://nicolasschuler.github.io/hpc-compose/llms-ctx-full.txt)
adds the optional references. Browse [all manual chapters](https://nicolasschuler.github.io/hpc-compose/raw/SUMMARY.md)
for topics outside those selections.

## Related Docs

- [Command safety](agent-command-safety.md)
- [Commands by task](command-families.md)
- [CLI commands](cli-reference.md)
- [JSON output](json-output-stability.md)
- [Menu bar and status line](menu-bar-companion.md)

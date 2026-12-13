# Run a Notebook or IDE Session

Start JupyterLab or VS Code on a compute node and connect from your
laptop. `hpc-compose notebook` submits one Slurm job and prints a private
URL when the server is ready. The job keeps using quota after you close
the browser. Save the job ID so you can [stop the session](#managing-the-session).

## Kinds

| `--kind` | Default image | Connection |
| --- | --- | --- |
| `jupyter` (default) | `jupyter/scipy-notebook:latest` | Local URL + SSH tunnel hint; you forward the port from your laptop. |
| `vscode` | none (requires `--image`) | A `https://vscode.dev/tunnel/...` link. VS Code tunnels outbound, so no port forwarding is needed. |

## Quickstart

**Each command submits a separate one-GPU job.** Choose one server.
Check the site's account, partition, GPU limits and shared cache first.
To preview the launcher without submitting, add `--dry-run` before
running your chosen command. Keep the generated script private.

For JupyterLab, mount a writable project directory from shared storage.

```bash
hpc-compose notebook --kind jupyter --gpus 1 \
  --volume ./project:/workspace --working-dir /workspace
```

For a VS Code tunnel, set `VSCODE_IMAGE` to an image containing the
`code` CLI. Check your site's tunnel policy before starting it.

```bash
hpc-compose notebook --kind vscode --gpus 1 \
  --image "${VSCODE_IMAGE:?Set VSCODE_IMAGE to an image with the code CLI}"
```

On `main`, the first step for Jupyter on Slurm is an SSH command to run
on your laptop. Use the actual host names, port and job ID from your
terminal. On 0.2.4 the text output is shorter and shows a URL and tunnel
hint. The following is example output from `main`.

```text
Notebook ready
  1. Open SSH tunnel (from your laptop):
     ssh -N -o ControlMaster=auto -o ControlPath=~/.ssh/cm-%r@%h:%p -o ControlPersist=10m -L 8888:gpu07:8888 login01
  2. Open in browser:
     http://127.0.0.1:8888/lab?token=<generated>
  The ControlMaster options reuse one authenticated connection, so a login node that requires an OTP/2FA only prompts on the first connection within ControlPersist.

  Status: hpc-compose status -f '/path/hpc-compose-notebook-jupyter.yaml' --job-id 123456
  Stop:   hpc-compose cancel -f '/path/hpc-compose-notebook-jupyter.yaml' --job-id 123456
```

On `main`, the `Status` and `Stop` commands carry `--job-id`, so they
target this session even after another submission. If the hint contains
`<compute-node>`, look up the actual node with `status` before opening
the tunnel. For `--local` or VS Code, open the printed URL directly.
`--format json` reports `url`, `tunnel_hint`, `compute_node`, `login_host`,
`job_id` and `next_commands`. Treat the URL as a credential in both formats.

The printed command already carries the SSH connection-multiplexing options (the
same ones `reach` and `pull` emit), so a login node that requires
an OTP/2FA prompts only on the first connection of your session.

### Login nodes that require an OTP / 2FA

If your login node demands a one-time password on every SSH session, keep SSH
connection multiplexing enabled so you authenticate **once** and every later
tunnel (and `rsync`/`scp`) reuses the master connection. The printed Jupyter
tunnel command already includes these options; the equivalent persistent
`~/.ssh/config` form is:

```text
# ~/.ssh/config
Host <login-node>
    ControlMaster auto
    ControlPath ~/.ssh/cm-%r@%h:%p
    ControlPersist 10m
```

For a manual connection, replace `<login-node>` above with your SSH alias.
Set `LOGIN_NODE` to that alias and `COMPUTE_NODE` to the host running
your notebook. Authenticate once to start the master.

```sh
ssh -fN "${LOGIN_NODE:?Set LOGIN_NODE to your login host}"
```

Open the forward on your laptop. This assumes port 8888 at both ends.
Press Ctrl-C to close the tunnel. The job continues running.

```sh
ssh -N -L "8888:${COMPUTE_NODE:?Set COMPUTE_NODE}:8888" \
  "${LOGIN_NODE:?Set LOGIN_NODE}"
```

For a notebook launched with `up` from your own `compose.yaml`, use
`reach` where the tracked files are available. The [Jupyter example](example-source.md#jupyter)
names the service `notebook` and checks a log message, so pass the port
explicitly. This prints the tunnel command without starting it.

```sh
hpc-compose reach notebook -f compose.yaml --port 8888
```

Run the printed SSH command on your laptop. On `main`, if you
[submitted remotely](remote-submission.md) with `login_host` configured,
you can also open the tunnel from your laptop in the original project.
This contacts the login node over SSH. Press Ctrl-C to close the tunnel.

```sh
hpc-compose reach notebook -f compose.yaml --remote --port 8888 --open
```

## Local mode

`--local` executes the server on the current host through the same local
supervisor as `dev`. Use a Linux workstation where you may run workloads.
The printed URL points at `127.0.0.1` directly.

```bash
hpc-compose notebook --kind jupyter --local --volume ./src:/workspace
```

Local mode requires a Linux host with Pyxis-compatible Enroot tooling or Apptainer, like the rest of the local-development command layer.

## Managing the session

Use the job ID in the submission summary. Set `NOTEBOOK_ID` to that ID
and run these commands from the original directory. For VS Code, change
the file argument to `hpc-compose-notebook-vscode.yaml`. Use the same
profile as the launch.

```bash
hpc-compose status -f hpc-compose-notebook-jupyter.yaml \
  --job-id "${NOTEBOOK_ID:?Set NOTEBOOK_ID to your job ID}"
```

If the server is slow to start, follow its log in a private terminal.
It can contain the access URL.

```bash
hpc-compose logs -f hpc-compose-notebook-jupyter.yaml \
  --job-id "${NOTEBOOK_ID:?Set NOTEBOOK_ID to your job ID}" --follow
```

**Stop the notebook and release its allocation.** Check the ID first.
An explicit ID can skip confirmation. Save your work and any logs you
need. On 0.2.4 `cancel` removes the logs and tracked state. On `main`
it keeps them. Unsaved session state is lost in either case.

```bash
hpc-compose cancel -f hpc-compose-notebook-jupyter.yaml \
  --job-id "${NOTEBOOK_ID:?Set NOTEBOOK_ID to your job ID}"
```

By default `notebook` detaches after printing the URL (the job keeps running). Pass `--follow` to stream logs in the foreground instead; it uses line mode so the connection steps stay in the terminal scrollback, and it repeats a one-line `notebook: <url>` reminder before the log stream starts.

## Promote a Notebook to Batch

After prototyping interactively, convert a tracked notebook session plus an
`.ipynb` into a normal batch compose spec:

```bash
hpc-compose notebook promote notebooks/train.ipynb \
  --requirements requirements.txt \
  --param SEED=1 \
  --output train-batch.yaml
```

`notebook promote` is a static authoring command. It reads the latest tracked
notebook session from `.hpc-compose/latest-notebook.json` by default, writes a
compose file, and does not submit, contact Slurm, SSH, run preflight/prepare, or
execute Papermill. The promoted service runs `python -m papermill` against the
notebook, and `--param NAME=DEFAULT` exposes Papermill parameters through
compose interpolation such as `${NAME:-DEFAULT}`.

Dependencies should be declared explicitly. Pass `--requirements
requirements.txt` or repeated `--prepare-command` flags to render package setup
under `x-runtime.prepare.commands`; this keeps slower-changing dependencies in
the prepared runtime image instead of hiding them in interactive notebook cells.
Promotion scans the notebook for obvious `%pip install`, `!pip install`,
`conda install`, or `mamba install` cells and warns when it finds them.

Existing notebook records may not contain a full submit-time config snapshot.
When that metadata is missing, promotion reconstructs the spec from persisted
record fields plus explicit overrides such as `--image`, `--volume`, and
`--working-dir`, then prints a warning so you can inspect the generated YAML
before launching it.

## Security

The printed Jupyter URL includes an access token. Anyone who can reach the
server and has that URL can use the session. Keep it out of shared logs,
screenshots and issue reports. Supplying your own `--token` can expose it
in shell history and process listings.

For VS Code, `code tunnel` performs GitHub device-flow authentication the first time; `--accept-server-license-terms` is passed automatically.

## Authoring notes

- **Images and users.** `jupyter/scipy-notebook` runs as the non-root `jovyan` user. Bind-mounted host directories must be writable by that user (typically uid 1000). Use `--working-dir` to point at your mounted workspace and adjust ownership on the host if needed.
- **VS Code images.** There is no universal default `code` image; supply one with `--image` that contains the VS Code CLI.
- **Readiness.** `hpc-compose` waits for a log pattern (`/lab?token=` for Jupyter, `vscode.dev/tunnel/` for VS Code) before printing the URL. Use `--timeout` (default `10m`) to bound the wait; first-run image pulls happen during `prepare`, before the readiness clock starts.
- **Declarative counterpart.** The separate `examples/jupyter.yaml` file
  uses a placeholder token. Set `JUPYTER_TOKEN` to a fresh private value
  and `CACHE_DIR` to shared storage before submitting it with `up`.

## Related Docs

- [Use Secrets](secrets.md)
- [Development Workflow](development-workflow.md)
- [Examples](examples.md)
- [CLI Reference](cli-reference.md)

# Start a notebook or IDE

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

Run these commands on your cluster login node (if you want to launch a notebook from your laptop, put a notebook service in `compose.yaml` and submit with `up --remote`, then connect with `reach --remote` below).

Check your site's account, partition, GPU limits, and shared cache first. Add `--dry-run` to preview the generated launcher without submitting.

**CPU-only JupyterLab** (good for exploring data without waiting in a GPU queue):

```bash
hpc-compose notebook --kind jupyter --cpus-per-task 2 --mem 8G \
  --volume ./project:/workspace --working-dir /workspace
```

**GPU JupyterLab** (submits a one-GPU job):

```bash
hpc-compose notebook --kind jupyter --gpus 1 \
  --volume ./project:/workspace --working-dir /workspace
```

**VS Code tunnel** (replace `myrepo/vscode-dev:latest` with an image containing the `code` CLI; check your site's tunnel policy first):

```bash
hpc-compose notebook --kind vscode --gpus 1 \
  --image myrepo/vscode-dev:latest
```

For Jupyter on Slurm, `notebook` prints two things: an **SSH tunnel command** (`ssh -L`, which forwards a local port on your laptop through the login node to the compute node where Jupyter is listening) and the local browser URL. It also saves a generated compose file (`hpc-compose-notebook-jupyter.yaml`, or `hpc-compose-notebook-vscode.yaml` for VS Code) so follow-up commands know how to find your session:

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

The `Status` and `Stop` commands carry `--job-id`, so they
target this session even after another submission. If the hint contains
`<compute-node>`, look up the actual node with `status` before opening
the tunnel. For `--local` or VS Code, open the printed URL directly.
`--format json` reports `url`, `tunnel_hint`, `compute_node`, `login_host`,
`job_id` and `next_commands`. Treat the URL as a credential in both formats.

The printed tunnel command reuses one SSH connection, so a login node that
asks for a one-time password asks only once. See
[If your login node asks for a one-time password](remote-submission.md#one-time-password)
to set this up for all your SSH commands.

### Notebooks started from your own `compose.yaml`

For a notebook service you launched with `up`, ask `reach` for the tunnel
command. The [Jupyter example](example-source.md#jupyter) names the service
`notebook` and checks a log message rather than a port, so pass the port.
This prints the command without opening the tunnel.

```sh
hpc-compose reach notebook -f compose.yaml --port 8888
```

Run the printed SSH command on your laptop. If you
[submitted remotely](remote-submission.md) with `login_host` configured,
you can open the tunnel directly from your laptop project. Press Ctrl-C to
close the tunnel. The job keeps running.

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

Local mode needs a Linux host with [Enroot](glossary.md#enroot) or
Apptainer installed, like the other local development commands.

## Managing the session

Run these commands from the same folder where you started the notebook, replacing `123456` with your printed job ID (for VS Code, use `hpc-compose-notebook-vscode.yaml` instead of `hpc-compose-notebook-jupyter.yaml`):

```bash
hpc-compose status -f hpc-compose-notebook-jupyter.yaml --job-id 123456
```

If the server is slow to start, follow its log in a private terminal (it can contain the access URL):

```bash
hpc-compose logs -f hpc-compose-notebook-jupyter.yaml --job-id 123456 --follow
```

**Stop the notebook and free its compute node.** Save your work first; unsaved notebook state is lost. `cancel` stops the job while keeping its logs ([`cancel` or `down`?](runbook.md#cancel-or-down)):

```bash
hpc-compose cancel -f hpc-compose-notebook-jupyter.yaml --job-id 123456
```

By default `notebook` returns after printing the URL, and the job keeps
running. Add `--follow` to keep streaming the server log in your terminal
instead. It repeats the URL in a `notebook: <url>` line before the log starts.

<a name="promote-a-notebook-to-batch"></a>

## Turn a notebook into a batch job

When your notebook works, turn it into a normal `compose.yaml` that runs it
non-interactively from top to bottom using
[Papermill](https://papermill.readthedocs.io/) (a tool that executes Jupyter
notebooks as batch scripts with parameters).

```bash
hpc-compose notebook promote notebooks/train.ipynb \
  --requirements requirements.txt \
  --param SEED=1 \
  --output train-batch.yaml
```

- **What it reads.** The latest notebook session in this folder
  (`.hpc-compose/latest-notebook.json`) and the `.ipynb` file.
- **What it writes.** One compose file, `train-batch.yaml`. It submits
  nothing and contacts neither Slurm nor SSH.
- **Packages.** Pass `--requirements requirements.txt` or repeat
  `--prepare-command`. They are installed once into the image, under
  `prepare.commands`. Promotion warns about `%pip install`,
  `!pip install`, `conda install` or `mamba install` cells, because those
  would reinstall packages on every run.
- **Parameters.** Each `--param NAME=DEFAULT` becomes a variable you can
  set at submit time, for example `SEED=2 hpc-compose up -f train-batch.yaml`.
- **Older sessions.** If the session record lacks some settings,
  promotion rebuilds them from what it has plus `--image`, `--volume` and
  `--working-dir`, and prints a warning. Read the generated file before
  submitting it.

Then check and submit it like any other job.

```bash
hpc-compose validate -f train-batch.yaml
```

## Keep the session private

- **The Jupyter URL is a password.** It contains an access token. Anyone
  who can reach the server with that URL can use your session. Keep it out
  of shared logs, screenshots and issue reports.
- **Avoid `--token` on the command line.** A token you type there can end
  up in shell history and process listings. Let hpc-compose generate one.
- **VS Code asks you to sign in once.** The first `code tunnel` run asks
  you to log in with GitHub. hpc-compose accepts the VS Code server license
  for you.

## Tips

- **File permissions.** `jupyter/scipy-notebook` runs as the user `jovyan`
  (usually user ID 1000), not as you. Mounted folders must be writable by
  that user. Use `--working-dir` to start in your mounted folder.
- **VS Code image.** There is no default image with the VS Code `code`
  command. Pass one with `--image`.
- **Waiting for the URL.** hpc-compose waits until the server log shows its
  URL (`/lab?token=` for Jupyter, `vscode.dev/tunnel/` for VS Code). It gives
  up after `--timeout` (default `10m`). Image downloads happen before this
  clock starts.
- **Declarative version.** `examples/jupyter.yaml` describes the same kind
  of server as a compose file. Set `JUPYTER_TOKEN` to a fresh private value
  and `CACHE_DIR` to shared storage before submitting it with `up`.

## Related Docs

- [Use secrets](secrets.md)
- [Work interactively](interactive.md)
- [Submit remotely](remote-submission.md)
- [Develop locally](development-workflow.md)
- [Choose an example](examples.md)
- [CLI commands](cli-reference.md)

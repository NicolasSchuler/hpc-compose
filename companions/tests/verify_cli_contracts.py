"""Exercise the compiled CLI, companions and Swift decoder without a cluster."""

import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[2]
COMPANIONS = ROOT / "companions"
BAR_DIR = COMPANIONS / "hpc-compose-bar"
MCP_DIR = COMPANIONS / "hpc-compose-mcp"
LOCAL_JOB = "local-1730000000-26501"
CANARY = "fixture-private-launch-data"


def binary(crate):
    target = Path(os.environ.get("CARGO_TARGET_DIR") or (crate / "target")).resolve()
    return target / "debug" / ("hpc-compose" if crate == ROOT else crate.name)


def run(project, *argv, stdin=None):
    result = subprocess.run(
        argv,
        cwd=project,
        env={"HOME": str(project), "PATH": "/usr/bin:/bin"},
        input=stdin,
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert CANARY not in result.stdout + result.stderr, argv
    assert result.returncode == 0, (argv, result.stderr)
    return result.stdout


def write_job(project, job, backend, gpu=None, canary_suffix=None, events=None):
    root = project / ".hpc-compose"
    jobs = root / "jobs"
    jobs.mkdir(parents=True, exist_ok=True)
    runtime = root / job
    runtime.mkdir()
    state = dict(backend=backend, job_status="COMPLETED", services=[],
                 job_exit_code=0, job_finished_at=1730001000)
    (runtime / "state.json").write_text(json.dumps(state))
    if events is not None:
        (runtime / "events.jsonl").write_text(
            "".join(json.dumps(event) + "\n" for event in events)
        )
    if gpu:
        host = {"schema_version": 1, "gpus": [{"name": gpu}]}
        (runtime / "host.json").write_text(json.dumps(host))
    source = project if backend == "local" else Path("/project")
    record = dict(
        schema_version=3, backend=backend, kind="main", job_id=job,
        submitted_at=1730000000, compose_file=str(source / "train.yaml"),
        submit_dir=str(source), batch_log=str(source / "batch.log"),
        script_path=str(source / "script.sh"), cache_dir=str(source / "cache"),
        service_logs={},
    )
    if backend == "local" or canary_suffix is not None:
        tag = f"{CANARY}{canary_suffix or ''}"
        if backend == "local":
            record.update(
                overlay_files=[str(source / "overlay.yaml")],
                command_override=["echo", tag],
            )
        record.update(
            config_snapshot_yaml=(
                "services:\n"
                "  app:\n"
                f"    image: /private/{tag}.sqsh\n"
                f"    command: echo {tag}\n"
                "    environment:\n"
                f"      LABEL: {tag}\n"
            ),
            provenance={
                "tool_version": "0.4.1",
                "git": {
                    "sha": "1111111" if canary_suffix == "-a" else "2222222",
                    "dirty": False,
                    "branch": f"private/{tag}",
                },
                "image_refs": {"app": f"/private/{tag}.sqsh"},
                "staged_inputs": {
                    f"hf://org/{tag}": f"sha256:{'a' * 8 if canary_suffix == '-a' else 'b' * 8}",
                },
            },
        )
    (jobs / f"{job}.json").write_text(json.dumps(record))


def mcp_calls(project, calls):
    request = "".join(
        json.dumps({"jsonrpc": "2.0", "id": index, "method": "tools/call",
                    "params": {"name": name, "arguments": arguments}}) + "\n"
        for index, (name, arguments) in enumerate(calls)
    )
    stream = run(project, binary(MCP_DIR), "serve", "--hpc-compose-bin", binary(ROOT),
                 "--project-root", project, "--archive-root", project, stdin=request)
    lines = stream.splitlines()
    assert len(lines) == len(calls)
    for index, line in enumerate(lines):
        response = json.loads(line)
        assert response["id"] == index and "error" not in response, response
        result = response["result"]
        assert not result.get("isError"), result
        content = result["structuredContent"]
        assert json.loads(result["content"][0]["text"]) == content
        yield content["data"]


def check_local_job(project):
    project.mkdir()
    write_job(
        project,
        LOCAL_JOB,
        "local",
        events=[
            {"seq": 1, "ts_unix": 1730000001, "attempt": 0, "kind": "job.started"},
            {
                "seq": 2,
                "ts_unix": 1730001000,
                "attempt": 0,
                "kind": "job.finished",
                "job_status": "COMPLETED",
                "exit_code": 0,
            },
        ],
    )
    (project / "train.yaml").write_text(
        "services:\n  app:\n    image: alpine:3.20\n    command: echo hello\n"
    )
    (project / "overlay.yaml").write_text("services:\n  app:\n    command: echo bye\n")
    (project / "compose.yaml").write_text("services:\n  unrelated:\n    image: alpine\n")
    config = project / "config"
    config.mkdir()
    (config / "config.toml").write_text(f"hpc_compose_bin = {json.dumps(str(binary(ROOT)))}\n")
    (config / "projects.toml").write_text(
        "[[projects]]\n"
        'alias = "test"\n'
        f"project_root = {json.dumps(str(project))}\n"
        'compose_file = "train.yaml"\n'
    )
    bar = [binary(BAR_DIR), "--config-dir", config, "--state-dir", project / "state"]
    snapshot = run(project, *bar, "poll", "--json", "--no-desktop-notify")
    card, = json.loads(snapshot)["jobs"]
    assert card["job_id"] == LOCAL_JOB and card["terminal"]
    assert card["rerun_file"] == str(project / "train.yaml")
    if sys.platform == "darwin" and shutil.which("swift"):
        path = project / "snapshot.json"
        path.write_text(snapshot)
        decoder = BAR_DIR / "macos/.build/debug/hpc-compose-bar-selftest"
        run(project, decoder, "--snapshot", path)
    preview = run(project, *bar, "open", "--action", "rerun", "--dry-run",
                  "--job", LOCAL_JOB, "--project-root", project,
                  "--compose-file", project / "train.yaml")
    assert shlex.split(preview) == [
        "cd", str(project), "&&", str(binary(ROOT)), "up", "--local",
        "-f", str(project / "train.yaml"), "-f", str(project / "overlay.yaml"),
        "--parent-job", LOCAL_JOB, "--relation", "rerun",
    ], preview

    calls = [
        ("status", {"job_id": LOCAL_JOB}),
        ("stats", {"job_id": LOCAL_JOB}),
        ("fleet", {}),
        ("drift", {"job_id": LOCAL_JOB}),
        ("events", {"job_id": LOCAL_JOB}),
        ("events", {"job_id": LOCAL_JOB, "since": 1}),
    ]
    status, stats, fleet, drift, events, events_since = mcp_calls(project, calls)
    assert fleet["jobs"][0]["job_id"] == LOCAL_JOB
    for command, extra_args, observed in [
        ("status", [], status),
        ("stats", ["--summary", "--by-phase"], stats),
    ]:
        raw = run(project, binary(ROOT), command, *extra_args, "--archive-root", project,
                  "--job-id", LOCAL_JOB, "--format", "json")
        raw_data = json.loads(raw)
        for data in (raw_data, observed):
            assert data["record"]["job_id"] == LOCAL_JOB
            assert {"command_override", "config_snapshot_yaml"}.isdisjoint(data["record"])
        assert "provenance" not in observed["record"]
        if command == "stats":
            assert raw_data.get("summary") == observed.get("summary")
            assert raw_data.get("phases") == observed.get("phases")

    raw_drift = json.loads(run(
        project, binary(ROOT), "diff", "--against-spec", "--archive-root", project,
        "--job-id", LOCAL_JOB, "--format", "json",
    ))
    assert raw_drift["job_id"] == LOCAL_JOB and drift["job_id"] == LOCAL_JOB
    assert [c["path"] for c in raw_drift["config_changes"]] == [c["path"] for c in drift["config_changes"]]
    assert [c["path"] for c in raw_drift["resource_changes"]] == [c["path"] for c in drift["resource_changes"]]
    assert CANARY not in json.dumps(raw_drift) and CANARY not in json.dumps(drift)
    assert any(c["path"] == "services.app" for c in drift["config_changes"]), drift
    assert all(set(c) == {"path"} for c in drift["config_changes"]), drift

    raw_events = json.loads(run(
        project, binary(ROOT), "events", "--archive-root", project,
        "--job-id", LOCAL_JOB, "--limit", "200", "--format", "json",
    ))
    assert raw_events == events
    assert [event["seq"] for event in events["events"]] == [1, 2]
    assert [event["seq"] for event in events_since["events"]] == [2]


def check_comparisons(project):
    project.mkdir()
    first = "NVIDIA A100-SXM4-80GB"
    for job, gpu in enumerate([first, "NVIDIA H100-SXM5-80GB", first, None], 5001):
        write_job(project, str(job), "slurm", gpu)
    fixtures = json.loads((MCP_DIR / "tests/fixtures/comparison_gpu_models.json").read_text())
    cases = {"changed": "5002", "equal": "5003", "missing": "5004"}
    calls = [("compare", {"job_ids": ["5001", other]}) for other in cases.values()]
    for (name, other), actual in zip(cases.items(), mcp_calls(project, calls), strict=True):
        raw = run(project, binary(ROOT), "diff", "--jobs", f"5001,{other}", "--by-phase",
                  "--format", "json", "--archive-root", project)
        assert json.loads(raw) == actual, name
        for row in actual["runs"]:
            row["compose_file"] = Path(row["compose_file"]).name
        assert actual == fixtures[name], (name, actual)

    write_job(project, "5011", "slurm", first, canary_suffix="-a")
    write_job(project, "5012", "slurm", "NVIDIA H100-SXM5-80GB", canary_suffix="-b")
    raw_canary = json.loads(run(
        project, binary(ROOT), "diff", "--jobs", "5011,5012", "--by-phase",
        "--format", "json", "--archive-root", project,
    ))
    (mcp_canary,) = mcp_calls(project, [("compare", {"job_ids": ["5011", "5012"]})])
    raw_rows = {row["path"]: row["values"] for row in raw_canary["rows"]}
    mcp_rows = {row["path"]: row["values"] for row in mcp_canary["rows"]}
    assert raw_rows["host.gpu_model"] == [first, "NVIDIA H100-SXM5-80GB"]
    assert mcp_rows["host.gpu_model"] == [first, "NVIDIA H100-SXM5-80GB"]
    assert mcp_rows["provenance.git.sha"] == ["1111111", "2222222"]
    assert not any(path.startswith("provenance.staged_inputs.") for path in mcp_rows)
    for private_path in (
        "services.app.environment.LABEL",
        "services.app.command",
        "services.app.image",
        "provenance.git.branch",
        "provenance.image_refs.app",
    ):
        assert mcp_rows[private_path] == ["<redacted>", "<redacted>"], (private_path, mcp_rows)

    benchmark = json.loads(run(project, binary(MCP_DIR), "benchmark", "--json",
                               "--hpc-compose-bin", binary(ROOT)))
    assert benchmark["all_passed"]
    assert any("doctor_phases_ok=true" in case["detail"] for case in benchmark["scenarios"])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temporary:
        base = Path(temporary).resolve()
        check_local_job(base / "local project")
        check_comparisons(base / "archive")
    print("Core CLI, Bar and MCP contracts passed")

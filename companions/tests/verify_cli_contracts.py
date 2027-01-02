"""Exercise the compiled CLI, companions and Swift decoder without a cluster."""

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPANIONS = ROOT / "companions"
BAR_DIR = COMPANIONS / "hpc-compose-bar"
MCP_DIR = COMPANIONS / "hpc-compose-mcp"
LOCAL_JOB = "local-1730000000-26501"
CANARY = "fixture-private-launch-data"
RECENT_SUBMITTED_AT = int(time.time()) - 1800


def binary(crate):
    target = Path(os.environ.get("CARGO_TARGET_DIR") or (crate / "target")).resolve()
    return target / "debug" / ("hpc-compose" if crate == ROOT else crate.name)


def run(project, *argv, stdin=None):
    env = {"HOME": str(project), "PATH": "/usr/bin:/bin"}
    tmpdir = os.environ.get("TMPDIR")
    if tmpdir:
        env["TMPDIR"] = tmpdir
    result = subprocess.run(
        argv,
        cwd=project,
        env=env,
        input=stdin,
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert CANARY not in result.stdout + result.stderr, argv
    assert result.returncode == 0, (argv, result.stderr)
    return result.stdout


def write_job(
    project,
    job,
    backend,
    gpu=None,
    canary_suffix=None,
    events=None,
    submitted_at=1730000000,
):
    root = project / ".hpc-compose"
    jobs = root / "jobs"
    jobs.mkdir(parents=True, exist_ok=True)
    runtime = root / job
    runtime.mkdir()
    state = {
        "backend": backend,
        "job_status": "COMPLETED",
        "services": [],
        "job_exit_code": 0,
        "job_finished_at": submitted_at + 1000,
    }
    (runtime / "state.json").write_text(json.dumps(state))
    if events is not None:
        (runtime / "events.jsonl").write_text(
            "".join(json.dumps(event) + "\n" for event in events)
        )
    if gpu:
        host = {"schema_version": 1, "gpus": [{"name": gpu}]}
        (runtime / "host.json").write_text(json.dumps(host))
    source = project if backend == "local" else Path("/project")
    record = {
        "schema_version": 3,
        "backend": backend,
        "kind": "main",
        "job_id": job,
        "submitted_at": submitted_at,
        "compose_file": str(source / "train.yaml"),
        "submit_dir": str(source),
        "batch_log": str(source / "batch.log"),
        "script_path": str(source / "script.sh"),
        "cache_dir": str(source / "cache"),
        "service_logs": {},
    }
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
        summary_text = result["content"][0]["text"]
        assert isinstance(summary_text, str) and summary_text.strip(), result
        assert summary_text.strip() != json.dumps(content), (
            "MCP content[0].text should be a concise summary, not duplicated JSON"
        )
        yield content["data"]


def check_local_job(project):
    project.mkdir()
    write_job(
        project,
        LOCAL_JOB,
        "local",
        submitted_at=RECENT_SUBMITTED_AT,
        events=[
            {"seq": 1, "ts_unix": RECENT_SUBMITTED_AT + 1, "attempt": 0, "kind": "job.started"},
            {
                "seq": 2,
                "ts_unix": RECENT_SUBMITTED_AT + 1000,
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
    snap_data = json.loads(snapshot)
    bar_snapshot_schema = json.loads((ROOT / "schema/bar-snapshot.schema.json").read_text())
    assert_matches_output_schema(snap_data, bar_snapshot_schema, "snapshot")
    card, = snap_data["jobs"]
    assert card["job_id"] == LOCAL_JOB and card["terminal"]
    assert card["rerun_file"] == str(project / "train.yaml")
    assert snap_data.get("pet_state") == "celebrating", snap_data.get("pet_state")
    assert card.get("cluster_label") == "local", card

    ctx_out = json.loads(
        run(project, binary(ROOT), "context", "-f", "train.yaml", "--format", "json")
    )
    expected_watch_paths = [
        ctx_out["runtime_paths"]["metadata_root"]["value"],
        ctx_out["runtime_paths"]["jobs_dir"]["value"],
    ]
    assert len(snap_data["projects"]) == 1, snap_data["projects"]
    assert snap_data["projects"][0]["watch_paths"] == expected_watch_paths, (
        snap_data["projects"][0]["watch_paths"],
        expected_watch_paths,
    )

    config_json = run(project, *bar, "config", "--json")
    config_data = json.loads(config_json)
    assert config_data["schema_version"] == 1, config_data
    assert config_data["hpc_compose_bin"] == str(binary(ROOT)), config_data
    assert config_data["poll_interval_seconds"] >= 5, config_data
    assert isinstance(config_data["keepalive_policy"], dict), config_data
    assert config_data["keepalive_policy"].get("mode") in {
        "manual",
        "while_jobs_active",
        "cap_hours",
    }, config_data
    assert isinstance(config_data["quiet_hours"], dict), config_data
    assert isinstance(config_data["notifications"], dict), config_data

    demo_bar = [binary(BAR_DIR), "--config-dir", config, "--state-dir", project / "demo-state"]
    demo_snapshot = run(project, *demo_bar, "poll", "--demo", "--json", "--no-desktop-notify")
    demo_data = json.loads(demo_snapshot)
    assert_matches_output_schema(demo_data, bar_snapshot_schema, "demo_snapshot")
    assert demo_data.get("pet_state") == "alert", demo_data.get("pet_state")
    assert all(job.get("cluster_label") for job in demo_data["jobs"]), demo_data["jobs"]
    failed_demo_jobs = [job for job in demo_data["jobs"] if job.get("post_mortem")]
    assert failed_demo_jobs, demo_data["jobs"]
    assert all(job.get("failure_headline") for job in failed_demo_jobs), failed_demo_jobs
    assert all(
        (job.get("post_mortem") or {}).get("next_command") for job in failed_demo_jobs
    ), failed_demo_jobs
    auth_demo_sessions = [
        sess for sess in demo_data["sessions"] if sess["freshness"] == "auth_required"
    ]
    assert auth_demo_sessions, demo_data["sessions"]
    assert all(sess.get("sign_in_detail") for sess in auth_demo_sessions), auth_demo_sessions

    # Pin the compact `prompt.json` digest written alongside `snapshot.json` against
    # `schema/bar-prompt.schema.json` and core `hpc-compose prompt --source bar`.
    prompt_digest_path = project / "state" / "prompt.json"
    assert prompt_digest_path.is_file(), "bar poll must write prompt.json alongside snapshot.json"
    prompt_digest = json.loads(prompt_digest_path.read_text())
    prompt_schema = json.loads((ROOT / "schema/bar-prompt.schema.json").read_text())
    for required_key in prompt_schema["required"]:
        assert required_key in prompt_digest, (required_key, prompt_digest)
    assert prompt_digest["schema_version"] == 1
    assert prompt_digest["total_jobs"] == 1
    assert len(prompt_digest["jobs"]) == 1
    assert prompt_digest["jobs"][0]["job_id"] == LOCAL_JOB
    for required_job_key in prompt_schema["$defs"]["PromptJobDigest"]["required"]:
        assert required_job_key in prompt_digest["jobs"][0], (required_job_key, prompt_digest["jobs"][0])
    prompt_out = json.loads(run(
        project, binary(ROOT), "prompt", "--source", "bar",
        "--bar-state-dir", project / "state", "--show-completed", "--format", "json",
    ))
    assert prompt_out["active"] and prompt_out["job_id"] == LOCAL_JOB
    assert prompt_out["state"] == "completed" and not prompt_out["failed"]

    if sys.platform == "darwin" and shutil.which("swift"):
        path = project / "snapshot.json"
        path.write_text(snapshot)
        demo_path = project / "demo-snapshot.json"
        demo_path.write_text(demo_snapshot)
        config_path = project / "effective-config.json"
        config_path.write_text(config_json)
        decoder = BAR_DIR / "macos/.build/debug/hpc-compose-bar-selftest"
        run(project, decoder, "--snapshot", path)
        run(project, decoder, "--snapshot", demo_path)
        run(project, decoder, "--snapshot-schema", ROOT / "schema/bar-snapshot.schema.json")
        run(project, decoder, "--effective-config", config_path)
        run(project, decoder, "--design-tokens", ROOT / "schema/design-tokens.json")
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


def assert_matches_output_schema(value, schema, path="$", root_schema=None):
    if root_schema is None:
        root_schema = schema
    if "$ref" in schema:
        ref = schema["$ref"]
        assert ref.startswith("#/$defs/"), f"unsupported $ref {ref!r} at {path}"
        target = root_schema["$defs"][ref.removeprefix("#/$defs/")]
        assert_matches_output_schema(value, target, path, root_schema)
        return
    if "anyOf" in schema:
        errors = []
        for branch in schema["anyOf"]:
            try:
                assert_matches_output_schema(value, branch, path, root_schema)
                return
            except AssertionError as exc:
                errors.append(str(exc))
        raise AssertionError(
            f"schema anyOf mismatch at {path}: {value!r} matched none of {errors}"
        )
    expected_types = schema.get("type")
    if isinstance(expected_types, str):
        expected_types = [expected_types]
    if expected_types:
        def matches(ty):
            if ty == "object":
                return isinstance(value, dict)
            if ty == "array":
                return isinstance(value, list)
            if ty == "string":
                return isinstance(value, str)
            if ty == "boolean":
                return isinstance(value, bool)
            if ty == "null":
                return value is None
            if ty == "integer":
                return isinstance(value, int) and not isinstance(value, bool)
            if ty == "number":
                return isinstance(value, (int, float)) and not isinstance(value, bool)
            return False

        assert any(matches(t) for t in expected_types), (
            f"schema type mismatch at {path}: expected {expected_types}, got {value!r}"
        )
    if "const" in schema:
        expected_const = schema["const"]
        assert type(value) is type(expected_const) and value == expected_const, (
            f"schema const mismatch at {path}: expected {expected_const!r}, got {value!r}"
        )
    if "enum" in schema:
        assert value in schema["enum"], (
            f"schema enum mismatch at {path}: {value!r} not in {schema['enum']!r}"
        )
    if "minimum" in schema and isinstance(value, (int, float)) and not isinstance(value, bool):
        assert value >= schema["minimum"], f"{path}: {value} < {schema['minimum']}"
    if "maximum" in schema and isinstance(value, (int, float)) and not isinstance(value, bool):
        assert value <= schema["maximum"], f"{path}: {value} > {schema['maximum']}"
    if "minLength" in schema and isinstance(value, str):
        assert len(value) >= schema["minLength"], (
            f"{path}: len({value!r}) < {schema['minLength']}"
        )
    if "maxItems" in schema and isinstance(value, list):
        assert len(value) <= schema["maxItems"], (
            f"{path}: len={len(value)} > {schema['maxItems']}"
        )
    if isinstance(value, dict):
        for req in schema.get("required", []):
            assert req in value, f"missing required key {req!r} at {path}: {value!r}"
        for key, prop_schema in schema.get("properties", {}).items():
            if key in value:
                assert_matches_output_schema(value[key], prop_schema, f"{path}.{key}", root_schema)
    if isinstance(value, list) and "items" in schema:
        for idx, item in enumerate(value):
            assert_matches_output_schema(item, schema["items"], f"{path}[{idx}]", root_schema)


def check_mcp_protocol_and_errors(project):
    """Pin MCP 2025-06-18/2024-11-05 negotiation, outputSchema parity, disabled-tool omission, and errors."""
    project.mkdir()
    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}},
        {"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call",
         "params": {"name": "stats", "arguments": {"window": "5..1"}}},
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call",
         "params": {"name": "status", "arguments": {"job_id": "999999"}}},
    ]
    stream = run(
        project, binary(MCP_DIR), "serve",
        "--hpc-compose-bin", binary(ROOT), "--project-root", project,
        stdin="".join(json.dumps(r) + "\n" for r in requests),
    )
    responses = [json.loads(line) for line in stream.splitlines()]
    assert len(responses) == len(requests), responses
    assert responses[0]["result"]["protocolVersion"] == "2025-06-18"
    assert responses[1]["result"]["protocolVersion"] == "2024-11-05"

    tools = responses[2]["result"]["tools"]
    names = [t["name"] for t in tools]
    assert names == ["fleet", "status", "stats", "compare", "drift", "events"], names
    for tool in tools:
        assert tool["outputSchema"]["type"] == "object", tool
        assert tool["title"], tool
        assert tool["annotations"]["openWorldHint"] is True, tool

    assert responses[3]["error"]["code"] == -32602
    assert "strictly less than" in responses[3]["error"]["message"]

    assert responses[4]["result"]["isError"] is True
    err_text = responses[4]["result"]["content"][0]["text"]
    assert "hpc_compose::" in err_text and "fleet" in err_text, err_text

    # Validate real structuredContent against advertised outputSchema for all 8 tools
    # (including consent-gated log_window & extract) and verify 2024-11-05 JSON text fallback.
    schema_proj = project / "schema-check"
    schema_proj.mkdir()
    write_job(
        schema_proj,
        LOCAL_JOB,
        "local",
        events=[{"seq": 1, "ts_unix": 1730000001, "attempt": 0, "kind": "job.started"}],
    )
    write_job(schema_proj, "5001", "slurm")
    (schema_proj / "train.yaml").write_text(
        "services:\n  app:\n    image: alpine:3.20\n    command: echo hello\n"
    )
    (schema_proj / "overlay.yaml").write_text("services:\n  app:\n    command: echo bye\n")
    logs_dir = schema_proj / ".hpc-compose" / LOCAL_JOB / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    (logs_dir / "app.log").write_text("step=1 loss=2.50\nstep=2 loss=1.25\n")

    consent_requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "fleet", "arguments": {}}},
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "status", "arguments": {"job_id": LOCAL_JOB}}},
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "stats", "arguments": {"job_id": LOCAL_JOB}}},
        {"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "compare", "arguments": {"job_ids": [LOCAL_JOB, "5001"]}}},
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "drift", "arguments": {"job_id": LOCAL_JOB}}},
        {"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": {"name": "events", "arguments": {"job_id": LOCAL_JOB}}},
        {"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": {"name": "log_window", "arguments": {"job_id": LOCAL_JOB, "service": "app"}}},
        {"jsonrpc": "2.0", "id": 10, "method": "tools/call",
         "params": {"name": "extract", "arguments": {
             "job_id": LOCAL_JOB, "service": "app", "name": "train_loss",
             "pattern": r"step=([0-9]+) loss=([0-9.]+)", "x_group": 1, "value_group": 2,
         }}},
    ]
    consent_stream = run(
        schema_proj, binary(MCP_DIR), "serve",
        "--hpc-compose-bin", binary(ROOT),
        "--project-root", schema_proj,
        "--archive-root", schema_proj,
        "--compose-file", "train.yaml",
        "--allow-log-windows",
        stdin="".join(json.dumps(r) + "\n" for r in consent_requests),
    )
    consent_resps = [json.loads(line) for line in consent_stream.splitlines()]
    assert len(consent_resps) == len(consent_requests), consent_resps
    schemas_by_name = {t["name"]: t["outputSchema"] for t in consent_resps[1]["result"]["tools"]}
    assert set(schemas_by_name) == {
        "fleet", "status", "stats", "compare", "drift", "events", "log_window", "extract"
    }
    for req, resp in zip(consent_requests[2:], consent_resps[2:], strict=True):
        tool_name = req["params"]["name"]
        result = resp["result"]
        assert not result.get("isError"), (tool_name, result)
        assert len(result["content"]) == 1, (tool_name, result["content"])
        assert_matches_output_schema(result["structuredContent"], schemas_by_name[tool_name], tool_name)
        if tool_name == "extract":
            assert "train_loss" in result["content"][0]["text"], result["content"]
            assert result["structuredContent"]["data"]["rule_name"] == "train_loss"
            assert result["structuredContent"]["data"]["value_last"] == 1.25

    # Verify 2024-11-05 client receives full serialized JSON in content.
    legacy_requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "fleet", "arguments": {}}},
    ]
    legacy_stream = run(
        schema_proj, binary(MCP_DIR), "serve",
        "--hpc-compose-bin", binary(ROOT),
        "--project-root", schema_proj,
        "--archive-root", schema_proj,
        stdin="".join(json.dumps(r) + "\n" for r in legacy_requests),
    )
    legacy_resps = [json.loads(line) for line in legacy_stream.splitlines()]
    assert legacy_resps[0]["result"]["protocolVersion"] == "2024-11-05"
    legacy_content = legacy_resps[1]["result"]["content"]
    assert len(legacy_content) == 2, legacy_content
    assert json.loads(legacy_content[1]["text"]) == legacy_resps[1]["result"]["structuredContent"]


def check_swift_design_palette_parity():
    """Verify Swift DesignPaletteHex constants in Models.swift match schema/design-tokens.json."""
    tokens = json.loads((ROOT / "schema/design-tokens.json").read_text())
    models_src = (BAR_DIR / "macos/Sources/HpcComposeBarCore/Models.swift").read_text()

    field_to_path = {
        "surfaceBase": ("neutrals", "surface_base"),
        "surfaceCard": ("neutrals", "surface_card"),
        "surfaceInset": ("neutrals", "surface_inset"),
        "borderHairline": ("neutrals", "border_hairline"),
        "borderControl": ("neutrals", "border_control"),
        "textPrimary": ("neutrals", "text_primary"),
        "textSecondary": ("neutrals", "text_secondary"),
        "textMuted": ("neutrals", "text_muted"),
        "actionFill": ("attention", "action_required", "fill"),
        "actionLabel": ("attention", "action_required", "label"),
        "actionTint": ("attention", "action_required", "banner_tint"),
        "degradedFill": ("attention", "degraded", "fill"),
        "degradedLabel": ("attention", "degraded", "label"),
        "degradedKeyline": ("attention", "degraded", "keyline"),
        "degradedTint": ("attention", "degraded", "banner_tint"),
        "healthyFill": ("attention", "healthy", "fill"),
        "healthyLabel": ("attention", "healthy", "label"),
        "healthyTint": ("attention", "healthy", "banner_tint"),
        "authGlyph": ("freshness", "auth_required", "glyph_fill"),
        "authBannerLabel": ("freshness", "auth_required", "banner_label"),
        "authTint": ("freshness", "auth_required", "banner_tint"),
    }

    for scheme in ("dark", "light"):
        match = re.search(
            rf"public static let {scheme} = DesignPaletteHex\((.*?)\n    \)",
            models_src,
            re.DOTALL,
        )
        assert match, f"missing DesignPaletteHex.{scheme} in Models.swift"
        body = match.group(1)
        parsed = {}
        for line in body.splitlines():
            m = re.match(r"\s*(\w+):\s*(0x[0-9A-Fa-f]{6}|nil),?\s*$", line)
            if m:
                val = m.group(2)
                parsed[m.group(1)] = None if val == "nil" else f"#{val[2:].upper()}"
        assert set(parsed) == set(field_to_path), (scheme, set(parsed) ^ set(field_to_path))
        for field, path in field_to_path.items():
            expected = tokens["palettes"][scheme]
            for key in path:
                expected = expected[key]
            expected_norm = None if expected is None else expected.upper()
            assert parsed[field] == expected_norm, (
                f"DesignPaletteHex.{scheme}.{field} ({parsed[field]}) != "
                f"schema/design-tokens.json palettes.{scheme}.{'.'.join(path)} ({expected_norm})"
            )


def check_bar_snapshot_schema_parity():
    """Verify Swift Models.swift enums match schema/bar-snapshot.schema.json $defs."""
    schema = json.loads((ROOT / "schema/bar-snapshot.schema.json").read_text())
    models_src = (BAR_DIR / "macos/Sources/HpcComposeBarCore/Models.swift").read_text()
    enum_names = (
        "VisualAttention",
        "Freshness",
        "PetState",
        "TransitionKind",
        "SessionTransitionKind",
        "MonitoringState",
        "ProjectPollState",
    )
    for name in enum_names:
        header = re.search(rf"^public enum {name}:[^{{]+\{{\n", models_src, re.MULTILINE)
        assert header, f"missing public enum {name} in Models.swift"
        # Extract the enum body by tracking brace depth starting at the opening `{`.
        depth = 1
        pos = header.end()
        while pos < len(models_src) and depth > 0:
            ch = models_src[pos]
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
            pos += 1
        body = models_src[header.end() : pos - 1]
        swift_values = []
        for line in body.splitlines():
            m = re.match(r'^    case\s+([A-Za-z_]\w*)(?:\s*=\s*"([^"]+)")?\s*$', line)
            if m:
                swift_values.append(m.group(2) if m.group(2) is not None else m.group(1))
        schema_values = schema["$defs"][name]["enum"]
        assert swift_values == schema_values, (
            f"Models.swift enum {name} ({swift_values}) != "
            f"schema/bar-snapshot.schema.json $defs.{name} ({schema_values})"
        )


def _parse_rust_safe_next_subcommand_spec():
    src = (BAR_DIR / "src/fetch_guard/next_command.rs").read_text()
    match = re.search(
        r"fn safe_next_subcommand_spec\b.*?match subcmd \{(.*?)\n        _ => None,",
        src,
        re.DOTALL,
    )
    assert match, "missing safe_next_subcommand_spec in fetch_guard/next_command.rs"
    arms_src = match.group(1)
    specs = {}
    arm_re = re.compile(
        r'"([a-z0-9-]+)"\s*=>\s*Some\(\(\s*&\[(.*?)\],\s*&\[(.*?)\],\s*(\d+),?\s*\)\),',
        re.DOTALL,
    )
    for arm in arm_re.finditer(arms_src):
        subcmd = arm.group(1)
        val_flags = re.findall(r'"([a-z0-9-]+)"', arm.group(2))
        bool_flags = re.findall(r'"([a-z0-9-]+)"', arm.group(3))
        max_pos = int(arm.group(4))
        specs[subcmd] = (val_flags, bool_flags, max_pos)
    assert specs, "failed to parse any arms from safe_next_subcommand_spec"
    return specs


def _parse_swift_allowed_next_subcommands():
    src = (BAR_DIR / "macos/Sources/HpcComposeBarCore/JobPresentation.swift").read_text()
    match = re.search(
        r"let allowedNextSubcommands:\s*Set<String>\s*=\s*\[(.*?)\]",
        src,
        re.DOTALL,
    )
    assert match, "missing allowedNextSubcommands in JobPresentation.swift"
    return set(re.findall(r'"([a-z0-9-]+)"', match.group(1)))


def check_safe_next_subcommand_spec_against_core_cli():
    """Verify safe_next_subcommand_spec against Swift, agent-command-policy.toml, and core CLI --help."""
    specs = _parse_rust_safe_next_subcommand_spec()
    swift_subcommands = _parse_swift_allowed_next_subcommands()
    assert set(specs) == swift_subcommands, (
        f"Rust safe_next_subcommand_spec ({sorted(specs)}) != "
        f"Swift allowedNextSubcommands ({sorted(swift_subcommands)})"
    )

    policy = tomllib.loads((ROOT / "agent-command-policy.toml").read_text())
    commands_by_path = {cmd["path"]: cmd for cmd in policy["commands"]}
    forbidden_flags = {
        "remote",
        "profile",
        "file",
        "settings-file",
        "archive-root",
        "yes",
        "html",
        "svg",
        "open",
        "receipt-svg",
        "badge",
        "export-cast",
        "tmux",
    }
    # `debug --preflight` is an intentional diagnostic check explicitly tested by fetch_guard.
    allowed_non_readonly_override_flags = {("debug", "preflight")}

    for subcmd, (val_flags, bool_flags, max_pos) in specs.items():
        cmd_policy = commands_by_path.get(subcmd)
        assert cmd_policy is not None, f"subcommand {subcmd!r} missing from agent-command-policy.toml"
        assert cmd_policy["authorization_tier"] == "automatic-read-only", (
            f"safe_next_subcommand_spec allows non-read-only subcommand {subcmd!r}: "
            f"{cmd_policy['authorization_tier']}"
        )

        # Verify no mutating, target-overriding, or tool-binary override flags are allowlisted.
        all_flags = set(val_flags) | set(bool_flags)
        assert set(val_flags).isdisjoint(bool_flags), (subcmd, val_flags, bool_flags)
        for flag in all_flags:
            assert flag not in forbidden_flags, (subcmd, flag)
            assert not flag.endswith("-bin") and not flag.endswith("-ssh-opts"), (subcmd, flag)

        for override in cmd_policy.get("overrides", []):
            tier = override.get("authorization_tier")
            if tier and tier != "automatic-read-only":
                override_flags = {f.lstrip("-") for f in override.get("flags", [])}
                if len(override_flags) == 1:
                    flag = next(iter(override_flags))
                    if flag in all_flags and (subcmd, flag) not in allowed_non_readonly_override_flags:
                        raise AssertionError(
                            f"safe_next_subcommand_spec allows {subcmd} --{flag}, "
                            f"which has policy tier {tier!r}"
                        )

        # Verify every flag exists with the exact arity (value vs boolean) in core `hpc-compose <subcmd> --help`.
        help_text = run(ROOT, binary(ROOT), subcmd, "--help")
        help_before_examples = help_text.split("\nExamples:\n", 1)[0]
        cli_value_flags = set()
        cli_bool_flags = set()
        for line in help_before_examples.splitlines():
            m = re.match(
                r"^(?:  -[A-Za-z], |      )--([a-z0-9-]+)(?: (<[^>]+>)|\[=<[^>]+>\])?\s*$",
                line,
            )
            if not m:
                continue
            name = m.group(1)
            if m.group(2) is not None:
                cli_value_flags.add(name)
            elif "[=<" not in line:
                cli_bool_flags.add(name)

        for flag in val_flags:
            assert flag in cli_value_flags, (
                f"safe_next_subcommand_spec value flag {subcmd} --{flag} not found as a "
                f"value-taking option in `hpc-compose {subcmd} --help` (found: {sorted(cli_value_flags)})"
            )
        for flag in bool_flags:
            assert flag in cli_bool_flags, (
                f"safe_next_subcommand_spec bool flag {subcmd} --{flag} not found as a "
                f"boolean option in `hpc-compose {subcmd} --help` (found: {sorted(cli_bool_flags)})"
            )
        if max_pos > 0:
            usage_line = next(
                (line for line in help_before_examples.splitlines() if line.startswith("Usage:")),
                "",
            )
            after_options = usage_line.split("[OPTIONS]", 1)[-1].strip()
            assert after_options, (
                f"safe_next_subcommand_spec allows {max_pos} positional(s) for {subcmd}, "
                f"but Usage line has none: {usage_line!r}"
            )


if __name__ == "__main__":
    check_swift_design_palette_parity()
    check_bar_snapshot_schema_parity()
    check_safe_next_subcommand_spec_against_core_cli()
    with tempfile.TemporaryDirectory() as temporary:
        base = Path(temporary).resolve()
        check_local_job(base / "local project")
        check_comparisons(base / "archive")
        check_mcp_protocol_and_errors(base / "mcp-errors")
    print("Core CLI, Bar and MCP contracts passed")

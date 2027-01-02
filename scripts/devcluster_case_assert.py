#!/usr/bin/env python3
"""Validate stable JSON contracts and aggregate reports for dev-cluster harnesses.

Pure Python 3.11+ stdlib only (plus sibling `eval_baselines` for analytic truth).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

DRILL_META: dict[str, tuple[str, str]] = {
    "load-blackout": (
        "SimGPU 250W-to-25W blackout (analytic)",
        "known answer, simgpu",
    ),
    "multinode-watchdog": (
        "1-of-2-node GPU collector outage",
        "known answer, simgpu",
    ),
    "walltime-kill": (
        "Slurm walltime TIMEOUT reconciliation",
        "live Slurm dev-cluster",
    ),
    "lifecycle-recovery": (
        "Restart + complete_on + graceful cancel",
        "live Slurm dev-cluster",
    ),
    "semantic-phases": (
        "Marker+log phases & conservation",
        "live Slurm dev-cluster",
    ),
}


class ContractError(RuntimeError):
    """Raised when a dev-cluster result does not satisfy its contract."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def _read_text_input(path_arg: str) -> str:
    if path_arg == "-":
        return sys.stdin.read()
    try:
        return Path(path_arg).read_text(encoding="utf-8")
    except OSError as error:
        raise ContractError(f"could not read input {path_arg}: {error}") from error


def load_json(path: Path | str) -> dict[str, Any]:
    path_arg = str(path)
    try:
        value = json.loads(_read_text_input(path_arg))
    except json.JSONDecodeError as error:
        raise ContractError(f"could not parse JSON result {path_arg}: {error}") from error
    require(isinstance(value, dict), "top-level JSON result must be an object")
    return value


def load_jsonl(path: Path | str) -> list[dict[str, Any]]:
    path_arg = str(path)
    rows: list[dict[str, Any]] = []
    for line in _read_text_input(path_arg).splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError as error:
            raise ContractError(f"could not parse JSONL row in {path_arg}: {error}") from error
        require(isinstance(row, dict), f"JSONL row in {path_arg} must be an object")
        rows.append(row)
    return rows


def require_job_id(job_id: str | None, actual: Any) -> str:
    require(bool(job_id), "--job-id is required for this contract")
    require(str(actual) == job_id, f"expected job_id {job_id}, got {actual!r}")
    return str(job_id)


def _write_json_report(out_path: Path, payload: dict[str, Any]) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# Core opt-in dev-cluster contracts (preemption, fs-probes, remote-*)
# ---------------------------------------------------------------------------


def check_preemption(value: dict[str, Any]) -> None:
    require(value.get("schema_version") == 1, "schema_version must be 1")
    require(value.get("mode") == "preemption", "mode must be preemption")
    require(value.get("backend") == "slurm", "backend must be slurm")
    require(value.get("ok") is True, "preemption report must have ok=true")
    require(value.get("failure_reason") is None, "preemption report has a failure reason")

    summary = value.get("preemption")
    require(isinstance(summary, dict), "preemption summary is missing")
    require(summary.get("signal") == "USR1", "synthetic signal must be USR1")
    require(summary.get("signal_target") == "step", "signal target must be step")
    attempt = summary.get("observed_attempt")
    require(isinstance(attempt, int) and attempt >= 1, "resumed attempt was not observed")
    require(summary.get("observed_is_resume") is True, "resumed state must report is_resume=true")

    phases = value.get("phases")
    require(isinstance(phases, list), "phase list is missing")
    phase_status = {
        phase.get("name"): phase.get("status") for phase in phases if isinstance(phase, dict)
    }
    for name in ("running", "signal", "requeue", "attempt_2", "terminal", "evaluate"):
        require(phase_status.get(name) == "ok", f"phase {name} did not complete successfully")

    services = value.get("services")
    require(isinstance(services, list) and bool(services), "service results are missing")
    for service in services:
        require(isinstance(service, dict), "service result must be an object")
        require(service.get("completed_successfully") is True, "service did not complete successfully")
        require(service.get("failures") == [], "service report contains failures")

    require(bool(value.get("job_id")), "preemption report is missing job_id")


def check_fs_probes(value: dict[str, Any]) -> None:
    require(value.get("schema_version") == 1, "schema_version must be 1")
    summary = value.get("summary")
    require(isinstance(summary, dict), "preflight summary is missing")
    require(summary.get("blockers") == 0, "filesystem preflight reported blockers")
    passed = value.get("passed_checks")
    require(isinstance(passed, list), "preflight passed_checks is missing")
    messages = [
        item.get("message", "")
        for item in passed
        if isinstance(item, dict) and isinstance(item.get("message"), str)
    ]
    probe_messages = [m for m in messages if "shared filesystem probe passed" in m]
    require(bool(probe_messages), "no successful shared filesystem probe was reported")
    message = "\n".join(probe_messages)
    for fragment in (
        "compute saw login write",
        "login saw compute write",
        "rename atomicity ok",
        "compute headroom",
    ):
        require(fragment in message, f"filesystem probe result is missing {fragment!r}")


def check_remote_status(value: dict[str, Any], job_id: str | None) -> None:
    require(value.get("schema_version") == 1, "schema_version must be 1")
    record = value.get("record")
    scheduler = value.get("scheduler")
    require(isinstance(record, dict), "status record is missing")
    require(isinstance(scheduler, dict), "status scheduler block is missing")
    require_job_id(job_id, record.get("job_id"))
    require(scheduler.get("state") == "COMPLETED", "remote status is not COMPLETED")


def check_remote_stats(value: dict[str, Any], job_id: str | None) -> None:
    require(value.get("schema_version") == 1, "schema_version must be 1")
    scheduler = value.get("scheduler")
    require(isinstance(scheduler, dict), "stats scheduler block is missing")
    require_job_id(job_id, value.get("job_id"))
    require(scheduler.get("state") == "COMPLETED", "remote stats is not COMPLETED")
    accounting = value.get("accounting")
    require(isinstance(accounting, dict), "remote stats accounting block is missing")
    require(accounting.get("available") is True, "remote accounting is unavailable")
    rows = accounting.get("rows")
    require(isinstance(rows, list) and bool(rows), "remote accounting contains no rows")


def check_remote_pull(value: dict[str, Any], job_id: str | None) -> None:
    require(value.get("schema_version") == 1, "schema_version must be 1")
    require_job_id(job_id, value.get("job_id"))
    files = value.get("files")
    require(isinstance(files, int) and files >= 1, f"expected files >= 1, got {files!r}")
    command = value.get("suggested_command")
    require(isinstance(command, str) and "rsync " in command, "remote pull has no rsync command")


# ---------------------------------------------------------------------------
# Local-case helpers
# ---------------------------------------------------------------------------


def check_node_failure_diagnosis(value: dict[str, Any]) -> None:
    summary = value.get("summary")
    require(isinstance(summary, dict), "debug summary is missing")
    state = summary.get("scheduler_state")
    cause = summary.get("likely_cause") or ""
    require(
        state == "NODE_FAIL" and "a node failed" in str(cause),
        f"unexpected diagnosis: state={state!r} likely_cause={cause!r}",
    )


def check_resumed_completed_status(value: dict[str, Any]) -> None:
    attempt = value.get("attempt")
    is_resume = value.get("is_resume")
    state = (value.get("scheduler") or {}).get("state")
    require(
        isinstance(attempt, int) and attempt >= 1 and is_resume is True and state == "COMPLETED",
        f"unexpected status: attempt={attempt!r} is_resume={is_resume!r} state={state!r}",
    )


# ---------------------------------------------------------------------------
# OTP ControlMaster E2E assertions
# ---------------------------------------------------------------------------


def check_otp_remote_status_unauth(value: dict[str, Any], login: str) -> None:
    require(value.get("schema_version") == 1, f"schema_version must be 1: {value}")
    sessions = value.get("sessions")
    require(isinstance(sessions, list) and len(sessions) == 1, f"expected 1 session: {value}")
    session = sessions[0]
    require(session.get("login_host") == login, f"unexpected login_host: {session}")
    require(session.get("authenticated") is False, f"expected authenticated=false: {session}")
    require(session.get("session_state") == "auth_required", f"unexpected session_state: {session}")
    require(session.get("freshness") == "auth_required", f"unexpected freshness: {session}")


def check_otp_mux_poll(value: dict[str, Any]) -> None:
    require(value.get("schema_version") == 1, f"schema_version must be 1: {value}")
    results = value.get("profile_results")
    require(isinstance(results, list) and len(results) == 1, f"expected 1 profile result: {value}")
    prof = results[0]
    require(prof.get("profile") == "otp", f"unexpected profile: {prof}")
    require(prof.get("status") == "unreachable", f"unexpected status: {prof}")
    require(prof.get("reason_kind") == "auth_required", f"unexpected reason_kind: {prof}")
    require(prof.get("freshness") == "auth_required", f"unexpected freshness: {prof}")


def check_otp_bar_unauth(value: dict[str, Any]) -> None:
    require(value.get("schema_version") == 1, f"schema_version must be 1: {value}")
    require(value.get("fleet_freshness") == "auth_required", f"unexpected fleet_freshness: {value}")
    sessions = value.get("sessions")
    require(isinstance(sessions, list) and bool(sessions), f"missing sessions: {value}")
    require(
        sessions[0].get("freshness") == "auth_required",
        f"unexpected session freshness: {sessions[0]}",
    )


def check_otp_reach(value: dict[str, Any], job_id: str, ctl_dir: str, login: str) -> None:
    require_job_id(job_id, value.get("job_id"))
    require(value.get("login_host") == login, f"unexpected login_host: {value}")
    require(value.get("remote_port") == 8080, f"unexpected remote_port: {value}")
    require(bool(value.get("compute_node")), f"expected resolved compute_node: {value}")
    ssh_cmd = str(value.get("ssh_command") or "")
    require(ctl_dir in ssh_cmd, f"expected ControlPath in ssh_command: {value}")
    require(login in ssh_cmd, f"expected login in ssh_command: {value}")


def check_otp_pull_exported(value: dict[str, Any], job_id: str) -> str:
    require_job_id(job_id, value.get("job_id"))
    require(value.get("exported") is True, f"expected exported=true: {value}")
    files = value.get("files")
    require(isinstance(files, int) and files >= 1, f"expected files >= 1: {value}")
    cmd = value.get("suggested_command")
    require(isinstance(cmd, str) and bool(cmd.strip()), f"missing suggested_command: {value}")
    return cmd


def check_otp_remote_status_auth(value: dict[str, Any]) -> None:
    sessions = value.get("sessions")
    require(isinstance(sessions, list) and bool(sessions), f"missing sessions: {value}")
    require(sessions[0].get("authenticated") is True, f"expected authenticated=true: {value}")
    require(
        sessions[0].get("session_state") == "authenticated",
        f"expected session_state=authenticated: {value}",
    )


def check_otp_events(value: dict[str, Any], job_id: str) -> None:
    require(value.get("schema_version") == 1, f"schema_version must be 1: {value}")
    require_job_id(job_id, value.get("job_id"))
    require(value.get("present") is True, f"expected present=true: {value}")
    events = value.get("events")
    require(isinstance(events, list), f"missing events list: {value}")
    kinds = [e.get("kind") for e in events if isinstance(e, dict)]
    require("job.started" in kinds and "job.finished" in kinds, f"missing lifecycle kinds: {kinds}")


def check_otp_logout(value: dict[str, Any]) -> None:
    require(value.get("schema_version") == 1, f"schema_version must be 1: {value}")
    sessions = value.get("sessions")
    require(isinstance(sessions, list) and bool(sessions), f"missing sessions: {value}")
    require(sessions[0].get("closed") is True, f"expected closed=true: {value}")


# ---------------------------------------------------------------------------
# Dev-cluster E2E assertions
# ---------------------------------------------------------------------------


def extract_job_root(value: dict[str, Any]) -> str:
    log_dir = value.get("log_dir") or ""
    require(isinstance(log_dir, str) and bool(log_dir), "status JSON missing log_dir")
    return str(Path(log_dir).parent)


def extract_debug_diagnosis(value: dict[str, Any]) -> str:
    summary = value.get("summary")
    require(isinstance(summary, dict), "debug JSON missing summary")
    return f"{summary.get('scheduler_state') or ''}\t{summary.get('likely_cause') or ''}"


def check_e2e_multi_service_dir(root: Path) -> None:
    host = load_json(root / "host.json")
    require(bool(host.get("kernel")), f"host.json missing kernel: {host}")
    require(bool(host.get("slurm_version")), f"host.json missing slurm_version: {host}")

    state = load_json(root / "state.json")
    require(state.get("job_status") == "COMPLETED", f"expected COMPLETED state.json: {state}")
    services = {svc["service_name"]: svc for svc in state.get("services", [])}
    server = services["server"]
    require(server.get("started_at") is not None, f"server missing started_at: {server}")
    require(
        server.get("ready_at") is not None and server["ready_at"] >= server["started_at"],
        f"server ready_at ({server.get('ready_at')}) < started_at ({server.get('started_at')})",
    )
    require(
        server.get("stop_reason") == "completed_trigger",
        f"expected completed_trigger stop_reason: {server}",
    )
    require(
        server.get("first_failure_exit_code") is None,
        f"unexpected server first_failure: {server}",
    )

    metrics_dir = root / "metrics"
    meta = load_json(metrics_dir / "meta.json")
    require(bool(meta.get("collectors")), f"metrics/meta.json missing collectors: {meta}")
    cpu_rows = load_jsonl(metrics_dir / "cpu.jsonl")
    require(len(cpu_rows) >= 2, f"expected >=2 cpu.jsonl samples, got {len(cpu_rows)}")
    cov_rows = load_jsonl(metrics_dir / "coverage.jsonl")
    require(len(cov_rows) >= 1, f"expected >=1 coverage.jsonl row, got {len(cov_rows)}")


def check_e2e_multi_service_summary(value: dict[str, Any]) -> None:
    summary = value.get("summary") or {}
    host = value.get("host_facts") or {}
    require(bool(host.get("kernel")), f"stats --summary missing host_facts.kernel: {host}")
    require(
        bool(host.get("slurm_version")),
        f"stats --summary missing host_facts.slurm_version: {host}",
    )
    obs = summary.get("observed_seconds")
    require(isinstance(obs, (int, float)) and obs > 0, f"expected observed_seconds > 0, got {summary}")
    cpu = summary.get("cpu_util_pct") or {}
    require(
        isinstance(cpu.get("mean"), (int, float)),
        f"expected numeric cpu_util_pct.mean, got {summary}",
    )


def extract_multinode_placement(value: dict[str, Any]) -> str:
    services = value.get("services")
    require(isinstance(services, list), f"status JSON missing services: {value}")
    nodes = {s["service_name"]: s.get("nodelist") for s in services if isinstance(s, dict)}
    return f"{nodes.get('server')} {nodes.get('client')}"


def check_e2e_multinode_coverage(rows: list[dict[str, Any]]) -> None:
    complete = [
        row
        for row in rows
        if row.get("collector") == "cpu"
        and row.get("expected_nodes") == 2
        and row.get("observed_nodes") == 2
    ]
    require(bool(complete), "no CPU sampler tick covered both nodes (coverage.jsonl)")


def check_e2e_simulated_gpu(
    stats: dict[str, Any],
    rows: list[dict[str, Any]],
    processes: list[dict[str, Any]],
) -> str:
    facts = [gpu["name"] for gpu in stats["host_facts"]["gpus"]]
    require(facts == ["hpc-compose simulated GPU"] * 2, f"host facts: {facts}")

    nodes = stats["sampler"]["gpu"]["nodes"]
    require(
        [(node["node"], node["gpu_count"]) for node in nodes] == [("node2", 2)],
        f"gpu nodes: {nodes}",
    )

    require({row["node"] for row in rows} == {"node2"}, "gpu rows from an unexpected node")
    busy = [row for row in rows if row["index"] == "0" and row["utilization_gpu"] == "85"]
    require(
        bool(busy) and all(row["memory_used_mib"] == "6144" for row in busy),
        "GPU 0 was never sampled as claimed",
    )
    require(
        all(row["utilization_gpu"] == "0" for row in rows if row["index"] == "1"),
        "GPU 1 was sampled busy",
    )
    claims = [
        row
        for row in processes
        if row["gpu_uuid"] == "GPU-SIMULATED-node2-0" and row["used_memory_mib"] == "6144"
    ]
    require(bool(claims), f"no process row for the claim on GPU 0: {processes}")

    summary = stats["summary"]
    require(summary["peak_gpu_memory_mib"] == 6144, f"peak memory mismatch: {summary}")
    require(summary["gpu_util_pct"]["max"] == 42.5, f"gpu_util_pct mismatch: {summary['gpu_util_pct']}")
    require(summary["idle_gpu_seconds"] > 0, f"idle_gpu_seconds not positive: {summary}")
    return f"idle GPU time {summary['idle_gpu_seconds']} s, peak memory {summary['peak_gpu_memory_mib']} MiB"


def check_e2e_degraded_telemetry(rows: list[dict[str, Any]], meta: dict[str, Any]) -> str:
    cpu = [row for row in rows if row.get("collector") == "cpu"]
    gaps = [
        row
        for row in cpu
        if row.get("expected_nodes") == 2
        and row.get("observed_nodes") == 1
        and row.get("degraded") is True
        and row.get("reason") == "sampler_timeout"
    ]
    require(bool(gaps), "coverage.jsonl has no tick with 1 of 2 nodes and reason sampler_timeout")
    require(
        any(row.get("observed_nodes") == 2 for row in cpu),
        "coverage.jsonl has no complete tick; the sampler never saw both nodes",
    )
    collectors = {c["name"]: c for c in meta["collectors"]}
    coverage = collectors["cpu"].get("coverage") or {}
    require(
        coverage.get("degraded") is True and bool(coverage.get("degraded_ticks")),
        f"meta.json does not keep the run marked as degraded: {coverage}",
    )

    def incomplete(row: dict[str, Any]) -> bool:
        expected = row.get("expected_nodes") or 0
        observed = row.get("observed_nodes") or 0
        scope_unknown = row.get("scope", "unknown") == "unknown"
        return (
            row.get("degraded") is True
            or observed == 0
            or observed < expected
            or (scope_unknown and expected > 1)
        )

    recovered = not any(incomplete(row) for row in cpu[-3:])
    return "TELEMETRY GAPS" if recovered else "TELEMETRY DEGRADED"


def check_e2e_bundle_verify(
    export_doc: dict[str, Any],
    verify_doc: dict[str, Any],
    job_id: str,
) -> None:
    verify = verify_doc["verify"]
    receipt = export_doc["export"]["receipt"]
    require(
        receipt["primary_job_id"] == job_id and receipt["replay_verified"] is True,
        f"unexpected receipt: {receipt}",
    )
    require(
        verify["verified"] is True and verify["jobs_replayed"] == [job_id],
        f"unexpected verify summary: {verify}",
    )
    require(
        verify["files_verified"] == export_doc["export"]["file_count"],
        f"files_verified {verify['files_verified']} != file_count {export_doc['export']['file_count']}",
    )
    require(
        verify["redaction"]["hostnames_pseudonymized"] == 2,
        f"expected 2 pseudonymized hostnames: {verify['redaction']}",
    )


def check_e2e_bundle_replay(live_doc: dict[str, Any], replay_doc: dict[str, Any]) -> str:
    live = live_doc["summary"]
    replay = replay_doc["summary"]
    require(live == replay, f"live {live} != replayed {replay}")
    require(
        replay["uncovered_seconds"] > 0 and replay["coverage_ratio"] < 1,
        f"expected degraded replay summary: {replay}",
    )
    total = replay["observed_seconds"] + replay["uncovered_seconds"]
    return f"coverage {replay['coverage_ratio']}, {replay['uncovered_seconds']} s uncovered of {total} s"


# ---------------------------------------------------------------------------
# Evaluation drill assertions & aggregation
# ---------------------------------------------------------------------------


def drill_write_failure(out_path: Path, rep: int, job_id: str, reason: str) -> None:
    payload = {
        "rep": rep,
        "passed": False,
        "job_id": job_id or None,
        "error": reason,
    }
    _write_json_report(out_path, payload)


def drill_analytic_truth(manual_csv: Path, schedule_txt: Path, out_path: Path) -> None:
    scripts_dir = str(Path(__file__).resolve().parent)
    if scripts_dir not in sys.path:
        sys.path.insert(0, scripts_dir)
    import eval_baselines

    samples = eval_baselines.load_nvidia_smi_csv(manual_csv, naive_tz=dt.UTC)
    require(bool(samples), "manual.csv produced no samples")
    t_start, t_claim_end, t_end = (
        float(x) for x in schedule_txt.read_text(encoding="utf-8").split()
    )
    first_ts = min(s.ts for s in samples)
    last_ts = max(s.ts for s in samples)
    devices = sorted({(s.node, s.device_id) for s in samples})
    require(bool(devices), "manual.csv had no devices")
    active_truth = eval_baselines.analytic_truth(
        first_ts, last_ts, [(min(first_ts, t_start), t_claim_end)], gpu_count=1
    )
    idle_gpu_count = max(0, len(devices) - 1)
    idle_truth = (
        eval_baselines.analytic_truth(first_ts, last_ts, [], gpu_count=idle_gpu_count)
        if idle_gpu_count
        else {"energy_j": 0.0, "idle_gpu_s": 0.0}
    )
    total_energy_j = round(active_truth["energy_j"] + idle_truth["energy_j"], 2)
    truth = {
        "window_start_s": first_ts,
        "window_end_s": last_ts,
        "claim_end_s": t_claim_end,
        "schedule_end_s": t_end,
        "gpu_count": len(devices),
        "energy_j": total_energy_j,
        "energy_wh": round(total_energy_j / 3600.0, 4),
        "idle_gpu_s": round(active_truth["idle_gpu_s"] + idle_truth["idle_gpu_s"], 2),
    }
    _write_json_report(out_path, truth)


def _finalize_drill_record(out_path: Path, record: dict[str, Any], errors: list[str]) -> int:
    if errors:
        record["errors"] = errors
    _write_json_report(out_path, record)
    if errors:
        for msg in errors:
            print(msg, file=sys.stderr)
        return 1
    return 0


def drill_check_load_blackout(
    compare_path: Path,
    compare_manual_path: Path,
    *,
    rep: int,
    job_id: str,
    out_path: Path,
) -> int:
    data = load_json(compare_path)
    mdata = load_json(compare_manual_path)

    hpc = data["hpc_compose"]
    naive_jsonl = data["manual_naive"]
    gap_jsonl = data["manual_gap_aware"]
    manual_naive = mdata["manual_naive"]
    manual_gap = mdata["manual_gap_aware"]
    truth = mdata["truth"]

    cov = hpc.get("gpu_coverage") or {}
    basis = hpc.get("gpu_energy_basis") or ""
    outage_excluded = "outage_excluded" in basis
    truth_e = float(truth["energy_j"])
    manual_naive_e = float(manual_naive["energy_j"])
    manual_gap_e = float(manual_gap["energy_j"])
    hpc_e = float(hpc["energy_j"]) if hpc.get("energy_j") is not None else None
    hpc_uncovered = float(hpc["uncovered_s"]) if hpc.get("uncovered_s") is not None else None
    hpc_cov_ratio = float(hpc["coverage_ratio"]) if hpc.get("coverage_ratio") is not None else None

    errors: list[str] = []
    if cov.get("degraded") is not True:
        errors.append(f"expected degraded gpu coverage: {cov}")
    if not ((hpc_uncovered or 0.0) > 0.0):
        errors.append(f"expected uncovered_s > 0: {hpc}")
    if not outage_excluded:
        errors.append(f"expected outage_excluded in gpu_energy_basis: {basis}")
    if hpc_e is None:
        errors.append(f"expected numeric hpc energy_j: {hpc}")
    if not (gap_jsonl["gap_count"] >= 1 and gap_jsonl["degraded"] is True):
        errors.append(f"expected gpu.jsonl blackout gap: {gap_jsonl}")
    if not (naive_jsonl["energy_j"] > gap_jsonl["energy_j"]):
        errors.append(
            f"expected naive bridging > gap-excluded on gpu.jsonl: naive={naive_jsonl} gap={gap_jsonl}"
        )
    if hpc_e is not None and not (naive_jsonl["energy_j"] > hpc_e):
        errors.append(
            f"expected naive bridging > outage-excluded hpc energy: naive={naive_jsonl} hpc={hpc}"
        )
    if not (
        manual_gap["gap_count"] >= 1
        and manual_gap["uncovered_s"] > 0
        and manual_gap["degraded"] is True
    ):
        errors.append(f"manual.csv logger must experience blackout: {manual_gap}")
    if not (manual_naive_e > manual_gap_e):
        errors.append(
            f"expected manual.csv naive > gap-excluded: naive={manual_naive} gap={manual_gap}"
        )
    if hpc_e is not None and not (manual_naive_e > hpc_e):
        errors.append(f"expected manual.csv naive > hpc energy: naive={manual_naive} hpc={hpc}")
    if hpc_e is not None and not (hpc_e <= truth_e + 450.0):
        errors.append(
            f"expected hpc energy <= truth + 450 J (lower-bound soundness): hpc={hpc_e} truth={truth_e}"
        )
    if not (abs(manual_naive_e - truth_e) > 100.0):
        errors.append(
            f"expected manual.csv naive to diverge >100 J from truth: naive={manual_naive} truth={truth}"
        )
    if not (manual_naive["uncovered_s"] == 0.0 and manual_naive["degraded"] is False):
        errors.append(f"naive baseline should not disclose outage: {manual_naive}")

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "truth_energy_j": round(truth_e, 2),
        "manual_naive_energy_j": round(manual_naive_e, 2),
        "manual_naive_error_j": round(manual_naive_e - truth_e, 2),
        "manual_gap_aware_energy_j": round(manual_gap_e, 2),
        "hpc_energy_j": round(hpc_e, 2) if hpc_e is not None else None,
        "hpc_uncovered_s": round(hpc_uncovered, 2) if hpc_uncovered is not None else None,
        "hpc_coverage_ratio": round(hpc_cov_ratio, 4) if hpc_cov_ratio is not None else None,
        "outage_excluded": outage_excluded,
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_check_multinode_watchdog(
    stats_path: Path,
    *,
    rep: int,
    job_id: str,
    out_path: Path,
) -> int:
    stats = load_json(stats_path)
    collectors = (stats.get("sampler") or {}).get("collectors") or []
    gpu = next((c.get("coverage") for c in collectors if c.get("name") == "gpu"), None)
    wd = stats.get("watchdog")
    obs = (wd.get("observations") or []) if isinstance(wd, dict) else []
    gpu_idle_warns = [
        o for o in obs if o.get("resource") == "gpu" and o.get("status") == "warning"
    ]

    expected_nodes = gpu.get("expected_nodes") if isinstance(gpu, dict) else None
    observed_nodes = gpu.get("observed_nodes") if isinstance(gpu, dict) else None
    degraded = bool(gpu.get("degraded")) if isinstance(gpu, dict) else False

    errors: list[str] = []
    if gpu is None:
        errors.append(f"missing gpu collector coverage: {collectors}")
    else:
        if expected_nodes != 2:
            errors.append(f"expected 2 nodes: {gpu}")
        if not (observed_nodes is not None and observed_nodes < 2 and degraded is True):
            errors.append(f"expected degraded partial coverage: {gpu}")
    if not isinstance(wd, dict):
        errors.append(f"missing watchdog snapshot: {stats}")
    else:
        if wd.get("enabled") is not True:
            errors.append(f"expected watchdog enabled: {wd}")
        if wd.get("status") == "warning":
            errors.append(f"watchdog status must not be warning on partial coverage: {wd}")
    if gpu_idle_warns:
        errors.append(
            f"watchdog must suppress allocation-wide GPU idle alert on partial coverage: {obs}"
        )

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "expected_nodes": expected_nodes,
        "observed_nodes": observed_nodes,
        "degraded": degraded,
        "gpu_idle_warnings": len(gpu_idle_warns),
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_check_walltime_kill(
    status_path: Path,
    *,
    rep: int,
    job_id: str,
    out_path: Path,
) -> int:
    st = load_json(status_path)
    sched = st.get("scheduler") or {}
    scheduler_state = sched.get("state")
    services = st.get("services") or []
    stale_active = sum(1 for s in services if s.get("status") in ("running", "ready"))
    ver = st.get("verification") or {}
    checks = ver.get("checks") or []
    svr_checks = [c for c in checks if c.get("id") == "scheduler-vs-runtime"]
    errs = [
        c
        for c in svr_checks
        if c.get("status") == "failed" or c.get("severity") == "error"
    ]

    errors: list[str] = []
    if scheduler_state != "TIMEOUT":
        errors.append(f"expected TIMEOUT scheduler state: {sched}")
    if sched.get("failed") is not True:
        errors.append(f"expected scheduler.failed == True: {sched}")
    if not services:
        errors.append("missing service status entries")
    if stale_active != 0:
        errors.append(f"dead service stuck in active state: {services}")
    if not checks:
        errors.append(f"expected non-empty verification checks: {ver}")
    if not svr_checks:
        errors.append(f"missing scheduler-vs-runtime verification check: {checks}")
    if errs:
        errors.append(f"unexpected scheduler-vs-runtime error after TIMEOUT: {errs}")

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "scheduler_state": scheduler_state,
        "stale_active_services": stale_active,
        "verification_errors": len(errs),
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_check_lifecycle_recovery(
    ps_path: Path,
    *,
    rep: int,
    job_id: str,
    graceful_job_id: str,
    manifest_ok: bool,
    partial_ok: bool,
    status_ok: bool,
    salvaged_bytes: int,
    out_path: Path,
) -> int:
    ps = load_json(ps_path)
    by_name = {s["service_name"]: s for s in ps.get("services") or []}
    drv = by_name.get("driver") or {}
    srv = by_name.get("server") or {}
    driver_restart_count = drv.get("restart_count")
    server_restart_count = srv.get("restart_count")
    server_stop_reason = srv.get("stop_reason")

    errors: list[str] = []
    if driver_restart_count != 1:
        errors.append(f"expected driver restart_count == 1: {drv}")
    if server_restart_count != 0:
        errors.append(f"expected server restart_count == 0: {srv}")
    if server_stop_reason != "completed_trigger":
        errors.append(f"expected server stop_reason == completed_trigger: {srv}")
    if not manifest_ok:
        errors.append("cancel --graceful did not write artifacts/manifest.json")
    if not partial_ok or salvaged_bytes <= 0:
        errors.append(
            f"cancel --graceful did not salvage non-empty partial.txt (bytes={salvaged_bytes})"
        )
    if not status_ok:
        errors.append("cancel --graceful did not preserve tracked metadata")

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "graceful_job_id": graceful_job_id,
        "driver_restart_count": driver_restart_count,
        "server_restart_count": server_restart_count,
        "server_stop_reason": server_stop_reason,
        "salvaged_bytes": salvaged_bytes,
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_check_semantic_phases(
    events_path: Path,
    stats_path: Path,
    *,
    rep: int,
    job_id: str,
    out_path: Path,
) -> int:
    events_doc = load_json(events_path)
    stats_doc = load_json(stats_path)

    events = events_doc.get("events") or []
    entered = [
        e.get("phase") for e in events if e.get("kind") == "phase.entered" and e.get("phase")
    ]
    phases = stats_doc.get("phases") or {}
    cons = phases.get("conservation") or {}
    conserved = bool(cons.get("conserved_within_tolerance"))
    tot_wh = cons.get("gpu_energy_wh_total")
    if tot_wh is not None:
        attributed_wh = (
            float(cons.get("main_track_gpu_energy_wh") or 0.0)
            + float(cons.get("unattributed_gpu_energy_wh") or 0.0)
            + float(cons.get("withheld_sub_interval_gpu_energy_wh") or 0.0)
            + float(cons.get("partial_coverage_residual_gpu_energy_wh") or 0.0)
        )
        conservation_diff_j = round((float(tot_wh) - attributed_wh) * 3600.0, 4)
    else:
        conservation_diff_j = 0.0
    conservation_tolerance_j = 5.0

    errors: list[str] = []
    if "warmup" not in entered or "eval" not in entered:
        errors.append(f"expected warmup and eval in phase.entered: {events}")
    if phases.get("source") != "declared":
        errors.append(f"expected declared phases source: {phases}")
    if not conserved:
        errors.append(f"conservation check failed: {cons}")

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "entered_phases": entered,
        "conserved_within_tolerance": conserved,
        "conservation_diff_j": conservation_diff_j,
        "conservation_tolerance_j": conservation_tolerance_j,
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_aggregate_report(
    host_dir: Path,
    out_path: Path,
    *,
    tool_version: str,
    timestamp_utc: str,
    reps: int,
    selected_drills: Sequence[str],
) -> dict[str, Any]:
    drills_out: list[dict[str, Any]] = []
    all_passed = True
    for drill_id in selected_drills:
        scenario, tier = DRILL_META[drill_id]
        rep_rows: list[dict[str, Any]] = []
        for rep in range(1, reps + 1):
            rep_file = host_dir / drill_id / f"rep-{rep}" / "rep_result.json"
            if rep_file.is_file():
                row = json.loads(rep_file.read_text(encoding="utf-8"))
            else:
                row = {
                    "rep": rep,
                    "passed": False,
                    "job_id": None,
                    "error": "missing repetition output",
                }
            rep_rows.append(row)
        passed_reps = sum(1 for r in rep_rows if r.get("passed") is True)
        if passed_reps != reps:
            all_passed = False
        drills_out.append(
            {
                "id": drill_id,
                "scenario": scenario,
                "tier": tier,
                "passed_reps": passed_reps,
                "total_reps": reps,
                "repetitions": rep_rows,
            }
        )

    report: dict[str, Any] = {
        "tool_version": tool_version,
        "timestamp_utc": timestamp_utc,
        "reps": reps,
        "all_passed": all_passed,
        "drills": drills_out,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.parent / f".{out_path.name}.tmp.{os.getpid()}"
    tmp_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp_path, out_path)
    return report


# ---------------------------------------------------------------------------
# CLI dispatch
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="contract", required=True)

    # Original opt-in case contracts
    for name in ("preemption", "fs-probes", "remote-status", "remote-stats", "remote-pull"):
        p = sub.add_parser(name)
        p.add_argument("path")
        p.add_argument("--job-id")

    # Local-case helpers
    jf = sub.add_parser("json-field")
    jf.add_argument("path")
    jf.add_argument("field")

    sub.add_parser("node-failure-diagnosis").add_argument("path")
    sub.add_parser("resumed-completed-status").add_argument("path")

    # OTP E2E contracts
    p = sub.add_parser("otp-remote-status-unauth")
    p.add_argument("path")
    p.add_argument("--login", required=True)

    sub.add_parser("otp-mux-poll").add_argument("path")
    sub.add_parser("otp-bar-unauth").add_argument("path")

    p = sub.add_parser("otp-reach")
    p.add_argument("path")
    p.add_argument("--job-id", required=True)
    p.add_argument("--ctl-dir", required=True)
    p.add_argument("--login", required=True)

    p = sub.add_parser("otp-pull-exported")
    p.add_argument("path")
    p.add_argument("--job-id", required=True)

    sub.add_parser("otp-remote-status-auth").add_argument("path")

    p = sub.add_parser("otp-events")
    p.add_argument("path")
    p.add_argument("--job-id", required=True)

    sub.add_parser("otp-logout").add_argument("path")

    # Dev-cluster E2E contracts
    sub.add_parser("job-root").add_argument("path")
    sub.add_parser("debug-diagnosis").add_argument("path")
    sub.add_parser("validate-cluster-warnings").add_argument("path")
    sub.add_parser("e2e-multi-service-dir").add_argument("root", type=Path)
    sub.add_parser("e2e-multi-service-summary").add_argument("path")
    sub.add_parser("e2e-multinode-placement").add_argument("path")
    sub.add_parser("e2e-multinode-coverage").add_argument("path")

    p = sub.add_parser("e2e-simulated-gpu")
    p.add_argument("--stats", type=Path, required=True)
    p.add_argument("--gpu-jsonl", type=Path, required=True)
    p.add_argument("--gpu-processes", type=Path, required=True)

    p = sub.add_parser("e2e-degraded-telemetry")
    p.add_argument("--coverage", type=Path, required=True)
    p.add_argument("--meta", type=Path, required=True)

    p = sub.add_parser("e2e-bundle-verify")
    p.add_argument("--export", type=Path, required=True)
    p.add_argument("--verify", type=Path, required=True)
    p.add_argument("--job-id", required=True)

    p = sub.add_parser("e2e-bundle-replay")
    p.add_argument("--live", type=Path, required=True)
    p.add_argument("--replay", type=Path, required=True)

    # Evaluation drill subcommands
    p = sub.add_parser("drill-write-failure")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--job-id", default="")
    p.add_argument("--reason", required=True)

    p = sub.add_parser("drill-analytic-truth")
    p.add_argument("--manual-csv", type=Path, required=True)
    p.add_argument("--schedule", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)

    p = sub.add_parser("drill-load-blackout")
    p.add_argument("--compare", type=Path, required=True)
    p.add_argument("--compare-manual", type=Path, required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--out", type=Path, required=True)

    p = sub.add_parser("drill-multinode-watchdog")
    p.add_argument("--stats", type=Path, required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--out", type=Path, required=True)

    p = sub.add_parser("drill-walltime-kill")
    p.add_argument("--status", type=Path, required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--out", type=Path, required=True)

    p = sub.add_parser("drill-lifecycle-recovery")
    p.add_argument("--ps", type=Path, required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--graceful-job-id", required=True)
    p.add_argument("--manifest-ok", type=int, required=True)
    p.add_argument("--partial-ok", type=int, required=True)
    p.add_argument("--status-ok", type=int, required=True)
    p.add_argument("--salvaged-bytes", type=int, required=True)
    p.add_argument("--out", type=Path, required=True)

    p = sub.add_parser("drill-semantic-phases")
    p.add_argument("--events", type=Path, required=True)
    p.add_argument("--stats", type=Path, required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--out", type=Path, required=True)

    p = sub.add_parser("drill-aggregate")
    p.add_argument("--host-dir", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--tool-version", required=True)
    p.add_argument("--timestamp-utc", required=True)
    p.add_argument("--reps", type=int, required=True)
    p.add_argument("--drills", nargs="+", required=True, choices=sorted(DRILL_META))

    return parser


def _dispatch(args: argparse.Namespace) -> int:
    cmd = args.contract

    if cmd == "preemption":
        check_preemption(load_json(args.path))
    elif cmd == "fs-probes":
        check_fs_probes(load_json(args.path))
    elif cmd == "remote-status":
        check_remote_status(load_json(args.path), args.job_id)
    elif cmd == "remote-stats":
        check_remote_stats(load_json(args.path), args.job_id)
    elif cmd == "remote-pull":
        check_remote_pull(load_json(args.path), args.job_id)
    elif cmd == "json-field":
        doc = load_json(args.path)
        require(args.field in doc, f"missing field {args.field!r}")
        print(doc[args.field])
    elif cmd == "node-failure-diagnosis":
        check_node_failure_diagnosis(load_json(args.path))
    elif cmd == "resumed-completed-status":
        check_resumed_completed_status(load_json(args.path))
    elif cmd == "otp-remote-status-unauth":
        check_otp_remote_status_unauth(load_json(args.path), args.login)
    elif cmd == "otp-mux-poll":
        check_otp_mux_poll(load_json(args.path))
    elif cmd == "otp-bar-unauth":
        check_otp_bar_unauth(load_json(args.path))
    elif cmd == "otp-reach":
        check_otp_reach(load_json(args.path), args.job_id, args.ctl_dir, args.login)
    elif cmd == "otp-pull-exported":
        print(check_otp_pull_exported(load_json(args.path), args.job_id))
    elif cmd == "otp-remote-status-auth":
        check_otp_remote_status_auth(load_json(args.path))
    elif cmd == "otp-events":
        check_otp_events(load_json(args.path), args.job_id)
    elif cmd == "otp-logout":
        check_otp_logout(load_json(args.path))
    elif cmd == "job-root":
        print(extract_job_root(load_json(args.path)))
    elif cmd == "debug-diagnosis":
        print(extract_debug_diagnosis(load_json(args.path)))
    elif cmd == "validate-cluster-warnings":
        for warning in load_json(args.path).get("cluster_warnings", []):
            print(warning)
    elif cmd == "e2e-multi-service-dir":
        check_e2e_multi_service_dir(args.root)
        print("3a-ok")
    elif cmd == "e2e-multi-service-summary":
        check_e2e_multi_service_summary(load_json(args.path))
    elif cmd == "e2e-multinode-placement":
        print(extract_multinode_placement(load_json(args.path)))
    elif cmd == "e2e-multinode-coverage":
        check_e2e_multinode_coverage(load_jsonl(args.path))
    elif cmd == "e2e-simulated-gpu":
        print(
            check_e2e_simulated_gpu(
                load_json(args.stats),
                load_jsonl(args.gpu_jsonl),
                load_jsonl(args.gpu_processes),
            )
        )
    elif cmd == "e2e-degraded-telemetry":
        print(check_e2e_degraded_telemetry(load_jsonl(args.coverage), load_json(args.meta)))
    elif cmd == "e2e-bundle-verify":
        check_e2e_bundle_verify(load_json(args.export), load_json(args.verify), args.job_id)
    elif cmd == "e2e-bundle-replay":
        print(check_e2e_bundle_replay(load_json(args.live), load_json(args.replay)))
    elif cmd == "drill-write-failure":
        drill_write_failure(args.out, args.rep, args.job_id, args.reason)
    elif cmd == "drill-analytic-truth":
        drill_analytic_truth(args.manual_csv, args.schedule, args.out)
    elif cmd == "drill-load-blackout":
        return drill_check_load_blackout(
            args.compare, args.compare_manual, rep=args.rep, job_id=args.job_id, out_path=args.out
        )
    elif cmd == "drill-multinode-watchdog":
        return drill_check_multinode_watchdog(
            args.stats, rep=args.rep, job_id=args.job_id, out_path=args.out
        )
    elif cmd == "drill-walltime-kill":
        return drill_check_walltime_kill(
            args.status, rep=args.rep, job_id=args.job_id, out_path=args.out
        )
    elif cmd == "drill-lifecycle-recovery":
        return drill_check_lifecycle_recovery(
            args.ps,
            rep=args.rep,
            job_id=args.job_id,
            graceful_job_id=args.graceful_job_id,
            manifest_ok=args.manifest_ok == 1,
            partial_ok=args.partial_ok == 1,
            status_ok=args.status_ok == 1,
            salvaged_bytes=args.salvaged_bytes,
            out_path=args.out,
        )
    elif cmd == "drill-semantic-phases":
        return drill_check_semantic_phases(
            args.events, args.stats, rep=args.rep, job_id=args.job_id, out_path=args.out
        )
    elif cmd == "drill-aggregate":
        drill_aggregate_report(
            args.host_dir,
            args.out,
            tool_version=args.tool_version,
            timestamp_utc=args.timestamp_utc,
            reps=args.reps,
            selected_drills=args.drills,
        )
    else:
        raise ContractError(f"unknown subcommand: {cmd}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return _dispatch(args)
    except ContractError as error:
        print(f"{args.contract} contract failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Opt-in local case, remote-reads, and OTP ControlMaster JSON contract checks."""

from __future__ import annotations

from typing import Any

from .common import require, require_job_id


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

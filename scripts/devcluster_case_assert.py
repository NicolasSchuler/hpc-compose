#!/usr/bin/env python3
"""Validate stable JSON contracts and aggregate reports for dev-cluster harnesses.

Pure Python 3.11+ stdlib only (plus sibling `eval_baselines` for analytic truth).
Delegates contract checks to `scripts/lib/devcluster_assertions/` while preserving
the exact CLI interface, subcommands, and exit codes.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from lib.devcluster_assertions import (  # noqa: E402  # standalone scripts directory added to sys.path above
    DRILL_META,
    ContractError,
    check_e2e_bundle_replay,
    check_e2e_bundle_verify,
    check_e2e_degraded_telemetry,
    check_e2e_multi_service_dir,
    check_e2e_multi_service_summary,
    check_e2e_multinode_coverage,
    check_e2e_simulated_gpu,
    check_fs_probes,
    check_node_failure_diagnosis,
    check_otp_bar_unauth,
    check_otp_events,
    check_otp_logout,
    check_otp_mux_poll,
    check_otp_pull_exported,
    check_otp_reach,
    check_otp_remote_status_auth,
    check_otp_remote_status_unauth,
    check_preemption,
    check_remote_pull,
    check_remote_stats,
    check_remote_status,
    check_resumed_completed_status,
    drill_aggregate_report,
    drill_analytic_truth,
    drill_check_lifecycle_recovery,
    drill_check_load_blackout,
    drill_check_multinode_watchdog,
    drill_check_semantic_phases,
    drill_check_walltime_kill,
    drill_write_failure,
    extract_debug_diagnosis,
    extract_job_root,
    extract_multinode_placement,
    load_json,
    load_jsonl,
    require,
    require_job_id,
)


def _add_case_and_otp_parsers(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    for name in ("preemption", "fs-probes", "remote-status", "remote-stats", "remote-pull"):
        p = sub.add_parser(name)
        p.add_argument("path")
        p.add_argument("--job-id")

    jf = sub.add_parser("json-field")
    jf.add_argument("path")
    jf.add_argument("field")

    sub.add_parser("node-failure-diagnosis").add_argument("path")
    sub.add_parser("resumed-completed-status").add_argument("path")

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


def _add_e2e_parsers(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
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


def _add_drill_parsers(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="contract", required=True)
    _add_case_and_otp_parsers(sub)
    _add_e2e_parsers(sub)
    _add_drill_parsers(sub)
    return parser


def _dispatch_case_or_otp(args: argparse.Namespace) -> bool:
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
    else:
        return False
    return True


def _dispatch_e2e(args: argparse.Namespace) -> bool:
    cmd = args.contract
    if cmd == "job-root":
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
    else:
        return False
    return True


def _dispatch_drill(args: argparse.Namespace) -> int | None:
    cmd = args.contract
    if cmd == "drill-write-failure":
        drill_write_failure(args.out, args.rep, args.job_id, args.reason)
        return 0
    if cmd == "drill-analytic-truth":
        drill_analytic_truth(args.manual_csv, args.schedule, args.out)
        return 0
    if cmd == "drill-load-blackout":
        return drill_check_load_blackout(
            args.compare, args.compare_manual, rep=args.rep, job_id=args.job_id, out_path=args.out
        )
    if cmd == "drill-multinode-watchdog":
        return drill_check_multinode_watchdog(
            args.stats, rep=args.rep, job_id=args.job_id, out_path=args.out
        )
    if cmd == "drill-walltime-kill":
        return drill_check_walltime_kill(
            args.status, rep=args.rep, job_id=args.job_id, out_path=args.out
        )
    if cmd == "drill-lifecycle-recovery":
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
    if cmd == "drill-semantic-phases":
        return drill_check_semantic_phases(
            args.events, args.stats, rep=args.rep, job_id=args.job_id, out_path=args.out
        )
    if cmd == "drill-aggregate":
        drill_aggregate_report(
            args.host_dir,
            args.out,
            tool_version=args.tool_version,
            timestamp_utc=args.timestamp_utc,
            reps=args.reps,
            selected_drills=args.drills,
        )
        return 0
    return None


def _dispatch(args: argparse.Namespace) -> int:
    if _dispatch_case_or_otp(args) or _dispatch_e2e(args):
        return 0
    drill_rc = _dispatch_drill(args)
    if drill_rc is not None:
        return drill_rc
    raise ContractError(f"unknown subcommand: {args.contract}")


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return _dispatch(args)
    except ContractError as error:
        print(f"{args.contract} contract failed: {error}", file=sys.stderr)
        return 1


__all__ = [
    "DRILL_META",
    "ContractError",
    "build_parser",
    "check_e2e_bundle_replay",
    "check_e2e_bundle_verify",
    "check_e2e_degraded_telemetry",
    "check_e2e_multi_service_dir",
    "check_e2e_multi_service_summary",
    "check_e2e_multinode_coverage",
    "check_e2e_simulated_gpu",
    "check_fs_probes",
    "check_node_failure_diagnosis",
    "check_otp_bar_unauth",
    "check_otp_events",
    "check_otp_logout",
    "check_otp_mux_poll",
    "check_otp_pull_exported",
    "check_otp_reach",
    "check_otp_remote_status_auth",
    "check_otp_remote_status_unauth",
    "check_preemption",
    "check_remote_pull",
    "check_remote_stats",
    "check_remote_status",
    "check_resumed_completed_status",
    "drill_aggregate_report",
    "drill_analytic_truth",
    "drill_check_lifecycle_recovery",
    "drill_check_load_blackout",
    "drill_check_multinode_watchdog",
    "drill_check_semantic_phases",
    "drill_check_walltime_kill",
    "drill_write_failure",
    "extract_debug_diagnosis",
    "extract_job_root",
    "extract_multinode_placement",
    "load_json",
    "load_jsonl",
    "main",
    "require",
    "require_job_id",
]


if __name__ == "__main__":
    raise SystemExit(main())

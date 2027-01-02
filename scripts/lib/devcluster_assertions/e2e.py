"""Dev-cluster E2E suite JSON and JSONL contract assertions."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .common import load_json, load_jsonl, require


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

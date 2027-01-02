#!/usr/bin/env python3
"""External Workflow Run RO-Crate 0.5 validator & live redaction/tamper/drift auditor.

Pure Python 3.11+ stdlib only.

Subcommands:
  validate-ro-crate   Validates `ro-crate-metadata.json`, on-disk file hashes, and `SHA256SUMS`.
  canary-audit        Exercises real `hpc-compose jobs export`, `--verify`, and `diff --against-spec`
                      across 15 in-policy canaries, 2 documented boundaries, 1-byte tamper, and
                      single-field spec drift (`slurm.time`).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

LEAK_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "raw_gpu_uuid",
        re.compile(r"GPU-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"),
    ),
    (
        "raw_linux_home",
        re.compile(r"/home/(?!researcher\b|user\b|ubuntu\b|hpc\b|runner\b)[a-z][a-z0-9._-]{1,31}"),
    ),
    (
        "raw_macos_home",
        re.compile(r"/Users/(?!researcher\b|user\b)[A-Za-z][A-Za-z0-9._-]{1,31}"),
    ),
    (
        "raw_lab_workstation",
        re.compile(r"\b(?:[a-z][0-9]{2}pc[0-9]+|[a-z]{2,4}-ws-[0-9]+)\b"),
    ),
)
LEAK_SKIP_SUFFIXES = frozenset({".png", ".pdf", ".gz", ".tar", ".sshsig"})


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_sha256sums(path: Path) -> dict[str, str]:
    digests: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        if len(parts) != 2:
            continue
        digest, rel = parts[0].strip().lower(), parts[1].strip().removeprefix("./")
        digests[rel] = digest
    return digests


def validate_ro_crate_bundle(bundle_dir: Path) -> dict[str, Any]:
    """Validates Workflow Run RO-Crate 0.5 JSON-LD structure and verifies on-disk SHA-256 digests."""
    errors: list[str] = []
    warnings: list[str] = []
    ro_crate_path = bundle_dir / "ro-crate-metadata.json"
    checksums_path = bundle_dir / "SHA256SUMS"

    if not ro_crate_path.is_file():
        return {"valid": False, "errors": [f"missing {ro_crate_path}"], "warnings": [], "entity_count": 0}

    try:
        doc = json.loads(ro_crate_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return {"valid": False, "errors": [f"invalid JSON: {exc}"], "warnings": [], "entity_count": 0}

    ctx = doc.get("@context")
    ctx_items = ctx if isinstance(ctx, list) else [ctx]
    if not any(isinstance(c, str) and "w3id.org/ro/crate/1.1/context" in c for c in ctx_items):
        errors.append("@context missing RO-Crate 1.1 context URI")
    if not any(
        isinstance(c, str) and "w3id.org/ro/terms/workflow-run" in c
        or (isinstance(c, dict) and any("w3id.org/ro/terms/workflow-run" in str(v) for v in c.values()))
        for c in ctx_items
    ):
        warnings.append("@context missing explicit workflow-run terms context")

    graph = doc.get("@graph")
    if not isinstance(graph, list) or not graph:
        errors.append("@graph must be a non-empty list")
        graph = []

    by_id: dict[str, dict[str, Any]] = {}
    for item in graph:
        if isinstance(item, dict) and isinstance(item.get("@id"), str):
            by_id[item["@id"]] = item

    def _types(entity: dict[str, Any]) -> set[str]:
        raw = entity.get("@type")
        if isinstance(raw, str):
            return {raw}
        if isinstance(raw, list):
            return {str(t) for t in raw}
        return set()

    descriptor = by_id.get("ro-crate-metadata.json")
    if descriptor is None:
        errors.append("missing ro-crate-metadata.json descriptor entity in @graph")
    else:
        if "CreativeWork" not in _types(descriptor):
            errors.append("descriptor @type must include CreativeWork")
        about = descriptor.get("about")
        if not (isinstance(about, dict) and about.get("@id") == "./"):
            errors.append("descriptor must point 'about' -> {'@id': './'}")

    root_ds = by_id.get("./")
    if root_ds is None:
        errors.append("missing root './' Dataset entity in @graph")
    else:
        if "Dataset" not in _types(root_ds):
            errors.append("root './' @type must include Dataset")
        for req_field in ("name", "description", "datePublished", "license"):
            if not root_ds.get(req_field):
                errors.append(f"root './' missing required RO-Crate field '{req_field}'")
        conforms = root_ds.get("conformsTo")
        conforms_list = conforms if isinstance(conforms, list) else ([conforms] if conforms else [])
        conforms_ids = [c.get("@id", "") for c in conforms_list if isinstance(c, dict)]
        if not any("w3id.org/ro/wfrun/process/0.5" in cid for cid in conforms_ids):
            errors.append("root './' conformsTo missing Process Run Crate 0.5 profile URI")

    create_actions = [e for e in by_id.values() if "CreateAction" in _types(e)]
    if not create_actions:
        errors.append("@graph missing CreateAction entity")
    else:
        for action in create_actions:
            if not action.get("actionStatus"):
                errors.append(f"CreateAction {action.get('@id')} missing actionStatus")
            res = action.get("result")
            if not isinstance(res, list):
                errors.append(f"CreateAction {action.get('@id')} missing result array")
            elif len(res) == 0:
                warnings.append(f"CreateAction {action.get('@id')} has an empty result list")

    check_actions = [e for e in by_id.values() if "CheckAction" in _types(e)]
    if not check_actions:
        warnings.append("@graph has no CheckAction verification entity")

    checksums: dict[str, str] = {}
    if checksums_path.is_file():
        checksums = parse_sha256sums(checksums_path)
        expected_rc_sha = checksums.get("ro-crate-metadata.json")
        actual_rc_sha = _sha256_file(ro_crate_path)
        if expected_rc_sha is None:
            errors.append("ro-crate-metadata.json not listed in SHA256SUMS")
        elif expected_rc_sha != actual_rc_sha:
            errors.append("ro-crate-metadata.json SHA-256 does not match SHA256SUMS")
    else:
        errors.append("missing SHA256SUMS in bundle directory")

    checked_files = 0
    verified_hashes = 0
    for ent_id, ent in by_id.items():
        if "File" not in _types(ent):
            continue
        if ent_id.startswith(("#", "http://", "https://")):
            continue
        rel = ent_id.removeprefix("./")
        bundle_root = bundle_dir.resolve()
        disk_path = (bundle_dir / rel).resolve()
        if not disk_path.is_relative_to(bundle_root):
            errors.append(f"File entity '{ent_id}' escapes bundle directory")
            continue
        if not disk_path.is_file():
            errors.append(f"File entity '{ent_id}' missing on disk")
            continue
        checked_files += 1
        actual_sha = _sha256_file(disk_path)
        if checksums:
            expected_sha = checksums.get(rel)
            if expected_sha is None:
                errors.append(f"File entity '{ent_id}' missing from SHA256SUMS")
            elif expected_sha != actual_sha:
                errors.append(f"File entity '{ent_id}' SHA-256 mismatch against SHA256SUMS")
            else:
                verified_hashes += 1
        entity_sha = ent.get("sha256")
        if isinstance(entity_sha, str) and entity_sha.strip() and entity_sha.strip().lower() != actual_sha:
            errors.append(f"File entity '{ent_id}' sha256 property does not match on-disk bytes")

    return {
        "valid": len(errors) == 0,
        "bundle_dir": str(bundle_dir),
        "entity_count": len(by_id),
        "create_action_count": len(create_actions),
        "check_action_count": len(check_actions),
        "file_entities_checked": checked_files,
        "file_hashes_verified": verified_hashes,
        "errors": errors,
        "warnings": warnings,
    }


def run_canary_and_tamper_audit(hpc_compose_bin: Path) -> dict[str, Any]:
    """Runs 15 in-policy canaries + 2 documented boundaries + 1-byte tamper + spec-drift audit."""
    if not hpc_compose_bin.is_file() and len(hpc_compose_bin.parts) == 1:
        located = shutil.which(str(hpc_compose_bin))
        if located:
            hpc_compose_bin = Path(located)
    hpc_compose_bin = hpc_compose_bin.resolve()
    if not hpc_compose_bin.is_file():
        raise FileNotFoundError(f"hpc-compose binary not found: {hpc_compose_bin}")

    in_policy_canaries: list[tuple[str, str]] = [
        ("hf_token", "hf_CanaryTokenSecretValue1234567890"),
        ("openai_key", "sk-proj-CanaryOpenAIKeyValue9876543210"),
        ("github_pat", "ghp_CanaryGitHubPersonalAccessToken12345"),
        ("aws_key", "AKIAIOSFODNN7CANARY1"),
        ("bearer_token", "CanaryJwtBearerTokenPayload99999"),
        ("url_credential", "CanaryUrlPass99Secret"),
        ("cli_api_key_flag", "CanaryCliFlagSecret42Token"),
        ("password_env", "SuperSecretDbPasswordCanary42!"),
        ("mail_user_directive", "canary.researcher@internal.kit.edu"),
        ("declared_secret_long", "DeclaredLongSecretCanaryValue777"),
        ("hostname_fqdn", "secret-gpu-node-99.internal.kit.edu"),
        ("slurm_account", "canary_billing_acct_42"),
        ("slurm_partition", "canary_private_gpu_part"),
        ("gpu_uuid", "GPU-11112222-3333-4444-5555-666677778888"),
        ("home_path", "/home/canary_researcher_user/private_project"),
    ]
    short_env_boundary = "x9z1"  # 4 chars (< MIN_NAME_MATCHED_SECRET_VALUE_LEN = 8)
    artifact_binary_boundary = "UNREDACTED_OPT_IN_ARTIFACT_CANARY_99"

    with tempfile.TemporaryDirectory(prefix="benchmark-canary-audit-") as tmp:
        root = Path(tmp).resolve()
        fake_home = root / "home" / "canary_researcher_user"
        project = fake_home / "private_project"
        project.mkdir(parents=True, exist_ok=True)
        in_policy_canaries = [
            (cid, str(project) if cid == "home_path" else token)
            for cid, token in in_policy_canaries
        ]

        compose_yaml = (
            'version: "2"\n'
            "name: canary-audit\n"
            "runtime:\n"
            "  backend: host\n"
            "slurm:\n"
            "  job_name: canary-audit\n"
            "  account: canary_billing_acct_42\n"
            "  partition: canary_private_gpu_part\n"
            "  time: 00:05:00\n"
            "  cache_dir: /var/cache/hpc-compose\n"
            "  metrics:\n"
            "    enabled: true\n"
            "    interval: 5s\n"
            "    collectors: [gpu]\n"
            "secrets:\n"
            "  long_sec:\n"
            "    env: DECLARED_LONG_SEC\n"
            "services:\n"
            "  worker:\n"
            "    image: python:3.11-slim\n"
            "    environment:\n"
            "      DB_PASSWORD: SuperSecretDbPasswordCanary42!\n"
            "      API_TOKEN_SHORT: x9z1\n"
            "      HF_TOKEN: hf_CanaryTokenSecretValue1234567890\n"
            "      OPENAI_API_KEY: sk-proj-CanaryOpenAIKeyValue9876543210\n"
            "      GITHUB_TOKEN: ghp_CanaryGitHubPersonalAccessToken12345\n"
            "      AWS_ACCESS_KEY_ID: AKIAIOSFODNN7CANARY1\n"
            "      AUTH_HEADER: Bearer CanaryJwtBearerTokenPayload99999\n"
            "      GIT_URL: https://alice:CanaryUrlPass99Secret@git.internal/repo.git\n"
            "    script: |\n"
            "      echo --api-key=CanaryCliFlagSecret42Token\n"
        )
        compose_path = project / "compose.yaml"
        compose_path.write_text(compose_yaml, encoding="utf-8")

        jobs_dir = project / ".hpc-compose" / "jobs"
        job_dir = project / ".hpc-compose" / "9001"
        metrics_dir = job_dir / "metrics"
        artifacts_dir = job_dir / "artifacts"
        logs_dir = job_dir / "logs"
        for d in (jobs_dir, metrics_dir, artifacts_dir / "payload", logs_dir):
            d.mkdir(parents=True, exist_ok=True)

        fake_sbatch = (
            "#!/usr/bin/env bash\n"
            "#SBATCH --account=canary_billing_acct_42\n"
            "#SBATCH --partition=canary_private_gpu_part\n"
            "#SBATCH --mail-user=canary.researcher@internal.kit.edu\n"
            f"# home={project}\n"
            "echo hf_CanaryTokenSecretValue1234567890\n"
            "echo DeclaredLongSecretCanaryValue777\n"
            "echo --api-key=CanaryCliFlagSecret42Token\n"
            "echo x9z1\n"
        )
        sbatch_path = jobs_dir / "9001.sbatch"
        sbatch_path.write_text(fake_sbatch, encoding="utf-8")
        sbatch_sha = _sha256_file(sbatch_path)

        service_log = logs_dir / "worker.log"
        service_log.write_text(
            "host=secret-gpu-node-99.internal.kit.edu\n"
            "token=hf_CanaryTokenSecretValue1234567890\n"
            "openai=sk-proj-CanaryOpenAIKeyValue9876543210\n"
            "gh=ghp_CanaryGitHubPersonalAccessToken12345\n"
            "aws=AKIAIOSFODNN7CANARY1\n"
            "auth=Bearer CanaryJwtBearerTokenPayload99999\n"
            "url=https://alice:CanaryUrlPass99Secret@git.internal/repo.git\n"
            "cli=--api-key=CanaryCliFlagSecret42Token\n"
            "pw=SuperSecretDbPasswordCanary42!\n"
            "#SBATCH --mail-user=canary.researcher@internal.kit.edu\n"
            "declared_long=DeclaredLongSecretCanaryValue777\n"
            "short_env_boundary=x9z1\n"
            f"path={project}/run.py\n",
            encoding="utf-8",
        )

        payload_file = artifacts_dir / "payload" / "raw.bin"
        payload_file.write_text(artifact_binary_boundary + "\n", encoding="utf-8")
        manifest = {
            "schema_version": 4,
            "job_id": "9001",
            "collect_policy": "always",
            "collected_at": "2026-12-17T09:00:00Z",
            "job_outcome": "COMPLETED",
            "attempt": 0,
            "copied_relative_paths": ["raw.bin"],
            "file_digests": {"raw.bin": _sha256_file(payload_file)},
        }
        (artifacts_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

        (job_dir / "state.json").write_text(
            json.dumps(
                {
                    "job_id": "9001",
                    "attempt": 0,
                    "job_status": "COMPLETED",
                    "started_at": "2026-12-17T09:00:00Z",
                    "finished_at": "2026-12-17T09:00:20Z",
                    "services": [
                        {
                            "name": "worker",
                            "status": "exited",
                            "exit_code": 0,
                            "started_at": "2026-12-17T09:00:01Z",
                            "finished_at": "2026-12-17T09:00:19Z",
                            "node": "secret-gpu-node-99.internal.kit.edu",
                        }
                    ],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        (job_dir / "host.json").write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "hostname": "secret-gpu-node-99.internal.kit.edu",
                    "slurm_version": "26.05.5",
                    "gpus": [
                        {
                            "index": 0,
                            "uuid": "GPU-11112222-3333-4444-5555-666677778888",
                            "name": "NVIDIA GeForce RTX 4090",
                        }
                    ],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        (metrics_dir / "meta.json").write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "interval_seconds": 5,
                    "collectors": [
                        {
                            "name": "gpu",
                            "enabled": True,
                            "coverage": {
                                "scope": "allocation",
                                "expected_nodes": 1,
                                "observed_nodes": 1,
                                "degraded": False,
                            },
                        }
                    ],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        (metrics_dir / "gpu.jsonl").write_text(
            "\n".join(
                json.dumps(
                    {
                        "sampled_at": f"2026-12-17T09:00:{sec:02d}Z",
                        "node": "secret-gpu-node-99.internal.kit.edu",
                        "index": "0",
                        "uuid": "GPU-11112222-3333-4444-5555-666677778888",
                        "name": "NVIDIA GeForce RTX 4090",
                        "utilization_gpu": "85",
                        "utilization_memory": "40",
                        "memory_used_mib": "8192",
                        "memory_total_mib": "24564",
                        "temperature_gpu_c": "62",
                        "power_draw_w": "240.0",
                        "power_limit_w": "450.0",
                    }
                )
                for sec in (0, 5, 10, 15, 20)
            )
            + "\n",
            encoding="utf-8",
        )
        (metrics_dir / "coverage.jsonl").write_text(
            json.dumps(
                {
                    "sampled_at": "2026-12-17T09:00:00Z",
                    "collector": "gpu",
                    "expected_nodes": 1,
                    "observed_nodes": 1,
                    "degraded": False,
                }
            )
            + "\n",
            encoding="utf-8",
        )

        cfg_proc = subprocess.run(
            [str(hpc_compose_bin), "config", "-f", str(compose_path)],
            cwd=project,
            capture_output=True,
            text=True,
            check=False,
        )
        snapshot_yaml = cfg_proc.stdout if cfg_proc.returncode == 0 and cfg_proc.stdout.strip() else compose_yaml

        record = {
            "schema_version": 3,
            "job_id": "9001",
            "submitted_at": 1797498000,
            "compose_file": str(compose_path),
            "submit_dir": str(project),
            "script_path": str(sbatch_path),
            "archived_script_path": str(sbatch_path),
            "script_sha256": sbatch_sha,
            "cache_dir": "/var/cache/hpc-compose",
            "batch_log": str(logs_dir / "batch.out"),
            "service_logs": {"worker": str(service_log)},
            "account": "canary_billing_acct_42",
            "partition": "canary_private_gpu_part",
            "user": "canary_researcher_user",
            "config_snapshot_yaml": snapshot_yaml,
            "secret_env_names": ["DECLARED_LONG_SEC", "DECLARED_SHORT_SEC"],
        }
        (jobs_dir / "9001.json").write_text(json.dumps(record, indent=2), encoding="utf-8")

        env = os.environ.copy()
        env.update(
            {
                "USER": "canary_researcher_user",
                "HOME": str(fake_home),
                "DECLARED_LONG_SEC": "DeclaredLongSecretCanaryValue777",
                "DECLARED_SHORT_SEC": "s3cr",
                "DB_PASSWORD": "SuperSecretDbPasswordCanary42!",
                "API_TOKEN_SHORT": "x9z1",
                "HF_TOKEN": "hf_CanaryTokenSecretValue1234567890",
                "OPENAI_API_KEY": "sk-proj-CanaryOpenAIKeyValue9876543210",
                "GITHUB_TOKEN": "ghp_CanaryGitHubPersonalAccessToken12345",
                "AWS_ACCESS_KEY_ID": "AKIAIOSFODNN7CANARY1",
            }
        )

        # 1. Default publish-safe export (with logs, RO-Crate, report).
        bundle_dir = root / "bundle"
        exp_proc = subprocess.run(
            [
                str(hpc_compose_bin),
                "jobs",
                "export",
                "-f",
                str(compose_path),
                "--jobs",
                "9001",
                "--out",
                str(bundle_dir),
                "--ro-crate",
                "--report",
                "--include-logs",
                "--format",
                "json",
            ],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if exp_proc.returncode != 0:
            raise RuntimeError(f"jobs export failed ({exp_proc.returncode}): {exp_proc.stderr}\n{exp_proc.stdout}")

        # 2. Verify exported bundle via CLI + external RO-Crate 0.5 validator.
        ver_proc = subprocess.run(
            [str(hpc_compose_bin), "jobs", "export", "--verify", str(bundle_dir), "--format", "json"],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        verify_ok = ver_proc.returncode == 0
        ro_crate_check = validate_ro_crate_bundle(bundle_dir)

        # 3. Confirm every expected redacted source file was actually exported before scanning canaries.
        exported_corpus: list[tuple[str, str]] = []
        exported_rels: set[str] = set()
        for p in sorted(bundle_dir.rglob("*")):
            if p.is_file():
                rel = p.relative_to(bundle_dir).as_posix()
                exported_rels.add(rel)
                exported_corpus.append((rel, p.read_text(encoding="utf-8", errors="replace")))

        # Note: `submitted_script` (.sbatch) is intentionally in `excluded_categories` of publish-safe bundles;
        # all 15 in-policy canaries are injected into exported artifacts (`worker.log`, `9001.json`, `host.json`, `gpu.jsonl`).
        required_suffixes = (
            "jobs/9001.json",
            "9001/logs/worker.log",
            "9001/host.json",
            "9001/state.json",
            "9001/metrics/gpu.jsonl",
            "report.html",
            "ro-crate-metadata.json",
            "redaction-report.json",
            "bundle-receipt.json",
            "SHA256SUMS",
        )
        missing_expected_files = [
            sfx for sfx in required_suffixes if not any(rel.endswith(sfx) for rel in exported_rels)
        ]
        required_files_present = len(missing_expected_files) == 0

        canary_results: list[dict[str, Any]] = []
        leaked: list[str] = []
        for cid, token in in_policy_canaries:
            hits = [rel for rel, text in exported_corpus if token in text]
            caught = required_files_present and len(hits) == 0
            if not caught:
                leaked.append(cid)
            canary_results.append({"id": cid, "caught": caught, "leaked_in": hits})

        # Documented boundary #1: 4-char env value under credential-named key is NOT value-scrubbed (<8 chars).
        boundary_short_hits = [rel for rel, text in exported_corpus if short_env_boundary in text]

        # Documented boundary #2: opt-in `--include-artifacts` copies payload verbatim (unredacted by design).
        bundle_with_art = root / "bundle-artifacts"
        art_proc = subprocess.run(
            [
                str(hpc_compose_bin),
                "jobs",
                "export",
                "-f",
                str(compose_path),
                "--jobs",
                "9001",
                "--out",
                str(bundle_with_art),
                "--include-artifacts",
                "--format",
                "json",
            ],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        art_text_hits = [
            p.relative_to(bundle_with_art).as_posix()
            for p in sorted(bundle_with_art.rglob("*"))
            if p.is_file() and artifact_binary_boundary in p.read_text(encoding="utf-8", errors="replace")
        ]

        # 4. 1-byte tamper test on a copy of the verified bundle (require exit code 1, not usage error 2).
        tampered_dir = root / "bundle-tampered"
        shutil.copytree(bundle_dir, tampered_dir)
        target_file = next(
            p for p in sorted(tampered_dir.rglob("gpu.jsonl")) if p.is_file()
        )
        raw_bytes = bytearray(target_file.read_bytes())
        raw_bytes[-2] = ord("9") if raw_bytes[-2] != ord("9") else ord("8")
        target_file.write_bytes(bytes(raw_bytes))
        tamper_proc = subprocess.run(
            [str(hpc_compose_bin), "jobs", "export", "--verify", str(tampered_dir), "--format", "json"],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        tamper_rejected = tamper_proc.returncode == 1

        # 5. Single-field spec drift check (`diff --against-spec --fail-on-change --format json`).
        drifted_yaml = compose_yaml.replace("time: 00:05:00", "time: 00:10:00")
        drifted_path = project / "compose-drifted.yaml"
        drifted_path.write_text(drifted_yaml, encoding="utf-8")
        drift_proc = subprocess.run(
            [
                str(hpc_compose_bin),
                "diff",
                "--job-id",
                "9001",
                "--against-spec",
                "-f",
                str(drifted_path),
                "--fail-on-change",
                "--format",
                "json",
            ],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        drift_changed_paths: list[str] = []
        if drift_proc.stdout.strip():
            try:
                diff_json = json.loads(drift_proc.stdout)
                for bucket in ("config_changes", "resource_changes"):
                    for item in diff_json.get(bucket) or []:
                        if isinstance(item, dict) and item.get("path"):
                            drift_changed_paths.append(str(item["path"]))
            except json.JSONDecodeError:
                pass
        drift_detected = drift_proc.returncode == 1 and any(
            p.endswith("slurm.time") or p == "time" for p in drift_changed_paths
        )

    return {
        "verify_clean_passed": verify_ok,
        "ro_crate_valid": ro_crate_check["valid"],
        "ro_crate_report": ro_crate_check,
        "required_files_present": required_files_present,
        "missing_expected_files": missing_expected_files,
        "in_policy_detected": sum(1 for c in canary_results if c["caught"]),
        "in_policy_injected": len(in_policy_canaries),
        "in_policy_leaked": leaked,
        "canaries": canary_results,
        "documented_boundaries": {
            "short_env_value_lt8_preserved": len(boundary_short_hits) > 0,
            "short_env_hits": boundary_short_hits,
            "opt_in_include_artifacts_preserved": art_proc.returncode == 0 and len(art_text_hits) > 0,
            "opt_in_artifact_hits": art_text_hits,
        },
        "one_byte_tamper_rejected": tamper_rejected,
        "tamper_exit_code": tamper_proc.returncode,
        "single_field_spec_drift_detected": drift_detected,
        "drift_exit_code": drift_proc.returncode,
        "drift_changed_paths": drift_changed_paths,
    }


def verify_sha256_manifest(
    base_dir: Path,
    manifest_file: Path,
    *,
    extract_root: Path | None = None,
) -> int:
    checked = 0
    for raw in manifest_file.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line:
            continue
        expected, rel = line.split(None, 1)
        rel = rel.strip().removeprefix("./")
        if extract_root is not None and rel.startswith("archive/"):
            target = extract_root / rel
        else:
            target = base_dir / rel
        if not target.is_file():
            raise RuntimeError(f"MISSING: {rel} (looked at {target})")
        actual = _sha256_file(target)
        if actual != expected.lower():
            raise RuntimeError(f"MISMATCH: {rel} expected={expected} actual={actual}")
        checked += 1
    return checked


def tamper_last_byte(path: Path) -> None:
    data = bytearray(path.read_bytes())
    if not data:
        raise RuntimeError(f"cannot tamper empty file: {path}")
    data[-1] ^= 0x01
    path.write_bytes(bytes(data))


def check_offline_replay(job205_path: Path, job194_path: Path, diff_path: Path) -> int:
    j205 = json.loads(job205_path.read_text(encoding="utf-8"))
    j194 = json.loads(job194_path.read_text(encoding="utf-8"))
    diff = json.loads(diff_path.read_text(encoding="utf-8"))

    phases_obj = j205.get("phases") or {}
    phases_list = phases_obj.get("phases") if isinstance(phases_obj, dict) else phases_obj
    if not (isinstance(phases_list, list) and len(phases_list) >= 3):
        raise RuntimeError(
            f"expected phase breakdown on Job 205, got keys={list(j205.keys())}"
        )
    j194_txt = json.dumps(j194)
    if "lower_bound" not in j194_txt and "outage_excluded" not in j194_txt:
        raise RuntimeError("expected outage-honest disclosure on Job 194")
    if len(diff.get("runs", [])) != 2:
        raise RuntimeError(f"expected 2 runs in diff, got keys={list(diff.keys())}")
    return len(phases_list)


def check_schemas(
    schema_dir: Path,
    policy_path: Path,
    *,
    expect_outputs: int | None = None,
    min_outputs: int | None = None,
) -> int:
    outputs = sorted((schema_dir / "outputs").glob("*.json"))
    if expect_outputs is not None and len(outputs) != expect_outputs:
        raise RuntimeError(f"expected {expect_outputs} output schemas, found {len(outputs)}")
    if min_outputs is not None and len(outputs) < min_outputs:
        raise RuntimeError(f"expected at least {min_outputs} output schemas, found {len(outputs)}")
    for path in outputs + [
        policy_path,
        schema_dir / "design-tokens.json",
        schema_dir / "hpc-compose.schema.json",
        schema_dir / "hpc-compose-settings.schema.json",
        schema_dir / "annotations.schema.json",
    ]:
        json.loads(path.read_text(encoding="utf-8"))
    return len(outputs)


def scan_for_leaks(paths: Sequence[Path]) -> list[str]:
    hits: list[str] = []
    for root in paths:
        files = [root] if root.is_file() else sorted(p for p in root.rglob("*") if p.is_file())
        for path in files:
            if path.suffix in LEAK_SKIP_SUFFIXES:
                continue
            text = path.read_text(encoding="utf-8", errors="ignore")
            for label, pat in LEAK_PATTERNS:
                if pat.search(text):
                    hits.append(f"{label} in {path}")
    return hits


def check_drill_report(report_path: Path, *, expect_drills: int = 5) -> dict[str, Any]:
    doc = json.loads(report_path.read_text(encoding="utf-8"))
    if doc.get("all_passed") is not True:
        raise RuntimeError(f"expected all_passed == true: {doc}")
    drills = doc.get("drills") or []
    if len(drills) != expect_drills:
        raise RuntimeError(f"expected {expect_drills} drills, got {len(drills)}")
    return doc


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="RO-Crate 0.5 & redaction-canary integrity verifier")
    sub = parser.add_subparsers(dest="cmd", required=True)

    rc = sub.add_parser("validate-ro-crate", help="Validate Workflow Run RO-Crate 0.5 bundle & SHA256SUMS")
    rc.add_argument("bundle_dir", type=Path)
    rc.add_argument("--out", type=Path, default=None)
    rc.add_argument("--expect-file-hashes", type=int, default=None)
    rc.add_argument("--print-summary", action="store_true")

    ca = sub.add_parser("canary-audit", help="Run 15-canary redaction, boundary, tamper & spec-drift audit")
    ca.add_argument("--hpc-compose-bin", type=Path, default=Path("hpc-compose"))
    ca.add_argument("--out", type=Path, default=None)
    ca.add_argument("--print-summary", action="store_true")

    vm = sub.add_parser("verify-manifest", help="Verify SHA-256 manifest entries against disk")
    vm.add_argument("--base-dir", type=Path, required=True)
    vm.add_argument("--manifest", type=Path, required=True)
    vm.add_argument("--extract-root", type=Path, default=None)

    tb = sub.add_parser("tamper-byte", help="Flip one bit in the last byte of a file for tamper testing")
    tb.add_argument("path", type=Path)

    rep = sub.add_parser("check-offline-replay", help="Assert offline --archive-root stats and diff outputs")
    rep.add_argument("--job205", type=Path, required=True)
    rep.add_argument("--job194", type=Path, required=True)
    rep.add_argument("--diff", type=Path, required=True)

    cs = sub.add_parser("check-schemas", help="Parse all versioned output schemas and core schema/policy files")
    cs.add_argument("--schema-dir", type=Path, required=True)
    cs.add_argument("--policy-file", type=Path, required=True)
    cs.add_argument("--expect-outputs", type=int, default=None)
    cs.add_argument("--min-outputs", type=int, default=None)

    sl = sub.add_parser("scan-leaks", help="Scan files/directories for unredacted GPU UUIDs, homes, or hosts")
    sl.add_argument("paths", type=Path, nargs="+")

    dr = sub.add_parser("check-drill-report", help="Assert a structured live dev-cluster drill report passed")
    dr.add_argument("path", type=Path)
    dr.add_argument("--expect-drills", type=int, default=5)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.cmd == "validate-ro-crate":
        res = validate_ro_crate_bundle(args.bundle_dir)
        rendered = json.dumps(res, indent=2) + "\n"
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(rendered, encoding="utf-8")
        elif not args.print_summary:
            sys.stdout.write(rendered)
        valid = bool(res["valid"])
        if args.expect_file_hashes is not None and res.get("file_hashes_verified", 0) != args.expect_file_hashes:
            print(
                f"expected {args.expect_file_hashes} verified file hashes, got {res.get('file_hashes_verified')}",
                file=sys.stderr,
            )
            return 1
        if valid and args.print_summary:
            print(
                f"PASS: RO-Crate 1.1 (Process Run Crate 0.5) valid={res['valid']} "
                f"file_hashes_verified={res['file_hashes_verified']}/{res['file_entities_checked']} "
                f"warnings={len(res.get('warnings', []))}"
            )
        return 0 if valid else 1
    if args.cmd == "canary-audit":
        res = run_canary_and_tamper_audit(args.hpc_compose_bin)
        rendered = json.dumps(res, indent=2) + "\n"
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(rendered, encoding="utf-8")
        elif not args.print_summary:
            sys.stdout.write(rendered)
        boundaries = res["documented_boundaries"]
        b_ok = int(bool(boundaries["short_env_value_lt8_preserved"])) + int(
            bool(boundaries["opt_in_include_artifacts_preserved"])
        )
        ok = (
            res["verify_clean_passed"]
            and res["ro_crate_valid"]
            and res["required_files_present"]
            and res["in_policy_detected"] == res["in_policy_injected"]
            and b_ok == 2
            and res["one_byte_tamper_rejected"]
            and res["single_field_spec_drift_detected"]
        )
        if ok and args.print_summary:
            print(
                f"PASS: canaries={res['in_policy_detected']}/{res['in_policy_injected']} "
                f"boundaries={b_ok}/2 "
                f"tamper_rejected={res['one_byte_tamper_rejected']} "
                f"drift_detected={res['single_field_spec_drift_detected']}"
            )
        return 0 if ok else 1
    if args.cmd == "verify-manifest":
        try:
            checked = verify_sha256_manifest(
                args.base_dir, args.manifest, extract_root=args.extract_root
            )
        except (OSError, RuntimeError, ValueError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        print(f"verified {checked} SHA-256 entries in {args.manifest.name}")
        return 0
    if args.cmd == "tamper-byte":
        try:
            tamper_last_byte(args.path)
        except (OSError, RuntimeError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        return 0
    if args.cmd == "check-offline-replay":
        try:
            phase_count = check_offline_replay(args.job205, args.job194, args.diff)
        except (OSError, RuntimeError, json.JSONDecodeError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        print(
            f"PASS: offline --archive-root replay verified "
            f"(Job 205: {phase_count} phases; Job 194 blackout lower_bound; 2-way phase diff)"
        )
        return 0
    if args.cmd == "check-schemas":
        try:
            count = check_schemas(
                args.schema_dir,
                args.policy_file,
                expect_outputs=args.expect_outputs,
                min_outputs=args.min_outputs,
            )
        except (OSError, RuntimeError, json.JSONDecodeError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        print(f"PASS: parsed {count} output schemas + 5 core schema/policy files")
        return 0
    if args.cmd == "scan-leaks":
        hits = scan_for_leaks(args.paths)
        if hits:
            print("ERROR: potential unredacted cluster/user identifier(s) detected:", file=sys.stderr)
            for hit in hits[:20]:
                print(f"  - {hit}", file=sys.stderr)
            return 1
        print("PASS: 0 raw GPU UUID, user home path, or workstation host leaks detected across bundle")
        return 0
    if args.cmd == "check-drill-report":
        try:
            doc = check_drill_report(args.path, expect_drills=args.expect_drills)
        except (OSError, RuntimeError, json.JSONDecodeError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        drills = doc.get("drills") or []
        print(
            f"PASS: verified structured drill report ({len(drills)} drills, "
            f"reps={doc.get('reps')}, all_passed={doc.get('all_passed')})"
        )
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

"""Archive stats, HTML report inclusion, and sampling-adequacy loaders.

Pure Python 3.11+ stdlib only (plus sibling `eval_baselines`).
"""

from __future__ import annotations

import itertools
import json
import math
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .models import AdequacyAssessment, LoaderContext

SCRIPTS_DIR = Path(__file__).resolve().parents[2]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import eval_baselines  # noqa: E402  # standalone scripts directory added to sys.path above


def extract_report_payload(report_html_path: Path | str) -> dict[str, Any]:
    """Extracts the embedded `hpc-report-data` JSON payload from an `hpc-compose` HTML report."""
    return eval_baselines.extract_report_payload(report_html_path)


def load_stats_for_job(
    job_id: str,
    *,
    archive_root: Path | None,
    stats_dir: Path | None,
    hpc_bin: str,
) -> dict[str, Any] | None:
    """Loads cached `stats_<job_id>.json` or invokes `hpc-compose stats --summary --by-phase`."""
    if stats_dir is not None:
        cached = stats_dir / f"stats_{job_id}.json"
        if cached.is_file():
            return json.loads(cached.read_text(encoding="utf-8"))
    if archive_root is not None:
        proc = subprocess.run(
            [
                hpc_bin,
                "stats",
                "--archive-root",
                str(archive_root),
                "--job-id",
                str(job_id),
                "--summary",
                "--by-phase",
                "--format",
                "json",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return json.loads(proc.stdout)
    return None


def load_all_stats(
    trials: Sequence[Mapping[str, Any]],
    ctx: LoaderContext,
) -> dict[str, dict[str, Any]]:
    """Loads summary/phase stats for every trial in a campaign manifest carrying a job_id."""
    stats_by_job: dict[str, dict[str, Any]] = {}
    for trial in trials:
        job_id = trial.get("job_id")
        if not job_id:
            continue
        loaded = load_stats_for_job(
            str(job_id),
            archive_root=ctx.archive_root,
            stats_dir=ctx.stats_dir,
            hpc_bin=ctx.hpc_bin,
        )
        if loaded is not None:
            stats_by_job[str(job_id)] = loaded
    return stats_by_job


def load_stats_text_for_job(
    job_id: str,
    *,
    archive_root: Path | None,
    hpc_bin: str,
    cache: dict[str, str] | None = None,
) -> str:
    """Loads human-readable `hpc-compose stats --summary` output with optional per-job caching."""
    if cache is not None and job_id in cache:
        return cache[job_id]
    if archive_root is None:
        return ""
    proc = subprocess.run(
        [
            hpc_bin,
            "stats",
            "--archive-root",
            str(archive_root),
            "--job-id",
            str(job_id),
            "--summary",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    out = (proc.stdout or "") + "\n" + (proc.stderr or "") if proc.returncode == 0 else ""
    if cache is not None:
        cache[job_id] = out
    return out


def count_gpu_util_reversals(gpu_jsonl_path: Path) -> tuple[int, int, float]:
    """Counts sharp GPU utilization reversals (>= 20 pp direction flips)."""
    if not gpu_jsonl_path.is_file():
        return 0, 0, 0.0
    utils: list[float] = []
    for line in gpu_jsonl_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("device_kind") == "mig":
            continue
        raw_u = row.get("utilization_gpu")
        if raw_u is None:
            continue
        try:
            val = float(raw_u)
        except (TypeError, ValueError):
            continue
        if math.isfinite(val):
            utils.append(val)
    deltas = [b - a for a, b in itertools.pairwise(utils)]
    reversals = 0
    pairs = 0
    for d0, d1 in itertools.pairwise(deltas):
        pairs += 1
        if abs(d0) >= 20.0 and abs(d1) >= 20.0 and d0 * d1 < 0.0:
            reversals += 1
    rate = (reversals / pairs) if pairs > 0 else 0.0
    return reversals, pairs, rate


def _assess_from_stats_json(adequacy: Mapping[str, Any]) -> AdequacyAssessment:
    tier = str(adequacy.get("tier") or "").lower()
    warning = adequacy.get("warning")
    sample_count = adequacy.get("sample_count")
    interval_s = adequacy.get("interval_seconds")
    ratio = adequacy.get("interval_to_wall_ratio")
    reversals = int(adequacy.get("rapid_swing_reversals") or 0)
    rev_rate = float(adequacy.get("reversal_rate") or 0.0)
    explicit_too_few = adequacy.get("too_few_samples")
    explicit_rapid = adequacy.get("rapid_burst_aliasing")
    blocks_energy = bool(
        adequacy.get("blocks_energy_comparison")
        or adequacy.get("energy_comparison_blocked")
        or adequacy.get("energy_blocked")
    )
    warned = (
        tier in ("coarse", "insufficient")
        or bool(warning)
        or explicit_too_few is True
        or explicit_rapid is True
    )
    if not warned:
        return AdequacyAssessment(
            source="stats_json",
            binary_warned=False,
            warned=False,
            blocks_energy=blocks_energy,
            kind="good",
            marker="",
            latex_marker="",
            sample_count=sample_count,
            interval_s=interval_s,
            warning=warning,
        )
    warn_low = str(warning or "").lower()
    is_low_sample = (
        explicit_too_few is True
        or (sample_count is not None and int(sample_count) <= 10)
        or (ratio is not None and float(ratio) >= 0.15)
        or ("only " in warn_low and "sample" in warn_low)
    )
    is_rapid_swing = (
        explicit_rapid is True
        or (reversals >= 6 and rev_rate >= 0.35)
        or any(tok in warn_low for tok in ("swung sharply", "reversal", "alias"))
    )
    if is_low_sample:
        kind, marker, latex_marker = "low_sample", "†", r"\dagger"
    elif is_rapid_swing:
        kind, marker, latex_marker = "rapid_swing", "‡", r"\ddagger"
    else:
        kind, marker, latex_marker = "low_sample", "†", r"\dagger"
    return AdequacyAssessment(
        source="stats_json",
        binary_warned=True,
        warned=True,
        blocks_energy=blocks_energy,
        kind=kind,
        marker=marker,
        latex_marker=latex_marker,
        sample_count=sample_count,
        interval_s=interval_s,
        warning=warning,
    )


def _assess_from_stats_text(
    job_id: str,
    *,
    archive_root: Path,
    hpc_bin: str,
    text_cache: dict[str, str] | None,
    sample_count: int | None,
    interval_s: float | None,
) -> AdequacyAssessment | None:
    text_out = load_stats_text_for_job(
        job_id, archive_root=archive_root, hpc_bin=hpc_bin, cache=text_cache
    )
    low = text_out.lower()
    if "only " in low and "sample" in low and ("off by tens of percent" in low or "short bursts" in low):
        return AdequacyAssessment(
            source="stats_text",
            binary_warned=True,
            warned=True,
            blocks_energy=False,
            kind="low_sample",
            marker="†",
            latex_marker=r"\dagger",
            sample_count=sample_count,
            interval_s=interval_s,
            warning="detected in stats text output",
        )
    if "swung sharply" in low or ("reversals across" in low and "alias" in low):
        return AdequacyAssessment(
            source="stats_text",
            binary_warned=True,
            warned=True,
            blocks_energy=False,
            kind="rapid_swing",
            marker="‡",
            latex_marker=r"\ddagger",
            sample_count=sample_count,
            interval_s=interval_s,
            warning="detected in stats text output",
        )
    return None


def assess_job_sampling_adequacy(
    job_id: str,
    stats: Mapping[str, Any] | None,
    *,
    trial: Mapping[str, Any] | None = None,
    archive_root: Path | None = None,
    hpc_bin: str = "hpc-compose",
    text_cache: dict[str, str] | None = None,
) -> AdequacyAssessment:
    """Inspects sampling adequacy from `stats --format json`, text output, or fallback heuristics."""
    st = stats or {}
    summary = st.get("summary") or {}
    adequacy = st.get("sampling_adequacy")
    if not isinstance(adequacy, Mapping):
        adequacy = summary.get("sampling_adequacy")
    if isinstance(adequacy, Mapping):
        return _assess_from_stats_json(adequacy)

    gpu_u = summary.get("gpu_util_pct") if isinstance(summary.get("gpu_util_pct"), Mapping) else {}
    cpu_u = summary.get("cpu_util_pct") if isinstance(summary.get("cpu_util_pct"), Mapping) else {}
    sample_count = gpu_u.get("sample_count") if gpu_u.get("sample_count") is not None else cpu_u.get("sample_count")
    interval_s = (st.get("sampler") or {}).get("interval_seconds")
    if interval_s is None and trial is not None:
        interval_s = trial.get("interval_s")
    wall_s = summary.get("wall_seconds")

    if archive_root is not None and job_id:
        from_text = _assess_from_stats_text(
            job_id,
            archive_root=archive_root,
            hpc_bin=hpc_bin,
            text_cache=text_cache,
            sample_count=sample_count,
            interval_s=interval_s,
        )
        if from_text is not None:
            return from_text

    # Clean fallback for older binaries that predate `sampling_adequacy` in JSON/text output.
    ratio = (float(interval_s) / float(wall_s)) if (interval_s and wall_s and float(wall_s) > 0.0) else None
    if (
        (sample_count is not None and int(sample_count) <= 10)
        or (ratio is not None and ratio >= 0.15)
        or (sample_count is None and interval_s is not None and float(interval_s) >= 30.0)
    ):
        return AdequacyAssessment(
            source="fallback",
            binary_warned=False,
            warned=True,
            blocks_energy=False,
            kind="low_sample",
            marker="†",
            latex_marker=r"\dagger",
            sample_count=sample_count,
            interval_s=interval_s,
            warning=None,
        )
    if archive_root is not None and job_id and interval_s is not None and float(interval_s) > 1.0:
        gpu_jsonl = archive_root / ".hpc-compose" / str(job_id) / "metrics" / "gpu.jsonl"
        reversals, _pairs, rev_rate = count_gpu_util_reversals(gpu_jsonl)
        if reversals >= 6 and rev_rate >= 0.35:
            return AdequacyAssessment(
                source="fallback",
                binary_warned=False,
                warned=True,
                blocks_energy=False,
                kind="rapid_swing",
                marker="‡",
                latex_marker=r"\ddagger",
                sample_count=sample_count,
                interval_s=interval_s,
                warning=None,
            )
    return AdequacyAssessment(
        source="fallback",
        binary_warned=False,
        warned=False,
        blocks_energy=False,
        kind="good",
        marker="",
        latex_marker="",
        sample_count=sample_count,
        interval_s=interval_s,
        warning=None,
    )


def load_undersampled_diff_models(
    *,
    archive_root: Path | None,
    report_html: Path | None,
    undersampled_job_ids: Sequence[str],
    healthy_ref_job_id: str | None,
    healthy_ref_by_job: Mapping[str, str] | None = None,
    hpc_bin: str,
) -> dict[str, dict[str, Any]]:
    """Runs `hpc-compose diff --archive-root ... --jobs <job_id>,<peer> --html <tmp>` per job.

    Pairing each undersampled trial individually against a same-workload healthy 5s peer
    ensures `slurm.metrics.interval` is the sole varying factor, isolating the undersampled
    job into its own single-run aggregate so its energy-comparison gate holds independently.
    """
    ids = [str(j) for j in undersampled_job_ids if j]
    ref_map = healthy_ref_by_job or {}
    models: dict[str, dict[str, Any]] = {}
    if archive_root is not None and ids and (healthy_ref_job_id or ref_map):
        with tempfile.TemporaryDirectory(prefix="benchmark-diff-undersampled-") as tmp:
            tmp_path = Path(tmp)
            for job_id in ids:
                peer_id = ref_map.get(job_id) or healthy_ref_job_id
                if not peer_id or job_id == peer_id:
                    continue
                html_out = tmp_path / f"undersampled_diff_{job_id}.html"
                proc = subprocess.run(
                    [
                        hpc_bin,
                        "diff",
                        "--archive-root",
                        str(archive_root),
                        "--jobs",
                        f"{job_id},{peer_id}",
                        "--html",
                        str(html_out),
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if proc.returncode == 0 and html_out.is_file():
                    payload = extract_report_payload(html_out)
                    model = payload.get("model")
                    models[job_id] = model if isinstance(model, dict) else payload
        if models:
            return models
    if report_html is not None and report_html.is_file():
        payload = extract_report_payload(report_html)
        model = payload.get("model")
        shared = model if isinstance(model, dict) else payload
        if shared:
            return {job_id: shared for job_id in ids}
    return {}


def load_report_inclusions(
    *,
    archive_root: Path | None,
    report_html: Path | None,
    blackout_job_ids: Sequence[str],
    healthy_ref_job_id: str | None,
    hpc_bin: str,
) -> dict[str, dict[str, Any]]:
    """Loads `run_inclusions` from an exported `report.html` (or runs `diff --jobs --html`)."""
    inclusions: dict[str, dict[str, Any]] = {}
    cand_html = report_html
    if cand_html is None and archive_root is not None:
        default_html = archive_root / "report.html"
        if default_html.is_file():
            cand_html = default_html
    if cand_html is not None and cand_html.is_file():
        inclusions.update(eval_baselines.extract_report_inclusions(cand_html))

    # If any blackout job is missing from report.html and an archive + healthy reference job exist,
    # run `hpc-compose diff --jobs <healthy>,<degraded> --archive-root <archive> --html <tmp>` to
    # observe the real comparison inclusion gate directly.
    if archive_root is not None and healthy_ref_job_id is not None:
        missing = [
            jid
            for jid in blackout_job_ids
            if jid and jid not in inclusions and jid != healthy_ref_job_id
        ]
        if missing:
            with tempfile.TemporaryDirectory(prefix="benchmark-diff-gate-") as tmp:
                html_out = Path(tmp) / "gate_report.html"
                job_list = ",".join([healthy_ref_job_id, *missing])
                proc = subprocess.run(
                    [
                        hpc_bin,
                        "diff",
                        "--jobs",
                        job_list,
                        "--archive-root",
                        str(archive_root),
                        "--html",
                        str(html_out),
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if proc.returncode == 0 and html_out.is_file():
                    inclusions.update(eval_baselines.extract_report_inclusions(html_out))
    return inclusions

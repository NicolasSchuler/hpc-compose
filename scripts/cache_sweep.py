#!/usr/bin/env python3
"""Reclaim stale Cargo build artifacts while keeping compiled dependencies warm.

Supports three modes:
- preview:   report stale artifacts that would be reclaimed without deleting anything
- apply:     delete stale own-crate, incremental, mutant, and superseded artifacts
- installed: delete build units orphaned by older rustc toolchains
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path

SIZE_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*([KMGT]?I?B?)")
SIZE_MULTIPLIERS = {
    "": 1,
    "B": 1,
    "K": 1000,
    "KB": 1000,
    "KIB": 1024,
    "M": 1000**2,
    "MB": 1000**2,
    "MIB": 1024**2,
    "G": 1000**3,
    "GB": 1000**3,
    "GIB": 1024**3,
    "T": 1000**4,
    "TB": 1000**4,
    "TIB": 1024**4,
}
CODEGEN_SUFFIXES = frozenset({".rlib", ".dylib", ".so", ".a", ".dll", ".exe"})
NON_PROFILE_DIRS = frozenset({"doc", "mdbook", "mutants", "tmp", "nextest"})


def parse_size(raw: str) -> int:
    text = raw.strip().upper()
    match = SIZE_RE.fullmatch(text)
    if not match:
        raise ValueError(f"invalid max_size '{raw}' (expected e.g. 3GB, 500MB, 2GiB)")
    mult = SIZE_MULTIPLIERS.get(match.group(2))
    if mult is None:
        raise ValueError(f"invalid size unit in '{raw}'")
    return int(float(match.group(1)) * mult)


def human(num_bytes: int) -> str:
    val = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1000.0 or unit == "TB":
            return f"{int(val)} B" if unit == "B" else f"{val:.1f} {unit}"
        val /= 1000.0
    return f"{num_bytes} B"


def dir_size(path: Path) -> int:
    if path.is_symlink():
        return path.lstat().st_size
    if path.is_file():
        return path.stat().st_size
    total = 0
    for root, _, files in os.walk(path):
        root_path = Path(root)
        for name in files:
            total += (root_path / name).lstat().st_size
    return total


def latest_mtime(path: Path) -> float:
    latest = path.lstat().st_mtime
    fp = path / "fingerprint"
    scan_root = fp if fp.is_dir() else path
    for root, _, files in os.walk(scan_root):
        root_path = Path(root)
        for name in files:
            mtime = (root_path / name).lstat().st_mtime
            latest = max(latest, mtime)
    return latest


def discover_profiles(tdir: Path) -> list[Path]:
    profiles: list[Path] = []
    seen: set[Path] = set()
    for child in sorted(tdir.iterdir()):
        if not child.is_dir() or child.is_symlink():
            continue
        if (child / "build").is_dir() or (child / "incremental").is_dir():
            resolved = child.resolve()
            if resolved not in seen:
                seen.add(resolved)
                profiles.append(child)
            continue
        if child.name in NON_PROFILE_DIRS:
            continue
        for grand in sorted(child.iterdir()):
            if not grand.is_dir() or grand.is_symlink():
                continue
            if (grand / "build").is_dir() or (grand / "incremental").is_dir():
                resolved = grand.resolve()
                if resolved not in seen:
                    seen.add(resolved)
                    profiles.append(grand)
    return profiles


def unit_slot(hash_dir: Path) -> tuple[tuple[tuple[str, object, object, object], ...], bool]:
    fp = hash_dir / "fingerprint"
    out = hash_dir / "out"
    has_codegen = False
    if out.is_dir():
        for entry in out.iterdir():
            if entry.is_symlink() or not entry.is_file():
                continue
            if entry.suffix in CODEGEN_SUFFIXES:
                has_codegen = True
                break
            if entry.suffix == "" and (entry.lstat().st_mode & 0o111):
                has_codegen = True
                break
    sig: list[tuple[str, object, object, object]] = []
    if fp.is_dir():
        for jpath in sorted(fp.glob("*.json")):
            try:
                data = json.loads(jpath.read_text(encoding="utf-8"))
                sig.append(
                    (
                        jpath.name,
                        data.get("features", ""),
                        data.get("target", 0),
                        data.get("compile_kind", 0),
                    )
                )
            except (OSError, json.JSONDecodeError):
                sig.append((jpath.name, "", 0, 0))
    return (tuple(sig), has_codegen)


def remove_path(path: Path) -> None:
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


def resolve_targets(repo_root: Path, shared_target: Path) -> list[tuple[Path, set[str]]]:
    raw_targets = [
        (shared_target, {"hpc-compose", "hpc-compose-bar", "hpc-compose-mcp"}),
        (repo_root / "companions/hpc-compose-bar/target", {"hpc-compose-bar"}),
        (repo_root / "companions/hpc-compose-mcp/target", {"hpc-compose-mcp"}),
    ]
    targets: list[tuple[Path, set[str]]] = []
    seen_targets: set[Path] = set()
    for tdir, own_pkgs in raw_targets:
        resolved = tdir.resolve()
        if resolved not in seen_targets:
            seen_targets.add(resolved)
            targets.append((tdir, own_pkgs))
    return targets


def _orphaned_toolchain_items(tdir: Path, active_line: str) -> list[Path]:
    info_path = tdir / ".rustc_info.json"
    info_matches = False
    if info_path.is_file():
        info_matches = active_line in info_path.read_text(encoding="utf-8", errors="replace")
    profiles = discover_profiles(tdir)
    to_remove: list[Path] = []
    if not info_matches and info_path.is_file():
        for prof in profiles:
            for sub in (prof / "build", prof / "incremental"):
                if sub.is_dir():
                    to_remove.append(sub)
        return to_remove

    rustc_mtimes: dict[int, float] = {}
    unit_rustcs: list[tuple[Path, set[int]]] = []
    for prof in profiles:
        bdir = prof / "build"
        if not bdir.is_dir():
            continue
        for pkg_dir in sorted(bdir.iterdir()):
            if not pkg_dir.is_dir():
                continue
            for hash_dir in sorted(pkg_dir.iterdir()):
                if not hash_dir.is_dir():
                    continue
                fp = hash_dir / "fingerprint"
                if not fp.is_dir():
                    continue
                ids: set[int] = set()
                for jpath in fp.glob("*.json"):
                    try:
                        rid = json.loads(jpath.read_text(encoding="utf-8")).get("rustc")
                    except (OSError, json.JSONDecodeError):
                        continue
                    if isinstance(rid, int):
                        ids.add(rid)
                        mtime = jpath.lstat().st_mtime
                        if mtime > rustc_mtimes.get(rid, -1.0):
                            rustc_mtimes[rid] = mtime
                if ids:
                    unit_rustcs.append((hash_dir, ids))
    if len(rustc_mtimes) > 1:
        active_rid = max(rustc_mtimes, key=lambda rid: rustc_mtimes[rid])
        for hash_dir, ids in unit_rustcs:
            if active_rid not in ids:
                to_remove.append(hash_dir)
    return to_remove


def sweep_installed(targets: Sequence[tuple[Path, set[str]]], active_line: str) -> int:
    grand_reclaimed = 0
    for tdir, _ in targets:
        if not tdir.is_dir():
            continue
        to_remove = _orphaned_toolchain_items(tdir, active_line)
        reclaimed = 0
        for path in to_remove:
            reclaimed += dir_size(path)
            remove_path(path)
        grand_reclaimed += reclaimed
        print(
            f"{tdir}: removed {len(to_remove)} orphaned-toolchain item(s) "
            f"({human(reclaimed)}) for {active_line}"
        )
    print(f"Total reclaimed: {human(grand_reclaimed)}")
    return grand_reclaimed


def clean_llvm_cov_artifacts(repo_root: Path, shared_target: Path, *, dry_run: bool) -> None:
    has_llvm_cov_artifacts = (
        (shared_target / "llvm-cov-target").is_dir()
        or (repo_root / "target/llvm-cov-target").is_dir()
        or any(repo_root.glob("*.profraw"))
        or any(repo_root.glob("*.profdata"))
    )
    if not has_llvm_cov_artifacts:
        return
    has_llvm_cov_bin = (
        subprocess.run(
            ["cargo", "llvm-cov", "--version"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        ).returncode
        == 0
    )
    if not has_llvm_cov_bin:
        return
    if dry_run:
        print("llvm-cov: would run `cargo llvm-cov clean --workspace`")
    else:
        subprocess.run(["cargo", "llvm-cov", "clean", "--workspace"], cwd=repo_root, check=True)


def plan_target_sweep(
    tdir: Path,
    own_pkgs: set[str],
    *,
    cutoff: float,
    budget: int,
) -> tuple[int, dict[Path, tuple[str, int]]]:
    current_bytes = dir_size(tdir)
    selected: dict[Path, tuple[str, int]] = {}
    budget_superseded: list[tuple[float, str, Path]] = []
    budget_incremental: list[tuple[float, str, Path]] = []

    def mark(cat: str, path: Path) -> None:
        if path not in selected:
            selected[path] = (cat, dir_size(path))

    mutants = tdir / "mutants"
    if mutants.exists():
        mark("mutants", mutants)

    for prof in discover_profiles(tdir):
        inc = prof / "incremental"
        if inc.is_dir():
            inc_groups: dict[str, list[tuple[float, Path]]] = {}
            for sess in sorted(inc.iterdir()):
                if not sess.is_dir() or sess.is_symlink():
                    continue
                mtime = latest_mtime(sess)
                if mtime < cutoff:
                    mark("incremental", sess)
                else:
                    prefix = sess.name.rsplit("-", 1)[0]
                    inc_groups.setdefault(prefix, []).append((mtime, sess))
            for entries in inc_groups.values():
                entries.sort(key=lambda item: item[0], reverse=True)
                for mtime, sess in entries[1:]:
                    budget_incremental.append((mtime, "incremental-dup", sess))

        bdir = prof / "build"
        if not bdir.is_dir():
            continue
        for pkg_dir in sorted(bdir.iterdir()):
            if not pkg_dir.is_dir() or pkg_dir.is_symlink():
                continue
            pkg = pkg_dir.name
            if pkg in own_pkgs:
                own_slots: dict[tuple[object, ...], list[tuple[float, Path]]] = {}
                for hash_dir in sorted(pkg_dir.iterdir()):
                    if not hash_dir.is_dir() or hash_dir.is_symlink():
                        continue
                    mtime = latest_mtime(hash_dir)
                    if mtime < cutoff:
                        mark("own-crate", hash_dir)
                    else:
                        own_slots.setdefault(unit_slot(hash_dir), []).append((mtime, hash_dir))
                for entries in own_slots.values():
                    entries.sort(key=lambda item: item[0], reverse=True)
                    for mtime, hash_dir in entries[1:]:
                        budget_superseded.append((mtime, "own-crate-dup", hash_dir))
                continue
            if any(pkg.startswith(f"{own}-") for own in own_pkgs):
                if latest_mtime(pkg_dir) < cutoff:
                    mark("own-crate", pkg_dir)
                continue
            # Third-party crates: always preserve the newest hash per unit slot.
            slots: dict[tuple[object, ...], list[tuple[float, Path]]] = {}
            for hash_dir in pkg_dir.iterdir():
                if not hash_dir.is_dir() or hash_dir.is_symlink():
                    continue
                slots.setdefault(unit_slot(hash_dir), []).append((latest_mtime(hash_dir), hash_dir))
            for entries in slots.values():
                entries.sort(key=lambda item: item[0], reverse=True)
                for mtime, hash_dir in entries[1:]:
                    if mtime < cutoff:
                        mark("superseded-dep-hash", hash_dir)
                    else:
                        budget_superseded.append((mtime, "superseded-dep-hash", hash_dir))

    reclaimed_bytes = sum(sz for _, sz in selected.values())
    remaining_bytes = current_bytes - reclaimed_bytes

    if budget > 0 and remaining_bytes > budget:
        doc_dir = tdir / "doc"
        if doc_dir.is_dir() and doc_dir not in selected:
            mark("doc", doc_dir)
            reclaimed_bytes = sum(sz for _, sz in selected.values())
            remaining_bytes = current_bytes - reclaimed_bytes

    if budget > 0 and remaining_bytes > budget:
        for candidates in (budget_superseded, budget_incremental):
            candidates.sort(key=lambda item: item[0])
            for _, cat, path in candidates:
                if remaining_bytes <= budget:
                    break
                if path not in selected:
                    sz = dir_size(path)
                    selected[path] = (cat, sz)
                    reclaimed_bytes += sz
                    remaining_bytes -= sz

    return current_bytes, selected


def sweep_targets(
    targets: Sequence[tuple[Path, set[str]]],
    *,
    cutoff: float,
    budget: int,
    dry_run: bool,
) -> int:
    action_verb = "would reclaim" if dry_run else "reclaimed"
    grand_reclaimed = 0

    for tdir, own_pkgs in targets:
        if not tdir.is_dir():
            continue
        current_bytes, selected = plan_target_sweep(
            tdir, own_pkgs, cutoff=cutoff, budget=budget
        )
        reclaimed_bytes = sum(sz for _, sz in selected.values())
        remaining_bytes = current_bytes - reclaimed_bytes

        if not dry_run:
            for path in selected:
                remove_path(path)

        by_cat: dict[str, tuple[int, int]] = {}
        for cat, sz in selected.values():
            cnt, total = by_cat.get(cat, (0, 0))
            by_cat[cat] = (cnt + 1, total + sz)
        grand_reclaimed += reclaimed_bytes
        summary = (
            ", ".join(f"{cat}: {cnt} ({human(sz)})" for cat, (cnt, sz) in sorted(by_cat.items()))
            or "nothing stale"
        )
        print(
            f"{tdir}: current={human(current_bytes)}, {action_verb}={human(reclaimed_bytes)}, "
            f"after={human(remaining_bytes)} (budget {human(budget)}) [{summary}]"
        )

    print(f"Total {action_verb}: {human(grand_reclaimed)}")
    return grand_reclaimed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        required=True,
        choices=("preview", "apply", "installed"),
        help="Sweep mode to execute.",
    )
    parser.add_argument(
        "--days",
        default="3",
        help="Age threshold in days for stale artifact eviction (default: 3).",
    )
    parser.add_argument(
        "--max-size",
        default="3GB",
        help="Per-target-dir size budget (e.g. 3GB, 500MB, 2GiB; 0 disables budget trimming).",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path("."),
        help="Repository root containing target/ and companions/*/target (default: current directory).",
    )
    parser.add_argument(
        "--target-dir",
        type=Path,
        default=None,
        help="Override primary Cargo target directory (defaults to $CARGO_TARGET_DIR or <repo-root>/target).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    try:
        days = float(args.days)
    except ValueError as err:
        print(f"invalid days value '{args.days}': {err}", file=sys.stderr)
        return 1
    if days < 0:
        print(f"days must be non-negative, got {days}", file=sys.stderr)
        return 1

    repo_root: Path = args.repo_root
    if args.target_dir is not None:
        shared_target = args.target_dir
    else:
        env_target = os.environ.get("CARGO_TARGET_DIR")
        shared_target = Path(env_target) if env_target else repo_root / "target"

    targets = resolve_targets(repo_root, shared_target)

    if args.mode == "installed":
        rustc_vv = subprocess.check_output(["rustc", "-Vv"], text=True)
        active_line = rustc_vv.splitlines()[0].strip()
        sweep_installed(targets, active_line)
        return 0

    try:
        budget = parse_size(args.max_size)
    except ValueError as err:
        print(str(err), file=sys.stderr)
        return 1

    cutoff = time.time() - days * 86400.0
    dry_run = args.mode == "preview"
    clean_llvm_cov_artifacts(repo_root, shared_target, dry_run=dry_run)
    sweep_targets(targets, cutoff=cutoff, budget=budget, dry_run=dry_run)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Unit tests for scripts/cache_sweep.py."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import cache_sweep  # noqa: E402  # standalone scripts directory added to sys.path above


def _set_mtime_tree(path: Path, mtime: float) -> None:
    if path.is_file() or path.is_symlink():
        os.utime(path, (mtime, mtime), follow_symlinks=False)
        return
    for root, dirs, files in os.walk(path, topdown=False):
        root_path = Path(root)
        for name in files:
            os.utime(root_path / name, (mtime, mtime), follow_symlinks=False)
        for name in dirs:
            os.utime(root_path / name, (mtime, mtime), follow_symlinks=False)
    os.utime(path, (mtime, mtime))


def _make_build_unit(
    parent: Path,
    hash_name: str,
    *,
    payload_bytes: int,
    mtime: float,
    features: str = "default",
    target: int = 1,
    rustc_id: int | None = None,
    with_rlib: bool = True,
) -> Path:
    unit = parent / hash_name
    fp = unit / "fingerprint"
    out = unit / "out"
    fp.mkdir(parents=True, exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)
    fp_data: dict[str, object] = {
        "features": features,
        "target": target,
        "compile_kind": 0,
    }
    if rustc_id is not None:
        fp_data["rustc"] = rustc_id
    (fp / "unit.json").write_text(json.dumps(fp_data), encoding="utf-8")
    if with_rlib:
        (out / "libcrate.rlib").write_bytes(b"x" * payload_bytes)
    else:
        (out / "build_out.txt").write_bytes(b"x" * payload_bytes)
    _set_mtime_tree(unit, mtime)
    return unit


class CacheSweepTests(unittest.TestCase):
    def test_parse_size_and_human_formatting(self) -> None:
        self.assertEqual(cache_sweep.parse_size("0"), 0)
        self.assertEqual(cache_sweep.parse_size("512B"), 512)
        self.assertEqual(cache_sweep.parse_size("2KB"), 2000)
        self.assertEqual(cache_sweep.parse_size("2KiB"), 2048)
        self.assertEqual(cache_sweep.parse_size("1.5MB"), 1_500_000)
        self.assertEqual(cache_sweep.parse_size("3GB"), 3_000_000_000)
        self.assertEqual(cache_sweep.parse_size("2GiB"), 2 * 1024**3)
        for bad in ("", "abc", "-5GB", "10PB", "3GIBB"):
            with self.subTest(raw=bad), self.assertRaises(ValueError):
                cache_sweep.parse_size(bad)

        self.assertEqual(cache_sweep.human(500), "500 B")
        self.assertEqual(cache_sweep.human(1500), "1.5 KB")
        self.assertEqual(cache_sweep.human(2_500_000), "2.5 MB")

    def test_preview_does_not_delete_and_apply_reclaims_stale_while_keeping_warm_deps(
        self,
    ) -> None:
        now = time.time()
        old = now - 10 * 86400.0
        fresh = now - 60.0

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tdir = root / "target"
            debug = tdir / "debug"
            inc = debug / "incremental"
            build = debug / "build"

            # Stale mutants directory
            mutants = tdir / "mutants"
            mutants.mkdir(parents=True)
            (mutants / "run.log").write_bytes(b"m" * 200)

            # Incremental: one stale, one fresh
            stale_inc = inc / "hpc_compose-old"
            fresh_inc = inc / "hpc_compose-new"
            stale_inc.mkdir(parents=True)
            fresh_inc.mkdir(parents=True)
            (stale_inc / "s.bin").write_bytes(b"a" * 300)
            (fresh_inc / "s.bin").write_bytes(b"b" * 300)
            _set_mtime_tree(stale_inc, old)
            _set_mtime_tree(fresh_inc, fresh)

            # Own crate: one stale hash, one fresh hash
            own_old = _make_build_unit(
                build / "hpc-compose", "h1", payload_bytes=400, mtime=old
            )
            own_new = _make_build_unit(
                build / "hpc-compose", "h2", payload_bytes=400, mtime=fresh
            )

            # Third-party crate: two hashes in same slot, both old -> newest MUST survive!
            dep_older = _make_build_unit(
                build / "serde", "d1", payload_bytes=500, mtime=old - 100
            )
            dep_newest = _make_build_unit(
                build / "serde", "d2", payload_bytes=500, mtime=old
            )

            # Preview mode must report items without deleting anything.
            out_preview = io.StringIO()
            with patch("sys.stdout", out_preview):
                rc = cache_sweep.main(
                    [
                        "--mode",
                        "preview",
                        "--days",
                        "3",
                        "--max-size",
                        "3GB",
                        "--repo-root",
                        str(root),
                        "--target-dir",
                        str(tdir),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertIn("would reclaim=", out_preview.getvalue())
            for path in (mutants, stale_inc, fresh_inc, own_old, own_new, dep_older, dep_newest):
                self.assertTrue(path.exists(), f"preview must not delete {path}")

            # Apply mode removes stale mutants/incremental/own-crate/superseded-dep-hash
            # while preserving fresh own-crate, fresh incremental, and newest third-party unit.
            out_apply = io.StringIO()
            with patch("sys.stdout", out_apply):
                rc = cache_sweep.main(
                    [
                        "--mode",
                        "apply",
                        "--days",
                        "3",
                        "--max-size",
                        "3GB",
                        "--repo-root",
                        str(root),
                        "--target-dir",
                        str(tdir),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertIn("Total reclaimed:", out_apply.getvalue())
            for removed in (mutants, stale_inc, own_old, dep_older):
                self.assertFalse(removed.exists(), f"apply should have removed {removed}")
            for kept in (fresh_inc, own_new, dep_newest):
                self.assertTrue(kept.exists(), f"apply must keep warm artifact {kept}")

    def test_budget_trims_doc_and_fresh_duplicates_when_over_limit(self) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tdir = root / "target"
            debug = tdir / "debug"
            doc = tdir / "doc"
            doc.mkdir(parents=True)
            (doc / "index.html").write_bytes(b"d" * 2000)

            # Two fresh own-crate hashes in the same unit slot: older becomes budget candidate.
            own_dup = _make_build_unit(
                debug / "build" / "hpc-compose", "h1", payload_bytes=2000, mtime=now - 20
            )
            own_latest = _make_build_unit(
                debug / "build" / "hpc-compose", "h2", payload_bytes=500, mtime=now - 5
            )
            # Two fresh incremental sessions with same prefix: older becomes budget candidate.
            inc = debug / "incremental"
            inc_dup = inc / "hpc_compose-111"
            inc_latest = inc / "hpc_compose-222"
            inc_dup.mkdir(parents=True)
            inc_latest.mkdir(parents=True)
            (inc_dup / "a.bin").write_bytes(b"i" * 2000)
            (inc_latest / "a.bin").write_bytes(b"i" * 500)
            _set_mtime_tree(inc_dup, now - 20)
            _set_mtime_tree(inc_latest, now - 5)

            out = io.StringIO()
            with patch("sys.stdout", out):
                rc = cache_sweep.main(
                    [
                        "--mode",
                        "apply",
                        "--days",
                        "30",
                        "--max-size",
                        "1500B",
                        "--repo-root",
                        str(root),
                        "--target-dir",
                        str(tdir),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertFalse(doc.exists(), "doc/ should be trimmed when over budget")
            self.assertFalse(own_dup.exists(), "duplicate own-crate unit should trim under budget")
            self.assertFalse(inc_dup.exists(), "duplicate incremental dir should trim under budget")
            self.assertTrue(own_latest.exists(), "newest own-crate unit must remain")
            self.assertTrue(inc_latest.exists(), "newest incremental session must remain")

    def test_installed_mode_prunes_orphaned_toolchain_units_and_mismatched_rustc_info(
        self,
    ) -> None:
        now = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Target 1: matching .rustc_info.json with two rustc fingerprint IDs -> prune older ID
            t1 = root / "target"
            t1.mkdir(parents=True)
            (t1 / ".rustc_info.json").write_text(
                json.dumps({"rustc_version": "rustc 1.100.1 (abc 2026-12-01)"}),
                encoding="utf-8",
            )
            old_tc_unit = _make_build_unit(
                t1 / "debug" / "build" / "serde",
                "old",
                payload_bytes=400,
                mtime=now - 500,
                rustc_id=1001,
            )
            new_tc_unit = _make_build_unit(
                t1 / "debug" / "build" / "serde",
                "new",
                payload_bytes=400,
                mtime=now - 10,
                rustc_id=2002,
            )

            # Target 2 (companion): mismatched .rustc_info.json -> drop build/ and incremental/
            t2 = root / "companions" / "hpc-compose-bar" / "target"
            t2.mkdir(parents=True)
            (t2 / ".rustc_info.json").write_text(
                json.dumps({"rustc_version": "rustc 1.99.0 (old 2026-10-01)"}),
                encoding="utf-8",
            )
            stale_build = _make_build_unit(
                t2 / "debug" / "build" / "hpc-compose-bar",
                "u1",
                payload_bytes=300,
                mtime=now - 10,
                rustc_id=999,
            )

            out = io.StringIO()
            with (
                patch(
                    "cache_sweep.subprocess.check_output",
                    return_value="rustc 1.100.1 (abc 2026-12-01)\nbinary: rustc\n",
                ),
                patch("sys.stdout", out),
            ):
                rc = cache_sweep.main(
                    [
                        "--mode",
                        "installed",
                        "--days",
                        "0",
                        "--max-size",
                        "0",
                        "--repo-root",
                        str(root),
                        "--target-dir",
                        str(t1),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertFalse(old_tc_unit.exists())
            self.assertTrue(new_tc_unit.exists())
            self.assertFalse(stale_build.parent.parent.exists())
            self.assertIn("Total reclaimed:", out.getvalue())

    def test_rejects_negative_days_and_invalid_max_size(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            err = io.StringIO()
            with patch("sys.stderr", err):
                rc = cache_sweep.main(
                    ["--mode", "preview", "--days", "-1", "--repo-root", tmp]
                )
            self.assertEqual(rc, 1)
            self.assertIn("non-negative", err.getvalue())

            err2 = io.StringIO()
            with patch("sys.stderr", err2):
                rc2 = cache_sweep.main(
                    ["--mode", "preview", "--max-size", "not-a-size", "--repo-root", tmp]
                )
            self.assertEqual(rc2, 1)
            self.assertIn("invalid max_size", err2.getvalue())


if __name__ == "__main__":
    unittest.main()

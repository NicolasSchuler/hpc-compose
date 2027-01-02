"""Syntax and unit tests for `scripts/lib/devcluster_common.sh` and dev-cluster shell harnesses."""

from __future__ import annotations

import os
import stat
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
COMMON_LIB = REPO_ROOT / "scripts" / "lib" / "devcluster_common.sh"

SHELL_TARGETS = (
    REPO_ROOT / "scripts" / "lib" / "devcluster_common.sh",
    REPO_ROOT / "scripts" / "devcluster_engine.sh",
    REPO_ROOT / "scripts" / "devcluster.sh",
    REPO_ROOT / "scripts" / "devcluster_e2e.sh",
    REPO_ROOT / "scripts" / "devcluster_remote_e2e.sh",
    REPO_ROOT / "scripts" / "devcluster_otp_e2e.sh",
    REPO_ROOT / "scripts" / "devcluster_case.sh",
    REPO_ROOT / "scripts" / "devcluster_local_case.sh",
    REPO_ROOT / "scripts" / "devcluster_eval_drills.sh",
    REPO_ROOT / "scripts" / "devcluster_collect_evidence.sh",
    REPO_ROOT / "scripts" / "remote_gpu_e2e.sh",
    REPO_ROOT / "scripts" / "benchmark" / "pilot_preflight.sh",
    REPO_ROOT / "scripts" / "ci" / "check_shell_scripts.sh",
)


def _available_bashes() -> list[str]:
    shells: list[str] = ["bash"]
    if Path("/bin/bash").is_file():
        shells.append("/bin/bash")
    return shells


class DevclusterShellLibTests(unittest.TestCase):
    def test_all_shell_scripts_pass_syntax_check_under_bash_and_system_bash(self) -> None:
        for shell in _available_bashes():
            for script in SHELL_TARGETS:
                proc = subprocess.run(
                    [shell, "-n", str(script)],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(
                    proc.returncode,
                    0,
                    f"{shell} -n failed on {script}: {proc.stderr}",
                )

    def test_common_lib_sources_cleanly_and_parses_job_ids_and_ssh_options(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Directory name deliberately includes digits to guard against grep filename leakage.
            log_dir = root / "remote-reads-999999"
            log_dir.mkdir()
            up_out = log_dir / "up.out"
            up_err = log_dir / "up.err"
            up_out.write_text("rendering spec...\nSubmitted batch job 4242\n", encoding="utf-8")
            up_err.write_text("warning: nothing fatal\n", encoding="utf-8")

            script = f"""
set -euo pipefail
source "{COMMON_LIB}"
note "hello note"
pass "hello pass"
jid_files="$(parse_submitted_job_id "{up_out}" "{up_err}")"
jid_text="$(parse_submitted_job_id_from_text "foo\nSubmitted batch job 7711\nbar")"
jid_none="$(parse_submitted_job_id_from_text "no submission here")"
opts=(-p 2222 -i "/tmp/my key" -o BatchMode=yes)
env_str="$(devcluster_build_ssh_opts_env "${{opts[@]}}")"
rsync_cmd="$(devcluster_format_rsync_ssh_command "${{opts[@]}}")"
printf 'FILES=%s\nTEXT=%s\nNONE=%s\nENV=%s\nRSYNC=%s\n' "$jid_files" "$jid_text" "$jid_none" "$env_str" "$rsync_cmd"
"""
            for shell in _available_bashes():
                proc = subprocess.run(
                    [shell, "-c", script],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(proc.returncode, 0, f"{shell} failed: {proc.stderr}")
                self.assertIn("hello note", proc.stdout)
                self.assertIn("hello pass", proc.stdout)
                self.assertIn("FILES=4242", proc.stdout)
                self.assertIn("TEXT=7711", proc.stdout)
                self.assertIn("NONE=\n", proc.stdout)
                self.assertIn("ENV=-p 2222 -i /tmp/my key -o BatchMode=yes", proc.stdout)
                self.assertIn(r"RSYNC=ssh -p 2222 -i /tmp/my\ key -o BatchMode=yes", proc.stdout)

    def test_resolve_binary_honors_env_override_and_cargo_target_dir_mtime(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target_dir = root / "custom-target"
            rel_bin = target_dir / "release" / "hpc-compose"
            dbg_bin = target_dir / "debug" / "hpc-compose"
            override_bin = root / "override-bin"
            for path in (rel_bin, dbg_bin, override_bin):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("#!/usr/bin/env bash\necho 'hpc-compose 0.5.4'\n", encoding="utf-8")
                path.chmod(path.stat().st_mode | stat.S_IXUSR)

            # Make debug newer than release so mtime precedence picks debug.
            now = time.time()
            os.utime(rel_bin, (now - 100, now - 100))
            os.utime(dbg_bin, (now, now))

            env = {
                **os.environ,
                "CARGO_TARGET_DIR": str(target_dir),
            }
            env.pop("HPC_COMPOSE_BIN", None)
            proc = subprocess.run(
                [
                    "bash",
                    "-c",
                    f'set -euo pipefail; source "{COMMON_LIB}"; devcluster_resolve_binary "{root}"',
                ],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout.strip(), str(dbg_bin))

            env["HPC_COMPOSE_BIN"] = str(override_bin)
            proc_override = subprocess.run(
                [
                    "bash",
                    "-c",
                    f'set -euo pipefail; source "{COMMON_LIB}"; devcluster_resolve_binary "{root}"',
                ],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            self.assertEqual(proc_override.returncode, 0, proc_override.stderr)
            self.assertEqual(proc_override.stdout.strip(), str(override_bin))

    def test_dead_helpers_and_avoidable_shellcheck_disables_stay_removed(self) -> None:
        e2e_text = (REPO_ROOT / "scripts" / "devcluster_e2e.sh").read_text(encoding="utf-8")
        self.assertNotIn("sacct_job_count", e2e_text)
        self.assertNotIn("wait_for_sacct_count_stable", e2e_text)
        self.assertNotRegex(e2e_text, r"# --- 3a'+")
        self.assertIn("main \"$@\"", e2e_text)

        remote_text = (REPO_ROOT / "scripts" / "devcluster_remote_e2e.sh").read_text(encoding="utf-8")
        self.assertNotIn("asroot()", remote_text)
        self.assertNotIn("shellcheck disable=SC2086", remote_text)

        drills_text = (REPO_ROOT / "scripts" / "devcluster_eval_drills.sh").read_text(encoding="utf-8")
        self.assertNotIn("shellcheck disable=SC1091", drills_text)


if __name__ == "__main__":
    unittest.main()

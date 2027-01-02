#!/usr/bin/env python3
"""Report installed local dev/QA tool versions against pinned versions in justfile."""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

JUSTFILE_PIN_RE = re.compile(r'^([A-Z0-9_]+_VERSION)\s*:=\s*"([^"]+)"\s*$', re.MULTILINE)
SEMVER_RE = re.compile(r"\bv?(\d+\.\d+\.\d+)\b")


@dataclass(frozen=True)
class ToolSpec:
    name: str
    pin_var: str
    command: tuple[str, ...]


TOOL_SPECS: tuple[ToolSpec, ...] = (
    ToolSpec("rustc", "RUST_TOOLCHAIN_VERSION", ("rustc", "--version")),
    ToolSpec("actionlint", "ACTIONLINT_VERSION", ("actionlint", "--version")),
    ToolSpec("shellcheck", "SHELLCHECK_VERSION", ("shellcheck", "--version")),
    ToolSpec("ruff", "RUFF_VERSION", ("ruff", "--version")),
    ToolSpec("mdbook", "MDBOOK_VERSION", ("mdbook", "--version")),
    ToolSpec("lychee", "LYCHEE_VERSION", ("lychee", "--version")),
    ToolSpec("typos", "TYPOS_VERSION", ("typos", "--version")),
    ToolSpec("pa11y-ci", "PA11Y_CI_VERSION", ("pa11y-ci", "--version")),
    ToolSpec("markdownlint-cli2", "MARKDOWNLINT_CLI2_VERSION", ("markdownlint-cli2", "--help")),
    ToolSpec("cargo-deny", "CARGO_DENY_VERSION", ("cargo", "deny", "--version")),
    ToolSpec("cargo-llvm-cov", "CARGO_LLVM_COV_VERSION", ("cargo", "llvm-cov", "--version")),
    ToolSpec("cargo-nextest", "CARGO_NEXTEST_VERSION", ("cargo", "nextest", "--version")),
)


@dataclass(frozen=True)
class ToolStatus:
    name: str
    pinned: str
    installed: str | None
    status: str


def parse_justfile_version_pins(justfile_text: str) -> dict[str, str]:
    pins: dict[str, str] = {}
    for match in JUSTFILE_PIN_RE.finditer(justfile_text):
        key, val = match.group(1), match.group(2)
        if key in pins:
            raise ValueError(f"duplicate version pin '{key}' in justfile")
        pins[key] = val
    return pins


def probe_tool(spec: ToolSpec, pinned: str) -> ToolStatus:
    if shutil.which(spec.command[0]) is None:
        return ToolStatus(spec.name, pinned, None, "missing")
    proc = subprocess.run(list(spec.command), text=True, capture_output=True, check=False)
    combined = f"{proc.stdout}\n{proc.stderr}"
    match = SEMVER_RE.search(combined)
    if match is None or (spec.command[0] == "cargo" and proc.returncode != 0):
        return ToolStatus(spec.name, pinned, None, "missing")
    installed = match.group(1)
    status = "ok" if installed == pinned else "drift"
    return ToolStatus(spec.name, pinned, installed, status)


def query_git_hooks_path(repo_root: Path) -> str:
    hooks = subprocess.run(
        ["git", "-C", str(repo_root), "config", "--get", "core.hooksPath"],
        text=True,
        capture_output=True,
        check=False,
    )
    if hooks.returncode == 0 and hooks.stdout.strip():
        return hooks.stdout.strip()
    return "(not set; opt in via `git config core.hooksPath .githooks`)"


def build_parser() -> argparse.ArgumentParser:
    default_justfile = Path(__file__).resolve().parents[1] / "justfile"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--justfile",
        type=Path,
        default=default_justfile,
        help="Path to justfile containing *_VERSION pins.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    justfile_path: Path = args.justfile
    try:
        pins = parse_justfile_version_pins(justfile_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as err:
        print(f"failed to load version pins from {justfile_path}: {err}", file=sys.stderr)
        return 1

    missing_pins = [spec.pin_var for spec in TOOL_SPECS if spec.pin_var not in pins]
    if missing_pins:
        print(
            f"missing required version pins in {justfile_path}: {', '.join(missing_pins)}",
            file=sys.stderr,
        )
        return 1

    print(f"{'TOOL':<20} {'PINNED':<12} {'INSTALLED':<14} STATUS")
    drift = 0
    missing = 0
    for spec in TOOL_SPECS:
        result = probe_tool(spec, pins[spec.pin_var])
        if result.status == "drift":
            drift += 1
        elif result.status == "missing":
            missing += 1
        installed_display = result.installed if result.installed is not None else "-"
        print(f"{result.name:<20} {result.pinned:<12} {installed_display:<14} {result.status}")

    print()
    print(f"CARGO_TARGET_DIR = {os.environ.get('CARGO_TARGET_DIR', '(default)')}")
    print(f"git core.hooksPath = {query_git_hooks_path(justfile_path.resolve().parent)}")
    if drift or missing:
        print(
            f"\nSummary: {drift} drifted, {missing} missing (non-fatal; see `just bootstrap`)."
        )
    else:
        print("\nSummary: all pinned dev/QA tools match CI versions.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

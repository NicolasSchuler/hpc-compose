#!/usr/bin/env python3
"""Filter inline #[cfg(test)] code out of LCOV reports for production-only coverage.

cargo-llvm-cov excludes standalone `tests.rs` files when configured, but inline
`#[cfg(test)] mod tests { ... }` blocks inside production `.rs` files remain in
the denominator and inflate reported coverage. This tool parses Rust source
files to locate `#[cfg(test)]` items (inline test modules, test-only helpers,
and test-only imports) and filters their `DA`, `FN`/`FNDA`, and `BRDA` entries
out of an LCOV tracefile.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from lib.rust_cfg_test import (  # noqa: E402  # standalone scripts directory added to sys.path above
    find_cfg_test_ranges,
    is_cfg_test_predicate,
)


@dataclass
class MetricCounts:
    covered: int = 0
    total: int = 0

    @property
    def percent(self) -> float:
        if self.total == 0:
            return 100.0
        return (self.covered / self.total) * 100.0

    def add(self, other: MetricCounts) -> None:
        self.covered += other.covered
        self.total += other.total

    def to_dict(self) -> dict[str, int | float]:
        return {
            "covered": self.covered,
            "total": self.total,
            "percent": round(self.percent, 2),
        }


@dataclass
class FileCoverage:
    path: str
    lines: MetricCounts = field(default_factory=MetricCounts)
    functions: MetricCounts = field(default_factory=MetricCounts)
    instantiations: MetricCounts = field(default_factory=MetricCounts)
    branches: MetricCounts = field(default_factory=MetricCounts)
    excluded_test_lines: int = 0
    excluded_test_functions: int = 0
    excluded_test_branches: int = 0


@dataclass
class CoverageReport:
    lines: MetricCounts = field(default_factory=MetricCounts)
    functions: MetricCounts = field(default_factory=MetricCounts)
    instantiations: MetricCounts = field(default_factory=MetricCounts)
    branches: MetricCounts = field(default_factory=MetricCounts)
    raw_lines: MetricCounts = field(default_factory=MetricCounts)
    excluded_test_lines: int = 0
    excluded_test_functions: int = 0
    excluded_test_branches: int = 0
    excluded_test_files: int = 0
    files: list[FileCoverage] = field(default_factory=list)
    by_module: dict[str, MetricCounts] = field(default_factory=dict)
    filtered_lcov: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "production": {
                "lines": self.lines.to_dict(),
                "functions": self.functions.to_dict(),
                "instantiations": self.instantiations.to_dict(),
                "branches": self.branches.to_dict(),
            },
            "raw_before_inline_test_filter": {
                "lines": self.raw_lines.to_dict(),
            },
            "excluded": {
                "inline_test_lines": self.excluded_test_lines,
                "inline_test_functions": self.excluded_test_functions,
                "inline_test_branches": self.excluded_test_branches,
                "test_files": self.excluded_test_files,
            },
            "modules": {
                name: counts.to_dict()
                for name, counts in sorted(self.by_module.items())
            },
        }


def _line_in_ranges(line_no: int, ranges: list[tuple[int, int]]) -> bool:
    for start, end in ranges:
        if line_no < start:
            return False
        if start <= line_no <= end:
            return True
    return False


def _is_standalone_test_file(rel_path: str) -> bool:
    norm = rel_path.replace("\\", "/")
    parts = norm.split("/")
    if not parts:
        return False
    if parts[0] == "tests":
        return True
    if parts[-1] == "tests.rs" or parts[-1].endswith("_tests.rs"):
        return True
    return "tests" in parts[:-1]


def _module_bucket(rel_path: str) -> str:
    norm = rel_path.replace("\\", "/").removeprefix("src/")
    if norm.startswith("commands/runtime/"):
        return "commands/runtime"
    parts = norm.split("/")
    return parts[0] if parts else norm


def _resolve_source_path(sf_path: str, repo_root: Path) -> tuple[str, Path]:
    raw = Path(sf_path)
    if raw.is_absolute():
        resolved = raw
        try:
            rel = raw.resolve().relative_to(repo_root.resolve()).as_posix()
        except ValueError:
            rel = sf_path.replace("\\", "/")
    else:
        resolved = repo_root / raw
        rel = raw.as_posix()
    return rel, resolved


def _parse_fn_line(line: str) -> tuple[int, str] | None:
    payload = line[3:]
    parts = payload.split(",", 2)
    if len(parts) == 2:
        fn_line_str, fn_name = parts
    elif len(parts) == 3 and parts[1].isdigit():
        fn_line_str, _, fn_name = parts
    else:
        fn_line_str, sep, fn_name = payload.partition(",")
        if not sep:
            return None
    try:
        return int(fn_line_str), fn_name
    except ValueError:
        return None


def _process_lcov_record(
    rec_lines: list[str],
    *,
    sf_raw: str,
    rel_path: str,
    test_ranges: list[tuple[int, int]],
    raw_lines: MetricCounts,
) -> tuple[FileCoverage, str]:
    file_cov = FileCoverage(path=rel_path)
    excluded_fn_names: set[str] = set()
    kept_fn_lines: list[str] = []
    kept_fnda_lines: list[str] = []
    kept_da_lines: list[str] = []
    kept_brda_lines: list[str] = []
    fn_hits_by_name: dict[str, int] = {}
    fn_line_by_name: dict[str, int] = {}
    fn_hits_by_line: dict[int, int] = {}
    unmapped_fn_hits: dict[str, int] = {}

    # First pass: collect FN definitions so FNDA can be filtered consistently
    # and deduplicated by (file, start_line) to match LLVM's `functions`
    # metric rather than per-crate-hash / generic `instantiations`.
    for line in rec_lines:
        if not line.startswith("FN:"):
            continue
        parsed = _parse_fn_line(line)
        if parsed is None:
            kept_fn_lines.append(line)
            continue
        fn_line, fn_name = parsed
        if _line_in_ranges(fn_line, test_ranges):
            excluded_fn_names.add(fn_name)
            file_cov.excluded_test_functions += 1
        else:
            kept_fn_lines.append(line)
            fn_hits_by_name.setdefault(fn_name, 0)
            fn_line_by_name[fn_name] = fn_line
            fn_hits_by_line.setdefault(fn_line, 0)

    for line in rec_lines:
        if line.startswith("FNDA:"):
            hits_str, _, fn_name = line[5:].partition(",")
            if fn_name in excluded_fn_names:
                continue
            try:
                hits = int(hits_str)
            except ValueError:
                continue
            kept_fnda_lines.append(line)
            fn_hits_by_name[fn_name] = max(fn_hits_by_name.get(fn_name, 0), hits)
            fn_line = fn_line_by_name.get(fn_name)
            if fn_line is not None:
                fn_hits_by_line[fn_line] = fn_hits_by_line.get(fn_line, 0) + hits
            else:
                unmapped_fn_hits[fn_name] = unmapped_fn_hits.get(fn_name, 0) + hits
        elif line.startswith("DA:"):
            parts = line[3:].split(",")
            if len(parts) < 2:
                continue
            try:
                line_no = int(parts[0])
                hits = int(parts[1])
            except ValueError:
                continue
            raw_lines.total += 1
            if hits > 0:
                raw_lines.covered += 1
            if _line_in_ranges(line_no, test_ranges):
                file_cov.excluded_test_lines += 1
                continue
            kept_da_lines.append(line)
            file_cov.lines.total += 1
            if hits > 0:
                file_cov.lines.covered += 1
        elif line.startswith("BRDA:"):
            parts = line[5:].split(",")
            if len(parts) < 4:
                continue
            try:
                line_no = int(parts[0])
            except ValueError:
                continue
            if _line_in_ranges(line_no, test_ranges):
                file_cov.excluded_test_branches += 1
                continue
            kept_brda_lines.append(line)
            file_cov.branches.total += 1
            taken = parts[3].strip()
            if taken != "-" and taken.isdigit() and int(taken) > 0:
                file_cov.branches.covered += 1

    file_cov.functions.total = len(fn_hits_by_line) + len(unmapped_fn_hits)
    file_cov.functions.covered = sum(
        1 for hits in fn_hits_by_line.values() if hits > 0
    ) + sum(1 for hits in unmapped_fn_hits.values() if hits > 0)
    file_cov.instantiations.total = len(fn_hits_by_name)
    file_cov.instantiations.covered = sum(1 for hits in fn_hits_by_name.values() if hits > 0)

    out_lines = [
        f"SF:{sf_raw}",
        *kept_fn_lines,
        *kept_fnda_lines,
        f"FNF:{file_cov.instantiations.total}",
        f"FNH:{file_cov.instantiations.covered}",
        *kept_da_lines,
        f"LF:{file_cov.lines.total}",
        f"LH:{file_cov.lines.covered}",
    ]
    if kept_brda_lines:
        out_lines.extend(
            [*kept_brda_lines, f"BRF:{file_cov.branches.total}", f"BRH:{file_cov.branches.covered}"]
        )
    out_lines.append("end_of_record")
    return file_cov, "\n".join(out_lines)


def filter_lcov(
    lcov_text: str,
    *,
    repo_root: Path,
    ignore_filename_regexes: Iterable[str] = (),
    src_only: bool = True,
) -> CoverageReport:
    """Parse LCOV text, drop standalone test files and inline `#[cfg(test)]` code."""
    compiled_ignores = [re.compile(pattern) for pattern in ignore_filename_regexes]
    report = CoverageReport()
    filtered_chunks: list[str] = []
    range_cache: dict[Path, list[tuple[int, int]]] = {}

    for raw_record in lcov_text.split("end_of_record"):
        rec_lines = [line for line in raw_record.splitlines() if line.strip()]
        if not rec_lines:
            continue

        sf_line = next((line for line in rec_lines if line.startswith("SF:")), None)
        if sf_line is None:
            continue
        sf_raw = sf_line[3:].strip()
        rel_path, fs_path = _resolve_source_path(sf_raw, repo_root)

        if src_only and not rel_path.startswith("src/"):
            continue
        if any(rx.search(rel_path) or rx.search(sf_raw) for rx in compiled_ignores):
            continue
        if _is_standalone_test_file(rel_path):
            report.excluded_test_files += 1
            continue

        if fs_path in range_cache:
            test_ranges = range_cache[fs_path]
        elif fs_path.is_file() and fs_path.suffix == ".rs":
            test_ranges = find_cfg_test_ranges(fs_path.read_text(encoding="utf-8"))
            range_cache[fs_path] = test_ranges
        else:
            test_ranges = []

        file_cov, chunk = _process_lcov_record(
            rec_lines,
            sf_raw=sf_raw,
            rel_path=rel_path,
            test_ranges=test_ranges,
            raw_lines=report.raw_lines,
        )
        report.lines.add(file_cov.lines)
        report.functions.add(file_cov.functions)
        report.instantiations.add(file_cov.instantiations)
        report.branches.add(file_cov.branches)
        report.excluded_test_lines += file_cov.excluded_test_lines
        report.excluded_test_functions += file_cov.excluded_test_functions
        report.excluded_test_branches += file_cov.excluded_test_branches
        report.files.append(file_cov)
        report.by_module.setdefault(_module_bucket(rel_path), MetricCounts()).add(file_cov.lines)
        filtered_chunks.append(chunk)

    report.filtered_lcov = ("\n".join(filtered_chunks) + "\n") if filtered_chunks else ""
    return report


def _format_human(report: CoverageReport, *, by_module: bool) -> str:
    lines_out = [
        "Production-only coverage (inline #[cfg(test)] modules excluded):",
        (
            f"  lines:     {report.lines.covered}/{report.lines.total} ({report.lines.percent:.2f}%)"
            f"  [raw incl. inline tests: {report.raw_lines.covered}/{report.raw_lines.total}"
            f" ({report.raw_lines.percent:.2f}%)]"
        ),
        (
            f"  functions: {report.functions.covered}/{report.functions.total}"
            f" ({report.functions.percent:.2f}%)"
            f"  [instantiations: {report.instantiations.covered}/{report.instantiations.total}"
            f" ({report.instantiations.percent:.2f}%)]"
        ),
    ]
    if report.branches.total > 0:
        lines_out.append(
            f"  branches:  {report.branches.covered}/{report.branches.total}"
            f" ({report.branches.percent:.2f}%)"
        )
    lines_out.append(
        f"  excluded:  {report.excluded_test_lines} inline test lines, "
        f"{report.excluded_test_functions} inline test functions, "
        f"{report.excluded_test_files} standalone test files"
    )
    if by_module and report.by_module:
        lines_out.append("  by module (production lines):")
        for module, counts in sorted(
            report.by_module.items(), key=lambda item: (item[1].percent, item[0])
        ):
            lines_out.append(
                f"    {module:<24} {counts.covered:>6}/{counts.total:<6} ({counts.percent:5.1f}%)"
            )
    return "\n".join(lines_out)


def _check_floors(report: CoverageReport, args: argparse.Namespace) -> list[str]:
    failures: list[str] = []
    if args.fail_under_lines is not None and report.lines.percent < args.fail_under_lines:
        failures.append(
            f"production line coverage {report.lines.percent:.2f}% < floor {args.fail_under_lines:.2f}%"
        )
    if args.fail_under_functions is not None:
        if report.functions.total == 0:
            failures.append(
                "production function coverage floor requested (--fail-under-functions), "
                "but LCOV contains no FN/FNDA function records"
            )
        elif report.functions.percent < args.fail_under_functions:
            failures.append(
                f"production function coverage {report.functions.percent:.2f}% < floor {args.fail_under_functions:.2f}%"
            )
    if args.fail_under_branches is not None:
        if report.branches.total == 0:
            failures.append(
                "production branch coverage floor requested (--fail-under-branches), "
                "but LCOV contains no BRDA branch records"
            )
        elif report.branches.percent < args.fail_under_branches:
            failures.append(
                f"production branch coverage {report.branches.percent:.2f}% < floor {args.fail_under_branches:.2f}%"
            )
    return failures


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Report production-only coverage by filtering inline #[cfg(test)] blocks from LCOV."
    )
    parser.add_argument("lcov", type=Path, help="Path to input LCOV file (e.g. lcov.info)")
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="Repository root for resolving source files",
    )
    parser.add_argument(
        "--ignore-filename-regex",
        action="append",
        default=[],
        help="Exclude files matching regex (repeatable, mirrors cargo llvm-cov)",
    )
    parser.add_argument(
        "--all-files",
        action="store_true",
        help="Include non-src/ LCOV records instead of scoping to src/",
    )
    parser.add_argument("--fail-under-lines", type=float, default=None)
    parser.add_argument("--fail-under-functions", type=float, default=None)
    parser.add_argument("--fail-under-branches", type=float, default=None)
    parser.add_argument(
        "--by-module",
        action="store_true",
        help="Print per-module production line coverage sorted weakest-first",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit machine-readable JSON summary instead of text",
    )
    parser.add_argument(
        "--write-filtered",
        type=Path,
        default=None,
        help="Write the filtered production-only LCOV tracefile to PATH",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if not args.lcov.is_file():
        print(f"error: LCOV file not found: {args.lcov}", file=sys.stderr)
        return 2

    lcov_text = args.lcov.read_text(encoding="utf-8")
    report = filter_lcov(
        lcov_text,
        repo_root=args.repo_root,
        ignore_filename_regexes=args.ignore_filename_regex,
        src_only=not args.all_files,
    )

    if not report.files:
        print(f"error: no matching LCOV records found in {args.lcov}", file=sys.stderr)
        return 1
    if report.lines.total == 0 and report.functions.total == 0:
        print(
            f"error: no instrumented production lines or functions found in {args.lcov}",
            file=sys.stderr,
        )
        return 1

    if args.write_filtered is not None:
        args.write_filtered.parent.mkdir(parents=True, exist_ok=True)
        args.write_filtered.write_text(report.filtered_lcov, encoding="utf-8")

    if args.json:
        print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    else:
        print(_format_human(report, by_module=args.by_module))

    failures = _check_floors(report, args)
    if failures:
        for msg in failures:
            print(f"error: {msg}", file=sys.stderr)
        return 1
    return 0


__all__ = [
    "CoverageReport",
    "FileCoverage",
    "MetricCounts",
    "_is_standalone_test_file",
    "build_parser",
    "filter_lcov",
    "find_cfg_test_ranges",
    "is_cfg_test_predicate",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())

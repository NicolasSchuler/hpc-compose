#!/usr/bin/env python3
"""Filter inline #[cfg(test)] code out of LCOV reports for production-only coverage.

cargo-llvm-cov excludes standalone `tests.rs` files when configured, but inline
`#[cfg(test)] mod tests { ... }` blocks inside production `.rs` files remain in
the denominator and inflate reported coverage (`TST-01`). This tool parses Rust
source files to locate `#[cfg(test)]` items (inline test modules, test-only
helpers, and test-only imports) and filters their `DA`, `FN`/`FNDA`, and `BRDA`
entries out of an LCOV tracefile.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import sys
from typing import Iterable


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


def _split_top_level_commas(text: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    start = 0
    in_str = False
    escaped = False
    for idx, ch in enumerate(text):
        if in_str:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth = max(0, depth - 1)
        elif ch == "," and depth == 0:
            part = text[start:idx].strip()
            if part:
                parts.append(part)
            start = idx + 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _strip_rust_comments(text: str) -> str:
    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        if text[i : i + 2] == "//":
            nl = text.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            out.append(" ")
        elif text[i : i + 2] == "/*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if text[i : i + 2] == "/*":
                    depth += 1
                    i += 2
                elif text[i : i + 2] == "*/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            out.append(" ")
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


def is_cfg_test_predicate(expr: str) -> bool:
    """Return True iff a Rust `cfg(...)` predicate holds ONLY under `cfg(test)`."""
    cleaned = _strip_rust_comments(expr).strip()
    if cleaned == "test":
        return True
    match = re.fullmatch(r"(not|all|any)\s*\((.*)\)", cleaned, flags=re.DOTALL)
    if not match:
        return False
    op, inner = match.group(1), match.group(2)
    if op == "not":
        return False
    args = _split_top_level_commas(inner)
    if not args:
        return False
    if op == "all":
        return any(is_cfg_test_predicate(arg) for arg in args)
    # op == "any"
    return all(is_cfg_test_predicate(arg) for arg in args)


def _is_cfg_test_attribute(attr_inner: str) -> bool:
    cleaned = _strip_rust_comments(attr_inner).strip()
    match = re.fullmatch(r"cfg\s*\((.*)\)", cleaned, flags=re.DOTALL)
    if not match:
        return False
    return is_cfg_test_predicate(match.group(1))


@dataclass(frozen=True)
class _Token:
    kind: str  # "ident", "punct", "str", "other"
    text: str
    start_line: int
    end_line: int


def _tokenize_rust(source: str) -> list[_Token]:
    """Tokenize Rust source accurately enough to track attributes, items, and braces."""
    tokens: list[_Token] = []
    i = 0
    n = len(source)
    line = 1

    while i < n:
        ch = source[i]

        # Whitespace
        if ch.isspace():
            if ch == "\n":
                line += 1
            i += 1
            continue

        # Line comment
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            nl = source.find("\n", i + 2)
            if nl == -1:
                break
            line += 1
            i = nl + 1
            continue

        # Nested block comment
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if source[i : i + 2] == "/*":
                    depth += 1
                    i += 2
                elif source[i : i + 2] == "*/":
                    depth -= 1
                    i += 2
                else:
                    if source[i] == "\n":
                        line += 1
                    i += 1
            continue

        # Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#
        raw_prefix = 0
        if ch == "r":
            raw_prefix = 1
        elif ch in ("b", "c") and i + 1 < n and source[i + 1] == "r":
            raw_prefix = 2
        if raw_prefix:
            j = i + raw_prefix
            hashes = 0
            while j < n and source[j] == "#":
                hashes += 1
                j += 1
            if j < n and source[j] == '"':
                start_line = line
                j += 1
                closing = '"' + ("#" * hashes)
                end_idx = source.find(closing, j)
                if end_idx == -1:
                    line += source.count("\n", j)
                    i = n
                else:
                    line += source.count("\n", j, end_idx)
                    i = end_idx + len(closing)
                tokens.append(_Token("str", "", start_line, line))
                continue

        # Byte/C string literal: b"...", c"..."
        if ch in ("b", "c") and i + 1 < n and source[i + 1] == '"':
            start_line = line
            i += 2
            while i < n:
                c = source[i]
                if c == "\\":
                    if i + 1 < n and source[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                if c == "\n":
                    line += 1
                elif c == '"':
                    i += 1
                    break
                i += 1
            tokens.append(_Token("str", "", start_line, line))
            continue

        # Normal string literal
        if ch == '"':
            start_line = line
            i += 1
            while i < n:
                c = source[i]
                if c == "\\":
                    if i + 1 < n and source[i + 1] == "\n":
                        line += 1
                    i += 2
                    continue
                if c == "\n":
                    line += 1
                elif c == '"':
                    i += 1
                    break
                i += 1
            tokens.append(_Token("str", "", start_line, line))
            continue

        # Byte char literal: b'x' or b'\x..'
        if ch == "b" and i + 1 < n and source[i + 1] == "'":
            start_line = line
            i += 2
            while i < n:
                if source[i] == "\\":
                    i += 2
                    continue
                if source[i] == "'":
                    i += 1
                    break
                if source[i] == "\n":
                    line += 1
                i += 1
            tokens.append(_Token("str", "", start_line, line))
            continue

        # Char literal vs lifetime ('a, 'static, '_)
        if ch == "'":
            if i + 1 < n and source[i + 1] == "\\":
                start_line = line
                i += 1
                while i < n:
                    if source[i] == "\\":
                        i += 2
                        continue
                    if source[i] == "'":
                        i += 1
                        break
                    if source[i] == "\n":
                        line += 1
                    i += 1
                tokens.append(_Token("str", "", start_line, line))
                continue
            if i + 2 < n and source[i + 1] != "\n" and source[i + 2] == "'":
                tokens.append(_Token("str", "", line, line))
                i += 3
                continue
            # Lifetime token: consume quote + optional ident so it does not confuse later scans.
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(_Token("other", source[i:j], line, line))
            i = j
            continue

        # Raw identifier r#ident or regular identifier
        if ch == "r" and i + 2 < n and source[i + 1] == "#" and (source[i + 2].isalpha() or source[i + 2] == "_"):
            j = i + 3
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(_Token("ident", source[i:j], line, line))
            i = j
            continue

        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(_Token("ident", source[i:j], line, line))
            i = j
            continue

        # Two-character punctuation relevant to match arms, paths, and type signatures
        if i + 1 < n and source[i : i + 2] in ("=>", "->", "::"):
            tokens.append(_Token("punct", source[i : i + 2], line, line))
            i += 2
            continue

        # Single-character punctuation relevant to attributes, items, and generics
        if ch in "#![](){};,=:<>" :
            tokens.append(_Token("punct", ch, line, line))
            i += 1
            continue

        i += 1

    return tokens


def _match_delim(tokens: list[_Token], open_idx: int, open_ch: str, close_ch: str) -> int:
    depth = 0
    idx = open_idx
    n = len(tokens)
    while idx < n:
        tok = tokens[idx]
        if tok.kind == "punct":
            if tok.text == open_ch:
                depth += 1
            elif tok.text == close_ch:
                depth -= 1
                if depth == 0:
                    return idx
        idx += 1
    return n - 1


def _attribute_inner_text(tokens: list[_Token], lbracket: int, rbracket: int) -> str:
    parts: list[str] = []
    for tok in tokens[lbracket + 1 : rbracket]:
        if tok.kind == "str":
            parts.append('""')
        else:
            parts.append(tok.text)
    return " ".join(parts)


def _merge_ranges(ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
    if not ranges:
        return []
    ordered = sorted(ranges)
    merged: list[tuple[int, int]] = [ordered[0]]
    for start, end in ordered[1:]:
        prev_start, prev_end = merged[-1]
        if start <= prev_end + 1:
            merged[-1] = (prev_start, max(prev_end, end))
        else:
            merged.append((start, end))
    return merged


def find_cfg_test_ranges(source: str) -> list[tuple[int, int]]:
    """Return sorted, merged inclusive 1-based line ranges gated by `#[cfg(test)]` or `#![cfg(test)]`."""
    tokens = _tokenize_rust(source)
    n = len(tokens)
    ranges: list[tuple[int, int]] = []
    i = 0

    while i < n:
        # Look for inner attribute `#![...]`.
        if (
            tokens[i].kind == "punct"
            and tokens[i].text == "#"
            and i + 2 < n
            and tokens[i + 1].kind == "punct"
            and tokens[i + 1].text == "!"
            and tokens[i + 2].kind == "punct"
            and tokens[i + 2].text == "["
        ):
            rbracket = _match_delim(tokens, i + 2, "[", "]")
            attr_text = _attribute_inner_text(tokens, i + 2, rbracket)
            if _is_cfg_test_attribute(attr_text):
                start_line = tokens[i].start_line
                brace_depth = 0
                j = rbracket + 1
                end_idx = n - 1
                while j < n:
                    tok = tokens[j]
                    if tok.kind == "punct":
                        if tok.text == "{":
                            brace_depth += 1
                        elif tok.text == "}":
                            if brace_depth == 0:
                                end_idx = j
                                j += 1
                                break
                            brace_depth -= 1
                    j += 1
                end_line = tokens[end_idx].end_line if end_idx < n else start_line
                ranges.append((start_line, end_line))
                i = j
                continue
            i = rbracket + 1
            continue

        # Look for outer attribute `#[...]`.
        if (
            tokens[i].kind == "punct"
            and tokens[i].text == "#"
            and i + 1 < n
            and tokens[i + 1].kind == "punct"
            and tokens[i + 1].text == "["
        ):
            rbracket = _match_delim(tokens, i + 1, "[", "]")
            attr_text = _attribute_inner_text(tokens, i + 1, rbracket)
            if _is_cfg_test_attribute(attr_text):
                start_line = tokens[i].start_line
                j = rbracket + 1
                # Skip any additional outer attributes attached to the same item.
                while (
                    j + 1 < n
                    and tokens[j].kind == "punct"
                    and tokens[j].text == "#"
                    and tokens[j + 1].kind == "punct"
                    and tokens[j + 1].text == "["
                ):
                    j = _match_delim(tokens, j + 1, "[", "]") + 1

                # Inspect item keyword (skipping visibility modifiers like `pub`, `pub(crate)`).
                k = j
                if k < n and tokens[k].kind == "ident" and tokens[k].text == "pub":
                    k += 1
                    if k < n and tokens[k].kind == "punct" and tokens[k].text == "(":
                        k = _match_delim(tokens, k, "(", ")") + 1
                saw_extern_crate = False
                while k < n and tokens[k].kind == "ident" and tokens[k].text in {
                    "unsafe",
                    "async",
                    "default",
                    "extern",
                }:
                    if (
                        tokens[k].text == "extern"
                        and k + 1 < n
                        and tokens[k + 1].kind == "ident"
                        and tokens[k + 1].text == "crate"
                    ):
                        saw_extern_crate = True
                        break
                    k += 1
                    if k < n and tokens[k].kind == "str":
                        k += 1
                item_kw = (
                    "extern_crate"
                    if saw_extern_crate
                    else (tokens[k].text if k < n and tokens[k].kind == "ident" else "")
                )
                if item_kw == "const":
                    m = k + 1
                    while m < n and tokens[m].kind == "ident" and tokens[m].text in {
                        "unsafe",
                        "async",
                        "extern",
                    }:
                        m += 1
                        if m < n and tokens[m].kind == "str":
                            m += 1
                    if m < n and tokens[m].kind == "ident" and tokens[m].text == "fn":
                        item_kw = "fn"

                semicolon_item = item_kw in {
                    "use",
                    "const",
                    "static",
                    "type",
                    "let",
                    "extern_crate",
                }
                block_or_semi_item = item_kw in {
                    "fn",
                    "mod",
                    "struct",
                    "enum",
                    "trait",
                    "impl",
                    "union",
                    "macro_rules",
                } or (k < n and tokens[k].kind == "punct" and tokens[k].text == "{")
                is_struct_field = (
                    not semicolon_item
                    and not block_or_semi_item
                    and k + 1 < n
                    and tokens[k].kind == "ident"
                    and tokens[k + 1].kind == "punct"
                    and tokens[k + 1].text == ":"
                )

                # Advance through the attached item, field, variant, or match arm.
                start_j = j
                paren_depth = 0
                bracket_depth = 0
                brace_depth = 0
                angle_depth = 0
                seen_fat_arrow = False
                expect_arm_block = False
                in_field_type = False
                end_idx = min(j, n - 1)
                while j < n:
                    tok = tokens[j]
                    at_depth0 = paren_depth == 0 and bracket_depth == 0 and brace_depth == 0

                    if tok.kind == "punct":
                        if tok.text == "(":
                            paren_depth += 1
                            expect_arm_block = False
                        elif tok.text == ")":
                            if paren_depth == 0 and not semicolon_item and not block_or_semi_item:
                                end_idx = j - 1 if j > start_j else j
                                break
                            paren_depth = max(0, paren_depth - 1)
                            expect_arm_block = False
                        elif tok.text == "[":
                            bracket_depth += 1
                            expect_arm_block = False
                        elif tok.text == "]":
                            if bracket_depth == 0 and not semicolon_item and not block_or_semi_item:
                                end_idx = j - 1 if j > start_j else j
                                break
                            bracket_depth = max(0, bracket_depth - 1)
                            expect_arm_block = False
                        elif tok.text == "{":
                            if block_or_semi_item and paren_depth == 0 and bracket_depth == 0:
                                end_idx = _match_delim(tokens, j, "{", "}")
                                j = end_idx + 1
                                break
                            if (
                                not semicolon_item
                                and not block_or_semi_item
                                and at_depth0
                                and (
                                    expect_arm_block
                                    or (
                                        not seen_fat_arrow
                                        and j > start_j
                                        and tokens[j - 1].kind == "punct"
                                        and tokens[j - 1].text == "!"
                                    )
                                )
                            ):
                                matched_end = _match_delim(tokens, j, "{", "}")
                                next_after = matched_end + 1
                                if (
                                    not expect_arm_block
                                    and next_after < n
                                    and tokens[next_after].kind == "punct"
                                    and tokens[next_after].text == "=>"
                                ):
                                    brace_depth += 1
                                    expect_arm_block = False
                                else:
                                    end_idx = matched_end
                                    j = next_after
                                    if (
                                        j < n
                                        and tokens[j].kind == "punct"
                                        and tokens[j].text in (",", ";")
                                    ):
                                        end_idx = j
                                        j += 1
                                    break
                            else:
                                brace_depth += 1
                                expect_arm_block = False
                        elif tok.text == "}":
                            if brace_depth == 0 and not semicolon_item and not block_or_semi_item:
                                end_idx = j - 1 if j > start_j else j
                                break
                            brace_depth = max(0, brace_depth - 1)
                            expect_arm_block = False
                        elif tok.text == ";" and at_depth0:
                            end_idx = j
                            j += 1
                            break
                        elif (
                            tok.text == ","
                            and at_depth0
                            and angle_depth == 0
                            and not semicolon_item
                            and not block_or_semi_item
                        ):
                            end_idx = j
                            j += 1
                            break
                        elif (
                            tok.text == "=>"
                            and at_depth0
                            and not semicolon_item
                            and not block_or_semi_item
                        ):
                            seen_fat_arrow = True
                            expect_arm_block = True
                        elif tok.text == ":" and at_depth0 and is_struct_field and not in_field_type:
                            in_field_type = True
                        elif tok.text == "<" and at_depth0 and (
                            in_field_type
                            or (
                                j > start_j
                                and tokens[j - 1].kind == "punct"
                                and tokens[j - 1].text == "::"
                            )
                        ):
                            angle_depth += 1
                            expect_arm_block = False
                        elif tok.text == ">" and at_depth0 and angle_depth > 0:
                            angle_depth -= 1
                            expect_arm_block = False
                        else:
                            if not (seen_fat_arrow and expect_arm_block):
                                expect_arm_block = False
                    else:
                        if expect_arm_block and not (
                            tok.kind == "ident"
                            and tok.text in {"unsafe", "async", "const", "move", "loop"}
                        ):
                            expect_arm_block = False

                    end_idx = j
                    j += 1

                end_line = tokens[end_idx].end_line if end_idx < n else start_line
                ranges.append((start_line, end_line))
                i = j
                continue
            i = rbracket + 1
            continue
        i += 1

    return _merge_ranges(ranges)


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
    if "tests" in parts[:-1]:
        return True
    return False


def _module_bucket(rel_path: str) -> str:
    norm = rel_path.replace("\\", "/")
    if norm.startswith("src/"):
        norm = norm[4:]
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

    records = lcov_text.split("end_of_record")
    for raw_record in records:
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
        fn_order: list[str] = []

        # First pass: collect FN definitions so FNDA can be filtered consistently
        # and deduplicated by (file, start_line) to match LLVM's `functions`
        # metric rather than per-crate-hash / generic `instantiations`.
        for line in rec_lines:
            if line.startswith("FN:"):
                payload = line[3:]
                parts = payload.split(",", 2)
                if len(parts) == 2:
                    fn_line_str, fn_name = parts
                elif len(parts) == 3 and parts[1].isdigit():
                    fn_line_str, _, fn_name = parts
                else:
                    fn_line_str, sep, fn_name = payload.partition(",")
                    if not sep:
                        kept_fn_lines.append(line)
                        continue
                try:
                    fn_line = int(fn_line_str)
                except ValueError:
                    kept_fn_lines.append(line)
                    continue
                if _line_in_ranges(fn_line, test_ranges):
                    excluded_fn_names.add(fn_name)
                    file_cov.excluded_test_functions += 1
                else:
                    kept_fn_lines.append(line)
                    fn_order.append(fn_name)
                    fn_hits_by_name.setdefault(fn_name, 0)
                    fn_line_by_name[fn_name] = fn_line
                    fn_hits_by_line.setdefault(fn_line, 0)

        for line in rec_lines:
            if line.startswith("FNDA:"):
                payload = line[5:]
                hits_str, _, fn_name = payload.partition(",")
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
                report.raw_lines.total += 1
                if hits > 0:
                    report.raw_lines.covered += 1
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
        file_cov.instantiations.covered = sum(
            1 for hits in fn_hits_by_name.values() if hits > 0
        )

        report.lines.add(file_cov.lines)
        report.functions.add(file_cov.functions)
        report.instantiations.add(file_cov.instantiations)
        report.branches.add(file_cov.branches)
        report.excluded_test_lines += file_cov.excluded_test_lines
        report.excluded_test_functions += file_cov.excluded_test_functions
        report.excluded_test_branches += file_cov.excluded_test_branches
        report.files.append(file_cov)

        bucket = _module_bucket(rel_path)
        report.by_module.setdefault(bucket, MetricCounts()).add(file_cov.lines)

        out_lines = [f"SF:{sf_raw}"]
        out_lines.extend(kept_fn_lines)
        out_lines.extend(kept_fnda_lines)
        out_lines.append(f"FNF:{file_cov.instantiations.total}")
        out_lines.append(f"FNH:{file_cov.instantiations.covered}")
        out_lines.extend(kept_da_lines)
        out_lines.append(f"LF:{file_cov.lines.total}")
        out_lines.append(f"LH:{file_cov.lines.covered}")
        if kept_brda_lines:
            out_lines.extend(kept_brda_lines)
            out_lines.append(f"BRF:{file_cov.branches.total}")
            out_lines.append(f"BRH:{file_cov.branches.covered}")
        out_lines.append("end_of_record")
        filtered_chunks.append("\n".join(out_lines))

    report.filtered_lcov = ("\n".join(filtered_chunks) + "\n") if filtered_chunks else ""
    return report


def _format_human(report: CoverageReport, *, by_module: bool) -> str:
    lines_out = [
        "Production-only coverage (inline #[cfg(test)] modules excluded):",
        f"  lines:     {report.lines.covered}/{report.lines.total} ({report.lines.percent:.2f}%)"
        f"  [raw incl. inline tests: {report.raw_lines.covered}/{report.raw_lines.total}"
        f" ({report.raw_lines.percent:.2f}%)]",
        f"  functions: {report.functions.covered}/{report.functions.total}"
        f" ({report.functions.percent:.2f}%)"
        f"  [instantiations: {report.instantiations.covered}/{report.instantiations.total}"
        f" ({report.instantiations.percent:.2f}%)]",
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


def main(argv: list[str] | None = None) -> int:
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
    args = parser.parse_args(argv)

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

    if failures:
        for msg in failures:
            print(f"error: {msg}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

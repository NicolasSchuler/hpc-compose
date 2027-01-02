"""Rust lexer and `#[cfg(test)]` / `#![cfg(test)]` line-range detector.

Pure Python 3.11+ stdlib only. Used by `scripts/check_coverage.py` to strip
inline test modules, test-only helpers, struct fields, enum variants, and match
arms from LCOV reports so production coverage is measured cleanly.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

_SEMICOLON_ITEMS = frozenset({"use", "const", "static", "type", "let", "extern_crate"})
_BLOCK_OR_SEMI_ITEMS = frozenset(
    {"fn", "mod", "struct", "enum", "trait", "impl", "union", "macro_rules"}
)
_ITEM_MODIFIERS = frozenset({"unsafe", "async", "default", "extern"})
_CONST_FN_MODIFIERS = frozenset({"unsafe", "async", "extern"})
_ARM_BLOCK_PREFIXES = frozenset({"unsafe", "async", "const", "move", "loop"})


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


class _RustTokenizer:
    """Cursor-based Rust tokenizer tracking line spans across strings, comments, and punctuation."""

    def __init__(self, source: str) -> None:
        self._src = source
        self._n = len(source)
        self._i = 0
        self._line = 1
        self._tokens: list[_Token] = []

    def tokenize(self) -> list[_Token]:
        while self._i < self._n:
            ch = self._src[self._i]
            if ch.isspace():
                if ch == "\n":
                    self._line += 1
                self._i += 1
            elif ch == "/" and self._peek(1) == "/":
                self._skip_line_comment()
            elif ch == "/" and self._peek(1) == "*":
                self._skip_block_comment()
            elif self._try_scan_raw_string(ch):
                continue
            elif ch in ("b", "c") and self._peek(1) == '"':
                self._scan_quoted_string(prefix_len=2)
            elif ch == '"':
                self._scan_quoted_string(prefix_len=1)
            elif ch == "b" and self._peek(1) == "'":
                self._scan_char_literal(prefix_len=2)
            elif ch == "'":
                self._scan_char_or_lifetime()
            elif (
                ch == "r"
                and self._peek(1) == "#"
                and self._i + 2 < self._n
                and (self._src[self._i + 2].isalpha() or self._src[self._i + 2] == "_")
            ):
                self._scan_ident(prefix_len=3)
            elif ch.isalpha() or ch == "_":
                self._scan_ident(prefix_len=1)
            elif self._src[self._i : self._i + 2] in ("=>", "->", "::"):
                self._tokens.append(
                    _Token("punct", self._src[self._i : self._i + 2], self._line, self._line)
                )
                self._i += 2
            elif ch in "#![](){};,=:<>" :
                self._tokens.append(_Token("punct", ch, self._line, self._line))
                self._i += 1
            else:
                self._i += 1
        return self._tokens

    def _peek(self, offset: int) -> str:
        idx = self._i + offset
        return self._src[idx] if idx < self._n else ""

    def _skip_line_comment(self) -> None:
        nl = self._src.find("\n", self._i + 2)
        if nl == -1:
            self._i = self._n
        else:
            self._line += 1
            self._i = nl + 1

    def _skip_block_comment(self) -> None:
        depth = 1
        self._i += 2
        while self._i < self._n and depth > 0:
            two = self._src[self._i : self._i + 2]
            if two == "/*":
                depth += 1
                self._i += 2
            elif two == "*/":
                depth -= 1
                self._i += 2
            else:
                if self._src[self._i] == "\n":
                    self._line += 1
                self._i += 1

    def _try_scan_raw_string(self, ch: str) -> bool:
        raw_prefix = 0
        if ch == "r":
            raw_prefix = 1
        elif ch in ("b", "c") and self._peek(1) == "r":
            raw_prefix = 2
        if not raw_prefix:
            return False

        j = self._i + raw_prefix
        hashes = 0
        while j < self._n and self._src[j] == "#":
            hashes += 1
            j += 1
        if j >= self._n or self._src[j] != '"':
            return False

        start_line = self._line
        j += 1
        closing = '"' + ("#" * hashes)
        end_idx = self._src.find(closing, j)
        if end_idx == -1:
            self._line += self._src.count("\n", j)
            self._i = self._n
        else:
            self._line += self._src.count("\n", j, end_idx)
            self._i = end_idx + len(closing)
        self._tokens.append(_Token("str", "", start_line, self._line))
        return True

    def _scan_quoted_string(self, *, prefix_len: int) -> None:
        start_line = self._line
        self._i += prefix_len
        while self._i < self._n:
            c = self._src[self._i]
            if c == "\\":
                if self._peek(1) == "\n":
                    self._line += 1
                self._i += 2
                continue
            if c == "\n":
                self._line += 1
            elif c == '"':
                self._i += 1
                break
            self._i += 1
        self._tokens.append(_Token("str", "", start_line, self._line))

    def _scan_char_literal(self, *, prefix_len: int) -> None:
        start_line = self._line
        self._i += prefix_len
        while self._i < self._n:
            c = self._src[self._i]
            if c == "\\":
                self._i += 2
                continue
            if c == "'":
                self._i += 1
                break
            if c == "\n":
                self._line += 1
            self._i += 1
        self._tokens.append(_Token("str", "", start_line, self._line))

    def _scan_char_or_lifetime(self) -> None:
        if self._peek(1) == "\\":
            self._scan_char_literal(prefix_len=1)
            return
        if self._i + 2 < self._n and self._src[self._i + 1] != "\n" and self._src[self._i + 2] == "'":
            self._tokens.append(_Token("str", "", self._line, self._line))
            self._i += 3
            return
        j = self._i + 1
        while j < self._n and (self._src[j].isalnum() or self._src[j] == "_"):
            j += 1
        self._tokens.append(_Token("other", self._src[self._i : j], self._line, self._line))
        self._i = j

    def _scan_ident(self, *, prefix_len: int) -> None:
        j = self._i + prefix_len
        while j < self._n and (self._src[j].isalnum() or self._src[j] == "_"):
            j += 1
        self._tokens.append(_Token("ident", self._src[self._i : j], self._line, self._line))
        self._i = j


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
    parts = ['""' if tok.kind == "str" else tok.text for tok in tokens[lbracket + 1 : rbracket]]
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


class _CfgTestScanner:
    """Walks Rust tokens to locate inclusive 1-based line ranges gated by `cfg(test)`."""

    def __init__(self, tokens: list[_Token]) -> None:
        self._tokens = tokens
        self._n = len(tokens)

    def scan(self) -> list[tuple[int, int]]:
        ranges: list[tuple[int, int]] = []
        i = 0
        while i < self._n:
            if self._is_punct(i, "#") and self._is_punct(i + 1, "!") and self._is_punct(i + 2, "["):
                i = self._handle_inner_attr(i, ranges)
                continue
            if self._is_punct(i, "#") and self._is_punct(i + 1, "["):
                i = self._handle_outer_attr(i, ranges)
                continue
            i += 1
        return _merge_ranges(ranges)

    def _is_punct(self, idx: int, text: str) -> bool:
        return idx < self._n and self._tokens[idx].kind == "punct" and self._tokens[idx].text == text

    def _is_ident(self, idx: int, text: str | None = None) -> bool:
        if idx >= self._n or self._tokens[idx].kind != "ident":
            return False
        return text is None or self._tokens[idx].text == text

    def _handle_inner_attr(self, idx: int, ranges: list[tuple[int, int]]) -> int:
        rbracket = _match_delim(self._tokens, idx + 2, "[", "]")
        attr_text = _attribute_inner_text(self._tokens, idx + 2, rbracket)
        if not _is_cfg_test_attribute(attr_text):
            return rbracket + 1

        start_line = self._tokens[idx].start_line
        brace_depth = 0
        j = rbracket + 1
        end_idx = self._n - 1
        while j < self._n:
            tok = self._tokens[j]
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
        end_line = self._tokens[end_idx].end_line if end_idx < self._n else start_line
        ranges.append((start_line, end_line))
        return j

    def _classify_attached_item(self, start_j: int) -> tuple[bool, bool, bool]:
        k = start_j
        if self._is_ident(k, "pub"):
            k += 1
            if self._is_punct(k, "("):
                k = _match_delim(self._tokens, k, "(", ")") + 1

        saw_extern_crate = False
        while k < self._n and self._is_ident(k) and self._tokens[k].text in _ITEM_MODIFIERS:
            if self._tokens[k].text == "extern" and self._is_ident(k + 1, "crate"):
                saw_extern_crate = True
                break
            k += 1
            if k < self._n and self._tokens[k].kind == "str":
                k += 1

        item_kw = "extern_crate" if saw_extern_crate else (self._tokens[k].text if self._is_ident(k) else "")
        if item_kw == "const":
            m = k + 1
            while m < self._n and self._is_ident(m) and self._tokens[m].text in _CONST_FN_MODIFIERS:
                m += 1
                if m < self._n and self._tokens[m].kind == "str":
                    m += 1
            if self._is_ident(m, "fn"):
                item_kw = "fn"

        semicolon_item = item_kw in _SEMICOLON_ITEMS
        block_or_semi_item = item_kw in _BLOCK_OR_SEMI_ITEMS or self._is_punct(k, "{")
        is_struct_field = (
            not semicolon_item
            and not block_or_semi_item
            and self._is_ident(k)
            and self._is_punct(k + 1, ":")
        )
        return semicolon_item, block_or_semi_item, is_struct_field

    def _scan_attached_span(
        self,
        start_j: int,
        *,
        semicolon_item: bool,
        block_or_semi_item: bool,
        is_struct_field: bool,
    ) -> tuple[int, int]:
        j = start_j
        paren_depth = bracket_depth = brace_depth = angle_depth = 0
        seen_fat_arrow = False
        expect_arm_block = False
        in_field_type = False
        end_idx = min(start_j, self._n - 1)

        while j < self._n:
            tok = self._tokens[j]
            at_depth0 = paren_depth == 0 and bracket_depth == 0 and brace_depth == 0

            if tok.kind == "punct":
                if tok.text == "(":
                    paren_depth += 1
                    expect_arm_block = False
                elif tok.text == ")":
                    if paren_depth == 0 and not semicolon_item and not block_or_semi_item:
                        return (j - 1 if j > start_j else j), j
                    paren_depth = max(0, paren_depth - 1)
                    expect_arm_block = False
                elif tok.text == "[":
                    bracket_depth += 1
                    expect_arm_block = False
                elif tok.text == "]":
                    if bracket_depth == 0 and not semicolon_item and not block_or_semi_item:
                        return (j - 1 if j > start_j else j), j
                    bracket_depth = max(0, bracket_depth - 1)
                    expect_arm_block = False
                elif tok.text == "{":
                    if block_or_semi_item and paren_depth == 0 and bracket_depth == 0:
                        matched = _match_delim(self._tokens, j, "{", "}")
                        return matched, matched + 1
                    if (
                        not semicolon_item
                        and not block_or_semi_item
                        and at_depth0
                        and (
                            expect_arm_block
                            or (not seen_fat_arrow and j > start_j and self._is_punct(j - 1, "!"))
                        )
                    ):
                        matched = _match_delim(self._tokens, j, "{", "}")
                        next_after = matched + 1
                        if not expect_arm_block and self._is_punct(next_after, "=>"):
                            brace_depth += 1
                            expect_arm_block = False
                        else:
                            if next_after < self._n and self._tokens[next_after].kind == "punct" and self._tokens[next_after].text in (",", ";"):
                                return next_after, next_after + 1
                            return matched, next_after
                    else:
                        brace_depth += 1
                        expect_arm_block = False
                elif tok.text == "}":
                    if brace_depth == 0 and not semicolon_item and not block_or_semi_item:
                        return (j - 1 if j > start_j else j), j
                    brace_depth = max(0, brace_depth - 1)
                    expect_arm_block = False
                elif (tok.text == ";" and at_depth0) or (
                    tok.text == ","
                    and at_depth0
                    and angle_depth == 0
                    and not semicolon_item
                    and not block_or_semi_item
                ):
                    return j, j + 1
                elif tok.text == "=>" and at_depth0 and not semicolon_item and not block_or_semi_item:
                    seen_fat_arrow = True
                    expect_arm_block = True
                elif tok.text == ":" and at_depth0 and is_struct_field and not in_field_type:
                    in_field_type = True
                elif tok.text == "<" and at_depth0 and (
                    in_field_type or (j > start_j and self._is_punct(j - 1, "::"))
                ):
                    angle_depth += 1
                    expect_arm_block = False
                elif tok.text == ">" and at_depth0 and angle_depth > 0:
                    angle_depth -= 1
                    expect_arm_block = False
                elif not (seen_fat_arrow and expect_arm_block):
                    expect_arm_block = False
            elif expect_arm_block and not (tok.kind == "ident" and tok.text in _ARM_BLOCK_PREFIXES):
                expect_arm_block = False

            end_idx = j
            j += 1

        return end_idx, j

    def _handle_outer_attr(self, idx: int, ranges: list[tuple[int, int]]) -> int:
        rbracket = _match_delim(self._tokens, idx + 1, "[", "]")
        attr_text = _attribute_inner_text(self._tokens, idx + 1, rbracket)
        if not _is_cfg_test_attribute(attr_text):
            return rbracket + 1

        start_line = self._tokens[idx].start_line
        j = rbracket + 1
        while self._is_punct(j, "#") and self._is_punct(j + 1, "["):
            j = _match_delim(self._tokens, j + 1, "[", "]") + 1

        semicolon_item, block_or_semi_item, is_struct_field = self._classify_attached_item(j)
        end_idx, next_i = self._scan_attached_span(
            j,
            semicolon_item=semicolon_item,
            block_or_semi_item=block_or_semi_item,
            is_struct_field=is_struct_field,
        )
        end_line = self._tokens[end_idx].end_line if end_idx < self._n else start_line
        ranges.append((start_line, end_line))
        return next_i


def find_cfg_test_ranges(source: str) -> list[tuple[int, int]]:
    """Return sorted, merged inclusive 1-based line ranges gated by `#[cfg(test)]` or `#![cfg(test)]`."""
    tokens = _RustTokenizer(source).tokenize()
    return _CfgTestScanner(tokens).scan()

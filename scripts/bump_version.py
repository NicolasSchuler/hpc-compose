#!/usr/bin/env python3
"""Atomically bump the hpc-compose version across manifests, metadata, and docs.

Updates:
- Cargo.toml, companions/hpc-compose-bar/Cargo.toml, companions/hpc-compose-mcp/Cargo.toml
- CITATION.cff (version and unquoted ISO-8601 date-released)
- codemeta.json and .zenodo.json
- skills/hpc-compose/VERSION
- docs/theme/index.hbs
- README.md (quickstart download URL and BibTeX citation)
- docs/src/installation.md (pinned RELEASE_TAG snippets and prose)
- docs/src/README.md, docs/src/offline-preview.md, docs/src/quickstart.md (if present)

Intentionally leaves Formula/hpc-compose.rb and .github/latest-published-release
untouched; those advance only after release assets are published.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from datetime import date
from pathlib import Path

VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

RAW_EXAMPLE_URL_RE = re.compile(
    r"(https://raw\.githubusercontent\.com/NicolasSchuler/hpc-compose/v)"
    r"\d+\.\d+\.\d+"
    r"(/examples/)"
)
README_BIBTEX_VERSION_RE = re.compile(r"^(\s*version\s*=\s*\{)\d+\.\d+\.\d+(\},\s*)$", re.MULTILINE)
CITATION_VERSION_RE = re.compile(r'^(version:\s*")\d+\.\d+\.\d+("\s*)$', re.MULTILINE)
CITATION_DATE_RE = re.compile(r'^date-released:\s*"?\d{4}-\d{2}-\d{2}"?\s*$', re.MULTILINE)
JSON_VERSION_RE = re.compile(r'^(\s*"version"\s*:\s*")\d+\.\d+\.\d+(",?\s*)$', re.MULTILINE)
HBS_DEV_RE = re.compile(r"(Built from main \()\d+\.\d+\.\d+( dev\))")
HBS_LATEST_RE = re.compile(r"(<span>latest · </span>)\d+\.\d+\.\d+")
INSTALL_PROSE_PIN_RE = re.compile(r"(substitute your chosen tag for `v)\d+\.\d+\.\d+(`)")
INSTALL_RELEASE_TAG_RE = re.compile(r"^(RELEASE_TAG=v)\d+\.\d+\.\d+$", re.MULTILINE)

CARGO_MANIFESTS = (
    "Cargo.toml",
    "companions/hpc-compose-bar/Cargo.toml",
    "companions/hpc-compose-mcp/Cargo.toml",
)
OPTIONAL_DOC_URLS = (
    "docs/src/README.md",
    "docs/src/offline-preview.md",
    "docs/src/quickstart.md",
)


class BumpError(RuntimeError):
    """Raised when validation or replacement fails before writing."""


@dataclass(frozen=True)
class PlannedWrite:
    rel_path: str
    path: Path
    original: bytes
    updated: bytes

    @property
    def changed(self) -> bool:
        return self.original != self.updated


def validate_version(value: str) -> str:
    if not VERSION_RE.fullmatch(value):
        raise argparse.ArgumentTypeError(
            f"invalid version {value!r}: expected MAJOR.MINOR.PATCH (for example 0.5.5)"
        )
    return value


def validate_date(value: str) -> str:
    if not DATE_RE.fullmatch(value):
        raise argparse.ArgumentTypeError(
            f"invalid date {value!r}: expected ISO YYYY-MM-DD (for example 2026-12-23)"
        )
    try:
        date.fromisoformat(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(f"invalid calendar date {value!r}: {err}") from err
    return value


def _sub_required(
    pattern: re.Pattern[str],
    replacement: str,
    text: str,
    *,
    label: str,
    exact: int | None = None,
    min_count: int = 1,
) -> str:
    updated, count = pattern.subn(replacement, text)
    if exact is not None and count != exact:
        raise BumpError(f"{label}: expected exactly {exact} match(es), found {count}")
    if exact is None and count < min_count:
        raise BumpError(f"{label}: expected at least {min_count} match(es), found {count}")
    return updated


def _update_cargo_manifest(text: str, version: str, rel_path: str) -> str:
    lines = text.splitlines(keepends=True)
    in_package = False
    replaced = 0
    out: list[str] = []
    pkg_version_re = re.compile(r'^(version\s*=\s*")\d+\.\d+\.\d+("\s*(?:#.*)?)$')

    for line in lines:
        stripped = line.strip()
        if stripped.startswith("[") and not stripped.startswith("[["):
            in_package = stripped == "[package]"
        elif stripped.startswith("[["):
            in_package = False

        if in_package:
            line_no_nl = line.rstrip("\r\n")
            ending = line[len(line_no_nl) :]
            match = pkg_version_re.match(line_no_nl)
            if match:
                line = f"{match.group(1)}{version}{match.group(2)}{ending}"
                replaced += 1
        out.append(line)

    if replaced != 1:
        raise BumpError(
            f"{rel_path}: expected exactly 1 [package] version line, found {replaced}"
        )

    updated = "".join(out)
    try:
        parsed = tomllib.loads(updated)
    except tomllib.TOMLDecodeError as err:
        raise BumpError(f"{rel_path}: updated TOML failed to parse: {err}") from err
    if parsed.get("package", {}).get("version") != version:
        raise BumpError(f"{rel_path}: parsed [package].version did not match {version!r}")
    return updated


def _update_citation_cff(text: str, version: str, release_date: str) -> str:
    updated = _sub_required(
        CITATION_VERSION_RE,
        rf"\g<1>{version}\g<2>",
        text,
        label="CITATION.cff version",
        exact=1,
    )
    updated = _sub_required(
        CITATION_DATE_RE,
        f"date-released: {release_date}",
        updated,
        label="CITATION.cff date-released",
        exact=1,
    )
    return updated


def _update_json_metadata(text: str, version: str, rel_path: str) -> str:
    try:
        original = json.loads(text)
    except json.JSONDecodeError as err:
        raise BumpError(f"{rel_path}: invalid source JSON: {err}") from err
    if not isinstance(original, dict) or not isinstance(original.get("version"), str):
        raise BumpError(f"{rel_path}: missing top-level string 'version' key")

    updated = _sub_required(
        JSON_VERSION_RE,
        rf"\g<1>{version}\g<2>",
        text,
        label=f"{rel_path} version",
        exact=1,
    )
    try:
        parsed = json.loads(updated)
    except json.JSONDecodeError as err:
        raise BumpError(f"{rel_path}: updated JSON failed to parse: {err}") from err
    if parsed.get("version") != version:
        raise BumpError(f"{rel_path}: parsed version did not match {version!r}")
    return updated


def _update_index_hbs(text: str, version: str) -> str:
    updated = _sub_required(
        HBS_DEV_RE,
        rf"\g<1>{version}\g<2>",
        text,
        label="docs/theme/index.hbs title version",
        exact=1,
    )
    updated = _sub_required(
        HBS_LATEST_RE,
        rf"\g<1>{version}",
        updated,
        label="docs/theme/index.hbs badge version",
        exact=1,
    )
    return updated


def _update_readme(text: str, version: str) -> str:
    updated = _sub_required(
        RAW_EXAMPLE_URL_RE,
        rf"\g<1>{version}\g<2>",
        text,
        label="README.md quickstart example URL",
        min_count=1,
    )
    updated = _sub_required(
        README_BIBTEX_VERSION_RE,
        rf"\g<1>{version}\g<2>",
        updated,
        label="README.md BibTeX version",
        exact=1,
    )
    return updated


def _update_installation_md(text: str, version: str) -> str:
    updated = _sub_required(
        INSTALL_PROSE_PIN_RE,
        rf"\g<1>{version}\g<2>",
        text,
        label="docs/src/installation.md pinned-release prose",
        exact=1,
    )
    updated = _sub_required(
        INSTALL_RELEASE_TAG_RE,
        rf"\g<1>{version}",
        updated,
        label="docs/src/installation.md RELEASE_TAG lines",
        min_count=1,
    )
    return updated


def plan_updates(repo_root: Path, version: str, release_date: str) -> list[PlannedWrite]:
    """Compute and validate every version update in memory before touching disk."""
    validate_version(version)
    validate_date(release_date)

    plans: list[PlannedWrite] = []

    def stage(rel_path: str, transform) -> None:
        path = repo_root / rel_path
        if not path.is_file():
            raise BumpError(f"required file not found: {rel_path}")
        original_bytes = path.read_bytes()
        original_text = original_bytes.decode("utf-8")
        updated_text = transform(original_text)
        plans.append(
            PlannedWrite(
                rel_path=rel_path,
                path=path,
                original=original_bytes,
                updated=updated_text.encode("utf-8"),
            )
        )

    for manifest in CARGO_MANIFESTS:
        stage(manifest, lambda text, m=manifest: _update_cargo_manifest(text, version, m))

    stage("CITATION.cff", lambda text: _update_citation_cff(text, version, release_date))
    stage("codemeta.json", lambda text: _update_json_metadata(text, version, "codemeta.json"))
    stage(".zenodo.json", lambda text: _update_json_metadata(text, version, ".zenodo.json"))
    stage("skills/hpc-compose/VERSION", lambda _text: f"{version}\n")
    stage("docs/theme/index.hbs", lambda text: _update_index_hbs(text, version))
    stage("README.md", lambda text: _update_readme(text, version))
    stage("docs/src/installation.md", lambda text: _update_installation_md(text, version))

    for rel_doc in OPTIONAL_DOC_URLS:
        doc_path = repo_root / rel_doc
        if doc_path.is_file():
            stage(
                rel_doc,
                lambda text, p=rel_doc: _sub_required(
                    RAW_EXAMPLE_URL_RE,
                    rf"\g<1>{version}\g<2>",
                    text,
                    label=f"{p} raw example URL",
                    min_count=1,
                ),
            )

    return plans


def _atomic_write(path: Path, payload: bytes, mode: int) -> None:
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        os.replace(tmp_path, path)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def apply_updates(plans: list[PlannedWrite]) -> list[str]:
    """Write staged changes atomically, rolling back prior files if any write fails."""
    completed: list[tuple[Path, bytes, int]] = []
    updated_paths: list[str] = []
    try:
        for plan in plans:
            if not plan.changed:
                continue
            mode = plan.path.stat().st_mode & 0o777
            _atomic_write(plan.path, plan.updated, mode)
            completed.append((plan.path, plan.original, mode))
            updated_paths.append(plan.rel_path)
    except Exception:
        for path, original, mode in reversed(completed):
            try:
                _atomic_write(path, original, mode)
            except OSError:
                pass
        raise
    return updated_paths


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Atomically bump the hpc-compose version across manifests, citation metadata, and docs."
    )
    parser.add_argument(
        "version",
        type=validate_version,
        help="Target semantic version without leading v (MAJOR.MINOR.PATCH).",
    )
    parser.add_argument(
        "--date",
        default=date.today().isoformat(),
        type=validate_date,
        help="ISO-8601 release date for CITATION.cff date-released (default: today).",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="Repository root directory.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and print files that would change without modifying disk.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        plans = plan_updates(args.repo_root, args.version, args.date)
    except (BumpError, argparse.ArgumentTypeError, OSError, UnicodeDecodeError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 1

    if args.dry_run:
        changed = [p.rel_path for p in plans if p.changed]
        print(f"dry-run: would update {len(changed)} file(s) to {args.version} ({args.date}):")
        for rel in changed:
            print(f"  {rel}")
        return 0

    try:
        updated = apply_updates(plans)
    except OSError as err:
        print(f"error: failed to write version updates (rolled back): {err}", file=sys.stderr)
        return 1

    print(f"updated {len(updated)} file(s) to {args.version} (date-released: {args.date})")
    for rel in updated:
        print(f"  {rel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

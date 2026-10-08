#!/usr/bin/env python3
"""Run `hpc-compose scan` over a collected script sample and aggregate per-rule rates.

Usage: scan_trial.py COLLECTION_DIR OUTPUT_DIR [--binary PATH]

Reads COLLECTION_DIR/inventory.jsonl (written by scripts/repository_mining.py),
scans each downloaded candidate once per unique content, and writes:

- OUTPUT_DIR/findings.jsonl: every finding with repository, path and line
  (for local review; it stays out of the repository);
- OUTPUT_DIR/rates.json: per kind and rule, how many scripts were detected,
  undetermined and not detected, and the sample size.

Downloaded files are only read by the scanner; nothing in them is executed.
"""

from __future__ import annotations

import argparse
import collections
import hashlib
import json
import subprocess
import sys
from pathlib import Path

CHUNK = 40


SHELL_EXTENSIONS = {".sh", ".bash", ".slurm", ".sbatch", ".job", ".batch", ".run", ""}


def is_shell_script(path: Path, name: str) -> bool:
    """A shell shebang, or a shell-like extension with #SBATCH lines.

    `path` is the stored copy (`<sha>.blob`); `name` is the file's path in its
    repository, whose extension counts.
    """
    try:
        text = path.read_text(errors="replace")
    except OSError:
        return False
    first = text.splitlines()[0] if text else ""
    if first.startswith("#!"):
        return any(shell in first for shell in ("bash", "/sh", " sh", "zsh", "ksh"))
    directives = any(line.startswith("#SBATCH") for line in text.splitlines())
    return Path(name).suffix.lower() in SHELL_EXTENSIONS and directives


def candidates(collection: Path) -> list[dict]:
    rows = [json.loads(line) for line in (collection / "inventory.jsonl").read_text().splitlines() if line]
    seen: set[str] = set()
    picked = []
    for row in rows:
        local = row.get("local_path")
        if not local or "candidate" not in row.get("roles", []):
            continue
        path = collection / local
        if not path.is_file():
            continue
        if not is_shell_script(path, row.get("path", "")):
            continue
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest in seen:
            continue
        seen.add(digest)
        picked.append({"repository": row.get("repository"), "path": row.get("path"), "file": path})
    return picked


def scan(binary: str, files: list[Path]) -> list[dict]:
    result = subprocess.run(
        [binary, "scan", "--format", "json", "--allow-warnings", *map(str, files)],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise SystemExit(f"scan failed: {result.stderr.strip()[:500]}")
    return json.loads(result.stdout)["scripts"]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("collection", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", default="target/debug/hpc-compose")
    args = parser.parse_args()
    items = candidates(args.collection)
    by_file = {str(item["file"]): item for item in items}
    args.output.mkdir(parents=True, exist_ok=True)
    counts: dict[tuple[str, str], collections.Counter] = collections.defaultdict(collections.Counter)
    kinds = collections.Counter()
    repositories: dict[str, set[str]] = collections.defaultdict(set)
    with (args.output / "findings.jsonl").open("w") as out:
        for start in range(0, len(items), CHUNK):
            chunk = [item["file"] for item in items[start : start + CHUNK]]
            for script in scan(args.binary, chunk):
                item = by_file[script["path"]]
                kind = script["kind"]
                kinds[kind] += 1
                repositories[kind].add(item["repository"])
                for rule in script["rules"]:
                    counts[(kind, rule["code"])][rule["outcome"]] += 1
                for finding in script["findings"]:
                    out.write(
                        json.dumps(
                            {
                                "repository": item["repository"],
                                "path": item["path"],
                                "file": script["path"],
                                "kind": kind,
                                "code": finding["code"],
                                "line": finding.get("field"),
                                "message": finding["message"],
                            }
                        )
                        + "\n"
                    )
    rates = {
        "scripts": dict(kinds),
        "repositories": {kind: len(names) for kind, names in repositories.items()},
        "rules": [
            {
                "kind": kind,
                "code": code,
                "detected": counter["detected"],
                "undetermined": counter["undetermined"],
                "not_detected": counter["not_detected"],
            }
            for (kind, code), counter in sorted(counts.items())
        ],
    }
    (args.output / "rates.json").write_text(json.dumps(rates, indent=1) + "\n")
    print(json.dumps({"scripts": dict(kinds), "unique_files": len(items)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())

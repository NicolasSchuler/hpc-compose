"""Shared JSON/JSONL loading and contract-error helpers for dev-cluster assertions."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any


class ContractError(RuntimeError):
    """Raised when a dev-cluster result does not satisfy its contract."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def _read_text_input(path_arg: str) -> str:
    if path_arg == "-":
        return sys.stdin.read()
    try:
        return Path(path_arg).read_text(encoding="utf-8")
    except OSError as error:
        raise ContractError(f"could not read input {path_arg}: {error}") from error


def load_json(path: Path | str) -> dict[str, Any]:
    path_arg = str(path)
    try:
        value = json.loads(_read_text_input(path_arg))
    except json.JSONDecodeError as error:
        raise ContractError(f"could not parse JSON result {path_arg}: {error}") from error
    require(isinstance(value, dict), "top-level JSON result must be an object")
    return value


def load_jsonl(path: Path | str) -> list[dict[str, Any]]:
    path_arg = str(path)
    rows: list[dict[str, Any]] = []
    for line in _read_text_input(path_arg).splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError as error:
            raise ContractError(f"could not parse JSONL row in {path_arg}: {error}") from error
        require(isinstance(row, dict), f"JSONL row in {path_arg} must be an object")
        rows.append(row)
    return rows


def require_job_id(job_id: str | None, actual: Any) -> str:
    require(bool(job_id), "--job-id is required for this contract")
    require(str(actual) == job_id, f"expected job_id {job_id}, got {actual!r}")
    return str(job_id)


def write_json_report(out_path: Path, payload: dict[str, Any]) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

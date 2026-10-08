#!/usr/bin/env python3
"""Bounded, read-only public GitHub artifact collection. No downloaded code runs."""

from __future__ import annotations

import argparse
import csv
import fcntl
import hashlib
import http.client
import io
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path, PurePosixPath

from repository_mining_characterize import MAX_ITEMS, characterize, resolve_dependencies

SCHEMA = 1
API_VERSION = "2026-03-10"
DEFAULT_QUERIES = [
    "SBATCH in:file",
    "sbatch in:file",
    "sbatch in:file extension:slurm",
    "sbatch in:file extension:sbatch",
    "sbatch in:file extension:sh",
    "sbatch in:file extension:bash",
]
DEFAULTS = {
    "max_repositories": 100,
    "max_candidates": 2000,
    "max_context_files": 500,
    "max_total_files": 2500,
    "max_candidates_per_repository": 100,
    "max_context_per_candidate": 3,
    "max_file_bytes": 262144,
    "max_download_bytes": 67108864,
    "max_response_bytes": 8388608,
    "max_api_requests": 4000,
    "max_tree_entries": 10000,
    "search_pages": 2,
    "per_page": 100,
    "retries": 2,
    "max_retry_wait": 30,
    "timeout": 30,
}
LIMIT_HELP = {
    "max_repositories": "Repository metadata selections (private exclusions consume a slot)",
    "max_candidates": "Candidate occurrences selected, including failed/oversized attempts",
    "max_context_files": "Additional context-only occurrences selected",
    "max_total_files": "All candidate and context occurrences selected, not unique blobs",
    "max_candidates_per_repository": "Candidate occurrence cap for each repository",
    "max_context_per_candidate": "Distinct companion paths selected for each candidate",
    "max_file_bytes": "Maximum bytes in one raw file",
    "max_download_bytes": "Cumulative HTTP body bytes, including metadata/errors/retries",
    "max_response_bytes": "Maximum bytes read from one HTTP response",
    "max_api_requests": "Cumulative API attempts, including retries",
    "max_tree_entries": "Entries retained from each pinned recursive tree",
    "search_pages": "Maximum code-search pages for each query",
    "per_page": "Code-search page size (1-100; at most 1,000 results/query)",
    "retries": "Maximum retries per request key over the entire saved run",
    "max_retry_wait": "Maximum seconds to wait; longer server delays require later resume",
    "timeout": "Network socket timeout in seconds",
}
REPO_RE = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
SHA_RE = re.compile(r"[0-9a-f]{40}\Z")
LIMITATIONS = (
    "This is a bounded, ranked public-repository discovery frame, not an exhaustive "
    "or representative sample of GitHub or production HPC workflows. Heuristic "
    "categories are provisional and may overlap. Literal references do not establish "
    "execution, working directory, site defaults, intent, defects or performance. "
    "Only one revision and one hop of context are collected; no history, code execution, "
    "submodules, external dependencies, anti-pattern detection or LLM calls are used."
)


class MiningError(Exception):
    """Actionable local failure; safe to print without remote response text."""


class StopCollection(MiningError):
    """A global budget, authentication or rate gate prevents further requests."""


class ApiFailure(MiningError):
    """One resource could not be collected."""


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise MiningError(message)


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def safe_repo(value):
    return bool(REPO_RE.fullmatch(value)) and all(
        part not in {".", ".."} for part in value.split("/")
    )


def safe_path(value):
    return (
        isinstance(value, str)
        and bool(value)
        and not value.startswith("/")
        and "\\" not in value
        and all(part not in {"", ".", "..", ".git"} for part in value.split("/"))
        and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    )


def checked_file(root, relative):
    """Never use a remote path on disk or follow output-directory symlinks."""
    if not safe_path(relative):
        raise MiningError("Unsafe local output path")
    path = root
    for part in relative.split("/"):
        path = path / part
        if path.is_symlink():
            raise MiningError("Symlink in output directory; use an isolated directory")
    if not path.resolve().is_relative_to(root.resolve()):
        raise MiningError("Output path escapes collection directory")
    return path


def atomic_write(root, relative, data):
    target = checked_file(root, relative)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = checked_file(root, relative + ".tmp")
    with temporary.open("wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(target)


def json_bytes(value):
    return (
        json.dumps(value, ensure_ascii=True, indent=2, sort_keys=True) + "\n"
    ).encode()


class Store:
    def __init__(self, root, settings=None):
        self.root = Path(root).absolute()
        if any(part.is_symlink() for part in [self.root, *self.root.parents]):
            # macOS /tmp itself is a system symlink; resolve parents before passing it.
            raise MiningError("Output directory must not traverse symlinks")
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = checked_file(self.root, ".lock").open("a")
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            self.lock.close()
            raise MiningError(
                "Another collector or report writer holds this output directory"
            ) from exc
        state_path = checked_file(self.root, "run.json")
        if settings is not None:
            if any(path.name != ".lock" for path in self.root.iterdir()):
                self.close()
                raise MiningError(
                    "Output directory is not empty; use resume or a new directory"
                )
            self.state = {
                "schema": SCHEMA,
                "settings": settings,
                "created_at": utc_now(),
                "status": "partial",
                "phase": "discovery",
                "usage": {"api_requests": 0, "download_bytes": 0},
                "in_flight": None,
                "requests": [],
                "responses": {},
                "rate_gates": {},
                "discovery": [],
                "repositories": {},
                "artifacts": {},
                "caps": [],
                "stop_reason": None,
            }
            self.save()
        else:
            try:
                self.state = json.loads(state_path.read_text())
            except (OSError, ValueError) as exc:
                self.close()
                raise MiningError(
                    "Cannot read run.json; supply an existing collection"
                ) from exc
            if not isinstance(self.state, dict) or self.state.get("schema") != SCHEMA:
                self.close()
                raise MiningError(
                    "Incompatible collection schema; use the original collector"
                )
            if set(self.state.get("settings", {})) != set(DEFAULTS) | {
                "repos",
                "queries",
                "api_version",
            }:
                self.close()
                raise MiningError("Incompatible stored settings")
            if self.state["settings"]["api_version"] != API_VERSION:
                self.close()
                raise MiningError(
                    "Incompatible API version; use the original collector"
                )

    def close(self):
        self.lock.close()

    def save(self):
        self.state["updated_at"] = utc_now()
        atomic_write(self.root, "run.json", json_bytes(self.state))

    def cap(self, reason):
        if reason not in self.state["caps"]:
            self.state["caps"].append(reason)

    def recover_interruption(self):
        pending = self.state["in_flight"]
        if pending:
            self.state["usage"]["download_bytes"] += pending["reserved_bytes"]
            self.state["requests"][-1]["outcome"] = "interrupted_bytes_reserved"
            self.state["requests"][-1]["body_bytes"] = pending["reserved_bytes"]
            self.state["in_flight"] = None
            self.save()


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def github_token():
    """Read gh's existing credential into memory only; never echo it or stderr."""
    try:
        result = subprocess.run(
            ["gh", "auth", "token", "--hostname", "github.com"],
            capture_output=True,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise StopCollection(
            "Install GitHub CLI and run gh auth login --hostname github.com"
        ) from exc
    if result.returncode or not result.stdout.strip():
        raise StopCollection(
            "No GitHub credential available; run gh auth login --hostname github.com"
        )
    return result.stdout.decode().strip()


class GitHubTransport:
    def __init__(self):
        self.token = None
        self.opener = urllib.request.build_opener(NoRedirect())

    def __call__(self, endpoint, accept, byte_limit, timeout):
        if self.token is None:
            self.token = github_token()
        request = urllib.request.Request(
            "https://api.github.com/" + endpoint,
            headers={
                "Authorization": "Bearer " + self.token,
                "Accept": accept,
                "Accept-Encoding": "identity",
                "X-GitHub-Api-Version": API_VERSION,
                "User-Agent": "hpc-compose-repository-mining",
            },
        )
        try:
            response = self.opener.open(request, timeout=timeout)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            headers = {key.lower(): value for key, value in response.headers.items()}
            length = headers.get("content-length")
            if length is not None and int(length) > byte_limit:
                return response.status, headers, b"", True
            # Read at most the reserved allowance, including error bodies. Unknown
            # length exactly at the allowance is conservatively treated as truncated.
            body = response.read(byte_limit)
            truncated = len(body) == byte_limit and (
                length is None or int(length) > byte_limit
            )
            return response.status, headers, body, truncated


def retry_delay(headers, status, attempt, now):
    delay = 0.0
    retry_after = headers.get("retry-after")
    if retry_after:
        try:
            delay = max(0.0, float(retry_after))
        except ValueError:
            try:
                delay = max(0.0, parsedate_to_datetime(retry_after).timestamp() - now)
            except (ValueError, TypeError):
                delay = 60.0
    if headers.get("x-ratelimit-remaining") == "0":
        try:
            delay = max(delay, float(headers["x-ratelimit-reset"]) - now + 1)
        except (KeyError, ValueError):
            delay = max(delay, 60.0)
    if status in {403, 429} and not delay:
        delay = 60.0 * (2**attempt)
    return max(delay, float(2**attempt) if status >= 500 or status == 0 else 0.0)


class Client:
    """Serial, journaled HTTP with a strict cumulative body/request allowance."""

    def __init__(self, store, transport=None, sleep=time.sleep, clock=time.time):
        self.store = store
        self.transport = transport or GitHubTransport()
        self.sleep, self.clock = sleep, clock

    def wait_gate(self, resource):
        gates = self.store.state["rate_gates"]
        delay = max(gates.get("all", 0), gates.get(resource, 0)) - self.clock()
        if delay > self.store.state["settings"]["max_retry_wait"]:
            raise StopCollection(
                "Rate limit wait exceeds configured maximum; resume after the recorded reset"
            )
        if delay > 0:
            print(f"Waiting {delay:.1f}s for GitHub rate limit", file=sys.stderr)
            self.sleep(delay)

    def get(self, key, endpoint, transform, raw=False, expected_size=None):
        state, settings = self.store.state, self.store.state["settings"]
        cached = state["responses"].get(key)
        if cached:
            if "error" in cached:
                raise ApiFailure(cached["error"])
            return cached["data"]
        resource = "search" if endpoint.startswith("search/") else "core"
        attempts = sum(row["key"] == key for row in state["requests"])
        while attempts <= settings["retries"]:
            self.wait_gate(resource)
            remaining = (
                settings["max_download_bytes"] - state["usage"]["download_bytes"]
            )
            if (
                state["usage"]["api_requests"] >= settings["max_api_requests"]
                or remaining <= 0
            ):
                self.store.cap("api_or_download_budget")
                raise StopCollection(
                    "API request or total downloaded-byte budget exhausted"
                )
            allowance = min(remaining, settings["max_response_bytes"])
            if raw:
                allowance = min(allowance, settings["max_file_bytes"])
                if expected_size is not None and expected_size > allowance:
                    self.store.cap("download_bytes")
                    raise StopCollection(
                        "Remaining download budget cannot fit the pinned blob"
                    )
            event = {
                "key": key,
                "endpoint": endpoint,
                "retrieved_at": utc_now(),
                "attempt": attempts + 1,
            }
            state["requests"].append(event)
            state["usage"]["api_requests"] += 1
            state["in_flight"] = {"reserved_bytes": allowance}
            self.store.save()
            try:
                status, headers, body, truncated = self.transport(
                    endpoint,
                    "application/vnd.github.raw+json"
                    if raw
                    else "application/vnd.github+json",
                    allowance,
                    settings["timeout"],
                )
            except StopCollection:
                state["in_flight"] = None
                event.update(outcome="authentication_unavailable", body_bytes=0)
                self.store.save()
                raise
            except (
                OSError,
                urllib.error.URLError,
                TimeoutError,
                http.client.HTTPException,
            ):
                # A read may have failed after receiving bytes: charge the whole
                # reservation rather than silently exceeding the study budget.
                status, headers, body, truncated = 0, {}, b"", False
                state["usage"]["download_bytes"] += allowance
                event["uncertain_bytes_reserved"] = allowance
            state["usage"]["download_bytes"] += len(body)
            state["in_flight"] = None
            event.update(
                status=status,
                body_bytes=len(body),
                headers={
                    name: value
                    for name, value in headers.items()
                    if name
                    in {
                        "x-ratelimit-limit",
                        "x-ratelimit-remaining",
                        "x-ratelimit-reset",
                        "x-ratelimit-resource",
                        "retry-after",
                        "link",
                    }
                },
            )
            rate_limited = status == 429 or (
                status == 403
                and (
                    headers.get("x-ratelimit-remaining") == "0"
                    or "retry-after" in headers
                    or b"rate limit" in body.lower()
                )
            )
            delay = retry_delay(
                headers,
                status if status != 403 or rate_limited else 400,
                attempts,
                self.clock(),
            )
            if delay:
                scope = (
                    "all"
                    if status in {403, 429} or "retry-after" in headers
                    else resource
                )
                state["rate_gates"][scope] = self.clock() + delay
            if status == 200 and not truncated:
                try:
                    parsed = transform(body if raw else json.loads(body))
                except (ValueError, KeyError, TypeError, AttributeError) as exc:
                    event["outcome"] = "invalid_response"
                    state["responses"][key] = {
                        "error": "Invalid or inconsistent GitHub response"
                    }
                    self.store.save()
                    raise ApiFailure("Invalid or inconsistent GitHub response") from exc
                state["responses"][key] = {
                    "data": parsed,
                    "retrieved_at": event["retrieved_at"],
                }
                event["outcome"] = "success"
                self.store.save()
                return parsed
            event["outcome"] = "response_too_large" if truncated else "http_failure"
            self.store.save()
            if status == 401:
                raise StopCollection(
                    "GitHub rejected authentication; run gh auth login --hostname github.com"
                )
            if truncated:
                if allowance == remaining:
                    self.store.cap("download_bytes")
                error = "Response exceeds the byte allowance"
                break
            if status not in {0, 403, 429, 500, 502, 503, 504} or (
                status == 403 and not rate_limited
            ):
                error = (
                    f"GitHub HTTP {status}; redirects are excluded rather than followed"
                )
                break
            attempts += 1
        else:
            error = "Bounded GitHub retries exhausted"
        state["responses"][key] = {"error": error}
        self.store.save()
        raise ApiFailure(error)


def search_data(data):
    items, private = [], 0
    for item in data["items"]:
        repo = item.get("repository", {})
        if repo.get("private") is True:
            private += 1
            continue
        name = repo.get("full_name", "").lower()
        if safe_repo(name):
            items.append(
                {
                    "repository": name,
                    "path": item.get("path", ""),
                    "sha": item.get("sha"),
                }
            )
    return {
        "total_count": data["total_count"],
        "incomplete_results": bool(data["incomplete_results"]),
        "items": items,
        "private_hits_excluded": private,
        "returned_count": len(data["items"]),
    }


def repository_data(data):
    license_data = data.get("license") or {}
    spdx = license_data.get("spdx_id")
    return {
        "public": data.get("private") is False
        and data.get("visibility", "public") == "public",
        "default_branch": data.get("default_branch"),
        "fork": bool(data.get("fork")),
        "parent": (data.get("parent") or {}).get("full_name"),
        "license": {
            "state": "known" if spdx and spdx != "NOASSERTION" else "unknown",
            "spdx_id": spdx,
        },
    }


def pin_data(data):
    commit, tree = data["sha"], data["commit"]["tree"]["sha"]
    if not SHA_RE.fullmatch(commit) or not SHA_RE.fullmatch(tree):
        raise ValueError("Invalid revision")
    return {"commit": commit, "tree": tree}


class Collector:
    def __init__(self, store, client=None):
        self.store = store
        self.state, self.settings = store.state, store.state["settings"]
        self.client = client or Client(store)
        self.public_this_run = set()
        self.cached_at_start = set(self.state["responses"])

    def verify_public(self, name):
        if name in self.public_this_run:
            return
        # Recheck visibility when a resumed invocation needs new contents. Original
        # metadata/pins stay frozen; complete resumes never reach this path.
        sequence = sum(
            row["key"].startswith(f"visibility:{name}:")
            for row in self.state["requests"]
        )
        metadata = self.client.get(
            f"visibility:{name}:{sequence}", f"repos/{name}", repository_data
        )
        if not metadata["public"]:
            raise ApiFailure(
                "Repository is no longer confirmed public; content excluded"
            )
        self.public_this_run.add(name)

    def discover(self):
        for query_index, query in enumerate(self.settings["queries"]):
            prior = [
                page
                for page in self.state["discovery"]
                if page["query_index"] == query_index
            ]
            if prior and prior[-1]["stop"]:
                continue
            for page in range(len(prior) + 1, self.settings["search_pages"] + 1):
                key = f"search:{query_index}:{page}"
                endpoint = "search/code?" + urllib.parse.urlencode(
                    {"q": query, "page": page, "per_page": self.settings["per_page"]}
                )
                row = {
                    "query_index": query_index,
                    "query": query,
                    "page": page,
                    "per_page": self.settings["per_page"],
                    "ranking": "GitHub best match",
                }
                try:
                    data = self.client.get(key, endpoint, search_data)
                except ApiFailure as exc:
                    row.update(error=str(exc), stop=True)
                else:
                    row.update(data)
                    row["retrieved_at"] = self.state["responses"][key]["retrieved_at"]
                    retrieved = (page - 1) * self.settings["per_page"] + data[
                        "returned_count"
                    ]
                    more = (
                        retrieved < min(data["total_count"], 1000)
                        and data["returned_count"] > 0
                    )
                    row["cap_hit"] = data["total_count"] > 1000 or (
                        more and page == self.settings["search_pages"]
                    )
                    row["stop"] = not more or page == self.settings["search_pages"]
                    if row["cap_hit"]:
                        self.store.cap("search_results")
                    if data["incomplete_results"]:
                        self.store.cap("search_incomplete")
                self.state["discovery"].append(row)
                self.store.save()
                if row["stop"]:
                    break
        if "repository_selection" not in self.state:
            explicit = sorted(self.settings["repos"])
            discovered = {
                item["repository"]
                for page in self.state["discovery"]
                for item in page.get("items", [])
            }
            frame = explicit + sorted(discovered - set(explicit))
            self.state["repository_frame"] = frame
            self.state["repository_selection"] = frame[
                : self.settings["max_repositories"]
            ]
            if len(frame) > len(self.state["repository_selection"]):
                self.store.cap("repositories")
            self.store.save()

    def tree_data(self, data, expected_sha=None):
        if expected_sha is not None and data.get("sha") != expected_sha:
            raise ValueError("Returned tree differs from the pinned tree")
        entries = sorted(data["tree"], key=lambda entry: entry["path"])
        limit = self.settings["max_tree_entries"]
        return {
            "truncated": bool(data.get("truncated")),
            "reported_entries": len(entries),
            "entry_cap_hit": len(entries) > limit,
            "entries": [
                {
                    name: entry.get(name)
                    for name in ("path", "mode", "type", "size", "sha")
                }
                for entry in entries[:limit]
            ],
        }

    def repositories(self):
        for name in self.state["repository_selection"]:
            repo = self.state["repositories"].setdefault(name, {"status": "pending"})
            if repo["status"] != "pending":
                continue
            print(f"Inspecting public repository {name}", file=sys.stderr)
            try:
                metadata = self.client.get(
                    f"repo:{name}", f"repos/{name}", repository_data
                )
                repo.update(metadata)
                if not metadata["public"]:
                    repo["status"] = "excluded_private_or_unknown_visibility"
                    self.store.save()
                    continue
                if f"repo:{name}" not in self.cached_at_start:
                    self.public_this_run.add(name)
                self.verify_public(name)
                ref = self.settings["repos"].get(name) or metadata["default_branch"]
                if not ref:
                    raise ApiFailure("Repository has no default revision")
                pin = self.client.get(
                    f"pin:{name}",
                    f"repos/{name}/commits/{urllib.parse.quote(ref, safe='')}",
                    pin_data,
                )
                repo.update(pin)
                if (
                    self.settings["repos"].get(name)
                    and pin["commit"] != self.settings["repos"][name]
                ):
                    raise ApiFailure("Requested commit differs from returned revision")
                tree = self.client.get(
                    f"tree:{name}",
                    f"repos/{name}/git/trees/{pin['tree']}?recursive=1",
                    lambda data, expected=pin["tree"]: self.tree_data(data, expected),
                )
                repo["tree_inventory"] = {
                    key: value for key, value in tree.items() if key != "entries"
                }
                if tree["truncated"] or tree["entry_cap_hit"]:
                    self.store.cap("tree_entries")
                repo["files"] = {}
                excluded = Counter()
                for entry in tree["entries"]:
                    if not safe_path(entry["path"]):
                        excluded["unsafe_path"] += 1
                    elif entry["type"] == "tree":
                        continue
                    elif (
                        entry["mode"] not in {"100644", "100755"}
                        or entry["type"] != "blob"
                    ):
                        excluded["symlink_submodule_or_nonregular"] += 1
                    elif not SHA_RE.fullmatch(entry["sha"] or ""):
                        excluded["invalid_blob_id"] += 1
                    else:
                        repo["files"][entry["path"]] = entry
                repo["excluded_tree_entries"] = dict(excluded)
                hits = [
                    dict(item, query_index=page["query_index"], page=page["page"])
                    for page in self.state["discovery"]
                    for item in page.get("items", [])
                    if item["repository"] == name
                ]
                for hit in hits:
                    entry = repo["files"].get(hit["path"])
                    hit["pinned_comparison"] = (
                        "absent_from_recorded_tree"
                        if not entry
                        else "same_blob"
                        if hit["sha"] == entry["sha"]
                        else "different_blob"
                    )
                repo["search_hits"] = hits
                repo["status"] = "ready"
            except ApiFailure as exc:
                repo.update(status="failed", error=str(exc))
                print(f"Repository {name}: {exc}", file=sys.stderr)
            self.store.save()

    def path_priority(self, name, path):
        hits = {hit["path"] for hit in self.state["repositories"][name]["search_hits"]}
        lower, suffix = path.lower(), PurePosixPath(path).suffix.lower()
        if path in hits:
            tier = 0
        elif suffix in {".slurm", ".sbatch"} or any(
            word in lower for word in ("slurm", "sbatch", "submit")
        ):
            tier = 1
        elif suffix in {".sh", ".bash", ""}:
            tier = 2
        elif suffix in {
            ".py",
            ".rb",
            ".pl",
            ".j2",
            ".tmpl",
            ".in",
            ".md",
            ".rst",
            ".txt",
            ".yaml",
            ".yml",
        }:
            tier = 3
        else:
            tier = 4
        return tier, path

    def add_artifact(self, name, path, role, route):
        key = name + ":" + path
        repo = self.state["repositories"][name]
        if key not in self.state["artifacts"]:
            entry = repo["files"][path]
            self.state["artifacts"][key] = {
                "repository": name,
                "commit": repo["commit"],
                "path": path,
                "source_url": f"https://github.com/{name}/blob/{repo['commit']}/{urllib.parse.quote(path, safe='/')}",
                "blob_sha": entry["sha"],
                "tree_size_bytes": entry["size"],
                "roles": [],
                "discovery_routes": [],
                "collection_status": "pending",
                "license": repo["license"],
                "classification": None,
            }
        artifact = self.state["artifacts"][key]
        if role not in artifact["roles"]:
            artifact["roles"].append(role)
        if route not in artifact["discovery_routes"]:
            artifact["discovery_routes"].append(route)
        return artifact

    def select_candidates(self):
        if "candidate_selection" in self.state:
            return
        queues = {}
        for name, repo in sorted(self.state["repositories"].items()):
            if repo["status"] != "ready":
                continue
            paths = sorted(
                repo["files"], key=lambda path: self.path_priority(name, path)
            )
            queues[name] = paths[: self.settings["max_candidates_per_repository"]]
            repo["candidate_frame_size"] = len(paths)
            if len(paths) > len(queues[name]):
                self.store.cap("candidates_per_repository")
        selected = []
        for index in range(max((len(paths) for paths in queues.values()), default=0)):
            for name, paths in queues.items():
                if index < len(paths):
                    selected.append((name, paths[index]))
        count = min(self.settings["max_candidates"], self.settings["max_total_files"])
        if len(selected) > count:
            self.store.cap("candidate_or_total_files")
        for name, path in selected[:count]:
            artifact = self.add_artifact(
                name,
                path,
                "candidate",
                {
                    "kind": "pinned_tree",
                    "priority_tier": self.path_priority(name, path)[0],
                },
            )
            if name in self.settings["repos"]:
                self.add_artifact(
                    name, path, "candidate", {"kind": "explicit_repository"}
                )
            for hit in self.state["repositories"][name]["search_hits"]:
                if hit["path"] == path:
                    route = {
                        "kind": "code_search",
                        "query_index": hit["query_index"],
                        "page": hit["page"],
                        "search_blob_sha": hit["sha"],
                        "pinned_comparison": hit["pinned_comparison"],
                    }
                    if route not in artifact["discovery_routes"]:
                        artifact["discovery_routes"].append(route)
        # Publish the phase marker only when every selected occurrence exists.
        # An interruption before this point can rebuild the same routes idempotently.
        self.state["candidate_selection"] = selected[:count]
        self.store.save()

    def download(self, artifact):
        if artifact["collection_status"] != "pending":
            return
        size, sha = artifact["tree_size_bytes"], artifact["blob_sha"]
        if (
            not isinstance(size, int)
            or size < 0
            or size > self.settings["max_file_bytes"]
        ):
            artifact["collection_status"] = "excluded_size"
            self.store.save()
            return
        local_path = "files/" + sha + ".blob"

        def save_blob(data):
            actual = hashlib.sha1(
                b"blob " + str(len(data)).encode() + b"\0" + data
            ).hexdigest()
            if len(data) != size or actual != sha:
                raise ValueError("Pinned blob mismatch")
            atomic_write(self.store.root, local_path, data)
            return {
                "local_path": local_path,
                "size_bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }

        try:
            existing = checked_file(self.store.root, local_path)
            if existing.exists():
                if existing.stat().st_size > self.settings["max_file_bytes"]:
                    raise MiningError("Stored file exceeds configured size")
                data = existing.read_bytes()
                result = save_blob(data)
            else:
                self.verify_public(artifact["repository"])
                result = self.client.get(
                    f"blob:{sha}",
                    f"repos/{artifact['repository']}/git/blobs/{sha}",
                    save_blob,
                    raw=True,
                    expected_size=size,
                )
                data = checked_file(self.store.root, result["local_path"]).read_bytes()
            analysis = characterize(artifact["path"], data)
            artifact.update(
                result,
                collection_status="downloaded",
                retrieved_at=utc_now(),
                classification=analysis,
            )
        except ApiFailure as exc:
            artifact.update(collection_status="failed", error=str(exc))
            print(
                f"File {artifact['repository']}:{artifact['path']}: {exc}",
                file=sys.stderr,
            )
        self.store.save()

    def select_context(self):
        if self.state.get("context_selected"):
            return
        contexts = sum(
            "candidate" not in artifact["roles"]
            for artifact in self.state["artifacts"].values()
        )
        for name, path in self.state["candidate_selection"]:
            artifact = self.state["artifacts"][name + ":" + path]
            if artifact["collection_status"] != "downloaded":
                continue
            analysis = artifact["classification"]
            repo = self.state["repositories"][name]
            relationships = resolve_dependencies(
                path, analysis["dependencies"], set(repo["files"])
            )
            # Context must relate to content evidence; arbitrary screened files do
            # not each pull a README. This does not select on any defect condition.
            if analysis["classifications"] != ["other_or_uncertain"]:
                parent = PurePosixPath(path).parent
                for nearby in sorted(repo["files"]):
                    filename = PurePosixPath(nearby).name.lower()
                    if (
                        PurePosixPath(nearby).parent in {parent, PurePosixPath(".")}
                        and filename
                        in {
                            "readme",
                            "readme.md",
                            "readme.rst",
                            "workflow.md",
                            "submitting.md",
                        }
                        and nearby != path
                    ):
                        relationships.append(
                            {
                                "kind": "nearby_documentation",
                                "reference": nearby,
                                "candidate_paths": [nearby],
                                "resolution": "nearby_documentation",
                                "uncertainty": "Proximity does not establish applicability",
                            }
                        )
            artifact["context_relationships"] = relationships
            chosen = set()
            for relation in relationships:
                available = []
                for target in relation["candidate_paths"]:
                    if target == path:
                        continue
                    key = name + ":" + target
                    if (
                        target not in chosen
                        and len(chosen) >= self.settings["max_context_per_candidate"]
                    ):
                        self.store.cap("context_per_candidate")
                        continue
                    if key not in self.state["artifacts"]:
                        if (
                            contexts >= self.settings["max_context_files"]
                            or len(self.state["artifacts"])
                            >= self.settings["max_total_files"]
                        ):
                            self.store.cap("context_or_total_files")
                            continue
                        contexts += 1
                    chosen.add(target)
                    self.add_artifact(
                        name,
                        target,
                        "context",
                        {
                            "kind": "context_reference",
                            "from_path": path,
                            "relationship": relation["kind"],
                            "resolution": relation["resolution"],
                        },
                    )
                    available.append(key)
                relation["artifact_keys"] = available
                relation["collection"] = (
                    "selected" if available else "unresolved_or_not_selected"
                )
        self.state["context_selected"] = True
        self.store.save()

    def run(self):
        self.store.recover_interruption()
        self.cached_at_start = set(self.state["responses"])
        self.state["stop_reason"] = None
        try:
            self.discover()
            self.state["phase"] = "trees"
            self.repositories()
            self.select_candidates()
            self.state["phase"] = "candidates"
            for name, path in self.state["candidate_selection"]:
                self.download(self.state["artifacts"][name + ":" + path])
            self.select_context()
            self.state["phase"] = "context"
            for artifact in self.state["artifacts"].values():
                self.download(artifact)
            self.annotate_submission_targets()
            self.state["phase"] = "done"
        except StopCollection as exc:
            self.state["stop_reason"] = str(exc)
            print(str(exc), file=sys.stderr)
        self.store.save()
        return write_reports(self.store)

    def annotate_submission_targets(self):
        for artifact in self.state["artifacts"].values():
            for relation in artifact.get("context_relationships", []):
                if (
                    relation["kind"] != "sbatch_target"
                    or len(relation["candidate_paths"]) != 1
                ):
                    continue
                for key in relation.get("artifact_keys", []):
                    target = self.state["artifacts"][key]
                    if target["collection_status"] != "downloaded":
                        continue
                    analysis = target["classification"]
                    # A literal target is a candidate even when all options are
                    # passed by its wrapper. Runtime cwd and execution stay unknown.
                    if "candidate_batch_script" not in analysis["classifications"]:
                        analysis["classifications"].append("candidate_batch_script")
                    evidence = {
                        "kind": "candidate_literal_submission_target",
                        "from_path": artifact["path"],
                        "line": relation.get("line"),
                        "uncertainty": relation["uncertainty"],
                    }
                    if not any(
                        row["kind"] == evidence["kind"] for row in analysis["evidence"]
                    ):
                        # One representative relationship supplies the type hint;
                        # every occurrence remains in discovery_routes and in the
                        # referring artifact's context_relationships.
                        analysis["evidence"].insert(0, evidence)
                        if len(analysis["evidence"]) > MAX_ITEMS:
                            analysis["evidence"].pop()
                            analysis["truncation"]["evidence"] = (
                                analysis["truncation"].get("evidence", 0) + 1
                            )


def verify_downloads(store):
    for artifact in store.state["artifacts"].values():
        if artifact["collection_status"] == "downloaded":
            path = checked_file(store.root, artifact["local_path"])
            if not path.is_file() or path.stat().st_size != artifact["size_bytes"]:
                raise MiningError(
                    "A stored download is missing or modified; restore it before resuming/reporting"
                )
            if hashlib.sha256(path.read_bytes()).hexdigest() != artifact["sha256"]:
                raise MiningError(
                    "A stored download is modified; restore it before resuming/reporting"
                )


def summary_data(store):
    state = store.state
    artifacts = list(state["artifacts"].values())
    downloaded = [row for row in artifacts if row["collection_status"] == "downloaded"]
    groups = {}
    for row in downloaded:
        groups.setdefault(row["sha256"], []).append(
            row["repository"] + ":" + row["path"]
        )
    per_repo = {}
    for name, repo in sorted(state["repositories"].items()):
        rows = [row for row in downloaded if row["repository"] == name]
        per_repo[name] = {
            "status": repo["status"],
            "candidate_frame_size": repo.get("candidate_frame_size", 0),
            "selected_occurrences": sum(row["repository"] == name for row in artifacts),
            "downloaded_occurrences": len(rows),
            "unique_contents": len({row["sha256"] for row in rows}),
            "fork": repo.get("fork"),
            "parent": repo.get("parent"),
            "license": repo.get("license", {"state": "unknown", "spdx_id": None}),
        }
    failure = (
        any(row["collection_status"] in {"pending", "failed"} for row in artifacts)
        or any(
            repo["status"] in {"pending", "failed"}
            for repo in state["repositories"].values()
        )
        or any("error" in row for row in state["discovery"])
    )
    status = (
        "partial"
        if failure or state["caps"] or state["stop_reason"] or state["phase"] != "done"
        else "completed"
    )
    if not downloaded and (failure or state["stop_reason"]):
        status = "failed"
    categories = Counter(
        category
        for row in downloaded
        for category in row["classification"]["classifications"]
    )
    relationships = [
        relation
        for row in artifacts
        for relation in row.get("context_relationships", [])
    ]
    return {
        "status": status,
        "phase": state["phase"],
        "created_at": state["created_at"],
        "settings": state["settings"],
        "usage": state["usage"],
        "stop_reason": state["stop_reason"],
        "repositories_in_frame": len(state.get("repository_frame", [])),
        "repositories_selected": len(state.get("repository_selection", [])),
        "repositories_not_selected": len(state.get("repository_frame", []))
        - len(state.get("repository_selection", [])),
        "candidate_tree_frame_occurrences": sum(
            repo.get("candidate_frame_size", 0)
            for repo in state["repositories"].values()
        ),
        "candidate_occurrences_not_selected": sum(
            repo.get("candidate_frame_size", 0)
            for repo in state["repositories"].values()
        )
        - sum("candidate" in row["roles"] for row in artifacts),
        "public_repositories_pinned": sum(
            repo.get("commit") is not None for repo in state["repositories"].values()
        ),
        "repositories_with_downloads": len({row["repository"] for row in downloaded}),
        "candidate_occurrences_selected": sum(
            "candidate" in row["roles"] for row in artifacts
        ),
        "context_only_occurrences_selected": sum(
            "candidate" not in row["roles"] for row in artifacts
        ),
        "downloaded_file_occurrences": len(downloaded),
        "unique_contents": len(groups),
        "duplicate_groups": {
            key: paths for key, paths in groups.items() if len(paths) > 1
        },
        "collection_statuses": dict(
            Counter(row["collection_status"] for row in artifacts)
        ),
        "repository_statuses": dict(
            Counter(repo["status"] for repo in state["repositories"].values())
        ),
        "failure_reasons": dict(
            Counter(
                row["error"]
                for row in [
                    *state["repositories"].values(),
                    *artifacts,
                    *state["discovery"],
                ]
                if "error" in row
            )
        ),
        "tree_exclusions": dict(
            sum(
                (
                    Counter(repo.get("excluded_tree_entries", {}))
                    for repo in state["repositories"].values()
                ),
                Counter(),
            )
        ),
        "private_search_hits_excluded": sum(
            page.get("private_hits_excluded", 0) for page in state["discovery"]
        ),
        "provisional_categories": dict(categories),
        "extension_distribution": dict(
            Counter(row["classification"]["facts"]["extension"] for row in downloaded)
        ),
        "tutorial_occurrences": sum(
            row["classification"]["provenance"]["tutorial"] for row in downloaded
        ),
        "generated_occurrences": sum(
            row["classification"]["provenance"]["generated"] for row in downloaded
        ),
        "context_resolution": dict(Counter(row["resolution"] for row in relationships)),
        "context_relationships_with_downloads": sum(
            any(
                state["artifacts"][key]["collection_status"] == "downloaded"
                for key in row.get("artifact_keys", [])
            )
            for row in relationships
        ),
        "search_revision_comparisons": dict(
            Counter(
                hit["pinned_comparison"]
                for repo in state["repositories"].values()
                for hit in repo.get("search_hits", [])
            )
        ),
        "cap_hits": sorted(state["caps"]),
        "per_repository": per_repo,
        "limitations": LIMITATIONS,
    }


def csv_safe(value):
    text = str(value)
    return (
        "'" + text
        if text.lstrip().startswith(("=", "+", "-", "@", "\t", "\r"))
        else text
    )


def write_reports(store):
    store.recover_interruption()
    verify_downloads(store)
    summary = summary_data(store)
    store.state["status"] = summary["status"]
    store.save()
    rows = [store.state["artifacts"][key] for key in sorted(store.state["artifacts"])]
    atomic_write(
        store.root,
        "inventory.jsonl",
        b"".join((json.dumps(row, sort_keys=True) + "\n").encode() for row in rows),
    )
    atomic_write(store.root, "summary.json", json_bytes(summary))
    # Only aggregate values appear in prose: no repository source excerpts,
    # personal paths, emails, or untrusted Markdown are reproduced as examples.
    lines = [
        "# Public repository artifact collection",
        "",
        f"Status: **{summary['status']}**.",
        "",
        f"Selected {summary['repositories_selected']} repositories; pinned {summary['public_repositories_pinned']} public repositories; {summary['repositories_with_downloads']} contributed downloads.",
        "",
        f"Downloaded {summary['downloaded_file_occurrences']} file occurrences with {summary['unique_contents']} unique contents. Selected {summary['candidate_occurrences_selected']} candidates and {summary['context_only_occurrences_selected']} context-only occurrences.",
        "",
    ]
    for title, key in [
        ("Provisional categories (overlapping)", "provisional_categories"),
        ("Extensions", "extension_distribution"),
        ("Collection outcomes", "collection_statuses"),
        ("Repository outcomes", "repository_statuses"),
        ("Failure reasons", "failure_reasons"),
        ("Tree exclusions", "tree_exclusions"),
        ("Context resolution", "context_resolution"),
    ]:
        lines.extend(
            [
                "## " + title,
                "",
                "```json",
                json.dumps(summary[key], sort_keys=True, indent=2),
                "```",
                "",
            ]
        )
    lines.extend(
        [
            "## Duplication and context",
            "",
            f"{len(summary['duplicate_groups'])} exact duplicate groups; {summary['context_relationships_with_downloads']} relationships have a downloaded candidate context. Per-repository counts, fork parents, license state and all occurrences are retained in summary.json and inventory.jsonl. No copying direction is inferred.",
            "",
            "## Limits and unresolved work",
            "",
            LIMITATIONS,
            "",
            "Cap hits: " + (", ".join(summary["cap_hits"]) or "none") + ".",
            "",
            "See run.json for query pages, reported counts, incomplete flags, timestamps, failures and budgets.",
            "",
        ]
    )
    atomic_write(store.root, "summary.md", "\n".join(lines).encode())
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(
        [
            "repository",
            "commit",
            "path",
            "source_url",
            "roles",
            "collection_status",
            "provisional_classifications",
            "classification_evidence",
            "sha256",
            "license_state",
            "context_relationships",
            "manual_label",
            "manual_notes",
        ]
    )
    for row in rows:
        analysis = row["classification"] or {}
        writer.writerow(
            [
                csv_safe(value)
                for value in [
                    row["repository"],
                    row["commit"],
                    row["path"],
                    row["source_url"],
                    ";".join(row["roles"]),
                    row["collection_status"],
                    ";".join(analysis.get("classifications", [])),
                    json.dumps(analysis.get("evidence", [])),
                    row.get("sha256", ""),
                    row["license"]["state"],
                    len(row.get("context_relationships", [])),
                    "",
                    "",
                ]
            ]
        )
    atomic_write(store.root, "review.csv", output.getvalue().encode())
    return summary


def parse_settings(args):
    settings = {key: getattr(args, key) for key in DEFAULTS}
    for key, value in settings.items():
        if value < (
            0
            if key
            in {
                "max_context_files",
                "max_context_per_candidate",
                "retries",
                "max_retry_wait",
            }
            else 1
        ):
            raise MiningError(f"Invalid --{key.replace('_', '-')} limit")
    if (
        settings["per_page"] > 100
        or settings["search_pages"] * settings["per_page"] > 1000
    ):
        raise MiningError(
            "REST search permits at most 100 per page and 1,000 results per query"
        )
    repos = {}
    for value in args.repo:
        name, separator, ref = value.partition("@")
        name = name.lower()
        if not safe_repo(name) or (separator and not SHA_RE.fullmatch(ref)):
            raise MiningError(
                "Use --repo OWNER/NAME or OWNER/NAME@40-lowercase-hex-commit"
            )
        if name in repos and repos[name] != (ref or None):
            raise MiningError("Conflicting revisions for one repository")
        repos[name] = ref or None
    queries = (
        args.query if args.query is not None else ([] if repos else DEFAULT_QUERIES)
    )
    if any(
        not query.strip() or re.search(r"\b(content|symbol):", query)
        for query in queries
    ):
        raise MiningError(
            "Use nonempty legacy REST code-search queries, not browser content:/symbol: syntax"
        )
    settings.update(
        repos=repos, queries=list(dict.fromkeys(queries)), api_version=API_VERSION
    )
    return settings


def main(argv=None):
    store = None
    try:
        parser = Parser(
            description=__doc__,
            epilog="stdout: one JSON result; stderr: progress. Exit 0 completed, 2 partial, 1 failed/invalid, 130 interrupted. Downloaded code is never executed.",
        )
        commands = parser.add_subparsers(
            dest="command", required=True, parser_class=Parser
        )
        collect = commands.add_parser(
            "collect", help="Start a new bounded public collection"
        )
        collect.add_argument(
            "--output", type=Path, default=Path("target/repository-mining/default")
        )
        collect.add_argument(
            "--repo",
            action="append",
            default=[],
            help="OWNER/NAME[@40-hex-commit]; repeatable; suppresses default search",
        )
        collect.add_argument(
            "--query",
            action="append",
            help="Repeatable legacy REST code query; explicit repositories can also be searched",
        )
        for key, value in DEFAULTS.items():
            collect.add_argument(
                "--" + key.replace("_", "-"),
                type=int,
                default=value,
                help=f"{LIMIT_HELP[key]} (default: {value})",
            )
        for command, help_text in [
            (
                "resume",
                "Resume saved pins/settings without repeating successful requests",
            ),
            ("report", "Regenerate reports offline from stored data"),
        ]:
            sub = commands.add_parser(command, help=help_text)
            sub.add_argument("--output", type=Path, required=True)
        args = parser.parse_args(argv)
        settings = parse_settings(args) if args.command == "collect" else None
        store = Store(args.output, settings)
        if args.command == "report":
            summary = write_reports(store)
        else:
            verify_downloads(store)
            summary = Collector(store).run()
        print(json.dumps(summary, sort_keys=True))
        return {"completed": 0, "partial": 2, "failed": 1}[summary["status"]]
    except KeyboardInterrupt:
        if store:
            store.state["stop_reason"] = (
                "Interrupted; resume retains completed requests and pins"
            )
            store.save()
        print(json.dumps({"status": "partial", "error": "Interrupted; use resume"}))
        return 130
    except (
        MiningError,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
    ) as exc:
        # No remote error bodies or credentials are incorporated into diagnostics.
        error = (
            str(exc)
            if isinstance(exc, MiningError)
            else "Local I/O or invalid stored-data error"
        )
        print(error, file=sys.stderr)
        print(json.dumps({"status": "failed", "error": error}))
        return 1
    finally:
        if store:
            store.close()


if __name__ == "__main__":
    sys.exit(main())

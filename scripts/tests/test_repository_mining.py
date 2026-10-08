from __future__ import annotations

import contextlib
import copy
import csv
import hashlib
import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from unittest import mock

SCRIPTS = Path(__file__).resolve().parents[1]
SCRIPT = SCRIPTS / "repository_mining.py"
SPEC = importlib.util.spec_from_file_location("repository_mining", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
mining = importlib.util.module_from_spec(SPEC)
with mock.patch.object(sys, "path", [str(SCRIPTS), *sys.path]):
    SPEC.loader.exec_module(mining)

COMMIT = "1" * 40
TREE = "2" * 40
OTHER_SHA = "3" * 40
JOB = b"#!/bin/sh\n#SBATCH --time=00:01:00\nsrun true\n"


def blob_sha(data):
    return hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()


def settings(**overrides):
    return {
        **mining.DEFAULTS,
        "repos": {"example/project": None},
        "queries": [],
        "api_version": mining.API_VERSION,
        **overrides,
    }


def response(data=None, *, status=200, headers=None, body=None, truncated=False):
    if body is None:
        body = json.dumps(data).encode()
    return status, headers or {}, body, truncated


class FakeTransport:
    """Every allowed request has an explicit response; no networking fallback."""

    def __init__(self):
        self.routes = {}
        self.calls = []

    def add(self, endpoint, *responses):
        self.routes.setdefault(endpoint, []).extend(responses)

    def __call__(self, endpoint, accept, byte_limit, timeout):
        self.calls.append((endpoint, accept, byte_limit, timeout))
        if not self.routes.get(endpoint):
            raise AssertionError(f"Unexpected request: {endpoint}")
        result = self.routes[endpoint].pop(0)
        if isinstance(result, BaseException):
            raise result
        status, headers, body, truncated = result
        if len(body) > byte_limit:
            return status, headers, body[:byte_limit], True
        return status, headers, body, truncated

    @property
    def endpoints(self):
        return [row[0] for row in self.calls]


class FakeClock:
    def __init__(self):
        self.now = 2000.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, duration):
        self.sleeps.append(duration)
        self.now += duration


def metadata(**overrides):
    return {
        "private": False,
        "visibility": "public",
        "default_branch": "main",
        "fork": False,
        "license": {"spdx_id": "MIT"},
        **overrides,
    }


def add_repository(
    fake,
    files=None,
    *,
    name="example/project",
    meta=None,
    entries=None,
    commit=COMMIT,
    tree_sha=TREE,
    ref="main",
    tree_overrides=None,
):
    files = {"job.sbatch": JOB} if files is None else files
    fake.add(f"repos/{name}", response(meta if meta is not None else metadata()))
    fake.add(
        f"repos/{name}/commits/{urllib.parse.quote(ref, safe='')}",
        response({"sha": commit, "commit": {"tree": {"sha": tree_sha}}}),
    )
    regular = [
        {
            "path": path,
            "type": "blob",
            "mode": "100644",
            "size": len(data),
            "sha": blob_sha(data),
        }
        for path, data in files.items()
    ]
    fake.add(
        f"repos/{name}/git/trees/{tree_sha}?recursive=1",
        response(
            {
                "sha": tree_sha,
                "truncated": False,
                "tree": regular if entries is None else entries,
                **(tree_overrides or {}),
            }
        ),
    )
    for data in files.values():
        fake.add(f"repos/{name}/git/blobs/{blob_sha(data)}", response(body=data))


def add_search(fake, query, page, items, *, total=None, incomplete=False, per_page=100):
    endpoint = "search/code?" + urllib.parse.urlencode(
        {"q": query, "page": page, "per_page": per_page}
    )
    fake.add(
        endpoint,
        response(
            {
                "total_count": len(items) if total is None else total,
                "incomplete_results": incomplete,
                "items": items,
            }
        ),
    )
    return endpoint


def search_hit(name="example/project", path="job.sbatch", sha=None, private=False):
    return {
        "repository": {"full_name": name, "private": private},
        "path": path,
        "sha": sha or blob_sha(JOB),
    }


class MiningTestCase(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        # macOS /tmp is itself a symlink, which Store deliberately rejects.
        self.directory = Path(temporary.name).resolve()
        self.store_number = 0
        self.clock = FakeClock()

    def new_store(self, **overrides):
        self.store_number += 1
        store = mining.Store(
            self.directory / str(self.store_number), settings(**overrides)
        )
        self.addCleanup(store.close)
        return store

    def client(self, store, fake):
        return mining.Client(
            store, transport=fake, sleep=self.clock.sleep, clock=self.clock
        )

    def collect(self, fake, **overrides):
        store = self.new_store(**overrides)
        with contextlib.redirect_stderr(io.StringIO()):
            summary = mining.Collector(store, self.client(store, fake)).run()
        return store, summary

    def run_main(self, arguments, fake=None):
        stdout, stderr = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(
                mining, "GitHubTransport", return_value=fake or FakeTransport()
            ),
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
        ):
            code = mining.main(arguments)
        self.assertEqual(len(stdout.getvalue().splitlines()), 1, stdout.getvalue())
        return code, json.loads(stdout.getvalue()), stderr.getvalue()


class CollectorTests(MiningTestCase):
    def test_pins_contents_and_sanitizes_saved_metadata(self):
        fake = FakeTransport()
        add_repository(
            fake, meta=metadata(owner={"email": "remote-person@example.invalid"})
        )
        store, summary = self.collect(fake)
        artifact = store.state["artifacts"]["example/project:job.sbatch"]
        self.assertEqual(summary["status"], "completed")
        self.assertEqual(artifact["commit"], COMMIT)
        self.assertEqual(artifact["blob_sha"], blob_sha(JOB))
        self.assertEqual(
            artifact["source_url"],
            f"https://github.com/example/project/blob/{COMMIT}/job.sbatch",
        )
        self.assertEqual((store.root / artifact["local_path"]).read_bytes(), JOB)
        self.assertEqual(summary["usage"]["api_requests"], 4)
        self.assertNotIn("remote-person", (store.root / "run.json").read_text())
        self.assertNotIn("default_branch", artifact)

    def test_private_search_hits_and_nonpublic_repositories_are_excluded(self):
        fake = FakeTransport()
        add_search(
            fake,
            "sbatch",
            1,
            [search_hit("private/secret", private=True), search_hit("example/project")],
        )
        fake.add(
            "repos/example/project",
            response(metadata(private=True, visibility="private")),
        )
        store, summary = self.collect(fake, repos={}, queries=["sbatch"])
        self.assertEqual(summary["private_search_hits_excluded"], 1)
        self.assertEqual(summary["downloaded_file_occurrences"], 0)
        self.assertEqual(
            summary["repository_statuses"],
            {"excluded_private_or_unknown_visibility": 1},
        )
        self.assertEqual(len(fake.calls), 2)
        self.assertNotIn("private/secret", (store.root / "run.json").read_text())

    def test_missing_public_visibility_confirmation_prevents_content_requests(self):
        for meta in ({"default_branch": "main"}, metadata(visibility="internal")):
            with self.subTest(meta=meta):
                fake = FakeTransport()
                fake.add("repos/example/project", response(meta))
                _, summary = self.collect(fake)
                self.assertEqual(fake.endpoints, ["repos/example/project"])
                self.assertEqual(summary["public_repositories_pinned"], 0)

    def test_explicit_commit_mismatch_fails_without_fetching_tree(self):
        fake = FakeTransport()
        add_repository(fake, ref=OTHER_SHA)
        store, summary = self.collect(fake, repos={"example/project": OTHER_SHA})
        self.assertEqual(summary["status"], "failed")
        self.assertEqual(len(fake.calls), 2)
        self.assertIn(
            "Requested commit differs",
            store.state["repositories"]["example/project"]["error"],
        )

    def test_returned_tree_must_match_the_pinned_commit(self):
        fake = FakeTransport()
        add_repository(fake, tree_overrides={"sha": OTHER_SHA})
        store, summary = self.collect(fake)
        self.assertEqual(summary["status"], "failed")
        self.assertEqual(len(fake.calls), 3)
        self.assertEqual(store.state["artifacts"], {})

    def test_wrong_blob_bytes_are_rejected_and_not_saved(self):
        fake = FakeTransport()
        add_repository(fake)
        endpoint = f"repos/example/project/git/blobs/{blob_sha(JOB)}"
        fake.routes[endpoint] = [response(body=b"x" * len(JOB))]
        store, summary = self.collect(fake)
        self.assertEqual(summary["status"], "failed")
        self.assertEqual(summary["collection_statuses"], {"failed": 1})
        self.assertFalse((store.root / "files" / f"{blob_sha(JOB)}.blob").exists())

    def test_search_mismatch_forks_and_repeated_routes_retain_all_occurrences(self):
        fake = FakeTransport()
        for query in ("SBATCH", "sbatch"):
            add_search(fake, query, 1, [search_hit(sha=OTHER_SHA), search_hit()])
        add_repository(fake, {"job.sbatch": JOB, "same.sbatch": JOB})
        add_repository(
            fake,
            name="fork/project",
            meta=metadata(fork=True, parent={"full_name": "example/project"}),
        )
        store, summary = self.collect(
            fake,
            repos={"example/project": None, "fork/project": None},
            queries=["SBATCH", "sbatch"],
        )
        self.assertEqual(summary["downloaded_file_occurrences"], 3)
        self.assertEqual(summary["unique_contents"], 1)
        self.assertEqual(len(next(iter(summary["duplicate_groups"].values()))), 3)
        self.assertEqual(
            summary["per_repository"]["fork/project"]["parent"], "example/project"
        )
        self.assertTrue(summary["per_repository"]["fork/project"]["fork"])
        self.assertEqual(sum("/git/blobs/" in value for value in fake.endpoints), 1)
        artifact = store.state["artifacts"]["example/project:job.sbatch"]
        routes = [
            route
            for route in artifact["discovery_routes"]
            if route["kind"] == "code_search"
        ]
        self.assertEqual(len(routes), 4)
        self.assertEqual(
            {route["pinned_comparison"] for route in routes},
            {"same_blob", "different_blob"},
        )
        self.assertEqual(
            summary["search_revision_comparisons"],
            {"different_blob": 2, "same_blob": 2},
        )

    def test_search_paging_caps_and_incomplete_flags_are_reported(self):
        fake = FakeTransport()
        for page in (1, 2):
            add_search(
                fake,
                "sbatch",
                page,
                [search_hit()],
                total=1500,
                incomplete=page == 1,
                per_page=1,
            )
        add_repository(fake)
        store, summary = self.collect(
            fake, repos={}, queries=["sbatch"], per_page=1, search_pages=2
        )
        self.assertEqual(summary["status"], "partial")
        self.assertEqual(len(store.state["discovery"]), 2)
        self.assertTrue(store.state["discovery"][-1]["stop"])
        self.assertEqual(summary["cap_hits"], ["search_incomplete", "search_results"])
        self.assertEqual(
            sum(value.startswith("search/") for value in fake.endpoints), 2
        )

    def test_private_hits_count_toward_search_page_progress(self):
        fake = FakeTransport()
        add_search(fake, "sbatch", 1, [search_hit(private=True)], total=2, per_page=1)
        add_search(fake, "sbatch", 2, [search_hit()], total=2, per_page=1)
        add_repository(fake)
        store, summary = self.collect(
            fake, repos={}, queries=["sbatch"], per_page=1, search_pages=2
        )
        self.assertEqual(summary["status"], "completed")
        self.assertEqual(len(store.state["discovery"]), 2)
        self.assertEqual(summary["private_search_hits_excluded"], 1)

    def test_repository_and_candidate_caps_use_round_robin_selection(self):
        fake = FakeTransport()
        files = {"a.sbatch": JOB, "b.sbatch": JOB, "c.sbatch": JOB}
        add_repository(fake, files, name="a/project")
        add_repository(fake, files, name="b/project")
        store, summary = self.collect(
            fake,
            repos={"z/project": None, "b/project": None, "a/project": None},
            max_repositories=2,
            max_candidates=3,
            max_candidates_per_repository=2,
        )
        self.assertEqual(
            store.state["candidate_selection"],
            [
                ("a/project", "a.sbatch"),
                ("b/project", "a.sbatch"),
                ("a/project", "b.sbatch"),
            ],
        )
        self.assertEqual(summary["candidate_occurrences_selected"], 3)
        self.assertEqual(
            summary["cap_hits"],
            ["candidate_or_total_files", "candidates_per_repository", "repositories"],
        )
        self.assertNotIn("repos/z/project", fake.endpoints)

    def test_total_file_cap_also_limits_candidate_selection(self):
        fake = FakeTransport()
        add_repository(fake, {"a.sbatch": JOB, "b.sbatch": JOB})
        _, summary = self.collect(fake, max_total_files=1, max_candidates=10)
        self.assertEqual(summary["candidate_occurrences_selected"], 1)
        self.assertIn("candidate_or_total_files", summary["cap_hits"])

    def test_context_and_total_caps_retain_unselected_relationships(self):
        files = {
            "job.sbatch": b"#!/bin/sh\n#SBATCH --nodes=1\nsource a.inc\nsource b.inc\n",
            "a.inc": b"export A=1\n",
            "b.inc": b"export B=2\n",
        }
        for overrides, expected, cap in (
            ({"max_context_files": 0}, 0, "context_or_total_files"),
            ({"max_context_files": 1}, 1, "context_or_total_files"),
            ({"max_total_files": 1}, 0, "context_or_total_files"),
            ({"max_context_per_candidate": 1}, 1, "context_per_candidate"),
        ):
            with self.subTest(overrides=overrides):
                fake = FakeTransport()
                add_repository(fake, files)
                store, summary = self.collect(fake, max_candidates=1, **overrides)
                self.assertEqual(summary["context_only_occurrences_selected"], expected)
                self.assertEqual(summary["downloaded_file_occurrences"], expected + 1)
                self.assertIn(cap, summary["cap_hits"])
                relationships = store.state["artifacts"]["example/project:job.sbatch"][
                    "context_relationships"
                ]
                self.assertEqual(len(relationships), 2)
                self.assertTrue(
                    any(
                        row["collection"] == "unresolved_or_not_selected"
                        for row in relationships
                    )
                )

    def test_context_is_one_hop_and_existing_candidates_keep_both_roles(self):
        fake = FakeTransport()
        add_repository(
            fake,
            {
                "job.sbatch": b"#!/bin/sh\n#SBATCH --nodes=1\nsource a.inc\n",
                "a.inc": b"source b.inc\n",
                "b.inc": b"echo downstream\n",
            },
        )
        store, summary = self.collect(fake, max_candidates=1)
        self.assertEqual(summary["downloaded_file_occurrences"], 2)
        self.assertNotIn("example/project:b.inc", store.state["artifacts"])
        fake = FakeTransport()
        add_repository(
            fake,
            {
                "job.sbatch": b"#!/bin/sh\n#SBATCH --nodes=1\nsource helper.sh\n",
                "helper.sh": b"echo helper\n",
            },
        )
        store, summary = self.collect(fake)
        self.assertEqual(
            store.state["artifacts"]["example/project:helper.sh"]["roles"],
            ["candidate", "context"],
        )
        self.assertEqual(summary["context_only_occurrences_selected"], 0)

    def test_submission_targets_keep_bounded_evidence_and_all_referring_occurrences(
        self,
    ):
        fake = FakeTransport()
        add_repository(
            fake,
            {
                "first.sh": b"#!/bin/sh\nsbatch --nodes=1 payload\n",
                "second.sh": b"#!/bin/sh\nsbatch --nodes=2 payload\n",
                "payload": b"#!/bin/sh\n" + b"srun true\n" * 220,
            },
        )
        store, summary = self.collect(fake)
        target = store.state["artifacts"]["example/project:payload"]
        self.assertIn(
            "candidate_batch_script", target["classification"]["classifications"]
        )
        self.assertEqual(target["classification"]["facts"]["directive_lines"], [])
        self.assertLessEqual(
            len(target["classification"]["evidence"]), mining.MAX_ITEMS
        )
        routes = [
            r for r in target["discovery_routes"] if r["kind"] == "context_reference"
        ]
        self.assertEqual({r["from_path"] for r in routes}, {"first.sh", "second.sh"})
        before = copy.deepcopy(target)
        mining.Collector(store).annotate_submission_targets()
        self.assertEqual(target, before)
        self.assertEqual(summary["unique_contents"], 3)

    def test_unsafe_paths_symlinks_and_submodules_are_not_downloaded(self):
        fake = FakeTransport()
        entries = [
            {
                "path": "job.sbatch",
                "type": "blob",
                "mode": "100755",
                "size": len(JOB),
                "sha": blob_sha(JOB),
            },
            {
                "path": "../escape.sh",
                "type": "blob",
                "mode": "100644",
                "size": 1,
                "sha": OTHER_SHA,
            },
            {
                "path": "linked.sh",
                "type": "blob",
                "mode": "120000",
                "size": 1,
                "sha": OTHER_SHA,
            },
            {"path": "module", "type": "commit", "mode": "160000", "sha": OTHER_SHA},
            {
                "path": ".git/config",
                "type": "blob",
                "mode": "100644",
                "size": 1,
                "sha": OTHER_SHA,
            },
            {
                "path": "invalid.sh",
                "type": "blob",
                "mode": "100644",
                "size": 1,
                "sha": "bad",
            },
            {"path": "nested", "type": "tree", "mode": "040000", "sha": OTHER_SHA},
        ]
        add_repository(fake, entries=entries)
        store, summary = self.collect(fake)
        self.assertEqual(list(store.state["artifacts"]), ["example/project:job.sbatch"])
        self.assertEqual(
            summary["tree_exclusions"],
            {
                "unsafe_path": 2,
                "symlink_submodule_or_nonregular": 2,
                "invalid_blob_id": 1,
            },
        )
        self.assertEqual(len(fake.calls), 4)

    def test_oversized_files_are_retained_as_exclusions_without_blob_request(self):
        fake = FakeTransport()
        add_repository(fake)
        _, summary = self.collect(fake, max_file_bytes=len(JOB) - 1)
        self.assertEqual(summary["collection_statuses"], {"excluded_size": 1})
        self.assertEqual(summary["downloaded_file_occurrences"], 0)
        self.assertEqual(len(fake.calls), 3)

    def test_tree_caps_and_upstream_truncation_make_the_summary_partial(self):
        for overrides, tree in (
            ({"max_tree_entries": 1}, {}),
            ({}, {"truncated": True}),
        ):
            with self.subTest(overrides=overrides, tree=tree):
                fake = FakeTransport()
                add_repository(
                    fake, {"a.sbatch": JOB, "b.sbatch": JOB}, tree_overrides=tree
                )
                store, summary = self.collect(fake, **overrides)
                self.assertEqual(summary["status"], "partial")
                self.assertIn("tree_entries", summary["cap_hits"])
                self.assertEqual(
                    store.state["repositories"]["example/project"]["tree_inventory"][
                        "reported_entries"
                    ],
                    2,
                )


class ClientTests(MiningTestCase):
    def test_api_budget_counts_retries_and_cached_success_needs_no_request(self):
        store = self.new_store(max_api_requests=2)
        fake = FakeTransport()
        fake.add(
            "repos/example/project",
            response(status=503, body=b"busy"),
            response({"ok": True}),
        )
        client = self.client(store, fake)
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(
                client.get("one", "repos/example/project", lambda data: data),
                {"ok": True},
            )
        self.assertEqual(client.get("one", "unused", lambda data: data), {"ok": True})
        with self.assertRaises(mining.StopCollection):
            client.get("two", "unused", lambda data: data)
        self.assertEqual(store.state["usage"]["api_requests"], 2)
        self.assertEqual(self.clock.sleeps, [1.0])
        self.assertIn("api_or_download_budget", store.state["caps"])

    def test_response_bytes_include_failures_and_retries(self):
        failed, success = response(status=503, body=b"busy"), response({"value": 1})
        store = self.new_store(max_download_bytes=len(failed[2]) + len(success[2]))
        fake = FakeTransport()
        fake.add("resource", failed, success)
        client = self.client(store, fake)
        with contextlib.redirect_stderr(io.StringIO()):
            client.get("one", "resource", lambda data: data)
        self.assertEqual(
            store.state["usage"]["download_bytes"], len(failed[2]) + len(success[2])
        )
        self.assertEqual(fake.calls[-1][2], len(success[2]))
        with self.assertRaises(mining.StopCollection):
            client.get("two", "not-requested", lambda data: data)
        self.assertEqual(len(fake.calls), 2)

    def test_download_budget_does_not_start_a_blob_that_cannot_fit(self):
        store = self.new_store(max_download_bytes=4)
        fake = FakeTransport()
        with self.assertRaises(mining.StopCollection):
            self.client(store, fake).get(
                "blob", "unused", lambda data: data, raw=True, expected_size=5
            )
        self.assertEqual(fake.calls, [])
        self.assertIn("download_bytes", store.state["caps"])

    def test_oversized_response_is_bounded_and_not_cached_as_success(self):
        for limit, cap in (("max_response_bytes", False), ("max_download_bytes", True)):
            with self.subTest(limit=limit):
                store = self.new_store(**{limit: 5})
                fake = FakeTransport()
                fake.add("resource", response(body=b"0123456789"))
                with self.assertRaises(mining.ApiFailure):
                    self.client(store, fake).get("one", "resource", lambda data: data)
                self.assertEqual(store.state["usage"]["download_bytes"], 5)
                self.assertEqual(
                    store.state["requests"][0]["outcome"], "response_too_large"
                )
                self.assertEqual("download_bytes" in store.state["caps"], cap)

    def test_transient_statuses_retry_but_permanent_statuses_do_not(self):
        for status in (500, 502, 503, 504, 403, 404, 302):
            with self.subTest(status=status):
                self.clock = FakeClock()
                store = self.new_store()
                fake = FakeTransport()
                fake.add(
                    "resource",
                    response(status=status, body=b"remote detail"),
                    response({"ok": True}),
                )
                client = self.client(store, fake)
                with contextlib.redirect_stderr(io.StringIO()):
                    if status >= 500:
                        self.assertEqual(
                            client.get("one", "resource", lambda data: data),
                            {"ok": True},
                        )
                        self.assertEqual(len(fake.calls), 2)
                        self.assertEqual(self.clock.sleeps, [1.0])
                    else:
                        with self.assertRaises(mining.ApiFailure):
                            client.get("one", "resource", lambda data: data)
                        with self.assertRaises(mining.ApiFailure):
                            client.get("one", "resource", lambda data: data)
                        self.assertEqual(len(fake.calls), 1)
                        self.assertEqual(self.clock.sleeps, [])

    def test_retry_after_and_primary_reset_are_respected(self):
        for status, headers, delay in (
            (429, {"retry-after": "3"}, 3),
            (403, {"x-ratelimit-remaining": "0", "x-ratelimit-reset": "2004"}, 5),
            (503, {"retry-after": "Thu, 01 Jan 1970 00:33:24 GMT"}, 4),
        ):
            with self.subTest(status=status, headers=headers):
                self.clock = FakeClock()
                store = self.new_store()
                fake = FakeTransport()
                fake.add(
                    "resource",
                    response(status=status, headers=headers, body=b"retry"),
                    response({}),
                )
                with contextlib.redirect_stderr(io.StringIO()):
                    self.client(store, fake).get("one", "resource", lambda data: data)
                self.assertEqual(self.clock.sleeps, [delay])
                self.assertEqual(store.state["requests"][0]["headers"], headers)

    def test_secondary_limit_without_delay_stops_instead_of_shortening_wait(self):
        store = self.new_store(max_retry_wait=30)
        fake = FakeTransport()
        fake.add("resource", response(status=403, body=b"API rate limit exceeded"))
        with self.assertRaisesRegex(mining.StopCollection, "wait exceeds"):
            self.client(store, fake).get("one", "resource", lambda data: data)
        self.assertEqual(self.clock.sleeps, [])
        self.assertEqual(store.state["rate_gates"]["all"], self.clock.now + 60)
        self.assertNotIn("one", store.state["responses"])

    def test_successful_primary_limit_gate_applies_to_the_same_resource_only(self):
        store = self.new_store(max_retry_wait=2)
        fake = FakeTransport()
        fake.add(
            "search/code?q=a",
            response(
                {}, headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": "2100"}
            ),
        )
        fake.add("repos/example/project", response({}))
        client = self.client(store, fake)
        client.get("search", "search/code?q=a", lambda data: data)
        client.get("core", "repos/example/project", lambda data: data)
        with self.assertRaises(mining.StopCollection):
            client.get("search2", "search/code?q=b", lambda data: data)
        self.assertEqual(len(fake.calls), 2)

    def test_exhausted_retries_and_network_failure_reservations_are_bounded(self):
        store = self.new_store(retries=1, max_response_bytes=128)
        fake = FakeTransport()
        fake.add(
            "resource",
            OSError("untrusted transport detail"),
            response(status=503, body=b"busy"),
        )
        with (
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaisesRegex(mining.ApiFailure, "retries exhausted"),
        ):
            self.client(store, fake).get("one", "resource", lambda data: data)
        self.assertEqual(
            store.state["usage"], {"api_requests": 2, "download_bytes": 132}
        )
        self.assertEqual(store.state["requests"][0]["uncertain_bytes_reserved"], 128)
        self.assertNotIn(
            "untrusted transport detail", (store.root / "run.json").read_text()
        )

    def test_authentication_and_remote_errors_do_not_leak_response_text(self):
        for status in (401, 403):
            with self.subTest(status=status):
                store = self.new_store()
                fake = FakeTransport()
                fake.add(
                    "resource",
                    response(
                        status=status,
                        headers={"x-secret": "secret-header"},
                        body=b"secret-error-body",
                    ),
                )
                expected = mining.StopCollection if status == 401 else mining.ApiFailure
                with self.assertRaises(expected) as caught:
                    self.client(store, fake).get("one", "resource", lambda data: data)
                persisted = (store.root / "run.json").read_text()
                self.assertNotIn("secret", persisted)
                self.assertNotIn("secret", str(caught.exception))
                self.assertEqual(len(fake.calls), 1)


class ResumeAndReportingTests(MiningTestCase):
    def test_interrupted_characterization_resumes_from_the_saved_blob(self):
        fake = FakeTransport()
        add_repository(fake)
        store = self.new_store()
        collector = mining.Collector(store, self.client(store, fake))
        with (
            mock.patch.object(mining, "characterize", side_effect=KeyboardInterrupt()),
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(KeyboardInterrupt),
        ):
            collector.run()
        store.save()  # main checkpoints current state on KeyboardInterrupt.
        used = copy.deepcopy(store.state["usage"])
        root = store.root
        self.assertTrue((root / "files" / f"{blob_sha(JOB)}.blob").is_file())
        store.close()
        resumed = mining.Store(root)
        self.addCleanup(resumed.close)
        resumed_fake = FakeTransport()
        summary = mining.Collector(resumed, self.client(resumed, resumed_fake)).run()
        self.assertEqual(summary["status"], "completed")
        self.assertEqual(summary["usage"], used)
        self.assertEqual(resumed_fake.calls, [])
        artifact = resumed.state["artifacts"]["example/project:job.sbatch"]
        self.assertEqual(artifact["collection_status"], "downloaded")
        self.assertIsNotNone(artifact["classification"])

    def test_interrupted_candidate_selection_resumes_all_selected_artifacts(self):
        fake = FakeTransport()
        add_repository(fake, {"a.sbatch": JOB, "b.sbatch": JOB})
        store = self.new_store()
        collector = mining.Collector(store, self.client(store, fake))
        original_add = collector.add_artifact

        def interrupt_after_add(*arguments):
            original_add(*arguments)
            raise KeyboardInterrupt()

        with (
            mock.patch.object(
                collector, "add_artifact", side_effect=interrupt_after_add
            ),
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(KeyboardInterrupt),
        ):
            collector.run()
        store.save()  # main checkpoints current state on KeyboardInterrupt.
        root = store.root
        store.close()
        resumed = mining.Store(root)
        self.addCleanup(resumed.close)
        resumed_fake = FakeTransport()
        resumed_fake.add("repos/example/project", response(metadata()))
        resumed_fake.add(
            f"repos/example/project/git/blobs/{blob_sha(JOB)}", response(body=JOB)
        )
        with contextlib.redirect_stderr(io.StringIO()):
            summary = mining.Collector(
                resumed, self.client(resumed, resumed_fake)
            ).run()
        self.assertEqual(summary["status"], "completed")
        self.assertEqual(summary["downloaded_file_occurrences"], 2)

    def test_interrupted_context_selection_keeps_the_original_context_budget(self):
        fake = FakeTransport()
        add_repository(
            fake,
            {
                "job.sbatch": b"#!/bin/sh\n#SBATCH --nodes=1\nsource a.inc\nsource b.inc\n",
                "a.inc": b"export A=1\n",
                "b.inc": b"export B=2\n",
            },
        )
        store = self.new_store(max_candidates=1, max_context_files=1)
        collector = mining.Collector(store, self.client(store, fake))
        original_add = collector.add_artifact

        def interrupt_on_context(name, path, role, route):
            result = original_add(name, path, role, route)
            if role == "context":
                raise KeyboardInterrupt()
            return result

        with (
            mock.patch.object(
                collector, "add_artifact", side_effect=interrupt_on_context
            ),
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(KeyboardInterrupt),
        ):
            collector.run()
        store.save()  # main checkpoints current state on KeyboardInterrupt.
        root = store.root
        store.close()
        resumed = mining.Store(root)
        self.addCleanup(resumed.close)
        resumed_fake = FakeTransport()
        resumed_fake.add("repos/example/project", response(metadata()))
        for data in (b"export A=1\n", b"export B=2\n"):
            resumed_fake.add(
                f"repos/example/project/git/blobs/{blob_sha(data)}", response(body=data)
            )
        with contextlib.redirect_stderr(io.StringIO()):
            summary = mining.Collector(
                resumed, self.client(resumed, resumed_fake)
            ).run()
        self.assertEqual(summary["context_only_occurrences_selected"], 1)
        self.assertEqual(summary["downloaded_file_occurrences"], 2)
        self.assertIn("context_or_total_files", summary["cap_hits"])

    def test_interruption_reuses_search_pin_tree_and_successful_download(self):
        fake = FakeTransport()
        other = JOB + b"echo other\n"
        add_search(fake, "sbatch", 1, [search_hit(path="a.sbatch")])
        add_repository(fake, {"a.sbatch": JOB, "b.sbatch": other})
        interrupted_endpoint = f"repos/example/project/git/blobs/{blob_sha(other)}"
        fake.routes[interrupted_endpoint] = [KeyboardInterrupt()]
        store = self.new_store(queries=["sbatch"], max_response_bytes=8192)
        with (
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(KeyboardInterrupt),
        ):
            mining.Collector(store, self.client(store, fake)).run()
        used = copy.deepcopy(store.state["usage"])
        reserved = store.state["in_flight"]["reserved_bytes"]
        root = store.root
        store.close()
        resumed = mining.Store(root)
        self.addCleanup(resumed.close)
        resumed_fake = FakeTransport()
        visibility = response(metadata())
        resumed_fake.add("repos/example/project", visibility)
        resumed_fake.add(interrupted_endpoint, response(body=other))
        with contextlib.redirect_stderr(io.StringIO()):
            summary = mining.Collector(
                resumed, self.client(resumed, resumed_fake)
            ).run()
        self.assertEqual(summary["status"], "completed")
        self.assertEqual(
            resumed_fake.endpoints, ["repos/example/project", interrupted_endpoint]
        )
        self.assertEqual(summary["downloaded_file_occurrences"], 2)
        self.assertEqual(
            summary["usage"]["download_bytes"],
            used["download_bytes"] + reserved + len(visibility[2]) + len(other),
        )
        self.assertEqual(
            resumed.state["repositories"]["example/project"]["commit"], COMMIT
        )
        self.assertEqual(
            resumed.state["requests"][-3]["outcome"], "interrupted_bytes_reserved"
        )

    def test_interrupted_paging_keeps_completed_search_pages(self):
        store = self.new_store(
            repos={}, queries=["sbatch"], per_page=1, max_response_bytes=512
        )
        fake = FakeTransport()
        first = add_search(fake, "sbatch", 1, [search_hit()], total=2, per_page=1)
        second = add_search(fake, "sbatch", 2, [search_hit()], total=2, per_page=1)
        fake.routes[second] = [KeyboardInterrupt()]
        with self.assertRaises(KeyboardInterrupt):
            mining.Collector(store, self.client(store, fake)).run()
        root = store.root
        store.close()
        resumed = mining.Store(root)
        self.addCleanup(resumed.close)
        resumed_fake = FakeTransport()
        add_search(resumed_fake, "sbatch", 2, [search_hit()], total=2, per_page=1)
        add_repository(resumed_fake)
        with contextlib.redirect_stderr(io.StringIO()):
            summary = mining.Collector(
                resumed, self.client(resumed, resumed_fake)
            ).run()
        self.assertEqual(summary["status"], "completed")
        self.assertNotIn(first, resumed_fake.endpoints)
        self.assertEqual(len(resumed.state["discovery"]), 2)

    def test_resume_rechecks_public_visibility_before_new_content(self):
        fake = FakeTransport()
        add_repository(fake)
        endpoint = f"repos/example/project/git/blobs/{blob_sha(JOB)}"
        fake.routes[endpoint] = [KeyboardInterrupt()]
        store = self.new_store()
        with (
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(KeyboardInterrupt),
        ):
            mining.Collector(store, self.client(store, fake)).run()
        root = store.root
        store.close()
        resumed = mining.Store(root)
        self.addCleanup(resumed.close)
        resumed_fake = FakeTransport()
        resumed_fake.add(
            "repos/example/project",
            response(metadata(private=True, visibility="private")),
        )
        with contextlib.redirect_stderr(io.StringIO()):
            summary = mining.Collector(
                resumed, self.client(resumed, resumed_fake)
            ).run()
        self.assertEqual(summary["status"], "failed")
        self.assertEqual(resumed_fake.endpoints, ["repos/example/project"])
        self.assertEqual(summary["downloaded_file_occurrences"], 0)

    def test_completed_resume_and_report_do_not_access_network_or_credentials(self):
        fake = FakeTransport()
        add_repository(fake)
        store, original = self.collect(fake)
        root = store.root
        store.close()
        for command in ("resume", "report"):
            with (
                self.subTest(command=command),
                mock.patch.object(
                    mining,
                    "github_token",
                    side_effect=AssertionError("No credentials needed"),
                ),
            ):
                code, result, stderr = self.run_main([command, "--output", str(root)])
                self.assertEqual(code, 0, stderr)
                self.assertEqual(result, original)
        self.assertTrue(
            all(
                (root / name).is_file()
                for name in (
                    "inventory.jsonl",
                    "summary.json",
                    "summary.md",
                    "review.csv",
                )
            )
        )

    def test_offline_report_rejects_modified_or_missing_downloads(self):
        for replacement in (None, b"x" * len(JOB)):
            with self.subTest(replacement=replacement):
                fake = FakeTransport()
                add_repository(fake)
                store, _ = self.collect(fake)
                artifact = store.state["artifacts"]["example/project:job.sbatch"]
                path = store.root / artifact["local_path"]
                if replacement is None:
                    path.unlink()
                else:
                    path.write_bytes(replacement)
                root = store.root
                store.close()
                code, result, _ = self.run_main(["report", "--output", str(root)])
                self.assertEqual(code, 1)
                self.assertEqual(result["status"], "failed")
                self.assertIn("modified", result["error"])

    def test_markdown_omits_source_excerpts_and_review_csv_escapes_formulas(self):
        fake = FakeTransport()
        source = JOB + b"# private-person@example.invalid /home/private-person/token\n"
        add_repository(fake, {"=formula.sbatch": source}, meta=metadata(license=None))
        store, summary = self.collect(fake)
        markdown = (store.root / "summary.md").read_text()
        self.assertNotIn("private-person", markdown)
        self.assertNotIn("=formula", markdown)
        with (store.root / "review.csv").open(newline="") as stream:
            row = next(csv.DictReader(stream))
        self.assertEqual(row["path"], "'=formula.sbatch")
        self.assertEqual(row["license_state"], "unknown")
        self.assertEqual(
            summary["per_repository"]["example/project"]["license"]["state"], "unknown"
        )


class StoreAndCliTests(MiningTestCase):
    def test_malformed_checkpoints_return_json_failures(self):
        for index, value in enumerate(
            [[], None, "invalid", {}, {"schema": 1, "settings": {}}]
        ):
            with self.subTest(value=value):
                root = self.directory / f"malformed-{index}"
                root.mkdir()
                (root / "run.json").write_text(json.dumps(value))
                for command in ("report", "resume"):
                    code, result, stderr = self.run_main(
                        [command, "--output", str(root)]
                    )
                    self.assertEqual(code, 1)
                    self.assertEqual(result["status"], "failed")
                    self.assertTrue(stderr)

    def test_output_symlinks_and_unsafe_paths_are_rejected(self):
        store = self.new_store()
        outside = self.directory / "outside"
        outside.mkdir()
        (store.root / "files").symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(mining.MiningError, "Symlink"):
            mining.atomic_write(store.root, "files/content.blob", b"not written")
        self.assertEqual(list(outside.iterdir()), [])
        root_link = self.directory / "root-link"
        root_link.symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(mining.MiningError, "symlinks"):
            mining.Store(root_link, settings())
        for value in (
            "../escape",
            "/absolute",
            ".git/config",
            "a//b",
            "a/./b",
            "a\\b",
            "line\nbreak",
        ):
            with self.subTest(value=value), self.assertRaises(mining.MiningError):
                mining.checked_file(store.root, value)

    def test_output_directory_lock_prevents_concurrent_writers(self):
        store = self.new_store()
        with self.assertRaisesRegex(mining.MiningError, "Another collector"):
            mining.Store(store.root)
        store.close()
        reopened = mining.Store(store.root)
        reopened.close()

    def test_collect_stdout_contains_one_json_result_and_progress_uses_stderr(self):
        fake = FakeTransport()
        add_repository(fake)
        code, result, stderr = self.run_main(
            [
                "collect",
                "--repo",
                "example/project",
                "--output",
                str(self.directory / "cli"),
            ],
            fake,
        )
        self.assertEqual(code, 0)
        self.assertEqual(result["status"], "completed")
        self.assertIn("Inspecting public repository", stderr)

    def test_cli_partial_failed_and_interrupted_exit_codes(self):
        for kind, expected in (("partial", 2), ("failed", 1), ("interrupted", 130)):
            with self.subTest(kind=kind):
                fake = FakeTransport()
                arguments = [
                    "collect",
                    "--repo",
                    "example/project",
                    "--output",
                    str(self.directory / kind),
                ]
                if kind == "partial":
                    add_repository(fake, {"a.sbatch": JOB, "b.sbatch": JOB})
                    arguments += ["--max-candidates", "1"]
                elif kind == "failed":
                    fake.add(
                        "repos/example/project",
                        response(status=404, body=b"secret-remote-error"),
                    )
                else:
                    fake.add("repos/example/project", KeyboardInterrupt())
                code, result, stderr = self.run_main(arguments, fake)
                self.assertEqual(code, expected)
                self.assertEqual(
                    result["status"], "partial" if kind == "interrupted" else kind
                )
                self.assertNotIn("secret-remote-error", json.dumps(result) + stderr)
                # main's finally must release the lock even on interruption.
                reopened = mining.Store(self.directory / kind)
                reopened.close()

    def test_cli_rejects_invalid_settings_and_resume_overrides_as_json(self):
        cases = [
            [],
            ["unknown"],
            ["collect", "--repo", "../bad"],
            ["collect", "--repo", "example/project@main"],
            [
                "collect",
                "--repo",
                "example/project",
                "--repo",
                f"example/project@{COMMIT}",
            ],
            ["collect", "--query", "content:sbatch"],
            ["collect", "--query", ""],
            ["collect", "--per-page", "101"],
            ["collect", "--per-page", "100", "--search-pages", "11"],
            ["collect", "--max-candidates", "0"],
            ["collect", "--max-context-files", "-1"],
            [
                "resume",
                "--output",
                str(self.directory / "unused"),
                "--max-candidates",
                "1",
            ],
        ]
        for arguments in cases:
            with self.subTest(arguments=arguments):
                code, result, stderr = self.run_main(arguments)
                self.assertEqual(code, 1)
                self.assertEqual(result["status"], "failed")
                self.assertTrue(stderr)
        self.assertFalse((self.directory / "unused").exists())

    def test_cli_help_exits_successfully_without_credentials_or_network(self):
        for arguments in (
            ["--help"],
            ["collect", "--help"],
            ["resume", "--help"],
            ["report", "--help"],
        ):
            with self.subTest(arguments=arguments):
                result = subprocess.run(
                    [sys.executable, str(SCRIPT), *arguments],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(result.returncode, 0)
                self.assertIn("usage:", result.stdout)
                self.assertEqual(result.stderr, "")

    def test_missing_gh_auth_uses_safe_actionable_diagnostics(self):
        for outcome in (
            OSError("secret-local-detail"),
            subprocess.CompletedProcess(["gh"], 1, b"", b"secret-credential-detail"),
        ):
            with self.subTest(outcome=type(outcome).__name__):
                arguments = (
                    {"side_effect": outcome}
                    if isinstance(outcome, OSError)
                    else {"return_value": outcome}
                )
                with (
                    mock.patch.object(mining.subprocess, "run", **arguments) as run,
                    self.assertRaisesRegex(
                        mining.StopCollection, "gh auth login"
                    ) as caught,
                ):
                    mining.github_token()
                self.assertNotIn("secret", str(caught.exception))
                self.assertEqual(
                    run.call_args.args[0],
                    ["gh", "auth", "token", "--hostname", "github.com"],
                )


if __name__ == "__main__":
    unittest.main()

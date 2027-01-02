set shell := ["bash", "-euo", "pipefail", "-c"]
export PYTHONDONTWRITEBYTECODE := "1"
export CARGO_TARGET_DIR := env("CARGO_TARGET_DIR", justfile_directory() / "target")
export PATH := justfile_directory() / "tools/docs-qa/node_modules/.bin:" + env("PATH")

RUST_TOOLCHAIN_VERSION := "1.100.1"
MDBOOK_VERSION := "0.5.4"
LYCHEE_VERSION := "0.23.0"
PA11Y_CI_VERSION := "4.0.1"
ACTIONLINT_VERSION := "1.7.12"
TYPOS_VERSION := "1.28.4"
MARKDOWNLINT_CLI2_VERSION := "0.14.0"
SHELLCHECK_VERSION := "0.12.0"
RUFF_VERSION := "0.17.8"
CARGO_DENY_VERSION := "0.19.9"
CARGO_LLVM_COV_VERSION := "0.8.7"
CARGO_NEXTEST_VERSION := "0.9.152"

[private]
default:
    @just --list --unsorted

_require-tools *tools:
    @missing=0; \
    for tool in {{tools}}; do \
      if ! command -v "$tool" >/dev/null 2>&1; then \
        echo "missing required tool: $tool" >&2; \
        missing=1; \
        continue; \
      fi; \
      pinned=""; \
      case "$tool" in \
        mdbook) pinned="{{MDBOOK_VERSION}}" ;; \
        lychee) pinned="{{LYCHEE_VERSION}}" ;; \
        pa11y-ci) pinned="{{PA11Y_CI_VERSION}}" ;; \
        actionlint) pinned="{{ACTIONLINT_VERSION}}" ;; \
        typos) pinned="{{TYPOS_VERSION}}" ;; \
        markdownlint-cli2) pinned="{{MARKDOWNLINT_CLI2_VERSION}}" ;; \
        shellcheck) pinned="{{SHELLCHECK_VERSION}}" ;; \
        ruff) pinned="{{RUFF_VERSION}}" ;; \
      esac; \
      if [ -n "$pinned" ]; then \
        if [ "$tool" = "markdownlint-cli2" ]; then \
          ver_out="$("$tool" --help 2>&1 | head -n 1 || true)"; \
        else \
          ver_out="$("$tool" --version 2>&1 || true)"; \
        fi; \
        installed="$(printf '%s\n' "$ver_out" | grep -Eo '[0-9]+\.[0-9]+\.[0-9]+' | head -n 1 || true)"; \
        if [ -n "$installed" ] && [ "$installed" != "$pinned" ]; then \
          echo "note: $tool version drift (installed $installed, CI pin $pinned; run \`just doctor-dev\`)" >&2; \
        fi; \
      fi; \
    done; \
    exit "$missing"

_require-cargo-subcommands:
    @cargo deny --version >/dev/null 2>&1 || { echo "missing required cargo subcommand: cargo-deny" >&2; exit 1; }
    @cargo llvm-cov --version >/dev/null 2>&1 || { echo "missing required cargo subcommand: cargo-llvm-cov" >&2; exit 1; }

_cache-sweep mode days max_size:
    #!/usr/bin/env python3
    import json
    import os
    from pathlib import Path
    import re
    import shutil
    import subprocess
    import sys
    import time

    mode = "{{mode}}"
    if mode not in ("preview", "apply", "installed"):
        sys.exit(f"unsupported sweep mode: {mode}")

    try:
        days = float("{{days}}")
    except ValueError as err:
        sys.exit(f"invalid days value '{{days}}': {err}")
    if days < 0:
        sys.exit(f"days must be non-negative, got {days}")

    def parse_size(raw: str) -> int:
        text = raw.strip().upper()
        match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*([KMGT]?I?B?)", text)
        if not match:
            sys.exit(f"invalid max_size '{raw}' (expected e.g. 3GB, 500MB, 2GiB)")
        mult = {
            "": 1, "B": 1,
            "K": 1000, "KB": 1000, "KIB": 1024,
            "M": 1000**2, "MB": 1000**2, "MIB": 1024**2,
            "G": 1000**3, "GB": 1000**3, "GIB": 1024**3,
            "T": 1000**4, "TB": 1000**4, "TIB": 1024**4,
        }.get(match.group(2))
        if mult is None:
            sys.exit(f"invalid size unit in '{raw}'")
        return int(float(match.group(1)) * mult)

    def human(num_bytes: int) -> str:
        val = float(num_bytes)
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if val < 1000.0 or unit == "TB":
                return f"{int(val)} B" if unit == "B" else f"{val:.1f} {unit}"
            val /= 1000.0
        return f"{num_bytes} B"

    def dir_size(path: Path) -> int:
        if path.is_symlink():
            return path.lstat().st_size
        if path.is_file():
            return path.stat().st_size
        total = 0
        for root, _, files in os.walk(path):
            root_path = Path(root)
            for name in files:
                total += (root_path / name).lstat().st_size
        return total

    def latest_mtime(path: Path) -> float:
        latest = path.lstat().st_mtime
        fp = path / "fingerprint"
        scan_root = fp if fp.is_dir() else path
        for root, _, files in os.walk(scan_root):
            root_path = Path(root)
            for name in files:
                mtime = (root_path / name).lstat().st_mtime
                if mtime > latest:
                    latest = mtime
        return latest

    def discover_profiles(tdir: Path) -> list[Path]:
        profiles = []
        seen = set()
        for child in sorted(tdir.iterdir()):
            if not child.is_dir() or child.is_symlink():
                continue
            if (child / "build").is_dir() or (child / "incremental").is_dir():
                resolved = child.resolve()
                if resolved not in seen:
                    seen.add(resolved)
                    profiles.append(child)
                continue
            if child.name in ("doc", "mdbook", "mutants", "tmp", "nextest"):
                continue
            for grand in sorted(child.iterdir()):
                if not grand.is_dir() or grand.is_symlink():
                    continue
                if (grand / "build").is_dir() or (grand / "incremental").is_dir():
                    resolved = grand.resolve()
                    if resolved not in seen:
                        seen.add(resolved)
                        profiles.append(grand)
        return profiles

    def unit_slot(hash_dir: Path) -> tuple:
        fp = hash_dir / "fingerprint"
        out = hash_dir / "out"
        has_codegen = False
        if out.is_dir():
            for entry in out.iterdir():
                if entry.is_symlink() or not entry.is_file():
                    continue
                if entry.suffix in {".rlib", ".dylib", ".so", ".a", ".dll", ".exe"}:
                    has_codegen = True
                    break
                if entry.suffix == "" and (entry.lstat().st_mode & 0o111):
                    has_codegen = True
                    break
        sig = []
        if fp.is_dir():
            for jpath in sorted(fp.glob("*.json")):
                try:
                    data = json.loads(jpath.read_text(encoding="utf-8"))
                    sig.append((
                        jpath.name,
                        data.get("features", ""),
                        data.get("target", 0),
                        data.get("compile_kind", 0),
                    ))
                except (OSError, json.JSONDecodeError):
                    sig.append((jpath.name, "", 0, 0))
        return (tuple(sig), has_codegen)

    def remove_path(path: Path) -> None:
        if path.is_symlink() or path.is_file():
            path.unlink()
        elif path.is_dir():
            shutil.rmtree(path)

    shared_target = Path(os.environ.get("CARGO_TARGET_DIR", "target"))
    raw_targets = [
        (shared_target, {"hpc-compose", "hpc-compose-bar", "hpc-compose-mcp"}),
        (Path("companions/hpc-compose-bar/target"), {"hpc-compose-bar"}),
        (Path("companions/hpc-compose-mcp/target"), {"hpc-compose-mcp"}),
    ]
    targets: list[tuple[Path, set[str]]] = []
    seen_targets: set[Path] = set()
    for tdir, own_pkgs in raw_targets:
        resolved = tdir.resolve()
        if resolved not in seen_targets:
            seen_targets.add(resolved)
            targets.append((tdir, own_pkgs))

    if mode == "installed":
        rustc_vv = subprocess.check_output(["rustc", "-Vv"], text=True)
        active_line = rustc_vv.splitlines()[0].strip()
        grand_reclaimed = 0
        for tdir, _ in targets:
            if not tdir.is_dir():
                continue
            info_path = tdir / ".rustc_info.json"
            info_matches = False
            if info_path.is_file():
                info_matches = active_line in info_path.read_text(encoding="utf-8", errors="replace")
            profiles = discover_profiles(tdir)
            to_remove: list[Path] = []
            if not info_matches and info_path.is_file():
                for prof in profiles:
                    for sub in (prof / "build", prof / "incremental"):
                        if sub.is_dir():
                            to_remove.append(sub)
            else:
                rustc_mtimes: dict[int, float] = {}
                unit_rustcs: list[tuple[Path, set[int]]] = []
                for prof in profiles:
                    bdir = prof / "build"
                    if not bdir.is_dir():
                        continue
                    for pkg_dir in sorted(bdir.iterdir()):
                        if not pkg_dir.is_dir():
                            continue
                        for hash_dir in sorted(pkg_dir.iterdir()):
                            if not hash_dir.is_dir():
                                continue
                            fp = hash_dir / "fingerprint"
                            if not fp.is_dir():
                                continue
                            ids: set[int] = set()
                            for jpath in fp.glob("*.json"):
                                try:
                                    rid = json.loads(jpath.read_text(encoding="utf-8")).get("rustc")
                                except (OSError, json.JSONDecodeError):
                                    continue
                                if isinstance(rid, int):
                                    ids.add(rid)
                                    mtime = jpath.lstat().st_mtime
                                    if mtime > rustc_mtimes.get(rid, -1.0):
                                        rustc_mtimes[rid] = mtime
                            if ids:
                                unit_rustcs.append((hash_dir, ids))
                if len(rustc_mtimes) > 1:
                    active_rid = max(rustc_mtimes, key=rustc_mtimes.get)
                    for hash_dir, ids in unit_rustcs:
                        if active_rid not in ids:
                            to_remove.append(hash_dir)
            reclaimed = 0
            for path in to_remove:
                reclaimed += dir_size(path)
                remove_path(path)
            grand_reclaimed += reclaimed
            print(f"{tdir}: removed {len(to_remove)} orphaned-toolchain item(s) ({human(reclaimed)}) for {active_line}")
        print(f"Total reclaimed: {human(grand_reclaimed)}")
        sys.exit(0)

    budget = parse_size("{{max_size}}")
    cutoff = time.time() - days * 86400.0
    dry_run = mode == "preview"
    action_verb = "would reclaim" if dry_run else "reclaimed"

    has_llvm_cov_artifacts = (
        (shared_target / "llvm-cov-target").is_dir()
        or Path("target/llvm-cov-target").is_dir()
        or any(Path(".").glob("*.profraw"))
        or any(Path(".").glob("*.profdata"))
    )
    if has_llvm_cov_artifacts:
        has_llvm_cov_bin = (
            subprocess.run(
                ["cargo", "llvm-cov", "--version"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            ).returncode == 0
        )
        if has_llvm_cov_bin:
            if dry_run:
                print("llvm-cov: would run `cargo llvm-cov clean --workspace`")
            else:
                subprocess.run(["cargo", "llvm-cov", "clean", "--workspace"], check=True)

    grand_reclaimed = 0
    for tdir, own_pkgs in targets:
        if not tdir.is_dir():
            continue
        current_bytes = dir_size(tdir)
        selected: dict[Path, tuple[str, int]] = {}
        budget_superseded: list[tuple[float, str, Path]] = []
        budget_incremental: list[tuple[float, str, Path]] = []

        def mark(cat: str, path: Path) -> None:
            if path not in selected:
                selected[path] = (cat, dir_size(path))

        mutants = tdir / "mutants"
        if mutants.exists():
            mark("mutants", mutants)

        for prof in discover_profiles(tdir):
            inc = prof / "incremental"
            if inc.is_dir():
                inc_groups: dict[str, list[tuple[float, Path]]] = {}
                for sess in sorted(inc.iterdir()):
                    if not sess.is_dir() or sess.is_symlink():
                        continue
                    mtime = latest_mtime(sess)
                    if mtime < cutoff:
                        mark("incremental", sess)
                    else:
                        prefix = sess.name.rsplit("-", 1)[0]
                        inc_groups.setdefault(prefix, []).append((mtime, sess))
                for entries in inc_groups.values():
                    entries.sort(key=lambda item: item[0], reverse=True)
                    for mtime, sess in entries[1:]:
                        budget_incremental.append((mtime, "incremental-dup", sess))

            bdir = prof / "build"
            if not bdir.is_dir():
                continue
            for pkg_dir in sorted(bdir.iterdir()):
                if not pkg_dir.is_dir() or pkg_dir.is_symlink():
                    continue
                pkg = pkg_dir.name
                if pkg in own_pkgs:
                    own_slots: dict[tuple, list[tuple[float, Path]]] = {}
                    for hash_dir in sorted(pkg_dir.iterdir()):
                        if not hash_dir.is_dir() or hash_dir.is_symlink():
                            continue
                        mtime = latest_mtime(hash_dir)
                        if mtime < cutoff:
                            mark("own-crate", hash_dir)
                        else:
                            own_slots.setdefault(unit_slot(hash_dir), []).append((mtime, hash_dir))
                    for entries in own_slots.values():
                        entries.sort(key=lambda item: item[0], reverse=True)
                        for mtime, hash_dir in entries[1:]:
                            budget_superseded.append((mtime, "own-crate-dup", hash_dir))
                    continue
                if any(pkg.startswith(f"{own}-") for own in own_pkgs):
                    if latest_mtime(pkg_dir) < cutoff:
                        mark("own-crate", pkg_dir)
                    continue
                # Third-party crates: always preserve the newest hash per unit slot.
                slots: dict[tuple, list[tuple[float, Path]]] = {}
                for hash_dir in pkg_dir.iterdir():
                    if not hash_dir.is_dir() or hash_dir.is_symlink():
                        continue
                    slots.setdefault(unit_slot(hash_dir), []).append((latest_mtime(hash_dir), hash_dir))
                for entries in slots.values():
                    entries.sort(key=lambda item: item[0], reverse=True)
                    for mtime, hash_dir in entries[1:]:
                        if mtime < cutoff:
                            mark("superseded-dep-hash", hash_dir)
                        else:
                            budget_superseded.append((mtime, "superseded-dep-hash", hash_dir))

        reclaimed_bytes = sum(sz for _, sz in selected.values())
        remaining_bytes = current_bytes - reclaimed_bytes

        if budget > 0 and remaining_bytes > budget:
            doc_dir = tdir / "doc"
            if doc_dir.is_dir() and doc_dir not in selected:
                mark("doc", doc_dir)
                reclaimed_bytes = sum(sz for _, sz in selected.values())
                remaining_bytes = current_bytes - reclaimed_bytes

        if budget > 0 and remaining_bytes > budget:
            for candidates in (budget_superseded, budget_incremental):
                candidates.sort(key=lambda item: item[0])
                for _, cat, path in candidates:
                    if remaining_bytes <= budget:
                        break
                    if path not in selected:
                        sz = dir_size(path)
                        selected[path] = (cat, sz)
                        reclaimed_bytes += sz
                        remaining_bytes -= sz

        if not dry_run:
            for path in selected:
                remove_path(path)

        by_cat: dict[str, tuple[int, int]] = {}
        for cat, sz in selected.values():
            cnt, total = by_cat.get(cat, (0, 0))
            by_cat[cat] = (cnt + 1, total + sz)
        grand_reclaimed += reclaimed_bytes
        summary = ", ".join(
            f"{cat}: {cnt} ({human(sz)})" for cat, (cnt, sz) in sorted(by_cat.items())
        ) or "nothing stale"
        print(
            f"{tdir}: current={human(current_bytes)}, {action_verb}={human(reclaimed_bytes)}, "
            f"after={human(remaining_bytes)} (budget {human(budget)}) [{summary}]"
        )

    print(f"Total {action_verb}: {human(grand_reclaimed)}")

[group('gates')]
[doc('Fast loop: actionlint, fmt, clippy, tests, and doc tests')]
check: workflow-check lint test

[group('gates')]
[doc('Fast pre-commit loop: fmt, library clippy, and JS syntax checks')]
pre-commit:
    cargo fmt --all -- --check
    cargo clippy -p hpc-compose --lib --locked -- -D warnings
    if command -v node >/dev/null 2>&1; then node --check src/report/assets/ports.js && node --check src/report/assets/app.js && node --check docs/theme/custom.js; elif [[ "${HPC_COMPOSE_SKIP_NODE_TESTS:-0}" == "1" ]]; then echo "skip: node not installed and HPC_COMPOSE_SKIP_NODE_TESTS=1" >&2; else echo "missing required tool: node (install Node.js or set HPC_COMPOSE_SKIP_NODE_TESTS=1)" >&2; exit 1; fi

[group('gates')]
[doc('Run workflow-check, cargo fmt --check, workspace clippy, JS syntax, and ruff checks')]
lint: workflow-check (_require-tools "ruff")
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --locked -- -D warnings
    if command -v node >/dev/null 2>&1; then node --check src/report/assets/ports.js && node --check src/report/assets/app.js && node --check docs/theme/custom.js; elif [[ "${HPC_COMPOSE_SKIP_NODE_TESTS:-0}" == "1" ]]; then echo "skip: node not installed and HPC_COMPOSE_SKIP_NODE_TESTS=1" >&2; else echo "missing required tool: node (install Node.js or set HPC_COMPOSE_SKIP_NODE_TESTS=1)" >&2; exit 1; fi
    ruff check .

[group('gates')]
[doc('Run workspace tests (nextest when installed) and doc tests')]
test:
    if cargo nextest --version >/dev/null 2>&1; then PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo nextest run --workspace --locked && cargo test --workspace --doc --locked; else PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo test --workspace --locked; fi

[group('gates')]
[doc('Lint GitHub Actions workflows with actionlint')]
workflow-check: (_require-tools "actionlint")
    actionlint -color

[group('gates')]
[doc('Verify hpc-compose-bar, hpc-compose-mcp, companion rustdocs, Swift tests, and CLI contracts')]
companions-check:
    cargo build --locked
    (cd companions/hpc-compose-bar && cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps && cargo build --locked && if cargo nextest --version >/dev/null 2>&1; then cargo nextest run --locked && cargo test --doc --locked; else cargo test --locked; fi)
    (cd companions/hpc-compose-mcp && cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps && cargo build --locked && if cargo nextest --version >/dev/null 2>&1; then cargo nextest run --locked && cargo test --doc --locked; else cargo test --locked; fi && cargo run --locked -- benchmark)
    if cargo deny --version >/dev/null 2>&1; then cargo deny --manifest-path companions/hpc-compose-bar/Cargo.toml check && cargo deny --manifest-path companions/hpc-compose-mcp/Cargo.toml check; fi
    if [[ "$(uname -s)" == "Darwin" ]] && command -v swift >/dev/null 2>&1; then (cd companions/hpc-compose-bar/macos && swift build -Xswiftc -warnings-as-errors && swift test -Xswiftc -warnings-as-errors && swift run hpc-compose-bar-selftest); fi
    python3 companions/tests/verify_cli_contracts.py

[group('gates')]
[doc('Build mdBook/rustdoc and check manpages, agent assets, spelling, links, and a11y')]
docs-check: (_require-tools "mdbook" "lychee" "pa11y-ci" "typos" "markdownlint-cli2" "curl" "python3")
    python3 scripts/generate_site_guides.py --check
    python3 scripts/generate_agent_assets.py --check
    python3 scripts/package_skill.py --check
    python3 -m unittest discover -s scripts/tests -v
    python3 -m unittest discover -s skills/hpc-compose/tests -v
    mdbook build docs
    python3 scripts/generate_agent_assets.py --site-dir target/mdbook
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --locked --no-deps
    (cd companions/hpc-compose-bar && RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps)
    (cd companions/hpc-compose-mcp && RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps)
    cargo run --locked --features manpage-bin --bin gen-manpages -- --check
    typos docs/src docs/brand docs/plans/2026-07-feature-brainstorm.md examples dev-cluster/README.md artifact/*.md companions/README.md .github/copilot-instructions.md skills/hpc-compose .agents/reviews llms.txt README.md AGENTS.md ARCHITECTURE.md CHANGELOG.md CONTRIBUTING.md GOVERNANCE.md SECURITY.md CODE_OF_CONDUCT.md
    markdownlint-cli2
    shopt -s globstar nullglob; lychee --no-progress --include-fragments --fallback-extensions md --exclude '^https://github\.com/NicolasSchuler/hpc-compose/edit/main/' --exclude '^https://nicolasschuler\.github\.io/hpc-compose/(raw/|llms-ctx(-full)?\.txt$|agent-command-policy(-v[0-9.]+)?\.json$|schema/)' --exclude '^https://nicolasschuler\.github\.io/hpc-compose/[^#]+\.html#' --exclude-path 'target/mdbook/404\.html$' README.md AGENTS.md ARCHITECTURE.md CHANGELOG.md CONTRIBUTING.md GOVERNANCE.md SECURITY.md CODE_OF_CONDUCT.md llms.txt dev-cluster/README.md artifact/*.md companions/README.md .github/copilot-instructions.md docs/brand/README.md docs/plans/2026-07-feature-brainstorm.md .agents/reviews/**/*.md docs/src/**/*.md examples/**/*.md skills/hpc-compose/**/*.md target/mdbook/**/*.html
    python3 scripts/gen_pa11y_urls.py --output target/pa11y-ci.json
    # Browser asset bursts can overflow Python's default five-connection queue.
    python3 -c 'import functools, http.server; http.server.ThreadingHTTPServer.request_queue_size = 128; handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory="target/mdbook"); http.server.ThreadingHTTPServer(("127.0.0.1", 3000), handler).serve_forever()' >/tmp/hpc-compose-docs-http.log 2>&1 & server_pid=$!; trap 'kill "$server_pid"' EXIT; for _ in $(seq 1 30); do if curl -fsS http://127.0.0.1:3000/ >/dev/null; then break; fi; sleep 1; done; python3 scripts/generate_agent_assets.py --check --site-dir target/mdbook --base-url http://127.0.0.1:3000; pa11y-ci --config target/pa11y-ci.json

[group('gates')]
[doc('Validate shipped examples and artifact specs and shellcheck helper scripts plus rendered sbatch files')]
examples-check: (_require-tools "shellcheck")
    cargo build --locked --bin hpc-compose
    hpc_bin="${CARGO_TARGET_DIR}/debug/hpc-compose"; printf '%s\0' examples/*.yaml artifact/specs/*.yaml | xargs -0 -n 1 -P 8 bash -euo pipefail -c 'echo "Validating $2"; env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$1" validate -f "$2"' _ "$hpc_bin"
    hpc_bin="${CARGO_TARGET_DIR}/debug/hpc-compose"; printf '%s\0' artifact/specs/*.yaml | xargs -0 -n 1 -P 4 bash -euo pipefail -c 'echo "Linting $2"; env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$1" lint -f "$2"' _ "$hpc_bin"
    shellcheck .githooks/pre-commit install.sh docs/brand/render.sh artifact/check.sh scripts/benchmark/pilot_preflight.sh scripts/cluster_smoke.sh scripts/devcluster.sh scripts/devcluster_engine.sh scripts/devcluster_collect_evidence.sh scripts/devcluster_case.sh scripts/devcluster_local_case.sh scripts/devcluster_eval_drills.sh scripts/devcluster_e2e.sh scripts/devcluster_remote_e2e.sh scripts/devcluster_otp_e2e.sh scripts/remote_gpu_e2e.sh scripts/test_linux.sh dev-cluster/otp-sim.sh dev-cluster/entrypoint.sh dev-cluster/simgpu/nvidia-smi companions/hpc-compose-bar/macos/scripts/bundle-app.sh
    hpc_bin="${CARGO_TARGET_DIR}/debug/hpc-compose"; tmpdir="$(mktemp -d)"; trap 'rm -rf "$tmpdir"' EXIT; printf '%s\0' examples/*.yaml artifact/specs/*.yaml | xargs -0 -n 1 -P 8 bash -euo pipefail -c 'stem="${3%.yaml}"; out="$2/${stem//\//_}.sbatch"; echo "Rendering $3"; env -i PATH="$PATH" HOME="$HOME" USER="${USER:-ci}" "$1" render -f "$3" --output "$out"' _ "$hpc_bin" "$tmpdir"; printf '%s\0' "$tmpdir"/*.sbatch | xargs -0 -n 4 -P 8 shellcheck -e SC2034 -x -s bash

[group('gates')]
[doc('Verify the ICPE 2027 offline artifact bundle end-to-end')]
artifact-check:
    cargo build --locked --bin hpc-compose
    HPC_COMPOSE_BIN="${CARGO_TARGET_DIR}/debug/hpc-compose" ./artifact/check.sh offline

[group('gates')]
[doc('Run cargo-deny and llvm-cov coverage floors across root and companions')]
release-check: _require-cargo-subcommands
    cargo deny check
    cargo deny --manifest-path companions/hpc-compose-bar/Cargo.toml check
    cargo deny --manifest-path companions/hpc-compose-mcp/Cargo.toml check
    if cargo nextest --version >/dev/null 2>&1; then PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo llvm-cov nextest --workspace --locked --no-report && cargo test --workspace --doc --locked; else PROPTEST_CASES="${PROPTEST_CASES:-32}" cargo llvm-cov --workspace --locked --no-report; fi
    # Core-library coverage gate (mirrors the CI Coverage job): excludes the
    # runtime command orchestration layer (`commands/runtime/`), CLI entrypoints,
    # and terminal/output glue so regressions in core planner/render/job logic
    # trip here first. Complemented by the strict whole-crate floor below.
    cargo llvm-cov report --json --summary-only --locked --ignore-filename-regex '(^|/)commands/runtime/|(^|/)output/mod\.rs$|(^|/)term\.rs$|(^|/)progress\.rs$|(^|/)manpages\.rs$|(^|/)main\.rs$|(^|/)cli/' --fail-under-lines 95 --fail-under-regions 94 --fail-under-functions 93
    # Strict whole-crate floor (only the two thin declarative shells excluded).
    cargo llvm-cov report --json --summary-only --locked --ignore-filename-regex '(^|/)cli/commands\.rs$|(^|/)main\.rs$' --fail-under-lines 94 --fail-under-regions 93 --fail-under-functions 92
    # Production-only coverage gate excluding inline #[cfg(test)] modules.
    cargo llvm-cov report --lcov --locked --output-path lcov.info
    python3 scripts/check_coverage.py lcov.info --ignore-filename-regex '(^|/)cli/commands\.rs$|(^|/)main\.rs$' --fail-under-lines 94 --fail-under-functions 92 --write-filtered lcov.prod.info --by-module
    cargo llvm-cov clean --workspace
    # Companion production-only coverage gates (hpc-compose-bar and hpc-compose-mcp).
    mkdir -p "${CARGO_TARGET_DIR}"
    (cd companions/hpc-compose-bar && cargo llvm-cov clean --workspace && if cargo nextest --version >/dev/null 2>&1; then cargo llvm-cov nextest --locked --no-report; else cargo llvm-cov --locked --no-report; fi && cargo llvm-cov report --lcov --locked --output-path "${CARGO_TARGET_DIR}/lcov-bar.info" && cargo llvm-cov clean --workspace)
    python3 scripts/check_coverage.py "${CARGO_TARGET_DIR}/lcov-bar.info" --repo-root companions/hpc-compose-bar --fail-under-lines 94 --fail-under-functions 90 --write-filtered "${CARGO_TARGET_DIR}/lcov-bar.prod.info" --by-module
    (cd companions/hpc-compose-mcp && cargo llvm-cov clean --workspace && if cargo nextest --version >/dev/null 2>&1; then cargo llvm-cov nextest --locked --no-report; else cargo llvm-cov --locked --no-report; fi && cargo llvm-cov report --lcov --locked --output-path "${CARGO_TARGET_DIR}/lcov-mcp.info" && cargo llvm-cov clean --workspace)
    python3 scripts/check_coverage.py "${CARGO_TARGET_DIR}/lcov-mcp.info" --repo-root companions/hpc-compose-mcp --fail-under-lines 94 --fail-under-functions 88 --write-filtered "${CARGO_TARGET_DIR}/lcov-mcp.prod.info" --by-module

# `release-check` runs the full workspace test suite under `cargo llvm-cov`, so
# `ci` pairs static `lint` with `release-check` instead of running every test
# twice, then sweeps stale workspace artifacts while keeping compiled deps warm.
[group('gates')]
[doc('Run all local CI gates (lint, companions, docs, examples, artifact, release) then cache-sweep')]
ci: workflow-check lint companions-check docs-check examples-check artifact-check release-check cache-sweep

# Boot the local Slurm dev cluster (a login node and two compute nodes) and run
# the real up -> sbatch -> slurmd -> sacct path end to end against every spec
# under dev-cluster/specs (see dev-cluster/README.md). Needs a container engine
# with compose, so it is NOT part of `ci`; CI runs it as the separate
# `dev-cluster-e2e` job with a cached image build.
[group('dev-cluster')]
[doc('Run real-Slurm end-to-end suite in the 3-node dev-cluster container')]
dev-cluster-e2e:
    scripts/devcluster_e2e.sh

# Boot the dev cluster as an SSH login-node stand-in and exercise the thin
# remote-submit path (`up --remote`) from this host: rsync the project over,
# submit on the node via real sbatch, and track to COMPLETED. Same
# requirements as dev-cluster-e2e; CI runs it in the same job.
[group('dev-cluster')]
[doc('Test thin remote-submit (up --remote) over SSH against the dev-cluster')]
dev-cluster-remote-e2e:
    scripts/devcluster_remote_e2e.sh

# Flip the login-node stand-in into an OTP/2FA-requiring mode and prove the
# laptop thin client's SSH ControlMaster multiplexing authenticates a whole
# multi-command session exactly ONCE (the one-OTP-per-session property). Same
# requirements as dev-cluster-e2e; CI runs it in the same job.
[group('dev-cluster')]
[doc('Verify one-OTP ControlMaster multiplexing against the OTP dev-cluster')]
dev-cluster-otp-e2e:
    scripts/devcluster_otp_e2e.sh

# List the opt-in local-only real-scheduler cases. These are intentionally not
# wired into CI; use them while changing preemption, node-failure handling,
# active probes, or remote follow-up behavior.
[group('dev-cluster')]
[doc('List opt-in local-only real-scheduler dev-cluster cases')]
dev-cluster-cases:
    @scripts/devcluster_case.sh --list

# Run one opt-in local-only dev-cluster case while reusing the running cluster.
# Example: `just dev-cluster-case preemption`.
[group('dev-cluster')]
[doc('Run one opt-in dev-cluster case while reusing the running cluster')]
dev-cluster-case case:
    scripts/devcluster_case.sh "{{case}}"

# Regenerate dev-cluster/cluster-profile.toml, the committed hpc-compose
# cluster profile of the dev cluster, from the running cluster. Run it after
# changing dev-cluster/slurm.conf or gres.conf; the end-to-end suite fails when
# the cluster and the profile differ.
[group('dev-cluster')]
[doc('Regenerate dev-cluster/cluster-profile.toml from the running dev-cluster')]
dev-cluster-profile:
    scripts/devcluster.sh up
    scripts/devcluster.sh exec hpc-compose doctor cluster-report --out dev-cluster/cluster-profile.toml

# Run the Rust test suite on Linux inside the dev-cluster toolchain image. A
# macOS run compiles out the Linux-only tests (`--local` launches, the perf
# probe) and cannot see filesystem-dependent behaviour, so run this before
# tagging. Needs docker or podman. Extra arguments go to `cargo test`, e.g.
# `just test-linux --test cli_runtime submit_local`.
[group('dev-cluster')]
[doc('Run the Rust test suite on Linux inside the dev-cluster toolchain image')]
[positional-arguments]
test-linux *args:
    scripts/test_linux.sh "$@"

# Opt-in REAL-GPU end-to-end check for the metrics pipeline against a real
# cluster. Drives the thin laptop client (`up --remote`) to submit a tiny 1-GPU
# cuda-probe job, watches it to COMPLETED, then asserts the collected GPU/CPU
# sampler output (gpu.jsonl, cpu.jsonl, `stats --format json`).
# Needs a live login node, a real GPU allocation, and ONE interactive OTP, so it
# is deliberately NOT part of `ci` and never runs in CI — run it by hand.
# Override the host/account/partition via env (see the script header):
#   HPC_REMOTE_HOST=<host> HPC_SLURM_ACCOUNT=<account> just remote-gpu-e2e
[group('dev-cluster')]
[doc('Opt-in real-GPU end-to-end metrics check against a live remote cluster')]
remote-gpu-e2e:
    scripts/remote_gpu_e2e.sh

# Install every cargo/npm-installable tool `just ci` needs: the docs tools plus
# the merge-gating cargo subcommands (cargo-deny, cargo-llvm-cov, cargo-nextest).
# Prints hints for the two system tools you install via your package manager.
[group('maintenance')]
[doc('Install pinned cargo/npm QA tools and print system package hints')]
bootstrap: bootstrap-docs-tools
    cargo install cargo-deny --locked --version "{{CARGO_DENY_VERSION}}"
    cargo install cargo-llvm-cov --locked --version "{{CARGO_LLVM_COV_VERSION}}"
    cargo install cargo-nextest --locked --version "{{CARGO_NEXTEST_VERSION}}"
    @echo "Next, install actionlint, ruff, and shellcheck via your package manager:"
    @echo "  macOS:  brew install actionlint ruff shellcheck"
    @echo "  Linux:  see https://github.com/rhysd/actionlint, https://docs.astral.sh/ruff/, and https://www.shellcheck.net"

[group('maintenance')]
[doc('Install pinned docs QA tools (mdbook, lychee, typos, pa11y-ci, markdownlint)')]
bootstrap-docs-tools: (_require-tools "cargo" "npm")
    cargo install mdbook --locked --version "{{MDBOOK_VERSION}}"
    cargo install lychee --locked --version "{{LYCHEE_VERSION}}"
    cargo install typos-cli --locked --version "{{TYPOS_VERSION}}"
    npm ci --prefix tools/docs-qa

# Bump the project version atomically across Cargo manifests, citation/metadata
# files, skill metadata, and docs, refresh lockfiles, and regenerate man pages
# and agent assets. Finish by hand: add a CHANGELOG section for the new version
# (Formula/hpc-compose.rb and .github/latest-published-release update after the
# GitHub release publishes).
# Usage: just bump-version 0.5.5
[group('maintenance')]
[doc('Bump version across manifests, citation/metadata, and docs; refresh lockfiles and assets')]
bump-version VERSION:
    python3 scripts/bump_version.py "{{VERSION}}"
    cargo update --workspace --offline
    cargo update --manifest-path companions/hpc-compose-bar/Cargo.toml --workspace --offline
    cargo update --manifest-path companions/hpc-compose-mcp/Cargo.toml --workspace --offline
    cargo update --manifest-path fuzz/Cargo.toml --workspace --offline
    cargo run --locked --features manpage-bin --bin gen-manpages
    python3 scripts/generate_agent_assets.py
    @echo "Bumped manifests, citation/metadata, docs, and lockfiles to {{VERSION}}, and regenerated man pages + agent assets."
    @echo "Now add a CHANGELOG entry for {{VERSION}}."

[group('maintenance')]
[doc('Remove Cargo/Swift build targets and coverage files (keeps .tmp/ and .hpc-compose/)')]
clean:
    rm -rf target companions/hpc-compose-bar/target companions/hpc-compose-mcp/target companions/hpc-compose-bar/macos/.build coverage htmlcov tarpaulin-report.html lcov.info lcov.prod.info *.profraw *.profdata

[group('maintenance')]
[doc('Remove .tmp/ scratch files plus Python __pycache__ and .ruff_cache directories')]
clean-scratch:
    rm -rf .tmp
    find . \( -path './.git' -o -path './target' -o -path './.venv' -o -path './venv' \) -prune -o -type d \( -name '__pycache__' -o -name '.ruff_cache' \) -prune -exec rm -rf {} +

# Preview stale Cargo 1.100 build artifacts that `just cache-sweep` would
# reclaim across root and companion targets without deleting anything.
[group('maintenance')]
[doc('Preview stale own-crate/incremental/superseded Cargo 1.100 artifacts to reclaim')]
cache-sweep-preview days="3" max_size="3GB": (_cache-sweep "preview" days max_size)

# Trim stale build artifacts without a full `cargo clean` (keeps a bounded warm
# debug cache and preserves compiled third-party crates across target/ and
# companions/*/target). Run after comprehensive gates, not focused builds.
[group('maintenance')]
[doc('Reclaim stale workspace/companion build artifacts while preserving warm deps')]
cache-sweep days="3" max_size="3GB": (_cache-sweep "apply" days max_size)

# Drop artifacts not built by the active rustc toolchain. Run after
# `rustup update`, which orphans the previous toolchain's build units.
[group('maintenance')]
[doc('Remove Cargo build units orphaned by older rustc toolchains')]
cache-sweep-installed: (_cache-sweep "installed" "0" "0")

# On-demand dependency hygiene audit (advisories/licenses via cargo-deny, plus
# unused-dependency and outdated-crate reports when those subcommands exist).
[group('maintenance')]
[doc('Audit dependencies with cargo-deny plus optional cargo-machete/outdated')]
deps-check:
    cargo deny check
    cargo deny --manifest-path companions/hpc-compose-bar/Cargo.toml check
    cargo deny --manifest-path companions/hpc-compose-mcp/Cargo.toml check
    @if cargo machete --version >/dev/null 2>&1; then cargo machete . companions/hpc-compose-bar companions/hpc-compose-mcp || echo "note: cargo-machete reported unused dependencies above" >&2; else echo "skip: cargo-machete not installed" >&2; fi
    @if cargo outdated --version >/dev/null 2>&1; then cargo outdated --root-deps-only; else echo "skip: cargo-outdated not installed" >&2; fi

[group('maintenance')]
[doc('Report installed dev/QA tool versions against pinned CI versions')]
doctor-dev:
    #!/usr/bin/env python3
    import os
    import re
    import shutil
    import subprocess

    tools = [
        ("rustc", "{{RUST_TOOLCHAIN_VERSION}}", ["rustc", "--version"]),
        ("actionlint", "{{ACTIONLINT_VERSION}}", ["actionlint", "--version"]),
        ("shellcheck", "{{SHELLCHECK_VERSION}}", ["shellcheck", "--version"]),
        ("ruff", "{{RUFF_VERSION}}", ["ruff", "--version"]),
        ("mdbook", "{{MDBOOK_VERSION}}", ["mdbook", "--version"]),
        ("lychee", "{{LYCHEE_VERSION}}", ["lychee", "--version"]),
        ("typos", "{{TYPOS_VERSION}}", ["typos", "--version"]),
        ("pa11y-ci", "{{PA11Y_CI_VERSION}}", ["pa11y-ci", "--version"]),
        ("markdownlint-cli2", "{{MARKDOWNLINT_CLI2_VERSION}}", ["markdownlint-cli2", "--help"]),
        ("cargo-deny", "{{CARGO_DENY_VERSION}}", ["cargo", "deny", "--version"]),
        ("cargo-llvm-cov", "{{CARGO_LLVM_COV_VERSION}}", ["cargo", "llvm-cov", "--version"]),
        ("cargo-nextest", "{{CARGO_NEXTEST_VERSION}}", ["cargo", "nextest", "--version"]),
    ]

    print(f"{'TOOL':<20} {'PINNED':<12} {'INSTALLED':<14} STATUS")
    drift = 0
    missing = 0
    for name, pinned, cmd in tools:
        if shutil.which(cmd[0]) is None:
            print(f"{name:<20} {pinned:<12} {'-':<14} missing")
            missing += 1
            continue
        proc = subprocess.run(cmd, text=True, capture_output=True)
        combined = f"{proc.stdout}\n{proc.stderr}"
        match = re.search(r"\bv?(\d+\.\d+\.\d+)\b", combined)
        if match is None or (cmd[0] == "cargo" and proc.returncode != 0):
            print(f"{name:<20} {pinned:<12} {'-':<14} missing")
            missing += 1
            continue
        installed = match.group(1)
        if installed == pinned:
            status = "ok"
        else:
            status = "drift"
            drift += 1
        print(f"{name:<20} {pinned:<12} {installed:<14} {status}")

    print()
    print(f"CARGO_TARGET_DIR = {os.environ.get('CARGO_TARGET_DIR', '(default)')}")
    hooks = subprocess.run(
        ["git", "config", "--get", "core.hooksPath"],
        text=True,
        capture_output=True,
    )
    hooks_val = hooks.stdout.strip() if hooks.returncode == 0 else "(not set; opt in via `git config core.hooksPath .githooks`)"
    print(f"git core.hooksPath = {hooks_val}")
    if drift or missing:
        print(f"\nSummary: {drift} drifted, {missing} missing (non-fatal; see `just bootstrap`).")
    else:
        print("\nSummary: all pinned dev/QA tools match CI versions.")

[group('maintenance')]
[doc('Compile-check the fuzzing feature and all cargo-fuzz targets')]
fuzz-check:
    cargo check --lib --locked --features fuzzing
    cargo check --manifest-path fuzz/Cargo.toml --bins --locked
    if cargo fuzz --version >/dev/null 2>&1; then cargo fuzz check spec_parser && cargo fuzz check sampler_jsonl && cargo fuzz check scheduler_parser; else echo "note: cargo-fuzz not installed (install with \`cargo install cargo-fuzz\`); verified --features fuzzing and fuzz target binary compilation" >&2; fi

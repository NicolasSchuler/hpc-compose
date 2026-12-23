#!/usr/bin/env python3

from __future__ import annotations

import argparse
import re
from pathlib import Path

VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


TEMPLATE = """class HpcCompose < Formula
  desc "Compose-like specs for single-allocation Slurm jobs across HPC runtime backends"
  homepage "https://github.com/NicolasSchuler/hpc-compose"
  license "MIT"

  livecheck do
    url :stable
    strategy :github_latest
  end

  on_macos do
    on_arm do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v{version}/hpc-compose-v{version}-aarch64-apple-darwin.tar.gz"
      sha256 "{arm64_sha256}"
    end

    on_intel do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v{version}/hpc-compose-v{version}-x86_64-apple-darwin.tar.gz"
      sha256 "{x86_64_sha256}"
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v{version}/hpc-compose-v{version}-aarch64-unknown-linux-musl.tar.gz"
      sha256 "{linux_arm64_sha256}"
    end

    on_intel do
      url "https://github.com/NicolasSchuler/hpc-compose/releases/download/v{version}/hpc-compose-v{version}-x86_64-unknown-linux-musl.tar.gz"
      sha256 "{linux_x86_64_sha256}"
    end
  end

  def install
    bin.install "hpc-compose"
    man1.install Dir["share/man/man1/*.1"]
    pkgshare.install "examples" if File.directory?("examples")
    generate_completions_from_executable(bin/"hpc-compose", "completions")
  end

  test do
    assert_match version.to_s, shell_output("#{{bin}}/hpc-compose --version")
  end
end
"""


def validate_version(value: str) -> str:
    if not VERSION_RE.fullmatch(value):
        raise argparse.ArgumentTypeError(
            f"invalid version {value!r}: expected MAJOR.MINOR.PATCH (for example 0.5.2)"
        )
    return value


def validate_sha256(value: str) -> str:
    if not SHA256_RE.fullmatch(value):
        raise argparse.ArgumentTypeError(
            f"invalid SHA-256 digest {value!r}: expected 64 lowercase hexadecimal characters"
        )
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Render the Homebrew formula for the latest published hpc-compose release."
    )
    parser.add_argument(
        "--version",
        required=True,
        type=validate_version,
        help="Release version without the leading v (MAJOR.MINOR.PATCH).",
    )
    parser.add_argument(
        "--arm64-sha256",
        required=True,
        type=validate_sha256,
        help="SHA-256 of the arm64 macOS tarball.",
    )
    parser.add_argument(
        "--x86-64-sha256",
        dest="x86_64_sha256",
        required=True,
        type=validate_sha256,
        help="SHA-256 of the x86_64 macOS tarball.",
    )
    parser.add_argument(
        "--linux-arm64-sha256",
        dest="linux_arm64_sha256",
        required=True,
        type=validate_sha256,
        help="SHA-256 of the arm64 Linux musl tarball.",
    )
    parser.add_argument(
        "--linux-x86-64-sha256",
        dest="linux_x86_64_sha256",
        required=True,
        type=validate_sha256,
        help="SHA-256 of the x86_64 Linux musl tarball.",
    )
    parser.add_argument(
        "--output",
        default="Formula/hpc-compose.rb",
        help="Path to the formula file to write.",
    )
    return parser.parse_args(argv)


def render_formula(
    *,
    version: str,
    arm64_sha256: str,
    x86_64_sha256: str,
    linux_arm64_sha256: str,
    linux_x86_64_sha256: str,
) -> str:
    validate_version(version)
    for digest in (arm64_sha256, x86_64_sha256, linux_arm64_sha256, linux_x86_64_sha256):
        validate_sha256(digest)
    return TEMPLATE.format(
        version=version,
        arm64_sha256=arm64_sha256,
        x86_64_sha256=x86_64_sha256,
        linux_arm64_sha256=linux_arm64_sha256,
        linux_x86_64_sha256=linux_x86_64_sha256,
    )


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    rendered = render_formula(
        version=args.version,
        arm64_sha256=args.arm64_sha256,
        x86_64_sha256=args.x86_64_sha256,
        linux_arm64_sha256=args.linux_arm64_sha256,
        linux_x86_64_sha256=args.linux_x86_64_sha256,
    )
    output.write_text(rendered, encoding="utf-8")


if __name__ == "__main__":
    main()

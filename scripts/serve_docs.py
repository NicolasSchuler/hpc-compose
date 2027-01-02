#!/usr/bin/env python3
"""Serve a static directory over HTTP with an enlarged listen backlog.

Used by docs accessibility checks and installer smoke tests so concurrent
browser asset requests do not overflow Python's default five-connection queue
and concurrent runs can bind ephemeral ports via `--port 0 --port-file`.
"""

from __future__ import annotations

import argparse
import functools
import http.server
import os
import signal
import sys
import threading
from collections.abc import Sequence
from pathlib import Path


class _DocsHTTPServer(http.server.ThreadingHTTPServer):
    request_queue_size = 128
    allow_reuse_address = True


def _write_port_file(port_file: Path, port: int) -> None:
    port_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = port_file.parent / f".{port_file.name}.tmp.{os.getpid()}"
    tmp_path.write_text(f"{port}\n", encoding="utf-8")
    os.replace(tmp_path, port_file)


def create_server(
    directory: Path,
    *,
    host: str = "127.0.0.1",
    port: int = 0,
) -> _DocsHTTPServer:
    handler = functools.partial(
        http.server.SimpleHTTPRequestHandler,
        directory=str(directory),
    )
    return _DocsHTTPServer((host, port), handler)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--directory",
        type=Path,
        default=Path("target/mdbook"),
        help="Directory to serve (default: target/mdbook).",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Host interface to bind (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=0,
        help="TCP port to bind; 0 selects an ephemeral free port (default: 0).",
    )
    parser.add_argument(
        "--port-file",
        type=Path,
        default=None,
        help="Optional path where the bound TCP port number is written once listening.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if not args.directory.is_dir():
        print(f"directory does not exist: {args.directory}", file=sys.stderr)
        return 1

    server = create_server(args.directory, host=args.host, port=args.port)
    bound_port = int(server.server_address[1])

    def _stop(_signum: int, _frame: object) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    if args.port_file is not None:
        _write_port_file(args.port_file, bound_port)

    print(f"Serving {args.directory} at http://{args.host}:{bound_port}/", flush=True)
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

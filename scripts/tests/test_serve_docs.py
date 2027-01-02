"""Unit tests for scripts/serve_docs.py."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SERVE_SCRIPT = REPO_ROOT / "scripts" / "serve_docs.py"


class ServeDocsTests(unittest.TestCase):
    def test_binds_ephemeral_port_writes_port_file_and_serves_content(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            site = root / "site"
            site.mkdir()
            (site / "index.html").write_text("<h1>hello docs</h1>\n", encoding="utf-8")
            port_file = root / "port.txt"

            proc = subprocess.Popen(
                [
                    sys.executable,
                    str(SERVE_SCRIPT),
                    "--directory",
                    str(site),
                    "--host",
                    "127.0.0.1",
                    "--port",
                    "0",
                    "--port-file",
                    str(port_file),
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                deadline = time.monotonic() + 10.0
                while not port_file.is_file() and time.monotonic() < deadline:
                    self.assertIsNone(proc.poll(), f"server exited early: {proc.stderr}")
                    time.sleep(0.05)
                self.assertTrue(port_file.is_file(), "server did not write --port-file")
                port = int(port_file.read_text(encoding="utf-8").strip())
                self.assertGreater(port, 0)

                with urllib.request.urlopen(f"http://127.0.0.1:{port}/index.html", timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
                    body = resp.read().decode("utf-8")
                self.assertIn("hello docs", body)
            finally:
                proc.terminate()
                proc.wait(timeout=5)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()

    def test_fails_cleanly_on_missing_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "does-not-exist"
            res = subprocess.run(
                [sys.executable, str(SERVE_SCRIPT), "--directory", str(missing)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(res.returncode, 1)
            self.assertIn("directory does not exist", res.stderr)


if __name__ == "__main__":
    unittest.main()

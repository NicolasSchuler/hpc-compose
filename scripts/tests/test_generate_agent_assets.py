from __future__ import annotations

import importlib.util
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from html.parser import HTMLParser
from pathlib import Path
from unittest import mock
from urllib.parse import urljoin, urlparse

SCRIPT = Path(__file__).parents[1] / "generate_agent_assets.py"
SPEC = importlib.util.spec_from_file_location("generate_agent_assets", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
assets = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = assets
SPEC.loader.exec_module(assets)


class ChapterLinks(HTMLParser):
    """Collect discovery links from the rendered book, independent of attribute order."""

    def __init__(self) -> None:
        super().__init__()
        self.metadata = set()
        self.anchors = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        fields = dict(attrs)
        if tag == "link":
            self.metadata.add(
                (fields.get("rel"), fields.get("type"), fields.get("href"))
            )
        elif tag == "a":
            self.anchors.add(fields.get("href"))


class AgentAssetGeneratorTests(unittest.TestCase):
    def test_include_expansion_is_recursive_and_rejects_missing_files(self) -> None:
        with tempfile.TemporaryDirectory(dir=assets.ROOT) as directory:
            root = Path(directory)
            nested = root / "nested.md"
            nested.write_text("nested\n", encoding="utf-8")
            child = root / "child.md"
            child.write_text("child\n{{#include nested.md}}\n", encoding="utf-8")
            source = root / "source.md"
            source.write_text("start\n{{#include child.md}}\nend\n", encoding="utf-8")
            self.assertEqual(
                assets.expand_includes(source), "start\nchild\nnested\nend\n"
            )
            source.write_text("{{#include missing.md}}\n", encoding="utf-8")
            with self.assertRaisesRegex(
                assets.GenerationError, "unresolved mdBook include"
            ):
                assets.expand_includes(source)

    def test_llms_index_rejects_duplicate_urls_and_oversize(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            index = Path(directory) / "llms.txt"
            index.write_text(
                "# Demo\n\n> Summary\n\nInvariant.\n\n## Docs\n\n"
                "- [A](https://example.test/a)\n"
                "- [B](https://example.test/a)\n\n"
                "## Optional\n\n- [C](https://example.test/c)\n",
                encoding="utf-8",
            )
            with mock.patch.object(assets, "LLMS_INDEX", index):
                with self.assertRaisesRegex(assets.GenerationError, "duplicate URLs"):
                    assets.validate_llms_index()
                index.write_text(
                    "# Demo\n\n> Summary\n" + "x" * (assets.MAX_LLMS_BYTES + 1)
                )
                with self.assertRaisesRegex(assets.GenerationError, "limit"):
                    assets.validate_llms_index()

    def test_link_descriptions_are_visible_to_llms_txt_readers(self) -> None:
        for line in assets.LLMS_INDEX.read_text(encoding="utf-8").splitlines():
            if line.startswith("- "):
                self.assertRegex(line, r"^- \[[^\]]+\]\([^)]+\): \S")
        with tempfile.TemporaryDirectory() as directory:
            index = Path(directory) / "llms.txt"
            index.write_text(
                "# Demo\n\n> Summary\n\n## Optional\n\n- [A](https://example.test/a) lost note\n",
                encoding="utf-8",
            )
            with (
                mock.patch.object(assets, "LLMS_INDEX", index),
                self.assertRaisesRegex(assets.GenerationError, "link notes"),
            ):
                assets.validate_llms_index()

    def test_agent_index_alias_is_identical_in_checkout_and_site(self) -> None:
        policy = assets.load_toml(assets.POLICY_SOURCE)
        canonical = assets.LLMS_INDEX.read_bytes()
        self.assertEqual(assets.LLM_ALIAS.read_bytes(), canonical)
        self.assertEqual(assets.checked_outputs(policy)[assets.LLM_ALIAS], canonical)
        outputs = assets.site_outputs(policy)
        for name in ("llms.txt", "llm.txt"):
            self.assertEqual(outputs[Path(name)], canonical)

    def test_contexts_keep_optional_guides_available_and_resolve_links(self) -> None:
        outputs = assets.site_outputs(assets.load_toml(assets.POLICY_SOURCE))
        essential = outputs[Path("llms-ctx.txt")].decode()
        full = outputs[Path("llms-ctx-full.txt")].decode()
        for section, url in assets.validate_llms_index():
            if "/raw/" in url:
                marker = f"<!-- source: {url} -->"
                self.assertEqual(
                    full.count(marker), int(section != "Browse on demand"), url
                )
                self.assertEqual(
                    marker in essential,
                    section not in {"Optional", "Browse on demand"},
                    url,
                )
        for guide in (
            "SUMMARY",
            "offline-preview",
            "remote-submission",
            "watch",
            "compare-runs",
            "export-results",
            "troubleshooting",
        ):
            self.assertIn(f"/raw/{guide}.md -->", essential)
        self.assertNotIn("/raw/example-source.md -->", full)
        self.assertNotIn("/raw/cli-reference.md -->", essential)
        self.assertIn("/hpc-compose/agent-command-policy.json)", essential)
        for link in assets.LINK_TARGET_RE.finditer(full):
            self.assertTrue(urlparse(link["url"]).scheme, link["url"])

    def test_downloads_preserve_shell_commands_and_resolve_guide_images(self) -> None:
        outputs = assets.site_outputs(assets.load_toml(assets.POLICY_SOURCE))
        for file in ("llms-ctx.txt", "llms-ctx-full.txt"):
            context = outputs[Path(file)].decode()
            for name in re.findall(r"<!-- source: .*/raw/(.+?\.md) -->", context):
                chapter = outputs[Path("raw") / name].decode()
                for block in re.findall(
                    r"^```(?:bash|sh|shell)\n.*?^```$",
                    chapter,
                    re.MULTILINE | re.DOTALL,
                ):
                    self.assertIn(block, context, f"{file} changed a command in {name}")
            for guide, image in (("watch", "watch"), ("compare-runs", "comparison")):
                chapter = outputs[Path(f"raw/{guide}.md")].decode()
                relative = f"../images/{image}.png"
                absolute = (
                    f"https://nicolasschuler.github.io/hpc-compose/images/{image}.png"
                )
                self.assertIn(relative, chapter)
                self.assertIn(absolute, context)
                self.assertEqual(
                    context.count(relative), 0, f"{file} still uses {relative}"
                )

    @unittest.skipUnless(shutil.which("mdbook"), "requires mdBook")
    def test_every_chapter_advertises_its_markdown_and_agent_index(self) -> None:
        raw = assets.raw_markdown()
        chapters = {
            Path("raw") / link["url"]
            for link in assets.LINK_RE.finditer(raw[Path("raw/SUMMARY.md")].decode())
        }
        self.assertEqual(chapters, raw.keys() - {Path("raw/SUMMARY.md")})
        with tempfile.TemporaryDirectory() as directory:
            subprocess.run(
                [
                    "mdbook",
                    "build",
                    str(assets.DOCS_SOURCE.parent),
                    "--dest-dir",
                    directory,
                ],
                check=True,
            )
            for chapter in chapters:
                page = chapter.relative_to("raw").with_suffix(".html")
                if page.name == "README.html":
                    page = page.with_name("index.html")
                links = ChapterLinks()
                links.feed((Path(directory) / page).read_text(encoding="utf-8"))
                prefix = "../" * len(page.parent.parts)
                for rel, mime, filename in (
                    ("alternate", "text/markdown", chapter.as_posix()),
                    ("describedby", "text/plain", "llms.txt"),
                ):
                    href = prefix + filename
                    self.assertIn((rel, mime, href), links.metadata, str(page))
                    self.assertIn(href, links.anchors, str(page))

    def test_raw_chapters_only_link_to_available_local_files(self) -> None:
        outputs = assets.site_outputs(assets.load_toml(assets.POLICY_SOURCE))
        # The book build supplies the static artwork at the site root.
        available = outputs.keys() | {
            image.relative_to(assets.DOCS_SOURCE)
            for image in assets.DOCS_SOURCE.rglob("*")
            if image.suffix in {".svg", ".png"} and image.is_file()
        }
        for path, content in outputs.items():
            if path.suffix != ".md":
                continue
            text = content.decode()
            urls = [link["url"] for link in assets.LINK_TARGET_RE.finditer(text)]
            urls.extend(re.findall(r'\b(?:src|href)="([^"]+)"', text))
            for url in urls:
                target = urlparse(urljoin(str(path), url))
                if not target.scheme and not target.netloc:
                    self.assertIn(Path(target.path), available, f"{path}: {url}")

    def test_raw_gallery_resolves_images_without_rewriting_external_links(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "nested").mkdir()
            (root / "nested/guide.md").write_text(
                '![Batch](icon.svg) <a href="icon.png"><img src="icon.svg"></a>\n'
                "[Site](https://example.org/icon.png) [Guide](other.md)\n",
                encoding="utf-8",
            )
            with mock.patch.object(assets, "DOCS_SOURCE", root):
                page = assets.raw_markdown()[Path("raw/nested/guide.md")].decode()
            self.assertIn("![Batch](../../nested/icon.svg)", page)
            self.assertIn('href="../../nested/icon.png"', page)
            self.assertIn('src="../../nested/icon.svg"', page)
            self.assertIn(
                "[Site](https://example.org/icon.png) [Guide](other.md)", page
            )

    def test_missing_index_target_fails_before_publication(self) -> None:
        url = "https://nicolasschuler.github.io/hpc-compose/raw/absent.md"
        with self.assertRaisesRegex(assets.GenerationError, "absent.md"):
            assets.context_bytes([("Optional", url)], {}, full=True)
        with (
            mock.patch.object(
                assets, "validate_llms_index", return_value=[("Browse on demand", url)]
            ),
            self.assertRaisesRegex(assets.GenerationError, "absent.md"),
        ):
            assets.site_outputs(assets.load_toml(assets.POLICY_SOURCE))

    def test_site_surface_contains_all_raw_pages_schemas_and_policy_aliases(
        self,
    ) -> None:
        policy = assets.load_toml(assets.POLICY_SOURCE)
        assets.validate_policy(policy)
        outputs = assets.site_outputs(policy)
        self.assertIn(Path("llms.txt"), outputs)
        self.assertIn(Path("llms-ctx.txt"), outputs)
        self.assertIn(Path("llms-ctx-full.txt"), outputs)
        self.assertLessEqual(
            len(outputs[Path("llms-ctx.txt")]), assets.MAX_ESSENTIAL_CONTEXT_BYTES
        )
        self.assertLessEqual(
            len(outputs[Path("llms-ctx-full.txt")]), assets.MAX_FULL_CONTEXT_BYTES
        )
        self.assertIn(Path("agent-command-policy.json"), outputs)
        self.assertIn(
            Path(f"agent-command-policy-v{assets.crate_version()}.json"), outputs
        )
        self.assertIn(Path("schema/hpc-compose.schema.json"), outputs)
        self.assertIn(Path("schema/hpc-compose-settings.schema.json"), outputs)
        self.assertIn(Path("schema/bar-prompt.schema.json"), outputs)
        expected_output_schemas = {
            Path("schema/outputs") / path.name
            for path in (assets.ROOT / "schema/outputs").glob("*.schema.json")
        }
        self.assertTrue(expected_output_schemas <= set(outputs))
        for path, content in outputs.items():
            if path.parts[0] == "raw":
                with self.subTest(page=path):
                    self.assertNotIn(b"{{#include", content)
                    # Readers on GitHub see mdBook heading attributes as text.
                    self.assertIsNone(
                        re.search(rb"(?m)^#{1,6} .+ \{#[^}\n]+\}$", content)
                    )

    @unittest.skipUnless(shutil.which("mdbook"), "requires mdBook")
    def test_rendered_404_page_relative_links_resolve_and_verifier_catches_broken_links(
        self,
    ) -> None:
        policy = assets.load_toml(assets.POLICY_SOURCE)
        outputs = assets.site_outputs(policy)
        with tempfile.TemporaryDirectory() as directory:
            site_dir = Path(directory)
            subprocess.run(
                [
                    "mdbook",
                    "build",
                    str(assets.DOCS_SOURCE.parent),
                    "--dest-dir",
                    directory,
                ],
                check=True,
            )
            assets.write_or_check(outputs, check=False, base=site_dir)
            rendered_404 = (site_dir / "404.html").read_text(encoding="utf-8")
            self.assertNotIn('href="README.html"', rendered_404)
            self.assertIn('href="./"', rendered_404)
            assets.verify_404_page_links(site_dir)

            (site_dir / "404.html").write_text(
                '<html><body><a href="README.html">Overview</a></body></html>',
                encoding="utf-8",
            )
            with self.assertRaisesRegex(assets.GenerationError, "README.html"):
                assets.verify_404_page_links(site_dir)

    def test_compact_skill_reference_contains_every_policy_override(self) -> None:
        policy = assets.load_toml(assets.POLICY_SOURCE)
        assets.validate_policy(policy)
        rendered = assets.render_skill_safety(policy).decode()
        for override in policy.get("global_overrides", []):
            self.assertIn(override["description"], rendered)
        for command in policy["commands"]:
            for override in command.get("overrides", []):
                self.assertIn(override["description"], rendered)


if __name__ == "__main__":
    unittest.main()

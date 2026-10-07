#!/usr/bin/env python3
"""Fetch grey-literature web pages and convert them to Markdown source items.

Usage: fetch_pages.py PAGES.jsonl OUT_ITEMS.jsonl [--fallback-dir DIR]
PAGES.jsonl lines: {"gid": "...", "producer": "...", "title": "...", "url": "...", "fallback": "optional cached .html"}
The main content (<main>, <article>, or role="main", else <body>) is converted with pandoc to GFM.
Navigation, header, footer, script and style elements are dropped. Each page is saved to
~/icpe-slr-corpus/v2/grey/pages/<gid>.md, and one item line {gid, producer, title, url, retrieved, route, text}
is written per page. Pages that cannot be fetched or that are too short are reported, not written.
"""
import datetime as dt
import json
import re
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

PAGES = Path.home() / "icpe-slr-corpus" / "v2" / "grey" / "pages"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"


def fetch(url):
    request = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/html,application/xhtml+xml"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read().decode(response.headers.get_content_charset() or "utf-8", errors="replace")


def main_content(html):
    html = re.sub(r"<(script|style|nav|header|footer|noscript)\b.*?</\1>", "", html, flags=re.S | re.I)
    body = re.search(r"<body\b.*?</body>", html, re.S | re.I)
    body = body.group(0) if body else html
    for pattern in (r"<main\b.*</main>", r"<article\b.*</article>"):
        match = re.search(pattern, html, re.S | re.I)
        # Keep the narrowed region only if it holds most of the page text (non-nested regex guard).
        if match and len(re.sub(r"<[^>]+>", "", match.group(0))) > 0.3 * len(re.sub(r"<[^>]+>", "", body)):
            return match.group(0)
    return body


def to_markdown(html):
    result = subprocess.run(["pandoc", "-f", "html", "-t", "gfm-raw_html", "--wrap=none"], input=html,
                            capture_output=True, text=True)
    text = re.sub(r"\n{3,}", "\n\n", result.stdout)
    return text.strip()


def main():
    PAGES.mkdir(parents=True, exist_ok=True)
    pages = [json.loads(l) for l in Path(sys.argv[1]).read_text().splitlines() if l.strip()]
    report = []
    with open(sys.argv[2], "w") as out:
        for page in pages:
            route, html = "live", None
            try:
                html = fetch(page["url"])
            except (urllib.error.URLError, TimeoutError, OSError) as error:
                report.append(f"{page['gid']}: fetch failed ({error})")
                if page.get("fallback") and Path(page["fallback"]).expanduser().exists():
                    html, route = Path(page["fallback"]).expanduser().read_text(errors="replace"), "run1-cache"
            if html is None:
                continue
            text = to_markdown(main_content(html))
            if len(text.split()) < 80:
                report.append(f"{page['gid']}: too short after extraction ({len(text.split())} words)")
                continue
            (PAGES / f"{page['gid']}.md").write_text(text)
            out.write(json.dumps({"gid": page["gid"], "producer": page.get("producer"), "title": page.get("title"),
                                  "url": page["url"], "retrieved": dt.date.today().isoformat(), "route": route,
                                  "words": len(text.split()), "text": text}) + "\n")
            report.append(f"{page['gid']}: ok via {route}, {len(text.split())} words")
    print("\n".join(report))


if __name__ == "__main__":
    main()

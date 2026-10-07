#!/usr/bin/env python3
"""Retrieve full texts for screened records and convert them to Markdown (stage S2).

Usage: retrieve.py RIDS_FILE
RIDS_FILE lists OpenAlex work ids, one per line. Metadata is taken from search/raw/*.jsonl.

For each record the routes are tried in order:
  1. an existing converted text in ~/icpe-slr-corpus/v2/text/<rid>.md
  2. a PDF attachment in the local Zotero library (matched by DOI, then normalized title;
     the database is read through a temporary copy, never modified)
  3. the OpenAlex content endpoint (works with has_content.pdf; needs OPENALEX_API_KEY)
  4. open-access PDF links: OpenAlex best_oa_location, Unpaywall, Semantic Scholar openAccessPdf,
     and an exact-title arXiv match
Anything else is logged with its open-access URLs as an access request.
Every attempt is appended to search/retrieval.jsonl.
"""
import datetime as dt
import http.client
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CORPUS = Path.home() / "icpe-slr-corpus" / "v2"
TEXT, PDF = CORPUS / "text", CORPUS / "pdf"
ZOTERO = Path.home() / "Zotero"
LOG = ROOT / "search" / "retrieval.jsonl"
KEY = os.environ.get("OPENALEX_API_KEY", "")


def norm_title(title):
    return re.sub(r"[^a-z0-9]+", " ", (title or "").lower()).strip()


def load_metadata():
    meta = {}
    for path in (ROOT / "search" / "raw").glob("*.jsonl"):
        for line in path.read_text().splitlines():
            work = json.loads(line)
            meta.setdefault(work["openalex_id"], work)
    return meta


def zotero_index():
    """Map DOI and normalized title to PDF attachment paths in the local Zotero library."""
    tmp = Path(tempfile.mkdtemp()) / "zotero.sqlite"
    shutil.copy(ZOTERO / "zotero.sqlite", tmp)
    for suffix in ("-wal", "-shm"):  # recent additions live in the write-ahead log
        if (ZOTERO / f"zotero.sqlite{suffix}").exists():
            shutil.copy(ZOTERO / f"zotero.sqlite{suffix}", tmp.with_name(f"zotero.sqlite{suffix}"))
    con = sqlite3.connect(tmp)
    fields = """SELECT i.itemID, f.fieldName, v.value FROM items i
                JOIN itemData d ON d.itemID = i.itemID JOIN fields f ON f.fieldID = d.fieldID
                JOIN itemDataValues v ON v.valueID = d.valueID WHERE f.fieldName IN ('DOI', 'title')"""
    by_item = {}
    for item_id, field, value in con.execute(fields):
        by_item.setdefault(item_id, {})[field] = value
    attachments = """SELECT a.parentItemID, i.key, a.path FROM itemAttachments a JOIN items i ON i.itemID = a.itemID
                     WHERE a.contentType = 'application/pdf' AND a.path LIKE 'storage:%'"""
    index = {}
    for parent, key, path in con.execute(attachments):
        pdf = ZOTERO / "storage" / key / path.split(":", 1)[1]
        if not pdf.exists() or parent not in by_item:
            continue
        info = by_item[parent]
        if info.get("DOI"):
            index.setdefault("doi:" + info["DOI"].lower(), pdf)
        if info.get("title"):
            index.setdefault("title:" + norm_title(info["title"]), pdf)
    con.close()
    return index


def has_content(rids):
    found = set()
    for start in range(0, len(rids), 50):
        chunk = rids[start:start + 50]
        url = (f"https://api.openalex.org/works?filter=openalex_id:{'|'.join(chunk)},has_content.pdf:true"
               f"&per-page=50&select=id&api_key={KEY}")
        with urllib.request.urlopen(url, timeout=60) as response:
            found |= {w["id"].rsplit("/", 1)[-1] for w in json.load(response)["results"]}
        time.sleep(0.2)
    return found


def fetch(url, timeout=60):
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (literature review; hpc-compose)"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read()


def fetch_pdf(url):
    try:
        data = fetch(url, timeout=120)
    except (OSError, http.client.HTTPException, ValueError):
        return None
    return data if data[:5] == b"%PDF-" else None


def oa_candidates(work):
    """Yield (route, url) candidates for an open-access PDF of a work."""
    if work.get("oa_pdf_url"):
        yield "oa-url", work["oa_pdf_url"]
    doi = work.get("doi")
    if doi:
        try:
            data = json.loads(fetch(f"https://api.unpaywall.org/v2/{doi}?email=hpc-compose-slr@example.org"))
            for location in [data.get("best_oa_location")] + (data.get("oa_locations") or []):
                if location and location.get("url_for_pdf"):
                    yield "unpaywall", location["url_for_pdf"]
        except (OSError, http.client.HTTPException, ValueError):
            pass
        try:
            data = json.loads(fetch(f"https://api.semanticscholar.org/graph/v1/paper/DOI:{doi}?fields=openAccessPdf"))
            if (data.get("openAccessPdf") or {}).get("url"):
                yield "semantic-scholar", data["openAccessPdf"]["url"]
        except (OSError, http.client.HTTPException, ValueError):
            pass
    zenodo = re.match(r"10\.5281/zenodo\.(\d+)", doi or "")
    if zenodo:
        try:
            record = json.loads(fetch(f"https://zenodo.org/api/records/{zenodo.group(1)}"))
            for file in record.get("files", []):
                if file.get("key", "").lower().endswith(".pdf"):
                    yield "zenodo", file["links"]["self"]
        except (OSError, http.client.HTTPException, ValueError):
            pass
    landing = work.get("oa_landing_url") or (f"https://doi.org/{doi}" if doi else None)
    if landing:
        try:
            page = fetch(landing).decode("utf-8", errors="replace")
            meta = re.search(r'<meta[^>]+name="citation_pdf_url"[^>]+content="([^"]+)"', page) or \
                re.search(r'<meta[^>]+content="([^"]+)"[^>]+name="citation_pdf_url"', page)
            if meta:
                yield "landing-meta", urllib.parse.urljoin(landing, meta.group(1))
        except (OSError, http.client.HTTPException, ValueError):
            pass
    title = work.get("title")
    if title:
        query = urllib.parse.quote(f'ti:"{re.sub(r"[^A-Za-z0-9 ]+", " ", title)}"')
        try:
            feed = fetch(f"https://export.arxiv.org/api/query?search_query={query}&max_results=3").decode()
            for entry in re.findall(r"<entry>(.*?)</entry>", feed, re.S):
                found = re.search(r"<title>(.*?)</title>", entry, re.S)
                link = re.search(r'href="(https?://arxiv.org/pdf/[^"]+)"', entry)
                if found and link and norm_title(found.group(1)) == norm_title(title):
                    yield "arxiv", link.group(1)
        except (OSError, http.client.HTTPException, ValueError):
            pass


def convert(pdf, rid):
    out = TEXT / f"{rid}.md"
    result = subprocess.run(["anydoc", str(pdf), "-o", str(out)], capture_output=True, text=True)
    if result.returncode == 3:
        result = subprocess.run(["pdftotext", "-layout", str(pdf), str(out)], capture_output=True, text=True)
        return ("pdftotext", result.returncode == 0 and out.exists() and out.stat().st_size > 2000)
    return ("anydoc", result.returncode == 0 and out.exists() and out.stat().st_size > 2000)


def main():
    TEXT.mkdir(parents=True, exist_ok=True)
    PDF.mkdir(parents=True, exist_ok=True)
    rids = [r.strip() for r in Path(sys.argv[1]).read_text().split() if r.strip()]
    meta = load_metadata()
    zotero = zotero_index()
    content = has_content([r for r in rids if not (TEXT / f"{r}.md").exists()]) if KEY else set()
    summary = {}
    with LOG.open("a") as log:
        for rid in rids:
            work = meta.get(rid, {})
            entry = {"date": dt.date.today().isoformat(), "rid": rid, "title": work.get("title"), "doi": work.get("doi")}
            if (TEXT / f"{rid}.md").exists():
                entry.update(route="cached-text", ok=True)
            else:
                pdf = zotero.get("doi:" + (work.get("doi") or "")) or zotero.get("title:" + norm_title(work.get("title")))
                if pdf:
                    shutil.copy(pdf, PDF / f"{rid}.pdf")
                    converter, ok = convert(PDF / f"{rid}.pdf", rid)
                    entry.update(route="zotero", converter=converter, ok=ok)
                elif rid in content:
                    try:
                        url = f"https://content.openalex.org/works/{rid}.pdf?api_key={KEY}"
                        with urllib.request.urlopen(url, timeout=120) as response:
                            (PDF / f"{rid}.pdf").write_bytes(response.read())
                        converter, ok = convert(PDF / f"{rid}.pdf", rid)
                        entry.update(route="openalex-content", converter=converter, ok=ok)
                    except (OSError, http.client.HTTPException) as error:
                        entry.update(route="openalex-content", ok=False, error=str(error))
                else:
                    entry.update(route="none", ok=False)
                if not entry["ok"]:
                    for route, url in oa_candidates(work):
                        data = fetch_pdf(url)
                        if data:
                            (PDF / f"{rid}.pdf").write_bytes(data)
                            converter, ok = convert(PDF / f"{rid}.pdf", rid)
                            entry.update(route=route, url=url, converter=converter, ok=ok)
                            if ok:
                                break
                        time.sleep(0.5)
                if not entry["ok"]:
                    entry.update(oa_pdf_url=work.get("oa_pdf_url"), oa_landing_url=work.get("oa_landing_url"))
            log.write(json.dumps(entry) + "\n")
            key = entry["route"] + ("" if entry["ok"] else ":failed")
            summary[key] = summary.get(key, 0) + 1
    print(json.dumps(summary))


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""OpenAlex search helper for the v2 review (standard library only).

Subcommands:
  count   QUERY                      print the reported hit count
  search  NAME QUERY                 fetch all hits into search/raw/NAME.jsonl and log the run
  sources TEXT                       list source (venue) ids matching TEXT
  venue   NAME SOURCE_ID... [--from Y --to Y]  fetch all works of the given sources
  lookup  FILE                       resolve {"title", "doi"} JSON lines to OpenAlex works
  merge                              deduplicate search/raw/*.jsonl into search/records.jsonl
"""
import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

API = "https://api.openalex.org"
MAILTO = "hpc-compose-slr@example.org"
ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "search" / "raw"
LOG = ROOT / "search" / "log.jsonl"
SELECT = ",".join([
    "id", "doi", "title", "publication_year", "type", "language",
    "primary_location", "best_oa_location", "open_access",
    "authorships", "abstract_inverted_index", "cited_by_count",
    "referenced_works_count",
])


def get(path, params):
    params = dict(params, mailto=MAILTO)
    if os.environ.get("OPENALEX_API_KEY"):
        params["api_key"] = os.environ["OPENALEX_API_KEY"]
    url = f"{API}/{path}?{urllib.parse.urlencode(params, safe=':,|*')}"
    for attempt in range(6):
        try:
            with urllib.request.urlopen(url, timeout=60) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if error.code in (429, 500, 502, 503) and attempt < 5:
                time.sleep(2 + 4 * attempt)
                continue
            raise
        except urllib.error.URLError:
            if attempt < 5:
                time.sleep(2 + 4 * attempt)
                continue
            raise


def abstract_text(inverted):
    if not inverted:
        return None
    positions = [(pos, word) for word, poss in inverted.items() for pos in poss]
    return " ".join(word for _, word in sorted(positions))


def slim(work):
    location = work.get("primary_location") or {}
    source = location.get("source") or {}
    best = work.get("best_oa_location") or {}
    return {
        "openalex_id": work["id"].rsplit("/", 1)[-1],
        "doi": (work.get("doi") or "").replace("https://doi.org/", "").lower() or None,
        "title": work.get("title"),
        "year": work.get("publication_year"),
        "type": work.get("type"),
        "language": work.get("language"),
        "venue": source.get("display_name"),
        "authors": [a["author"]["display_name"] for a in work.get("authorships", [])][:12],
        "abstract": abstract_text(work.get("abstract_inverted_index")),
        "is_oa": (work.get("open_access") or {}).get("is_oa"),
        "oa_pdf_url": best.get("pdf_url"),
        "oa_landing_url": best.get("landing_page_url"),
        "cited_by_count": work.get("cited_by_count"),
        "referenced_works_count": work.get("referenced_works_count"),
    }


def fetch_all(filter_expr):
    cursor, works, reported = "*", [], None
    while cursor:
        page = get("works", {"filter": filter_expr, "per-page": 200, "cursor": cursor, "select": SELECT})
        reported = page["meta"]["count"]
        works.extend(slim(w) for w in page["results"])
        cursor = page["meta"].get("next_cursor") if page["results"] else None
        time.sleep(0.3)
    return reported, works


def log(entry):
    LOG.parent.mkdir(parents=True, exist_ok=True)
    with LOG.open("a") as handle:
        handle.write(json.dumps(entry) + "\n")


def write_raw(name, works):
    RAW.mkdir(parents=True, exist_ok=True)
    with (RAW / f"{name}.jsonl").open("w") as handle:
        for work in works:
            handle.write(json.dumps(work) + "\n")


def norm_title(title):
    return re.sub(r"[^a-z0-9]+", " ", (title or "").lower()).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("count").add_argument("query")
    search = sub.add_parser("search")
    search.add_argument("name")
    search.add_argument("query")
    search.add_argument("--purpose", default="")
    sources = sub.add_parser("sources")
    sources.add_argument("text")
    venue = sub.add_parser("venue")
    venue.add_argument("name")
    venue.add_argument("source_ids", nargs="+")
    venue.add_argument("--from", dest="year_from", type=int)
    venue.add_argument("--to", dest="year_to", type=int)
    lookup = sub.add_parser("lookup")
    lookup.add_argument("file")
    sub.add_parser("merge")
    args = parser.parse_args()
    today = dt.date.today().isoformat()

    if args.cmd == "count":
        page = get("works", {"filter": f"title_and_abstract.search:{args.query}", "per-page": 1, "select": "id"})
        print(page["meta"]["count"])
    elif args.cmd == "search":
        filter_expr = f"title_and_abstract.search:{args.query}"
        reported, works = fetch_all(filter_expr)
        write_raw(args.name, works)
        log({"date": today, "source": "OpenAlex API /works", "name": args.name, "filter": filter_expr,
             "reported": reported, "retrieved": len(works), "purpose": args.purpose})
        print(json.dumps({"name": args.name, "reported": reported, "retrieved": len(works)}))
    elif args.cmd == "sources":
        page = get("sources", {"search": args.text, "per-page": 50, "select": "id,display_name,works_count,type"})
        for source in page["results"]:
            print(source["id"].rsplit("/", 1)[-1], source["works_count"], source["type"], source["display_name"], sep="\t")
    elif args.cmd == "venue":
        filter_expr = "primary_location.source.id:" + "|".join(args.source_ids)
        if args.year_from:
            filter_expr += f",publication_year:>{args.year_from - 1}"
        if args.year_to:
            filter_expr += f",publication_year:<{args.year_to + 1}"
        reported, works = fetch_all(filter_expr)
        write_raw(args.name, works)
        log({"date": today, "source": "OpenAlex API /works (venue listing)", "name": args.name,
             "filter": filter_expr, "reported": reported, "retrieved": len(works), "purpose": "QGS venue scan"})
        print(json.dumps({"name": args.name, "reported": reported, "retrieved": len(works)}))
    elif args.cmd == "lookup":
        for line in Path(args.file).read_text().splitlines():
            item = json.loads(line)
            match = None
            if item.get("doi"):
                page = get("works", {"filter": f"doi:{item['doi']}", "select": SELECT})
                match = page["results"][0] if page["results"] else None
            if match is None and item.get("title"):
                query = re.sub(r"[^\w\s-]", " ", item["title"])
                page = get("works", {"filter": f"title.search:{query}", "per-page": 5, "select": SELECT})
                for work in page["results"]:
                    if norm_title(work.get("title")) == norm_title(item["title"]):
                        match = work
                        break
                if match is None and page["results"]:
                    item["near_miss"] = page["results"][0].get("title")
            item["openalex"] = slim(match) if match else None
            print(json.dumps(item))
            time.sleep(0.2)
    elif args.cmd == "merge":
        records = {}
        for path in sorted(RAW.glob("*.jsonl")):
            if path.stem.startswith("venue-"):
                continue
            for line in path.read_text().splitlines():
                work = json.loads(line)
                key = work["doi"] or norm_title(work["title"])
                record = records.setdefault(key, dict(work, routes=[]))
                record["routes"].append(path.stem)
        out = ROOT / "search" / "records.jsonl"
        with out.open("w") as handle:
            for record in records.values():
                handle.write(json.dumps(record) + "\n")
        print(json.dumps({"unique_records": len(records)}))


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""One iteration of backward and forward snowballing via OpenAlex (protocol v2, section 4.1).

Seeds: usable white-literature sources (tier A/B, included) from synthesis/sources.jsonl.
Run-1 identifiers are resolved to OpenAlex works by title (search/qgs-run1.jsonl first, then a title lookup).
Backward: referenced_works of each seed. Forward: works citing each seed (capped per seed; caps logged).
New candidates (not already identified by any search route or in run 1) get the same deterministic
pre-screen as the main search (paper types, English) and are written to screening/snowball-1.in.jsonl.
"""
import json
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import openalex as oa  # noqa: E402

ROOT = oa.ROOT
FORWARD_CAP = 400
KEEP_TYPES = {"article", "preprint", "dissertation", "book-chapter", "report", "book", "other", "review",
              "conference-paper", "conference-abstract", "software-paper"}


def resolve_run1(sources):
    corpus = {c["id"]: c for c in json.loads((ROOT.parent / "corpus.json").read_text())}
    known = {}
    qgs_path = ROOT / "search" / "qgs-run1.jsonl"
    for line in qgs_path.read_text().splitlines():
        row = json.loads(line)
        if row.get("openalex"):
            known[row["run1_id"]] = row["openalex"]["openalex_id"]
    for source in sources:
        sid = source["source_id"]
        if sid.startswith("W") or sid in known or sid not in corpus:
            continue
        title = re.sub(r"[^\w\s-]", " ", corpus[sid]["title"])
        page = oa.get("works", {"filter": f"title.search:{title}", "per-page": 5, "select": "id,title"})
        for work in page["results"]:
            if oa.norm_title(work.get("title")) == oa.norm_title(corpus[sid]["title"]):
                known[sid] = work["id"].rsplit("/", 1)[-1]
                break
        time.sleep(0.15)
    return known


def fetch_works(ids):
    works = []
    ids = list(ids)
    for start in range(0, len(ids), 50):
        chunk = ids[start:start + 50]
        page = oa.get("works", {"filter": "openalex_id:" + "|".join(chunk), "per-page": 50, "select": oa.SELECT})
        works.extend(oa.slim(w) for w in page["results"])
        time.sleep(0.15)
    return works


def main():
    sources = [json.loads(l) for l in (ROOT / "synthesis" / "sources.jsonl").read_text().splitlines()]
    seeds = [s for s in sources if s["arm"] == "white" and s["usable"]]
    run1_map = resolve_run1(seeds)
    seed_ids = sorted({s["source_id"] if s["source_id"].startswith("W") else run1_map.get(s["source_id"]) for s in seeds} - {None})
    unresolved = [s["source_id"] for s in seeds if not s["source_id"].startswith("W") and s["source_id"] not in run1_map]
    known = set(run1_map.values())
    for path in (ROOT / "search" / "raw").glob("*.jsonl"):
        known |= {json.loads(l)["openalex_id"] for l in path.read_text().splitlines()}
    backward, forward, capped = {}, {}, []
    for wid in seed_ids:
        work = oa.get(f"works/{wid}", {"select": "id,referenced_works"})
        for ref in work.get("referenced_works") or []:
            backward.setdefault(ref.rsplit("/", 1)[-1], set()).add(wid)
        reported, citing = None, []
        cursor = "*"
        while cursor and len(citing) < FORWARD_CAP:
            page = oa.get("works", {"filter": f"cites:{wid}", "per-page": 200, "cursor": cursor, "select": "id"})
            reported = page["meta"]["count"]
            citing += [w["id"].rsplit("/", 1)[-1] for w in page["results"]]
            cursor = page["meta"].get("next_cursor") if page["results"] else None
        if reported and reported > FORWARD_CAP:
            capped.append({"seed": wid, "citing_reported": reported, "kept": len(citing)})
        for cid in citing:
            forward.setdefault(cid, set()).add(wid)
        time.sleep(0.15)
    candidates = (set(backward) | set(forward)) - known
    works = fetch_works(candidates)
    kept, dropped = [], {"type": 0, "language": 0, "no_title": 0}
    for work in works:
        if work["type"] not in KEEP_TYPES:
            dropped["type"] += 1
        elif work["language"] and work["language"] != "en":
            dropped["language"] += 1
        elif not work.get("title"):
            dropped["no_title"] += 1
        else:
            work["routes"] = (["backward"] if work["openalex_id"] in backward else []) + \
                             (["forward"] if work["openalex_id"] in forward else [])
            work["seeds"] = sorted(backward.get(work["openalex_id"], set()) | forward.get(work["openalex_id"], set()))
            kept.append(work)
    oa.write_raw("snowball-1", kept)
    with (ROOT / "screening" / "snowball-1.in.jsonl").open("w") as handle:
        for work in sorted(kept, key=lambda w: w["openalex_id"]):
            abstract = work.get("abstract")
            if abstract and len(abstract) > 450:
                abstract = abstract[:450] + " …"
            handle.write(json.dumps({"rid": work["openalex_id"], "title": work["title"], "year": work["year"],
                                     "venue": work["venue"], "abstract": abstract}) + "\n")
    summary = {"seeds_usable_white": len(seeds), "seeds_resolved": len(seed_ids), "seeds_unresolved": unresolved,
               "backward_refs": len(backward), "forward_citing": len(forward), "forward_capped": capped,
               "new_candidates": len(candidates), "fetched": len(works), "dropped_prescreen": dropped,
               "to_screen": len(kept)}
    oa.log({"date": time.strftime("%Y-%m-%d"), "source": "OpenAlex API (snowballing iteration 1)",
            "name": "snowball-1", "filter": "referenced_works and cites: of usable tier A/B white sources",
            "reported": len(candidates), "retrieved": len(kept), "purpose": json.dumps(summary)})
    (ROOT / "search" / "snowball-1-summary.json").write_text(json.dumps(summary, indent=1))
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()

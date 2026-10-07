#!/usr/bin/env python3
"""Build compact full-text eligibility digests (stage S2.5) for retrieved records.

Usage: digest.py RIDS_FILE OUT.jsonl
A digest holds the title, the OpenAlex abstract, the first ~500 words of the body, the last
~350 words before the references, and up to 18 keyword-in-context snippets for job-script
vocabulary. Digests support the full-text *eligibility* decision only; every included source
is still read in full at S3.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TEXT = Path.home() / "icpe-slr-corpus" / "v2" / "text"
KEYWORDS = re.compile(
    r"#SBATCH|\bsbatch\b|\bsrun\b|\bsalloc\b|job ?scripts?|batch ?scripts?|submission scripts?|\bwall-?time\b|"
    r"time limit|--mem\b|--ntasks|--cpus-per-task|--gres|--gpus|OMP_NUM_THREADS|over-?(request|estimat|provision)|"
    r"under-?(utiliz|utilis|estimat)|idle (gpu|core|node)s?|wasted?|misconfigur|best practices?|\bmistakes?\b|"
    r"users? (often|commonly|frequently|typically|tend to)|job arrays?|bundl|binding|affinity|pinning",
    re.I,
)


def load_metadata():
    meta = {}
    for path in (ROOT / "search" / "raw").glob("*.jsonl"):
        for line in path.read_text().splitlines():
            work = json.loads(line)
            meta.setdefault(work["openalex_id"], work)
    return meta


def body_parts(text):
    words = text.split()
    cut = re.search(r"\n#*\s*(references|bibliography)\s*\n", text, re.I)
    tail_text = text[: cut.start()] if cut else text
    tail = tail_text.split()[-350:]
    snippets, last_end = [], -1
    for match in KEYWORDS.finditer(text):
        if match.start() < last_end:
            continue
        start, end = max(0, match.start() - 160), min(len(text), match.end() + 160)
        snippets.append(re.sub(r"\s+", " ", text[start:end]))
        last_end = end
    if len(snippets) > 18:
        step = len(snippets) / 18
        snippets = [snippets[int(i * step)] for i in range(18)]
    return " ".join(words[:500]), " ".join(tail), snippets, len(words)


def main():
    meta = load_metadata()
    rids = [r.strip() for r in Path(sys.argv[1]).read_text().split() if r.strip()]
    written = missing = 0
    with open(sys.argv[2], "w") as out:
        for rid in rids:
            path = TEXT / f"{rid}.md"
            if not path.exists():
                missing += 1
                continue
            head, tail, snippets, n_words = body_parts(path.read_text(errors="replace"))
            work = meta.get(rid, {})
            out.write(json.dumps({
                "rid": rid, "title": work.get("title"), "year": work.get("year"), "venue": work.get("venue"),
                "words_in_fulltext": n_words, "abstract": work.get("abstract"), "opening": head,
                "closing": tail, "keyword_snippets": snippets,
            }) + "\n")
            written += 1
    print(json.dumps({"digests": written, "no_fulltext": missing}))


if __name__ == "__main__":
    sys.exit(main())

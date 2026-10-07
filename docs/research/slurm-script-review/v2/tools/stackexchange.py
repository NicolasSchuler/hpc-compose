#!/usr/bin/env python3
"""Harvest practitioner Q&A threads for grey stream G3 (protocol v2 §4.2).

Frame: questions tagged slurm, sbatch or srun on the sites below, with score >= 3 and either
an accepted answer or an answer with score >= 2. Writes grey/g3/threads.jsonl (one thread per
line, question plus accepted and top answers as plain text) and appends the run to search/log.jsonl.
"""
import datetime as dt
import gzip
import html
import json
import re
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "grey" / "g3"
SITES = ["stackoverflow", "unix", "serverfault", "superuser", "scicomp", "askubuntu"]
TAGS = ["slurm", "sbatch", "srun"]
MIN_QUESTION_SCORE, MIN_ANSWER_SCORE = 3, 2


def api(path, **params):
    url = f"https://api.stackexchange.com/2.3/{path}?{urllib.parse.urlencode(params)}"
    for attempt in range(4):
        with urllib.request.urlopen(url, timeout=60) as response:
            raw = response.read()
            data = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        if data.get("backoff"):
            time.sleep(data["backoff"])
        if "error_id" not in data:
            return data
        time.sleep(5 * (attempt + 1))
    raise RuntimeError(data)


def text(body):
    body = re.sub(r"<pre><code>(.*?)</code></pre>", lambda m: "\n```\n" + m.group(1) + "\n```\n", body or "", flags=re.S)
    body = re.sub(r"<code>(.*?)</code>", r"`\1`", body, flags=re.S)
    body = re.sub(r"<br\s*/?>|</p>|</li>", "\n", body)
    return html.unescape(re.sub(r"<[^>]+>", "", body)).strip()


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    questions, requests = {}, 0
    for site in SITES:
        for tag in TAGS:
            page = 1
            while True:
                data = api("questions", site=site, tagged=tag, sort="votes", order="desc", min=MIN_QUESTION_SCORE,
                           pagesize=100, page=page, filter="withbody")
                requests += 1
                for q in data["items"]:
                    questions.setdefault((site, q["question_id"]), dict(q, site=site))
                if not data.get("has_more"):
                    break
                page += 1
                time.sleep(0.5)
    by_site = {}
    for (site, qid), q in questions.items():
        by_site.setdefault(site, []).append(qid)
    answers = {}
    for site, ids in by_site.items():
        for start in range(0, len(ids), 100):
            chunk = ";".join(str(i) for i in ids[start:start + 100])
            page = 1
            while True:
                data = api(f"questions/{chunk}/answers", site=site, sort="votes", order="desc", pagesize=100,
                           page=page, filter="withbody")
                requests += 1
                for a in data["items"]:
                    answers.setdefault((site, a["question_id"]), []).append(a)
                if not data.get("has_more"):
                    break
                page += 1
                time.sleep(0.5)
    kept = 0
    with (OUT / "threads.jsonl").open("w") as handle:
        for (site, qid), q in sorted(questions.items()):
            thread_answers = answers.get((site, qid), [])
            accepted = [a for a in thread_answers if a.get("is_accepted")]
            good = [a for a in thread_answers if a["score"] >= MIN_ANSWER_SCORE]
            if not (accepted or good):
                continue
            chosen = (accepted + sorted(good, key=lambda a: -a["score"]))[:2]
            kept += 1
            handle.write(json.dumps({
                "gid": f"se-{site}-{qid}", "site": site, "url": q["link"], "title": html.unescape(q["title"]),
                "tags": q["tags"], "score": q["score"], "created": dt.date.fromtimestamp(q["creation_date"]).isoformat(),
                "question": text(q.get("body")),
                "answers": [{"accepted": a.get("is_accepted", False), "score": a["score"], "text": text(a.get("body"))}
                            for a in {id(a): a for a in chosen}.values()],
            }) + "\n")
    with (ROOT / "search" / "log.jsonl").open("a") as log:
        log.write(json.dumps({"date": dt.date.today().isoformat(), "source": "StackExchange API 2.3", "name": "g3-stackexchange",
                              "filter": f"sites={SITES} tags={TAGS} question_score>={MIN_QUESTION_SCORE} "
                                        f"answer: accepted or score>={MIN_ANSWER_SCORE}",
                              "reported": len(questions), "retrieved": kept, "requests": requests,
                              "purpose": "G3 practitioner Q&A frame"}) + "\n")
    print(json.dumps({"questions_score_ge_3": len(questions), "threads_kept": kept, "api_requests": requests}))


if __name__ == "__main__":
    main()

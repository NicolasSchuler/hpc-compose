#!/usr/bin/env python3
"""Second-coder agreement for synthesis (protocol §7, S7 row): a blind, seeded 20% instance sample.

  agreement.py sample   writes synthesis/agreement/batch-<k>.jsonl (blind: no element, consequence or AP fields)
  agreement.py catalog  writes synthesis/agreement/catalog-list.md from synthesis/antipatterns.json and themes.json
  agreement.py score    compares synthesis/agreement/coded-<k>.jsonl with the first coding and prints the statistics

First coding: element and consequences from the S3/S4 cards (synthesis/instances.jsonl); anti-pattern and role
from the final catalog (synthesis/antipatterns.json), with "none" for unassigned, dropped and rejected instances.
"""
import collections
import json
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SYN = ROOT / "synthesis"
OUT = SYN / "agreement"
SEED = 20261006
SHARE = 0.20
BATCH = 95
CODES = [f"F{i}" for i in range(1, 9)]


def first_coding():
    id_map = json.loads((SYN / "compact" / "id-map.json").read_text())
    instances = {json.loads(line)["instance_id"]: json.loads(line)
                 for line in (SYN / "instances.jsonl").read_text().splitlines()}
    compact_ids = sorted(json.loads(line)["id"] for path in (SYN / "compact").glob("[A-J].jsonl")
                         for line in path.read_text().splitlines())
    return compact_ids, {cid: instances[id_map[cid]["instance_id"]] for cid in compact_ids}


def sample():
    compact_ids, rows = first_coding()
    by_element = collections.defaultdict(list)
    for cid in compact_ids:
        by_element[rows[cid]["element"]].append(cid)
    rng = random.Random(SEED)
    picked = [cid for element in sorted(by_element)
              for cid in rng.sample(by_element[element], round(len(by_element[element]) * SHARE))]
    rng.shuffle(picked)
    OUT.mkdir(exist_ok=True)
    for k in range(0, len(picked), BATCH):
        lines = []
        for cid in picked[k:k + BATCH]:
            r = rows[cid]
            lines.append(json.dumps({"id": cid, "stream": r["stream"], "practice": r["practice"],
                                     "quote": r["quote"][:500], "stance": r["stance"],
                                     "conditions": (r.get("conditions") or "")[:300],
                                     "remedy": (r.get("remedy") or "")[:200]}, ensure_ascii=False))
        (OUT / f"batch-{k // BATCH}.jsonl").write_text("\n".join(lines) + "\n")
    print(json.dumps({"population": len(compact_ids), "sample": len(picked),
                      "batches": (len(picked) + BATCH - 1) // BATCH}))


def catalog():
    themes = {t["id"]: t for t in json.loads((SYN / "themes.json").read_text())}
    entries = json.loads((SYN / "antipatterns.json").read_text())
    lines = ["# Final anti-pattern list for blind coding", ""]
    current = None
    for e in entries:
        if e["theme"] != current:
            current = e["theme"]
            lines += ["", f"## {current} {themes[current]['name']}", ""]
        lines.append(f"- **{e['id']}** {e['name']}. Symptom: {e['symptom']}")
    (OUT / "catalog-list.md").write_text("\n".join(lines) + "\n")
    print(json.dumps({"entries": len(entries), "themes": len(themes)}))


def excluded_ids():
    path = SYN / "exclusions.json"
    if not path.exists():
        return set()
    sources = json.loads(path.read_text())["sources"]
    id_map = json.loads((SYN / "compact" / "id-map.json").read_text())
    return {cid for cid, ref in id_map.items() if ref["source_id"] in sources}


def kappa(pairs):
    pairs = list(pairs)
    n = len(pairs)
    if not n:
        return None, None
    observed = sum(a == b for a, b in pairs) / n
    left = collections.Counter(a for a, _ in pairs)
    right = collections.Counter(b for _, b in pairs)
    expected = sum(left[c] * right[c] for c in left) / (n * n)
    k = (observed - expected) / (1 - expected) if expected < 1 else 1.0
    return round(observed, 3), round(k, 3)


def score():
    _, rows = first_coding()
    entries = json.loads((SYN / "antipatterns.json").read_text())
    ap_of, role_of, theme_of = {}, {}, {e["id"]: e["theme"] for e in entries}
    for e in entries:
        for i in e["member_instances"]:
            ap_of[i], role_of[i] = e["id"], "member"
        for i in e["counterexample_instances"]:
            ap_of[i], role_of[i] = e["id"], "counterexample"
    coded = [json.loads(line) for path in sorted(OUT.glob("coded-*.jsonl")) for line in path.read_text().splitlines()]
    excluded = excluded_ids()
    result = {"coded_total": len(coded), "excluded_sources_dropped": sum(1 for c in coded if c["id"] in excluded)}
    coded = [c for c in coded if c["id"] not in excluded]
    result["coded"] = len(coded)
    result["element"] = dict(zip(("agreement", "kappa"), kappa((rows[c["id"]]["element"], c["element"]) for c in coded)))
    # Coders treat counterexamples differently (the consequence the claim is about, or none), so consequences
    # are also scored on instances both coders read as supporting the practice.
    supporting = [c for c in coded if c.get("role", "member") == "member"
                  and rows[c["id"]]["stance"] != "counterexample"]
    for label, subset in (("consequences", coded), ("consequences_members_only", supporting)):
        per_code = {}
        for code in CODES:
            obs, k = kappa((code in rows[c["id"]]["consequences"], code in c["consequences"]) for c in subset)
            per_code[code] = {"agreement": obs, "kappa": k}
        kappas = [v["kappa"] for v in per_code.values() if v["kappa"] is not None]
        result[label] = {"n": len(subset), "per_code": per_code, "macro_kappa": round(sum(kappas) / len(kappas), 3)}
    first_ap = [(ap_of.get(c["id"], "none"), c.get("antipattern") or "none") for c in coded]
    result["antipattern"] = dict(zip(("agreement", "kappa"), kappa(first_ap)))
    result["theme"] = dict(zip(("agreement", "kappa"), kappa(
        (theme_of.get(a, "none"), theme_of.get(b, "none")) for a, b in first_ap)))
    both = [c for c in coded if c["id"] in ap_of and (c.get("antipattern") or "none") == ap_of[c["id"]]]
    result["role_given_same_antipattern"] = dict(zip(("agreement", "kappa"), kappa(
        (role_of[c["id"]], c.get("role", "member")) for c in both)))
    disagreements = [{"id": c["id"], "first": ap_of.get(c["id"], "none"), "second": c.get("antipattern") or "none"}
                     for c in coded if ap_of.get(c["id"], "none") != (c.get("antipattern") or "none")]
    (OUT / "disagreements.json").write_text(json.dumps(disagreements, indent=1))
    print(json.dumps(result, indent=1))


if __name__ == "__main__":
    {"sample": sample, "catalog": catalog, "score": score}[sys.argv[1]]()

#!/usr/bin/env python3
"""Export usable instances per script element in a compact form for S11 synthesis.

Reads synthesis/instances.jsonl (from build_instances.py) and writes
synthesis/compact/<element>.jsonl with truncated fields and short keys.
Instances are given stable synthesis ids (I0001...) mapped in synthesis/compact/id-map.json.
"""
import collections
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "synthesis" / "compact"


def cut(text, n):
    text = " ".join(str(text or "").split())
    return text if len(text) <= n else text[: n - 1] + "…"


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    rows = [json.loads(l) for l in (ROOT / "synthesis" / "instances.jsonl").read_text().splitlines()]
    rows = [r for r in rows if r["usable"]]
    id_map, by_element = {}, collections.defaultdict(list)
    for n, r in enumerate(sorted(rows, key=lambda r: (r["source_id"], str(r["instance_id"]))), 1):
        sid = f"I{n:04d}"
        id_map[sid] = {"source_id": r["source_id"], "instance_id": r["instance_id"]}
        element = r.get("element") if r.get("element") in set("ABCDEFGHIJ") else "J"
        by_element[element].append({
            "id": sid, "src": r["stream"], "fam": r["family"], "prov": r.get("provenance") or "L",
            "ver": bool(r.get("verified")), "practice": cut(r.get("practice"), 220), "stance": r.get("stance"),
            "cons": r.get("consequences"), "basis": r.get("consequence_basis"), "ev": r.get("evidence_type"),
            "cond": cut(r.get("conditions"), 220), "benign": cut(r.get("benign_cases"), 160),
            "remedy": cut(r.get("remedy"), 160),
        })
    for element, items in by_element.items():
        with (OUT / f"{element}.jsonl").open("w") as handle:
            for item in items:
                handle.write(json.dumps(item, ensure_ascii=False) + "\n")
    (OUT / "id-map.json").write_text(json.dumps(id_map))
    print(json.dumps({e: len(v) for e, v in sorted(by_element.items())}))


if __name__ == "__main__":
    main()

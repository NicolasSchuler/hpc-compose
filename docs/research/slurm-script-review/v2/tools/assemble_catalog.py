#!/usr/bin/env python3
"""Synthesis tooling: stage-2 input preparation and final catalog assembly with evidence profiles.

  assemble_catalog.py stage2-input   writes synthesis/stage2-input.json from synthesis/stage1/*.json
  assemble_catalog.py combine        writes synthesis/stage2.json from stage2-structure.json (S12a) and stage2-text/*.json (S12b)
  assemble_catalog.py assemble       writes synthesis/antipatterns.json and synthesis/themes.json from stage 1 and synthesis/stage2.json,
                                     then drops instances of excluded sources (synthesis/exclusions.json), withdraws
                                     entries left without members (synthesis/withdrawn.json), and applies
                                     synthesis/corrections.json (claim checks, see checks.md) and synthesis/revisions*.json

Evidence profiles are computed from member instance ids, never taken from model output:
instances, independent source families, streams, provenance class (L if any white-literature family,
else G if any grey family, else D), share of Opus-verified members, evidence types and stances.
"""
import collections
import json
import math
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SYN = ROOT / "synthesis"
STOP = {"the", "and", "for", "with", "that", "not", "are", "from", "per", "job", "jobs", "script", "use", "using",
        "than", "when", "into", "each", "its", "their", "instead", "without", "slurm", "set", "run", "running"}
TEXT_FIELDS = ["name", "symptom", "description", "conditions", "benign_cases", "mechanism", "best_practice",
               "consequences", "detectability_tier", "detectability_rationale", "notes"]


def load_stage1():
    candidates, reassign = {}, []
    for path in sorted((SYN / "stage1").glob("*.json")):
        data = json.loads(path.read_text())
        for ap in data["antipatterns"]:
            key = ap["key"] if ap["key"] not in candidates else f"{path.stem}:{ap['key']}"
            candidates[key] = dict(ap, key=key, source_file=path.stem, element=data.get("element", path.stem[0]))
        reassign += [dict(r, from_file=path.stem) for r in data.get("reassign", [])]
    return candidates, reassign


def compact_index():
    index = {}
    for path in (SYN / "compact").glob("[A-J].jsonl"):
        for line in path.read_text().splitlines():
            row = json.loads(line)
            index[row["id"]] = row
    return index


def stage2_input():
    candidates, reassign = load_stage1()
    index = compact_index()
    payload = {
        "candidates": [{k: c.get(k) for k in ("key", "element", "source_file", "name", "symptom", "best_practice",
                                              "consequences", "detectability_tier")}
                       | {"notes": (c.get("notes") or "")[:400],
                          "members": len(c.get("member_instances", [])),
                          "counterexamples": len(c.get("counterexample_instances", []))}
                       for c in candidates.values()],
        "reassign": [dict(r, instance=index.get(r["id"])) for r in reassign],
    }
    payload["similar_pairs"] = similar_pairs(payload["candidates"])
    (SYN / "stage2-input.json").write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
    print(json.dumps({"candidates": len(candidates), "reassign": len(reassign),
                      "similar_pairs": len(payload["similar_pairs"])}))


def similar_pairs(cands, threshold=0.3, limit=400):
    """TF-IDF cosine over name, symptom and best practice; a shortlist of possible duplicates, not a decision."""
    docs = [collections.Counter(w for w in re.findall(r"[a-z0-9_-]{3,}", " ".join(
        (c.get(f) or "") for f in ("name", "symptom", "best_practice")).lower()) if w not in STOP) for c in cands]
    df = collections.Counter(w for d in docs for w in d)
    vecs = []
    for d in docs:
        v = {w: n * math.log(len(docs) / df[w]) for w, n in d.items()}
        norm = math.sqrt(sum(x * x for x in v.values())) or 1.0
        vecs.append({w: x / norm for w, x in v.items()})
    pairs = []
    for i in range(len(cands)):
        for j in range(i + 1, len(cands)):
            score = sum(x * vecs[j].get(w, 0.0) for w, x in vecs[i].items())
            if score >= threshold:
                pairs.append((round(score, 2), cands[i]["key"], cands[j]["key"],
                              cands[i]["source_file"] != cands[j]["source_file"]))
    pairs.sort(reverse=True)
    return [{"score": s, "a": a, "b": b, "cross_file": x} for s, a, b, x in pairs[:limit]]


def combine():
    candidates, reassign = load_stage1()
    structure = json.loads((SYN / "stage2-structure.json").read_text())
    texts = {}
    for path in sorted((SYN / "stage2-text").glob("*.json")):
        texts |= json.loads(path.read_text())
    used = [k for e in structure["final"] for k in e["merged_keys"]] + [d["key"] for d in structure["dropped"]]
    placed = [r["id"] for r in structure["reassigned"]] + [r["id"] for r in structure["reassigned_unassigned"]]
    themes = {t["id"] for t in structure["themes"]}
    problems = {
        "keys_missing": sorted(set(candidates) - set(used)),
        "keys_unknown": sorted(set(used) - set(candidates)),
        "keys_duplicated": sorted(k for k, n in collections.Counter(used).items() if n > 1),
        "reassign_missing": sorted({r["id"] for r in reassign} - set(placed)),
        "reassign_duplicated": sorted(i for i, n in collections.Counter(placed).items() if n > 1),
        "unknown_theme": sorted(e["id"] for e in structure["final"] if e["theme"] not in themes),
        "merged_text_missing": sorted(e["id"] for e in structure["final"]
                                      if len(e["merged_keys"]) > 1 and e["id"] not in texts),
    }
    problems = {k: v for k, v in problems.items() if v}
    if problems:
        sys.exit(json.dumps(problems, indent=1))
    final = [dict(e, merged_text=texts.get(e["id"]) if len(e["merged_keys"]) > 1 else None) for e in structure["final"]]
    (SYN / "stage2.json").write_text(json.dumps(dict(structure, final=final), indent=1, ensure_ascii=False))
    print(json.dumps({"final": len(final), "merged": sum(1 for e in final if e["merged_text"]),
                      "themes": len(themes), "dropped": len(structure["dropped"])}))


def profile(member_ids, index):
    rows = [index[i] for i in member_ids if i in index]
    families = {r["fam"] for r in rows}
    white = {r["fam"] for r in rows if r["src"] == "W"}
    grey = {r["fam"] for r in rows if r["src"] != "W" and r["prov"] != "D"}
    provenance = "L" if white else ("G" if grey else "D")
    return {
        "instances": len(rows), "families": len(families), "white_families": len(white),
        "grey_families": len(grey), "provenance": provenance,
        "streams": dict(collections.Counter(r["src"] for r in rows)),
        "evidence_types": dict(collections.Counter(r["ev"] for r in rows)),
        "derived_only_members": sum(1 for r in rows if r["prov"] == "D"),
        "verified_share": round(sum(1 for r in rows if r["ver"]) / len(rows), 2) if rows else None,
    }


def excluded_instances():
    """Compact ids of instances from sources excluded after synthesis (synthesis/exclusions.json, e.g. E-lang)."""
    path = SYN / "exclusions.json"
    if not path.exists():
        return set()
    sources = json.loads(path.read_text())["sources"]
    id_map = json.loads((SYN / "compact" / "id-map.json").read_text())
    return {cid for cid, ref in id_map.items() if ref["source_id"] in sources}


def apply_revisions(catalog):
    """Whole-field text revisions (synthesis/revisions*.json), e.g. removing claims of excluded sources."""
    revisions = {}
    for path in sorted(SYN.glob("revisions*.json")):
        revisions |= json.loads(path.read_text())
    by_id = {e["id"]: e for e in catalog}
    for ap, rev in revisions.items():
        if ap not in by_id:
            continue  # entry withdrawn
        entry = by_id[ap]
        entry.update(rev.get("fields", {}))
        if rev.get("conflict") is not None:
            entry["conflict"] = rev["conflict"]
        if rev.get("notes_append"):
            entry["notes"] = f"{entry.get('notes') or ''} {rev['notes_append']}".strip()


def apply_corrections(catalog):
    """Text corrections from claim checks (checks.md). Each needs an exact match, so stale ones fail loudly."""
    path = SYN / "corrections.json"
    if not path.exists():
        return
    by_id = {e["id"]: e for e in catalog}
    for c in json.loads(path.read_text()):
        entry = by_id[c["ap"]]
        if c["find"] not in (entry.get(c["field"]) or ""):
            sys.exit(f"correction {c['check']} for {c['ap']}.{c['field']} does not match: {c['find']!r}")
        entry[c["field"]] = entry[c["field"]].replace(c["find"], c["replace"])
        note = f"Corrected after check {c['check']} (checks.md): {c['reason']}"
        if note not in (entry.get("notes") or ""):
            entry["notes"] = f"{entry.get('notes') or ''} {note}".strip()


def assemble():
    candidates, _ = load_stage1()
    index = compact_index()
    stage2 = json.loads((SYN / "stage2.json").read_text())
    extra_members = collections.defaultdict(list)
    extra_counter = collections.defaultdict(list)
    for r in stage2.get("reassigned", []):
        (extra_counter if r.get("role") == "counterexample" else extra_members)[r["final_id"]].append(r["id"])
    excluded = excluded_instances()
    catalog, withdrawn = [], []
    for entry in stage2["final"]:
        keys = entry["merged_keys"]
        base = candidates[keys[0]]
        text = entry.get("merged_text") or {k: base.get(k) for k in TEXT_FIELDS}
        members = [i for k in keys for i in candidates[k].get("member_instances", [])] + extra_members[entry["id"]]
        counters = [i for k in keys for i in candidates[k].get("counterexample_instances", [])] + extra_counter[entry["id"]]
        members = [i for i in members if i not in excluded]
        counters = [i for i in counters if i not in excluded]
        if not members:
            withdrawn.append({"id": entry["id"], "stage1_keys": keys, "reason": "no member instances after exclusions"})
            continue
        catalog.append({"id": entry["id"], "element": entry["element"], "theme": entry.get("theme"),
                        "scope": entry.get("scope", "in"), "conflict": entry.get("conflict", False),
                        **{k: text.get(k) for k in TEXT_FIELDS},
                        "stage1_keys": keys, "member_instances": members, "counterexample_instances": counters,
                        "evidence": profile(members, index), "counterexample_evidence": profile(counters, index)})
    catalog.sort(key=lambda e: e["id"])
    apply_corrections(catalog)
    apply_revisions(catalog)
    (SYN / "withdrawn.json").write_text(json.dumps(withdrawn, indent=1))
    (SYN / "antipatterns.json").write_text(json.dumps(catalog, indent=1, ensure_ascii=False))
    (SYN / "themes.json").write_text(json.dumps(stage2.get("themes", []), indent=1, ensure_ascii=False))
    print(json.dumps({"antipatterns": len(catalog), "withdrawn": [w["id"] for w in withdrawn],
                      "excluded_instances": len(excluded),
                      "by_provenance": dict(collections.Counter(e["evidence"]["provenance"] for e in catalog)),
                      "by_element": dict(sorted(collections.Counter(e["element"] for e in catalog).items())),
                      "by_tier": dict(sorted(collections.Counter(e["detectability_tier"] for e in catalog).items()))}))


if __name__ == "__main__":
    {"stage2-input": stage2_input, "combine": combine, "assemble": assemble}[sys.argv[1]]()

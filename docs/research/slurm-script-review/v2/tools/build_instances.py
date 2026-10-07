#!/usr/bin/env python3
"""Merge all extraction outputs into one instance table for synthesis (stage S7 input).

Sources:
  cards/<id>.s3.json (+ cards/<id>.s4.json when present): white literature and documents found
      through OpenAlex. S4 verdicts are applied: reject drops the instance (kept in rejected.jsonl),
      modify applies the corrections, and added instances are appended. S4 tier and eligibility win.
  grey/g2/*.s7.jsonl: official Slurm documentation (provenance G or D).
  grey/g3/*.s6.jsonl: Stack Exchange threads.
  synthesis/source-overrides.json: arm changes (slides -> grey G5) and study-family merges.

Writes synthesis/instances.jsonl, synthesis/sources.jsonl and synthesis/rejected.jsonl, and prints counts.
Only instances from included sources at tier A/B (and every grey instance) are marked usable.
"""
import collections
import glob
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "synthesis"
FIELDS = ["practice", "quote", "locator", "element", "consequences", "consequence_basis", "evidence_type",
          "stance", "conditions", "benign_cases", "remedy", "magnitude"]


def load_overrides():
    path = OUT / "source-overrides.json"
    return json.loads(path.read_text()) if path.exists() else {"arm": {}, "family": {}}


def card_sources(overrides):
    sources, instances, rejected = [], [], []
    for s3_path in sorted((ROOT / "cards").glob("*.s3.json")):
        s3 = json.loads(s3_path.read_text())
        sid = s3["source_id"]
        s4_path = s3_path.with_name(f"{sid}.s4.json")
        s4 = json.loads(s4_path.read_text()) if s4_path.exists() else None
        eligibility = (s4 or s3)["eligibility"]
        tier = (s4 or s3)["tier"]
        arm = overrides["arm"].get(sid, "white")
        family = overrides["family"].get(sid, sid)
        usable = eligibility["decision"] == "include" and tier in ("A", "B")
        sources.append({"source_id": sid, "title": s3.get("title"), "year": s3.get("year"), "arm": arm,
                        "stream": "W" if arm == "white" else arm, "family": family, "tier": tier,
                        "eligibility": eligibility["decision"], "criterion": eligibility.get("criterion"),
                        "verified_by_s4": s4 is not None, "usable": usable, "summary": s3.get("summary"),
                        "appraisal": (s4 or {}).get("appraisal")})
        reviews = {r["instance_id"]: r for r in (s4 or {}).get("instance_review", [])}
        for inst in s3.get("instances", []):
            review = reviews.get(inst["instance_id"])
            row = {k: inst.get(k) for k in FIELDS}
            if review:
                if review.get("verdict") == "reject":
                    rejected.append({"source_id": sid, "instance_id": inst["instance_id"], "reason": review.get("reason"), **row})
                    continue
                row.update({k: v for k, v in (review.get("corrections") or {}).items() if k in FIELDS})
            instances.append({"instance_id": inst["instance_id"], "source_id": sid, "family": family, "arm": arm,
                              "stream": "W" if arm == "white" else arm, "provenance": "L" if arm == "white" else "G",
                              "verified": s4 is not None, "s4_verdict": (review or {}).get("verdict"),
                              "usable": usable, **row})
        for inst in (s4 or {}).get("added_instances", []):
            row = {k: inst.get(k) for k in FIELDS}
            instances.append({"instance_id": inst.get("instance_id"), "source_id": sid, "family": family, "arm": arm,
                              "stream": "W" if arm == "white" else arm, "provenance": "L" if arm == "white" else "G",
                              "verified": True, "s4_verdict": "added", "usable": usable, **row})
    return sources, instances, rejected


GREY_STREAMS = (("G1", "grey/g1/*.s6.jsonl"), ("G2", "grey/g2/*.s7.jsonl"), ("G3", "grey/g3/*.s6.jsonl"),
                 ("G4", "grey/g4/*.s6.jsonl"), ("G5", "grey/g5/*.s6.jsonl"))


def s8_reviews():
    """Opus verification of G2 instances: instance_id -> review, plus added instances per gid."""
    reviews, added = {}, {}
    for path in glob.glob(str(ROOT / "grey/g2/*.s8.jsonl")):
        for line in Path(path).read_text().splitlines():
            page = json.loads(line)
            for review in page.get("reviews", []):
                reviews[review["instance_id"]] = review
            added[page["gid"]] = page.get("added_instances", [])
    return reviews, added


def grey_sources(rejected):
    sources, instances = [], []
    reviews, added = s8_reviews()
    for stream, pattern in GREY_STREAMS:
        for path in sorted(glob.glob(str(ROOT / pattern))):
            for line in Path(path).read_text().splitlines():
                item = json.loads(line)
                # G2 (all SchedMD pages) is one source family; other grey items are their own family.
                family = "fam-slurm-docs" if stream == "G2" else item["gid"]
                sources.append({"source_id": item["gid"], "arm": "grey", "stream": stream, "family": family,
                                "tier": None, "eligibility": "include" if item.get("relevant") else "exclude",
                                "verified_by_s4": stream == "G2" and bool(reviews), "usable": bool(item.get("relevant"))})
                for inst in item.get("instances", []):
                    row = {k: inst.get(k) for k in FIELDS}
                    review = reviews.get(inst.get("instance_id")) if stream == "G2" else None
                    if review and review.get("verdict") in ("reject", "duplicate"):
                        rejected.append({"source_id": item["gid"], "instance_id": inst.get("instance_id"),
                                         "reason": f"{review['verdict']}: {review.get('reason')}",
                                         "duplicate_of": review.get("duplicate_of"), **row})
                        continue
                    if review:
                        row.update({k: v for k, v in (review.get("corrections") or {}).items() if k in FIELDS})
                    provenance = (review or {}).get("corrections", {}).get("provenance") or inst.get("provenance", "G")
                    instances.append({"instance_id": inst.get("instance_id"), "source_id": item["gid"],
                                      "family": family, "arm": "grey", "stream": stream, "provenance": provenance,
                                      "derivation": (review or {}).get("corrections", {}).get("derivation") or inst.get("derivation"),
                                      "verified": bool(review), "s4_verdict": (review or {}).get("verdict"),
                                      "usable": True, **row})
                for inst in added.get(item["gid"], []) if stream == "G2" else []:
                    row = {k: inst.get(k) for k in FIELDS}
                    instances.append({"instance_id": inst.get("instance_id"), "source_id": item["gid"],
                                      "family": family, "arm": "grey", "stream": stream,
                                      "provenance": inst.get("provenance", "G"), "derivation": inst.get("derivation"),
                                      "verified": True, "s4_verdict": "added", "usable": True, **row})
    return sources, instances


def main():
    OUT.mkdir(exist_ok=True)
    overrides = load_overrides()
    s1, i1, rejected = card_sources(overrides)
    s2, i2 = grey_sources(rejected)
    sources, instances = s1 + s2, i1 + i2
    for name, rows in (("sources", sources), ("instances", instances), ("rejected", rejected)):
        with (OUT / f"{name}.jsonl").open("w") as handle:
            for row in rows:
                handle.write(json.dumps(row) + "\n")
    usable = [i for i in instances if i["usable"]]
    print(json.dumps({
        "sources": len(sources),
        "sources_usable_by_stream": collections.Counter(s["stream"] for s in sources if s["usable"]),
        "card_tiers": collections.Counter(s["tier"] for s in s1),
        "families_usable_white": len({s["family"] for s in s1 if s["usable"] and s["arm"] == "white"}),
        "instances": len(instances), "instances_usable": len(usable),
        "usable_by_stream": collections.Counter(i["stream"] for i in usable),
        "usable_verified": sum(1 for i in usable if i["verified"]),
        "rejected_by_s4": len(rejected),
        "usable_by_element": dict(sorted(collections.Counter(i["element"] for i in usable).items())),
    }, default=dict, indent=1))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Generate src/rules/catalog.json from the Slurm job-script anti-pattern catalog.

hpc-compose codes its findings by catalog entry (for example AP-C03) and explains
them with the catalog's own text, so the embedded copy must match the research
catalog. Inputs (docs/research/slurm-script-review/v2/):

  synthesis/antipatterns.json          entries: name, symptom, best practice, benign cases, tier, ...
  synthesis/hierarchy/tree.json        mechanism hierarchy names (roots, categories, groups)
  synthesis/hierarchy/assignment.json  entry -> root, category, group
  implementation/assessment.json       entry -> assessability class for hpc-compose

Usage:
  python3 scripts/generate_rule_catalog.py           write src/rules/catalog.json
  python3 scripts/generate_rule_catalog.py --check   fail when the file is stale
"""

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REVIEW = ROOT / "docs" / "research" / "slurm-script-review" / "v2"
OUTPUT = ROOT / "src" / "rules" / "catalog.json"


def load(path):
    return json.loads((REVIEW / path).read_text(encoding="utf-8"))


def mechanism_names(tree):
    names = {}
    for root in tree["roots"]:
        names[root["id"]] = root["name"]
        for category in root["children"]:
            names[category["id"]] = category["name"]
            for group in category["children"]:
                names[group["id"]] = group["name"]
    return names


def build():
    entries = load("synthesis/antipatterns.json")
    names = mechanism_names(load("synthesis/hierarchy/tree.json"))
    assignment = load("synthesis/hierarchy/assignment.json")
    assessment = {row["id"]: row for row in load("implementation/assessment.json")}
    catalog = []
    for entry in sorted(entries, key=lambda item: item["id"]):
        place = assignment[entry["id"]]
        benign = " ".join(entry["benign_cases"].split())
        catalog.append({
            "id": entry["id"],
            "name": " ".join(entry["name"].split()),
            "element": entry["element"],
            "mechanism": {
                "root": place["root"],
                "root_name": names[place["root"]],
                "category": place["category"],
                "category_name": names[place["category"]],
                "group": place["group"],
                "group_name": names[place["group"]],
            },
            "consequences": entry["consequences"] or [],
            "tier": entry["detectability_tier"],
            "conflict": entry["conflict"],
            "borderline": entry["scope"] == "borderline",
            "symptom": " ".join(entry["symptom"].split()),
            "practice": " ".join(entry["best_practice"].split()),
            "benign": None if benign.lower() == "not stated" else benign,
            "assessability": assessment[entry["id"]]["assessability"],
        })
    # One entry per line keeps reviews of catalog revisions readable.
    lines = [json.dumps(item, ensure_ascii=False, sort_keys=True) for item in catalog]
    return "[\n" + ",\n".join(lines) + "\n]\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail when src/rules/catalog.json is stale")
    args = parser.parse_args()
    rendered = build()
    if args.check:
        current = OUTPUT.read_text(encoding="utf-8") if OUTPUT.exists() else ""
        if current != rendered:
            print(f"{OUTPUT.relative_to(ROOT)} is stale; run scripts/generate_rule_catalog.py", file=sys.stderr)
            return 1
        print("checked rule catalog")
        return 0
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(rendered, encoding="utf-8")
    print(f"wrote {OUTPUT.relative_to(ROOT)} ({len(rendered)} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
